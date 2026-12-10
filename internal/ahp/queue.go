package ahp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/agent"
	"github.com/balazsgrill/ahomepserver/internal/persona"
	"github.com/balazsgrill/ahomepserver/internal/store"
	"github.com/google/uuid"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

// AutomationQueueItem describes a pending or running automation run in the FIFO task queue.
type AutomationQueueItem struct {
	ID            string                 `json:"id"`
	RunURI        string                 `json:"run_uri"`
	AutomationURI string                 `json:"automation_uri,omitempty"`
	PersonaID     string                 `json:"persona_id"`
	WorkflowName  string                 `json:"workflow_name"`
	TriggerSource string                 `json:"trigger_source"`
	Prompt        string                 `json:"prompt"`
	InputPayload  map[string]interface{} `json:"input_payload,omitempty"`
	Status        string                 `json:"status"`   // "pending" or "running"
	Position      int                    `json:"position"` // 0 when running, 1..N for pending FIFO order
	CreatedAt     time.Time              `json:"created_at"`
	StartedAt     *time.Time             `json:"started_at,omitempty"`
}

// AutomationQueueSnapshot represents the live state of the automation task queue.
type AutomationQueueSnapshot struct {
	Concurrency int                   `json:"concurrency"`
	Running     []AutomationQueueItem `json:"running"`
	Pending     []AutomationQueueItem `json:"pending"`
}

type automationTask struct {
	run           *store.WorkflowRun
	persona       *persona.Persona
	automationURI string
	runURI        string
	createdAtStr  string

	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	doneOnce sync.Once
	removed  atomic.Bool
}

func (t *automationTask) finish() {
	t.doneOnce.Do(func() {
		close(t.done)
	})
}

type automationQueue struct {
	host        *Host
	concurrency int

	mu      sync.Mutex
	cond    *sync.Cond
	pending []*automationTask
	running map[string]*automationTask
	closed  bool
	wg      sync.WaitGroup
}

func newAutomationQueue(host *Host, concurrency int) *automationQueue {
	if concurrency <= 0 {
		concurrency = 1
	}
	q := &automationQueue{
		host:        host,
		concurrency: concurrency,
		running:     make(map[string]*automationTask),
	}
	q.cond = sync.NewCond(&q.mu)

	for i := 0; i < concurrency; i++ {
		q.wg.Add(1)
		go q.worker()
	}
	return q
}

func (q *automationQueue) close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	for _, t := range q.pending {
		t.cancel()
		t.finish()
	}
	q.pending = nil
	for _, t := range q.running {
		t.cancel()
	}
	q.cond.Broadcast()
	q.mu.Unlock()

	q.wg.Wait()
}

func (q *automationQueue) enqueue(p *persona.Persona, run *store.WorkflowRun, automationURI, runURI string) (*automationTask, error) {
	ctx, cancel := context.WithCancel(context.Background())
	task := &automationTask{
		run:           run,
		persona:       p,
		automationURI: automationURI,
		runURI:        runURI,
		createdAtStr:  run.CreatedAt.UTC().Format(time.RFC3339),
		ctx:           ctx,
		cancel:        cancel,
		done:          make(chan struct{}),
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		cancel()
		return nil, errors.New("automation queue is closed")
	}
	q.pending = append(q.pending, task)
	q.cond.Signal()
	q.mu.Unlock()

	return task, nil
}

func (q *automationQueue) worker() {
	defer q.wg.Done()
	for {
		q.mu.Lock()
		for len(q.pending) == 0 && !q.closed {
			q.cond.Wait()
		}
		if q.closed && len(q.pending) == 0 {
			q.mu.Unlock()
			return
		}
		task := q.pending[0]
		q.pending = q.pending[1:]

		now := time.Now().UTC()
		task.run.Status = "running"
		task.run.StartedAt = &now
		q.running[task.run.ID] = task
		q.mu.Unlock()

		q.runTask(task, now)
	}
}

func (q *automationQueue) runTask(task *automationTask, startedAt time.Time) {
	defer task.cancel()
	defer task.finish()

	h := q.host
	startedAtStr := startedAt.Format(time.RFC3339)

	// Make a working copy of WorkflowRun so task.run is never mutated concurrently with snapshot readers.
	q.mu.Lock()
	runCopy := *task.run
	runCopy.Steps = append([]store.WorkflowStep(nil), task.run.Steps...)
	q.mu.Unlock()

	if !task.removed.Load() {
		_ = h.store.UpdateWorkflowRun(task.ctx, &runCopy)

		if task.runURI != "" {
			runningLC := ahptypes.AutomationRunLifecycle{
				Value: &ahptypes.AutomationRunningRunLifecycle{
					Status:    ahptypes.AutomationRunStatusRunning,
					CreatedAt: task.createdAtStr,
					StartedAt: startedAtStr,
				},
			}
			if h.hasAutomationRun(task.runURI) {
				h.BroadcastAction(task.runURI, ahptypes.StateAction{
					Value: &ahptypes.AutomationRunLifecycleChangedAction{
						Type:      ahptypes.ActionTypeAutomationRunLifecycleChanged,
						Lifecycle: runningLC,
					},
				}, nil)
			}
			if task.automationURI != "" {
				h.updateAutomationRunSummaryLifecycle(task.automationURI, task.runURI, runningLC)
			}
		}

		h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
			"channel": "ahp-automations://",
		})
	}

	sessionID := fmt.Sprintf("auto-%s", runCopy.ID)
	history := []store.Message{
		{
			ID:        uuid.NewString(),
			SessionID: sessionID,
			Role:      "user",
			Content:   runCopy.Prompt,
			CreatedAt: startedAt,
		},
	}

	onEvent := func(ev agent.Event) {
		if task.removed.Load() {
			return
		}
		if ev.Type == "tool_call" || ev.Type == "tool_result" || ev.Type == "error" {
			runCopy.Steps = append(runCopy.Steps, store.WorkflowStep{
				Timestamp: ev.Timestamp,
				Type:      ev.Type,
				Name:      ev.Name,
				Input:     ev.Input,
				Output:    ev.Output,
			})
			if !task.removed.Load() {
				_ = h.store.UpdateWorkflowRun(task.ctx, &runCopy)
			}
		}
	}

	_, output, err := h.runner.RunTurn(task.ctx, task.persona, sessionID, history, onEvent)

	// Remove from running map before updating task.run for synchronous waiters.
	q.mu.Lock()
	if cur, ok := q.running[task.run.ID]; ok && cur == task {
		delete(q.running, task.run.ID)
	}
	q.mu.Unlock()

	if task.removed.Load() {
		h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
			"channel": "ahp-automations://",
		})
		return
	}

	completedAt := time.Now().UTC()
	completedAtStr := completedAt.Format(time.RFC3339)
	runCopy.CompletedAt = &completedAt

	var finalLC ahptypes.AutomationRunLifecycle
	switch {
	case task.ctx.Err() != nil:
		runCopy.Status = "cancelled"
		runCopy.Error = "cancelled"
		finalLC = ahptypes.AutomationRunLifecycle{
			Value: &ahptypes.AutomationCancelledRunLifecycle{
				Status:      ahptypes.AutomationRunStatusCancelled,
				CreatedAt:   task.createdAtStr,
				StartedAt:   &startedAtStr,
				CompletedAt: completedAtStr,
			},
		}
	case err != nil:
		runCopy.Status = "failed"
		runCopy.Error = err.Error()
		finalLC = ahptypes.AutomationRunLifecycle{
			Value: &ahptypes.AutomationFailedRunLifecycle{
				Status:      ahptypes.AutomationRunStatusFailed,
				CreatedAt:   task.createdAtStr,
				StartedAt:   &startedAtStr,
				CompletedAt: completedAtStr,
				Error: ahptypes.ErrorInfo{
					Message: err.Error(),
				},
			},
		}
	default:
		runCopy.Status = "completed"
		runCopy.Output = output
		finalLC = ahptypes.AutomationRunLifecycle{
			Value: &ahptypes.AutomationCompletedRunLifecycle{
				Status:      ahptypes.AutomationRunStatusCompleted,
				CreatedAt:   task.createdAtStr,
				StartedAt:   startedAtStr,
				CompletedAt: completedAtStr,
			},
		}
	}

	if updateErr := h.store.UpdateWorkflowRun(context.Background(), &runCopy); updateErr != nil {
		slog.Warn("failed to update workflow run", "id", runCopy.ID, "err", updateErr)
	}

	// Safe to update task.run now that it is no longer in q.pending or q.running and before task.finish() unblocks waiters.
	*task.run = runCopy

	if task.runURI != "" && h.hasAutomationRun(task.runURI) {
		h.BroadcastAction(task.runURI, ahptypes.StateAction{
			Value: &ahptypes.AutomationRunLifecycleChangedAction{
				Type:      ahptypes.ActionTypeAutomationRunLifecycleChanged,
				Lifecycle: finalLC,
			},
		}, nil)
	}
	if task.automationURI != "" && task.runURI != "" {
		h.updateAutomationRunSummaryLifecycle(task.automationURI, task.runURI, finalLC)
	}

	h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
		"channel": "ahp-automations://",
	})

	if runCopy.Status == "completed" && runCopy.WebhookURL != "" {
		go sendWorkflowWebhook(runCopy)
	}
}

func sendWorkflowWebhook(run store.WorkflowRun) {
	b, err := json.Marshal(run)
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, run.WebhookURL, bytes.NewReader(b))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		slog.Warn("failed to deliver workflow webhook", "url", run.WebhookURL, "err", err)
		return
	}
	_ = resp.Body.Close()
}

// Close shuts down the Host's automation queue workers and cancels in-flight runs.
func (h *Host) Close() {
	if h.queue != nil {
		h.queue.close()
	}
}

// AutomationQueueSnapshot returns the currently running and pending automation tasks in FIFO order.
func (h *Host) AutomationQueueSnapshot() AutomationQueueSnapshot {
	snap := AutomationQueueSnapshot{
		Concurrency: 1,
		Running:     []AutomationQueueItem{},
		Pending:     []AutomationQueueItem{},
	}
	if h.queue == nil {
		return snap
	}

	q := h.queue
	q.mu.Lock()
	defer q.mu.Unlock()

	snap.Concurrency = q.concurrency

	for _, t := range q.running {
		snap.Running = append(snap.Running, taskToQueueItem(t, "running", 0))
	}
	sort.Slice(snap.Running, func(i, j int) bool {
		if snap.Running[i].StartedAt != nil && snap.Running[j].StartedAt != nil && !snap.Running[i].StartedAt.Equal(*snap.Running[j].StartedAt) {
			return snap.Running[i].StartedAt.Before(*snap.Running[j].StartedAt)
		}
		return snap.Running[i].CreatedAt.Before(snap.Running[j].CreatedAt)
	})

	for idx, t := range q.pending {
		snap.Pending = append(snap.Pending, taskToQueueItem(t, "pending", idx+1))
	}

	return snap
}

func taskToQueueItem(t *automationTask, status string, pos int) AutomationQueueItem {
	runURI := t.runURI
	if runURI == "" {
		runURI = fmt.Sprintf("ahp-automation-run:/%s", t.run.ID)
	}
	var startedCopy *time.Time
	if t.run.StartedAt != nil {
		st := *t.run.StartedAt
		startedCopy = &st
	}
	return AutomationQueueItem{
		ID:            t.run.ID,
		RunURI:        runURI,
		AutomationURI: t.automationURI,
		PersonaID:     t.run.PersonaID,
		WorkflowName:  t.run.WorkflowName,
		TriggerSource: t.run.TriggerSource,
		Prompt:        t.run.Prompt,
		InputPayload:  t.run.InputPayload,
		Status:        status,
		Position:      pos,
		CreatedAt:     t.run.CreatedAt,
		StartedAt:     startedCopy,
	}
}

// EnqueueWorkflowRun persists a workflow run and submits it to the FIFO automation queue.
// When async is false, it waits until the queued run finishes (or ctx is canceled).
func (h *Host) EnqueueWorkflowRun(ctx context.Context, p *persona.Persona, run *store.WorkflowRun, async bool) (*store.WorkflowRun, error) {
	run.Status = "pending"
	if run.CreatedAt.IsZero() {
		run.CreatedAt = time.Now().UTC()
	}
	if err := h.store.CreateWorkflowRun(ctx, run); err != nil {
		return nil, err
	}

	asyncSnap := *run
	asyncSnap.Steps = append([]store.WorkflowStep(nil), run.Steps...)

	task, err := h.queue.enqueue(p, run, "", "")
	if err != nil {
		return nil, err
	}

	h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
		"channel": "ahp-automations://",
	})

	if async {
		return &asyncSnap, nil
	}

	select {
	case <-task.done:
		cp := *task.run
		cp.Steps = append([]store.WorkflowStep(nil), task.run.Steps...)
		return &cp, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// RemoveAutomationRun cancels/removes a pending or running task from the queue and deletes
// the workflow run record from the persistent store.
func (h *Host) RemoveAutomationRun(ctx context.Context, id string) (string, error) {
	id = strings.TrimSpace(strings.TrimPrefix(id, "ahp-automation-run:/"))
	if id == "" {
		return "", fmt.Errorf("missing automation run id")
	}

	var removedFrom string
	var removedTask *automationTask
	var createdAtStr string
	var startedAtStr *string

	if h.queue != nil {
		q := h.queue
		q.mu.Lock()
		for i, t := range q.pending {
			if t.run.ID == id {
				q.pending = append(q.pending[:i], q.pending[i+1:]...)
				t.removed.Store(true)
				now := time.Now().UTC()
				t.run.Status = "cancelled"
				t.run.Error = "cancelled"
				t.run.CompletedAt = &now
				removedTask = t
				createdAtStr = t.createdAtStr
				removedFrom = "pending"
				break
			}
		}
		if removedTask == nil {
			if t, ok := q.running[id]; ok {
				delete(q.running, id)
				t.removed.Store(true)
				removedTask = t
				createdAtStr = t.createdAtStr
				if t.run.StartedAt != nil {
					s := t.run.StartedAt.UTC().Format(time.RFC3339)
					startedAtStr = &s
				}
				removedFrom = "running"
			}
		}
		q.mu.Unlock()
	}

	if removedTask != nil {
		removedTask.cancel()
		if removedFrom == "pending" {
			removedTask.finish()
		}
	}

	runURI := fmt.Sprintf("ahp-automation-run:/%s", id)
	if removedFrom == "pending" || removedFrom == "running" {
		if h.hasAutomationRun(runURI) {
			h.BroadcastAction(runURI, ahptypes.StateAction{
				Value: &ahptypes.AutomationRunLifecycleChangedAction{
					Type: ahptypes.ActionTypeAutomationRunLifecycleChanged,
					Lifecycle: ahptypes.AutomationRunLifecycle{
						Value: &ahptypes.AutomationCancelledRunLifecycle{
							Status:      ahptypes.AutomationRunStatusCancelled,
							CreatedAt:   createdAtStr,
							StartedAt:   startedAtStr,
							CompletedAt: time.Now().UTC().Format(time.RFC3339),
						},
					},
				},
			}, nil)
		}
	}

	h.removeAutomationRunState(runURI)

	if err := h.store.DeleteWorkflowRun(ctx, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if removedFrom == "" {
				return "", store.ErrNotFound
			}
		} else {
			return "", err
		}
	} else if removedFrom == "" {
		removedFrom = "history"
	}

	h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
		"channel": "ahp-automations://",
	})

	return removedFrom, nil
}

func (h *Host) hasAutomationRun(runURI string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, ok := h.automationRuns[runURI]
	return ok
}

func (h *Host) updateAutomationRunSummaryLifecycle(automationURI, runURI string, lc ahptypes.AutomationRunLifecycle) {
	var updatedEntry *ahptypes.AutomationEntry

	h.mu.Lock()
	for i := range h.autoState.Entries {
		if h.autoState.Entries[i].Resource == automationURI {
			for j := range h.autoState.Entries[i].Runs {
				if h.autoState.Entries[i].Runs[j].Resource == runURI {
					h.autoState.Entries[i].Runs[j].Lifecycle = lc
					cp := h.autoState.Entries[i]
					cp.Runs = append([]ahptypes.AutomationRunSummary(nil), h.autoState.Entries[i].Runs...)
					updatedEntry = &cp
					break
				}
			}
			break
		}
	}
	h.mu.Unlock()

	if updatedEntry != nil {
		h.BroadcastAction("ahp-automations://", ahptypes.StateAction{
			Value: &ahptypes.AutomationSetAction{
				Type:       ahptypes.ActionTypeAutomationSet,
				Automation: *updatedEntry,
			},
		}, nil)
	}
}

func (h *Host) removeAutomationRunState(runURI string) {
	var updatedEntries []ahptypes.AutomationEntry

	h.mu.Lock()
	delete(h.automationRuns, runURI)
	for i := range h.autoState.Entries {
		runs := h.autoState.Entries[i].Runs
		for j := range runs {
			if runs[j].Resource == runURI {
				h.autoState.Entries[i].Runs = append(runs[:j], runs[j+1:]...)
				cp := h.autoState.Entries[i]
				cp.Runs = append([]ahptypes.AutomationRunSummary(nil), h.autoState.Entries[i].Runs...)
				updatedEntries = append(updatedEntries, cp)
				break
			}
		}
	}
	h.mu.Unlock()

	for _, ent := range updatedEntries {
		h.BroadcastAction("ahp-automations://", ahptypes.StateAction{
			Value: &ahptypes.AutomationSetAction{
				Type:       ahptypes.ActionTypeAutomationSet,
				Automation: ent,
			},
		}, nil)
	}
}
