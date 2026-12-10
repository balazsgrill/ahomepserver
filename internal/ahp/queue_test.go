package ahp_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/agent"
	"github.com/balazsgrill/ahomepserver/internal/ahp"
	"github.com/balazsgrill/ahomepserver/internal/config"
	"github.com/balazsgrill/ahomepserver/internal/persona"
	"github.com/balazsgrill/ahomepserver/internal/store"
)

func setupQueueTestHost(t *testing.T, llmHandler http.HandlerFunc, concurrency int) (*ahp.Host, *persona.Persona, store.Store) {
	t.Helper()

	llmSrv := httptest.NewServer(llmHandler)
	t.Cleanup(llmSrv.Close)

	tempDir := t.TempDir()
	pDir := filepath.Join(tempDir, "queue-bot")
	if err := os.MkdirAll(pDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgYAML := "id: queue-bot\nname: Queue Bot\nllm:\n  endpoint: " + llmSrv.URL + "\n  model: test-model\n"
	if err := os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are Queue Bot."), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		DatabaseURL:           "memory://",
		PersonasDir:           tempDir,
		MaxAgentTurn:          5,
		AutomationConcurrency: concurrency,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	p, ok := pMgr.Get("queue-bot")
	if !ok {
		t.Fatalf("queue-bot not loaded")
	}

	st := store.NewMemoryStore()
	runner := agent.NewRunner(tokens, 5)
	host := ahp.NewHost(cfg, tokens, pMgr, st, runner)
	t.Cleanup(host.Close)

	return host, p, st
}

func TestAutomationQueueFIFOAndRemovePending(t *testing.T) {
	task1Started := make(chan struct{})
	releaseTask1 := make(chan struct{})

	var mu sync.Mutex
	var executed []string

	host, p, st := setupQueueTestHost(t, func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := req.Messages[len(req.Messages)-1].Content

		mu.Lock()
		executed = append(executed, prompt)
		mu.Unlock()

		if strings.Contains(prompt, "task-1") {
			close(task1Started)
			select {
			case <-releaseTask1:
			case <-r.Context().Done():
				return
			}
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "done: " + prompt,
					},
				},
			},
		})
	}, 1)

	ctx := context.Background()
	enqueue := func(id, prompt string) *store.WorkflowRun {
		run := &store.WorkflowRun{
			ID:           id,
			PersonaID:    p.ID,
			WorkflowName: "wf-" + id,
			Prompt:       prompt,
			CreatedAt:    time.Now().UTC(),
		}
		out, err := host.EnqueueWorkflowRun(ctx, p, run, true)
		if err != nil {
			t.Fatalf("EnqueueWorkflowRun(%s) failed: %v", id, err)
		}
		return out
	}

	run1 := enqueue("run-1", "task-1")
	select {
	case <-task1Started:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for task-1 to start")
	}

	run2 := enqueue("run-2", "task-2")
	run3 := enqueue("run-3", "task-3")

	snap := host.AutomationQueueSnapshot()
	if snap.Concurrency != 1 {
		t.Fatalf("expected concurrency=1, got %d", snap.Concurrency)
	}
	if len(snap.Running) != 1 || snap.Running[0].ID != run1.ID {
		t.Fatalf("expected run-1 running, got %+v", snap.Running)
	}
	if len(snap.Pending) != 2 || snap.Pending[0].ID != run2.ID || snap.Pending[0].Position != 1 || snap.Pending[1].ID != run3.ID || snap.Pending[1].Position != 2 {
		t.Fatalf("expected [run-2 (#1), run-3 (#2)] pending in FIFO order, got %+v", snap.Pending)
	}

	// Remove pending run-2 before it starts
	removedFrom, err := host.RemoveAutomationRun(ctx, run2.ID)
	if err != nil {
		t.Fatalf("RemoveAutomationRun(run-2) failed: %v", err)
	}
	if removedFrom != "pending" {
		t.Fatalf("expected removedFrom=pending, got %q", removedFrom)
	}

	if _, err := st.GetWorkflowRun(ctx, run2.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected run-2 deleted from store, got err=%v", err)
	}

	snap = host.AutomationQueueSnapshot()
	if len(snap.Pending) != 1 || snap.Pending[0].ID != run3.ID || snap.Pending[0].Position != 1 {
		t.Fatalf("expected [run-3 (#1)] pending after removing run-2, got %+v", snap.Pending)
	}

	// Release task-1 and wait for run-1 and run-3 to complete
	close(releaseTask1)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r1, _ := st.GetWorkflowRun(ctx, run1.ID)
		r3, _ := st.GetWorkflowRun(ctx, run3.ID)
		if r1 != nil && r1.Status == "completed" && r3 != nil && r3.Status == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	r3, err := st.GetWorkflowRun(ctx, run3.ID)
	if err != nil || r3.Status != "completed" {
		t.Fatalf("expected run-3 completed, got %+v err=%v", r3, err)
	}

	mu.Lock()
	gotExecuted := append([]string(nil), executed...)
	mu.Unlock()
	if len(gotExecuted) != 2 || gotExecuted[0] != "task-1" || gotExecuted[1] != "task-3" {
		t.Fatalf("expected FIFO execution [task-1 task-3] with task-2 skipped, got %v", gotExecuted)
	}
}

func TestAutomationQueueRemoveRunningCancelsInFlight(t *testing.T) {
	slowStarted := make(chan struct{})
	slowCancelled := make(chan struct{})

	host, p, st := setupQueueTestHost(t, func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := req.Messages[len(req.Messages)-1].Content

		if strings.Contains(prompt, "slow-task") {
			close(slowStarted)
			<-r.Context().Done()
			close(slowCancelled)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "next done",
					},
				},
			},
		})
	}, 1)

	ctx := context.Background()
	slowRun, err := host.EnqueueWorkflowRun(ctx, p, &store.WorkflowRun{
		ID:           "slow-run",
		PersonaID:    p.ID,
		WorkflowName: "slow-wf",
		Prompt:       "slow-task",
		CreatedAt:    time.Now().UTC(),
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case <-slowStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slow-run to start")
	}

	nextRun, err := host.EnqueueWorkflowRun(ctx, p, &store.WorkflowRun{
		ID:           "next-run",
		PersonaID:    p.ID,
		WorkflowName: "next-wf",
		Prompt:       "next-task",
		CreatedAt:    time.Now().UTC(),
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	removedFrom, err := host.RemoveAutomationRun(ctx, slowRun.ID)
	if err != nil {
		t.Fatalf("RemoveAutomationRun(slow-run) failed: %v", err)
	}
	if removedFrom != "running" {
		t.Fatalf("expected removedFrom=running, got %q", removedFrom)
	}

	select {
	case <-slowCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slow-run HTTP context cancellation")
	}

	// Wait for next-run to complete
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		nr, _ := st.GetWorkflowRun(ctx, nextRun.ID)
		if nr != nil && nr.Status == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	nr, err := st.GetWorkflowRun(ctx, nextRun.ID)
	if err != nil || nr.Status != "completed" {
		t.Fatalf("expected next-run completed after removing slow-run, got %+v err=%v", nr, err)
	}

	// Unwinding worker must NOT recreate or resurrect slow-run in store
	if _, err := st.GetWorkflowRun(ctx, slowRun.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected slow-run to stay deleted from store, got err=%v", err)
	}
}

