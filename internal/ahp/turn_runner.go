package ahp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/agent"
	"github.com/balazsgrill/ahomepserver/internal/store"
	"github.com/google/uuid"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func (h *Host) executeChatTurn(ctx context.Context, chatURI string, turnAction *ahptypes.ChatTurnStartedAction) {
	h.mu.RLock()
	sessionURI, ok := h.chatToSession[chatURI]
	var provider string
	if ok {
		if sess, exists := h.sessions[sessionURI]; exists {
			provider = sess.Provider
		}
	}
	h.mu.RUnlock()

	sessionID := strings.TrimPrefix(sessionURI, "ahp-session:/")
	if sessionID == "" {
		sessionID = strings.TrimPrefix(chatURI, "ahp-chat:/")
	}

	p, found := h.personas.Get(provider)
	if !found {
		all := h.personas.List()
		if len(all) > 0 {
			p = all[0]
		}
	}
	if p == nil {
		h.BroadcastAction(chatURI, ahptypes.StateAction{
			Value: &ahptypes.ChatErrorAction{
				Type:     ahptypes.ActionTypeChatError,
				TurnId:   turnAction.TurnId,
				Duration: 0,
				Part: ahptypes.ErrorResponsePart{
					Kind: ahptypes.ResponsePartKindError,
					Error: ahptypes.ErrorInfo{
						Message: fmt.Sprintf("persona/provider %q not found", provider),
					},
				},
			},
		}, nil)
		return
	}

	// 1. Persist user message to store
	now := time.Now().UTC()
	userMsg := store.Message{
		ID:        turnAction.TurnId,
		SessionID: sessionID,
		Role:      "user",
		Content:   turnAction.Message.Text,
		CreatedAt: now,
	}
	_ = h.store.AddMessage(ctx, &userMsg)

	// Fetch conversation history from store
	var history []store.Message
	if storedSess, err := h.store.GetSession(ctx, sessionID); err == nil && storedSess != nil {
		history = storedSess.Messages
	}

	// 2. Open markdown response part for assistant
	partID := fmt.Sprintf("part-%s", uuid.NewString()[:8])
	h.BroadcastAction(chatURI, ahptypes.StateAction{
		Value: &ahptypes.ChatResponsePartAction{
			Type:   ahptypes.ActionTypeChatResponsePart,
			TurnId: turnAction.TurnId,
			Part: ahptypes.ResponsePart{
				Value: &ahptypes.MarkdownResponsePart{
					Kind:    ahptypes.ResponsePartKindMarkdown,
					Id:      partID,
					Content: "",
				},
			},
		},
	}, nil)

	startTime := time.Now()
	var currentToolID string
	var currentToolName string

	onEvent := func(ev agent.Event) {
		switch ev.Type {
		case "assistant_message":
			if ev.Content != "" {
				h.BroadcastAction(chatURI, ahptypes.StateAction{
					Value: &ahptypes.ChatDeltaAction{
						Type:    ahptypes.ActionTypeChatDelta,
						TurnId:  turnAction.TurnId,
						PartId:  partID,
						Content: ev.Content,
					},
				}, nil)
			}
		case "tool_call":
			currentToolID = fmt.Sprintf("tc-%s-%s", ev.Name, uuid.NewString()[:8])
			currentToolName = ev.Name
			h.BroadcastAction(chatURI, ahptypes.StateAction{
				Value: &ahptypes.ChatToolCallStartAction{
					Type:        ahptypes.ActionTypeChatToolCallStart,
					TurnId:      turnAction.TurnId,
					ToolCallId:  currentToolID,
					ToolName:    ev.Name,
					DisplayName: ev.Name,
				},
			}, nil)

			h.BroadcastAction(chatURI, ahptypes.StateAction{
				Value: &ahptypes.ChatToolCallReadyAction{
					Type:              ahptypes.ActionTypeChatToolCallReady,
					TurnId:            turnAction.TurnId,
					ToolCallId:        currentToolID,
					InvocationMessage: ahptypes.NewStringOrMarkdownPlain(fmt.Sprintf("Running tool %s...", ev.Name)),
					ToolInput:         &ahptypes.ToolInput{Inline: ptr(ev.Input)},
				},
			}, nil)

		case "tool_result":
			tcID := currentToolID
			if tcID == "" {
				tcID = fmt.Sprintf("tc-%s-%s", ev.Name, uuid.NewString()[:8])
			}
			h.BroadcastAction(chatURI, ahptypes.StateAction{
				Value: &ahptypes.ChatToolCallCompleteAction{
					Type:       ahptypes.ActionTypeChatToolCallComplete,
					TurnId:     turnAction.TurnId,
					ToolCallId: tcID,
					Result: ahptypes.ToolCallResult{
						Success:          !strings.HasPrefix(ev.Output, "Error"),
						PastTenseMessage: ahptypes.NewStringOrMarkdownPlain(fmt.Sprintf("Completed %s", currentToolName)),
						Content: []ahptypes.ToolResultContent{
							{
								Value: &ahptypes.ToolResultTextContent{
									Type: ahptypes.ToolResultContentTypeText,
									Text: ev.Output,
								},
							},
						},
					},
				},
			}, nil)
			currentToolID = ""
		}
	}

	generated, _, err := h.runner.RunTurn(ctx, p, sessionID, history, onEvent)
	durationMs := time.Since(startTime).Milliseconds()

	if err != nil {
		h.BroadcastAction(chatURI, ahptypes.StateAction{
			Value: &ahptypes.ChatErrorAction{
				Type:     ahptypes.ActionTypeChatError,
				TurnId:   turnAction.TurnId,
				Duration: durationMs,
				Part: ahptypes.ErrorResponsePart{
					Kind: ahptypes.ResponsePartKindError,
					Error: ahptypes.ErrorInfo{
						Message: err.Error(),
					},
				},
			},
		}, nil)
		return
	}

	// Persist generated assistant & tool messages to store
	for _, m := range generated {
		_ = h.store.AddMessage(ctx, &m)
	}

	// Broadcast ChatTurnCompleteAction
	h.BroadcastAction(chatURI, ahptypes.StateAction{
		Value: &ahptypes.ChatTurnCompleteAction{
			Type:     ahptypes.ActionTypeChatTurnComplete,
			TurnId:   turnAction.TurnId,
			Duration: durationMs,
		},
	}, nil)

	// Broadcast root/sessionSummaryChanged so session list stays up to date
	h.BroadcastNotification("ahp-root://", "root/sessionSummaryChanged", ahptypes.SessionSummaryChangedParams{
		Channel: "ahp-root://",
		Session: sessionURI,
		Changes: ahptypes.PartialSessionSummary{
			ModifiedAt: ptr(time.Now().UTC().Format(time.RFC3339)),
			Status:     ptr(ahptypes.SessionStatusIdle),
		},
	})
}

// TriggerAutomation starts an automated workflow run, returning its ahp-automation-run:/<id> URI.
func (h *Host) TriggerAutomation(
	ctx context.Context,
	automationURI string,
	inputPayload map[string]any,
	triggerSource string,
) (string, error) {
	h.mu.RLock()
	var targetEntry *ahptypes.AutomationEntry
	for i := range h.autoState.Entries {
		if h.autoState.Entries[i].Resource == automationURI {
			targetEntry = &h.autoState.Entries[i]
			break
		}
	}
	h.mu.RUnlock()

	if targetEntry == nil {
		return "", fmt.Errorf("automation not found: %s", automationURI)
	}

	provider := ""
	if targetEntry.Definition.Session.Provider != nil {
		provider = *targetEntry.Definition.Session.Provider
	}
	p, ok := h.personas.Get(provider)
	if !ok {
		all := h.personas.List()
		if len(all) > 0 {
			p = all[0]
		}
	}
	if p == nil {
		return "", fmt.Errorf("persona %q not found for automation", provider)
	}

	runID := uuid.NewString()
	runURI := fmt.Sprintf("ahp-automation-run:/%s", runID)
	now := time.Now().UTC()
	nowStr := now.Format(time.RFC3339)

	prompt := targetEntry.Definition.Message.Text
	if len(inputPayload) > 0 {
		payloadJSON, _ := json.MarshalIndent(inputPayload, "", "  ")
		prompt = fmt.Sprintf("%s\n\nIncoming Trigger Payload:\n```json\n%s\n```", strings.TrimSpace(prompt), string(payloadJSON))
	}

	// Create and persist store.WorkflowRun in pending state
	stRun := &store.WorkflowRun{
		ID:            runID,
		PersonaID:     p.ID,
		WorkflowName:  targetEntry.Definition.Title,
		TriggerSource: triggerSource,
		InputPayload:  inputPayload,
		Prompt:        prompt,
		Status:        "pending",
		CreatedAt:     now,
	}
	if err := h.store.CreateWorkflowRun(ctx, stRun); err != nil {
		return "", err
	}

	// Create in-memory AutomationRunState
	runState := &ahptypes.AutomationRunState{
		Resource:   runURI,
		Automation: automationURI,
		Origin: ahptypes.AutomationRunOrigin{
			Value: &ahptypes.AutomationManualRunOrigin{
				Kind: "manual",
			},
		},
		Lifecycle: ahptypes.AutomationRunLifecycle{
			Value: &ahptypes.AutomationPendingRunLifecycle{
				Status:    ahptypes.AutomationRunStatusPending,
				CreatedAt: nowStr,
			},
		},
		Sessions: []string{},
	}

	var entryCopy *ahptypes.AutomationEntry
	h.mu.Lock()
	h.automationRuns[runURI] = runState
	summary := ahptypes.AutomationRunSummary{
		Resource:   runURI,
		Automation: automationURI,
		Origin:     runState.Origin,
		Lifecycle:  runState.Lifecycle,
	}
	for i := range h.autoState.Entries {
		if h.autoState.Entries[i].Resource == automationURI {
			h.autoState.Entries[i].Runs = append([]ahptypes.AutomationRunSummary{summary}, h.autoState.Entries[i].Runs...)
			cp := h.autoState.Entries[i]
			cp.Runs = append([]ahptypes.AutomationRunSummary(nil), h.autoState.Entries[i].Runs...)
			entryCopy = &cp
			break
		}
	}
	h.mu.Unlock()

	if entryCopy != nil {
		// Broadcast automation/set on catalogue
		h.BroadcastAction("ahp-automations://", ahptypes.StateAction{
			Value: &ahptypes.AutomationSetAction{
				Type:       ahptypes.ActionTypeAutomationSet,
				Automation: *entryCopy,
			},
		}, nil)
	}

	if _, err := h.queue.enqueue(p, stRun, automationURI, runURI); err != nil {
		return "", err
	}

	h.BroadcastNotification("ahp-automations://", "automation/queueChanged", map[string]any{
		"channel": "ahp-automations://",
	})

	return runURI, nil
}
