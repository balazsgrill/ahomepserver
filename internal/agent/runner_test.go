package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/config"
	"github.com/balazsgrill/ahomepserver/internal/persona"
	"github.com/balazsgrill/ahomepserver/internal/store"
)

func TestRunnerLLMTimeoutConfigurable(t *testing.T) {
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(150 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Completed after slow generation.",
					},
				},
			},
		})
	}))
	defer slowSrv.Close()

	tokens := config.NewTokenResolver("")

	// 1. Default timeout is 90s when omitted
	defaultRunner := NewRunner(tokens, 5)
	if defaultRunner.LLMTimeout() != DefaultLLMTimeout {
		t.Fatalf("expected default LLM timeout %v, got %v", DefaultLLMTimeout, defaultRunner.LLMTimeout())
	}

	p := &persona.Persona{
		ID:   "slow-bot",
		Name: "Slow Bot",
		LLM: persona.LLMConfig{
			Endpoint: slowSrv.URL,
			Model:    "local-phone-model",
		},
	}
	history := []store.Message{
		{
			ID:      "msg-1",
			Role:    "user",
			Content: "Hello",
		},
	}

	// 2. Short runner timeout (50ms) times out before 150ms response arrives
	shortRunner := NewRunner(tokens, 5, 50*time.Millisecond)
	_, _, err := shortRunner.RunTurn(context.Background(), p, "sess-short", history, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded with 50ms LLM timeout, got: %v", err)
	}

	// 3. Configured longer runner timeout (500ms) succeeds
	longRunner := NewRunner(tokens, 5, 500*time.Millisecond)
	_, reply, err := longRunner.RunTurn(context.Background(), p, "sess-long", history, nil)
	if err != nil {
		t.Fatalf("expected 500ms LLM timeout to succeed, got err: %v", err)
	}
	if reply != "Completed after slow generation." {
		t.Fatalf("unexpected reply: %q", reply)
	}

	// 4. Per-persona LLM.Timeout overrides a short runner timeout
	pOverride := &persona.Persona{
		ID:   "slow-bot-override",
		Name: "Slow Bot Override",
		LLM: persona.LLMConfig{
			Endpoint: slowSrv.URL,
			Model:    "local-phone-model",
			Timeout:  "500ms",
		},
	}
	_, reply, err = shortRunner.RunTurn(context.Background(), pOverride, "sess-override", history, nil)
	if err != nil {
		t.Fatalf("expected persona LLM timeout override to succeed, got err: %v", err)
	}
	if reply != "Completed after slow generation." {
		t.Fatalf("unexpected reply with persona override: %q", reply)
	}
}

