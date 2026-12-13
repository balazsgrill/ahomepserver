package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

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

func TestTruncateToolOutput(t *testing.T) {
	// 1. Shorter or equal to limit -> unchanged
	out, truncated := truncateToolOutput("hello world", 11)
	if truncated || out != "hello world" {
		t.Fatalf("expected unchanged output at exact limit, got truncated=%v out=%q", truncated, out)
	}

	// 2. Exceeds limit -> keeps head + truncation marker + tail within limit
	input := "HEAD_START_" + strings.Repeat("a", 500) + "_TAIL_END"
	out, truncated = truncateToolOutput(input, 200)
	if !truncated {
		t.Fatalf("expected truncated=true")
	}
	if rc := utf8.RuneCountInString(out); rc > 200 {
		t.Fatalf("expected rune count <= 200, got %d", rc)
	}
	if !strings.HasPrefix(out, "HEAD_START_") {
		t.Errorf("expected head preserved, got prefix %q", out[:min(20, len(out))])
	}
	if !strings.HasSuffix(out, "_TAIL_END") {
		t.Errorf("expected tail preserved, got suffix %q", out[max(0, len(out)-20):])
	}
	if !strings.Contains(out, "... [truncated ") || !strings.Contains(out, " total] ...") {
		t.Errorf("expected truncation marker, got %q", out)
	}

	// 3. Multi-byte UTF-8 input stays valid UTF-8 and respects rune limit
	utf8Input := strings.Repeat("áéíóöő🚀", 100)
	out, truncated = truncateToolOutput(utf8Input, 150)
	if !truncated {
		t.Fatalf("expected truncated=true for multi-byte UTF-8 input")
	}
	if !utf8.ValidString(out) {
		t.Fatalf("expected valid UTF-8 after truncation")
	}
	if rc := utf8.RuneCountInString(out); rc > 150 {
		t.Fatalf("expected rune count <= 150, got %d", rc)
	}

	// 4. Very small maxChars smaller than marker length still respects maxChars and UTF-8
	out, truncated = truncateToolOutput(utf8Input, 10)
	if !truncated || !utf8.ValidString(out) || utf8.RuneCountInString(out) > 10 {
		t.Fatalf("unexpected small limit result: truncated=%v valid=%v runes=%d", truncated, utf8.ValidString(out), utf8.RuneCountInString(out))
	}

	// 5. maxChars == 0 disables truncation
	out, truncated = truncateToolOutput(input, 0)
	if truncated || out != input {
		t.Fatalf("expected truncation disabled when maxChars==0, got truncated=%v len=%d", truncated, len(out))
	}
}

func TestRunnerCapsMCPToolOutput(t *testing.T) {
	largePayload := "HEAD_MARKER:" + strings.Repeat("x", 2000) + ":TAIL_MARKER"

	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"protocolVersion": "2024-11-05"},
			})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "dump_logs",
							"description": "Dumps large logs",
							"inputSchema": map[string]any{"type": "object"},
						},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]string{
						{"type": "text", "text": largePayload},
					},
				},
			})
		case "prompts/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]any{"prompts": []any{}},
			})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mcpSrv.Close()

	var observedToolContent string
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		hasTool := false
		for _, m := range req.Messages {
			if m.Role == "tool" {
				hasTool = true
				observedToolContent = m.Content
			}
		}

		w.Header().Set("Content-Type", "application/json")
		if !hasTool {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"message": map[string]any{
							"role":    "assistant",
							"content": "",
							"tool_calls": []map[string]any{
								{
									"id":   "call_dump",
									"type": "function",
									"function": map[string]string{
										"name":      "logs__dump_logs",
										"arguments": `{}`,
									},
								},
							},
						},
					},
				},
			})
			return
		}

		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{
				{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Logs reviewed.",
					},
				},
			},
		})
	}))
	defer llmSrv.Close()

	tokens := config.NewTokenResolver("")
	runner := NewRunner(tokens, 5)
	if runner.MaxToolOutputChars() != DefaultMaxToolOutputChars {
		t.Fatalf("expected default MaxToolOutputChars=%d, got %d", DefaultMaxToolOutputChars, runner.MaxToolOutputChars())
	}

	p := &persona.Persona{
		ID:   "log-bot",
		Name: "Log Bot",
		LLM: persona.LLMConfig{
			Endpoint: llmSrv.URL,
			Model:    "test-model",
		},
		MCPServers: []persona.MCPServerConfig{
			{
				Name: "logs",
				URL:  mcpSrv.URL,
			},
		},
	}
	history := []store.Message{{ID: "u1", Role: "user", Content: "Check logs"}}

	// 1. Runner-level cap (300 chars) caps LLM input, generated store.Message, and tool_result event
	runner.SetMaxToolOutputChars(300)
	var eventOutput string
	generated, reply, err := runner.RunTurn(context.Background(), p, "sess-1", history, func(ev Event) {
		if ev.Type == "tool_result" {
			eventOutput = ev.Output
		}
	})
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if reply != "Logs reviewed." {
		t.Fatalf("unexpected reply: %q", reply)
	}

	var storedToolContent string
	for _, m := range generated {
		if m.Role == "tool" {
			storedToolContent = m.Content
		}
	}

	for name, val := range map[string]string{
		"llm_message":   observedToolContent,
		"store_message": storedToolContent,
		"event_output":  eventOutput,
	} {
		if rc := utf8.RuneCountInString(val); rc > 300 {
			t.Errorf("%s exceeded 300 runes: %d", name, rc)
		}
		if !strings.Contains(val, "HEAD_MARKER:") || !strings.Contains(val, ":TAIL_MARKER") || !strings.Contains(val, "[truncated") {
			t.Errorf("%s missing expected head/tail/truncation marker: %q", name, val)
		}
	}

	// 2. Per-MCP-server MaxOutputChars (500) overrides runner cap (300)
	pOverride := &persona.Persona{
		ID:   "log-bot",
		Name: "Log Bot",
		LLM: persona.LLMConfig{
			Endpoint: llmSrv.URL,
			Model:    "test-model",
		},
		MCPServers: []persona.MCPServerConfig{
			{
				Name:           "logs",
				URL:            mcpSrv.URL,
				MaxOutputChars: 500,
			},
		},
	}
	observedToolContent = ""
	_, _, err = runner.RunTurn(context.Background(), pOverride, "sess-2", history, nil)
	if err != nil {
		t.Fatalf("RunTurn override failed: %v", err)
	}
	if rc := utf8.RuneCountInString(observedToolContent); rc <= 300 || rc > 500 {
		t.Fatalf("expected per-MCP override output in (300, 500] runes, got %d", rc)
	}

	// 3. SetMaxToolOutputChars(0) disables truncation
	runner.SetMaxToolOutputChars(0)
	observedToolContent = ""
	_, _, err = runner.RunTurn(context.Background(), p, "sess-3", history, nil)
	if err != nil {
		t.Fatalf("RunTurn unlimited failed: %v", err)
	}
	if observedToolContent != largePayload {
		t.Fatalf("expected full untruncated payload when cap is 0, got len=%d (want %d)", len(observedToolContent), len(largePayload))
	}
}

func TestRunnerFailsOnEmptyContentWithoutToolCalls(t *testing.T) {
	tokens := config.NewTokenResolver("")
	history := []store.Message{{ID: "u1", Role: "user", Content: "Triage alert"}}

	t.Run("reasoning exhausted max_tokens", func(t *testing.T) {
		llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"finish_reason": "length",
						"message": map[string]any{
							"role":              "assistant",
							"content":           "",
							"reasoning_content": "Thinking Process: analyzing...",
						},
					},
				},
			})
		}))
		defer llmSrv.Close()

		p := &persona.Persona{
			ID:   "reason-bot",
			Name: "Reason Bot",
			LLM:  persona.LLMConfig{Endpoint: llmSrv.URL, Model: "qwen-thinking"},
		}
		_, _, err := NewRunner(tokens, 5).RunTurn(context.Background(), p, "sess-empty-reason", history, nil)
		if err == nil {
			t.Fatalf("expected error on empty content with reasoning_content, got nil")
		}
		for _, want := range []string{"empty content", "length", "reasoning_chars="} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("expected error %q to contain %q", err.Error(), want)
			}
		}
	})

	t.Run("empty content stop", func(t *testing.T) {
		llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{
					{
						"finish_reason": "stop",
						"message": map[string]any{
							"role":    "assistant",
							"content": "   ",
						},
					},
				},
			})
		}))
		defer llmSrv.Close()

		p := &persona.Persona{
			ID:   "empty-bot",
			Name: "Empty Bot",
			LLM:  persona.LLMConfig{Endpoint: llmSrv.URL, Model: "empty-model"},
		}
		_, _, err := NewRunner(tokens, 5).RunTurn(context.Background(), p, "sess-empty-stop", history, nil)
		if err == nil {
			t.Fatalf("expected error on empty content, got nil")
		}
		for _, want := range []string{"empty content", "stop"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("expected error %q to contain %q", err.Error(), want)
			}
		}
	})
}

