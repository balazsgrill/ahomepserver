package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/agent"
	"github.com/balazsgrill/ahomepserver/internal/config"
	"github.com/balazsgrill/ahomepserver/internal/persona"
	"github.com/balazsgrill/ahomepserver/internal/store"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func TestEndUserSessionAndWorkflowIntegration(t *testing.T) {
	// 1. Mock MCP Server
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-mcp-token" {
			http.Error(w, "unauthorized mcp", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result":  map[string]interface{}{"protocolVersion": "2024-11-05"},
			})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]interface{}{
					"tools": []map[string]interface{}{
						{
							"name":        "get_temperature",
							"description": "Reads room temperature",
							"inputSchema": map[string]interface{}{"type": "object"},
						},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]interface{}{
					"content": []map[string]string{
						{"type": "text", "text": "21.5 C"},
					},
				},
			})
		case "prompts/list":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]interface{}{
					"prompts": []map[string]interface{}{
						{
							"name":        "core_memories",
							"description": "Retrieve all active pinned core memories",
							"arguments": []map[string]interface{}{
								{"name": "bucket", "required": false},
							},
						},
					},
				},
			})
		case "prompts/get":
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]interface{}{
					"description": "Active pinned core memories",
					"messages": []map[string]interface{}{
						{
							"role": "user",
							"content": map[string]string{
								"type": "text",
								"text": "### Core Memory Facts\n- **[homelab] Thermostat**: Target temperature is 21.5 C",
							},
						},
					},
				},
			})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mcpSrv.Close()

	// 2. Mock OpenAI-compatible LLM Server
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-llm-token" {
			http.Error(w, "unauthorized llm", http.StatusUnauthorized)
			return
		}
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		if len(req.Messages) == 0 || req.Messages[0].Role != "system" || !strings.Contains(req.Messages[0].Content, "### Core Memory Facts") {
			http.Error(w, "missing hydrated core_memories in system prompt", http.StatusBadRequest)
			return
		}

		hasToolResult := false
		for _, m := range req.Messages {
			if m.Role == "tool" && strings.Contains(m.Content, "21.5 C") {
				hasToolResult = true
			}
		}

		w.Header().Set("Content-Type", "application/json")
		if !hasToolResult {
			// Turn 1: Request MCP tool call
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"choices": []map[string]interface{}{
					{
						"message": map[string]interface{}{
							"role":    "assistant",
							"content": "",
							"tool_calls": []map[string]interface{}{
								{
									"id":   "call_1",
									"type": "function",
									"function": map[string]string{
										"name":      "sensors__get_temperature",
										"arguments": `{"room":"living_room"}`,
									},
								},
							},
						},
					},
				},
			})
			return
		}

		// Turn 2: Return final answer incorporating MCP tool result
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"choices": []map[string]interface{}{
				{
					"message": map[string]interface{}{
						"role":    "assistant",
						"content": "The living room temperature is 21.5 C.",
					},
				},
			},
		})
	}))
	defer llmSrv.Close()

	// 3. Set up persona folder and tokens file
	tmpDir := t.TempDir()
	tokensFile := filepath.Join(tmpDir, "tokens.env")
	_ = os.WriteFile(tokensFile, []byte("TEST_LLM_KEY=secret-llm-token\nTEST_MCP_KEY=secret-mcp-token\n"), 0o600)

	personasDir := filepath.Join(tmpDir, "personas")
	pDir := filepath.Join(personasDir, "homebot")
	_ = os.MkdirAll(filepath.Join(pDir, "skills"), 0o755)
	cfgContent := "id: homebot\nname: HomeBot\nllm:\n  endpoint: " + llmSrv.URL + "\n  model: test-model\n  token_key: TEST_LLM_KEY\nmcp_servers:\n  - name: sensors\n    url: " + mcpSrv.URL + "\n    token_key: TEST_MCP_KEY\n"
	_ = os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgContent), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are HomeBot."), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "skills", "climate.md"), []byte("Check sensors before answering climate questions."), 0o644)

	cfg := &config.Config{
		ListenAddr:   ":0",
		DatabaseURL:  "memory://",
		PersonasDir:  personasDir,
		ScanInterval: time.Minute,
		TokensFile:   tokensFile,
		MaxAgentTurn: 5,
	}
	tokens := config.NewTokenResolver(tokensFile)
	pMgr := persona.NewManager(personasDir, 0, tokens.Reload)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("persona scan failed: %v", err)
	}
	memStore := store.NewMemoryStore()
	runner := agent.NewRunner(tokens, 5)
	srv := New(cfg, tokens, pMgr, memStore, runner)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 4. Test End-User Session Flow
	createBody := `{"persona_id":"homebot","title":"Temp Check"}`
	resp, err := http.Post(ts.URL+"/api/v1/sessions", "application/json", strings.NewReader(createBody))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("create session failed: status=%v err=%v", resp.StatusCode, err)
	}
	var createdSess store.Session
	_ = json.NewDecoder(resp.Body).Decode(&createdSess)
	resp.Body.Close()

	msgBody := `{"content":"What is the living room temperature?"}`
	resp, err = http.Post(ts.URL+"/api/v1/sessions/"+createdSess.ID+"/messages", "application/json", strings.NewReader(msgBody))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("send message failed: status=%v err=%v", resp.StatusCode, err)
	}
	var msgResp struct {
		Reply string `json:"reply"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&msgResp)
	resp.Body.Close()

	if msgResp.Reply != "The living room temperature is 21.5 C." {
		t.Errorf("unexpected reply: %q", msgResp.Reply)
	}

	// 5. Test Automated Workflow Trigger Flow
	wfReq := map[string]interface{}{
		"persona_id":    "homebot",
		"workflow_name": "climate-audit",
		"prompt":        "Run climate check",
		"input":         map[string]interface{}{"zone": "living_room"},
		"async":         false,
	}
	wfBytes, _ := json.Marshal(wfReq)
	resp, err = http.Post(ts.URL+"/api/v1/workflows/trigger", "application/json", bytes.NewReader(wfBytes))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("workflow trigger failed: status=%v err=%v", resp.StatusCode, err)
	}
	var wfRun store.WorkflowRun
	_ = json.NewDecoder(resp.Body).Decode(&wfRun)
	resp.Body.Close()

	if wfRun.Status != "completed" {
		t.Errorf("expected workflow status=completed, got %s (err=%s)", wfRun.Status, wfRun.Error)
	}
	if wfRun.Output != "The living room temperature is 21.5 C." {
		t.Errorf("unexpected workflow output: %q", wfRun.Output)
	}
	if len(wfRun.Steps) < 2 {
		t.Errorf("expected workflow tool call steps to be recorded, got %d", len(wfRun.Steps))
	}
}

func TestUIWithAPIKeyAndLiteralTokenKey(t *testing.T) {
	tmpDir := t.TempDir()
	personasDir := filepath.Join(tmpDir, "personas")
	pDir := filepath.Join(personasDir, "docmanager")
	_ = os.MkdirAll(pDir, 0o755)
	cfgContent := "id: docmanager\nname: Document Manager\nllm:\n  endpoint: http://llm.internal/v1\n  model: openrouter/openrouter/auto\n  token_key: sk_gom_1234567890abcdef\n"
	_ = os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgContent), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are DocManager."), 0o644)

	cfg := &config.Config{
		ListenAddr:   ":0",
		DatabaseURL:  "memory://",
		PersonasDir:  personasDir,
		ScanInterval: time.Minute,
		APIKey:       "super-secret-api-key",
		MaxAgentTurn: 5,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(personasDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	srv := New(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// External request without API key or UI headers should be rejected with 401
	resp, err := http.Get(ts.URL + "/api/v1/personas")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated external request, got %d", resp.StatusCode)
	}

	// Authenticated request with API key should succeed
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/personas", nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for UI request, got %d", resp.StatusCode)
	}
	var payload struct {
		Personas []struct {
			ID               string `json:"id"`
			LLMTokenResolved bool   `json:"llm_token_resolved"`
			LLM              struct {
				TokenKey string `json:"token_key"`
			} `json:"llm"`
		} `json:"personas"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Personas) != 1 || payload.Personas[0].ID != "docmanager" {
		t.Fatalf("expected docmanager persona, got %+v", payload.Personas)
	}
	if !payload.Personas[0].LLMTokenResolved {
		t.Errorf("expected llm_token_resolved=true for literal token_key")
	}
	if payload.Personas[0].LLM.TokenKey == "sk_gom_1234567890abcdef" {
		t.Errorf("expected literal token_key to be masked in API response, got %s", payload.Personas[0].LLM.TokenKey)
	}
}

func TestManualReloadReconcilesRootStateWhenScanUnchanged(t *testing.T) {
	tmpDir := t.TempDir()
	personasDir := filepath.Join(tmpDir, "personas")
	pDir := filepath.Join(personasDir, "homebot")
	if err := os.MkdirAll(pDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgContent := "id: homebot\nname: HomeBot\nllm:\n  endpoint: http://llm.internal/v1\n  model: test-model\nworkflows:\n  - name: daily\n    description: Daily check\n    prompt_template: Run daily check\n"
	if err := os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgContent), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are HomeBot."), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		ListenAddr:   ":0",
		DatabaseURL:  "memory://",
		PersonasDir:  personasDir,
		ScanInterval: time.Minute,
		MaxAgentTurn: 5,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(personasDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	srv := New(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Simulate drifted/stale AHP root state while pMgr already holds the latest scan
	srv.Host().BroadcastAction("ahp-root://", ahptypes.StateAction{
		Value: &ahptypes.RootAgentsChangedAction{
			Type:   ahptypes.ActionTypeRootAgentsChanged,
			Agents: []ahptypes.AgentInfo{},
		},
	}, nil)

	ctx := context.Background()
	staleSnap, err := srv.Host().GetSnapshot(ctx, "ahp-root://")
	if err != nil {
		t.Fatal(err)
	}
	if len(staleSnap.State.Root.Agents) != 0 {
		t.Fatalf("expected 0 agents in stale root snapshot, got %d", len(staleSnap.State.Root.Agents))
	}

	resp, err := http.Post(ts.URL+"/api/v1/personas/reload", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on reload, got %d", resp.StatusCode)
	}
	var reloadResp struct {
		Changed bool `json:"changed"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&reloadResp); err != nil {
		t.Fatal(err)
	}
	if reloadResp.Changed {
		t.Fatalf("expected changed=false when persona files were unchanged")
	}

	reconciledSnap, err := srv.Host().GetSnapshot(ctx, "ahp-root://")
	if err != nil {
		t.Fatal(err)
	}
	if len(reconciledSnap.State.Root.Agents) != 1 || reconciledSnap.State.Root.Agents[0].Provider != "homebot" {
		t.Fatalf("expected homebot in reconciled root snapshot, got %+v", reconciledSnap.State.Root.Agents)
	}
}

func TestUIRescanPersonasAuth(t *testing.T) {
	tmpDir := t.TempDir()
	personasDir := filepath.Join(tmpDir, "personas")
	if err := os.MkdirAll(personasDir, 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		ListenAddr:   ":0",
		DatabaseURL:  "memory://",
		PersonasDir:  personasDir,
		ScanInterval: time.Minute,
		APIKey:       "super-secret-api-key",
		MaxAgentTurn: 5,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(personasDir, 0, nil)
	_, _ = pMgr.Scan()

	srv := New(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Unauthenticated external POST /api/v1/personas/reload -> 401
	resp, err := http.Post(ts.URL+"/api/v1/personas/reload", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated POST reload, got %d", resp.StatusCode)
	}

	// 2. Cross-site POST with spoofed Origin -> 401
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/v1/personas/reload", nil)
	req.Header.Set("Origin", ts.URL)
	req.Header.Set("Sec-Fetch-Site", "cross-site")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for cross-site POST reload, got %d", resp.StatusCode)
	}

	// 3. Same-origin POST with Sec-Fetch-Site: same-origin -> 200
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/api/v1/personas/reload", nil)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for Sec-Fetch-Site: same-origin POST reload, got %d", resp.StatusCode)
	}

	// 4. Plain-HTTP LAN browser POST with Origin matching Host (no Sec-Fetch-Site) -> 200
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/api/v1/personas/reload", nil)
	req.Header.Set("Origin", ts.URL)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for same-origin Origin POST reload, got %d", resp.StatusCode)
	}

	// 5. Same-origin GET /api/v1/workflows/runs with Referer -> 200
	req, _ = http.NewRequest(http.MethodGet, ts.URL+"/api/v1/workflows/runs", nil)
	req.Header.Set("Referer", ts.URL+"/")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for same-origin Referer GET workflow runs, got %d", resp.StatusCode)
	}

	// 6. POST /api/v1/personas/reload with X-API-Key -> 200
	req, _ = http.NewRequest(http.MethodPost, ts.URL+"/api/v1/personas/reload", nil)
	req.Header.Set("X-API-Key", "super-secret-api-key")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for X-API-Key POST reload, got %d", resp.StatusCode)
	}

	// 7. Embedded HTML UI contains apiFetch, error handling in reloadPersonas, and root/agentsChanged handler
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer uiResp.Body.Close()
	if uiResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for GET /, got %d", uiResp.StatusCode)
	}
	htmlBytes, err := io.ReadAll(uiResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	html := string(htmlBytes)
	for _, needle := range []string{"apiFetch", "!res.ok", "root/agentsChanged"} {
		if !strings.Contains(html, needle) {
			t.Errorf("expected embedded UI HTML to contain %q", needle)
		}
	}
}

func TestWorkflowQueueAndDeleteEndpoints(t *testing.T) {
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		prompt := req.Messages[len(req.Messages)-1].Content

		if strings.Contains(prompt, "block-first") {
			close(firstStarted)
			select {
			case <-releaseFirst:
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
						"content": "ok: " + prompt,
					},
				},
			},
		})
	}))
	defer llmSrv.Close()

	tmpDir := t.TempDir()
	personasDir := filepath.Join(tmpDir, "personas")
	pDir := filepath.Join(personasDir, "qbot")
	if err := os.MkdirAll(pDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfgContent := "id: qbot\nname: Queue Bot\nllm:\n  endpoint: " + llmSrv.URL + "\n  model: test-model\n"
	if err := os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgContent), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are QBot."), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		ListenAddr:            ":0",
		DatabaseURL:           "memory://",
		PersonasDir:           personasDir,
		ScanInterval:          time.Minute,
		APIKey:                "queue-api-key",
		MaxAgentTurn:          5,
		AutomationConcurrency: 1,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(personasDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatal(err)
	}
	srv := New(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))
	t.Cleanup(srv.Host().Close)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Unauthenticated queue request -> 401
	unauthResp, err := http.Get(ts.URL + "/api/v1/workflows/queue")
	if err != nil {
		t.Fatal(err)
	}
	unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 for unauthenticated queue request, got %d", unauthResp.StatusCode)
	}

	doJSON := func(method, path string, body string, headers map[string]string) *http.Response {
		t.Helper()
		var bodyReader io.Reader
		if body != "" {
			bodyReader = strings.NewReader(body)
		}
		req, _ := http.NewRequest(method, ts.URL+path, bodyReader)
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", method, path, err)
		}
		return resp
	}

	apiHdr := map[string]string{"X-API-Key": "queue-api-key"}
	uiHdr := map[string]string{"Sec-Fetch-Site": "same-origin"}

	// Trigger 2 async runs: first blocks, second sits in pending queue
	r1 := doJSON(http.MethodPost, "/api/v1/workflows/trigger", `{"persona_id":"qbot","workflow_name":"wf1","prompt":"block-first","async":true}`, apiHdr)
	if r1.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for trigger 1, got %d", r1.StatusCode)
	}
	var run1 store.WorkflowRun
	_ = json.NewDecoder(r1.Body).Decode(&run1)
	r1.Body.Close()

	select {
	case <-firstStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first workflow to start")
	}

	r2 := doJSON(http.MethodPost, "/api/v1/workflows/trigger", `{"persona_id":"qbot","workflow_name":"wf2","prompt":"queued-second","async":true}`, apiHdr)
	if r2.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 for trigger 2, got %d", r2.StatusCode)
	}
	var run2 store.WorkflowRun
	_ = json.NewDecoder(r2.Body).Decode(&run2)
	r2.Body.Close()

	// Inspect queue via same-origin UI header
	qResp := doJSON(http.MethodGet, "/api/v1/workflows/queue", "", uiHdr)
	if qResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for GET /api/v1/workflows/queue, got %d", qResp.StatusCode)
	}
	var qSnap struct {
		Concurrency int `json:"concurrency"`
		Running     []struct {
			ID string `json:"id"`
		} `json:"running"`
		Pending []struct {
			ID       string `json:"id"`
			Position int    `json:"position"`
		} `json:"pending"`
	}
	if err := json.NewDecoder(qResp.Body).Decode(&qSnap); err != nil {
		t.Fatal(err)
	}
	qResp.Body.Close()

	if qSnap.Concurrency != 1 || len(qSnap.Running) != 1 || qSnap.Running[0].ID != run1.ID {
		t.Fatalf("unexpected running queue snapshot: %+v", qSnap)
	}
	if len(qSnap.Pending) != 1 || qSnap.Pending[0].ID != run2.ID || qSnap.Pending[0].Position != 1 {
		t.Fatalf("unexpected pending queue snapshot: %+v", qSnap)
	}

	// Remove pending run2 via DELETE
	delPending := doJSON(http.MethodDelete, "/api/v1/workflows/runs/"+run2.ID, "", uiHdr)
	if delPending.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deleting pending run, got %d", delPending.StatusCode)
	}
	var delBody struct {
		RemovedFrom string `json:"removed_from"`
	}
	_ = json.NewDecoder(delPending.Body).Decode(&delBody)
	delPending.Body.Close()
	if delBody.RemovedFrom != "pending" {
		t.Fatalf("expected removed_from=pending, got %q", delBody.RemovedFrom)
	}

	// Release first run and wait for completion, then delete from history
	close(releaseFirst)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		getResp := doJSON(http.MethodGet, "/api/v1/workflows/runs/"+run1.ID, "", apiHdr)
		var cur store.WorkflowRun
		_ = json.NewDecoder(getResp.Body).Decode(&cur)
		getResp.Body.Close()
		if cur.Status == "completed" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	delHist := doJSON(http.MethodDelete, "/api/v1/workflows/runs/"+run1.ID, "", apiHdr)
	if delHist.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 deleting history run, got %d", delHist.StatusCode)
	}
	delHist.Body.Close()

	// Deleting unknown ID returns 404
	delMissing := doJSON(http.MethodDelete, "/api/v1/workflows/runs/does-not-exist", "", apiHdr)
	delMissing.Body.Close()
	if delMissing.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 deleting missing run, got %d", delMissing.StatusCode)
	}

	// Embedded UI HTML includes Automation Task Queue elements and handlers
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer uiResp.Body.Close()
	htmlBytes, err := io.ReadAll(uiResp.Body)
	if err != nil {
		t.Fatal(err)
	}
	html := string(htmlBytes)
	for _, needle := range []string{"automationQueueList", "/api/v1/workflows/queue", "removeWorkflowRun", "automation/queueChanged", "generateUUID", "snap.state.session || snap.state", "snap.state.chat || snap.state", "chat/activityChanged", "p.kind === 'error'"} {
		if !strings.Contains(html, needle) {
			t.Errorf("expected embedded UI HTML to contain %q", needle)
		}
	}
	if strings.Contains(html, "const sessionId = crypto.randomUUID()") {
		t.Errorf("embedded UI HTML must not call unguarded crypto.randomUUID()")
	}
}


