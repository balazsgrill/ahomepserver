package ahp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/balazsgrill/ahomepserver/internal/agent"
	"github.com/balazsgrill/ahomepserver/internal/ahp"
	"github.com/balazsgrill/ahomepserver/internal/config"
	"github.com/balazsgrill/ahomepserver/internal/persona"
	"github.com/balazsgrill/ahomepserver/internal/store"
	"github.com/coder/websocket"
	"github.com/go-git/go-git/v5"
	"github.com/go-git/go-git/v5/plumbing/object"
	"github.com/google/uuid"
	ahpsdk "github.com/microsoft/agent-host-protocol/clients/go/ahp"
	"github.com/microsoft/agent-host-protocol/clients/go/ahptypes"
)

func ptr[T any](v T) *T {
	return &v
}

func setupTestAHP(t *testing.T) (*httptest.Server, *ahp.Host) {
	t.Helper()

	// 1. Mock LLM Server
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"choices": []map[string]interface{}{
				{
					"message": map[string]interface{}{
						"role":    "assistant",
						"content": "Hello from AHP test agent!",
					},
				},
			},
		})
	}))
	t.Cleanup(llmSrv.Close)

	// 2. Temp personas directory
	tempDir := t.TempDir()
	pDir := filepath.Join(tempDir, "test-bot")
	_ = os.MkdirAll(filepath.Join(pDir, "skills"), 0o755)

	cfgContent := fmt.Sprintf(`
id: test-bot
name: Test Bot
description: AHP Test Assistant
llm:
  endpoint: %s
  model: test-model
  token_key: TEST_TOKEN
workflows:
  - name: test-flow
    description: Test workflow description
    prompt_template: Run test flow
`, llmSrv.URL)
	_ = os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgContent), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are a test assistant."), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "skills", "diagnostics.md"), []byte("# Diagnostics skill"), 0o644)

	cfg := &config.Config{
		DatabaseURL:  "memory://",
		PersonasDir:  tempDir,
		ScanInterval: time.Minute,
		MaxAgentTurn: 5,
	}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	st := store.NewMemoryStore()
	runner := agent.NewRunner(tokens, 5)
	host := ahp.NewHost(cfg, tokens, pMgr, st, runner)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	return ts, host
}

// wsRPC is a test helper for sending and receiving JSON-RPC 2.0 messages over WebSocket.
type wsRPC struct {
	conn   *websocket.Conn
	nextID uint64
	inbox  chan *ahptypes.JsonRpcMessage
}

func newWSRPC(ctx context.Context, wsURL string) (*wsRPC, error) {
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		return nil, err
	}
	return &wsRPC{
		conn:   conn,
		nextID: 1,
		inbox:  make(chan *ahptypes.JsonRpcMessage, 200),
	}, nil
}

func (c *wsRPC) Call(ctx context.Context, method string, params any) (*ahptypes.JsonRpcMessage, error) {
	reqID := c.nextID
	c.nextID++

	var pBytes json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, err
		}
		pBytes = b
	}

	req := ahptypes.JsonRpcRequest{
		JsonRpc: ahptypes.JsonRpcV2,
		ID:      reqID,
		Method:  method,
		Params:  pBytes,
	}
	data, _ := json.Marshal(req)
	if err := c.conn.Write(ctx, websocket.MessageText, data); err != nil {
		return nil, err
	}

	for {
		_, respBytes, err := c.conn.Read(ctx)
		if err != nil {
			return nil, err
		}
		var msg ahptypes.JsonRpcMessage
		if err := json.Unmarshal(respBytes, &msg); err != nil {
			return nil, err
		}
		if (msg.SuccessResponse != nil && msg.SuccessResponse.ID == reqID) ||
			(msg.ErrorResponse != nil && msg.ErrorResponse.ID == reqID) {
			return &msg, nil
		}
		c.inbox <- &msg
	}
}

func (c *wsRPC) Notify(ctx context.Context, method string, params any) error {
	var pBytes json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return err
		}
		pBytes = b
	}
	notif := ahptypes.JsonRpcNotification{
		JsonRpc: ahptypes.JsonRpcV2,
		Method:  method,
		Params:  pBytes,
	}
	data, _ := json.Marshal(notif)
	return c.conn.Write(ctx, websocket.MessageText, data)
}

func (c *wsRPC) ReadMessage(ctx context.Context) (*ahptypes.JsonRpcMessage, error) {
	select {
	case msg := <-c.inbox:
		return msg, nil
	default:
	}

	for {
		select {
		case msg := <-c.inbox:
			return msg, nil
		default:
			_, respBytes, err := c.conn.Read(ctx)
			if err != nil {
				return nil, err
			}
			var msg ahptypes.JsonRpcMessage
			if err := json.Unmarshal(respBytes, &msg); err != nil {
				return nil, err
			}
			return &msg, nil
		}
	}
}

func (c *wsRPC) Close() error {
	return c.conn.Close(websocket.StatusNormalClosure, "done")
}

func TestAHPProtocolHandshakeAndNegotiation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ts, _ := setupTestAHP(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	// 1. Incompatible version must be rejected with -32005 (UnsupportedProtocolVersion)
	rpc1, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("failed to connect ws: %v", err)
	}
	defer rpc1.Close()

	resp1, err := rpc1.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:          "ahp-root://",
		ProtocolVersions: []string{"99.0.0"},
		ClientId:         "test-client-bad-version",
	})
	if err != nil {
		t.Fatalf("rpc call failed: %v", err)
	}
	if resp1.ErrorResponse == nil || resp1.ErrorResponse.Error.Code != ahptypes.ErrorCodeUnsupportedProtocolVersion {
		t.Fatalf("expected ErrorCodeUnsupportedProtocolVersion (-32005), got: %+v", resp1)
	}

	// 2. Compatible version negotiation with initial subscriptions
	rpc2, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("failed to connect ws: %v", err)
	}
	defer rpc2.Close()

	resp2, err := rpc2.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0", "1.0.0"},
		ClientId:             "test-client-1",
		InitialSubscriptions: []string{"ahp-root://", "ahp-automations://"},
	})
	if err != nil {
		t.Fatalf("rpc call failed: %v", err)
	}
	if resp2.SuccessResponse == nil {
		t.Fatalf("expected success initialize response, got: %+v", resp2)
	}

	var initRes ahptypes.InitializeResult
	if err := json.Unmarshal(resp2.SuccessResponse.Result, &initRes); err != nil {
		t.Fatalf("failed to unmarshal InitializeResult: %v", err)
	}
	if initRes.ProtocolVersion != "1.1.0" {
		t.Errorf("expected negotiated version 1.1.0, got %s", initRes.ProtocolVersion)
	}
	if len(initRes.Snapshots) != 2 {
		t.Fatalf("expected 2 snapshots for initial subscriptions, got %d", len(initRes.Snapshots))
	}

	// Verify root snapshot contains agents
	rootSnap := initRes.Snapshots[0]
	if rootSnap.Resource != "ahp-root://" || rootSnap.State.Root == nil {
		t.Fatalf("expected RootState snapshot, got: %+v", rootSnap)
	}
	if len(rootSnap.State.Root.Agents) != 1 || rootSnap.State.Root.Agents[0].Provider != "test-bot" {
		t.Errorf("unexpected agents in root snapshot: %+v", rootSnap.State.Root.Agents)
	}

	// Verify automations snapshot contains preloaded workflow templates
	autoSnap := initRes.Snapshots[1]
	if autoSnap.Resource != "ahp-automations://" || autoSnap.State.Automations == nil {
		t.Fatalf("expected AutomationState snapshot, got: %+v", autoSnap)
	}
	if len(autoSnap.State.Automations.Entries) != 1 {
		t.Errorf("expected 1 automation entry from workflow template, got: %+v", autoSnap.State.Automations.Entries)
	}

	// 3. Protocol ping
	pingResp, err := rpc2.Call(ctx, "ping", map[string]any{"channel": "ahp-root://"})
	if err != nil || pingResp.SuccessResponse == nil {
		t.Fatalf("ping failed: %+v, err: %v", pingResp, err)
	}
}

func TestAHPSessionAndChatTurnExecution(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ts, _ := setupTestAHP(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("failed to connect ws: %v", err)
	}
	defer rpc.Close()

	// Initialize
	_, err = rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "tester",
		InitialSubscriptions: []string{"ahp-root://"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Create Session
	sessionID := uuid.NewString()
	sessionURI := fmt.Sprintf("ahp-session:/%s", sessionID)
	createResp, err := rpc.Call(ctx, "createSession", ahptypes.CreateSessionParams{
		Channel:  sessionURI,
		Provider: ptr("test-bot"),
	})
	if err != nil || createResp.SuccessResponse == nil {
		t.Fatalf("createSession failed: %+v, err: %v", createResp, err)
	}

	// Read broadcast notification: root/sessionAdded
	msg, err := rpc.ReadMessage(ctx)
	if err != nil {
		t.Fatalf("failed to read root/sessionAdded: %v", err)
	}
	if msg.Notification == nil || msg.Notification.Method != "root/sessionAdded" {
		t.Fatalf("expected root/sessionAdded notification, got: %+v", msg)
	}

	// 2. Subscribe to session channel
	subResp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{
		Channel: sessionURI,
	})
	if err != nil || subResp.SuccessResponse == nil {
		t.Fatalf("subscribe to session failed: %+v, err: %v", subResp, err)
	}
	var subRes ahptypes.SubscribeResult
	_ = json.Unmarshal(subResp.SuccessResponse.Result, &subRes)
	if subRes.Snapshot == nil || subRes.Snapshot.State.Session == nil {
		t.Fatalf("expected SessionState snapshot, got: %+v", subRes)
	}
	sessState := subRes.Snapshot.State.Session
	if sessState.Lifecycle != ahptypes.SessionLifecycleReady {
		t.Errorf("expected session lifecycle ready, got %s", sessState.Lifecycle)
	}
	if sessState.DefaultChat == nil {
		t.Fatalf("expected default chat on session")
	}
	chatURI := *sessState.DefaultChat

	// 3. Subscribe to chat channel
	chatSubResp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{
		Channel: chatURI,
	})
	if err != nil || chatSubResp.SuccessResponse == nil {
		t.Fatalf("subscribe to chat failed: %+v, err: %v", chatSubResp, err)
	}

	// 4. Dispatch chat/turnStarted action
	turnID := "turn-" + uuid.NewString()[:8]
	err = rpc.Notify(ctx, "dispatchAction", ahptypes.DispatchActionParams{
		Channel:   chatURI,
		ClientSeq: 1,
		Action: ahptypes.StateAction{
			Value: &ahptypes.ChatTurnStartedAction{
				Type:      ahptypes.ActionTypeChatTurnStarted,
				TurnId:    turnID,
				StartedAt: time.Now().UTC().Format(time.RFC3339),
				Message: ahptypes.Message{
					Text: "Hello test bot!",
					Origin: ahptypes.MessageOrigin{
						Kind: ahptypes.MessageKindUser,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("failed to dispatch turnStarted: %v", err)
	}

	// 5. Verify streaming actions arrive with strictly increasing serverSeq
	var lastSeq int64 = 0
	turnCompleted := false

	for !turnCompleted {
		actionMsg, err := rpc.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("failed to read action: %v", err)
		}
		if actionMsg.Notification == nil {
			continue
		}
		if actionMsg.Notification.Method == "root/sessionSummaryChanged" {
			continue
		}
		if actionMsg.Notification.Method != "action" {
			continue
		}

		var env ahptypes.ActionEnvelope
		if err := json.Unmarshal(actionMsg.Notification.Params, &env); err != nil {
			t.Fatalf("failed to unmarshal ActionEnvelope: %v", err)
		}

		if env.ServerSeq <= lastSeq {
			t.Errorf("expected monotonic serverSeq, got %d <= %d", env.ServerSeq, lastSeq)
		}
		lastSeq = env.ServerSeq

		switch env.Action.Value.(type) {
		case *ahptypes.ChatTurnStartedAction:
			// Turn started echo
		case *ahptypes.ChatResponsePartAction:
			// Assistant response part created
		case *ahptypes.ChatDeltaAction:
			// Assistant text streaming chunk
		case *ahptypes.ChatTurnCompleteAction:
			turnCompleted = true
		case *ahptypes.ChatErrorAction:
			t.Fatalf("turn errored: %+v", env.Action.Value)
		}
	}

	if !turnCompleted {
		t.Errorf("chat turn never completed")
	}

	// 6. Dispose session
	dispResp, err := rpc.Call(ctx, "disposeSession", ahptypes.DisposeSessionParams{
		Channel: sessionURI,
	})
	if err != nil || dispResp.SuccessResponse == nil {
		t.Fatalf("disposeSession failed: %+v, err: %v", dispResp, err)
	}

	// Verify root/sessionRemoved notification
	var removedMsg *ahptypes.JsonRpcMessage
	for {
		msg, err := rpc.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("failed to read sessionRemoved: %v", err)
		}
		if msg.Notification != nil && msg.Notification.Method == "root/sessionRemoved" {
			removedMsg = msg
			break
		}
	}
	if removedMsg == nil {
		t.Fatalf("never received root/sessionRemoved notification")
	}
}

func TestAHPAutomationsAndWebhookTrigger(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ts, _ := setupTestAHP(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("failed to connect ws: %v", err)
	}
	defer rpc.Close()

	// Initialize with automations subscription
	_, err = rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "automation-tester",
		InitialSubscriptions: []string{"ahp-automations://"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Run automation via standard AHP runAutomation command
	automationURI := "ahp-automation:/test-bot-test-flow"
	runResp, err := rpc.Call(ctx, "runAutomation", ahptypes.RunAutomationParams{
		Channel:    "ahp-automations://",
		Automation: automationURI,
		RequestId:  "req-1",
	})
	if err != nil || runResp.SuccessResponse == nil {
		t.Fatalf("runAutomation failed: %+v, err: %v", runResp, err)
	}

	var runRes ahptypes.RunAutomationResult
	_ = json.Unmarshal(runResp.SuccessResponse.Result, &runRes)
	if !strings.HasPrefix(runRes.Resource, "ahp-automation-run:/") {
		t.Fatalf("expected ahp-automation-run URI, got %s", runRes.Resource)
	}

	// 2. Subscribe to automation run channel
	runSubResp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{
		Channel: runRes.Resource,
	})
	if err != nil || runSubResp.SuccessResponse == nil {
		t.Fatalf("subscribe to automation run failed: %+v, err: %v", runSubResp, err)
	}
	var subRes ahptypes.SubscribeResult
	_ = json.Unmarshal(runSubResp.SuccessResponse.Result, &subRes)
	if subRes.Snapshot == nil || subRes.Snapshot.State.AutomationRun == nil {
		t.Fatalf("expected AutomationRunState snapshot, got: %+v", subRes)
	}
}

func TestAHPReconnectAndReplay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ts, host := setupTestAHP(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	// 1. First client connects and establishes sequence history
	rpc1, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}

	initResp, err := rpc1.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "client-reconnect",
		InitialSubscriptions: []string{"ahp-root://"},
	})
	if err != nil {
		t.Fatal(err)
	}
	var initRes ahptypes.InitializeResult
	_ = json.Unmarshal(initResp.SuccessResponse.Result, &initRes)
	initialSeq := initRes.ServerSeq

	// Create a session to generate actions and bump serverSeq
	createResp, err := rpc1.Call(ctx, "createSession", ahptypes.CreateSessionParams{
		Channel:  "ahp-session:/reconnect-sess",
		Provider: ptr("test-bot"),
	})
	if err != nil || createResp.SuccessResponse == nil {
		t.Fatal("createSession failed")
	}

	currentSeq := host.CurrentSeq()
	if currentSeq <= initialSeq {
		t.Fatalf("expected serverSeq to advance, got %d <= %d", currentSeq, initialSeq)
	}

	_ = rpc1.Close()

	// 2. Client reconnects with reconnect command specifying lastSeenServerSeq: initialSeq
	rpc2, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer rpc2.Close()

	reconResp, err := rpc2.Call(ctx, "reconnect", ahptypes.ReconnectParams{
		Channel:           "ahp-root://",
		ClientId:          "client-reconnect",
		LastSeenServerSeq: initialSeq,
		Subscriptions:     []string{"ahp-session:/reconnect-sess"},
	})
	if err != nil || reconResp.SuccessResponse == nil {
		t.Fatalf("reconnect failed: %+v, err: %v", reconResp, err)
	}

	var reconRes ahptypes.ReconnectResult
	if err := json.Unmarshal(reconResp.SuccessResponse.Result, &reconRes); err != nil {
		t.Fatalf("failed to unmarshal ReconnectResult: %v", err)
	}
	replayRes, ok := reconRes.Value.(*ahptypes.ReconnectReplayResult)
	if !ok {
		t.Fatalf("expected ReconnectReplayResult, got: %+v", reconRes.Value)
	}
	if len(replayRes.Actions) == 0 {
		t.Errorf("expected replayed actions for missed session actions, got 0")
	}
}

func TestAHPBackgroundGitRescanUpdatesRootAndAutomations(t *testing.T) {
	remoteDir := t.TempDir()
	remoteRepo, err := git.PlainInit(remoteDir, false)
	if err != nil {
		t.Fatalf("PlainInit failed: %v", err)
	}

	bot1Dir := filepath.Join(remoteDir, "bot-one")
	if err := os.MkdirAll(bot1Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	bot1Cfg := `
id: bot-one
name: Bot One
llm:
  endpoint: https://api.openai.com/v1
  model: gpt-4o
workflows:
  - name: morning-check
    description: Morning check
    prompt_template: Run morning check
`
	if err := os.WriteFile(filepath.Join(bot1Dir, "config.yaml"), []byte(bot1Cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bot1Dir, "prompt.md"), []byte("You are Bot One."), 0o644); err != nil {
		t.Fatal(err)
	}

	rwt, err := remoteRepo.Worktree()
	if err != nil {
		t.Fatalf("Worktree failed: %v", err)
	}
	if _, err := rwt.Add("bot-one"); err != nil {
		t.Fatalf("rwt.Add failed: %v", err)
	}
	sig := &object.Signature{Name: "Test", Email: "test@example.com", When: time.Now()}
	if _, err := rwt.Commit("initial bot-one", &git.CommitOptions{Author: sig}); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}

	mgrCtx, mgrCancel := context.WithCancel(context.Background())
	t.Cleanup(mgrCancel)

	tokens := config.NewTokenResolver("")
	pMgr := persona.NewGitManager(persona.GitOptions{URL: remoteDir}, 25*time.Millisecond, tokens.Reload)
	if err := pMgr.Start(mgrCtx); err != nil {
		t.Fatalf("pMgr.Start failed: %v", err)
	}

	cfg := &config.Config{
		DatabaseURL:  "memory://",
		ScanInterval: 25 * time.Millisecond,
		MaxAgentTurn: 5,
	}
	host := ahp.NewHost(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"
	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("newWSRPC failed: %v", err)
	}
	defer rpc.Close()

	initResp, err := rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "git-rescan-client",
		InitialSubscriptions: []string{"ahp-root://", "ahp-automations://"},
	})
	if err != nil || initResp.SuccessResponse == nil {
		t.Fatalf("initialize failed: %+v, err: %v", initResp, err)
	}
	var initRes ahptypes.InitializeResult
	if err := json.Unmarshal(initResp.SuccessResponse.Result, &initRes); err != nil {
		t.Fatalf("unmarshal initRes failed: %v", err)
	}
	if len(initRes.Snapshots) != 2 {
		t.Fatalf("expected 2 initial snapshots, got %d", len(initRes.Snapshots))
	}
	if len(initRes.Snapshots[0].State.Root.Agents) != 1 || initRes.Snapshots[0].State.Root.Agents[0].Provider != "bot-one" {
		t.Fatalf("expected 1 initial agent bot-one, got %+v", initRes.Snapshots[0].State.Root.Agents)
	}
	if len(initRes.Snapshots[1].State.Automations.Entries) != 1 {
		t.Fatalf("expected 1 initial automation, got %+v", initRes.Snapshots[1].State.Automations.Entries)
	}

	// Commit a 2nd persona with workflow to remote Git repo
	bot2Dir := filepath.Join(remoteDir, "bot-two")
	if err := os.MkdirAll(bot2Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	bot2Cfg := `
id: bot-two
name: Bot Two
llm:
  endpoint: https://api.openai.com/v1
  model: gpt-4o
workflows:
  - name: nightly-check
    description: Nightly check
    prompt_template: Run nightly check
`
	if err := os.WriteFile(filepath.Join(bot2Dir, "config.yaml"), []byte(bot2Cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bot2Dir, "prompt.md"), []byte("You are Bot Two."), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := rwt.Add("bot-two"); err != nil {
		t.Fatalf("rwt.Add bot-two failed: %v", err)
	}
	if _, err := rwt.Commit("add bot-two", &git.CommitOptions{Author: sig}); err != nil {
		t.Fatalf("Commit bot-two failed: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()

	gotAgentsChanged := false
	for !gotAgentsChanged {
		msg, err := rpc.ReadMessage(waitCtx)
		if err != nil {
			t.Fatalf("timed out waiting for root/agentsChanged after background git rescan: %v", err)
		}
		if msg.Notification == nil || msg.Notification.Method != "action" {
			continue
		}
		var env ahptypes.ActionEnvelope
		if err := json.Unmarshal(msg.Notification.Params, &env); err != nil {
			t.Fatalf("unmarshal ActionEnvelope failed: %v", err)
		}
		if act, ok := env.Action.Value.(*ahptypes.RootAgentsChangedAction); ok {
			if len(act.Agents) == 2 {
				gotAgentsChanged = true
			}
		}
	}

	rootSnap, err := host.GetSnapshot(ctx, "ahp-root://")
	if err != nil {
		t.Fatalf("GetSnapshot root failed: %v", err)
	}
	if len(rootSnap.State.Root.Agents) != 2 {
		t.Fatalf("expected 2 agents in ahp-root:// snapshot, got %d", len(rootSnap.State.Root.Agents))
	}

	autoSnap, err := host.GetSnapshot(ctx, "ahp-automations://")
	if err != nil {
		t.Fatalf("GetSnapshot automations failed: %v", err)
	}
	if len(autoSnap.State.Automations.Entries) != 2 {
		t.Fatalf("expected 2 automations in ahp-automations:// snapshot, got %d", len(autoSnap.State.Automations.Entries))
	}
	foundNightly := false
	for _, ent := range autoSnap.State.Automations.Entries {
		if ent.Resource == "ahp-automation:/bot-two-nightly-check" {
			foundNightly = true
			break
		}
	}
	if !foundNightly {
		t.Errorf("expected bot-two nightly-check automation in ahp-automations://, got %+v", autoSnap.State.Automations.Entries)
	}
}

func TestAHPStartupWithZeroPersonasBroadcastsWhenAdded(t *testing.T) {
	tempDir := t.TempDir()
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("initial Scan failed: %v", err)
	}

	cfg := &config.Config{
		DatabaseURL:  "memory://",
		PersonasDir:  tempDir,
		MaxAgentTurn: 5,
	}
	host := ahp.NewHost(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"
	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("newWSRPC failed: %v", err)
	}
	defer rpc.Close()

	initResp, err := rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "zero-start-client",
		InitialSubscriptions: []string{"ahp-root://"},
	})
	if err != nil || initResp.SuccessResponse == nil {
		t.Fatalf("initialize failed: %+v, err: %v", initResp, err)
	}

	// Add first persona to disk and trigger scan
	pDir := filepath.Join(tempDir, "first-bot")
	if err := os.MkdirAll(pDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte("id: first-bot\nname: First Bot\nllm:\n  endpoint: https://api.openai.com/v1\n  model: gpt-4o\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are First Bot."), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := pMgr.Scan(); err != nil {
		t.Fatalf("Scan failed: %v", err)
	}

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer waitCancel()

	gotBroadcast := false
	for !gotBroadcast {
		msg, err := rpc.ReadMessage(waitCtx)
		if err != nil {
			t.Fatalf("expected root/agentsChanged broadcast after adding first persona: %v", err)
		}
		if msg.Notification == nil || msg.Notification.Method != "action" {
			continue
		}
		var env ahptypes.ActionEnvelope
		if err := json.Unmarshal(msg.Notification.Params, &env); err != nil {
			t.Fatal(err)
		}
		if act, ok := env.Action.Value.(*ahptypes.RootAgentsChangedAction); ok {
			if len(act.Agents) == 1 && act.Agents[0].Provider == "first-bot" {
				gotBroadcast = true
			}
		}
	}

	snap, err := host.GetSnapshot(ctx, "ahp-root://")
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.State.Root.Agents) != 1 || snap.State.Root.Agents[0].Provider != "first-bot" {
		t.Fatalf("expected first-bot in ahp-root:// snapshot, got %+v", snap.State.Root.Agents)
	}
}

func TestAHPWebSocketAuthSameOriginAndAPIKey(t *testing.T) {
	tempDir := t.TempDir()
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	_, _ = pMgr.Scan()

	cfg := &config.Config{
		DatabaseURL:  "memory://",
		PersonasDir:  tempDir,
		APIKey:       "secret-ws-key",
		MaxAgentTurn: 5,
	}
	host := ahp.NewHost(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	t.Cleanup(ts.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	dialAndSubscribe := func(targetURL string, headers http.Header) *ahptypes.JsonRpcMessage {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, targetURL, &websocket.DialOptions{HTTPHeader: headers})
		if err != nil {
			t.Fatalf("websocket.Dial failed: %v", err)
		}
		rpc := &wsRPC{conn: conn, nextID: 1, inbox: make(chan *ahptypes.JsonRpcMessage, 50)}
		defer rpc.Close()

		resp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: "ahp-root://"})
		if err != nil {
			t.Fatalf("subscribe call failed: %v", err)
		}
		return resp
	}

	// 1. External WS client without credentials -> ErrorCodeAuthRequired
	resp := dialAndSubscribe(wsURL, nil)
	if resp.ErrorResponse == nil || resp.ErrorResponse.Error.Code != ahptypes.ErrorCodeAuthRequired {
		t.Fatalf("expected ErrorCodeAuthRequired for unauthenticated WS client, got %+v", resp)
	}

	// 2. Cross-site WS client even with matching Origin -> ErrorCodeAuthRequired
	crossHeaders := http.Header{}
	crossHeaders.Set("Origin", ts.URL)
	crossHeaders.Set("Sec-Fetch-Site", "cross-site")
	resp = dialAndSubscribe(wsURL, crossHeaders)
	if resp.ErrorResponse == nil || resp.ErrorResponse.Error.Code != ahptypes.ErrorCodeAuthRequired {
		t.Fatalf("expected ErrorCodeAuthRequired for cross-site WS client, got %+v", resp)
	}

	// 3. Same-origin WS client with matching Origin -> succeeds
	sameOriginHeaders := http.Header{}
	sameOriginHeaders.Set("Origin", ts.URL)
	resp = dialAndSubscribe(wsURL, sameOriginHeaders)
	if resp.SuccessResponse == nil {
		t.Fatalf("expected same-origin WS client with matching Origin to succeed, got %+v", resp)
	}

	// 4. Same-origin WS client with Sec-Fetch-Site: same-origin -> succeeds
	secFetchHeaders := http.Header{}
	secFetchHeaders.Set("Sec-Fetch-Site", "same-origin")
	resp = dialAndSubscribe(wsURL, secFetchHeaders)
	if resp.SuccessResponse == nil {
		t.Fatalf("expected same-origin WS client with Sec-Fetch-Site: same-origin to succeed, got %+v", resp)
	}

	// 5. WS client with ?token=secret-ws-key -> succeeds
	resp = dialAndSubscribe(wsURL+"?token=secret-ws-key", nil)
	if resp.SuccessResponse == nil {
		t.Fatalf("expected ?token= WS client to succeed, got %+v", resp)
	}
}

func TestAHPSessionAndChatJSONDefaultsAndActiveClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ts, _ := setupTestAHP(t)
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"

	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatalf("failed to connect ws: %v", err)
	}
	defer rpc.Close()

	_, err = rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:          "ahp-root://",
		ProtocolVersions: []string{"1.1.0"},
		ClientId:         "defaults-tester",
	})
	if err != nil {
		t.Fatal(err)
	}

	// resolveSessionConfig must succeed with valid JSON schema
	cfgResp, err := rpc.Call(ctx, "resolveSessionConfig", ahptypes.ResolveSessionConfigParams{
		Channel:  "ahp-root://",
		Provider: ptr("test-bot"),
	})
	if err != nil || cfgResp.SuccessResponse == nil {
		t.Fatalf("resolveSessionConfig failed: %+v, err: %v", cfgResp, err)
	}
	var cfgRes ahptypes.ResolveSessionConfigResult
	if err := json.Unmarshal(cfgResp.SuccessResponse.Result, &cfgRes); err != nil {
		t.Fatalf("failed to unmarshal ResolveSessionConfigResult: %v", err)
	}
	if cfgRes.Schema.Type != "object" || cfgRes.Schema.Properties == nil || cfgRes.Values == nil {
		t.Fatalf("unexpected ResolveSessionConfigResult: %+v", cfgRes)
	}

	// 1. Session created without ActiveClient must serialize activeClients as [] (not null) and valid modifiedAt
	sessID1 := uuid.NewString()
	sessURI1 := fmt.Sprintf("ahp-session:/%s", sessID1)
	createResp, err := rpc.Call(ctx, "createSession", ahptypes.CreateSessionParams{
		Channel:  sessURI1,
		Provider: ptr("test-bot"),
	})
	if err != nil || createResp.SuccessResponse == nil {
		t.Fatalf("createSession 1 failed: %+v, err: %v", createResp, err)
	}

	subResp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: sessURI1})
	if err != nil || subResp.SuccessResponse == nil {
		t.Fatalf("subscribe session 1 failed: %+v, err: %v", subResp, err)
	}
	rawSess := string(subResp.SuccessResponse.Result)
	if !strings.Contains(rawSess, `"activeClients":[]`) {
		t.Fatalf("expected activeClients to serialize as [], got: %s", rawSess)
	}
	var sessSubRes ahptypes.SubscribeResult
	if err := json.Unmarshal(subResp.SuccessResponse.Result, &sessSubRes); err != nil {
		t.Fatal(err)
	}
	if len(sessSubRes.Snapshot.State.Session.Chats) == 0 || sessSubRes.Snapshot.State.Session.Chats[0].ModifiedAt == "" {
		t.Fatalf("expected non-empty ChatSummary.ModifiedAt, got: %+v", sessSubRes.Snapshot.State.Session.Chats)
	}

	chatURI1 := *sessSubRes.Snapshot.State.Session.DefaultChat
	chatSubResp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: chatURI1})
	if err != nil || chatSubResp.SuccessResponse == nil {
		t.Fatalf("subscribe chat 1 failed: %+v, err: %v", chatSubResp, err)
	}
	var chatSubRes ahptypes.SubscribeResult
	if err := json.Unmarshal(chatSubResp.SuccessResponse.Result, &chatSubRes); err != nil {
		t.Fatal(err)
	}
	if chatSubRes.Snapshot.State.Chat.ModifiedAt == "" {
		t.Fatalf("expected non-empty ChatState.ModifiedAt")
	}

	// 2. Session created with ActiveClient preserves it
	sessID2 := uuid.NewString()
	sessURI2 := fmt.Sprintf("ahp-session:/%s", sessID2)
	createResp2, err := rpc.Call(ctx, "createSession", ahptypes.CreateSessionParams{
		Channel:  sessURI2,
		Provider: ptr("test-bot"),
		ActiveClient: &ahptypes.SessionActiveClient{
			ClientId: "defaults-tester",
			Tools:    []ahptypes.ToolDefinition{},
		},
	})
	if err != nil || createResp2.SuccessResponse == nil {
		t.Fatalf("createSession 2 failed: %+v, err: %v", createResp2, err)
	}
	subResp2, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: sessURI2})
	if err != nil || subResp2.SuccessResponse == nil {
		t.Fatal(err)
	}
	var sessSubRes2 ahptypes.SubscribeResult
	if err := json.Unmarshal(subResp2.SuccessResponse.Result, &sessSubRes2); err != nil {
		t.Fatal(err)
	}
	if len(sessSubRes2.Snapshot.State.Session.ActiveClients) != 1 || sessSubRes2.Snapshot.State.Session.ActiveClients[0].ClientId != "defaults-tester" {
		t.Fatalf("expected preserved activeClient, got: %+v", sessSubRes2.Snapshot.State.Session.ActiveClients)
	}
}

func TestAHPToolCallingTurnReplayNoDuplicationAndAutoConfirmed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Mock MCP Server
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"protocolVersion": "2024-11-05"}})
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "get_temp", "description": "Reads temp", "inputSchema": map[string]any{"type": "object"}},
					},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]string{{"type": "text", "text": "21.5 C"}},
				},
			})
		case "prompts/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{"prompts": []any{}}})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mcpSrv.Close()

	// 2. Mock LLM Server requesting tool call then answering
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role string `json:"role"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		hasTool := false
		for _, m := range req.Messages {
			if m.Role == "tool" {
				hasTool = true
			}
		}
		w.Header().Set("Content-Type", "application/json")
		if !hasTool {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role":    "assistant",
						"content": "",
						"tool_calls": []map[string]any{{
							"id":       "call_1",
							"type":     "function",
							"function": map[string]string{"name": "sensors__get_temp", "arguments": `{}`},
						}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": "Tool returned 21.5 C.",
				},
			}},
		})
	}))
	defer llmSrv.Close()

	tempDir := t.TempDir()
	pDir := filepath.Join(tempDir, "tool-bot")
	_ = os.MkdirAll(pDir, 0o755)
	cfgYAML := fmt.Sprintf("id: tool-bot\nname: Tool Bot\nllm:\n  endpoint: %s\n  model: test-model\nmcp_servers:\n  - name: sensors\n    url: %s\n", llmSrv.URL, mcpSrv.URL)
	_ = os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgYAML), 0o644)
	_ = os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte("You are Tool Bot."), 0o644)

	cfg := &config.Config{DatabaseURL: "memory://", PersonasDir: tempDir, MaxAgentTurn: 5}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatal(err)
	}
	host := ahp.NewHost(cfg, tokens, pMgr, store.NewMemoryStore(), agent.NewRunner(tokens, 5))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"
	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close()

	initResp, err := rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:          "ahp-root://",
		ProtocolVersions: []string{"1.1.0"},
		ClientId:         "tool-tester",
	})
	if err != nil {
		t.Fatal(err)
	}
	var initRes ahptypes.InitializeResult
	_ = json.Unmarshal(initResp.SuccessResponse.Result, &initRes)

	sessID := uuid.NewString()
	sessURI := fmt.Sprintf("ahp-session:/%s", sessID)
	chatURI := fmt.Sprintf("ahp-chat:/%s", sessID)
	if resp, err := rpc.Call(ctx, "createSession", ahptypes.CreateSessionParams{Channel: sessURI, Provider: ptr("tool-bot")}); err != nil || resp.SuccessResponse == nil {
		t.Fatalf("createSession failed: %+v, err: %v", resp, err)
	}
	if resp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: chatURI}); err != nil || resp.SuccessResponse == nil {
		t.Fatalf("subscribe chat failed: %+v, err: %v", resp, err)
	}

	turnID := "turn-" + uuid.NewString()[:8]
	if err := rpc.Notify(ctx, "dispatchAction", ahptypes.DispatchActionParams{
		Channel:   chatURI,
		ClientSeq: 1,
		Action: ahptypes.StateAction{
			Value: &ahptypes.ChatTurnStartedAction{
				Type:      ahptypes.ActionTypeChatTurnStarted,
				TurnId:    turnID,
				StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
				Message: ahptypes.Message{
					Text:   "Read temperature",
					Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser},
				},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var actionOrder []string
	var sawActivity bool
	var sawAutoConfirmed bool
	for {
		msg, err := rpc.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("ReadMessage failed: %v", err)
		}
		if msg.Notification == nil || msg.Notification.Method != "action" {
			continue
		}
		var env ahptypes.ActionEnvelope
		if err := json.Unmarshal(msg.Notification.Params, &env); err != nil {
			t.Fatal(err)
		}
		switch a := env.Action.Value.(type) {
		case *ahptypes.ChatActivityChangedAction:
			if a.Activity != nil && *a.Activity != "" {
				sawActivity = true
			}
		case *ahptypes.ChatToolCallReadyAction:
			actionOrder = append(actionOrder, "toolCallReady")
			if a.Confirmed != nil && *a.Confirmed == ahptypes.ToolCallConfirmationReasonNotNeeded {
				sawAutoConfirmed = true
			}
		case *ahptypes.ChatToolCallCompleteAction:
			actionOrder = append(actionOrder, "toolCallComplete")
		case *ahptypes.ChatResponsePartAction:
			actionOrder = append(actionOrder, "responsePart")
		case *ahptypes.ChatTurnCompleteAction:
			actionOrder = append(actionOrder, "turnComplete")
			goto turnDone
		case *ahptypes.ChatErrorAction:
			t.Fatalf("unexpected ChatErrorAction: %+v", a)
		}
	}

turnDone:
	if !sawActivity {
		t.Errorf("expected at least one non-empty chat/activityChanged action")
	}
	if !sawAutoConfirmed {
		t.Errorf("expected chat/toolCallReady to include Confirmed=not-needed")
	}

	// Ensure responsePart appeared AFTER toolCallComplete
	toolCompleteIdx, respPartIdx := -1, -1
	for i, name := range actionOrder {
		if name == "toolCallComplete" {
			toolCompleteIdx = i
		}
		if name == "responsePart" && respPartIdx == -1 {
			respPartIdx = i
		}
	}
	if toolCompleteIdx == -1 || respPartIdx == -1 || respPartIdx < toolCompleteIdx {
		t.Errorf("expected markdown responsePart after toolCallComplete, got order: %v", actionOrder)
	}

	// Verify final ChatState is Idle (not InputNeeded) and has toolCall before markdown
	chatSnap, err := host.GetSnapshot(ctx, chatURI)
	if err != nil {
		t.Fatal(err)
	}
	if chatSnap.State.Chat.Status != ahptypes.SessionStatusIdle {
		t.Errorf("expected final ChatState.Status=Idle (%d), got %d", ahptypes.SessionStatusIdle, chatSnap.State.Chat.Status)
	}
	if len(chatSnap.State.Chat.Turns) != 1 || len(chatSnap.State.Chat.Turns[0].ResponseParts) != 2 {
		t.Fatalf("expected 1 turn with 2 response parts, got: %+v", chatSnap.State.Chat.Turns)
	}
	if _, ok := chatSnap.State.Chat.Turns[0].ResponseParts[0].Value.(*ahptypes.ToolCallResponsePart); !ok {
		t.Errorf("expected first response part to be ToolCallResponsePart")
	}
	if md, ok := chatSnap.State.Chat.Turns[0].ResponseParts[1].Value.(*ahptypes.MarkdownResponsePart); !ok || md.Content != "Tool returned 21.5 C." {
		t.Errorf("expected second response part to be markdown with exact content, got: %+v", chatSnap.State.Chat.Turns[0].ResponseParts[1].Value)
	}

	// Reconnect replay into a fresh ChatState using official SDK reducer must NOT duplicate text!
	reconResp, err := rpc.Call(ctx, "reconnect", ahptypes.ReconnectParams{
		Channel:           "ahp-root://",
		ClientId:          "tool-tester",
		LastSeenServerSeq: initRes.ServerSeq,
		Subscriptions:     []string{chatURI},
	})
	if err != nil || reconResp.SuccessResponse == nil {
		t.Fatalf("reconnect failed: %+v, err: %v", reconResp, err)
	}
	var reconRes ahptypes.ReconnectResult
	if err := json.Unmarshal(reconResp.SuccessResponse.Result, &reconRes); err != nil {
		t.Fatal(err)
	}
	replay := reconRes.Value.(*ahptypes.ReconnectReplayResult)
	replayedChat := &ahptypes.ChatState{Resource: chatURI, Turns: []ahptypes.Turn{}}
	for _, env := range replay.Actions {
		if env.Channel == chatURI {
			ahpsdk.ApplyActionToChat(replayedChat, env.Action)
		}
	}
	if len(replayedChat.Turns) != 1 || len(replayedChat.Turns[0].ResponseParts) != 2 {
		t.Fatalf("expected 1 replayed turn with 2 parts, got: %+v", replayedChat.Turns)
	}
	replayedMD := replayedChat.Turns[0].ResponseParts[1].Value.(*ahptypes.MarkdownResponsePart)
	if replayedMD.Content != "Tool returned 21.5 C." {
		t.Fatalf("expected non-duplicated replayed markdown %q, got %q", "Tool returned 21.5 C.", replayedMD.Content)
	}
}

func TestAHPHydratedSessionAndEmptyStartedAtAndTitleUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// LLM echoes which persona system prompt was used
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		sysPrompt := ""
		if len(req.Messages) > 0 {
			sysPrompt = req.Messages[0].Content
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": "Persona: " + strings.TrimSpace(sysPrompt),
				},
			}},
		})
	}))
	defer llmSrv.Close()

	tempDir := t.TempDir()
	for _, p := range []struct{ id, prompt string }{
		{"alpha-bot", "ALPHA_PROMPT"},
		{"beta-bot", "BETA_PROMPT"},
	} {
		pDir := filepath.Join(tempDir, p.id)
		_ = os.MkdirAll(pDir, 0o755)
		cfgYAML := fmt.Sprintf("id: %s\nname: %s\nllm:\n  endpoint: %s\n  model: test-model\n", p.id, p.id, llmSrv.URL)
		_ = os.WriteFile(filepath.Join(pDir, "config.yaml"), []byte(cfgYAML), 0o644)
		_ = os.WriteFile(filepath.Join(pDir, "prompt.md"), []byte(p.prompt), 0o644)
	}

	st := store.NewMemoryStore()
	persistedID := uuid.NewString()
	now := time.Now().UTC()
	if err := st.CreateSession(ctx, &store.Session{
		ID:        persistedID,
		PersonaID: "beta-bot",
		Title:     "Persisted Beta Session",
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{DatabaseURL: "memory://", PersonasDir: tempDir, MaxAgentTurn: 5}
	tokens := config.NewTokenResolver("")
	pMgr := persona.NewManager(tempDir, 0, nil)
	if _, err := pMgr.Scan(); err != nil {
		t.Fatal(err)
	}
	// Fresh Host simulating server restart (in-memory maps are empty)
	host := ahp.NewHost(cfg, tokens, pMgr, st, agent.NewRunner(tokens, 5))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ahp", ahp.UpgradeHandler(host))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ahp"
	rpc, err := newWSRPC(ctx, wsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer rpc.Close()

	if resp, err := rpc.Call(ctx, "initialize", ahptypes.InitializeParams{
		Channel:              "ahp-root://",
		ProtocolVersions:     []string{"1.1.0"},
		ClientId:             "hydrate-tester",
		InitialSubscriptions: []string{"ahp-root://"},
	}); err != nil || resp.SuccessResponse == nil {
		t.Fatalf("initialize failed: %+v, err: %v", resp, err)
	}

	chatURI := fmt.Sprintf("ahp-chat:/%s", persistedID)
	sessURI := fmt.Sprintf("ahp-session:/%s", persistedID)

	// Subscribe only to chatURI (not sessionURI) and dispatch turnStarted with empty StartedAt
	if resp, err := rpc.Call(ctx, "subscribe", ahptypes.SubscribeParams{Channel: chatURI}); err != nil || resp.SuccessResponse == nil {
		t.Fatalf("subscribe chat failed: %+v, err: %v", resp, err)
	}
	if err := rpc.Notify(ctx, "dispatchAction", ahptypes.DispatchActionParams{
		Channel:   chatURI,
		ClientSeq: 1,
		Action: ahptypes.StateAction{
			Value: &ahptypes.ChatTurnStartedAction{
				Type:      ahptypes.ActionTypeChatTurnStarted,
				TurnId:    "turn-hydrated",
				StartedAt: "", // server must fill valid RFC3339Nano
				Message: ahptypes.Message{
					Text:   "Who are you?",
					Origin: ahptypes.MessageOrigin{Kind: ahptypes.MessageKindUser},
				},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	var deltaText string
	for {
		msg, err := rpc.ReadMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Notification == nil || msg.Notification.Method != "action" {
			continue
		}
		var env ahptypes.ActionEnvelope
		if err := json.Unmarshal(msg.Notification.Params, &env); err != nil {
			t.Fatal(err)
		}
		if d, ok := env.Action.Value.(*ahptypes.ChatDeltaAction); ok {
			deltaText += d.Content
		}
		if _, ok := env.Action.Value.(*ahptypes.ChatTurnCompleteAction); ok {
			break
		}
	}
	if !strings.Contains(deltaText, "BETA_PROMPT") {
		t.Fatalf("expected hydrated session to run beta-bot persona, got reply: %q", deltaText)
	}

	// Dispatch session/titleChanged and verify store + root/sessionSummaryChanged notification
	if err := rpc.Notify(ctx, "dispatchAction", ahptypes.DispatchActionParams{
		Channel:   sessURI,
		ClientSeq: 2,
		Action: ahptypes.StateAction{
			Value: &ahptypes.SessionTitleChangedAction{
				Type:  ahptypes.ActionTypeSessionTitleChanged,
				Title: "Renamed Beta Session",
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	sawTitleChanged := false
	for !sawTitleChanged {
		msg, err := rpc.ReadMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Notification != nil && msg.Notification.Method == "root/sessionSummaryChanged" {
			var p ahptypes.SessionSummaryChangedParams
			if err := json.Unmarshal(msg.Notification.Params, &p); err == nil {
				if p.Session == sessURI && p.Changes.Title != nil && *p.Changes.Title == "Renamed Beta Session" {
					sawTitleChanged = true
				}
			}
		}
	}
	updatedSess, err := st.GetSession(ctx, persistedID)
	if err != nil || updatedSess.Title != "Renamed Beta Session" {
		t.Fatalf("expected persisted session title to be updated, got %+v (err=%v)", updatedSess, err)
	}
}
