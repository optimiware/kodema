package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/optimiware/kodema/internal/apps/harness"
)

func TestOpenCodeDriverSessionPromptMCPAbortAndBudgetExceeded(t *testing.T) {
	var (
		mu              sync.Mutex
		createdSessions int
		attachedMCP     []string
		detachedMCP     []string
		abortedSessions []string
		budget429       bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/info":
			_, _ = io.WriteString(w, `{"version":"2.0.0"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/session":
			mu.Lock()
			createdSessions++
			sid := "oc-sess-1"
			if createdSessions > 1 {
				sid = "oc-sess-2"
			}
			mu.Unlock()
			_, _ = io.WriteString(w, `{"data":{"id":"`+sid+`"}}`)
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/experimental/mcp/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/experimental/mcp/")
			mu.Lock()
			attachedMCP = append(attachedMCP, name)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/experimental/mcp/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/experimental/mcp/")
			mu.Lock()
			detachedMCP = append(detachedMCP, name)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/move"):
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/prompt"):
			mu.Lock()
			is429 := budget429
			mu.Unlock()
			if is429 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = io.WriteString(w, `{"code":"budget_exceeded","message":"token limit reached"}`)
				return
			}
			_, _ = io.WriteString(w, `{"data":{"id":"user-msg-1"}}`)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/wait"):
			_, _ = io.WriteString(w, `{}`)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/message"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "idle-1", "type": "idle", "outcome": "completed"},
					{
						"id":   "asst-1",
						"type": "assistant",
						"content": []map[string]any{
							{"type": "tool_use", "name": "read_file"},
							{"type": "text", "text": "OpenCode answer ready."},
						},
					},
					{"id": "user-msg-1", "type": "user"},
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/interrupt"):
			parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
			mu.Lock()
			abortedSessions = append(abortedSessions, parts[2])
			mu.Unlock()
			_, _ = io.WriteString(w, `{}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli, err := NewHTTPClient(HTTPClientConfig{
		BaseURL:      srv.URL,
		RoundTripper: srv.Client().Transport,
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	if err := cli.Health(context.Background()); err != nil {
		t.Fatalf("Health: %v", err)
	}
	drv, err := NewDriver(DriverConfig{Client: cli})
	if err != nil {
		t.Fatalf("NewDriver: %v", err)
	}

	// 1. Fresh turn with sandbox MCP server attach + detach + event emission.
	var events []harness.TurnEvent
	res, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		FreshSession: true,
		SessionTitle: "kodema:task-1",
		Prompt:       "Hello",
		MCPServers: map[string]harness.MCPServerConfig{
			"sandbox": {Name: "sandbox", Type: "remote", URL: "http://10.0.0.2:8090/mcp", Enabled: true},
		},
	}, func(evt harness.TurnEvent) {
		events = append(events, evt)
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.SessionID != "oc-sess-1" || res.Text != "OpenCode answer ready." {
		t.Fatalf("res = %+v", res)
	}
	if !slices.Equal(res.ToolSummary, []string{"read_file"}) {
		t.Fatalf("ToolSummary = %v; want [read_file]", res.ToolSummary)
	}
	if len(events) == 0 || events[0].Type != harness.TurnEventSession || events[0].SessionID != "oc-sess-1" {
		t.Fatalf("first event = %+v; want TurnEventSession", events)
	}
	mu.Lock()
	if !slices.Equal(attachedMCP, []string{"sandbox"}) || !slices.Equal(detachedMCP, []string{"sandbox"}) {
		t.Fatalf("MCP attach=%v detach=%v; want [sandbox]", attachedMCP, detachedMCP)
	}
	mu.Unlock()

	// 2. Reuse session skips CreateSession.
	res2, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		SessionID:    "oc-sess-1",
		FreshSession: false,
		Prompt:       "Follow up",
	}, nil)
	if err != nil {
		t.Fatalf("RunTurn reuse: %v", err)
	}
	if res2.SessionID != "oc-sess-1" {
		t.Fatalf("reuse SessionID = %q", res2.SessionID)
	}
	mu.Lock()
	if createdSessions != 1 {
		t.Fatalf("createdSessions = %d; want 1", createdSessions)
	}
	mu.Unlock()

	// 3. HTTP 429 budget_exceeded classifies as harness.ErrBudgetExceeded.
	mu.Lock()
	budget429 = true
	mu.Unlock()
	_, err = drv.RunTurn(context.Background(), harness.TurnRequest{
		SessionID: "oc-sess-1",
		Prompt:    "Over budget",
	}, nil)
	if !errors.Is(err, harness.ErrBudgetExceeded) {
		t.Fatalf("429 err = %v; want ErrBudgetExceeded", err)
	}

	// 4. Abort calls /api/session/{id}/interrupt.
	if err := drv.Abort(context.Background(), "oc-sess-1"); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	mu.Lock()
	if !slices.Equal(abortedSessions, []string{"oc-sess-1"}) {
		t.Fatalf("abortedSessions = %v", abortedSessions)
	}
	mu.Unlock()
}

func TestOpenCodeClientStreamEventsBoundsOversizedLinesAndEvents(t *testing.T) {
	// Stream an oversized (>16 MiB) SSE data line followed by a normal SSE tool_use event.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/event" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"type\":\"message.part.updated\",\"sessionID\":\"oc-sse-1\",\"properties\":{\"part\":{\"type\":\"text\",\"text\":\"")
		chunk := strings.Repeat("A", 64*1024)
		for i := 0; i < 260; i++ { // > 16 MiB
			_, _ = io.WriteString(w, chunk)
		}
		_, _ = io.WriteString(w, "\"}}}\n\n")
		_, _ = io.WriteString(w, "data: {\"type\":\"message.part.updated\",\"sessionID\":\"oc-sse-1\",\"properties\":{\"part\":{\"type\":\"tool_use\",\"name\":\"bash\"}}}\n\n")
	}))
	defer srv.Close()

	cli, err := NewHTTPClient(HTTPClientConfig{
		BaseURL:      srv.URL,
		RoundTripper: srv.Client().Transport,
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	var got []harness.TurnEvent
	if err := cli.StreamSessionEvents(context.Background(), "oc-sse-1", func(evt harness.TurnEvent) {
		got = append(got, evt)
	}); err != nil {
		t.Fatalf("StreamSessionEvents: %v", err)
	}
	if len(got) != 1 || got[0].Type != harness.TurnEventToolUse || got[0].ToolName != "bash" {
		t.Fatalf("got events = %+v; want 1 tool_use(bash) after skipping oversized event", got)
	}
}

func TestOpenCodeDriverClassifiesNonTransientProviderErrors(t *testing.T) {
	t.Run("provider_internal_missing_credential_is_non_transient", func(t *testing.T) {
		err := classifyStructuredError(&structuredError{
			Type:    "provider.internal",
			Message: "the configured model provider credential is unavailable",
			Status:  http.StatusServiceUnavailable,
		})
		if !errors.Is(err, harness.ErrNonTransientTurn) {
			t.Fatalf("err = %v; want ErrNonTransientTurn", err)
		}
	})

	t.Run("http_401_403_404_are_non_transient_while_502_is_transient", func(t *testing.T) {
		for _, status := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
			err := classifyHTTPError("switch model", status, []byte(`{"error":"rejected"}`))
			if !errors.Is(err, harness.ErrNonTransientTurn) {
				t.Fatalf("status %d err = %v; want ErrNonTransientTurn", status, err)
			}
		}
		transientErr := classifyHTTPError("send prompt", http.StatusBadGateway, []byte("bad gateway"))
		if errors.Is(transientErr, harness.ErrNonTransientTurn) {
			t.Fatalf("502 err = %v; must remain transient", transientErr)
		}
	})
}

func TestOpenCodeDriverEnforcesReadOnlyBoundary(t *testing.T) {
	type capturedCall struct {
		attachedMCP      []string
		permissions      []permissionRule
		execHeader       string
		actionHeader     string
		proxyTurnPathHdr string
		sessionDir       string
	}
	runCase := func(t *testing.T, req harness.TurnRequest) capturedCall {
		t.Helper()
		var (
			mu   sync.Mutex
			caps capturedCall
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/api/session":
				var payload struct {
					Location struct {
						Directory string `json:"directory"`
					} `json:"location"`
				}
				_ = json.NewDecoder(r.Body).Decode(&payload)
				mu.Lock()
				caps.sessionDir = payload.Location.Directory
				mu.Unlock()
				_, _ = io.WriteString(w, `{"data":{"id":"oc-ro-1"}}`)
			case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/experimental/mcp/"):
				name := strings.TrimPrefix(r.URL.Path, "/api/experimental/mcp/")
				mu.Lock()
				caps.attachedMCP = append(caps.attachedMCP, name)
				mu.Unlock()
				_, _ = io.WriteString(w, `{}`)
			case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/experimental/mcp/"):
				_, _ = io.WriteString(w, `{}`)
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/move"):
				_, _ = io.WriteString(w, `{}`)
			case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/session/"):
				var payload struct {
					Permissions []permissionRule `json:"permissions"`
				}
				_ = json.NewDecoder(r.Body).Decode(&payload)
				mu.Lock()
				caps.permissions = payload.Permissions
				mu.Unlock()
				_, _ = io.WriteString(w, `{}`)
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/prompt"):
				mu.Lock()
				caps.execHeader = r.Header.Get("X-Kodema-Execution")
				caps.actionHeader = r.Header.Get("X-Kodema-Action")
				caps.proxyTurnPathHdr = r.Header.Get("X-Kodema-Proxy-Turn-Path")
				mu.Unlock()
				_, _ = io.WriteString(w, `{"data":{"id":"u-1"}}`)
			case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/wait"):
				_, _ = io.WriteString(w, `{}`)
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/message"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": []map[string]any{
						{"id": "idle-1", "type": "idle", "outcome": "completed"},
						{"id": "a-1", "type": "assistant", "content": []map[string]any{{"type": "text", "text": "ro ok"}}},
						{"id": "u-1", "type": "user"},
					},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		cli, err := NewHTTPClient(HTTPClientConfig{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
		})
		if err != nil {
			t.Fatalf("NewHTTPClient: %v", err)
		}
		drv, err := NewDriver(DriverConfig{Client: cli})
		if err != nil {
			t.Fatalf("NewDriver: %v", err)
		}
		res, err := drv.RunTurn(context.Background(), req, nil)
		if err != nil {
			t.Fatalf("RunTurn: %v", err)
		}
		if res.Text != "ro ok" {
			t.Fatalf("res.Text = %q; want ro ok", res.Text)
		}
		return caps
	}

	t.Run("confined_tools_denies_wildcard_allows_only_kodema_ro_and_strips_writer_mcp", func(t *testing.T) {
		caps := runCase(t, harness.TurnRequest{
			Mode:                harness.ModeChat,
			ReadOnly:            true,
			FreshSession:        true,
			ExecutionID:         "exec-must-not-leak",
			ActionID:            "act-must-not-leak",
			Workdir:             t.TempDir(),
			PerTurnProxyRouting: true,
			Proxy:               harness.TurnProxyBinding{TurnPrefix: "/dturn/turn-42"},
			Prompt:              "Explain auth",
			MCPServers: map[string]harness.MCPServerConfig{
				"sandbox":                     {Name: "sandbox", Type: "remote", URL: "http://127.0.0.1:9999/mcp", Enabled: true},
				harness.ReadOnlyMCPServerName: {Name: harness.ReadOnlyMCPServerName, Type: "remote", URL: "http://127.0.0.1:12345/mcp", Enabled: true},
			},
		})
		if !slices.Equal(caps.attachedMCP, []string{harness.ReadOnlyMCPServerName}) {
			t.Fatalf("attachedMCP = %v; want ONLY [%s]", caps.attachedMCP, harness.ReadOnlyMCPServerName)
		}
		if len(caps.permissions) == 0 || caps.permissions[0] != (permissionRule{Action: "*", Resource: "*", Effect: "deny"}) {
			t.Fatalf("first permission rule = %+v; want deny *", caps.permissions)
		}
		for _, rule := range caps.permissions[1:] {
			if rule.Effect != "allow" || !strings.HasPrefix(rule.Action, harness.ReadOnlyMCPServerName+"_") {
				t.Fatalf("unexpected non-ro allow rule: %+v", rule)
			}
		}
		if caps.execHeader != "" || caps.actionHeader != "" {
			t.Fatalf("read-only turn leaked execution headers (%q, %q)", caps.execHeader, caps.actionHeader)
		}
		if caps.proxyTurnPathHdr != "/dturn/turn-42" {
			t.Fatalf("X-Kodema-Proxy-Turn-Path = %q; want /dturn/turn-42", caps.proxyTurnPathHdr)
		}
	})

	t.Run("coding_sandbox_denies_ambient_tools", func(t *testing.T) {
		caps := runCase(t, harness.TurnRequest{
			Mode: harness.ModeImplement, CheckoutCommit: strings.Repeat("a", 40), ExecutionID: "parent", ActionID: "action", FreshSession: true, Prompt: "edit",
			MCPServers: map[string]harness.MCPServerConfig{"sandbox": {Name: "sandbox", Type: "remote", URL: "http://127.0.0.1:9999/mcp", Enabled: true}},
		})
		if caps.execHeader != "parent" || len(caps.permissions) != 7 || caps.permissions[0].Action != "*" || caps.permissions[0].Effect != "deny" {
			t.Fatal(caps)
		}
		for _, rule := range caps.permissions[1:] {
			if rule.Effect != "allow" || !strings.HasPrefix(rule.Action, "sandbox_") {
				t.Fatal(rule)
			}
		}
	})

	t.Run("repo_free_text_only_denies_all_tools_and_uses_isolated_dir", func(t *testing.T) {
		caps := runCase(t, harness.TurnRequest{
			Mode:         harness.ModePlan,
			FreshSession: true,
			Prompt:       "Draft a high-level plan",
		})
		if len(caps.attachedMCP) != 0 {
			t.Fatalf("attachedMCP = %v; want empty", caps.attachedMCP)
		}
		wantPerms := []permissionRule{{Action: "*", Resource: "*", Effect: "deny"}}
		if !slices.Equal(caps.permissions, wantPerms) {
			t.Fatalf("permissions = %+v; want %+v", caps.permissions, wantPerms)
		}
		if caps.sessionDir == "" {
			t.Fatal("expected ephemeral isolated session directory when Workdir is empty")
		}
	})
}
