package app

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

type staticCred string

func (s staticCred) Credential(context.Context) (client.Credential, error) {
	return client.Credential{Kind: client.KindSession, Token: string(s), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

type noopHandler struct {
	mu       sync.Mutex
	resolved chan api.ExecutionRequestResolveRequest
	item     api.InboxItem
	exec     api.ExecutionInspectResult
	served   bool
}

func (h *noopHandler) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	encode := func(v any) api.Result {
		b, _ := json.Marshal(v)
		return api.Result{Operation: inv.Operation, Body: b}
	}
	switch inv.Operation {
	case servicekit.OperationInbox:
		if h.served {
			return encode(api.ThreadInboxResult{}), nil
		}
		return encode(api.ThreadInboxResult{Items: []api.InboxItem{h.item}}), nil
	case servicekit.OperationInspect:
		return encode(h.exec), nil
	case harness.OperationThreadRead:
		return encode(api.ThreadReadResult{ThreadID: h.item.ThreadID, Title: "App Test", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice"}), nil
	case harness.OperationKVPut:
		return encode(api.KVPutResult{Key: api.KVKeyPrefix + strings.Repeat("a", 64)}), nil
	case harness.OperationThreadComment:
		return encode(api.ThreadCommentResult{ContentVersion: 2}), nil
	case harness.OperationEventPublish:
		return encode(api.EventPublishResult{EventID: "evt-1"}), nil
	case servicekit.OperationResolve:
		var req api.ExecutionRequestResolveRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		h.served = true
		select {
		case h.resolved <- req:
		default:
		}
		return encode(api.ExecutionRequestResolveResult{ExecutionVersion: 2, ActionVersion: 2}), nil
	default:
		return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "unsupported " + inv.Operation}
	}
}

type proxyCheckingDriver struct {
	name             string
	staticKeyToCheck string
}

func (d proxyCheckingDriver) Name() string { return d.name }
func (d proxyCheckingDriver) Abort(context.Context, string) error {
	return nil
}
func (d proxyCheckingDriver) RunTurn(ctx context.Context, req harness.TurnRequest, onEvent func(harness.TurnEvent)) (harness.TurnResult, error) {
	if req.Proxy.BaseURL == "" || !strings.HasPrefix(req.Proxy.Token, "hturn.") {
		return harness.TurnResult{}, &api.Error{Code: api.CodeInternalFailure, Message: "CLI harness missing automatic loopback proxy binding"}
	}
	cli := &http.Client{Transport: harness.DefaultNoProxyTransport()}
	if d.staticKeyToCheck != "" {
		badReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.Proxy.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
		if err != nil {
			return harness.TurnResult{}, err
		}
		badReq.Header.Set("X-Api-Key", d.staticKeyToCheck)
		badResp, err := cli.Do(badReq)
		if err != nil {
			return harness.TurnResult{}, err
		}
		_ = badResp.Body.Close()
		if badResp.StatusCode != http.StatusUnauthorized {
			return harness.TurnResult{}, &api.Error{Code: api.CodeInternalFailure, Message: "CLI loopback proxy accepted static ProxyAPIKey"}
		}
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, req.Proxy.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
	if err != nil {
		return harness.TurnResult{}, err
	}
	httpReq.Header.Set("X-Api-Key", req.Proxy.Token)
	resp, err := cli.Do(httpReq)
	if err != nil {
		return harness.TurnResult{}, err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return harness.TurnResult{}, &api.Error{Code: api.CodeInternalFailure, Message: "proxy call failed"}
	}
	onEvent(harness.TurnEvent{Type: harness.TurnEventSession, SessionID: d.name + "-sess-1"})
	return harness.TurnResult{SessionID: d.name + "-sess-1", Text: "ok from " + d.name}, nil
}

func TestRunCLIKindsAutoStartLoopbackProxyAndResolveTurn(t *testing.T) {
	for _, kind := range []servicekit.ServiceKind{servicekit.KindClaude, servicekit.KindCodex, servicekit.KindPi} {
		t.Run(string(kind), func(t *testing.T) {
			var (
				mu       sync.Mutex
				seenExec string
				seenAct  string
				seenAuth string
			)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				seenExec = r.Header.Get("X-Kodema-Execution")
				seenAct = r.Header.Get("X-Kodema-Action")
				seenAuth = r.Header.Get("Authorization")
				mu.Unlock()
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			defer upstream.Close()

			deadline := time.Now().Add(10 * time.Minute)
			subj := &api.Subject{Fields: []api.SubjectField{{Name: "mode", Kind: "string", Value: "chat"}}}
			svcID := "svc-" + string(kind)
			h := &noopHandler{
				resolved: make(chan api.ExecutionRequestResolveRequest, 1),
				item: api.InboxItem{
					Kind:        servicekit.RequestInboxKind,
					ThreadID:    "task-app-1",
					ExecutionID: "exec-app-1",
					ActionID:    "act-app-1",
					Assignment:  "service/" + svcID,
					Version:     1,
					At:          deadline,
					Subject:     subj,
					Outputs:     []string{harness.OutputSessionID},
				},
				exec: api.ExecutionInspectResult{
					ExecutionID: "exec-app-1",
					ThreadID:    "task-app-1",
					State:       "running",
					Version:     1,
					Cleanup:     api.ExecutionCleanup{State: "none"},
					Actions: []api.ExecutionAction{{
						ActionID:   "act-app-1",
						Name:       "chat",
						Kind:       "request",
						State:      "running",
						Assignment: "service/" + svcID,
						Version:    1,
						Deadline:   &deadline,
						Subject:    subj,
					}},
				},
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			runErr := make(chan error, 1)
			go func() {
				runErr <- Run(ctx, Config{
					Kind:           kind,
					ServiceID:      id.PrincipalID(svcID),
					TenantID:       id.TenantID("tenant-1"),
					ProjectID:      id.ProjectID("project-1"),
					StateDirectory: t.TempDir(),
					BaseURL:        upstream.URL,
					ProxyAPIKey:    "static-cli-proxy-key-must-be-rejected",
					Credentials:    staticCred("kodsvc." + svcID + ".tok"),
					Handler:        h,
					Driver:         proxyCheckingDriver{name: string(kind), staticKeyToCheck: "static-cli-proxy-key-must-be-rejected"},
					RoundTripper:   upstream.Client().Transport,
					RescanInterval: time.Hour,
					Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
				})
			}()

			select {
			case res := <-h.resolved:
				if res.Decision != servicekit.DecisionPass || res.Outputs[harness.OutputSessionID] != string(kind)+"-sess-1" {
					t.Fatalf("unexpected resolve: %+v", res)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for turn resolution")
			}

			cancel()
			if err := <-runErr; err != nil {
				t.Fatalf("Run: %v", err)
			}

			mu.Lock()
			if seenExec != "exec-app-1" || seenAct != "act-app-1" || seenAuth != "Bearer kodsvc."+svcID+".tok" {
				t.Fatalf("upstream headers = (%q, %q, %q)", seenExec, seenAct, seenAuth)
			}
			mu.Unlock()
		})
	}
}

func TestRunRejectsPiProviderWithoutModel(t *testing.T) {
	err := Run(context.Background(), Config{
		Kind:           servicekit.KindPi,
		ServiceID:      id.PrincipalID("svc-pi"),
		TenantID:       id.TenantID("tenant-1"),
		ProjectID:      id.ProjectID("project-1"),
		StateDirectory: t.TempDir(),
		Provider:       "anthropic",
		Model:          "",
		Handler:        &noopHandler{},
	})
	if err == nil || !strings.Contains(err.Error(), "--provider requires --model") {
		t.Fatalf("Run(pi with provider and no model) err = %v; want --provider requires --model", err)
	}
}
