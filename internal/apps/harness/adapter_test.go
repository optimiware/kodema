package harness

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type recordedKVPut struct {
	Key         string
	ContentType string
	Data        []byte
}

type recordedComment struct {
	ThreadID        string
	Body            string
	References      []string
	ExpectedVersion uint64
	IdempotencyKey  string
}

type mockHandler struct {
	mu                     sync.Mutex
	inboxItems             []api.InboxItem
	executions             map[string]api.ExecutionInspectResult
	task                   api.ThreadReadResult
	kvStore                map[string][]byte
	kvPuts                 []recordedKVPut
	comments               []recordedComment
	events                 []api.EventPublishRequest
	resolves               []api.ExecutionRequestResolveRequest
	commentConflictsRemain int
}

func newMockHandler() *mockHandler {
	return &mockHandler{
		executions: make(map[string]api.ExecutionInspectResult),
		kvStore:    make(map[string][]byte),
	}
}

func (h *mockHandler) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	encode := func(v any) api.Result {
		b, _ := json.Marshal(v)
		return api.Result{Operation: inv.Operation, Body: b}
	}

	switch inv.Operation {
	case servicekit.OperationInbox:
		return encode(api.ThreadInboxResult{Items: append([]api.InboxItem(nil), h.inboxItems...)}), nil
	case servicekit.OperationInspect:
		var req api.ExecutionInspectRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		exec, ok := h.executions[req.ExecutionID]
		if !ok {
			return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "not found"}
		}
		return encode(exec), nil
	case OperationThreadRead:
		return encode(h.task), nil
	case OperationKVGet:
		var req api.KVGetRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		raw, ok := h.kvStore[req.Key]
		if !ok {
			return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "kv not found"}
		}
		return encode(api.KVGetResult{
			CreatedBy:   "author",
			CreatedAt:   time.Now().UTC(),
			Key:         req.Key,
			ProjectID:   req.ProjectID,
			SizeBytes:   int64(len(raw)),
			ContentType: "text/plain",
			DataBase64:  base64.StdEncoding.EncodeToString(raw),
		}), nil
	case OperationKVPut:
		var req api.KVPutRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		var raw []byte
		if req.DataBase64 != nil {
			raw, _ = base64.StdEncoding.DecodeString(*req.DataBase64)
		}
		sum := sha256.Sum256(raw)
		key := api.KVKeyPrefix + hex.EncodeToString(sum[:])
		h.kvStore[key] = raw
		h.kvPuts = append(h.kvPuts, recordedKVPut{
			Key:         key,
			ContentType: req.ContentType,
			Data:        raw,
		})
		return encode(api.KVPutResult{
			Key:         key,
			ProjectID:   req.ProjectID,
			SizeBytes:   int64(len(raw)),
			ContentType: req.ContentType,
			CreatedAt:   time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC),
		}), nil
	case OperationThreadComment:
		if h.commentConflictsRemain > 0 {
			h.commentConflictsRemain--
			h.task.ContentVersion++
			return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "stale version"}
		}
		var req api.ThreadCommentRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		var exp uint64
		if inv.Request.ExpectedVersion != nil {
			exp = *inv.Request.ExpectedVersion
		}
		h.comments = append(h.comments, recordedComment{
			ThreadID:        req.ThreadID,
			Body:            req.Body,
			References:      append([]string(nil), req.References...),
			ExpectedVersion: exp,
			IdempotencyKey:  inv.Request.IdempotencyKey,
		})
		h.task.ContentVersion++
		return encode(api.ThreadCommentResult{
			ContentVersion:   h.task.ContentVersion,
			LifecycleVersion: h.task.LifecycleVersion,
		}), nil
	case OperationEventPublish:
		var req api.EventPublishRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		h.events = append(h.events, req)
		return encode(api.EventPublishResult{EventID: "evt-1"}), nil
	case servicekit.OperationResolve:
		var req api.ExecutionRequestResolveRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		h.resolves = append(h.resolves, req)
		return encode(api.ExecutionRequestResolveResult{
			ExecutionVersion: 2,
			ActionVersion:    req.ExpectedActionVersion + 1,
		}), nil
	default:
		return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "unsupported op " + inv.Operation}
	}
}

type fakeDriver struct {
	name    string
	mu      sync.Mutex
	reqs    []TurnRequest
	aborted []string
	fn      func(ctx context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error)
}

func (d *fakeDriver) Name() string { return d.name }

func (d *fakeDriver) RunTurn(ctx context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
	d.mu.Lock()
	d.reqs = append(d.reqs, req)
	d.mu.Unlock()
	return d.fn(ctx, req, onEvent)
}

func (d *fakeDriver) Abort(_ context.Context, sessionID string) error {
	d.mu.Lock()
	d.aborted = append(d.aborted, sessionID)
	d.mu.Unlock()
	return nil
}

type fakeWorktrees struct {
	mu       sync.Mutex
	prepared int
	pushed   int
	workdir  string
}

func (w *fakeWorktrees) Prepare(_ context.Context, repository, threadID, _ string) (WorktreeCheckout, error) {
	w.mu.Lock()
	w.prepared++
	w.mu.Unlock()
	return WorktreeCheckout{
		Repository:   repository,
		ThreadID:     threadID,
		Branch:       "refs/heads/work/" + threadID,
		WorktreePath: w.workdir,
		BaseCommit:   strings.Repeat("a", 40),
	}, nil
}

func (w *fakeWorktrees) CommitAndPush(_ context.Context, checkout WorktreeCheckout, _ string) (WorktreePushResult, error) {
	w.mu.Lock()
	w.pushed++
	w.mu.Unlock()
	return WorktreePushResult{
		Branch:    checkout.Branch,
		Candidate: strings.Repeat("b", 40),
		Committed: true,
	}, nil
}

func (w *fakeWorktrees) Remove(context.Context, string, string) error { return nil }

func makeSubject(pairs ...string) *api.Subject {
	fields := make([]api.SubjectField, 0, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		fields = append(fields, api.SubjectField{Name: pairs[i], Kind: "string", Value: pairs[i+1]})
	}
	return &api.Subject{Fields: fields}
}

func TestCodingReviewUsesSucceededMappedCandidate(t *testing.T) {
	f := newCodingFixture(t)
	e := f.executions["e1"]
	sha := gitTest(t, f.seed, "rev-parse", "HEAD")
	e.Actions[0].State = "succeeded"
	e.Actions[0].Outputs = map[string]string{"sha": sha}
	e.Actions[0].Decision = "pass"
	e.Actions[0].Actor = "coder"
	e.Actions[0].AnsweredAt = new(time.Now().UTC())
	e.CurrentAction = 1
	a := api.ExecutionAction{ActionID: "a2", Name: "review", Index: 1, Kind: "request", State: "running", Assignment: "service/reviewer", Version: 3, Subject: makeSubject("mode", "ai_review", "candidate", sha), Deadline: e.Actions[0].Deadline, ChecksRevision: &api.RevisionCheck{From: "implement.outputs.sha"}}
	e.Actions = append(e.Actions, a)
	f.executions["e1"] = e
	item := &f.inboxItems[0]
	item.ActionID, item.Assignment, item.Subject, item.Outputs = a.ActionID, a.Assignment, a.Subject, []string{"review_key", "transcript_key", "candidate"}
	drv := &fakeDriver{name: "claude", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		if !r.ReadOnly || !r.FreshSession || r.CheckoutCommit != sha || r.ReadOnlyWorkspace.PinnedCommit() != sha || gitTest(t, r.Workdir, "rev-parse", "HEAD") != sha {
			t.Fatal("wrong review input")
		}
		return TurnResult{Text: "looks good"}, nil
	}}
	adapter := f.adapter(t, drv)
	adapter.serviceID = "reviewer"
	if err := adapter.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.resolves) != 1 || f.resolves[0].Decision != "pass" || !api.ValidKVKey(f.resolves[0].Outputs["review_key"]) {
		t.Fatalf("resolution %+v", f.resolves)
	}
	outputs := f.resolves[0].Outputs
	if outputs["candidate"] != "" || !strings.Contains(string(f.kvStore[outputs["review_key"]]), sha) {
		t.Fatal("report must identify reviewed SHA without publishing it")
	}
	var transcript TurnTranscript
	if err := json.Unmarshal(f.kvStore[outputs["transcript_key"]], &transcript); err != nil || transcript.Candidate != sha {
		t.Fatalf("transcript reviewed %q: %v", transcript.Candidate, err)
	}
	e.Actions[0].State = "failed"
	if _, err := codingSubject(e, a, *item); err == nil {
		t.Fatal("accepted failed producer")
	}
}

func TestCodingRestorePublishedFeedbackAndNoOp(t *testing.T) {
	f := newCodingFixture(t)
	w := f.w
	now := time.Now().UTC()
	sha := gitTest(t, f.seed, "rev-parse", "HEAD")
	gitTest(t, f.seed, "push", "origin", sha+":"+w.WorkRef)
	w.WorkCommit, w.CheckoutCommit, w.WorkRefUnborn, w.WorkRevision = sha, sha, false, 1
	w.WorkActor = &api.Actor{ID: "previous-service", Kind: "service"}
	w.WorkOrigin, w.WorkAt, w.WorkExecutionID, w.WorkActionName = "producer", &now, "previous", "build"
	w.SummaryRef = f.kv("earlier summary")
	w.Feedback = []api.RevisionFeedback{{WorkCommit: sha, WorkRevision: 1, Author: api.Actor{ID: "ruth", Kind: "human"}, At: now, Decision: "revise", Note: "Cover empty cart", ActionName: "review", ExecutionID: "feedback", References: []string{f.kv("review report")}}}
	w.PlanRef = f.kv("plan body")
	w.PlanRevision = 1
	s := makeSubject("mode", "fix", "plan_key", api.NormalizeKVURI(w.PlanRef), "session", "reuse")
	f.inboxItems[0].Subject = s
	f.executions["e1"].Actions[0].Subject = s
	drv := &fakeDriver{name: "codex", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		if !r.FreshSession || r.SessionID != "" || r.CheckoutCommit != sha {
			t.Fatal("bad restore")
		}
		for _, text := range []string{"earlier summary", "human/ruth", "Cover empty cart", "review report", "plan body"} {
			if !strings.Contains(r.Prompt, text) {
				t.Fatal("missing " + text)
			}
		}
		return TurnResult{Text: "no change"}, nil
	}}
	if err := f.adapter(t, drv).RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.resolves) != 1 || f.resolves[0].Decision != "pass" || f.resolves[0].Outputs["sha"] != sha || len(f.resolves[0].Outputs) != 1 {
		t.Fatalf("no-op resolution %+v", f.resolves)
	}
}

func TestAdapterChatLiveEventsRedactionAndCommentRetry(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	h.commentConflictsRemain = 2
	h.task = api.ThreadReadResult{
		ThreadID:         "task-chat-1",
		Title:            "Design Q&A",
		Description:      "Explain proxy token sk-secret1234567890abcdef",
		State:            "open",
		ContentVersion:   4,
		LifecycleVersion: 1,
		Initiator:        "oidc-alice",
		Messages: []api.ThreadMessage{
			{Author: "oidc-alice", Body: "How does routing work?", At: now.Add(-time.Minute)},
		},
	}
	subj := makeSubject("mode", "chat")
	deadline := now.Add(10 * time.Minute)
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-chat-1",
		ExecutionID: "exec-chat-1",
		ActionID:    "act-chat-1",
		Assignment:  "service/claude-svc",
		Version:     1,
		At:          deadline,
		Subject:     subj,
		Outputs:     []string{OutputTranscriptKey, OutputSessionID},
	}}
	h.executions["exec-chat-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-chat-1",
		ThreadID:    "task-chat-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-chat-1",
			Name:       "chat",
			Kind:       "request",
			State:      "running",
			Assignment: "service/claude-svc",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	drv := &fakeDriver{
		name: "claude",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			if !strings.Contains(req.Prompt, "How does routing work?") {
				return TurnResult{}, fmt.Errorf("prompt missing task message")
			}
			if !req.FreshSession {
				return TurnResult{}, fmt.Errorf("expected fresh session on first turn")
			}
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-claude-1"})
			onEvent(TurnEvent{Type: TurnEventToolUse, SessionID: "sess-claude-1", ToolName: "Read", Message: "token=kodsvc.svc1.supersecrettok"})
			onEvent(TurnEvent{Type: TurnEventToolResult, SessionID: "sess-claude-1", ToolName: "Read"})
			return TurnResult{
				SessionID:   "sess-claude-1",
				Text:        "Routing uses loopback proxy with hturn.0123456789abcdef0123456789abcdef and Bearer secret-bearer-token-999.",
				ToolSummary: []string{"Read"},
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:      servicekit.KindClaude,
		ServiceID: id.PrincipalID("claude-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("project-1"),
		Handler:   h,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	// Verify live event.publish received tool_use + tool_result + started + completed, all redacted.
	var sawToolUse bool
	for _, evt := range h.events {
		raw := string(evt.Data)
		if strings.Contains(raw, "supersecrettok") {
			t.Fatalf("live event leaked secret: %s", raw)
		}
		if strings.Contains(raw, `"phase":"tool_use"`) && strings.Contains(raw, "Read") {
			sawToolUse = true
		}
	}
	if !sawToolUse {
		t.Fatalf("expected live tool_use event in event.publish, got %d events", len(h.events))
	}

	// Verify KV transcript is redacted and zero duplicate thread.comment dual-writes occurred.
	if len(h.kvPuts) != 1 {
		t.Fatalf("kvPuts = %d; want 1", len(h.kvPuts))
	}
	transcriptJSON := string(h.kvPuts[0].Data)
	for _, secret := range []string{"sk-secret1234567890abcdef", "hturn.0123456789abcdef0123456789abcdef", "secret-bearer-token-999"} {
		if strings.Contains(transcriptJSON, secret) {
			t.Fatalf("transcript leaked secret %q: %s", secret, transcriptJSON)
		}
	}
	if len(h.comments) != 0 {
		t.Fatalf("comments = %d; want 0 (no duplicate thread.comment dual-writing)", len(h.comments))
	}

	// Verify resolve outputs and persisted ThreadState.
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass {
		t.Fatalf("resolves = %+v; want 1 pass", h.resolves)
	}
	if h.resolves[0].Outputs[OutputSessionID] != "sess-claude-1" || h.resolves[0].Outputs[OutputTranscriptKey] != h.kvPuts[0].Key {
		t.Fatalf("outputs = %+v", h.resolves[0].Outputs)
	}
}

func TestAdapterSessionReuseAutoFreshOnFixAndPostBudgetExceeded(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	h.task = api.ThreadReadResult{ThreadID: "task-flow-1", Title: "Build feature", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice"}
	wt := &fakeWorktrees{workdir: t.TempDir()}
	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"code":"budget_exceeded"}`)
	}))
	defer upstream.Close()
	proxy, _ := newTestProxy(t, upstream.URL, "", upstream.Client().Transport)

	turnNum := 0
	drv := &fakeDriver{
		name: "codex",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			turnNum++
			switch turnNum {
			case 1: // plan -> fresh
				onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-1"})
				return TurnResult{SessionID: "sess-1", Text: "Plan ready"}, nil
			case 2: // implement -> reuse sess-1
				if req.FreshSession || req.SessionID != "sess-1" {
					return TurnResult{}, fmt.Errorf("turn 2 want reuse sess-1, got fresh=%v sid=%q", req.FreshSession, req.SessionID)
				}
				return TurnResult{SessionID: "sess-1", Text: "Implemented"}, nil
			case 3: // fix -> auto-fresh
				if !req.FreshSession || req.SessionID != "" {
					return TurnResult{}, fmt.Errorf("turn 3 (fix) want auto-fresh, got fresh=%v sid=%q", req.FreshSession, req.SessionID)
				}
				onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-2"})
				// Trigger a real 429 through the loopback proxy!
				httpReq, _ := http.NewRequest(http.MethodPost, req.Proxy.OpenAIBaseURL+"/chat/completions", strings.NewReader(`{}`))
				httpReq.Header.Set("Authorization", "Bearer "+req.Proxy.Token)
				resp, err := (&http.Client{Transport: DefaultNoProxyTransport()}).Do(httpReq)
				if err == nil {
					_ = resp.Body.Close()
				}
				return TurnResult{SessionID: "sess-2"}, errors.New("cli exited with code 1")
			case 4: // implement after budget_exceeded -> auto-fresh!
				if !req.FreshSession || req.SessionID != "" {
					return TurnResult{}, fmt.Errorf("turn 4 (post budget_exceeded) want auto-fresh, got fresh=%v sid=%q", req.FreshSession, req.SessionID)
				}
				onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-3"})
				return TurnResult{SessionID: "sess-3", Text: "Recovered cleanly"}, nil
			default:
				return TurnResult{}, fmt.Errorf("unexpected turn %d", turnNum)
			}
		},
	}

	adapter, err := NewAdapter(AdapterConfig{
		Kind:                servicekit.KindCodex,
		ServiceID:           id.PrincipalID("codex-svc"),
		TenantID:            id.TenantID("tenant-1"),
		ProjectID:           id.ProjectID("project-1"),
		Handler:             h,
		Driver:              drv,
		Store:               store,
		Worktrees:           wt,
		Proxy:               proxy,
		PerTurnProxyRouting: true,
		Clock:               fixedClock{now: now},
		Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	runStep := func(execID, actID string, subj *api.Subject, outputs []string) {
		t.Helper()
		deadline := now.Add(10 * time.Minute)
		h.mu.Lock()
		h.inboxItems = []api.InboxItem{{
			Kind:        servicekit.RequestInboxKind,
			ThreadID:    "task-flow-1",
			ExecutionID: execID,
			ActionID:    actID,
			Assignment:  "service/codex-svc",
			Version:     1,
			At:          deadline,
			Subject:     subj,
			Outputs:     outputs,
		}}
		h.executions[execID] = api.ExecutionInspectResult{
			ExecutionID: execID,
			ThreadID:    "task-flow-1",
			State:       "running",
			Version:     1,
			Cleanup:     api.ExecutionCleanup{State: "none"},
			Actions: []api.ExecutionAction{{
				ActionID:   actID,
				Name:       "harness-step",
				Kind:       "request",
				State:      "running",
				Assignment: "service/codex-svc",
				Version:    1,
				Deadline:   &deadline,
				Subject:    subj,
			}},
		}
		h.mu.Unlock()
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce(%s): %v", execID, err)
		}
	}

	runStep("exec-1", "act-1", makeSubject("mode", "plan"), []string{OutputPlanKey, OutputSessionID})
	runStep("exec-2", "act-2", makeSubject("mode", "implement", "repository", "shop/web"), []string{OutputBranch, OutputCandidate, OutputSessionID})
	runStep("exec-3", "act-3", makeSubject("mode", "fix", "repository", "shop/web"), []string{OutputBranch, OutputCandidate})
	runStep("exec-4", "act-4", makeSubject("mode", "implement", "repository", "shop/web"), []string{OutputBranch, OutputCandidate, OutputSessionID})

	if len(h.resolves) != 4 {
		t.Fatalf("resolves = %d; want 4", len(h.resolves))
	}
	if h.resolves[2].Decision != servicekit.DecisionFail || !strings.Contains(h.resolves[2].Note, "budget_exceeded") {
		t.Fatalf("turn 3 resolve = %+v; want fail with budget_exceeded", h.resolves[2])
	}
	if h.resolves[3].Decision != servicekit.DecisionPass || h.resolves[3].Outputs[OutputSessionID] != "sess-3" {
		t.Fatalf("turn 4 resolve = %+v; want pass with sess-3", h.resolves[3])
	}
	if wt.pushed != 2 {
		t.Fatalf("worktree pushes = %d; want 2 (turns 2 and 4)", wt.pushed)
	}
}

type mockEventStream struct {
	ch chan api.StreamEvent
}

func (s *mockEventStream) StreamEvents(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
	return s, nil
}

func (s *mockEventStream) Next(ctx context.Context) (api.StreamEvent, error) {
	select {
	case evt, ok := <-s.ch:
		if !ok {
			return api.StreamEvent{}, io.EOF
		}
		return evt, nil
	case <-ctx.Done():
		return api.StreamEvent{}, ctx.Err()
	}
}

func (s *mockEventStream) Close() error { return nil }

func TestAdapterLiveSSECancellationAbortsDriver(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	deadline := now.Add(10 * time.Minute)
	subj := makeSubject("mode", "chat")
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-cancel-1",
		ExecutionID: "exec-cancel-1",
		ActionID:    "act-cancel-1",
		Assignment:  "service/pi-svc",
		Version:     1,
		At:          deadline,
		Subject:     subj,
	}}
	h.executions["exec-cancel-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-cancel-1",
		ThreadID:    "task-cancel-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-cancel-1",
			Name:       "chat",
			Kind:       "request",
			State:      "running",
			Assignment: "service/pi-svc",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	turnStarted := make(chan struct{})
	turnCancelled := make(chan struct{})
	drv := &fakeDriver{
		name: "pi",
		fn: func(ctx context.Context, _ TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "pi-sess-cancel"})
			close(turnStarted)
			<-ctx.Done()
			close(turnCancelled)
			return TurnResult{SessionID: "pi-sess-cancel"}, ctx.Err()
		},
	}

	stream := &mockEventStream{ch: make(chan api.StreamEvent, 4)}
	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:           servicekit.KindPi,
		ServiceID:      id.PrincipalID("pi-svc"),
		TenantID:       id.TenantID("tenant-1"),
		ProjectID:      id.ProjectID("project-1"),
		Handler:        h,
		Stream:         stream,
		Driver:         drv,
		Store:          store,
		Clock:          fixedClock{now: now},
		RescanInterval: time.Hour,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- adapter.Run(runCtx)
	}()

	select {
	case <-turnStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for turn start")
	}

	// Send execution.cancelled over SSE!
	stream.ch <- api.StreamEvent{
		Type:      "execution.cancelled",
		SubjectID: "exec-cancel-1",
	}

	select {
	case <-turnCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for turn cancellation")
	}

	cancelRun()
	if err := <-runDone; err != nil {
		t.Fatalf("Run: %v", err)
	}

	drv.mu.Lock()
	defer drv.mu.Unlock()
	if !slices.Contains(drv.aborted, "pi-sess-cancel") {
		t.Fatalf("aborted sessions = %v; want pi-sess-cancel", drv.aborted)
	}
}

func TestAdapterTextDeltasDoNotExhaustLiveStreamEventCap(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	deadline := now.Add(10 * time.Minute)
	subj := makeSubject("mode", "chat")
	h.task = api.ThreadReadResult{
		ThreadID:         "task-delta-1",
		Title:            "Delta Cap Test",
		State:            "open",
		ContentVersion:   1,
		LifecycleVersion: 1,
		Initiator:        "oidc-alice",
	}
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-delta-1",
		ExecutionID: "exec-delta-1",
		ActionID:    "act-delta-1",
		Assignment:  "service/claude-svc",
		Version:     1,
		At:          deadline,
		Subject:     subj,
		Outputs:     []string{OutputSessionID},
	}}
	h.executions["exec-delta-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-delta-1",
		ThreadID:    "task-delta-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-delta-1",
			Name:       "chat",
			Kind:       "request",
			State:      "running",
			Assignment: "service/claude-svc",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	drv := &fakeDriver{
		name: "claude",
		fn: func(_ context.Context, _ TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-delta-1"})
			// Emit well over maxLiveStreamEvents (64) unpublished TurnEventText deltas
			// and empty progress events before emitting a tool_use event.
			for i := 0; i < maxLiveStreamEvents+32; i++ {
				onEvent(TurnEvent{Type: TurnEventText, SessionID: "sess-delta-1", Text: "tok "})
			}
			onEvent(TurnEvent{Type: TurnEventProgress, SessionID: "sess-delta-1", Message: "   "})
			onEvent(TurnEvent{Type: TurnEventToolUse, SessionID: "sess-delta-1", ToolName: "Edit", Message: "main.go"})
			return TurnResult{SessionID: "sess-delta-1", Text: "done"}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:           servicekit.KindClaude,
		ServiceID:      id.PrincipalID("claude-svc"),
		TenantID:       id.TenantID("tenant-1"),
		ProjectID:      id.ProjectID("project-1"),
		Handler:        h,
		Driver:         drv,
		Store:          store,
		Clock:          fixedClock{now: now},
		RescanInterval: time.Hour,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	var sawToolUse bool
	for _, ev := range h.events {
		var data map[string]any
		if json.Unmarshal(ev.Data, &data) == nil && data["phase"] == "tool_use" && data["detail"] == "Edit: main.go" {
			sawToolUse = true
		}
	}
	if !sawToolUse {
		t.Fatalf("expected tool_use event to be published after >%d TurnEventText deltas; got events=%+v", maxLiveStreamEvents, h.events)
	}
}

func TestRedactSecretsBroadensHturnAndGoogAPIKey(t *testing.T) {
	input := "tok=hturn.AbCdEfGhIjKlMnOp_1234-XYZ hdr x-goog-api-key: AIzaSuperSecretKey12345 json {\"X-Goog-Api-Key\":\"another-secret-val\"}"
	got := RedactSecrets(input)
	for _, secret := range []string{"AbCdEfGhIjKlMnOp_1234-XYZ", "AIzaSuperSecretKey12345", "another-secret-val"} {
		if strings.Contains(got, secret) {
			t.Fatalf("RedactSecrets leaked %q in %q", secret, got)
		}
	}
}

func TestAdapterNonTransientProviderCredentialErrorFailsTerminallyWithoutRetry(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	h.task = api.ThreadReadResult{
		ThreadID: "task-cred-1", Title: "Plan without key", State: "open",
		ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-alice",
	}
	subj := makeSubject("mode", "plan")
	deadline := now.Add(10 * time.Minute)
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-cred-1",
		ExecutionID: "exec-cred-1",
		ActionID:    "act-cred-1",
		Assignment:  "service/opencode-pulse",
		Version:     1,
		At:          deadline,
		Subject:     subj,
	}}
	h.executions["exec-cred-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-cred-1",
		ThreadID:    "task-cred-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-cred-1",
			Name:       "plan",
			Kind:       "request",
			State:      "running",
			Assignment: "service/opencode-pulse",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	threadCli := &fakeHarnessThreadClient{}
	var driverCalls atomic.Int32
	drv := &fakeDriver{
		name: "opencode",
		fn: func(_ context.Context, _ TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
			driverCalls.Add(1)
			return TurnResult{}, errors.New("opencode message error: provider.internal: the configured model provider credential is unavailable (key=sk-secretleak1234567890)")
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:      servicekit.KindOpenCode,
		ServiceID: id.PrincipalID("opencode-pulse"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("project-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	// Second reconcile must NOT retry the already-resolved request.
	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("second RunOnce: %v", err)
	}

	if got := driverCalls.Load(); got != 1 {
		t.Fatalf("driverCalls = %d; want 1 (zero retries on non-transient provider credential error)", got)
	}
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionFail {
		t.Fatalf("resolves = %+v; want 1 DecisionFail", h.resolves)
	}
	if !strings.Contains(h.resolves[0].Note, "the configured model provider credential is unavailable") {
		t.Fatalf("resolve note = %q; want provider credential error", h.resolves[0].Note)
	}
	if strings.Contains(h.resolves[0].Note, "sk-secretleak1234567890") {
		t.Fatalf("resolve note leaked secret: %q", h.resolves[0].Note)
	}

	// Verify a secret-redacted durable agent error frame was published to the #140 thread.
	published := threadCli.snapshotPublished()
	var sawErrorFrame bool
	for _, pub := range published {
		if pub.Ephemeral {
			continue
		}
		if pub.Request.Kind == api.ThreadKindAgent && strings.Contains(pub.Request.Body, "the configured model provider credential is unavailable") {
			sawErrorFrame = true
			if strings.Contains(pub.Request.Body, "sk-secretleak1234567890") {
				t.Fatalf("thread frame leaked secret: %q", pub.Request.Body)
			}
		}
	}
	if !sawErrorFrame {
		t.Fatalf("expected durable agent error frame in thread, got %+v", published)
	}
}

func TestAdapterLLMProxyNonTransientStatusFailsTerminally(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantSubstr string
	}{
		{
			name:       "http_503_missing_provider_credential",
			status:     http.StatusServiceUnavailable,
			body:       `{"code":"dependency_unavailable","message":"the configured model provider credential is unavailable"}`,
			wantSubstr: "the configured model provider credential is unavailable",
		},
		{
			name:       "http_401_unauthorized",
			status:     http.StatusUnauthorized,
			body:       `{"error":{"type":"authentication_error","message":"invalid x-api-key"}}`,
			wantSubstr: "HTTP 401",
		},
		{
			name:       "http_403_forbidden",
			status:     http.StatusForbidden,
			body:       `{"error":{"type":"permission_error","message":"model access denied"}}`,
			wantSubstr: "HTTP 403",
		},
		{
			name:       "http_404_model_not_found",
			status:     http.StatusNotFound,
			body:       `{"code":"not_found","message":"the requested model provider is not configured in this project"}`,
			wantSubstr: "HTTP 404",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			proxy, _ := newTestProxy(t, upstream.URL, "", upstream.Client().Transport)

			h := newMockHandler()
			h.task = api.ThreadReadResult{
				ThreadID: "task-px-" + tc.name, Title: "Proxy error", State: "open",
				ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-alice",
			}
			subj := makeSubject("mode", "plan")
			deadline := now.Add(10 * time.Minute)
			execID := "exec-px-1"
			actID := "act-px-1"
			h.inboxItems = []api.InboxItem{{
				Kind:        servicekit.RequestInboxKind,
				ThreadID:    h.task.ThreadID,
				ExecutionID: execID,
				ActionID:    actID,
				Assignment:  "service/codex-svc",
				Version:     1,
				At:          deadline,
				Subject:     subj,
			}}
			h.executions[execID] = api.ExecutionInspectResult{
				ExecutionID: execID,
				ThreadID:    h.task.ThreadID,
				State:       "running",
				Version:     1,
				Cleanup:     api.ExecutionCleanup{State: "none"},
				Actions: []api.ExecutionAction{{
					ActionID:   actID,
					Name:       "plan",
					Kind:       "request",
					State:      "running",
					Assignment: "service/codex-svc",
					Version:    1,
					Deadline:   &deadline,
					Subject:    subj,
				}},
			}

			threadCli := &fakeHarnessThreadClient{}
			var driverCalls atomic.Int32
			drv := &fakeDriver{
				name: "codex",
				fn: func(_ context.Context, req TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
					driverCalls.Add(1)
					httpReq, _ := http.NewRequest(http.MethodPost, req.Proxy.OpenAIBaseURL+"/chat/completions", strings.NewReader(`{}`))
					httpReq.Header.Set("Authorization", "Bearer "+req.Proxy.Token)
					resp, err := (&http.Client{Transport: DefaultNoProxyTransport()}).Do(httpReq)
					if err == nil {
						_, _ = io.ReadAll(resp.Body)
						_ = resp.Body.Close()
					}
					// Driver returns generic exit code error; proxy signal must still classify terminally.
					return TurnResult{}, errors.New("codex exited with code 1")
				},
			}

			store, err := NewFileStateStore(t.TempDir())
			if err != nil {
				t.Fatalf("NewFileStateStore: %v", err)
			}
			adapter, err := NewAdapter(AdapterConfig{
				Kind:                servicekit.KindCodex,
				ServiceID:           id.PrincipalID("codex-svc"),
				TenantID:            id.TenantID("tenant-1"),
				ProjectID:           id.ProjectID("project-1"),
				Handler:             h,
				Thread:              threadCli,
				Driver:              drv,
				Store:               store,
				Proxy:               proxy,
				PerTurnProxyRouting: true,
				Clock:               fixedClock{now: now},
				Logger:              slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				t.Fatalf("NewAdapter: %v", err)
			}

			if err := adapter.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if err := adapter.RunOnce(context.Background()); err != nil {
				t.Fatalf("second RunOnce: %v", err)
			}
			if got := driverCalls.Load(); got != 1 {
				t.Fatalf("driverCalls = %d; want 1", got)
			}
			if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionFail {
				t.Fatalf("resolves = %+v; want 1 DecisionFail", h.resolves)
			}
			if !strings.Contains(h.resolves[0].Note, tc.wantSubstr) {
				t.Fatalf("resolve note = %q; want substring %q", h.resolves[0].Note, tc.wantSubstr)
			}
		})
	}
}

func TestAdapterTransientTurnFailuresRetryWithinCapThenFailTerminally(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	setupFixture := func(t *testing.T, threadID, execID, actID string) (*mockHandler, *fakeHarnessThreadClient, StateStore) {
		t.Helper()
		h := newMockHandler()
		h.task = api.ThreadReadResult{
			ThreadID: threadID, Title: "Transient test", State: "open",
			ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-alice",
		}
		subj := makeSubject("mode", "plan")
		deadline := now.Add(10 * time.Minute)
		h.inboxItems = []api.InboxItem{{
			Kind:        servicekit.RequestInboxKind,
			ThreadID:    threadID,
			ExecutionID: execID,
			ActionID:    actID,
			Assignment:  "service/opencode-svc",
			Version:     1,
			At:          deadline,
			Subject:     subj,
		}}
		h.executions[execID] = api.ExecutionInspectResult{
			ExecutionID: execID,
			ThreadID:    threadID,
			State:       "running",
			Version:     1,
			Cleanup:     api.ExecutionCleanup{State: "none"},
			Actions: []api.ExecutionAction{{
				ActionID:   actID,
				Name:       "plan",
				Kind:       "request",
				State:      "running",
				Assignment: "service/opencode-svc",
				Version:    1,
				Deadline:   &deadline,
				Subject:    subj,
			}},
		}
		store, err := NewFileStateStore(t.TempDir())
		if err != nil {
			t.Fatalf("NewFileStateStore: %v", err)
		}
		return h, &fakeHarnessThreadClient{}, store
	}

	t.Run("transient_network_blip_succeeds_on_retry", func(t *testing.T) {
		h, threadCli, store := setupFixture(t, "task-tr-ok", "exec-tr-ok", "act-tr-ok")
		var attempts atomic.Int32
		drv := &fakeDriver{
			name: "opencode",
			fn: func(_ context.Context, _ TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				if attempts.Add(1) == 1 {
					return TurnResult{}, errors.New("dial tcp 127.0.0.1:4096: connection reset by peer")
				}
				return TurnResult{SessionID: "sess-recovered", Text: "Recovered plan"}, nil
			},
		}
		adapter, err := NewAdapter(AdapterConfig{
			Kind:      servicekit.KindOpenCode,
			ServiceID: id.PrincipalID("opencode-svc"),
			TenantID:  id.TenantID("tenant-1"),
			ProjectID: id.ProjectID("project-1"),
			Handler:   h,
			Thread:    threadCli,
			Driver:    drv,
			Store:     store,
			Clock:     fixedClock{now: now},
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewAdapter: %v", err)
		}

		// Attempt 1 fails transiently -> request stays unresolved for retry.
		if err := adapter.RunOnce(context.Background()); err == nil {
			t.Fatal("expected attempt 1 to return transient error")
		}
		if len(h.resolves) != 0 {
			t.Fatalf("resolves after transient attempt 1 = %+v; want 0", h.resolves)
		}

		// Attempt 2 succeeds -> request resolves with DecisionPass and zero error frames.
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("attempt 2 RunOnce: %v", err)
		}
		if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass {
			t.Fatalf("resolves = %+v; want 1 DecisionPass", h.resolves)
		}
		for _, pub := range threadCli.snapshotPublished() {
			if !pub.Ephemeral && strings.Contains(pub.Request.Body, "Turn failed:") {
				t.Fatalf("unexpected Turn failed frame published on recovered transient error: %+v", pub)
			}
		}
	})

	t.Run("repeated_transient_failures_exhaust_retry_cap_and_fail_terminally", func(t *testing.T) {
		h, threadCli, store := setupFixture(t, "task-tr-cap", "exec-tr-cap", "act-tr-cap")
		var attempts atomic.Int32
		drv := &fakeDriver{
			name: "opencode",
			fn: func(_ context.Context, _ TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				attempts.Add(1)
				return TurnResult{}, errors.New("upstream gateway 502 bad gateway")
			},
		}
		adapter, err := NewAdapter(AdapterConfig{
			Kind:            servicekit.KindOpenCode,
			ServiceID:       id.PrincipalID("opencode-svc"),
			TenantID:        id.TenantID("tenant-1"),
			ProjectID:       id.ProjectID("project-1"),
			Handler:         h,
			Thread:          threadCli,
			Driver:          drv,
			Store:           store,
			MaxTurnAttempts: 3,
			Clock:           fixedClock{now: now},
			Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewAdapter: %v", err)
		}

		// Attempts 1 & 2 return transient errors and leave request open.
		for i := 1; i <= 2; i++ {
			if err := adapter.RunOnce(context.Background()); err == nil {
				t.Fatalf("attempt %d: expected transient error", i)
			}
			if len(h.resolves) != 0 {
				t.Fatalf("attempt %d: resolves = %+v; want 0 before cap", i, h.resolves)
			}
		}
		// Attempt 3 exhausts cap -> fails terminally and resolves request.
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("attempt 3 RunOnce: %v", err)
		}
		// Attempt 4 (extra reconcile) is a no-op.
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("attempt 4 RunOnce: %v", err)
		}

		if got := attempts.Load(); got != 3 {
			t.Fatalf("driver attempts = %d; want 3", got)
		}
		if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionFail {
			t.Fatalf("resolves = %+v; want 1 DecisionFail", h.resolves)
		}
		if !strings.Contains(h.resolves[0].Note, "after 3 attempts") {
			t.Fatalf("resolve note = %q; want mention of exhausted attempts", h.resolves[0].Note)
		}
		var sawErrorFrame bool
		for _, pub := range threadCli.snapshotPublished() {
			if !pub.Ephemeral && pub.Request.Kind == api.ThreadKindAgent && strings.Contains(pub.Request.Body, "after 3 attempts") {
				sawErrorFrame = true
			}
		}
		if !sawErrorFrame {
			t.Fatalf("expected durable agent error frame after retry cap exhaustion, got %+v", threadCli.snapshotPublished())
		}
	})

	t.Run("context_cancellation_does_not_fail_request_or_consume_retries", func(t *testing.T) {
		h, threadCli, store := setupFixture(t, "task-tr-cancel", "exec-tr-cancel", "act-tr-cancel")
		ctx, cancel := context.WithCancel(context.Background())
		drv := &fakeDriver{
			name: "opencode",
			fn: func(turnCtx context.Context, _ TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				cancel()
				<-turnCtx.Done()
				return TurnResult{}, turnCtx.Err()
			},
		}
		adapter, err := NewAdapter(AdapterConfig{
			Kind:            servicekit.KindOpenCode,
			ServiceID:       id.PrincipalID("opencode-svc"),
			TenantID:        id.TenantID("tenant-1"),
			ProjectID:       id.ProjectID("project-1"),
			Handler:         h,
			Thread:          threadCli,
			Driver:          drv,
			Store:           store,
			MaxTurnAttempts: 1,
			Clock:           fixedClock{now: now},
			Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewAdapter: %v", err)
		}

		if err := adapter.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce on cancel: %v", err)
		}
		if len(h.resolves) != 0 {
			t.Fatalf("resolves on cancel = %+v; want 0", h.resolves)
		}
	})
}

type fakeSandboxManager struct {
	mu          sync.Mutex
	acquired    []SandboxRequest
	released    []SandboxLease
	committed   int
	endpointURL string
	token       string
}

var (
	_ SandboxManager   = (*fakeSandboxManager)(nil)
	_ SandboxCommitter = (*fakeSandboxManager)(nil)
)

func (m *fakeSandboxManager) Acquire(_ context.Context, req SandboxRequest) (SandboxLease, error) {
	m.mu.Lock()
	m.acquired = append(m.acquired, req)
	endpoint := m.endpointURL
	if endpoint == "" {
		endpoint = "http://10.0.0.42:8090/mcp"
	}
	token := m.token
	if token == "" {
		token = "sandbox-ephemeral-token"
	}
	m.mu.Unlock()
	return SandboxLease{
		SandboxID:    "sbox-test-1",
		ExecutionID:  "sbox-exec-1",
		EndpointURL:  endpoint,
		HealthURL:    strings.TrimSuffix(endpoint, "/mcp") + "/healthz",
		BearerToken:  token,
		WorkspaceDir: "/workspace",
	}, nil
}

func (m *fakeSandboxManager) Release(_ context.Context, lease SandboxLease) error {
	m.mu.Lock()
	m.released = append(m.released, lease)
	m.mu.Unlock()
	return nil
}

func (m *fakeSandboxManager) CommitAndPush(_ context.Context, _ SandboxLease, _, threadID, _ string) (WorktreePushResult, error) {
	m.mu.Lock()
	m.committed++
	m.mu.Unlock()
	return WorktreePushResult{
		Branch:    "refs/heads/work/" + threadID,
		Candidate: strings.Repeat("c", 40),
		Committed: true,
	}, nil
}

func TestAdapterNeedsSandbox(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		defaultImage string
		subject      Subject
		want         bool
	}{
		{
			name:         "chat with repository and default sandbox image runs sandbox-free",
			defaultImage: "golang:1.24",
			subject:      Subject{Mode: ModeChat, Repository: "acme/app"},
			want:         false,
		},
		{
			name:         "chat without repository does not acquire sandbox",
			defaultImage: "golang:1.24",
			subject:      Subject{Mode: ModeChat},
			want:         false,
		},
		{
			name:         "chat without default sandbox image does not acquire sandbox",
			defaultImage: "",
			subject:      Subject{Mode: ModeChat, Repository: "acme/app"},
			want:         false,
		},
		{
			name:         "chat with explicit subject sandbox_image acquires sandbox",
			defaultImage: "",
			subject:      Subject{Mode: ModeChat, SandboxImage: "alpine:3.20"},
			want:         true,
		},
		{
			name:         "plan with repository and default sandbox image runs sandbox-free",
			defaultImage: "golang:1.24",
			subject:      Subject{Mode: ModePlan, Repository: "acme/app"},
			want:         false,
		},
		{
			name:         "plan with explicit subject sandbox_image acquires sandbox",
			defaultImage: "",
			subject:      Subject{Mode: ModePlan, Repository: "acme/app", SandboxImage: "golang:1.24"},
			want:         true,
		},
		{
			name:         "ai_review with repository and default sandbox image runs sandbox-free",
			defaultImage: "golang:1.24",
			subject:      Subject{Mode: ModeAIReview, Repository: "acme/app"},
			want:         false,
		},
		{
			name:         "mutating mode always requires sandbox",
			defaultImage: "",
			subject:      Subject{Mode: ModeImplement, Repository: "acme/app"},
			want:         true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a := &Adapter{
				sandbox: SandboxConfig{DefaultSandboxImage: tc.defaultImage},
			}
			if got := a.needsSandbox(tc.subject); got != tc.want {
				t.Fatalf("needsSandbox(%+v) with defaultImage=%q = %v; want %v", tc.subject, tc.defaultImage, got, tc.want)
			}
		})
	}
}

func TestAdapterChatModeWithSandboxDoesNotCommitOrPush(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	h.task = api.ThreadReadResult{
		ThreadID:         "task-chat-sbox-1",
		Title:            "Inspect failing tests",
		State:            "open",
		ContentVersion:   1,
		LifecycleVersion: 1,
		Initiator:        "human-alice",
	}
	subj := makeSubject("mode", "chat", "repository", "acme/app", "sandbox_image", "golang:1.24")
	deadline := now.Add(10 * time.Minute)
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-chat-sbox-1",
		ExecutionID: "exec-chat-sbox-1",
		ActionID:    "act-chat-sbox-1",
		Assignment:  "service/codex-svc",
		Version:     1,
		At:          deadline,
		Subject:     subj,
		Outputs:     []string{OutputBranch, OutputCandidate, OutputTranscriptKey, OutputSessionID},
	}}
	h.executions["exec-chat-sbox-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-chat-sbox-1",
		ThreadID:    "task-chat-sbox-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-chat-sbox-1",
			Name:       "chat",
			Kind:       "request",
			State:      "running",
			Assignment: "service/codex-svc",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	sboxMgr := &fakeSandboxManager{
		endpointURL: "http://10.0.0.42:8090/mcp",
		token:       "sandbox-tok-chat",
	}
	threadCli := &fakeHarnessThreadClient{}

	drv := &fakeDriver{
		name: "codex",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			if req.Mode != ModeChat {
				return TurnResult{}, fmt.Errorf("req.Mode = %q; want chat", req.Mode)
			}
			if req.Mode.MutatesCode() {
				return TurnResult{}, fmt.Errorf("chat mode unexpectedly reports MutatesCode() == true")
			}
			if req.Workdir != "" {
				return TurnResult{}, fmt.Errorf("req.Workdir = %q; want empty in sandbox mode", req.Workdir)
			}
			mcp, ok := req.MCPServers["sandbox"]
			if !ok || !mcp.Enabled || mcp.URL != "http://10.0.0.42:8090/mcp" {
				return TurnResult{}, fmt.Errorf("expected enabled sandbox MCP server in chat turn, got %+v", req.MCPServers)
			}
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-chat-sbox-1"})
			onEvent(TurnEvent{Type: TurnEventToolUse, SessionID: "sess-chat-sbox-1", ToolName: "sandbox_exec", ToolID: "cmd-1", Message: "go test ./..."})
			onEvent(TurnEvent{Type: TurnEventToolResult, SessionID: "sess-chat-sbox-1", ToolName: "sandbox_exec", ToolID: "cmd-1", IsError: false})
			return TurnResult{
				SessionID:   "sess-chat-sbox-1",
				Text:        "Ran diagnostic tests inside the sandbox; all green.",
				ToolSummary: []string{"sandbox_exec"},
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:          servicekit.KindCodex,
		ServiceID:     id.PrincipalID("codex-svc"),
		TenantID:      id.TenantID("tenant-1"),
		ProjectID:     id.ProjectID("project-1"),
		ExecutionMode: ExecutionModeSandbox,
		Sandbox: SandboxConfig{
			DefaultSandboxImage: "golang:1.24",
		},
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Sandboxes: sboxMgr,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	sboxMgr.mu.Lock()
	acquired := append([]SandboxRequest(nil), sboxMgr.acquired...)
	released := append([]SandboxLease(nil), sboxMgr.released...)
	committed := sboxMgr.committed
	sboxMgr.mu.Unlock()

	if len(acquired) != 1 {
		t.Fatalf("sandbox Acquire calls = %d; want 1", len(acquired))
	}
	if acquired[0].Image != "golang:1.24" || acquired[0].Repository != "acme/app" {
		t.Fatalf("sandbox Acquire req = %+v; want image=golang:1.24 repo=acme/app", acquired[0])
	}
	if len(released) != 1 {
		t.Fatalf("sandbox Release calls = %d; want 1", len(released))
	}
	if committed != 0 {
		t.Fatalf("sandbox CommitAndPush calls = %d; want 0 in chat mode", committed)
	}

	h.mu.Lock()
	resolves := append([]api.ExecutionRequestResolveRequest(nil), h.resolves...)
	h.mu.Unlock()
	if len(resolves) != 1 || resolves[0].Decision != servicekit.DecisionPass {
		t.Fatalf("resolves = %+v; want single DecisionPass", resolves)
	}
	if resolves[0].Outputs[OutputBranch] != "" || resolves[0].Outputs[OutputCandidate] != "" {
		t.Fatalf("chat mode must not emit branch/candidate outputs, got %+v", resolves[0].Outputs)
	}
	if resolves[0].Outputs[OutputSessionID] != "sess-chat-sbox-1" || resolves[0].Outputs[OutputTranscriptKey] == "" {
		t.Fatalf("expected session_id and transcript_key outputs, got %+v", resolves[0].Outputs)
	}

	var (
		activityCount int
		agentReq      *api.ThreadPublishRequest
	)
	for _, pub := range threadCli.snapshotPublished() {
		if pub.Ephemeral && pub.Request.Kind == api.ThreadLiveKindActivity {
			activityCount++
		}
		if !pub.Ephemeral {
			if pub.Request.Kind == api.ThreadKindDiff {
				t.Fatalf("chat mode must not emit durable diff frame, got %+v", pub.Request)
			}
			if pub.Request.Kind == api.ThreadKindAgent {
				reqCopy := pub.Request
				agentReq = &reqCopy
			}
		}
	}
	if activityCount != 2 {
		t.Fatalf("activity frames = %d; want 2 (tool_use + tool_result)", activityCount)
	}
	if agentReq == nil {
		t.Fatal("expected durable agent frame")
	}
	if agentReq.Meta["execution_id"] != "exec-chat-sbox-1" || agentReq.Meta["tool_count"] != "1" || agentReq.Meta["command_count"] != "1" {
		t.Fatalf("agentReq.Meta = %+v; want execution_id=exec-chat-sbox-1 tool_count=1 command_count=1", agentReq.Meta)
	}
}

// TestAdapterSandboxModePlanWithoutSandboxImageRunsSandboxFree pins issue #163:
// in --mode sandbox with --sandbox-default-image configured, a non-coding
// mode=plan action that omits sandbox_image must run sandbox-free directly in
// the harness service rather than spawning an ephemeral sandbox execution.
func TestAdapterSandboxModePlanWithoutSandboxImageRunsSandboxFree(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	h := newMockHandler()
	h.task = api.ThreadReadResult{
		ThreadID:         "task-plan-nosbx-1",
		Title:            "Design rollout plan",
		State:            "open",
		ContentVersion:   1,
		LifecycleVersion: 1,
		Initiator:        "human-alice",
	}
	subj := makeSubject("mode", "plan", "repository", "acme/app", "base_ref", "refs/heads/main")
	deadline := now.Add(5 * time.Minute)
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    "task-plan-nosbx-1",
		ExecutionID: "exec-plan-nosbx-1",
		ActionID:    "act-plan-nosbx-1",
		Assignment:  "service/opencode-brain",
		Version:     1,
		At:          deadline,
		Subject:     subj,
		Outputs:     []string{OutputPlanKey, OutputSessionID},
	}}
	h.executions["exec-plan-nosbx-1"] = api.ExecutionInspectResult{
		ExecutionID: "exec-plan-nosbx-1",
		ThreadID:    "task-plan-nosbx-1",
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   "act-plan-nosbx-1",
			Name:       "plan",
			Kind:       "request",
			State:      "running",
			Assignment: "service/opencode-brain",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}

	sboxMgr := &fakeSandboxManager{
		endpointURL: "http://10.0.0.42:8090/mcp",
		token:       "sandbox-tok-unused",
	}
	drv := &fakeDriver{
		name: "opencode",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			if req.Mode != ModePlan {
				return TurnResult{}, fmt.Errorf("req.Mode = %q; want plan", req.Mode)
			}
			if _, hasSandboxMCP := req.MCPServers["sandbox"]; hasSandboxMCP {
				return TurnResult{}, fmt.Errorf("sandbox-free plan turn must not attach sandbox MCP server, got %+v", req.MCPServers)
			}
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-plan-nosbx-1"})
			return TurnResult{
				SessionID: "sess-plan-nosbx-1",
				Text:      "1. Validate config\n2. Roll out incrementally",
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		Kind:          servicekit.KindOpenCode,
		ServiceID:     id.PrincipalID("opencode-brain"),
		TenantID:      id.TenantID("tenant-1"),
		ProjectID:     id.ProjectID("project-1"),
		ExecutionMode: ExecutionModeSandbox,
		Sandbox: SandboxConfig{
			DefaultSandboxImage: "docker.io/library/golang:1.24",
		},
		Handler:   h,
		Driver:    drv,
		Store:     store,
		Sandboxes: sboxMgr,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	sboxMgr.mu.Lock()
	acquired := len(sboxMgr.acquired)
	sboxMgr.mu.Unlock()
	if acquired != 0 {
		t.Fatalf("sandbox Acquire calls = %d; want 0 for mode=plan without sandbox_image", acquired)
	}

	h.mu.Lock()
	resolves := append([]api.ExecutionRequestResolveRequest(nil), h.resolves...)
	h.mu.Unlock()
	if len(resolves) != 1 || resolves[0].Decision != servicekit.DecisionPass {
		t.Fatalf("resolves = %+v; want single DecisionPass", resolves)
	}
	if resolves[0].Outputs[OutputSessionID] != "sess-plan-nosbx-1" {
		t.Fatalf("session_id output = %q; want sess-plan-nosbx-1", resolves[0].Outputs[OutputSessionID])
	}
	if resolves[0].Outputs[OutputPlanKey] == "" {
		t.Fatalf("expected non-empty plan_key output, got %+v", resolves[0].Outputs)
	}
}
