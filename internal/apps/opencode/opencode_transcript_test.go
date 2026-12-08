package opencode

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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/fault"
)

type recordedKVPut struct {
	Key         string
	ContentType string
	Data        []byte
}

type recordedTaskComment struct {
	TaskID          string
	Body            string
	References      []string
	ExpectedVersion uint64
	IdempotencyKey  string
}

type transcriptTestHandler struct {
	mu                     sync.Mutex
	inboxItems             []api.InboxItem
	executions             map[string]api.ExecutionInspectResult
	task                   api.TaskReadResult
	kvPuts                 []recordedKVPut
	comments               []recordedTaskComment
	events                 []api.EventPublishRequest
	resolveCalls           []api.ExecutionRequestResolveRequest
	kvPutErr               error
	commentErr             error
	commentConflictErr     error
	commentConflictsRemain int
	commentAttempts        int
}

func (h *transcriptTestHandler) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	encode := func(v any) api.Result {
		b, _ := json.Marshal(v)
		return api.Result{Operation: inv.Operation, Body: b}
	}

	switch inv.Operation {
	case servicekit.OperationInbox:
		return encode(api.TaskInboxResult{Items: append([]api.InboxItem(nil), h.inboxItems...)}), nil
	case servicekit.OperationInspect:
		var req api.ExecutionInspectRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		exec, ok := h.executions[req.ExecutionID]
		if !ok {
			return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "not found"}
		}
		return encode(exec), nil
	case OperationTaskRead:
		return encode(h.task), nil
	case OperationKVPut:
		if h.kvPutErr != nil {
			return api.Result{}, h.kvPutErr
		}
		var req api.KVPutRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		var raw []byte
		if req.DataBase64 != nil {
			raw, _ = base64.StdEncoding.DecodeString(*req.DataBase64)
		}
		sum := sha256.Sum256(raw)
		key := api.KVKeyPrefix + hex.EncodeToString(sum[:])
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
			CreatedAt:   time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC),
		}), nil
	case OperationTaskComment:
		h.commentAttempts++
		if h.commentConflictsRemain > 0 {
			h.commentConflictsRemain--
			h.task.ContentVersion++
			if h.commentConflictErr != nil {
				return api.Result{}, h.commentConflictErr
			}
			return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "stale content version"}
		}
		if h.commentErr != nil {
			return api.Result{}, h.commentErr
		}
		var req api.TaskCommentRequest
		_ = json.Unmarshal(inv.Request.Input, &req)
		var exp uint64
		if inv.Request.ExpectedVersion != nil {
			exp = *inv.Request.ExpectedVersion
		}
		h.comments = append(h.comments, recordedTaskComment{
			TaskID:          req.TaskID,
			Body:            req.Body,
			References:      append([]string(nil), req.References...),
			ExpectedVersion: exp,
			IdempotencyKey:  inv.Request.IdempotencyKey,
		})
		h.task.ContentVersion++
		return encode(api.TaskCommentResult{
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
		h.resolveCalls = append(h.resolveCalls, req)
		return encode(api.ExecutionRequestResolveResult{
			ExecutionVersion: 2,
			ActionVersion:    req.ExpectedActionVersion + 1,
		}), nil
	default:
		return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "unsupported op " + inv.Operation}
	}
}

func makeChatSubject(repo string) *api.Subject {
	fields := []api.SubjectField{
		{Name: OpenCodeFieldMode, Kind: "string", Value: string(OpenCodeModeChat)},
	}
	if repo != "" {
		fields = append(fields, api.SubjectField{Name: OpenCodeFieldRepository, Kind: "string", Value: repo})
	}
	return &api.Subject{Fields: fields}
}

func TestOpenCodeModeChatNonMutatingAndUsesMessages(t *testing.T) {
	if !OpenCodeModeChat.Valid() {
		t.Fatal("OpenCodeModeChat.Valid() = false; want true")
	}
	if OpenCodeModeChat.MutatesCode() {
		t.Fatal("OpenCodeModeChat.MutatesCode() = true; want false")
	}

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Hour)

	t.Run("chat without repository skips worktree and uses Task.Messages", func(t *testing.T) {
		subj := makeChatSubject("")
		parsed, err := ParseOpenCodeSubject(subj)
		if err != nil {
			t.Fatalf("ParseOpenCodeSubject(chat): %v", err)
		}
		if parsed.Mode != OpenCodeModeChat || parsed.Repository != "" {
			t.Fatalf("parsed = %+v", parsed)
		}

		var gotPrompt string
		ocClient := &fakeOpenCodeClient{
			onSend: func(_ context.Context, _ string, req OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				gotPrompt = req.Prompt
				return OpenCodeMessageResponse{
					Text:        "The auth middleware checks tenant scope first.",
					MessageID:   "msg-chat-1",
					ToolSummary: []string{"read_file"},
				}, nil
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind:        "request",
				ExecutionID: "exec-chat-1",
				ActionID:    "act-chat-1",
				TaskID:      "task-chat-1",
				Assignment:  "service/opencode-1",
				Version:     1,
				At:          deadline,
				Subject:     subj,
				Outputs:     []string{OpenCodeOutputTranscriptKey, OpenCodeOutputSessionID},
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-chat-1": makeTestExecution("exec-chat-1", "act-chat-1", "task-chat-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID:           "task-chat-1",
				Title:            "Explain auth middleware",
				Description:      "Walk through request verification",
				State:            "open",
				ContentVersion:   2,
				LifecycleVersion: 1,
				Initiator:        "oidc-alice",
				Messages: []api.TaskMessage{
					{Author: "oidc-alice", At: now.Add(-time.Minute), Body: "Where is tenant scope validated?"},
				},
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, err := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1",
			TenantID:  "tenant-1",
			ProjectID: "project-1",
			Handler:   handler,
			OpenCode:  ocClient,
			Store:     store,
			Clock:     &fixedClock{now: now},
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatalf("NewOpenCodeAdapter: %v", err)
		}
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}

		if !strings.Contains(gotPrompt, "Where is tenant scope validated?") {
			t.Fatalf("prompt omitted Task.Messages:\n%s", gotPrompt)
		}
		if len(handler.resolveCalls) != 1 || handler.resolveCalls[0].Decision != servicekit.DecisionPass {
			t.Fatalf("resolveCalls = %+v; want pass", handler.resolveCalls)
		}
		if len(handler.kvPuts) != 1 {
			t.Fatalf("kvPuts = %d; want 1 transcript", len(handler.kvPuts))
		}
		transcriptKey := handler.kvPuts[0].Key
		if handler.resolveCalls[0].Outputs[OpenCodeOutputTranscriptKey] != transcriptKey {
			t.Fatalf("outputs = %+v; want transcript_key=%s", handler.resolveCalls[0].Outputs, transcriptKey)
		}
		if len(handler.comments) != 1 {
			t.Fatalf("comments = %d; want 1", len(handler.comments))
		}
		c := handler.comments[0]
		if c.Body != "The auth middleware checks tenant scope first." {
			t.Fatalf("comment body = %q", c.Body)
		}
		if !slices.Equal(c.References, []string{"kv://" + transcriptKey}) {
			t.Fatalf("comment refs = %v; want [kv://%s]", c.References, transcriptKey)
		}

		var tr OpenCodeTurnTranscript
		if err := json.Unmarshal(handler.kvPuts[0].Data, &tr); err != nil {
			t.Fatalf("unmarshal transcript: %v", err)
		}
		if tr.Mode != "chat" || tr.Status != OpenCodeTurnStatusCompleted || tr.Branch != "" || tr.Candidate != "" ||
			tr.SessionID != "oc-sess-1" || !slices.Equal(tr.ToolSummary, []string{"read_file"}) {
			t.Fatalf("transcript = %+v", tr)
		}
	})

	t.Run("chat with repository inspects worktree without pushing a branch", func(t *testing.T) {
		subj := makeChatSubject("shop/web")
		ocClient := &fakeOpenCodeClient{}
		wt := &fakeWorktreeManager{}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind:        "request",
				ExecutionID: "exec-chat-2",
				ActionID:    "act-chat-2",
				TaskID:      "task-chat-2",
				Assignment:  "service/opencode-1",
				Version:     1,
				At:          deadline,
				Subject:     subj,
				Outputs:     []string{OpenCodeOutputSessionID}, // transcript_key NOT declared
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-chat-2": makeTestExecution("exec-chat-2", "act-chat-2", "task-chat-2", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-chat-2", Title: "Inspect repo", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1",
			TenantID:  "tenant-1",
			ProjectID: "project-1",
			Handler:   handler,
			OpenCode:  ocClient,
			Store:     store,
			Worktrees: wt,
			Clock:     &fixedClock{now: now},
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if wt.prepareCalls != 1 || wt.pushCalls != 0 {
			t.Fatalf("worktree prepare=%d push=%d; want prepare=1 push=0", wt.prepareCalls, wt.pushCalls)
		}
		if _, hasTranscriptOut := handler.resolveCalls[0].Outputs[OpenCodeOutputTranscriptKey]; hasTranscriptOut {
			t.Fatalf("undeclared transcript_key appeared in outputs: %+v", handler.resolveCalls[0].Outputs)
		}
		if len(handler.comments) != 1 || len(handler.comments[0].References) != 1 || !strings.HasPrefix(handler.comments[0].References[0], "kv://") {
			t.Fatalf("chat with repo comment refs = %+v; want only kv:// ref", handler.comments)
		}
	})
}

func TestOpenCodeTranscriptWriteBackOutcomesAndResilience(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Hour)

	t.Run("implement turn posts kv, branch, and commit refs and emits transcript_key", func(t *testing.T) {
		subj := makeImplementSubject("shop/web")
		ocClient := &fakeOpenCodeClient{}
		wt := &fakeWorktreeManager{candidate: "1234567890abcdef1234567890abcdef12345678"}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind:        "request",
				ExecutionID: "exec-impl-1",
				ActionID:    "act-impl-1",
				TaskID:      "task-impl-1",
				Assignment:  "service/opencode-1",
				Version:     1,
				At:          deadline,
				Subject:     subj,
				Outputs:     []string{OpenCodeOutputBranch, OpenCodeOutputCandidate, OpenCodeOutputSummaryKey, OpenCodeOutputTranscriptKey},
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-impl-1": makeTestExecution("exec-impl-1", "act-impl-1", "task-impl-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-impl-1", Title: "Implement", State: "open", ContentVersion: 3, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store, Worktrees: wt,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if len(handler.kvPuts) != 2 {
			t.Fatalf("kvPuts = %d; want 2 (summary markdown + json transcript)", len(handler.kvPuts))
		}
		transcriptPut := handler.kvPuts[1]
		if transcriptPut.ContentType != "application/json" {
			t.Fatalf("transcript content_type = %q; want application/json", transcriptPut.ContentType)
		}
		if handler.resolveCalls[0].Outputs[OpenCodeOutputTranscriptKey] != transcriptPut.Key {
			t.Fatalf("outputs = %+v; want transcript_key=%s", handler.resolveCalls[0].Outputs, transcriptPut.Key)
		}
		wantRefs := []string{
			"kv://" + transcriptPut.Key,
			"branch://refs/heads/work/task-impl-1",
			"commit://1234567890abcdef1234567890abcdef12345678",
		}
		if len(handler.comments) != 1 || !slices.Equal(handler.comments[0].References, wantRefs) {
			t.Fatalf("comments = %+v; want refs %v", handler.comments, wantRefs)
		}
	})

	t.Run("failed turn stores failed transcript and posts comment", func(t *testing.T) {
		subj := makeChatSubject("")
		ocClient := &fakeOpenCodeClient{
			onSend: func(context.Context, string, OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				return OpenCodeMessageResponse{}, errors.New("upstream 502 bad gateway")
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-fail-1", ActionID: "act-fail-1", TaskID: "task-fail-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-fail-1": makeTestExecution("exec-fail-1", "act-fail-1", "task-fail-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-fail-1", Title: "Fail test", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err == nil {
			t.Fatal("RunOnce succeeded on SendMessage error; want error")
		}
		if len(handler.kvPuts) != 1 {
			t.Fatalf("kvPuts = %d; want 1 failed transcript", len(handler.kvPuts))
		}
		var tr OpenCodeTurnTranscript
		_ = json.Unmarshal(handler.kvPuts[0].Data, &tr)
		if tr.Status != OpenCodeTurnStatusFailed || !strings.Contains(tr.Error, "upstream 502 bad gateway") {
			t.Fatalf("failed transcript = %+v", tr)
		}
		if len(handler.comments) != 1 || !strings.Contains(handler.comments[0].Body, "Turn failed") {
			t.Fatalf("failed comments = %+v", handler.comments)
		}
	})

	t.Run("budget_exceeded stores budget_exceeded transcript and posts comment", func(t *testing.T) {
		subj := makeChatSubject("")
		ocClient := &fakeOpenCodeClient{
			onSend: func(context.Context, string, OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				return OpenCodeMessageResponse{}, fmt.Errorf("%w: token limit hit", ErrOpenCodeBudgetExceeded)
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-bud-1", ActionID: "act-bud-1", TaskID: "task-bud-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-bud-1": makeTestExecution("exec-bud-1", "act-bud-1", "task-bud-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-bud-1", Title: "Budget test", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce budget_exceeded: %v", err)
		}
		if len(handler.resolveCalls) != 1 || handler.resolveCalls[0].Decision != "fail" {
			t.Fatalf("resolveCalls = %+v; want fail", handler.resolveCalls)
		}
		if len(handler.kvPuts) != 1 {
			t.Fatalf("kvPuts = %d; want 1 budget_exceeded transcript", len(handler.kvPuts))
		}
		var tr OpenCodeTurnTranscript
		_ = json.Unmarshal(handler.kvPuts[0].Data, &tr)
		if tr.Status != OpenCodeTurnStatusBudgetExceeded || !strings.Contains(tr.Error, "token limit hit") {
			t.Fatalf("budget_exceeded transcript = %+v", tr)
		}
		if len(handler.comments) != 1 || !strings.Contains(handler.comments[0].Body, "budget_exceeded") {
			t.Fatalf("budget_exceeded comments = %+v", handler.comments)
		}
	})

	t.Run("retries task.comment once on version_conflict", func(t *testing.T) {
		subj := makeChatSubject("")
		ocClient := &fakeOpenCodeClient{}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-conf-1", ActionID: "act-conf-1", TaskID: "task-conf-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-conf-1": makeTestExecution("exec-conf-1", "act-conf-1", "task-conf-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-conf-1", Title: "Conflict", State: "open", ContentVersion: 5, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
			commentConflictsRemain: 1,
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if handler.commentAttempts != 2 || len(handler.comments) != 1 {
			t.Fatalf("commentAttempts=%d recorded=%d; want 2 attempts and 1 success", handler.commentAttempts, len(handler.comments))
		}
		if handler.comments[0].ExpectedVersion != 6 {
			t.Fatalf("retried expected_version = %d; want 6", handler.comments[0].ExpectedVersion)
		}
	})

	t.Run("best-effort resilience: kv.put or task.comment errors never fail completed turn", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			kvErr      error
			commentErr error
		}{
			{"kv.put fails", &api.Error{Code: api.CodeDependencyUnavailable, Message: "kv down"}, nil},
			{"task.comment fails", nil, &api.Error{Code: api.CodeForbidden, Message: "comment denied"}},
			{"both fail", errors.New("kv io err"), errors.New("comment io err")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				subj := makeChatSubject("")
				ocClient := &fakeOpenCodeClient{}
				handler := &transcriptTestHandler{
					inboxItems: []api.InboxItem{{
						Kind: "request", ExecutionID: "exec-res-1", ActionID: "act-res-1", TaskID: "task-res-1",
						Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
						Outputs: []string{OpenCodeOutputTranscriptKey, OpenCodeOutputSessionID},
					}},
					executions: map[string]api.ExecutionInspectResult{
						"exec-res-1": makeTestExecution("exec-res-1", "act-res-1", "task-res-1", 1, deadline, subj),
					},
					task: api.TaskReadResult{
						TaskID: "task-res-1", Title: "Resilience", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
					},
					kvPutErr:   tc.kvErr,
					commentErr: tc.commentErr,
				}
				store, _ := NewFileOpenCodeStateStore(t.TempDir())
				adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
					ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
					Handler: handler, OpenCode: ocClient, Store: store,
					Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				})
				if err := adapter.RunOnce(context.Background()); err != nil {
					t.Fatalf("RunOnce failed despite best-effort write-back: %v", err)
				}
				if len(handler.resolveCalls) != 1 || handler.resolveCalls[0].Decision != servicekit.DecisionPass {
					t.Fatalf("resolveCalls = %+v; want pass", handler.resolveCalls)
				}
				if tc.kvErr != nil {
					if _, exists := handler.resolveCalls[0].Outputs[OpenCodeOutputTranscriptKey]; exists {
						t.Fatalf("expected empty transcript_key to be omitted from outputs: %+v", handler.resolveCalls[0].Outputs)
					}
				}
			})
		}
	})
}

func TestOpenCodeSecretRedactionInKVAndComments(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Hour)

	const (
		bearerSecret  = "super-secret-bearer-token-9999"
		openaiKey     = "sk-proj-1234567890abcdefghijklmnop"
		anthropicKey  = "sk-ant-api03-abcdef1234567890xyz"
		githubPAT     = "ghp_1234567890abcdefghijklmnopqrst"
		kodsvcTok     = "kodsvc.opencode-1.secretmacvalue1234567890"
		kodexTok      = "kodex.exec-9.secretmacvalue0987654321"
		jwtTok        = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ1c2VyLTEifQ.signaturepart12345"
		urlPassword   = "s3cr3t-git-pass"
		pemBody       = "MIIEowIBAAKCAQEAsecretprivatekeymaterial"
		safeKVKey     = "kv:sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		safeCommitSHA = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
	)

	leakyResponse := strings.Join([]string{
		"Used Authorization: Bearer " + bearerSecret,
		"Header x-api-key: " + anthropicKey,
		"Env OPENAI_API_KEY=" + openaiKey,
		"Git remote https://alice:" + urlPassword + "@git.example.com/shop/web",
		"PAT " + githubPAT,
		"Tokens " + kodsvcTok + " and " + kodexTok,
		"JWT " + jwtTok,
		"-----BEGIN RSA PRIVATE KEY-----\n" + pemBody + "\n-----END RSA PRIVATE KEY-----",
		"Safe plan_key: " + safeKVKey + " commit=" + safeCommitSHA,
	}, "\n")

	subj := makeChatSubject("")
	ocClient := &fakeOpenCodeClient{
		onSend: func(context.Context, string, OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
			return OpenCodeMessageResponse{
				Text:        leakyResponse,
				MessageID:   "msg-sec-1",
				ToolSummary: []string{"curl -H 'Authorization: Bearer " + bearerSecret + "'"},
			}, nil
		},
	}
	handler := &transcriptTestHandler{
		inboxItems: []api.InboxItem{{
			Kind: "request", ExecutionID: "exec-sec-1", ActionID: "act-sec-1", TaskID: "task-sec-1",
			Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			Outputs: []string{OpenCodeOutputSummaryKey, OpenCodeOutputTranscriptKey},
		}},
		executions: map[string]api.ExecutionInspectResult{
			"exec-sec-1": makeTestExecution("exec-sec-1", "act-sec-1", "task-sec-1", 1, deadline, subj),
		},
		task: api.TaskReadResult{
			TaskID:           "task-sec-1",
			Title:            "Redaction check",
			Description:      "Check OPENAI_API_KEY=" + openaiKey,
			State:            "open",
			ContentVersion:   1,
			LifecycleVersion: 1,
			Initiator:        "oidc-alice",
		},
	}
	store, _ := NewFileOpenCodeStateStore(t.TempDir())
	adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
		ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
		Handler: handler, OpenCode: ocClient, Store: store,
		Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}

	if len(handler.kvPuts) != 2 || len(handler.comments) != 1 {
		t.Fatalf("kvPuts=%d comments=%d; want 2 and 1", len(handler.kvPuts), len(handler.comments))
	}

	secrets := []string{
		bearerSecret, openaiKey, anthropicKey, githubPAT,
		kodsvcTok, kodexTok, jwtTok, urlPassword, pemBody,
	}
	for i, put := range handler.kvPuts {
		payload := string(put.Data)
		for _, secret := range secrets {
			if strings.Contains(payload, secret) {
				t.Errorf("kv.put[%d] (%s) leaked secret %q:\n%s", i, put.ContentType, secret, payload)
			}
		}
		if !strings.Contains(payload, safeKVKey) || !strings.Contains(payload, safeCommitSHA) {
			t.Errorf("kv.put[%d] over-redacted safe KV key or commit SHA:\n%s", i, payload)
		}
	}
	commentBody := handler.comments[0].Body
	for _, secret := range secrets {
		if strings.Contains(commentBody, secret) {
			t.Errorf("task.comment leaked secret %q:\n%s", secret, commentBody)
		}
	}
	if !strings.Contains(commentBody, safeKVKey) || !strings.Contains(commentBody, safeCommitSHA) {
		t.Errorf("task.comment over-redacted safe KV key or commit SHA:\n%s", commentBody)
	}
}

func TestRedactSecretsEdgeCasesAndNegatives(t *testing.T) {
	t.Run("redacts generic token and *_token / *-token keys", func(t *testing.T) {
		cases := []struct {
			input  string
			secret string
		}{
			{`{"token": "my-secret-val"}`, "my-secret-val"},
			{`KODEMA_TOKEN=kodema-raw-secret`, "kodema-raw-secret"},
			{`GITHUB_TOKEN=github-raw-secret`, "github-raw-secret"},
			{`API_TOKEN=api-raw-secret`, "api-raw-secret"},
			{`PRIVATE_TOKEN=priv-raw-secret`, "priv-raw-secret"},
			{`NPM_TOKEN=npm-raw-secret`, "npm-raw-secret"},
			{`VAULT_TOKEN=vault-raw-secret`, "vault-raw-secret"},
			{`my-custom-token: custom-raw-secret`, "custom-raw-secret"},
			{`export authToken="camel-case-secret"`, "camel-case-secret"},
		}
		for _, tc := range cases {
			got := redactSecrets(tc.input)
			if strings.Contains(got, tc.secret) {
				t.Errorf("redactSecrets(%q) = %q; leaked secret %q", tc.input, got, tc.secret)
			}
			if !strings.Contains(got, "[REDACTED]") {
				t.Errorf("redactSecrets(%q) = %q; want [REDACTED]", tc.input, got)
			}
		}
	})

	t.Run("redacts escaped JSON strings and escaped quotes inside values", func(t *testing.T) {
		escaped := `{\"api_key\": \"raw-key\", \"password\": \"hunter2\", \"x-api-key\": \"raw-xkey\", \"client_secret\": \"topsecret\", \"token\": \"esc-tok\", \"Authorization\": \"Bearer esc-bearer\"}`
		got := redactSecrets(escaped)
		for _, secret := range []string{"raw-key", "hunter2", "raw-xkey", "topsecret", "esc-tok", "esc-bearer"} {
			if strings.Contains(got, secret) {
				t.Errorf("escaped JSON leaked %q in %q", secret, got)
			}
		}

		quotedInner := `{"password": "my\"escaped\"secret", "safe_note": "keep-me"}`
		gotInner := redactSecrets(quotedInner)
		for _, part := range []string{"my", "escaped", "secret"} {
			if strings.Contains(gotInner, part) {
				t.Errorf("escaped inner quote leaked %q in %q", part, gotInner)
			}
		}
		if !strings.Contains(gotInner, `"safe_note": "keep-me"`) {
			t.Errorf("escaped inner quote over-redacted sibling field: %q", gotInner)
		}

		doubleEscapedInner := `{\"password\": \"my\\\"double-escaped\\\"secret\", \"safe_note\": \"keep-me\"}`
		gotDouble := redactSecrets(doubleEscapedInner)
		for _, part := range []string{"double-escaped", "secret"} {
			if strings.Contains(gotDouble, part) {
				t.Errorf("double-escaped inner quote leaked %q in %q", part, gotDouble)
			}
		}
		if !strings.Contains(gotDouble, `\"safe_note\": \"keep-me\"`) {
			t.Errorf("double-escaped inner quote over-redacted sibling field: %q", gotDouble)
		}

		quotedHeader := `Authorization: "Bearer my\"quoted\"bearer"`
		gotHeader := redactSecrets(quotedHeader)
		if strings.Contains(gotHeader, "quoted") || strings.Contains(gotHeader, "bearer") {
			t.Errorf("quoted header leaked secret: %q", gotHeader)
		}
	})

	t.Run("redacts full URL password containing @ without leaking tail", func(t *testing.T) {
		input := "git clone https://alice:p@ss-secret-tail@git.example.com/shop/web"
		got := redactSecrets(input)
		if strings.Contains(got, "p@ss") || strings.Contains(got, "ss-secret-tail") {
			t.Fatalf("URL password with @ leaked tail: %q", got)
		}
		want := "git clone https://alice:[REDACTED]@git.example.com/shop/web"
		if got != want {
			t.Fatalf("redactSecrets(%q) = %q; want %q", input, got, want)
		}
	})

	t.Run("redacts Basic credentials without over-redacting English prose", func(t *testing.T) {
		prose := "Use Basic authentication and Basic configuration for local gateways"
		if got := redactSecrets(prose); got != prose {
			t.Fatalf("over-redacted prose:\n got: %q\nwant: %q", got, prose)
		}

		for _, tc := range []struct {
			input string
			want  string
		}{
			{"Authorization: Basic dXNlcjpwYXNz", "Authorization: [REDACTED]"},
			{"Authorization: Basic plainsecret", "Authorization: [REDACTED]"},
			{"Authorization: Api-Key raw-api-key-val", "Authorization: [REDACTED]"},
			{"Authorization: OAuth raw-oauth-token", "Authorization: [REDACTED]"},
			{"Sent Basic dXNlcjpwYXNzd29yZA== to upstream", "Sent Basic [REDACTED] to upstream"},
			{"Sent Basic dGVzdDp0ZXN0 to upstream", "Sent Basic [REDACTED] to upstream"},
			{"Sent Basic YTpiY2Q= to upstream", "Sent Basic [REDACTED] to upstream"},
			{"Sent Basic YTpiYw== to upstream", "Sent Basic [REDACTED] to upstream"},
			{"Sent Basic dXNlcjo/ to upstream", "Sent Basic [REDACTED] to upstream"},
		} {
			got := redactSecrets(tc.input)
			if got != tc.want {
				t.Errorf("redactSecrets(%q) = %q; want %q", tc.input, got, tc.want)
			}
		}
	})

	t.Run("preserves safe counters, metadata keys, KV keys, and commit SHAs", func(t *testing.T) {
		const (
			safeKVKey     = "kv:sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
			safeCommitSHA = "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"
		)
		safeLines := []string{
			`{"tokens": 1234, "prompt_tokens": 120, "completion_tokens": 45, "total_tokens": 165}`,
			`{"token_count": 100, "token_limit": 8192, "token_budget": 10000, "token_usage": "50%", "token_type": "Bearer"}`,
			"plan_key=" + safeKVKey,
			"summary_key=" + safeKVKey,
			"transcript_key=" + safeKVKey,
			"commit=" + safeCommitSHA,
			"Basic authentication works cleanly",
		}
		for _, line := range safeLines {
			if got := redactSecrets(line); got != line {
				t.Errorf("over-redacted safe line:\n  in: %q\n out: %q", line, got)
			}
		}
	})
}

type failingSessionOpenCodeClient struct {
	fakeOpenCodeClient
	createErr error
}

func (f *failingSessionOpenCodeClient) CreateSession(_ context.Context, _, _ string) (OpenCodeSession, error) {
	return OpenCodeSession{}, f.createErr
}

type failingSandboxManager struct {
	acquireErr error
}

func (f *failingSandboxManager) Acquire(_ context.Context, _ OpenCodeSandboxRequest) (OpenCodeSandboxLease, error) {
	return OpenCodeSandboxLease{}, f.acquireErr
}

func (f *failingSandboxManager) Release(_ context.Context, _ OpenCodeSandboxLease) error {
	return nil
}

func TestOpenCodeTimeoutAndPreSendMessageFailureWriteBack(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	t.Run("turn deadline exceeded writes failed transcript and comment", func(t *testing.T) {
		deadline := now.Add(40 * time.Millisecond)
		subj := makeChatSubject("")
		ocClient := &fakeOpenCodeClient{
			onSend: func(ctx context.Context, _ string, _ OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				<-ctx.Done()
				return OpenCodeMessageResponse{}, ctx.Err()
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-timeout-1", ActionID: "act-timeout-1", TaskID: "task-timeout-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-timeout-1": makeTestExecution("exec-timeout-1", "act-timeout-1", "task-timeout-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-timeout-1", Title: "Timeout test", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce timed out turn returned unexpected error: %v", err)
		}
		if len(handler.kvPuts) != 1 {
			t.Fatalf("kvPuts = %d; want 1 failed timeout transcript", len(handler.kvPuts))
		}
		var tr OpenCodeTurnTranscript
		if err := json.Unmarshal(handler.kvPuts[0].Data, &tr); err != nil {
			t.Fatalf("unmarshal transcript: %v", err)
		}
		if tr.Status != OpenCodeTurnStatusFailed || !strings.Contains(tr.Error, "timed out") {
			t.Fatalf("timeout transcript = %+v; want failed with timeout detail", tr)
		}
		if len(handler.comments) != 1 || !strings.Contains(handler.comments[0].Body, "timed out") {
			t.Fatalf("timeout comments = %+v; want comment mentioning timeout", handler.comments)
		}
	})

	t.Run("explicit parent cancellation returns quickly without writing timeout transcript", func(t *testing.T) {
		deadline := now.Add(time.Hour)
		subj := makeChatSubject("")
		parentCtx, cancelParent := context.WithCancel(context.Background())
		ocClient := &fakeOpenCodeClient{
			onSend: func(ctx context.Context, _ string, _ OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				cancelParent()
				<-ctx.Done()
				return OpenCodeMessageResponse{}, ctx.Err()
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-cancel-1", ActionID: "act-cancel-1", TaskID: "task-cancel-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-cancel-1": makeTestExecution("exec-cancel-1", "act-cancel-1", "task-cancel-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-cancel-1", Title: "Cancel test", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		_ = adapter.RunOnce(parentCtx)
		if len(handler.kvPuts) != 0 || len(handler.comments) != 0 {
			t.Fatalf("explicit cancel wrote kvPuts=%d comments=%d; want 0 and 0", len(handler.kvPuts), len(handler.comments))
		}
	})

	t.Run("pre-SendMessage failures record failed transcript and comment", func(t *testing.T) {
		deadline := now.Add(time.Hour)

		t.Run("worktree prepare non-unborn failure", func(t *testing.T) {
			subj := makeImplementSubject("shop/web")
			wt := &fakeWorktreeManager{
				onPrepare: func(context.Context, string, string, string) (WorktreeCheckout, error) {
					return WorktreeCheckout{}, errors.New("git fetch failed: https://alice:s3cr3t@git.example.com/shop/web")
				},
			}
			handler := &transcriptTestHandler{
				inboxItems: []api.InboxItem{{
					Kind: "request", ExecutionID: "exec-pre-wt", ActionID: "act-pre-wt", TaskID: "task-pre-wt",
					Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
				}},
				executions: map[string]api.ExecutionInspectResult{
					"exec-pre-wt": makeTestExecution("exec-pre-wt", "act-pre-wt", "task-pre-wt", 1, deadline, subj),
				},
				task: api.TaskReadResult{
					TaskID: "task-pre-wt", Title: "Worktree fail", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
				},
			}
			store, _ := NewFileOpenCodeStateStore(t.TempDir())
			adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
				ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
				Handler: handler, OpenCode: &fakeOpenCodeClient{}, Store: store, Worktrees: wt,
				Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err := adapter.RunOnce(context.Background()); err == nil {
				t.Fatal("expected RunOnce to fail on worktree prepare error")
			}
			if len(handler.kvPuts) != 1 || len(handler.comments) != 1 {
				t.Fatalf("kvPuts=%d comments=%d; want 1 and 1", len(handler.kvPuts), len(handler.comments))
			}
			if strings.Contains(string(handler.kvPuts[0].Data), "s3cr3t") || strings.Contains(handler.comments[0].Body, "s3cr3t") {
				t.Fatalf("pre-SendMessage failure leaked secret: kv=%s comment=%s", string(handler.kvPuts[0].Data), handler.comments[0].Body)
			}
		})

		t.Run("CreateSession failure", func(t *testing.T) {
			subj := makeChatSubject("")
			ocClient := &failingSessionOpenCodeClient{createErr: errors.New("opencode session quota exceeded")}
			handler := &transcriptTestHandler{
				inboxItems: []api.InboxItem{{
					Kind: "request", ExecutionID: "exec-pre-sess", ActionID: "act-pre-sess", TaskID: "task-pre-sess",
					Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
				}},
				executions: map[string]api.ExecutionInspectResult{
					"exec-pre-sess": makeTestExecution("exec-pre-sess", "act-pre-sess", "task-pre-sess", 1, deadline, subj),
				},
				task: api.TaskReadResult{
					TaskID: "task-pre-sess", Title: "Session fail", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
				},
			}
			store, _ := NewFileOpenCodeStateStore(t.TempDir())
			adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
				ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
				Handler: handler, OpenCode: ocClient, Store: store,
				Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err := adapter.RunOnce(context.Background()); err == nil {
				t.Fatal("expected RunOnce to fail on CreateSession error")
			}
			if len(handler.kvPuts) != 1 || len(handler.comments) != 1 {
				t.Fatalf("kvPuts=%d comments=%d; want 1 and 1", len(handler.kvPuts), len(handler.comments))
			}
			if !strings.Contains(handler.comments[0].Body, "opencode session quota exceeded") {
				t.Fatalf("comment = %q; want session error", handler.comments[0].Body)
			}
		})

		t.Run("sandbox acquire failure", func(t *testing.T) {
			subj := makeImplementSubject("shop/web")
			handler := &transcriptTestHandler{
				inboxItems: []api.InboxItem{{
					Kind: "request", ExecutionID: "exec-pre-sbx", ActionID: "act-pre-sbx", TaskID: "task-pre-sbx",
					Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
				}},
				executions: map[string]api.ExecutionInspectResult{
					"exec-pre-sbx": makeTestExecution("exec-pre-sbx", "act-pre-sbx", "task-pre-sbx", 1, deadline, subj),
				},
				task: api.TaskReadResult{
					TaskID: "task-pre-sbx", Title: "Sandbox acquire fail", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
				},
			}
			store, _ := NewFileOpenCodeStateStore(t.TempDir())
			adapter, err := NewOpenCodeAdapter(OpenCodeAdapterConfig{
				ServiceID:     "opencode-1",
				TenantID:      "tenant-1",
				ProjectID:     "project-1",
				ExecutionMode: OpenCodeExecutionModeSandbox,
				Sandbox:       OpenCodeSandboxConfig{DefaultSandboxImage: "golang:1.24"},
				Sandboxes:     &failingSandboxManager{acquireErr: errors.New("sandbox pool exhausted")},
				Handler:       handler,
				OpenCode:      &fakeOpenCodeClient{},
				Store:         store,
				Clock:         &fixedClock{now: now},
				Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
			})
			if err != nil {
				t.Fatalf("NewOpenCodeAdapter: %v", err)
			}
			if err := adapter.RunOnce(context.Background()); err == nil {
				t.Fatal("expected RunOnce to fail on sandboxes.Acquire error")
			}
			if len(handler.kvPuts) != 1 || len(handler.comments) != 1 {
				t.Fatalf("kvPuts=%d comments=%d; want 1 and 1", len(handler.kvPuts), len(handler.comments))
			}
			if !strings.Contains(handler.comments[0].Body, "sandbox pool exhausted") {
				t.Fatalf("comment = %q; want sandbox error", handler.comments[0].Body)
			}
		})
	})

	t.Run("retries task.comment on fault.VersionConflict across multiple conflicts", func(t *testing.T) {
		deadline := now.Add(time.Hour)
		subj := makeChatSubject("")
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-fconf-1", ActionID: "act-fconf-1", TaskID: "task-fconf-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-fconf-1": makeTestExecution("exec-fconf-1", "act-fconf-1", "task-fconf-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-fconf-1", Title: "Fault conflict", State: "open", ContentVersion: 10, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
			commentConflictsRemain: 2,
			commentConflictErr:     fault.New(fault.VersionConflict, "concurrent task edit"),
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: &fakeOpenCodeClient{}, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if handler.commentAttempts != 3 || len(handler.comments) != 1 {
			t.Fatalf("commentAttempts=%d comments=%d; want 3 attempts and 1 success", handler.commentAttempts, len(handler.comments))
		}
		if handler.comments[0].ExpectedVersion != 12 {
			t.Fatalf("retried expected_version = %d; want 12", handler.comments[0].ExpectedVersion)
		}
	})
}

func TestOpenCodeCheckpointAndDiagnosticsSecretRedaction(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(time.Hour)

	const (
		promptSecret   = "sk-proj-promptsecret1234567890abcd"
		responseSecret = "ghp_responsesecret1234567890abcdef"
		toolSecret     = "tool-bearer-secret-987654321"
		errSecret      = "upstream-api-secret-xyz123"
	)

	t.Run("disk action checkpoint redacts prompt, response, and tool summary", func(t *testing.T) {
		subj := makeImplementSubject("shop/web")
		ocClient := &fakeOpenCodeClient{
			onSend: func(context.Context, string, OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				return OpenCodeMessageResponse{
					Text:        "GITHUB_TOKEN=" + responseSecret,
					MessageID:   "msg-chk-1",
					ToolSummary: []string{"curl -H 'Authorization: Bearer " + toolSecret + "'"},
				}, nil
			},
		}
		wt := &fakeWorktreeManager{candidate: "1234567890abcdef1234567890abcdef12345678"}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-chk-1", ActionID: "act-chk-1", TaskID: "task-chk-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
				Outputs: []string{OpenCodeOutputBranch, OpenCodeOutputCandidate, OpenCodeOutputTranscriptKey},
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-chk-1": makeTestExecution("exec-chk-1", "act-chk-1", "task-chk-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-chk-1", Title: "Checkpoint redaction", Description: "OPENAI_API_KEY=" + promptSecret,
				State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store, Worktrees: wt,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		rec, found, err := store.LoadAction(context.Background(), "tenant-1", "project-1", "exec-chk-1", "act-chk-1")
		if err != nil || !found {
			t.Fatalf("LoadAction found=%v err=%v", found, err)
		}
		rawRec, _ := json.Marshal(rec)
		for _, secret := range []string{promptSecret, responseSecret, toolSecret} {
			if strings.Contains(string(rawRec), secret) {
				t.Errorf("persisted OpenCodeActionRecord leaked %q:\n%s", secret, string(rawRec))
			}
		}
	})

	t.Run("failure progress events and resolve notes redact secrets in upstream errors", func(t *testing.T) {
		subj := makeChatSubject("")
		ocClient := &fakeOpenCodeClient{
			onSend: func(context.Context, string, OpenCodeMessageRequest) (OpenCodeMessageResponse, error) {
				return OpenCodeMessageResponse{}, fmt.Errorf("%w: gateway rejected api_key=%s", ErrOpenCodeBudgetExceeded, errSecret)
			},
		}
		handler := &transcriptTestHandler{
			inboxItems: []api.InboxItem{{
				Kind: "request", ExecutionID: "exec-diag-1", ActionID: "act-diag-1", TaskID: "task-diag-1",
				Assignment: "service/opencode-1", Version: 1, At: deadline, Subject: subj,
			}},
			executions: map[string]api.ExecutionInspectResult{
				"exec-diag-1": makeTestExecution("exec-diag-1", "act-diag-1", "task-diag-1", 1, deadline, subj),
			},
			task: api.TaskReadResult{
				TaskID: "task-diag-1", Title: "Diagnostic redaction", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "oidc-alice",
			},
		}
		store, _ := NewFileOpenCodeStateStore(t.TempDir())
		adapter, _ := NewOpenCodeAdapter(OpenCodeAdapterConfig{
			ServiceID: "opencode-1", TenantID: "tenant-1", ProjectID: "project-1",
			Handler: handler, OpenCode: ocClient, Store: store,
			Clock: &fixedClock{now: now}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err := adapter.RunOnce(context.Background()); err != nil {
			t.Fatalf("RunOnce: %v", err)
		}
		if len(handler.events) == 0 {
			t.Fatal("expected progress events to be recorded")
		}
		for i, evt := range handler.events {
			if strings.Contains(string(evt.Data), errSecret) {
				t.Errorf("progress event[%d] leaked secret %q: %s", i, errSecret, string(evt.Data))
			}
		}
		if len(handler.resolveCalls) != 1 {
			t.Fatalf("resolveCalls = %d; want 1", len(handler.resolveCalls))
		}
		if strings.Contains(handler.resolveCalls[0].Note, errSecret) {
			t.Errorf("resolve note leaked secret %q: %q", errSecret, handler.resolveCalls[0].Note)
		}
		if !strings.Contains(handler.resolveCalls[0].Note, "[REDACTED]") {
			t.Errorf("resolve note = %q; want [REDACTED]", handler.resolveCalls[0].Note)
		}
	})
}
