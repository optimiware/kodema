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
	resolveCalls           []api.ExecutionRequestResolveRequest
	kvPutErr               error
	commentErr             error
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
