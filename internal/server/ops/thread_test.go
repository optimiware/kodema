package opsapp_test

import (
	"slices"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// TestTaskFamily drives the real task service through its full conversation
// lifecycle and reads the committed task, history and inbox back.
func TestTaskFamily(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)

	created, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{
		"title":       "First task",
		"description": "do the thing",
		"pipeline_id": pipelineID,
		"inputs":      map[string]string{},
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var createdTask api.ThreadCreateResult
	decodeResult(t, created, &createdTask)
	if createdTask.ThreadID == "" || createdTask.ContentVersion != 1 || createdTask.LifecycleVersion != 1 {
		t.Fatalf("thread.create result = %+v", createdTask)
	}
	threadID := createdTask.ThreadID

	read, err := h.invoke(t, testToken, "thread.read", `{}`, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.read: %v", err)
	}
	var readTask api.ThreadReadResult
	decodeResult(t, read, &readTask)
	if readTask.Title != "First task" || readTask.State != "open" {
		t.Fatalf("thread.read result = %+v", readTask)
	}

	edited, err := h.invokeVersion(t, testToken, "thread.edit", jsonBody(t, map[string]any{
		"title":       "First task renamed",
		"description": "do the thing",
		"metadata":    map[string]string{"owner": "team"},
	}), 1, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.edit: %v", err)
	}
	var edit api.ThreadEditResult
	decodeResult(t, edited, &edit)
	if edit.ContentVersion != 2 || edit.LifecycleVersion != 1 {
		t.Fatalf("thread.edit result = %+v", edit)
	}

	commented, err := h.invokeVersion(t, testToken, "thread.comment", jsonBody(t, map[string]any{
		"body": "a note",
	}), 2, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.comment: %v", err)
	}
	var comment api.ThreadCommentResult
	decodeResult(t, commented, &comment)
	if comment.ContentVersion != 3 || comment.LifecycleVersion != 1 {
		t.Fatalf("thread.comment result = %+v", comment)
	}

	selected, err := h.invokeVersion(t, testToken, "thread.select_pipeline", jsonBody(t, map[string]any{
		"pipeline_id": pipelineID,
		"inputs":      map[string]string{},
	}), 1, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.select_pipeline: %v", err)
	}
	var selection api.ThreadSelectPipelineResult
	decodeResult(t, selected, &selection)
	if selection.LifecycleVersion != 2 {
		t.Fatalf("thread.select_pipeline result = %+v", selection)
	}

	started, err := h.invokeVersion(t, testToken, "thread.start", `{}`, 2, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.start: %v", err)
	}
	var start api.ThreadStartResult
	decodeResult(t, started, &start)
	if start.ExecutionID == "" || start.LifecycleVersion != 3 {
		t.Fatalf("thread.start result = %+v", start)
	}

	asked, err := h.invokeVersion(t, testToken, "thread.ask", jsonBody(t, map[string]any{
		"question":   "which branch?",
		"assignment": "role/engineer",
		"references": []string{"commit=deadbeef0123"},
	}), 3, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.ask: %v", err)
	}
	var ask api.ThreadAskResult
	decodeResult(t, asked, &ask)
	if ask.QuestionID == "" || ask.LifecycleVersion != 4 || ask.QuestionVersion != 1 {
		t.Fatalf("thread.ask result = %+v", ask)
	}

	replied, err := h.invokeVersion(t, testToken, "thread.reply", jsonBody(t, map[string]any{
		"question_id":               ask.QuestionID,
		"expected_question_version": 1,
		"answer":                    "main",
	}), 4, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.reply: %v", err)
	}
	var reply api.ThreadReplyResult
	decodeResult(t, replied, &reply)
	if reply.ExecutionID == "" || reply.LifecycleVersion != 5 || reply.QuestionVersion != 2 {
		t.Fatalf("thread.reply result = %+v", reply)
	}

	afterReplyRaw, err := h.invoke(t, testToken, "thread.read", `{}`, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.read after reply: %v", err)
	}
	var afterReply api.ThreadReadResult
	decodeResult(t, afterReplyRaw, &afterReply)
	if len(afterReply.Messages) != 3 ||
		afterReply.Messages[0].Body != "a note" ||
		afterReply.Messages[1].Body != "which branch?" || !slices.Equal(afterReply.Messages[1].References, []string{"commit=deadbeef0123"}) ||
		afterReply.Messages[2].Body != "main" {
		t.Fatalf("thread.read messages after reply = %+v; want comment, asked question (with refs), and reply", afterReply.Messages)
	}

	cancelled, err := h.invokeVersion(t, testToken, "thread.cancel", `{}`, 5, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.cancel: %v", err)
	}
	var cancel api.ThreadCancelResult
	decodeResult(t, cancelled, &cancel)
	if cancel.LifecycleVersion != 6 {
		t.Fatalf("thread.cancel result = %+v", cancel)
	}

	history, err := h.invoke(t, testToken, "thread.history", `{}`, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.history: %v", err)
	}
	var page api.ThreadHistoryResult
	decodeResult(t, history, &page)
	var historyMessages []api.ThreadMessage
	for _, entry := range page.Entries {
		if entry.Kind == "message" && entry.Message != nil {
			historyMessages = append(historyMessages, *entry.Message)
		}
	}
	if len(historyMessages) != 3 ||
		historyMessages[0].Body != "a note" ||
		historyMessages[1].Body != "which branch?" || !slices.Equal(historyMessages[1].References, []string{"commit=deadbeef0123"}) ||
		historyMessages[2].Body != "main" {
		t.Fatalf("thread.history messages = %+v; want comment, asked question (with refs), and reply", historyMessages)
	}

	inboxPage, err := h.invoke(t, testToken, "thread.inbox", `{}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.inbox: %v", err)
	}
	var inbox api.ThreadInboxResult
	decodeResult(t, inboxPage, &inbox)
	if inboxPage.Operation != "thread.inbox" {
		t.Fatalf("thread.inbox result operation = %q", inboxPage.Operation)
	}
}

// TestTaskCreateAndStart drives the combined creation and admission.
func TestTaskCreateAndStart(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)
	created, err := h.invoke(t, testToken, "thread.create_and_start", jsonBody(t, map[string]any{
		"title":       "Combined",
		"pipeline_id": pipelineID,
		"inputs":      map[string]string{},
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create_and_start: %v", err)
	}
	var result api.ThreadCreateAndStartResult
	decodeResult(t, created, &result)
	if result.ThreadID == "" || result.ExecutionID == "" || result.LifecycleVersion < 1 {
		t.Fatalf("thread.create_and_start result = %+v", result)
	}
}

// applyPipeline creates the pinned build.v2 pipeline the task tests select.
func applyPipeline(t *testing.T, h *harness) string {
	t.Helper()
	return applyPipelineWithKey(t, h, "build.v2", "key-pipeline.apply")
}

// TestTaskAskReplayAfterReplyOmitsQuestionID pins the optional question id:
// the capability AskResult carries no question id, so a replay after the
// question was answered returns the original versions with no question_id
// instead of failing.
func TestTaskAskReplayAfterReplyOmitsQuestionID(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)
	created, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{
		"title":       "Ask replay",
		"pipeline_id": pipelineID,
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var createdTask api.ThreadCreateResult
	decodeResult(t, created, &createdTask)
	threadID := createdTask.ThreadID

	if _, err := h.invokeVersion(t, testToken, "thread.select_pipeline", jsonBody(t, map[string]any{
		"pipeline_id": pipelineID,
	}), 1, map[string]string{"thread": threadID}); err != nil {
		t.Fatalf("thread.select_pipeline: %v", err)
	}
	if _, err := h.invokeVersion(t, testToken, "thread.start", `{}`, 2, map[string]string{"thread": threadID}); err != nil {
		t.Fatalf("thread.start: %v", err)
	}
	askInput := jsonBody(t, map[string]any{"question": "branch?", "assignment": "role/engineer"})
	asked, err := h.invokeVersion(t, testToken, "thread.ask", askInput, 3, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.ask: %v", err)
	}
	var ask api.ThreadAskResult
	decodeResult(t, asked, &ask)
	if ask.QuestionID == "" {
		t.Fatal("first thread.ask omitted the outstanding question id")
	}
	if _, err := h.invokeVersion(t, testToken, "thread.reply", jsonBody(t, map[string]any{
		"question_id":               ask.QuestionID,
		"expected_question_version": 1,
		"answer":                    "main",
	}), 4, map[string]string{"thread": threadID}); err != nil {
		t.Fatalf("thread.reply: %v", err)
	}
	replayed, err := h.invokeVersion(t, testToken, "thread.ask", askInput, 3, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("replayed thread.ask: %v", err)
	}
	var replay api.ThreadAskResult
	decodeResult(t, replayed, &replay)
	if replay.QuestionID != "" {
		t.Fatalf("replay question_id = %q; want omitted", replay.QuestionID)
	}
	if replay.LifecycleVersion != ask.LifecycleVersion || replay.QuestionVersion != ask.QuestionVersion {
		t.Fatalf("replay versions = %+v; want %+v", replay, ask)
	}
}

// TestTaskInboxWaitingItemCarriesQuestionProjection proves the public
// waiting-task projection end to end: the exact assignee reads the question
// identity, body, references and lifecycle version from thread.inbox without a
// second read, Version stays the question version, and the encoded thread.inbox
// result passes the public result validation.
func TestTaskInboxWaitingItemCarriesQuestionProjection(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)

	created, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{
		"title":       "Inbox projection",
		"pipeline_id": pipelineID,
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var createdTask api.ThreadCreateResult
	decodeResult(t, created, &createdTask)
	threadID := createdTask.ThreadID

	const reference = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	asked, err := h.invokeVersion(t, testToken, "thread.ask", jsonBody(t, map[string]any{
		"question":   "Which base should the merge use?",
		"assignment": "role/engineer",
		"references": []string{reference},
	}), 1, map[string]string{"thread": threadID})
	if err != nil {
		t.Fatalf("thread.ask: %v", err)
	}
	var ask api.ThreadAskResult
	decodeResult(t, asked, &ask)
	if ask.QuestionID == "" || ask.QuestionVersion == 0 || ask.LifecycleVersion == 0 {
		t.Fatalf("thread.ask result = %+v", ask)
	}

	page, err := h.invoke(t, testToken, "thread.inbox", jsonBody(t, map[string]any{
		"kinds": []string{"waiting_thread"},
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.inbox: %v", err)
	}
	var inbox api.ThreadInboxResult
	decodeResult(t, page, &inbox)
	if len(inbox.Items) != 1 {
		t.Fatalf("thread.inbox returned %d waiting items; want 1: %+v", len(inbox.Items), inbox.Items)
	}
	item := inbox.Items[0]
	if item.Kind != "waiting_thread" || item.ThreadID != threadID {
		t.Fatalf("thread.inbox item = %+v; want the waiting task %q", item, threadID)
	}
	if item.QuestionID != ask.QuestionID {
		t.Errorf("item question_id = %q; want %q", item.QuestionID, ask.QuestionID)
	}
	if item.Question != "Which base should the merge use?" {
		t.Errorf("item question = %q; want the outstanding body", item.Question)
	}
	if len(item.References) != 1 || item.References[0] != reference {
		t.Errorf("item references = %v; want [%s]", item.References, reference)
	}
	if item.Version != ask.QuestionVersion {
		t.Errorf("item version = %d; want the question version %d", item.Version, ask.QuestionVersion)
	}
	if item.LifecycleVersion != ask.LifecycleVersion {
		t.Errorf("item lifecycle_version = %d; want the task lifecycle version %d", item.LifecycleVersion, ask.LifecycleVersion)
	}
	if item.Version == item.LifecycleVersion {
		t.Fatalf("item question and lifecycle versions collapsed to %d", item.Version)
	}

	codec, ok := codecForOperation("thread.inbox")
	if !ok {
		t.Fatal("thread.inbox has no public codec")
	}
	if _, err := codec.EncodeResult(inbox); err != nil {
		t.Fatalf("encoded thread.inbox result refused: %v", err)
	}
}

// TestTaskCommentRoleMatrix verifies ops-level authorization for thread.comment:
// admin, engineer, reviewer and operator are allowed to comment on a task,
// while viewer is denied with forbidden.
func TestTaskCommentRoleMatrix(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)

	createdRaw, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{
		"title":       "Role matrix task",
		"description": "verify thread.comment role matrix",
		"pipeline_id": pipelineID,
		"inputs":      map[string]string{},
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var created api.ThreadCreateResult
	decodeResult(t, createdRaw, &created)

	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	version := created.ContentVersion

	for _, tc := range []struct {
		tok   string
		id    id.PrincipalID
		role  tenancy.Role
		allow bool
	}{
		{"tok-comment-admin", "comment-admin", tenancy.RoleAdmin, true},
		{"tok-comment-eng", "comment-eng", tenancy.RoleEngineer, true},
		{"tok-comment-rev", "comment-rev", tenancy.RoleReviewer, true},
		{"tok-comment-op", "comment-op", tenancy.RoleOperator, true},
		{"tok-comment-view", "comment-view", tenancy.RoleViewer, false},
	} {
		h.seedMembership(t, projectScope, "m-"+string(tc.id), tc.id, 1, tc.role)
		h.principals.principals[tc.tok] = identity.Principal{
			ID: tc.id, Kind: identity.KindHuman, Scope: projectScope,
			Roles: []tenancy.Role{tc.role}, Enabled: true, Version: 1,
		}
		resRaw, err := h.invokeVersion(t, tc.tok, "thread.comment",
			jsonBody(t, map[string]any{"body": "comment from " + string(tc.role)}),
			version, map[string]string{"thread": created.ThreadID})
		if tc.allow {
			if err != nil {
				t.Fatalf("thread.comment as %s: %v", tc.role, err)
			}
			var commentRes api.ThreadCommentResult
			decodeResult(t, resRaw, &commentRes)
			if commentRes.ContentVersion != version+1 {
				t.Fatalf("thread.comment as %s content_version = %d; want %d", tc.role, commentRes.ContentVersion, version+1)
			}
			version = commentRes.ContentVersion
		} else {
			if err == nil {
				t.Fatalf("thread.comment as %s unexpectedly succeeded", tc.role)
			}
			if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
				t.Fatalf("thread.comment as %s err = %v; want forbidden", tc.role, err)
			}
		}
	}
}

// TestTaskCommentServiceAuthorization verifies ops-level least-privilege
// authorization for project-scoped services on thread.comment:
//   - enabled roleless service (roles: []) in the task's own project succeeds
//   - disabled service in the same project is refused with forbidden
//   - enabled service in a foreign project is refused with not_found (cross-project isolation)
//   - enabled roleless service remains refused on thread.edit, thread.start,
//     thread.cancel, and service.create
func TestTaskCommentServiceAuthorization(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)

	createdRaw, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{
		"title":       "Service comment task",
		"description": "verify service thread.comment authz",
		"pipeline_id": pipelineID,
		"inputs":      map[string]string{},
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var created api.ThreadCreateResult
	decodeResult(t, createdRaw, &created)

	// Create foreign project for cross-project isolation test.
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"project-foreign","name":"Foreign Project"}`,
		"key-proj-foreign", map[string]string{"tenant": testTenant}); err != nil {
		t.Fatalf("project.create foreign: %v", err)
	}

	// Create enabled roleless service, disabled service, and foreign-project service.
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"service_id":"svc-comment-ok","roles":[]}`,
		"key-svc-comment-ok", map[string]string{"project": testProject}); err != nil {
		t.Fatalf("service.create ok: %v", err)
	}
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"service_id":"svc-comment-disabled","roles":[]}`,
		"key-svc-comment-disabled", map[string]string{"project": testProject}); err != nil {
		t.Fatalf("service.create disabled: %v", err)
	}
	if _, err := h.invokeVersion(t, testToken, "service.disable", `{}`, 1,
		map[string]string{"service": "svc-comment-disabled"}); err != nil {
		t.Fatalf("service.disable: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "service.create",
		`{"service_id":"svc-comment-foreign","roles":[]}`,
		"key-svc-comment-foreign", map[string]string{"project": "project-foreign"}); err != nil {
		t.Fatalf("service.create foreign: %v", err)
	}

	ownScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	foreignScope := tenancy.Scope{TenantID: testTenant, ProjectID: "project-foreign"}
	h.principals.principals["tok-svc-ok"] = identity.Principal{
		ID: "svc-comment-ok", Kind: identity.KindService, Scope: ownScope,
		Roles: nil, Enabled: true, Version: 1,
	}
	h.principals.principals["tok-svc-disabled"] = identity.Principal{
		ID: "svc-comment-disabled", Kind: identity.KindService, Scope: ownScope,
		Roles: nil, Enabled: false, Version: 2,
	}
	h.principals.principals["tok-svc-foreign"] = identity.Principal{
		ID: "svc-comment-foreign", Kind: identity.KindService, Scope: foreignScope,
		Roles: nil, Enabled: true, Version: 1,
	}

	// 1. Enabled roleless service in own project succeeds on thread.comment.
	const kvRef = "kv://kv:sha256:1111111111111111111111111111111111111111111111111111111111111111"
	resRaw, err := h.invokeVersion(t, "tok-svc-ok", "thread.comment", jsonBody(t, map[string]any{
		"body":       "turn completed cleanly",
		"references": []string{kvRef},
	}), created.ContentVersion, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatalf("enabled roleless service thread.comment failed: %v", err)
	}
	var commented api.ThreadCommentResult
	decodeResult(t, resRaw, &commented)
	if commented.ContentVersion != created.ContentVersion+1 {
		t.Fatalf("content_version = %d; want %d", commented.ContentVersion, created.ContentVersion+1)
	}

	readRaw, err := h.invoke(t, "tok-svc-ok", "thread.read", `{}`, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatalf("thread.read as service: %v", err)
	}
	var readTask api.ThreadReadResult
	decodeResult(t, readRaw, &readTask)
	if len(readTask.Messages) != 1 || readTask.Messages[0].Author != "svc-comment-ok" ||
		readTask.Messages[0].Body != "turn completed cleanly" ||
		!slices.Equal(readTask.Messages[0].References, []string{kvRef}) {
		t.Fatalf("recorded message = %+v", readTask.Messages)
	}

	// 2. Disabled service is refused on thread.comment.
	if _, err := h.invokeVersion(t, "tok-svc-disabled", "thread.comment",
		jsonBody(t, map[string]any{"body": "disabled attempt"}),
		commented.ContentVersion, map[string]string{"thread": created.ThreadID}); err == nil {
		t.Fatal("disabled service unexpectedly succeeded on thread.comment")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("disabled service thread.comment err = %v; want forbidden", err)
	}

	// 3. Foreign-project service is refused on thread.comment (uniformly not_found
	// so cross-project lookups never reveal task existence).
	if _, err := h.invokeVersion(t, "tok-svc-foreign", "thread.comment",
		jsonBody(t, map[string]any{"body": "foreign attempt"}),
		commented.ContentVersion, map[string]string{"thread": created.ThreadID}); err == nil {
		t.Fatal("foreign-project service unexpectedly succeeded on thread.comment")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("foreign-project service thread.comment err = %v; want not_found", err)
	}

	// 4. Roleless service stays barred from thread.edit, thread.start, thread.cancel,
	// and service.create.
	for _, tc := range []struct {
		op      string
		body    string
		version uint64
		params  map[string]string
	}{
		{"thread.edit", jsonBody(t, map[string]any{"title": "hijacked"}), commented.ContentVersion, map[string]string{"thread": created.ThreadID}},
		{"thread.start", `{}`, commented.LifecycleVersion, map[string]string{"thread": created.ThreadID}},
		{"thread.cancel", `{}`, commented.LifecycleVersion, map[string]string{"thread": created.ThreadID}},
		{"service.create", `{"service_id":"svc-evil","roles":[]}`, 0, map[string]string{"project": testProject}},
	} {
		var opErr error
		if tc.version > 0 {
			_, opErr = h.invokeVersion(t, "tok-svc-ok", tc.op, tc.body, tc.version, tc.params)
		} else {
			_, opErr = h.invokeKey(t, "tok-svc-ok", tc.op, tc.body, "key-denied-"+tc.op, tc.params)
		}
		if opErr == nil {
			t.Errorf("roleless service unexpectedly succeeded on %s", tc.op)
			continue
		}
		if class, ok := fault.ClassOf(opErr); !ok || class != fault.Forbidden {
			t.Errorf("roleless service %s err = %v; want forbidden", tc.op, opErr)
		}
	}
}

func TestTaskAskReplyWithoutSelectedPipeline(t *testing.T) {
	h := newHarness(t)

	// 1. Create a pipeline-less task.
	createdRaw, err := h.invokeKey(t, testToken, "thread.create", `{"title":"Spec-first planning task"}`, "key-plan-create", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("thread.create: %v", err)
	}
	var created api.ThreadCreateResult
	decodeResult(t, createdRaw, &created)

	// 2. Ask a question assigned to role/reviewer -> transitions open -> waiting.
	askRaw, err := h.invokeVersion(t, testToken, "thread.ask", jsonBody(t, map[string]any{
		"question":   "Should WIP limits be soft warnings?",
		"assignment": "role/reviewer",
	}), created.LifecycleVersion, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatalf("thread.ask: %v", err)
	}
	var asked api.ThreadAskResult
	decodeResult(t, askRaw, &asked)
	if asked.QuestionID == "" {
		t.Fatalf("thread.ask returned empty question_id")
	}

	// 3. Reply as reviewer -> records answer, clears question, returns open with no execution.
	replyBody := jsonBody(t, map[string]any{
		"question_id":               asked.QuestionID,
		"expected_question_version": asked.QuestionVersion,
		"answer":                    "Soft warning badge — never block.",
	})
	replyRaw, err := h.invokeVersion(t, testToken, "thread.reply", replyBody, asked.LifecycleVersion, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatalf("thread.reply without selected pipeline: %v", err)
	}
	var replied api.ThreadReplyResult
	decodeResult(t, replyRaw, &replied)
	if replied.ExecutionID != "" {
		t.Fatalf("replied.ExecutionID = %q; want empty", replied.ExecutionID)
	}
	if replied.LifecycleVersion != asked.LifecycleVersion+1 {
		t.Fatalf("replied.LifecycleVersion = %d; want %d", replied.LifecycleVersion, asked.LifecycleVersion+1)
	}

	readRaw, err := h.invoke(t, testToken, "thread.read", `{}`, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatalf("thread.read: %v", err)
	}
	var after api.ThreadReadResult
	decodeResult(t, readRaw, &after)
	if after.State != "open" {
		t.Fatalf("task state = %q; want open", after.State)
	}
	if after.Question != nil {
		t.Fatalf("task question = %+v; want nil", after.Question)
	}
	if after.CurrentExecution != "" || len(after.ExecutionHistory) != 0 {
		t.Fatalf("task executions = (%q, %v); want none", after.CurrentExecution, after.ExecutionHistory)
	}
	if len(after.Messages) != 2 || after.Messages[1].Body != "Soft warning badge — never block." {
		t.Fatalf("task messages = %+v; want question + answer", after.Messages)
	}
}
