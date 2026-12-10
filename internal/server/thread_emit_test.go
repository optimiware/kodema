package server

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeThreadActionReader struct {
	actions map[id.ActionID]id.ExecutionID
}

func (r *fakeThreadActionReader) ReadActionExecutionID(_ context.Context, actionID id.ActionID) (id.ExecutionID, error) {
	execID, ok := r.actions[actionID]
	if !ok {
		return "", fault.New(fault.NotFound, "action not found")
	}
	return execID, nil
}

func TestThreadEmitter_ExecutionActionRequestAndSettlementEvents(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	mem := memory.NewWithClock(clock.Now)
	taskAdapter, err := work.NewTask(mem, mem)
	if err != nil {
		t.Fatalf("work.NewTask: %v", err)
	}
	kvBackend, err := kv.NewStoreBackend(mem)
	if err != nil {
		t.Fatalf("kv.NewStoreBackend: %v", err)
	}
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	threadID := id.ThreadID("task-emit-1")
	room := thread.Room{Scope: scope, ThreadID: threadID}

	settler, err := newThreadSettler(threadSettlerConfig{
		Bus:   bus,
		Tasks: taskAdapter,
		Store: mem,
		KV:    kvBackend,
		Clock: clock,
	})
	if err != nil {
		t.Fatalf("newThreadSettler: %v", err)
	}
	defer func() { _ = settler.Close(ctx) }()

	execReader := &fakeThreadExecutionReader{execs: map[id.ExecutionID]threadExecutionInfo{
		"exec-1":        {ID: "exec-1", Scope: scope, ThreadID: threadID, State: engine.ExecutionRunning},
		"exec-taskfree": {ID: "exec-taskfree", Scope: scope, ThreadID: "", State: engine.ExecutionRunning},
	}}
	actionReader := &fakeThreadActionReader{actions: map[id.ActionID]id.ExecutionID{
		"act-1": "exec-1",
	}}

	emitter, err := newThreadEmitter(threadEmitterConfig{
		Bus:        bus,
		Settler:    settler,
		Executions: execReader,
		Actions:    actionReader,
		Clock:      clock,
		Workers:    1, // deterministic ordering for test assertions
	})
	if err != nil {
		t.Fatalf("newThreadEmitter: %v", err)
	}

	canonicalKVKey := "kv:sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	wantKVURI := api.ThreadKVURIPrefix + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	execStartData, _ := json.Marshal(map[string]any{
		"execution_id":   "exec-1",
		"previous_state": "queued",
		"state":          "running",
	})
	actionTransData, _ := json.Marshal(map[string]any{
		"action_id":      "act-1",
		"kind":           "container",
		"previous_state": "pending",
		"state":          "running",
		"refs":           []string{canonicalKVKey},
	})
	reqResolvedData, _ := json.Marshal(map[string]any{
		"action_id":   "act-review",
		"decision":    "pass",
		"actor":       "human-reviewer",
		"decision_id": "dec-1",
		"outputs": map[string]any{
			"patch":  canonicalKVKey,
			"commit": "commit:abcdef1234",
		},
	})
	execFailedData, _ := json.Marshal(map[string]any{
		"execution_id":   "exec-1",
		"previous_state": "running",
		"state":          "failed",
		"failure_kind":   "timeout",
		"reason":         "deadline_exceeded",
	})

	envelopes := []event.Envelope{
		// Irrelevant event ignored.
		{
			ID: "ev-ignore", Type: event.TypeConfigChanged, At: clock.Now(), Scope: scope, SubjectID: "cfg-1",
		},
		// Thread-free execution ignored silently.
		{
			ID: "ev-taskfree", Type: event.TypeExecutionStarted, At: clock.Now(), Scope: scope, SubjectID: "exec-taskfree",
		},
		// Execution started -> CI frame.
		{
			ID: "ev-start", Type: event.TypeExecutionStarted, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: execStartData,
		},
		// Duplicate execution started -> deduplicated by deterministic "evt-ev-start" ID!
		{
			ID: "ev-start", Type: event.TypeExecutionStarted, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: execStartData,
		},
		// Projected action transition (SubjectID is ActionID) -> CI frame with normalized KV URI ref.
		{
			ID: "ev-action", Type: event.TypeActionTransition, At: clock.Now(), Scope: scope, SubjectID: "act-1", Data: actionTransData,
		},
		// Request resolved -> Decision frame with outcome/verdict and normalized refs.
		{
			ID: "ev-req", Type: event.TypeRequestResolved, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: reqResolvedData,
		},
		// Execution failed -> CI frame with failure_kind + reason.
		{
			ID: "ev-fail", Type: event.TypeExecutionFailed, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: execFailedData,
		},
	}

	emitter.ObserveEvents(scope, envelopes)
	if err := emitter.Close(ctx); err != nil {
		t.Fatalf("emitter.Close: %v", err)
	}

	frames, err := bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 4 {
		t.Fatalf("emitted frames len = %d; want 4 (%+v)", len(frames), frames)
	}

	// 1. Execution started.
	if frames[0].ID != "evt-ev-start" || frames[0].Kind != thread.KindCI || frames[0].Author != thread.SystemAuthor ||
		frames[0].Meta["event"] != string(event.TypeExecutionStarted) || frames[0].Meta["execution_id"] != "exec-1" {
		t.Fatalf("frame[0] = %+v", frames[0])
	}
	// 2. Action transition (resolved via actionReader -> execReader, KV key converted to kv://sha256:...).
	if frames[1].ID != "evt-ev-action" || frames[1].Kind != thread.KindCI ||
		frames[1].Meta["action_id"] != "act-1" || frames[1].Meta["execution_id"] != "exec-1" ||
		len(frames[1].Refs) != 1 || frames[1].Refs[0] != wantKVURI {
		t.Fatalf("frame[1] = %+v; want ref %q", frames[1], wantKVURI)
	}
	// 3. Request resolved -> Decision frame.
	if frames[2].ID != "evt-ev-req" || frames[2].Kind != thread.KindDecision ||
		frames[2].Meta["event"] != string(event.TypeRequestResolved) ||
		frames[2].Meta["outcome"] != "pass" || frames[2].Meta["verdict"] != "pass" ||
		frames[2].Meta["decision_id"] != "dec-1" || len(frames[2].Refs) != 2 {
		t.Fatalf("frame[2] = %+v", frames[2])
	}
	// 4. Execution failed -> CI frame with failure_kind & reason.
	if frames[3].ID != "evt-ev-fail" || frames[3].Kind != thread.KindCI ||
		frames[3].Meta["failure_kind"] != "timeout" || frames[3].Meta["reason"] != "deadline_exceeded" {
		t.Fatalf("frame[3] = %+v", frames[3])
	}

	// Now verify thread.completed triggers async settlement!
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())
	emitter2, err := newThreadEmitter(threadEmitterConfig{
		Bus:     bus,
		Settler: settler,
		Clock:   clock,
	})
	if err != nil {
		t.Fatalf("newThreadEmitter 2: %v", err)
	}
	emitter2.ObserveEvents(scope, []event.Envelope{{
		ID: "ev-complete", Type: event.TypeThreadCompleted, At: clock.Now(), Scope: scope, SubjectID: string(threadID),
	}})
	if err := emitter2.Close(ctx); err != nil {
		t.Fatalf("emitter2.Close: %v", err)
	}
	if err := settler.Close(ctx); err != nil {
		t.Fatalf("settler.Close: %v", err)
	}

	settledTask, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if len(settledTask.Messages) != 0 {
		t.Fatalf("settled task messages = %d; want 0 (archive refs stored on tasks.thread_archive_refs)", len(settledTask.Messages))
	}
	if len(settledTask.ThreadArchiveRefs) != 1 {
		t.Fatalf("settled task ThreadArchiveRefs = %+v; want 1 stage", settledTask.ThreadArchiveRefs)
	}
	archiveKeys := thread.ExtractArchiveKeys(settledTask.ThreadArchiveRefs[0].Refs)
	if len(archiveKeys) != 1 {
		t.Fatalf("archiveKeys = %v; want 1", archiveKeys)
	}
}

func TestThreadEmitter_OutageResilienceAndControllerReader(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))

	// 1. Failing bus never blocks ObserveEvents or fails Close.
	downBus := &failingThreadBus{err: fault.New(fault.DependencyUnavailable, "nats offline")}
	emitter, err := newThreadEmitter(threadEmitterConfig{
		Bus:       downBus,
		Clock:     clock,
		QueueSize: 4,
	})
	if err != nil {
		t.Fatalf("newThreadEmitter down: %v", err)
	}
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	data, _ := json.Marshal(map[string]any{"thread_id": "task-1", "execution_id": "exec-1", "state": "running"})
	for i := 0; i < 20; i++ {
		emitter.ObserveEvents(scope, []event.Envelope{{
			ID: "ev-down", Type: event.TypeExecutionStarted, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: data,
		}})
	}
	if err := emitter.Close(ctx); err != nil {
		t.Fatalf("down emitter Close: %v", err)
	}
	// Idempotent second close and post-close ObserveEvents must not panic.
	if err := emitter.Close(ctx); err != nil {
		t.Fatalf("down emitter Close 2: %v", err)
	}
	emitter.ObserveEvents(scope, []event.Envelope{{
		ID: "ev-after-close", Type: event.TypeExecutionStarted, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: data,
	}})

	// 2. controllerExecutionReader works directly over real memory.Store Controller seam.
	mem := memory.NewWithClock(clock.Now)
	seedTaskInMemoryStore(t, mem, scope, "task-ctrl", thread.StateOpen, clock.Now())
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{
				Table:  "executions",
				ID:     "exec-ctrl-1",
				Insert: true,
				Values: map[string]any{
					"thread_id":    "task-ctrl",
					"principal_id": "exec-p-ctrl",
					"state":        string(engine.ExecutionRunning),
					"version":      int64(1),
					"yaml_sha256":  make([]byte, 32),
					"snapshot":     []byte(`{}`),
					"created_at":   clock.Now(),
				},
			},
			{
				Table:  "actions",
				ID:     "act-ctrl-1",
				Insert: true,
				Values: map[string]any{
					"execution_id":       "exec-ctrl-1",
					"index":              int64(0),
					"name":               "build",
					"kind":               "container",
					"state":              "running",
					"version":            int64(1),
					"timeout_ms":         int64(1000),
					"staged_outputs_set": false,
				},
			},
		},
	}); err != nil {
		t.Fatalf("seed execution+action: %v", err)
	}

	ctrlReader, err := newControllerExecutionReader(mem.Controller())
	if err != nil {
		t.Fatalf("newControllerExecutionReader: %v", err)
	}
	execID, err := ctrlReader.ReadActionExecutionID(ctx, "act-ctrl-1")
	if err != nil {
		t.Fatalf("ReadActionExecutionID: %v", err)
	}
	if execID != "exec-ctrl-1" {
		t.Fatalf("execID = %q; want exec-ctrl-1", execID)
	}
	info, err := ctrlReader.ReadExecutionInfo(ctx, execID)
	if err != nil {
		t.Fatalf("ReadExecutionInfo: %v", err)
	}
	if info.Scope != scope || info.ThreadID != "task-ctrl" || info.State != engine.ExecutionRunning {
		t.Fatalf("info = %+v; want scope=%+v task=task-ctrl state=running", info, scope)
	}
}

type stubReplayingStore struct {
	replayed bool
}

func (s *stubReplayingStore) Read(context.Context, tenancy.Scope, string, string) (store.Row, error) {
	return store.Row{}, fault.New(fault.NotFound, "not found")
}

func (s *stubReplayingStore) Execute(context.Context, tenancy.Scope, store.Unit) (store.UnitResult, error) {
	return store.UnitResult{Replayed: s.replayed}, nil
}

type stubReplayingController struct {
	replayed bool
}

func (c *stubReplayingController) Read(context.Context, string, string) (store.Row, error) {
	return store.Row{}, fault.New(fault.NotFound, "not found")
}

func (c *stubReplayingController) Scan(context.Context, store.ControllerScan) (store.QueryPage, error) {
	return store.QueryPage{}, nil
}

func (c *stubReplayingController) Execute(context.Context, string, store.Unit) (store.UnitResult, error) {
	return store.UnitResult{Replayed: c.replayed}, nil
}

func TestEventNotifyingWrappers_SkipOnEventsWhenReplayed(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	unit := store.Unit{
		Events: []event.Envelope{{
			ID:        "ev-replay-1",
			Type:      event.TypeExecutionStarted,
			Scope:     scope,
			SubjectID: "exec-1",
		}},
	}

	// 1. eventNotifyingStore skips onEvents when result.Replayed == true.
	var storeCalls int
	stubStore := &stubReplayingStore{replayed: true}
	wrappedStore := &eventNotifyingStore{
		inner: stubStore,
		hub:   newEventWakeupHub(),
		onEvents: func(tenancy.Scope, []event.Envelope) {
			storeCalls++
		},
	}
	res, err := wrappedStore.Execute(ctx, scope, unit)
	if err != nil || !res.Replayed {
		t.Fatalf("store Execute replayed = (%+v, %v)", res, err)
	}
	if storeCalls != 0 {
		t.Fatalf("store onEvents called %d times on replayed commit; want 0", storeCalls)
	}
	stubStore.replayed = false
	res, err = wrappedStore.Execute(ctx, scope, unit)
	if err != nil || res.Replayed {
		t.Fatalf("store Execute fresh = (%+v, %v)", res, err)
	}
	if storeCalls != 1 {
		t.Fatalf("store onEvents called %d times on fresh commit; want 1", storeCalls)
	}

	// 2. eventNotifyingController skips onEvents when result.Replayed == true.
	var ctrlCalls int
	stubCtrl := &stubReplayingController{replayed: true}
	wrappedCtrl := &eventNotifyingController{
		inner: stubCtrl,
		hub:   newEventWakeupHub(),
		onEvents: func(tenancy.Scope, []event.Envelope) {
			ctrlCalls++
		},
	}
	res, err = wrappedCtrl.Execute(ctx, "exec-1", unit)
	if err != nil || !res.Replayed {
		t.Fatalf("controller Execute replayed = (%+v, %v)", res, err)
	}
	if ctrlCalls != 0 {
		t.Fatalf("controller onEvents called %d times on replayed commit; want 0", ctrlCalls)
	}
	stubCtrl.replayed = false
	res, err = wrappedCtrl.Execute(ctx, "exec-1", unit)
	if err != nil || res.Replayed {
		t.Fatalf("controller Execute fresh = (%+v, %v)", res, err)
	}
	if ctrlCalls != 1 {
		t.Fatalf("controller onEvents called %d times on fresh commit; want 1", ctrlCalls)
	}
}

func TestThreadEmitter_SanitizesBodyWithNULAndInvalidUTF8(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	threadID := id.ThreadID("task-sanitize-1")
	room := thread.Room{Scope: scope, ThreadID: threadID}

	emitter, err := newThreadEmitter(threadEmitterConfig{
		Bus:     bus,
		Clock:   clock,
		Workers: 1,
	})
	if err != nil {
		t.Fatalf("newThreadEmitter: %v", err)
	}

	// Build raw JSON carrying an embedded NUL (\u0000) and invalid UTF-8 bytes in reason.
	rawData := []byte(`{"thread_id":"task-sanitize-1","execution_id":"exec-bad","state":"failed","failure_kind":"runtime","reason":"boom\u0000bad` + "\xff\xfe" + `end"}`)
	emitter.ObserveEvents(scope, []event.Envelope{{
		ID:        "ev-bad-utf8",
		Type:      event.TypeExecutionFailed,
		At:        clock.Now(),
		Scope:     scope,
		SubjectID: "exec-bad",
		Data:      rawData,
	}})
	if err := emitter.Close(ctx); err != nil {
		t.Fatalf("emitter.Close: %v", err)
	}

	frames, err := bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 1 {
		t.Fatalf("emitted frames len = %d; want 1 sanitized CI frame", len(frames))
	}
	f := frames[0]
	if err := f.ToAPI().Validate(); err != nil {
		t.Fatalf("sanitized frame failed wire Validate(): %v", err)
	}
	if strings.ContainsRune(f.Body, '\x00') || !utf8.ValidString(f.Body) {
		t.Fatalf("frame body was not sanitized: %q", f.Body)
	}
	if !strings.Contains(f.Body, "boombad") || !strings.Contains(f.Body, "end") {
		t.Fatalf("frame body lost expected text: %q", f.Body)
	}
}

func TestThreadEmitter_ProjectsCommentQuestionReplyAndReviseNote(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	threadID := id.ThreadID("task-unified-1")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	execReader := &fakeThreadExecutionReader{execs: map[id.ExecutionID]threadExecutionInfo{
		"exec-1": {ID: "exec-1", Scope: scope, ThreadID: threadID, State: engine.ExecutionRunning},
	}}

	emitter, err := newThreadEmitter(threadEmitterConfig{
		Bus:        bus,
		Executions: execReader,
		Clock:      clock,
		Workers:    1,
	})
	if err != nil {
		t.Fatalf("newThreadEmitter: %v", err)
	}

	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const legacyRef = "kv://kv:sha256:" + digest
	const canonicalURI = "kv://sha256:" + digest

	// 1. thread.comment projection.
	emitter.EmitThreadComment(scope, threadID, 2, identity.Principal{
		ID: "alice", Kind: identity.KindHuman, Scope: scope, Enabled: true,
	}, "Uploaded spec", []string{legacyRef})

	// 2. thread.question projection.
	qData, _ := json.Marshal(map[string]any{
		"actor_kind":  "service",
		"question_id": "q-1",
		"question":    "Soft warnings or hard blocks?",
		"assignment":  "role/reviewer",
		"references":  []string{"kv:sha256:" + digest},
	})
	// 3. thread.reply projection.
	rData, _ := json.Marshal(map[string]any{
		"actor_kind":  "human",
		"question_id": "q-1",
		"answer":      "Soft warnings only.",
	})
	// 4. request.resolve(revise) projection with feedback note.
	reviseData, _ := json.Marshal(map[string]any{
		"action_id":  "act-review",
		"decision":   "revise",
		"actor":      "bob",
		"actor_kind": "human",
		"note":       "Add edge-case tests for empty board.",
	})

	emitter.ObserveEvents(scope, []event.Envelope{
		{ID: "ev-q1", Type: event.TypeThreadQuestion, Source: event.Source{Kind: event.SourceShell, PrincipalID: "opencode-1"}, At: clock.Now(), Scope: scope, SubjectID: string(threadID), Data: qData},
		{ID: "ev-r1", Type: event.TypeThreadReply, Source: event.Source{Kind: event.SourceShell, PrincipalID: "bob"}, At: clock.Now(), Scope: scope, SubjectID: string(threadID), Data: rData},
		{ID: "ev-rev1", Type: event.TypeRequestResolved, Source: event.Source{Kind: event.SourceShell, PrincipalID: "bob"}, At: clock.Now(), Scope: scope, SubjectID: "exec-1", Data: reviseData},
	})
	if err := emitter.Close(ctx); err != nil {
		t.Fatalf("emitter.Close: %v", err)
	}

	frames, err := bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 4 {
		t.Fatalf("frames len = %d; want 4 (%+v)", len(frames), frames)
	}
	if frames[0].Kind != thread.KindChat || frames[0].Author != "human/alice" || len(frames[0].Refs) != 1 || frames[0].Refs[0] != canonicalURI {
		t.Fatalf("comment frame = %+v", frames[0])
	}
	if frames[1].Kind != thread.KindChat || frames[1].Author != "service/opencode-1" || frames[1].Body != "Soft warnings or hard blocks?" || len(frames[1].Refs) != 1 || frames[1].Refs[0] != canonicalURI {
		t.Fatalf("question frame = %+v", frames[1])
	}
	if frames[2].Kind != thread.KindChat || frames[2].Author != "human/bob" || frames[2].Body != "Soft warnings only." {
		t.Fatalf("reply frame = %+v", frames[2])
	}
	if frames[3].Kind != thread.KindDecision || frames[3].Author != "human/bob" || !strings.Contains(frames[3].Body, "Add edge-case tests for empty board.") || frames[3].Meta["note"] != "Add edge-case tests for empty board." {
		t.Fatalf("revise decision frame = %+v", frames[3])
	}
}
