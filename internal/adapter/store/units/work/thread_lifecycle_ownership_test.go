package work

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func boolPtr(v bool) *bool { return &v }

func nonWriterSnapshot(yaml []byte) pipeline.Snapshot {
	snap, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
		YAML:          yaml,
		WritesWorkRef: boolPtr(false),
	})
	if err != nil {
		panic(err)
	}
	return snap
}

func TestThreadWriterOwnership_ConcurrentStartContention(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)

	units := []thread.StartUnit{
		f.startUnit(scope, testTask, "exec-writer-a", 1, 1, f.receipt("thread.start", "concurrent-exec-writer-a", contentHashA)),
		f.startUnit(scope, testTask, "exec-writer-b", 1, 1, f.receipt("thread.start", "concurrent-exec-writer-b", contentHashA)),
	}
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	type outcome struct {
		execID id.ExecutionID
		err    error
	}
	results := make(chan outcome, len(units))

	for _, unit := range units {
		wg.Add(1)
		go func(u thread.StartUnit) {
			defer wg.Done()
			<-startGate
			res, err := f.thread.Start(ctx, u)
			results <- outcome{execID: res.ExecutionID, err: err}
		}(unit)
	}
	close(startGate)
	wg.Wait()
	close(results)

	var winner id.ExecutionID
	var winnerCount int
	var loserErr error
	for out := range results {
		if out.err == nil {
			winner = out.execID
			winnerCount++
		} else {
			loserErr = out.err
		}
	}
	if winnerCount != 1 {
		t.Fatalf("concurrent writer winners = %d; want exactly 1", winnerCount)
	}
	if loserErr == nil {
		t.Fatal("expected losing concurrent writer to fail")
	}
	if class, ok := fault.ClassOf(loserErr); !ok || class != fault.VersionConflict {
		t.Fatalf("losing writer err = %v; want version_conflict", loserErr)
	}
	if !strings.Contains(loserErr.Error(), string(winner)) {
		t.Fatalf("losing writer err = %q; want blocking writer %q named", loserErr.Error(), winner)
	}
	got, err := f.thread.Get(ctx, scope, testTask)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.WriterExecutionID != winner || got.CurrentExecution != winner {
		t.Fatalf("thread pointers = (writer=%q, current=%q); want (%q, %q)", got.WriterExecutionID, got.CurrentExecution, winner, winner)
	}
}

func TestThreadWriterOwnership_ParallelReaderPreservesWriterAndBlocksComplete(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)
	f.startTask(t, scope, testTask, 1, "exec-writer-1")

	// Start a parallel read-only execution (writes_work_ref=false).
	readerUnit := f.startUnit(scope, testTask, "exec-reader-1", 2, 1, f.receipt("thread.start", "start-reader", contentHashB))
	readerUnit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
	if _, err := f.thread.Start(ctx, readerUnit); err != nil {
		t.Fatalf("parallel reader Start: %v", err)
	}

	got, err := f.thread.Get(ctx, scope, testTask)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.WriterExecutionID != "exec-writer-1" {
		t.Fatalf("WriterExecutionID = %q; want exec-writer-1", got.WriterExecutionID)
	}
	if got.CurrentExecution != "exec-writer-1" {
		t.Fatalf("CurrentExecution = %q; want exec-writer-1 (must not be clobbered by parallel reader)", got.CurrentExecution)
	}

	// Mark writer terminal while reader is still queued: Complete MUST still refuse!
	if _, err := f.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:         "executions",
			ID:            "exec-writer-1",
			ExpectVersion: 1,
			Values:        map[string]any{"state": string(engine.ExecutionSucceeded)},
		}},
	}); err != nil {
		t.Fatalf("mark writer succeeded: %v", err)
	}
	completeUnit := thread.CompleteUnit{
		Owner:                    scope,
		ThreadID:                 testTask,
		ExpectedLifecycleVersion: 3,
		Receipt:                  f.receipt("thread.complete", "complete-while-reader", contentHashA),
		Audit:                    []event.Audit{f.audit(scope, "thread.complete")},
		Events:                   []event.Envelope{f.event(scope, string(testTask), 4)},
	}
	if _, err := f.thread.Complete(ctx, completeUnit); err == nil {
		t.Fatal("Complete succeeded while parallel reader execution was still nonterminal")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		t.Fatalf("Complete err = %v; want version_conflict", err)
	}
	if _, err := f.thread.Apply(ctx, thread.ProgressUnit{Owner: scope, ThreadID: testTask, ExecutionID: "exec-writer-1", ExpectedLifecycleVersion: 3, At: testNow}); err == nil {
		t.Fatal("automatic completion ignored the active reader")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatal(err)
	}

	// Mark reader terminal too -> Complete now succeeds and clears writer_execution_id.
	if _, err := f.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:         "executions",
			ID:            "exec-reader-1",
			ExpectVersion: 1,
			Values:        map[string]any{"state": string(engine.ExecutionSucceeded)},
		}},
	}); err != nil {
		t.Fatalf("mark reader succeeded: %v", err)
	}
	if _, err := f.thread.Complete(ctx, completeUnit); err != nil {
		t.Fatalf("Complete after all terminal: %v", err)
	}
	after, err := f.thread.Get(ctx, scope, testTask)
	if err != nil {
		t.Fatalf("Get after complete: %v", err)
	}
	if after.State != thread.StateDone || after.WriterExecutionID != "" {
		t.Fatalf("after complete = (state=%q, writer=%q); want (done, empty)", after.State, after.WriterExecutionID)
	}
}

func TestThreadWriterOwnership_RestartSupersessionAndSingleWriterGuard(t *testing.T) {
	ctx := context.Background()

	t.Run("restart cancelling non-writer never bypasses active writer check", func(t *testing.T) {
		f := newFixture(t)
		scope := testScope()
		f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
		f.createTask(t, scope, testTask)
		f.startTask(t, scope, testTask, 1, "exec-writer-1")

		// Start parallel non-writer reader.
		readerUnit := f.startUnit(scope, testTask, "exec-reader-1", 2, 1, f.receipt("thread.start", "start-reader", contentHashB))
		readerUnit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
		if _, err := f.thread.Start(ctx, readerUnit); err != nil {
			t.Fatalf("parallel reader Start: %v", err)
		}
		// Artificially point current_execution_id at reader to simulate pre-fix state.
		if _, err := f.store.Execute(ctx, scope, store.Unit{
			Writes: []store.Write{taskWrite(testTask, map[string]any{"lifecycle_version": int64(3)}, map[string]any{
				"current_execution_id": "exec-reader-1",
			})},
		}); err != nil {
			t.Fatalf("set current_execution_id: %v", err)
		}

		// Build a Restart StartUnit cancelling the reader while requesting a new WRITER.
		agg, cancelCommit := f.cancellationCommit(t, scope, testTask)
		restartUnit := f.startUnit(scope, testTask, "exec-writer-2", 3, 1, f.receipt("thread.restart", "restart-bypass", contentHashA))
		restartUnit.ExpectedExecutionVersion = agg.Version
		restartUnit.CancelCommit = cancelCommit
		restartUnit.CredentialUpdate = &token.Credential{}

		if _, err := f.thread.Start(ctx, restartUnit); err == nil {
			t.Fatal("Restart cancelling non-writer bypassed active writer check")
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict || !strings.Contains(err.Error(), "exec-writer-1") {
			t.Fatalf("Restart err = %v; want version_conflict naming exec-writer-1", err)
		}
	})

	t.Run("restart superseding writer with non-writer clears writer_execution_id", func(t *testing.T) {
		f := newFixture(t)
		scope := testScope()
		f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
		f.createTask(t, scope, testTask)
		f.startTask(t, scope, testTask, 1, "exec-writer-1")

		agg, cancelCommit := f.cancellationCommit(t, scope, testTask)
		restartUnit := f.startUnit(scope, testTask, "exec-reader-2", 2, 1, f.receipt("thread.restart", "restart-nonwriter", contentHashB))
		restartUnit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
		restartUnit.ExpectedExecutionVersion = agg.Version
		restartUnit.CancelCommit = cancelCommit
		restartUnit.CredentialUpdate = &token.Credential{}

		if _, err := f.thread.Start(ctx, restartUnit); err != nil {
			t.Fatalf("Restart with non-writer: %v", err)
		}
		got, err := f.thread.Get(ctx, scope, testTask)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.WriterExecutionID != "" {
			t.Fatalf("WriterExecutionID = %q; want empty after superseding writer with non-writer", got.WriterExecutionID)
		}
		if got.CurrentExecution != "exec-reader-2" {
			t.Fatalf("CurrentExecution = %q; want exec-reader-2", got.CurrentExecution)
		}
		wRow, err := f.store.Read(ctx, scope, "executions", "exec-writer-1")
		if err != nil {
			t.Fatalf("Read superseded writer: %v", err)
		}
		if wRow.Values["state"] != string(engine.ExecutionCancelled) {
			t.Fatalf("superseded writer state = %v; want cancelled", wRow.Values["state"])
		}
	})
}

func TestThreadWriterOwnership_ApplyDoesNotClobberNewerWriter(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)
	f.startTask(t, scope, testTask, 1, "exec-old")

	// Start a second writer execution row directly and point writer_execution_id to it
	// while current_execution_id still points to exec-old (simulating race/divergence).
	if _, err := f.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{
				Table:  "executions",
				ID:     "exec-newer-writer",
				Insert: true,
				Values: map[string]any{
					"pipeline_id":  string(testPipeline),
					"thread_id":    string(testTask),
					"principal_id": "exec-p-2",
					"state":        string(engine.ExecutionRunning),
					"version":      int64(1),
					"yaml_sha256":  make([]byte, 32),
					"snapshot":     []byte(`{}`),
					"workspace_id": "ws-newer",
					"created_at":   testNow,
				},
			},
			taskWrite(testTask, map[string]any{"lifecycle_version": int64(2)}, map[string]any{
				"writer_execution_id": "exec-newer-writer",
			}),
		},
	}); err != nil {
		t.Fatalf("seed newer writer: %v", err)
	}

	if _, err := f.thread.Apply(ctx, thread.ProgressUnit{
		Owner:                    scope,
		ThreadID:                 testTask,
		ExecutionID:              "exec-old",
		ExpectedLifecycleVersion: 2,
		At:                       testNow.Add(time.Minute),
	}); err == nil {
		t.Fatal("Apply completed thread while a newer active writer execution existed")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		t.Fatalf("Apply err = %v; want version_conflict", err)
	}
	got, _ := f.thread.Get(ctx, scope, testTask)
	if got.WriterExecutionID != "exec-newer-writer" {
		t.Fatalf("Apply clobbered newer writer_execution_id to %q", got.WriterExecutionID)
	}
}

func TestThreadWriterOwnership_NonWriterRefusedEditAndAsk(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)

	readerUnit := f.startUnit(scope, testTask, "exec-ro-1", 1, 1, f.receipt("thread.start", "start-ro", contentHashA))
	readerUnit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
	if _, err := f.thread.Start(ctx, readerUnit); err != nil {
		t.Fatalf("Start read-only execution: %v", err)
	}

	_, err := f.thread.Edit(ctx, thread.EditUnit{
		Owner:                  scope,
		ThreadID:               testTask,
		Kind:                   thread.EditContent,
		ExpectedContentVersion: 1,
		Title:                  "Mutated by reader",
		ActorExecutionID:       "exec-ro-1",
		Receipt:                f.receipt("thread.edit", "edit-ro", contentHashA),
		Audit:                  []event.Audit{f.audit(scope, "thread.edit")},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("Edit by writes_work_ref=false execution err = %v; want forbidden", err)
	}

	_, err = f.thread.Ask(ctx, thread.AskUnit{
		Owner:                    scope,
		ThreadID:                 testTask,
		ExpectedLifecycleVersion: 2,
		QuestionID:               "q-ro",
		Question:                 "Should reader ask?",
		Assignment:               request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleReviewer},
		ActorExecutionID:         "exec-ro-1",
		Receipt:                  f.receipt("thread.ask", "ask-ro", contentHashA),
		Audit:                    []event.Audit{f.audit(scope, "thread.ask")},
		Events:                   []event.Envelope{f.event(scope, string(testTask), 3)},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("Ask by writes_work_ref=false execution err = %v; want forbidden", err)
	}
}

func TestThreadReopen_ClearsSettledAndRefusesPurged(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)

	// Mark thread settled (unpurged).
	settledAt := testNow.Add(time.Hour)
	if _, err := f.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{taskWrite(testTask, map[string]any{"lifecycle_version": int64(1)}, map[string]any{
			"state":          string(thread.StateSettled),
			"settled_at":     settledAt,
			"settled_reason": "inactive_30d",
		})},
	}); err != nil {
		t.Fatalf("seed settled state: %v", err)
	}

	// Reopening from StateSettled clears settled_at and settled_reason atomically.
	reopenUnit := f.startUnit(scope, testTask, "exec-reopen-1", 1, 1, f.receipt("thread.start", "reopen-settled", contentHashA))
	reopenUnit.ExpectedState = thread.StateSettled
	if _, err := f.thread.Start(ctx, reopenUnit); err != nil {
		t.Fatalf("reopen from StateSettled: %v", err)
	}
	reopened, err := f.thread.Get(ctx, scope, testTask)
	if err != nil {
		t.Fatalf("Get reopened: %v", err)
	}
	if reopened.State != thread.StateOpen || reopened.SettledAt != nil || reopened.SettledReason != "" {
		t.Fatalf("reopened = (state=%q, settled_at=%v, settled_reason=%q); want open with nil settled fields", reopened.State, reopened.SettledAt, reopened.SettledReason)
	}

	// Now mark purged_at on a settled thread and prove Start refuses to reopen it.
	purgedAt := testNow.Add(2 * time.Hour)
	if _, err := f.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{taskWrite(testTask, map[string]any{"lifecycle_version": int64(2)}, map[string]any{
			"state":               string(thread.StateSettled),
			"writer_execution_id": nil,
			"settled_at":          settledAt,
			"settled_reason":      "inactive_30d",
			"purged_at":           purgedAt,
		})},
	}); err != nil {
		t.Fatalf("seed purged state: %v", err)
	}
	purgedStart := f.startUnit(scope, testTask, "exec-after-purge", 2, 1, f.receipt("thread.start", "reopen-purged", contentHashB))
	purgedStart.ExpectedState = thread.StateSettled
	if _, err := f.thread.Start(ctx, purgedStart); err == nil {
		t.Fatal("Start unexpectedly reopened a purged thread")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		t.Fatalf("Start on purged thread err = %v; want version_conflict", err)
	}
}

func TestThreadCancel_RefusesUncoveredNonterminalExecution(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	scope := testScope()
	f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
	f.createTask(t, scope, testTask)
	f.startTask(t, scope, testTask, 1, "exec-writer-1")

	readerUnit := f.startUnit(scope, testTask, "exec-reader-1", 2, 1, f.receipt("thread.start", "start-reader", contentHashB))
	readerUnit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
	if _, err := f.thread.Start(ctx, readerUnit); err != nil {
		t.Fatalf("parallel reader Start: %v", err)
	}

	// Attempting Cancel with only writer commit (missing parallel reader commit) MUST fail closed.
	writerAgg, writerCommit := f.cancellationCommit(t, scope, testTask)
	cancelUnit := thread.CancelUnit{
		Owner:                    scope,
		ThreadID:                 testTask,
		ExpectedLifecycleVersion: 3,
		ExpectedExecutionVersion: writerAgg.Version,
		CredentialUpdate:         &token.Credential{},
		Commit:                   writerCommit,
		Receipt:                  f.receipt("thread.cancel", "cancel-partial", contentHashA),
		Audit:                    []event.Audit{f.audit(scope, "thread.cancel")},
		Events:                   []event.Envelope{f.event(scope, string(testTask), 4)},
	}
	if _, err := f.thread.Cancel(ctx, cancelUnit); err == nil {
		t.Fatal("Cancel succeeded without cancelling parallel reader execution")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		t.Fatalf("partial Cancel err = %v; want version_conflict", err)
	}

	// Providing AdditionalCancels for the parallel reader commits atomically and cancels BOTH!
	readerPre := f.loadExecution(t, "exec-reader-1")
	_, readerCommit, err := flow.Reduce(readerPre, flow.CancelFact{
		ExecutionID: readerPre.ID,
		Reason:      flow.CancelRequested,
		At:          testNow,
	})
	if err != nil || readerCommit == nil {
		t.Fatalf("reduce reader cancel: commit=%v err=%v", readerCommit, err)
	}
	cancelUnit.AdditionalCancels = []thread.ExecutionCancel{{
		ExecutionID:              "exec-reader-1",
		ExpectedExecutionVersion: readerPre.Version,
		Commit:                   readerCommit,
	}}
	foreign := cancelUnit
	foreign.AdditionalCancels = append(foreign.AdditionalCancels, thread.ExecutionCancel{ExecutionID: "unrelated"})
	if _, err := f.thread.Cancel(ctx, foreign); err == nil {
		t.Fatal("accepted an additional cancellation outside the thread")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("unrelated cancellation: %v", err)
	}
	if _, err := f.thread.Cancel(ctx, cancelUnit); err != nil {
		t.Fatalf("Cancel with all nonterminal executions: %v", err)
	}
	wRow, _ := f.store.Read(ctx, scope, "executions", "exec-writer-1")
	rRow, _ := f.store.Read(ctx, scope, "executions", "exec-reader-1")
	if wRow.Values["state"] != string(engine.ExecutionCancelled) || rRow.Values["state"] != string(engine.ExecutionCancelled) {
		t.Fatalf("states after cancel = (writer=%v, reader=%v); want both cancelled", wRow.Values["state"], rRow.Values["state"])
	}
}

func TestThreadWriterOwnership_ReplyRespectsActiveAndStaleWriters(t *testing.T) {
	ctx := context.Background()

	seedWaitingWithWriter := func(t *testing.T, f *fixture, scope tenancy.Scope, writerID id.ExecutionID, writerState engine.ExecutionState) {
		t.Helper()
		f.seedPipeline(t, scope, testPipeline, "build", []byte("kind: Pipeline\n"), 1)
		f.createTask(t, scope, testTask)
		f.startTask(t, scope, testTask, 1, writerID)
		if writerState != engine.ExecutionQueued {
			if _, err := f.store.Execute(ctx, scope, store.Unit{
				Writes: []store.Write{{
					Table:         "executions",
					ID:            string(writerID),
					ExpectVersion: 1,
					Values:        map[string]any{"state": string(writerState)},
				}},
			}); err != nil {
				t.Fatalf("update writer state: %v", err)
			}
		}
		assignment, err := jsonColumn(request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleOperator})
		if err != nil {
			t.Fatalf("encode assignment: %v", err)
		}
		if _, err := f.store.Execute(ctx, scope, store.Unit{
			Writes: []store.Write{taskWrite(testTask, map[string]any{"lifecycle_version": int64(2)}, map[string]any{
				"state":               string(thread.StateWaiting),
				"lifecycle_version":   int64(3),
				"writer_execution_id": string(writerID),
				"question_id":         "question-1",
				"question_body":       "Need answer",
				"question_assignment": assignment,
				"question_version":    int64(1),
				"question_asked_by":   string(testPrincipal),
				"question_at":         testNow,
			})},
		}); err != nil {
			t.Fatalf("seed waiting thread: %v", err)
		}
	}

	t.Run("active nonterminal writer blocks writer reply", func(t *testing.T) {
		f := newFixture(t)
		scope := testScope()
		seedWaitingWithWriter(t, f, scope, "exec-active-writer", engine.ExecutionRunning)

		unit := f.replyUnit(scope, testTask, "exec-reply-writer", 3, 1, 1, f.receipt("thread.reply", "reply-blocked", contentHashA))
		if _, err := f.thread.Reply(ctx, unit); err == nil {
			t.Fatal("Reply succeeded while an active nonterminal writer existed")
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict || !strings.Contains(err.Error(), "exec-active-writer") {
			t.Fatalf("Reply err = %v; want version_conflict naming exec-active-writer", err)
		}
	})

	t.Run("parallel non-writer reply preserves active writer and current pointer", func(t *testing.T) {
		f := newFixture(t)
		scope := testScope()
		seedWaitingWithWriter(t, f, scope, "exec-active-writer", engine.ExecutionRunning)

		unit := f.replyUnit(scope, testTask, "exec-reply-reader", 3, 1, 1, f.receipt("thread.reply", "reply-reader", contentHashB))
		unit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
		if _, err := f.thread.Reply(ctx, unit); err != nil {
			t.Fatalf("parallel non-writer Reply: %v", err)
		}
		got, err := f.thread.Get(ctx, scope, testTask)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.WriterExecutionID != "exec-active-writer" || got.CurrentExecution != "exec-active-writer" {
			t.Fatalf("pointers = (writer=%q, current=%q); want (exec-active-writer, exec-active-writer)", got.WriterExecutionID, got.CurrentExecution)
		}
	})

	t.Run("stale terminal writer pointer is cleared by non-writer reply", func(t *testing.T) {
		f := newFixture(t)
		scope := testScope()
		seedWaitingWithWriter(t, f, scope, "exec-terminal-writer", engine.ExecutionSucceeded)

		unit := f.replyUnit(scope, testTask, "exec-reply-reader-2", 3, 1, 1, f.receipt("thread.reply", "reply-stale-clear", contentHashB))
		unit.Snapshot = nonWriterSnapshot([]byte("kind: Pipeline\nversion: 1\n"))
		if _, err := f.thread.Reply(ctx, unit); err != nil {
			t.Fatalf("non-writer Reply over stale terminal writer: %v", err)
		}
		got, err := f.thread.Get(ctx, scope, testTask)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.WriterExecutionID != "" || got.CurrentExecution != "exec-reply-reader-2" {
			t.Fatalf("pointers = (writer=%q, current=%q); want ('', exec-reply-reader-2)", got.WriterExecutionID, got.CurrentExecution)
		}
	})
}
