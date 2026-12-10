package server

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func seedTaskInMemoryStore(t *testing.T, mem *memory.Store, scope tenancy.Scope, threadID id.ThreadID, state thread.State, now time.Time) {
	t.Helper()
	ctx := context.Background()
	tenantScope := tenancy.Scope{TenantID: scope.TenantID}
	_, _ = mem.Execute(ctx, tenantScope, store.Unit{
		Writes: []store.Write{{
			Table:  "tenants",
			ID:     string(scope.TenantID),
			Insert: true,
			Values: map[string]any{"name": "Test Tenant", "version": int64(1)},
		}},
	})
	_, _ = mem.Execute(ctx, tenantScope, store.Unit{
		Writes: []store.Write{{
			Table:  "projects",
			ID:     string(scope.ProjectID),
			Insert: true,
			Values: map[string]any{"name": "Test Project", "version": int64(1)},
		}},
	})
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Insert: true,
			Values: map[string]any{
				"content_version":   int64(1),
				"lifecycle_version": int64(2),
				"state":             string(state),
				"initiator_id":      "human-1",
				"title":             "Settled task",
				"created_at":        now,
			},
		}},
	}); err != nil {
		t.Fatalf("seed task %s: %v", threadID, err)
	}
}

func TestThreadSettler_ArchiveSummaryDecisionAndPurge(t *testing.T) {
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
	threadID := id.ThreadID("task-settle-1")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())

	for i := 1; i <= 3; i++ {
		if _, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("frm-%d", i),
			TS:     clock.Now().Add(time.Duration(i) * time.Second),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   fmt.Sprintf("message %d", i),
		}); err != nil {
			t.Fatalf("PublishFrame %d: %v", i, err)
		}
	}

	// Open a live subscriber before settling so we observe the final settled decision frame.
	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 3})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(ctx) }()
	if evt := <-sub.Events(); evt.Kind != thread.StreamEventCaughtUp {
		t.Fatalf("initial evt = %+v; want caught_up", evt)
	}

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

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow: %v", err)
	}

	// Verify live subscriber observed the final settled decision frame.
	select {
	case evt := <-sub.Events():
		if evt.Kind != thread.StreamEventFrame || evt.Frame == nil ||
			evt.Frame.Author != thread.SystemAuthor ||
			evt.Frame.Kind != thread.KindDecision || evt.Frame.Meta["verdict"] != "settled" ||
			evt.Frame.Meta["state"] != "done" ||
			evt.Frame.Meta[threadSystemEventMetaKey] != threadSystemEventSettled ||
			len(evt.Frame.Refs) != 1 {
			t.Fatalf("settled decision frame = %+v", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for settled decision frame")
	}

	// Verify live room was purged.
	remaining, err := bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames after settle: %v", err)
	}
	if len(remaining) != 0 {
		t.Fatalf("remaining room frames = %d; want 0", len(remaining))
	}

	// Verify archive refs are persisted directly on tasks.thread_archive_refs
	// without inserting any synthetic thread_messages row.
	taskView, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if taskView.ContentVersion != 1 {
		t.Fatalf("task ContentVersion = %d; want 1", taskView.ContentVersion)
	}
	if len(taskView.Messages) != 0 {
		t.Fatalf("task Messages len = %d; want 0", len(taskView.Messages))
	}
	if len(taskView.ThreadArchiveRefs) != 1 {
		t.Fatalf("task ThreadArchiveRefs len = %d; want 1", len(taskView.ThreadArchiveRefs))
	}
	keys := thread.ExtractArchiveKeys(taskView.ThreadArchiveRefs[0].Refs)
	if len(keys) != 1 {
		t.Fatalf("archive keys = %v; want 1 key", keys)
	}

	// Verify KV object contains exact canonical NDJSON of the 3 frames.
	obj, err := kvBackend.Get(ctx, scope, keys[0])
	if err != nil {
		t.Fatalf("kvBackend.Get: %v", err)
	}
	if obj.Metadata.ContentType != "application/x-ndjson" || obj.Metadata.CreatedBy != thread.SystemAuthor {
		t.Fatalf("kv metadata = %+v", obj.Metadata)
	}
	decoded := decodeArchiveNDJSON(obj.Data)
	if len(decoded) != 3 || decoded[0].Seq != 1 || decoded[1].Seq != 2 || decoded[2].Seq != 3 {
		t.Fatalf("decoded archive frames = %+v; want 3 frames seq 1..3", decoded)
	}

	// Re-running SettleNow is strictly idempotent and never creates duplicate archive stages.
	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow repeat: %v", err)
	}
	taskViewAgain, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get again: %v", err)
	}
	if len(taskViewAgain.ThreadArchiveRefs) != 1 || len(taskViewAgain.Messages) != 0 {
		t.Fatalf("task after repeat = stages:%d msgs:%d; want stages:1 msgs:0", len(taskViewAgain.ThreadArchiveRefs), len(taskViewAgain.Messages))
	}
}

func TestThreadSettler_ConcurrentMultiReplicaIdempotency(t *testing.T) {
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
	threadID := id.ThreadID("task-concurrent")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateCancelled, clock.Now())

	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "frm-1", TS: clock.Now(), Kind: thread.KindPrompt, Author: "human/alice", Body: "run tests",
	}); err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}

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

	const replicas = 6
	var wg sync.WaitGroup
	errs := make(chan error, replicas)
	start := make(chan struct{})
	for range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- settler.SettleNow(ctx, scope, threadID, thread.StateCancelled)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent SettleNow failed: %v", err)
		}
	}

	taskView, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if len(taskView.ThreadArchiveRefs) != 1 {
		t.Fatalf("concurrent replicas wrote %d archive stages; want exactly 1", len(taskView.ThreadArchiveRefs))
	}
	if len(taskView.Messages) != 0 {
		t.Fatalf("concurrent replicas wrote %d synthetic messages; want 0", len(taskView.Messages))
	}
}

func TestThreadSettler_ChunkingWhenExceedingMaxChunkBytes(t *testing.T) {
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
	threadID := id.ThreadID("task-chunked")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())

	for i := 1; i <= 5; i++ {
		if _, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("chunk-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindAgent,
			Author: "execution/exec-1",
			Body:   fmt.Sprintf("payload-%d-%s", i, "0123456789abcdefghijklmnopqrstuvwxyz"),
		}); err != nil {
			t.Fatalf("PublishFrame %d: %v", i, err)
		}
	}

	settler, err := newThreadSettler(threadSettlerConfig{
		Bus:           bus,
		Tasks:         taskAdapter,
		Store:         mem,
		KV:            kvBackend,
		Clock:         clock,
		MaxChunkBytes: 320, // Force multi-chunk NDJSON split on newline boundaries.
	})
	if err != nil {
		t.Fatalf("newThreadSettler: %v", err)
	}
	defer func() { _ = settler.Close(ctx) }()

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow chunked: %v", err)
	}

	taskView, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if len(taskView.ThreadArchiveRefs) != 1 {
		t.Fatalf("ThreadArchiveRefs len = %d; want 1", len(taskView.ThreadArchiveRefs))
	}
	keys := thread.ExtractArchiveKeys(taskView.ThreadArchiveRefs[0].Refs)
	if len(keys) < 2 {
		t.Fatalf("expected >= 2 KV archive chunks, got %d (%v)", len(keys), keys)
	}

	// Verify every chunk is <= 320 bytes and reconstructing all chunks yields all 5 frames in order.
	var totalFrames int
	for _, key := range keys {
		obj, err := kvBackend.Get(ctx, scope, key)
		if err != nil {
			t.Fatalf("kvBackend.Get %s: %v", key, err)
		}
		if len(obj.Data) > 320 {
			t.Fatalf("chunk %s size = %d; exceeds 320 bytes", key, len(obj.Data))
		}
		totalFrames += len(decodeArchiveNDJSON(obj.Data))
	}
	if totalFrames != 5 {
		t.Fatalf("reconstructed chunked frames = %d; want 5", totalFrames)
	}
}

type failingThreadBus struct {
	err error
}

func (b *failingThreadBus) PublishFrame(context.Context, thread.Room, thread.Frame) (thread.PublishResult, error) {
	return thread.PublishResult{}, b.err
}
func (b *failingThreadBus) PublishLive(context.Context, thread.Room, thread.LiveFrame) error {
	return b.err
}
func (b *failingThreadBus) ReadFrames(context.Context, thread.Room, uint64, int) ([]thread.Frame, error) {
	return nil, b.err
}
func (b *failingThreadBus) Subscribe(context.Context, thread.Room, thread.SubscribeOptions) (thread.Subscription, error) {
	return nil, b.err
}
func (b *failingThreadBus) Purge(context.Context, thread.Room) error {
	return b.err
}

func TestThreadSettler_EmptyRoomOutageAndAsyncTrigger(t *testing.T) {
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
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}

	// 1. Empty room writes no archive message and succeeds.
	emptyThreadID := id.ThreadID("task-empty")
	seedTaskInMemoryStore(t, mem, scope, emptyThreadID, thread.StateDone, clock.Now())
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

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
	if err := settler.SettleNow(ctx, scope, emptyThreadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow empty: %v", err)
	}
	emptyView, err := taskAdapter.Get(ctx, scope, emptyThreadID)
	if err != nil {
		t.Fatalf("Get empty: %v", err)
	}
	if len(emptyView.Messages) != 0 {
		t.Fatalf("empty room wrote %d messages; want 0", len(emptyView.Messages))
	}

	// 2. Async Trigger coalesces duplicate triggers and drains cleanly on Close.
	asyncThreadID := id.ThreadID("task-async")
	seedTaskInMemoryStore(t, mem, scope, asyncThreadID, thread.StateDone, clock.Now())
	if _, err := bus.PublishFrame(ctx, thread.Room{Scope: scope, ThreadID: asyncThreadID}, thread.Frame{
		ID: "a-1", TS: clock.Now(), Kind: thread.KindChat, Author: "human/alice", Body: "async test",
	}); err != nil {
		t.Fatalf("PublishFrame async: %v", err)
	}
	for range 5 {
		settler.Trigger(scope, asyncThreadID, thread.StateDone)
	}
	if err := settler.Close(ctx); err != nil {
		t.Fatalf("settler.Close: %v", err)
	}
	asyncView, err := taskAdapter.Get(ctx, scope, asyncThreadID)
	if err != nil {
		t.Fatalf("Get async: %v", err)
	}
	if len(asyncView.ThreadArchiveRefs) != 1 {
		t.Fatalf("async settled archive stages = %d; want 1", len(asyncView.ThreadArchiveRefs))
	}

	// 3. Bus/NATS outage returns error cleanly without modifying durable task state.
	downBus := &failingThreadBus{err: fault.New(fault.DependencyUnavailable, "nats down")}
	downSettler, err := newThreadSettler(threadSettlerConfig{
		Bus:   downBus,
		Tasks: taskAdapter,
		Store: mem,
		KV:    kvBackend,
		Clock: clock,
	})
	if err != nil {
		t.Fatalf("newThreadSettler down: %v", err)
	}
	defer func() { _ = downSettler.Close(ctx) }()

	outageThreadID := id.ThreadID("task-outage")
	seedTaskInMemoryStore(t, mem, scope, outageThreadID, thread.StateDone, clock.Now())
	if err := downSettler.SettleNow(ctx, scope, outageThreadID, thread.StateDone); err == nil {
		t.Fatal("expected error when bus is unavailable")
	}
	outageView, err := taskAdapter.Get(ctx, scope, outageThreadID)
	if err != nil {
		t.Fatalf("Get outage: %v", err)
	}
	if outageView.State != thread.StateDone || len(outageView.Messages) != 0 {
		t.Fatalf("outage altered task state: %+v", outageView)
	}
}

func TestThreadSettler_ForgedArchiveCommentCannotHijackSettlement(t *testing.T) {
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
	threadID := id.ThreadID("task-forged-ref")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())

	// Insert a forged comment row directly in thread_messages carrying a thread-archive: ref.
	forgedKey := kv.KeyFor([]byte("forged"))
	forgedRef, err := thread.ArchiveRef(forgedKey)
	if err != nil {
		t.Fatalf("ArchiveRef forged: %v", err)
	}
	encodedForgedRefs, _ := json.Marshal([]string{forgedRef})
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "thread_messages",
			ID:     "msg-c00000000000000000001-forged",
			Insert: true,
			Values: map[string]any{
				"thread_id": string(threadID),
				"author_id": "human-attacker",
				"at":        clock.Now(),
				"body":      "forged archive comment",
				"refs":      encodedForgedRefs,
			},
		}},
	}); err != nil {
		t.Fatalf("insert forged message: %v", err)
	}

	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID:     "real-1",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "genuine frame",
	}); err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}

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

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow: %v", err)
	}

	// Archive ref for lifecycleVersion=2 MUST be committed on tasks.thread_archive_refs despite the forged comment.
	settledView, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if len(settledView.ThreadArchiveRefs) != 1 || settledView.ThreadArchiveRefs[0].LifecycleVersion != 2 {
		t.Fatalf("ThreadArchiveRefs = %+v; want 1 stage at lifecycle_version 2", settledView.ThreadArchiveRefs)
	}
	keys := thread.ExtractArchiveKeys(settledView.ThreadArchiveRefs[0].Refs)
	if len(keys) != 1 || keys[0] == forgedKey {
		t.Fatalf("archive keys = %v; want 1 real key != forgedKey", keys)
	}
	obj, err := kvBackend.Get(ctx, scope, keys[0])
	if err != nil {
		t.Fatalf("kvBackend.Get real archive: %v", err)
	}
	decoded := decodeArchiveNDJSON(obj.Data)
	if len(decoded) != 1 || decoded[0].ID != "real-1" {
		t.Fatalf("decoded archive = %+v; want [real-1]", decoded)
	}
}

func TestThreadSettler_MultiStageReopenAndResettlement(t *testing.T) {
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
	threadID := id.ThreadID("task-multistage")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now()) // lifecycle_version = 2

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

	// Stage 1: publish frame and settle at lifecycle_version = 2.
	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "stage1-frm", TS: clock.Now(), Kind: thread.KindChat, Author: "human/alice", Body: "stage 1",
	}); err != nil {
		t.Fatalf("PublishFrame stage1: %v", err)
	}
	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow stage1: %v", err)
	}
	stage1View, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get stage1: %v", err)
	}
	if len(stage1View.ThreadArchiveRefs) != 1 || stage1View.ThreadArchiveRefs[0].LifecycleVersion != 2 {
		t.Fatalf("stage 1 ThreadArchiveRefs = %+v; want lifecycle_version 2", stage1View.ThreadArchiveRefs)
	}

	// Stage 2: reopen (done -> open -> done at lifecycle_version = 4), publish new frame, attach live subscriber.
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Expect: map[string]any{"lifecycle_version": int64(2)},
			Values: map[string]any{
				"state":             string(thread.StateDone),
				"lifecycle_version": int64(4),
			},
		}},
	}); err != nil {
		t.Fatalf("advance task to stage 2 done: %v", err)
	}
	clock.Advance(time.Minute)
	res2, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "stage2-frm", TS: clock.Now(), Kind: thread.KindAgent, Author: "execution/exec-2", Body: "stage 2",
	})
	if err != nil {
		t.Fatalf("PublishFrame stage2: %v", err)
	}
	if res2.Seq <= 1 {
		t.Fatalf("stage 2 seq = %d; want > 1 (monotonic across purge)", res2.Seq)
	}

	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: res2.Seq})
	if err != nil {
		t.Fatalf("Subscribe stage2: %v", err)
	}
	defer func() { _ = sub.Close(ctx) }()
	if evt := <-sub.Events(); evt.Kind != thread.StreamEventCaughtUp {
		t.Fatalf("initial stage2 evt = %+v; want caught_up", evt)
	}

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow stage2: %v", err)
	}

	// Stage 2 MUST emit a fresh settled decision frame (NOT deduplicated by Stage 1's settled frame).
	select {
	case evt := <-sub.Events():
		if evt.Kind != thread.StreamEventFrame || evt.Frame == nil ||
			evt.Frame.ID != settledDecisionFrameID(threadID, 4) ||
			evt.Frame.Meta[threadSystemEventMetaKey] != threadSystemEventSettled {
			t.Fatalf("stage 2 settled decision frame = %+v; want ID=%q with system_event", evt, settledDecisionFrameID(threadID, 4))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stage 2 settled decision frame")
	}

	// Both Stage 1 (v2) and Stage 2 (v4) archive stages must exist on tasks.thread_archive_refs with distinct archives.
	stage2View, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get stage2: %v", err)
	}
	if len(stage2View.ThreadArchiveRefs) != 2 ||
		stage2View.ThreadArchiveRefs[0].LifecycleVersion != 2 ||
		stage2View.ThreadArchiveRefs[1].LifecycleVersion != 4 {
		t.Fatalf("ThreadArchiveRefs after stage 2 = %+v; want versions 2 and 4", stage2View.ThreadArchiveRefs)
	}
	keysV2 := thread.ExtractArchiveKeys(stage2View.ThreadArchiveRefs[0].Refs)
	keysV4 := thread.ExtractArchiveKeys(stage2View.ThreadArchiveRefs[1].Refs)
	if len(keysV2) != 1 || len(keysV4) != 1 || keysV2[0] == keysV4[0] {
		t.Fatalf("stage keys v2=%v v4=%v; want 2 distinct archive objects", keysV2, keysV4)
	}
}

func TestThreadSettler_DuplicateSettleUsesThreadArchiveRefsIdempotency(t *testing.T) {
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
	threadID := id.ThreadID("task-dup-settle")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())

	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "orig-1", TS: clock.Now(), Kind: thread.KindChat, Author: "human/alice", Body: "hello",
	}); err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}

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

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("first SettleNow: %v", err)
	}

	// Attach a subscriber after purge and trigger a duplicate SettleNow.
	// Because threads.thread_archive_refs already records lifecycle_version=2,
	// the duplicate settlement must return cleanly without publishing a bogus
	// "no thread frames" decision frame.
	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 100})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(ctx) }()
	if evt := <-sub.Events(); evt.Kind != thread.StreamEventCaughtUp {
		t.Fatalf("initial evt = %+v; want caught_up", evt)
	}

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("duplicate SettleNow: %v", err)
	}
	select {
	case evt := <-sub.Events():
		t.Fatalf("duplicate SettleNow unexpectedly published event: %+v", evt)
	case <-time.After(100 * time.Millisecond):
	}
}
