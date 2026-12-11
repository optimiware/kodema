package server

import (
	"context"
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
			Values: map[string]any{"name": "Test Tenant", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": now},
		}},
	})
	_, _ = mem.Execute(ctx, tenantScope, store.Unit{
		Writes: []store.Write{{
			Table:  "projects",
			ID:     string(scope.ProjectID),
			Insert: true,
			Values: map[string]any{"name": "Test Project", "version": int64(1), "created_at": now},
		}},
	})
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Insert: true,
			Values: map[string]any{
				"content_version":    int64(1),
				"lifecycle_version":  int64(2),
				"state":              string(state),
				"initiator_id":       "human-1",
				"title":              "Settled task",
				"next_admission_seq": int64(0),
				"plan_revision":      int64(0),
				"last_activity_at":   now,
				"created_at":         now,
			},
		}},
	}); err != nil {
		t.Fatalf("seed task %s: %v", threadID, err)
	}
}

func TestThreadSettler_BroadcastsDecisionKeepsRoomReplayableAndSkipsNewKVArchives(t *testing.T) {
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

	// Verify live subscriber observed the settled decision frame with NO KV archive ref.
	select {
	case evt := <-sub.Events():
		if evt.Kind != thread.StreamEventFrame || evt.Frame == nil ||
			evt.Frame.Author != thread.SystemAuthor ||
			evt.Frame.Kind != thread.KindDecision || evt.Frame.Meta["verdict"] != "settled" ||
			evt.Frame.Meta["state"] != "done" ||
			evt.Frame.Meta[threadSystemEventMetaKey] != threadSystemEventSettled ||
			len(evt.Frame.Refs) != 0 {
			t.Fatalf("settled decision frame = %+v; want system settled decision with no new KV archive ref", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for settled decision frame")
	}

	// Verify settled room remains replayable in JetStream (not purged until settled_at + 30d).
	remaining, err := bus.ReadFrames(ctx, room, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames after settle: %v", err)
	}
	if len(remaining) < 3 {
		t.Fatalf("remaining room frames = %d; want >= 3 (replayable until retention purge)", len(remaining))
	}

	// Verify NO new KV archive refs or synthetic messages were written, and settled_at is stamped.
	taskView, err := taskAdapter.Get(ctx, scope, threadID)
	if err != nil {
		t.Fatalf("taskAdapter.Get: %v", err)
	}
	if len(taskView.ThreadArchiveRefs) != 0 {
		t.Fatalf("task ThreadArchiveRefs = %+v; want empty (no new KV room archives)", taskView.ThreadArchiveRefs)
	}
	if taskView.SettledAt == nil {
		t.Fatal("settled_at was not stamped")
	}

	// Concurrent replicas settling the same thread converge idempotently.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = settler.SettleNow(ctx, scope, threadID, thread.StateDone)
		}()
	}
	wg.Wait()
}

func TestThreadSettler_DoesNotPublishDecisionWhenCASFailsOrThreadReopened(t *testing.T) {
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

	scope := tenancy.Scope{TenantID: "tenant-reopen", ProjectID: "proj-reopen"}
	threadID := id.ThreadID("task-reopened-race")
	room := thread.Room{Scope: scope, ThreadID: threadID}
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now())

	// Simulate a task reader that saw the pre-reopen done row on call 1, while
	// durable Postgres already reopened the thread to open@v3 before the CAS runs.
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Expect: map[string]any{"lifecycle_version": int64(2)},
			Values: map[string]any{
				"state":             string(thread.StateOpen),
				"lifecycle_version": int64(3),
				"settled_at":        nil,
				"settled_reason":    nil,
			},
		}},
	}); err != nil {
		t.Fatalf("reopen thread in store: %v", err)
	}

	staleReader := &sequenceThreadReader{
		first: thread.Thread{
			ID:               threadID,
			Scope:            scope,
			State:            thread.StateDone,
			LifecycleVersion: 2,
		},
		fallback: taskAdapter,
	}
	settler, err := newThreadSettler(threadSettlerConfig{
		Bus:   bus,
		Tasks: staleReader,
		Store: mem,
		KV:    kvBackend,
		Clock: clock,
	})
	if err != nil {
		t.Fatalf("newThreadSettler: %v", err)
	}
	defer func() { _ = settler.Close(ctx) }()

	if err := settler.SettleNow(ctx, scope, threadID, thread.StateDone); err != nil {
		t.Fatalf("SettleNow on concurrently reopened thread: %v", err)
	}
	frames, err := bus.ReadFrames(ctx, room, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 0 {
		t.Fatalf("settler published %d frames after CAS failed on reopened thread: %+v", len(frames), frames)
	}
}

type sequenceThreadReader struct {
	mu       sync.Mutex
	calls    int
	first    thread.Thread
	fallback threadEntityReader
}

func (r *sequenceThreadReader) Get(ctx context.Context, scope tenancy.Scope, id id.ThreadID) (thread.Thread, error) {
	r.mu.Lock()
	r.calls++
	n := r.calls
	r.mu.Unlock()
	if n == 1 {
		return r.first, nil
	}
	return r.fallback.Get(ctx, scope, id)
}

type failingThreadBus struct {
	err error
}

func (b failingThreadBus) PublishFrame(context.Context, thread.Room, thread.Frame) (thread.PublishResult, error) {
	return thread.PublishResult{}, b.err
}
func (b failingThreadBus) PublishLive(context.Context, thread.Room, thread.LiveFrame) error {
	return b.err
}
func (b failingThreadBus) ReadFrames(context.Context, thread.Room, uint64, int) ([]thread.Frame, error) {
	return nil, b.err
}
func (b failingThreadBus) Subscribe(context.Context, thread.Room, thread.SubscribeOptions) (thread.Subscription, error) {
	return nil, b.err
}
func (b failingThreadBus) Purge(context.Context, thread.Room) error {
	return b.err
}
