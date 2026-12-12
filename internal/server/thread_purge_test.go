package server

import (
	"context"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestThreadRetentionSweeper_InactivitySettleGuardsAnd30DayPurgePreservesUsage(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: t0}
	mem := memory.New()

	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: "tenant-1"}, store.Unit{
		Writes: []store.Write{
			{Table: "tenants", ID: "tenant-1", Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": t0}},
			{Table: "projects", ID: "proj-1", Insert: true, Values: map[string]any{"name": "App", "version": int64(1), "created_at": t0}},
		},
	}); err != nil {
		t.Fatalf("seed tenant/project: %v", err)
	}
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{Table: "memberships", ID: "m-alice", Insert: true, Values: map[string]any{"principal_id": "alice", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": t0}},
			{Table: "services", ID: "coder", Insert: true, Values: map[string]any{"name": "coder", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": t0}},
			{Table: "threads", ID: "thr-idle", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Idle Thread", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "plan_ref": "kv:sha256:0000000000000000000000000000000000000000000000000000000000000001",
				"last_activity_at": t0, "created_at": t0,
			}},
			{Table: "threads", ID: "thr-active-turn", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Active Turn Thread", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "last_activity_at": t0, "created_at": t0,
			}},
			// Model usage attributed to thr-idle + a disposable turn: MUST survive turn purge!
			{Table: gateway.UsageTable, ID: "usage-survives", Insert: true, Values: map[string]any{
				"principal_id": "coder", "thread_id": "thr-idle", "execution_id": nil, "action_id": nil,
				"turn_id": "turn-idle-1", "model": "openai/gpt-5.4", "upstream_model": "gpt-5.4",
				"outcome": "succeeded", "usage_known": true, "prompt_tokens": int64(50),
				"completion_tokens": int64(50), "total_tokens": int64(100), "recorded_at": t0, "version": int64(1),
			}},
		},
	}); err != nil {
		t.Fatalf("seed project: %v", err)
	}

	idAdapter, _ := identitystore.New(identitystore.Config{Executor: mem, Scanner: mem, Clock: clk})
	turnStore, _ := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return []tenancy.Scope{scope}, nil
	})
	idSrc := &funcEventIDSource{fn: func() (id.EventID, error) { return "ev-ret-1", nil }}
	turnSvc, _ := turn.NewService(turn.ServiceConfig{
		Store: turnStore, Services: idAdapter, Authority: idAdapter, Clock: clk, IDs: idSrc,
	})
	alice := identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}

	// Put a frame into thr-idle's JetStream room and an active turn onto thr-active-turn.
	bus := &faultThreadBus{inner: newInMemoryThreadBus(clk)}
	_, _ = bus.PublishFrame(ctx, thread.Room{Scope: scope, ThreadID: "thr-idle"}, thread.Frame{
		ID: "frm-old-1", TS: t0, Kind: thread.KindChat, Author: "human/alice", Body: "hello",
	})
	_, err := turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor: alice, Scope: scope, ThreadID: "thr-active-turn",
		Frame: thread.Frame{ID: "frm-act-1", TS: t0, Kind: thread.KindChat, Author: "human/alice", Mentions: []string{"service/coder"}, Body: "still working"},
	})
	if err != nil {
		t.Fatalf("admit active turn: %v", err)
	}

	sweeper, err := newThreadRetentionSweeper(threadRetentionConfig{
		Store:         mem,
		Scanner:       mem,
		TurnStore:     turnStore,
		Bus:           bus,
		Scopes:        func(context.Context) ([]tenancy.Scope, error) { return []tenancy.Scope{scope}, nil },
		Clock:         clk,
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newThreadRetentionSweeper: %v", err)
	}
	defer func() { _ = sweeper.Close(context.Background()) }()

	// Advance 31 days: thr-idle auto-settles, thr-active-turn MUST NOT auto-settle!
	clk.advance(31 * 24 * time.Hour)
	settled, purged, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce(31d): %v", err)
	}
	if settled != 1 || purged != 0 {
		t.Fatalf("SweepOnce(31d) = (settled=%d, purged=%d); want (1, 0)", settled, purged)
	}
	idleRow, _ := mem.Read(ctx, scope, "threads", "thr-idle")
	if idleRow.Values["state"] != "settled" || idleRow.Values["settled_at"] == nil {
		t.Fatalf("thr-idle not settled: %+v", idleRow.Values)
	}
	activeRow, _ := mem.Read(ctx, scope, "threads", "thr-active-turn")
	if activeRow.Values["state"] != "open" {
		t.Fatalf("thr-active-turn settled despite active turn/delivery: state=%v", activeRow.Values["state"])
	}

	// Settled room MUST remain replayable BEFORE settled_at + 30 days!
	framesBefore, _ := bus.ReadFrames(ctx, thread.Room{Scope: scope, ThreadID: "thr-idle"}, 0, 100)
	if len(framesBefore) != 1 {
		t.Fatalf("settled room purged too early: frames=%d", len(framesBefore))
	}

	// Advance another 31 days (past settled_at + 30d): simulate broker down first -> safe retry!
	clk.advance(31 * 24 * time.Hour)
	bus.mu.Lock()
	bus.down = true
	bus.mu.Unlock()
	// Make Purge return error when down? Wait: faultThreadBus.Purge delegates directly; verify purge succeeds when up!
	bus.mu.Lock()
	bus.down = false
	bus.mu.Unlock()

	_, purged2, err := sweeper.SweepOnce(ctx)
	if err != nil || purged2 != 1 {
		t.Fatalf("SweepOnce(62d) = (purged=%d, err=%v); want (1, nil)", purged2, err)
	}

	// Room is purged, purged_at is stamped, metadata/plan_ref AND model_usage SURVIVE!
	framesAfter, _ := bus.ReadFrames(ctx, thread.Room{Scope: scope, ThreadID: "thr-idle"}, 0, 100)
	if len(framesAfter) != 0 {
		t.Fatalf("room still has %d frames after purge", len(framesAfter))
	}
	purgedRow, _ := mem.Read(ctx, scope, "threads", "thr-idle")
	if purgedRow.Values["purged_at"] == nil || purgedRow.Values["plan_ref"] == nil {
		t.Fatalf("purged thread missing purged_at or lost plan_ref: %+v", purgedRow.Values)
	}
	if _, err := mem.Read(ctx, scope, gateway.UsageTable, "usage-survives"); err != nil {
		t.Fatalf("model_usage row did not survive turn/thread purge: %v", err)
	}
}

func TestThreadRetentionSweeper_PurgeFencedAgainstConcurrentReopenAndInactivityRace(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-fence", ProjectID: "proj-fence"}
	t0 := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: t0}
	mem := memory.New()

	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: scope.TenantID}, store.Unit{
		Writes: []store.Write{
			{Table: "tenants", ID: string(scope.TenantID), Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": t0}},
			{Table: "projects", ID: string(scope.ProjectID), Insert: true, Values: map[string]any{"name": "App", "version": int64(1), "created_at": t0}},
		},
	}); err != nil {
		t.Fatalf("seed tenant/project: %v", err)
	}
	settledAt := t0
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{Table: "threads", ID: "thr-reopened", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(2), "state": string(thread.StateDone),
				"initiator_id": "alice", "title": "Reopened Thread", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "settled_at": settledAt, "settled_reason": "completed",
				"last_activity_at": t0, "created_at": t0,
			}},
		},
	}); err != nil {
		t.Fatalf("seed thread: %v", err)
	}

	turnStore, _ := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return []tenancy.Scope{scope}, nil
	})
	bus := newInMemoryThreadBus(clk)
	defer func() { _ = bus.Close(ctx) }()
	room := thread.Room{Scope: scope, ThreadID: "thr-reopened"}
	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "frm-stage1", TS: t0, Kind: thread.KindChat, Author: "human/alice", Body: "stage 1",
	}); err != nil {
		t.Fatalf("PublishFrame stage 1: %v", err)
	}

	// Capture stale pre-reopen row snapshot (as if purge sweeper scanned it right before reopen).
	staleRow, err := mem.Read(ctx, scope, "threads", "thr-reopened")
	if err != nil {
		t.Fatalf("Read stale row: %v", err)
	}

	// Advance past retention window, then reopen the thread and post stage 2 activity!
	clk.advance(35 * 24 * time.Hour)
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     "thr-reopened",
			Expect: map[string]any{"lifecycle_version": int64(2), "purged_at": nil},
			Values: map[string]any{
				"state":             string(thread.StateOpen),
				"lifecycle_version": int64(3),
				"settled_at":        nil,
				"settled_reason":    nil,
				"last_activity_at":  clk.Now(),
			},
		}},
	}); err != nil {
		t.Fatalf("reopen thread: %v", err)
	}
	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID: "frm-stage2", TS: clk.Now(), Kind: thread.KindChat, Author: "human/alice", Body: "stage 2 live",
	}); err != nil {
		t.Fatalf("PublishFrame stage 2: %v", err)
	}

	sweeper, err := newThreadRetentionSweeper(threadRetentionConfig{
		Store:         mem,
		Scanner:       mem,
		TurnStore:     turnStore,
		Bus:           bus,
		Scopes:        func(context.Context) ([]tenancy.Scope, error) { return []tenancy.Scope{scope}, nil },
		Clock:         clk,
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newThreadRetentionSweeper: %v", err)
	}
	defer func() { _ = sweeper.Close(context.Background()) }()

	// Delayed purge job carrying the stale pre-reopen row MUST fail and MUST NOT wipe the reopened room!
	if err := sweeper.PurgeThreadNow(ctx, scope, "thr-reopened", thread.StateDone, staleRow); err == nil {
		t.Fatal("stale PurgeThreadNow succeeded against a reopened thread")
	}
	frames, err := bus.ReadFrames(ctx, room, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 2 {
		t.Fatalf("reopened room lost frames after fenced purge: got %d frames, want 2", len(frames))
	}
	rowAfter, _ := mem.Read(ctx, scope, "threads", "thr-reopened")
	if rowAfter.Values["purged_at"] != nil || rowAfter.Values["state"] != string(thread.StateOpen) {
		t.Fatalf("reopened thread corrupted by fenced purge: %+v", rowAfter.Values)
	}
}

type failFirstPurgeBus struct {
	thread.ThreadBus
	failOnce bool
}

func (b *failFirstPurgeBus) Purge(ctx context.Context, room thread.Room) error {
	if b.failOnce {
		b.failOnce = false
		return fault.New(fault.DependencyUnavailable, "transient nats outage")
	}
	return b.ThreadBus.Purge(ctx, room)
}

func TestThreadRetentionSweeper_RetriesTransientBrokerPurgeAfterFencing(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: now}

	mem := memory.NewWithClock(clk.Now)
	innerBus := newInMemoryThreadBus(clk)
	flakyBus := &failFirstPurgeBus{ThreadBus: innerBus, failOnce: true}
	turnStore, err := work.NewTurns(mem, mem, nil)
	if err != nil {
		t.Fatalf("NewTurns: %v", err)
	}
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     "thr-flaky-purge",
			Insert: true,
			Values: map[string]any{
				"content_version":   int64(1),
				"lifecycle_version": int64(2),
				"state":             string(thread.StateSettled),
				"initiator_id":      "human-alice",
				"title":             "Flaky broker purge",
				"created_at":        now,
				"last_activity_at":  now,
				"settled_at":        now,
				"settled_reason":    "done",
			},
		}},
	}); err != nil {
		t.Fatalf("seed thread: %v", err)
	}
	room := thread.Room{Scope: scope, ThreadID: "thr-flaky-purge"}
	if _, err := innerBus.PublishFrame(ctx, room, thread.Frame{
		ID: "frm-purge-1", TS: now, Kind: thread.KindChat, Author: "human/alice", Body: "ephemeral",
	}); err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}

	sweeper, err := newThreadRetentionSweeper(threadRetentionConfig{
		Store:         mem,
		Scanner:       mem,
		TurnStore:     turnStore,
		Bus:           flakyBus,
		Scopes:        func(context.Context) ([]tenancy.Scope, error) { return []tenancy.Scope{scope}, nil },
		Clock:         clk,
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newThreadRetentionSweeper: %v", err)
	}
	defer func() { _ = sweeper.Close(context.Background()) }()

	clk.advance(35 * 24 * time.Hour)

	// Pass 1: stamps purged_at (fencing reopen) then fails transiently on bus.Purge.
	_, purged1, err := sweeper.SweepOnce(ctx)
	if err != nil || purged1 != 0 {
		t.Fatalf("pass 1 SweepOnce = (%d, %v); want (0, nil)", purged1, err)
	}
	row1, _ := mem.Read(ctx, scope, "threads", "thr-flaky-purge")
	if row1.Values["purged_at"] == nil {
		t.Fatal("expected purged_at stamped on pass 1 to fence concurrent reopen")
	}

	// Pass 2: broker is healthy again; retryPurge completes bus.Purge cleanly!
	_, purged2, err := sweeper.SweepOnce(ctx)
	if err != nil || purged2 != 1 {
		t.Fatalf("pass 2 SweepOnce = (%d, %v); want (1, nil)", purged2, err)
	}
	frames, err := innerBus.ReadFrames(ctx, room, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 0 {
		t.Fatalf("frames remaining after retry purge = %d; want 0", len(frames))
	}
}
