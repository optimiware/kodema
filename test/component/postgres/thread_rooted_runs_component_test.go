//go:build component

package postgrescomponent

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

// TestMigrations0013And0014UpgradePartialUniquesAndRLSOnPostgreSQL proves the
// real-PostgreSQL guarantees for the thread-rooted runs schema:
//  1. Upgrading an existing 0001..0012 installation with seeded threads,
//     executions, and model_usage applies 0013 and 0014 cleanly, backfills
//     model_usage.thread_id from executions, and is idempotent on re-run.
//  2. Partial unique index turns_running_lane enforces at most one running
//     turn per (tenant_id, project_id, thread_id, service_id) while allowing
//     different services to run concurrently on the same thread.
//  3. Partial unique index threads_open_topic enforces at most one open thread
//     per (tenant_id, project_id, topic_kind, topic_key) while allowing a new
//     thread after settlement (settled_at IS NOT NULL).
//  4. Deleting a turn row preserves its model_usage cost record (no FK cascade).
//  5. Forced RLS isolates turns, thread_deliveries, budget_reservations, and
//     thread_handoffs across projects and tenants.
func TestMigrations0013And0014UpgradePartialUniquesAndRLSOnPostgreSQL(t *testing.T) {
	ctx := context.Background()
	shard := pgtest.Start(t)
	runner := pgtest.NewMigrationRunner(shard)

	// 1. Apply historical 0001..0012 first and seed pre-0013 rows.
	pre, err := runner.Apply(ctx, 12)
	if err != nil {
		t.Fatalf("apply 0001..0012: %v", err)
	}
	if len(pre) != 12 || pre[11].Name != "0012_rename_tasks_to_threads.sql" {
		t.Fatalf("pre migrations = %d ending at %q; want 12 ending at 0012_rename_tasks_to_threads.sql", len(pre), pre[len(pre)-1].Name)
	}

	scopeA := pgtest.Scope("tenant-1", "project-1")
	scopeB := pgtest.Scope("tenant-1", "project-2")
	scopeOther := pgtest.Scope("tenant-2", "project-t2")
	shard.SeedScope(ctx, "tenant-1", "project-1")
	shard.SeedProject(ctx, "tenant-1", "project-2")
	shard.SeedScope(ctx, "tenant-2", "project-t2")

	now := pgtest.FixtureTime
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO threads (id, tenant_id, project_id, content_version, lifecycle_version, state, initiator_id, title, created_at)
		 VALUES ('thr-legacy-1', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Legacy thread', $1)`,
		now); err != nil {
		t.Fatalf("seed pre-0013 thread: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO executions (id, tenant_id, project_id, pipeline_id, thread_id, principal_id, state, version,
		 yaml_sha256, snapshot, token_nonce, token_expires_at, workspace_id, created_at)
		 VALUES ('exec-legacy-1', 'tenant-1', 'project-1', NULL, 'thr-legacy-1', 'exec-p-1', 'succeeded', 1,
		 decode(repeat('aa',32),'hex'), '{}'::jsonb, NULL, NULL, 'ws-legacy-1', $1)`,
		now); err != nil {
		t.Fatalf("seed pre-0013 execution: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO model_usage (id, tenant_id, project_id, principal_id, execution_id, action_id, model, upstream_model,
		 outcome, usage_known, prompt_tokens, completion_tokens, total_tokens, recorded_at, version)
		 VALUES ('usage-legacy-1', 'tenant-1', 'project-1', 'exec-p-1', 'exec-legacy-1', NULL, 'm1', 'up-m1',
		 'succeeded', true, 100, 50, 150, $1, 1)`,
		now); err != nil {
		t.Fatalf("seed pre-0013 model_usage: %v", err)
	}

	// Seed pre-0013 active writer thread, parallel reader-only thread, and pre-0013 done thread
	// to prove migration 0015 safely backfills writer_execution_id and settled_at on upgrade.
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO threads (id, tenant_id, project_id, content_version, lifecycle_version, state, initiator_id, title, created_at)
		 VALUES ('thr-legacy-writer', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Legacy active writer', $1),
		        ('thr-legacy-reader', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Legacy active reader', $1),
		        ('thr-legacy-done', 'tenant-1', 'project-1', 1, 2, 'done', 'principal-1', 'Legacy done thread', $1)`,
		now); err != nil {
		t.Fatalf("seed pre-0013 upgrade threads: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO executions (id, tenant_id, project_id, pipeline_id, thread_id, principal_id, state, version,
		 yaml_sha256, snapshot, token_nonce, token_expires_at, workspace_id, created_at)
		 VALUES ('exec-legacy-writer', 'tenant-1', 'project-1', NULL, 'thr-legacy-writer', 'exec-p-w', 'running', 1,
		         decode(repeat('bb',32),'hex'), '{}'::jsonb, NULL, NULL, 'ws-legacy-w', $1),
		        ('exec-legacy-reader', 'tenant-1', 'project-1', NULL, 'thr-legacy-reader', 'exec-p-r', 'running', 1,
		         decode(repeat('cc',32),'hex'), '{"snapshot":{"writes_work_ref":false}}'::jsonb, NULL, NULL, 'ws-legacy-r', $1)`,
		now); err != nil {
		t.Fatalf("seed pre-0013 upgrade executions: %v", err)
	}

	// 2. Incrementally upgrade through the entire append-only suffix.
	upgraded, err := runner.Apply(ctx, 0)
	if err != nil {
		t.Fatalf("apply incremental 0013..0015: %v", err)
	}
	suffix := storepg.Migrations()[12:]
	if len(upgraded) != len(suffix) ||
		upgraded[0].Name != "0013_turns_and_thread_deliveries.sql" ||
		upgraded[1].Name != "0014_model_usage_turns_budgets_and_handoffs.sql" ||
		upgraded[2].Name != "0015_thread_writer_and_settlement_backfill.sql" {
		t.Fatalf("unexpected migrations after 0012: %+v", upgraded)
	}
	for i, migration := range suffix {
		if upgraded[i].Name != migration.Name {
			t.Fatalf("migration %d: want %s, got %s", i+13, migration.Name, upgraded[i].Name)
		}
	}
	again, err := runner.Apply(ctx, 0)
	if err != nil || len(again) != 0 {
		t.Fatalf("re-run after 0015 = %d (err=%v); want 0", len(again), err)
	}

	// Verify migration 0015 backfills writer_execution_id for active writers (not writes_work_ref:false readers)
	// and settled_at/settled_reason for pre-upgrade terminal threads.
	backfilledWriter, err := pgtest.ScalarString(ctx, shard.Admin(),
		`SELECT COALESCE(writer_execution_id, '') FROM threads WHERE id = 'thr-legacy-writer'`)
	if err != nil || backfilledWriter != "exec-legacy-writer" {
		t.Fatalf("backfilled writer_execution_id = %q (err=%v); want exec-legacy-writer", backfilledWriter, err)
	}
	readerWriterPtr, err := pgtest.ScalarString(ctx, shard.Admin(),
		`SELECT COALESCE(writer_execution_id, '') FROM threads WHERE id = 'thr-legacy-reader'`)
	if err != nil || readerWriterPtr != "" {
		t.Fatalf("non-writer reader thread writer_execution_id = %q (err=%v); want empty", readerWriterPtr, err)
	}
	doneSettledReason, err := pgtest.ScalarString(ctx, shard.Admin(),
		`SELECT COALESCE(settled_reason, '') FROM threads WHERE id = 'thr-legacy-done' AND settled_at IS NOT NULL`)
	if err != nil || doneSettledReason != "done" {
		t.Fatalf("backfilled done thread settled_reason = %q (err=%v); want done", doneSettledReason, err)
	}

	// Verify model_usage.thread_id backfill populated 'thr-legacy-1' from executions.
	backfilledThread, err := pgtest.ScalarString(ctx, shard.Admin(),
		`SELECT COALESCE(thread_id, '') FROM model_usage WHERE id = 'usage-legacy-1'`)
	if err != nil || backfilledThread != "thr-legacy-1" {
		t.Fatalf("backfilled model_usage.thread_id = %q (err=%v); want thr-legacy-1", backfilledThread, err)
	}

	// 3. Seed two services and prove turns_running_lane partial unique index.
	for _, svcID := range []string{"svc-coder", "svc-reviewer"} {
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
			`INSERT INTO services (id, tenant_id, project_id, name, state, roles, capabilities, version, created_at)
			 VALUES ($1, 'tenant-1', 'project-1', $1, 'enabled', '[]'::jsonb, '["agent"]'::jsonb, 1, $2)`,
			svcID, now); err != nil {
			t.Fatalf("seed service %s: %v", svcID, err)
		}
	}
	insertTurn := func(turnID, svcID, state string, seq int64) error {
		_, err := pgtest.ExecSQL(ctx, shard.Admin(),
			`INSERT INTO turns (id, tenant_id, project_id, thread_id, service_id, invoked_by, frame_id,
			 admission_seq, mode, session_policy, prompt, pinned_context, state, version, attempt,
			 deadline, input_confirmed, created_at, updated_at)
			 VALUES ($1, 'tenant-1', 'project-1', 'thr-legacy-1', $2, 'principal-1', $3,
			 $4, 'chat', 'reuse', 'Why did CI fail?', '{}'::jsonb, $5, 1, 1,
			 $6, true, $7, $7)`,
			turnID, svcID, "frm-"+turnID, seq, state, now.Add(30*time.Minute), now)
		return err
	}
	if err := insertTurn("turn-1", "svc-coder", "running", 1); err != nil {
		t.Fatalf("insert running coder turn 1: %v", err)
	}
	// Concurrent running turn for a DIFFERENT service in the same thread MUST succeed.
	if err := insertTurn("turn-2", "svc-reviewer", "running", 2); err != nil {
		t.Fatalf("insert concurrent running reviewer turn: %v", err)
	}
	// Second concurrent running turn for the SAME service in the same thread MUST fail with 23505.
	err = insertTurn("turn-3", "svc-coder", "running", 3)
	pgtest.RequireSQLState(t, err, "23505", "turns_running_lane rejects second running turn in same lane")
	// Queued follow-up for the same service MUST succeed.
	if err := insertTurn("turn-4", "svc-coder", "queued", 4); err != nil {
		t.Fatalf("insert queued coder follow-up: %v", err)
	}

	// 4. Prove model_usage survives turn deletion (no cascading FK on turn_id).
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO model_usage (id, tenant_id, project_id, principal_id, execution_id, action_id, thread_id, turn_id,
		 model, upstream_model, outcome, usage_known, prompt_tokens, completion_tokens, total_tokens, recorded_at, version)
		 VALUES ('usage-turn-1', 'tenant-1', 'project-1', 'svc-coder', NULL, NULL, 'thr-legacy-1', 'turn-1',
		 'm1', 'up-m1', 'succeeded', true, 200, 100, 300, $1, 1)`,
		now); err != nil {
		t.Fatalf("insert turn model_usage: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(), `DELETE FROM turns WHERE id = 'turn-1'`); err != nil {
		t.Fatalf("delete turn-1: %v", err)
	}
	survivingTurnID, err := pgtest.ScalarString(ctx, shard.Admin(),
		`SELECT COALESCE(turn_id, '') FROM model_usage WHERE id = 'usage-turn-1'`)
	if err != nil || survivingTurnID != "turn-1" {
		t.Fatalf("surviving model_usage.turn_id = %q (err=%v); want turn-1", survivingTurnID, err)
	}

	// 5. Prove threads_open_topic partial unique index.
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO threads (id, tenant_id, project_id, content_version, lifecycle_version, state, initiator_id, title, topic_kind, topic_key, created_at)
		 VALUES ('thr-topic-1', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Feature branch', 'git.change', 'repo-1:refs/heads/feat/x', $1)`,
		now); err != nil {
		t.Fatalf("insert open topic thread 1: %v", err)
	}
	_, err = pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO threads (id, tenant_id, project_id, content_version, lifecycle_version, state, initiator_id, title, topic_kind, topic_key, created_at)
		 VALUES ('thr-topic-2', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Duplicate open topic', 'git.change', 'repo-1:refs/heads/feat/x', $1)`,
		now)
	pgtest.RequireSQLState(t, err, "23505", "threads_open_topic rejects duplicate open topic in same project")
	// Settle thr-topic-1 -> opening a new thread for the same topic MUST now succeed!
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`UPDATE threads SET state = 'settled', settled_at = $1, settled_reason = 'merged' WHERE id = 'thr-topic-1'`,
		now); err != nil {
		t.Fatalf("settle thr-topic-1: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO threads (id, tenant_id, project_id, content_version, lifecycle_version, state, initiator_id, title, topic_kind, topic_key, created_at)
		 VALUES ('thr-topic-3', 'tenant-1', 'project-1', 1, 1, 'open', 'principal-1', 'Reused branch after settlement', 'git.change', 'repo-1:refs/heads/feat/x', $1)`,
		now); err != nil {
		t.Fatalf("insert topic thread after settlement: %v", err)
	}

	// 6. Verify forced RLS is enabled and isolates all 4 new tables across scopes.
	for _, table := range []string{
		store.TurnsTable,
		store.ThreadDeliveriesTable,
		store.BudgetReservationsTable,
		store.ThreadHandoffsTable,
	} {
		enabled, forced := rlsFacts(ctx, t, shard, table)
		if !enabled || !forced {
			t.Fatalf("%s RLS enabled=%v forced=%v; want both true", table, enabled, forced)
		}
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO thread_deliveries (id, tenant_id, project_id, thread_id, frame_id, kind, actor_id, content_sha256, admission_order, payload, state, attempts, created_at)
		 VALUES ('del-1', 'tenant-1', 'project-1', 'thr-legacy-1', 'frm-del-1', 'input', 'principal-1', decode(repeat('bb',32),'hex'), 1, '{}'::jsonb, 'pending', 0, $1)`,
		now); err != nil {
		t.Fatalf("seed thread_deliveries: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO budget_reservations (id, tenant_id, project_id, thread_id, turn_id, reserved_tokens, reserved_cost_micros, state, lease_expires_at, created_at, updated_at)
		 VALUES ('res-1', 'tenant-1', 'project-1', 'thr-legacy-1', 'turn-2', 4096, 1000, 'active', $1, $2, $2)`,
		now.Add(5*time.Minute), now); err != nil {
		t.Fatalf("seed budget_reservations: %v", err)
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(),
		`INSERT INTO thread_handoffs (id, tenant_id, project_id, thread_id, state, assignment, question_body, references_json, asked_by, created_at, version)
		 VALUES ('ho-1', 'tenant-1', 'project-1', 'thr-legacy-1', 'open', '{"kind":"role","role":"reviewer"}'::jsonb, 'Check?', '[]'::jsonb, 'principal-1', $1, 1)`,
		now); err != nil {
		t.Fatalf("seed thread_handoffs: %v", err)
	}

	runtime := shard.Runtime(2)
	t.Cleanup(runtime.Close)

	for _, check := range []struct {
		table string
		id    string
	}{
		{"turns", "turn-2"},
		{"thread_deliveries", "del-1"},
		{"budget_reservations", "res-1"},
		{"thread_handoffs", "ho-1"},
	} {
		q := `SELECT count(*)::text FROM ` + check.table + ` WHERE id = $1`
		if got := scopedRow(t, ctx, runtime, scopeA, 1, q, check.id)[0]; got != "1" {
			t.Fatalf("%s in owning scope = %s; want 1", check.table, got)
		}
		if got := scopedRow(t, ctx, runtime, scopeB, 1, q, check.id)[0]; got != "0" {
			t.Fatalf("%s leaked across project scope = %s; want 0", check.table, got)
		}
		if got := scopedRow(t, ctx, runtime, scopeOther, 1, q, check.id)[0]; got != "0" {
			t.Fatalf("%s leaked across tenant scope = %s; want 0", check.table, got)
		}
	}

	// Whole-row golden assertions covering the new tables (turns, thread_deliveries,
	// budget_reservations; thread_handoffs is also asserted in TestRealTaskLifecycleOnPostgreSQL).
	shard.RequireGoldenRow(t, ctx, runtime, scopeA, "turns", map[string]any{"id": "turn-2"}, map[string]any{
		"id": "turn-2", "tenant_id": "tenant-1", "project_id": "project-1",
		"thread_id": "thr-legacy-1", "service_id": "svc-reviewer", "invoked_by": "principal-1",
		"frame_id": "frm-turn-2", "admission_seq": int64(2), "mode": "chat",
		"session_policy": "reuse", "prompt": "Why did CI fail?", "pinned_context": "{}",
		"state": "running", "version": int64(1), "attempt": int64(1),
		"claim_token_hash": pgtest.NullValue, "claimed_at": pgtest.NullValue,
		"lease_expires_at": pgtest.NullValue, "deadline": now.Add(30 * time.Minute),
		"reply_frame_id": pgtest.NullValue, "control_directive": pgtest.NullValue,
		"result": pgtest.NullValue, "failure_code": pgtest.NullValue, "failure_reason": pgtest.NullValue,
		"input_confirmed": true, "created_at": now, "updated_at": now, "completed_at": pgtest.NullValue,
	})
	shard.RequireGoldenRow(t, ctx, runtime, scopeA, "thread_deliveries", map[string]any{"id": "del-1"}, map[string]any{
		"id": "del-1", "tenant_id": "tenant-1", "project_id": "project-1",
		"thread_id": "thr-legacy-1", "frame_id": "frm-del-1", "kind": "input",
		"turn_id": pgtest.NullValue, "actor_id": "principal-1",
		"content_sha256":  []byte{0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb, 0xbb},
		"admission_order": int64(1), "admission_result": pgtest.NullValue,
		"payload": "{}", "state": "pending", "broker_seq": pgtest.NullValue,
		"attempts": int64(0), "last_error": pgtest.NullValue,
		"created_at": now, "delivered_at": pgtest.NullValue,
	})
	shard.RequireGoldenRow(t, ctx, runtime, scopeA, "budget_reservations", map[string]any{"id": "res-1"}, map[string]any{
		"id": "res-1", "tenant_id": "tenant-1", "project_id": "project-1",
		"thread_id": "thr-legacy-1", "execution_id": pgtest.NullValue,
		"action_id": pgtest.NullValue, "turn_id": "turn-2",
		"reserved_tokens": int64(4096), "reserved_cost_micros": int64(1000),
		"state": "active", "lease_expires_at": now.Add(5 * time.Minute),
		"budget_basis": pgtest.NullValue,
		"created_at":   now, "updated_at": now,
	})
}

// TestAtomicBudgetReservationConcurrencyOnPostgreSQL proves two independent
// BudgetTracker replicas sharing real PostgreSQL serialize usage + active holds
// + requested tokens in a single short transaction using pg_advisory_xact_lock,
// admitting at most one concurrent 1,000-token request against a 1,000-token cap.
func TestAtomicBudgetReservationConcurrencyOnPostgreSQL(t *testing.T) {
	ctx := context.Background()
	shard := migratedShard(t)
	scope := pgtest.Scope("tenant-1", "project-1")
	shard.SeedScope(ctx, "tenant-1", "project-1")

	runtimeA := shard.Runtime(4)
	t.Cleanup(runtimeA.Close)
	runtimeB := shard.Runtime(4)
	t.Cleanup(runtimeB.Close)

	storeA := storepg.New(runtimeA)
	storeB := storepg.New(runtimeB)

	now := pgtest.FixtureTime
	var idSeq atomic.Int64
	newTracker := func(s *storepg.Store) *gateway.BudgetTracker {
		t.Helper()
		tracker, err := gateway.NewBudgetTracker(gateway.BudgetConfig{
			DefaultThread: gateway.BudgetLimits{MaxTokens: 1000},
		}, nil, &gateway.StoreBudgetReader{Scanner: s}, nil)
		if err != nil {
			t.Fatalf("NewBudgetTracker: %v", err)
		}
		tracker.SetAtomicReservationStore(s, func() time.Time { return now }, func() (string, error) {
			return fmt.Sprintf("pg-res-%d", idSeq.Add(1)), nil
		})
		return tracker
	}

	trackerA := newTracker(storeA)
	trackerB := newTracker(storeB)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var admitted atomic.Int32
	holds := make([]*gateway.BudgetHold, 2)
	errs := make([]error, 2)

	for i, tr := range []*gateway.BudgetTracker{trackerA, trackerB} {
		wg.Add(1)
		go func(idx int, tracker *gateway.BudgetTracker) {
			defer wg.Done()
			<-start
			hold, err := tracker.Acquire(ctx, gateway.BudgetCheckRequest{
				Scope:           scope,
				ThreadID:        id.ThreadID("thr-pg-budget"),
				TurnID:          fmt.Sprintf("turn-pg-%d", idx),
				EstimatedTokens: 1000,
			})
			holds[idx] = hold
			errs[idx] = err
			if err == nil {
				admitted.Add(1)
			}
		}(i, tr)
	}
	close(start)
	wg.Wait()

	for _, h := range holds {
		if h != nil {
			h.Release()
		}
	}

	if admitted.Load() != 1 {
		t.Fatalf("real PostgreSQL concurrent 1000-token Acquire against 1000 cap: admitted=%d (errs=%v); want exactly 1", admitted.Load(), errs)
	}

	// After releasing the winning hold, a follow-up 1000-token request MUST succeed.
	afterHold, err := trackerA.Acquire(ctx, gateway.BudgetCheckRequest{
		Scope:           scope,
		ThreadID:        id.ThreadID("thr-pg-budget"),
		TurnID:          "turn-pg-after",
		EstimatedTokens: 1000,
	})
	if err != nil {
		t.Fatalf("Acquire after hold released: %v", err)
	}
	afterHold.Reconcile()
}

func TestBudgetFallbackExpiryAndLateUsageOnPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	ctx := t.Context()
	scope := pgtest.Scope("tenant-1", "project-1")
	shard.SeedScope(ctx, "tenant-1", "project-1")
	now := time.Now().UTC()
	replica := func(name string) (*gateway.BudgetTracker, *storepg.Store) {
		db := shard.Runtime(4)
		t.Cleanup(db.Close)
		s := storepg.New(db)
		tr, err := gateway.NewBudgetTracker(gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1500}}, nil, &gateway.StoreBudgetReader{Scanner: s}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tr.SetAtomicReservationStore(s, func() time.Time { return now }, func() (string, error) { return name, nil })
		return tr, s
	}
	a, db := replica("call-a")
	b, other := replica("call-b")
	req := gateway.BudgetCheckRequest{Scope: scope, PrincipalID: "agent", ThreadID: "thread", TurnID: "turn", Model: "m", UpstreamModel: "m"}
	h, err := a.Acquire(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Renew(ctx, db); err != nil {
		t.Fatal(err)
	}
	blocked := func() {
		if _, err := b.Acquire(ctx, req); err == nil {
			t.Fatal("oversubscribed hold")
		} else if class, _ := fault.ClassOf(err); class != fault.BudgetExceeded {
			t.Fatal(err)
		}
	}
	blocked()
	now = now.Add(2 * gateway.DefaultBudgetReservationLease)
	blocked()
	charge, err := db.Read(ctx, scope, store.ModelUsageTable, "call-a")
	if err != nil || charge.Values["outcome"] != "uncertain" || charge.Values["usage_known"] != false {
		t.Fatalf("expired call lacks honest attribution: %+v %v", charge, err)
	}
	if err := h.Settle(ctx, db, gateway.UsageRecord{Scope: scope, PrincipalID: "agent", TurnID: "turn", Model: "m", UpstreamModel: "m", Outcome: gateway.UsageUncertain, At: now}); err != nil {
		t.Fatal(err)
	}
	blocked()
	for range 2 {
		if err := gateway.ReconcileBudgetUsage(ctx, other, scope, "call-a", api.ChatUsage{PromptTokens: 476, TotalTokens: 476}); err != nil {
			t.Fatal(err)
		}
	}
	fit, err := b.Acquire(ctx, req)
	if err != nil {
		t.Fatalf("476 + 1024 must fit once: %v", err)
	}
	fit.Release()
}
