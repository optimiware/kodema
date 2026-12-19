//go:build component

package postgrescomponent

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/test/support/continuity"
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
		t.Fatalf("apply incremental migrations after 0012: %v", err)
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
		t.Fatalf("re-run after upgrade = %d (err=%v); want 0", len(again), err)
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

func TestCodingContinuityPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	pgtest.RequireNonOwnerSession(t, t.Context(), runtime, "kodema_runtime")
	continuity.Run(t, storepg.New(runtime))
}

func TestCodingDefaultsPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	pgtest.RequireNonOwnerSession(t, t.Context(), runtime, "kodema_runtime")
	continuity.RunDefaults(t, storepg.New(runtime))
}

func TestThreadRunIntentPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	pgtest.RequireNonOwnerSession(t, t.Context(), runtime, "kodema_runtime")
	continuity.RunIntent(t, storepg.New(runtime))
}

// An ordinary writer holds membership before its receipt FK asks for KEY
// SHARE on the project. A defaults write or a first Build must be able to
// wait for membership without blocking that FK and forming a deadlock.
func TestCodingDefaultsMembershipRacePostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	ctx := t.Context()
	pgtest.RequireNonOwnerSession(t, ctx, runtime, "kodema_runtime")
	db := storepg.New(runtime)
	for _, name := range []string{"defaults", "sole", "named"} {
		t.Run(name, func(t *testing.T) {
			scope := pgtest.Scope("tenant-"+name, "shop-"+name)
			shard.SeedScope(ctx, string(scope.TenantID), string(scope.ProjectID))
			shard.SeedMembership(ctx, scope, "member-"+name, "alice", 1, "admin")
			shard.SeedService(ctx, scope, "git-"+name, "git", "viewer")
			shard.SeedResource(ctx, scope, "repo-"+name)
			shard.SeedBinding(ctx, scope, "binding-"+name, "repo-"+name, "git-"+name)
			member := store.Lock{Table: "memberships", IDs: []string{"member-" + name}, ExpectVersion: 1}
			ordinary, err := db.Begin(ctx, scope)
			if err != nil {
				t.Fatal(err)
			}
			defer ordinary.Rollback(ctx)
			if err := storepg.LockRows(ctx, ordinary, scope, []store.Lock{member}); err != nil {
				t.Fatal(err)
			}
			u := store.Unit{Locks: []store.Lock{member}}
			if err := u.ReplaceCodingDefaults(scope.ProjectID, 1, nil); err != nil {
				t.Fatal(err)
			}
			if name != "defaults" {
				parent := store.Lock{Table: "projects", IDs: []string{string(scope.ProjectID)}, ExpectBindingCount: 1}
				if name == "named" {
					parent.Table, parent.IDs = "resources", []string{"repo-" + name}
				}
				u.Locks = append(u.Locks, parent)
			}
			done := make(chan error, 1)
			go func() {
				_, err := db.Execute(ctx, scope, u)
				done <- err
			}()
			waitForBlockedMembershipWriter(t, shard)
			_, err = ordinary.Exec(ctx, store.Statement{
				SQL: `INSERT INTO receipts (id,tenant_id,project_id,principal_id,operation,caller_key,content_sha256,result,completed_at,created_at)
					VALUES ($1,$2,$3,'alice','thread.comment','key',$4,$5,now(),now())`,
				Args: []any{"receipt-" + name, string(scope.TenantID), string(scope.ProjectID), make([]byte, 32), []byte(`{}`)},
			})
			if err != nil {
				t.Fatalf("ordinary writer could not acquire project FK: %v", err)
			}
			if err := ordinary.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("concurrent defaults unit: %v", err)
			}
		})
	}
}

// TestCodingDefaultsBindingRacePostgreSQL proves that the FK parent guard
// serializes selection against a registration that was not in the scan. Use
// separate runtime sessions and observe the lock wait before choosing a winner.
func TestCodingDefaultsBindingRacePostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	ctx := t.Context()
	pgtest.RequireNonOwnerSession(t, ctx, runtime, "kodema_runtime")
	db := storepg.New(runtime)
	for _, parent := range []string{"projects", "resources"} {
		for _, selectionFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/selection-first=%t", parent, selectionFirst), func(t *testing.T) {
				key := fmt.Sprintf("%s-%t", parent, selectionFirst)
				scope := pgtest.Scope("tenant-"+key, "shop-"+key)
				shard.SeedScope(ctx, string(scope.TenantID), string(scope.ProjectID))
				shard.SeedResource(ctx, scope, "git-"+key)
				shard.SeedService(ctx, scope, "first-"+key, "first", "viewer")
				shard.SeedService(ctx, scope, "second-"+key, "second", "viewer")
				shard.SeedBinding(ctx, scope, "old-"+key, "git-"+key, "first-"+key)
				parentID := string(scope.ProjectID)
				if parent == "resources" {
					parentID = "git-" + key
				}
				locks := []store.Lock{
					{Table: parent, IDs: []string{parentID}, ExpectBindingCount: 1},
					{Table: "resource_bindings", IDs: []string{"old-" + key}, ExpectVersion: 1},
				}
				insert := store.Statement{
					SQL: `INSERT INTO resource_bindings (id,tenant_id,project_id,resource_id,service_id,origins,operations,reportable_events,metadata,version,created_at)
						VALUES ($1,$2,$3,$4,$5,'[]','["git.read","git.ref.update"]','["git.ref.updated"]','{"repository":"shop/web"}',1,now())`,
					Args: []any{"new-" + key, string(scope.TenantID), string(scope.ProjectID), "git-" + key, "second-" + key},
				}
				first, err := db.BeginReadCommitted(ctx, scope)
				if err != nil {
					t.Fatal(err)
				}
				defer first.Rollback(ctx)
				if selectionFirst {
					err = storepg.LockRows(ctx, first, scope, locks)
				} else {
					_, err = first.Exec(ctx, insert)
				}
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() {
					if !selectionFirst {
						_, err := db.Execute(ctx, scope, store.Unit{Locks: locks})
						done <- err
						return
					}
					tx, err := db.Begin(ctx, scope)
					if err == nil {
						defer tx.Rollback(ctx)
						if _, err = tx.Exec(ctx, insert); err == nil {
							err = tx.Commit(ctx)
						}
					}
					done <- err
				}()
				barrier, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				for {
					waiting, err := pgtest.ScalarInt(barrier, shard.Admin(), `SELECT count(*) FROM pg_stat_activity
						WHERE datname = current_database() AND wait_event_type = 'Lock' AND state = 'active'
						AND (query LIKE 'INSERT INTO resource_bindings %' OR query LIKE 'SELECT id FROM % FOR UPDATE')`)
					if err != nil {
						t.Fatalf("registration did not serialize on %s: %v", parent, err)
					}
					if waiting == 1 {
						break
					}
					select {
					case early := <-done:
						t.Fatalf("second transaction completed without waiting: %v", early)
					default:
					}
				}
				if err := first.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				err = <-done
				if selectionFirst {
					if err != nil {
						t.Fatal(err)
					}
				} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
					t.Fatalf("guard did not observe the new binding after waiting: %v", err)
				}
			})
		}
	}
}

func TestCodingBindingIdentityPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	runtime := shard.Runtime(4)
	defer runtime.Close()
	pgtest.RequireNonOwnerSession(t, t.Context(), runtime, "kodema_runtime")
	continuity.RunBindingIdentity(t, storepg.New(runtime))
}

func TestMigration0021ThreadContinuityUpgrade(t *testing.T) {
	ctx := t.Context()
	shard := pgtest.Start(t)
	runner := pgtest.NewMigrationRunner(shard)
	if applied, err := runner.Apply(ctx, 20); err != nil || len(applied) != 20 || applied[19].Name != "0020_verified_request.sql" {
		t.Fatalf("apply through 0020: %v %v", applied, err)
	}
	shard.SeedScope(ctx, "north", "shop")
	scope := pgtest.Scope("north", "shop")
	sql := func(query string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	states := map[string]string{"unbound": "open", "partial": "open", "topic": "open", "waiting": "waiting", "writer": "open", "closed": "settled"}
	for key, state := range states {
		shard.SeedTask(ctx, scope, key, state, 7, "old")
	}
	sql(`UPDATE threads SET metadata = jsonb_build_object('work_commit', repeat('1',40)), inputs = '{"repository":"shop/legacy"}'`)
	sql(`UPDATE threads SET repository_resource_id='repo', plan_revision=2, plan_ref='opaque-plan', summary_ref='old-summary' WHERE id='partial'`)
	sql(`UPDATE threads SET repository_resource_id='repo', work_ref='refs/heads/feature', topic_kind='git.change', topic_key='feature' WHERE id='topic'`)
	sql(`UPDATE threads SET question_id='q', question_body='why?', question_version=1, question_asked_by='alice', question_at=$1,
		question_assignment='{"kind":"role","role":"reviewer"}', question_selection='{"pipeline_id":"old","initiator":"alice","inputs":{"suite":"unit"},"completes_thread":false}' WHERE id='waiting'`, pgtest.FixtureTime)
	sql(`UPDATE threads SET settled_at=$1, settled_reason='idle' WHERE id='closed'`, pgtest.FixtureTime)
	shard.SeedExecution(ctx, scope, "active", "running", 2, "writer", "old")
	sql(`UPDATE threads SET writer_execution_id='active', current_execution_id='active', execution_history='["active"]' WHERE id='writer'`)
	shard.SeedExecution(ctx, scope, "latest", "succeeded", 4, "unbound", "old")
	shard.SeedActionNamed(ctx, scope, "legacy-action", "latest", "run", 0, "succeeded", 2)
	sql(`UPDATE threads SET current_execution_id='latest', execution_history='["latest"]' WHERE id='unbound'`)
	action, _ := runningContainerSeed(t)
	snap, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: []byte("actions: []\n"), ThreadID: "unbound",
		WorkOrder: &pipeline.WorkOrder{WorkCommit: strings.Repeat("2", 40), WorkRef: "refs/heads/legacy"}})
	if err != nil {
		t.Fatal(err)
	}
	document, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: snap, Actions: []pipeline.AdmittedAction{action}, PipelineID: "old", PipelineVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE executions SET snapshot=$1, yaml_sha256=$2 WHERE id='latest'`, document, snap.YAMLSHA256[:])
	before := fullRow(ctx, t, shard, "executions", "latest")
	if applied, err := runner.Apply(ctx, 0); err != nil || len(applied) != len(storepg.Migrations())-20 || applied[0].Name != "0021_thread_continuity.sql" {
		t.Fatalf("upgrade 0020: %v %v", applied, err)
	}
	if again, err := runner.Apply(ctx, 0); err != nil || len(again) != 0 {
		t.Fatalf("upgrade replay: %v %v", again, err)
	}
	if failures := schemaFailures(ctx, t, shard, loadSchemaVector(t)); len(failures) != 0 {
		t.Fatalf("upgraded schema differs from fresh contract: %v", failures)
	}
	runtime := shard.Runtime(3)
	defer runtime.Close()
	db := storepg.New(runtime)
	tasks, err := work.NewTask(db, db)
	if err != nil {
		t.Fatal(err)
	}
	project, err := db.Read(ctx, scope, "projects", "shop")
	if err != nil {
		t.Fatal(err)
	}
	if p, err := readers.ProjectFromRow(project); err != nil || p.CodingDefaults != nil || p.CodingDefaultsVersion != 1 {
		t.Fatalf("legacy project: %+v %v", p, err)
	}
	for key, state := range states {
		v, err := tasks.Get(ctx, scope, id.ThreadID(key))
		if err != nil || string(v.State) != state || v.LifecycleVersion != 7 || v.SelectedPipeline != "old" ||
			v.WorkRevision != 0 || v.WorkCommit != "" || v.CheckoutCommit() != "" || v.BaseCommit != "" || v.WorkActor != nil ||
			v.Metadata["work_commit"] != strings.Repeat("1", 40) || v.Inputs["repository"] != "shop/legacy" {
			t.Fatalf("legacy %s: %+v %v", key, v, err)
		}
		switch key {
		case "partial":
			if v.RepositoryResourceID != "repo" || v.PlanRevision != 2 || v.PlanRef != "opaque-plan" || v.SummaryRef != "old-summary" {
				t.Fatalf("lost partial data: %+v", v)
			}
		case "topic":
			if v.WorkRef != "refs/heads/feature" || v.TopicKey != "feature" {
				t.Fatalf("lost topic: %+v", v)
			}
		case "waiting":
			if v.Question == nil || v.Question.ID != "q" || v.Question.Selection == nil || v.Question.Selection.PipelineID != "old" ||
				v.Question.Selection.Inputs["suite"] != "unit" || v.Question.Selection.CompletesThread == nil || *v.Question.Selection.CompletesThread {
				t.Fatalf("lost handoff: %+v", v.Question)
			}
		case "writer":
			if v.WriterExecutionID != "active" || v.CurrentExecution != "active" || len(v.ExecutionHistory) != 1 || v.ExecutionHistory[0] != "active" {
				t.Fatalf("lost writer: %+v", v)
			}
		case "closed":
			if v.SettledAt == nil || !v.SettledAt.Equal(pgtest.FixtureTime) || v.SettledReason != "idle" {
				t.Fatalf("lost settlement: %+v", v)
			}
		}
	}
	history, err := tasks.History(ctx, scope, "unbound", thread.HistoryQuery{})
	after, readErr := pgtest.ScalarString(ctx, shard.Admin(), `SELECT (to_jsonb(r)-'work_child_id')::text FROM executions r WHERE id='latest' AND work_child_id IS NULL`)
	if err != nil || len(history.Entries) != 1 || history.Entries[0].ExecutionID != "latest" || readErr != nil || after != before {
		t.Fatalf("legacy execution history: %+v %v", history, err)
	}
	row, err := db.Read(ctx, scope, "executions", "latest")
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := snapshotdoc.Decode(row.Values["snapshot"].([]byte))
	if err != nil || admitted.Snapshot.WorkOrder == nil || admitted.Snapshot.WorkOrder.WorkCommit != strings.Repeat("2", 40) {
		t.Fatalf("legacy snapshot no longer readable: %+v %v", admitted, err)
	}
}

// Pre-upgrade approved verifications must never become managed receive proof.
func TestMigration0022ManagedReceiveUpgrade(t *testing.T) {
	ctx := t.Context()
	shard := pgtest.Start(t)
	runner := pgtest.NewMigrationRunner(shard)
	if applied, err := runner.Apply(ctx, 21); err != nil || len(applied) != 21 {
		t.Fatalf("apply through 0021: %v %v", applied, err)
	}
	scope := seedVerifiedBinding(ctx, t, shard)
	shard.SeedReceipt(ctx, scope, "receipt", "principal-1", "thread.start", "start", "legacy", `{"execution_id":"legacy"}`)
	before := fullRow(ctx, t, shard, "verifications", "verification-1")
	receipt := fullRow(ctx, t, shard, "receipts", "receipt")
	if applied, err := runner.Apply(ctx, 22); err != nil || len(applied) != 1 || applied[0].Name != "0022_managed_receive.sql" {
		t.Fatalf("upgrade from 0021: %v %v", applied, err)
	}
	if again, err := runner.Apply(ctx, 22); err != nil || len(again) != 0 {
		t.Fatalf("0022 replay: %v %v", again, err)
	}
	after, err := pgtest.ScalarString(ctx, shard.Admin(), `SELECT
		(to_jsonb(v)-'actor_kind'-'work_parent_id'-'work_push'-'work_source_id'-'work_event_id')::text
		FROM verifications v WHERE id='verification-1' AND actor_kind IS NULL AND work_parent_id IS NULL
		AND work_push IS NULL AND work_source_id IS NULL AND work_event_id IS NULL`)
	if err != nil || before != after || receipt != fullRow(ctx, t, shard, "receipts", "receipt") {
		t.Fatalf("0022 changed historical verification or receipt: %v", err)
	}
	_, err = pgtest.ExecSQL(ctx, shard.Admin(), `UPDATE verifications SET work_source_id='source', work_event_id='event' WHERE id='verification-1'`)
	if pgErr := pgtest.RequireSQLState(t, err, "23514", "report without verified attempt"); pgErr.ConstraintName != "verifications_work_pair" {
		t.Fatalf("unexpected managed report constraint %q", pgErr.ConstraintName)
	}
}

// Exercise the SQL constraints directly, bypassing the Go builders.
func TestMigration0021CodingConstraints(t *testing.T) {
	ctx := t.Context()
	shard := migratedShard(t)
	shard.SeedScope(ctx, "north", "shop")
	scope := pgtest.Scope("north", "shop")
	shard.SeedTask(ctx, scope, "t1", "open", 1, "")
	shard.SeedTask(ctx, scope, "t2", "open", 1, "")
	shard.SeedExecution(ctx, scope, "other", "succeeded", 1, "t2", "")
	shard.SeedAction(ctx, scope, "a", "other", 0, "succeeded", 1)
	refuse := func(sql, code string) {
		t.Helper()
		_, err := pgtest.ExecSQL(ctx, shard.Admin(), sql)
		pgtest.RequireSQLState(t, err, code, sql)
	}
	refuse(`UPDATE projects SET default_target_ref='refs/heads/main'`, "23514")
	refuse(`UPDATE projects SET default_coding_pipeline_id='p', default_target_ref='refs/heads/work/x'`, "23514")
	refuse(`UPDATE projects SET coding_defaults_version=0`, "23514")
	refuse(`UPDATE threads SET work_commit=repeat('1',40)`, "23514")
	refuse(`UPDATE threads SET base_commit=repeat('a',40)`, "23514")
	bind := `UPDATE threads SET repository_resource_id='git-shop', repository='shop/cart', repository_binding_version=1, target_ref='refs/heads/main',
		repository_binding_id='binding-shop', repository_binding_sha256=decode(repeat('ab',32),'hex'),
		base_commit=repeat('a',64), work_ref='refs/heads/work/t1', work_ref_unborn=true WHERE id='t1'`
	for _, reserved := range []string{"admin", "git-admin"} {
		refuse(`UPDATE projects SET default_coding_pipeline_id='p', default_repository_resource_id='`+reserved+`'`, "23514")
		refuse(strings.Replace(bind, "git-shop", reserved, 1), "23514")
	}
	// Try each invalid value on a genuinely unbound row. Assert the named
	// CHECK, not just the SQLSTATE also emitted by the immutability trigger.
	for _, bad := range [][2]string{
		{"'shop/cart'", "'shop/.git/cart'"}, {"'shop/cart'", "'https://repo'"}, {"'shop/cart'", "'admin/x'"},
		{"'refs/heads/main'", "'main'"}, {"'refs/heads/main'", "'refs/heads/x.lock/y'"},
		{"'refs/heads/main'", "'refs/heads/main..bad'"}, {"'refs/heads/main'", "'refs/heads/work/t1'"},
		{"'refs/heads/work/t1'", "'refs/heads/work/t2'"}, {"'refs/heads/work/t1'", "'refs/tags/t1'"},
		{"repeat('a',64)", "repeat('0',64)"}, {"repeat('a',64)", "repeat('0',40)"},
		{"repeat('a',64)", "repeat('A',40)"}, {"repeat('a',64)", "repeat('a',41)"},
		{"'binding-shop'", "NULL"}, {"'binding-shop'", "'not/an/id'"}, {"repeat('ab',32)", "repeat('ab',31)"},
		{"decode(repeat('ab',32),'hex')", "NULL"}, {"repository_binding_version=1", "repository_binding_version=NULL"},
	} {
		query := strings.Replace(bind, bad[0], bad[1], 1)
		_, err := pgtest.ExecSQL(ctx, shard.Admin(), query)
		if pgErr := pgtest.RequireSQLState(t, err, "23514", query); pgErr.ConstraintName != "threads_coding_binding" {
			t.Fatalf("%s violated %q, want threads_coding_binding", query, pgErr.ConstraintName)
		}
	}
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(), bind); err != nil {
		t.Fatal(err)
	}
	for _, delta := range []string{
		`work_revision=-1`, `work_revision=1`, `plan_revision=-1`, `work_ref_unborn=false`, `repository_binding_version=NULL`,
		`base_commit=repeat('b',64)`, `target_ref='refs/heads/other'`, `repository='another/path'`, `repository_binding_version=2`,
		`repository_binding_id='another'`, `repository_binding_sha256=decode(repeat('cd',32),'hex')`,
		`summary_ref='old'`, `work_actor_id='forged'`, `work_execution_id='other'`,
	} {
		refuse(`UPDATE threads SET `+delta+` WHERE id='t1'`, "23514")
	}
	pub := `UPDATE threads SET work_revision=1, work_commit=repeat('1',64), work_ref_unborn=false, work_at=now(), `
	refuse(pub+`work_origin='producer', work_actor_kind='execution', work_actor_id='other', work_execution_id='other', work_action_name='build' WHERE id='t1'`, "23503")
	refuse(pub+`work_origin='adoption', work_actor_kind='service', work_actor_id='bot' WHERE id='t1'`, "23514")
	refuse(pub+`work_origin='adoption', work_actor_kind='human', work_actor_id='bob', summary_ref='kv:sha256:'||repeat('a',64) WHERE id='t1'`, "23514")
	if _, err := pgtest.ExecSQL(ctx, shard.Admin(), pub+`work_origin='adoption', work_actor_kind='human', work_actor_id='bob' WHERE id='t1'`); err != nil {
		t.Fatal(err)
	}
	for _, delta := range []string{`work_commit=NULL`, `work_commit=repeat('a',40)`, `work_commit=repeat('0',64)`, `work_revision=9007199254740992`, `work_origin=NULL`, `work_actor_id=NULL`} {
		refuse(`UPDATE threads SET `+delta+` WHERE id='t1'`, "23514")
	}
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
