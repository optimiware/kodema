package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type recordingBudgetDB struct {
	inner      *emuDB
	mu         sync.Mutex
	advisory   []string
	committed  int
	rolled     int
	failBegin  error
	failExec   func(sql string) error
	failQuery  func(sql string) error
	failCommit error
}

func (r *recordingBudgetDB) Begin(ctx context.Context) (Conn, error) {
	if r.failBegin != nil {
		return nil, r.failBegin
	}
	conn, err := r.inner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &recordingBudgetConn{parent: r, inner: conn}, nil
}

type recordingBudgetConn struct {
	parent *recordingBudgetDB
	inner  Conn
}

func (c *recordingBudgetConn) Exec(ctx context.Context, sql string, args ...any) (store.Result, error) {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(sql)), "select pg_advisory_xact_lock") {
		if len(args) == 1 {
			if key, ok := args[0].(string); ok {
				c.parent.mu.Lock()
				c.parent.advisory = append(c.parent.advisory, key)
				c.parent.mu.Unlock()
			}
		}
	}
	if c.parent.failExec != nil {
		if err := c.parent.failExec(sql); err != nil {
			return store.Result{}, err
		}
	}
	return c.inner.Exec(ctx, sql, args...)
}

func (c *recordingBudgetConn) Query(ctx context.Context, sql string, args ...any) (store.Rows, error) {
	if c.parent.failQuery != nil {
		if err := c.parent.failQuery(sql); err != nil {
			return nil, err
		}
	}
	return c.inner.Query(ctx, sql, args...)
}

func (c *recordingBudgetConn) Commit(ctx context.Context) error {
	if c.parent.failCommit != nil {
		return c.parent.failCommit
	}
	err := c.inner.Commit(ctx)
	if err == nil {
		c.parent.mu.Lock()
		c.parent.committed++
		c.parent.mu.Unlock()
	}
	return err
}

func (c *recordingBudgetConn) Rollback(ctx context.Context) error {
	err := c.inner.Rollback(ctx)
	if err == nil {
		c.parent.mu.Lock()
		c.parent.rolled++
		c.parent.mu.Unlock()
	}
	return err
}

func TestBudgetReservation_PostgresStoreTryReserveAdvisoryLockOrderAndCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	scope := tenancy.Scope{TenantID: "t1", ProjectID: "p1"}

	emu := newEmuDB("kodema_runtime", now)
	// Seed sibling execution + model_usage + one active unexpired reservation + one expired + one reconciled.
	emu.seed("executions", map[string]any{
		"id": "exec-sib", "tenant_id": "t1", "project_id": "p1", "thread_id": "thr-1",
		"created_at": now.Add(-10 * time.Minute),
	})
	emu.seed(store.ModelUsageTable, map[string]any{
		"id": "u-sib", "tenant_id": "t1", "project_id": "p1", "principal_id": "p-exec",
		"thread_id": nil, "execution_id": "exec-sib", "action_id": "act-sib", "turn_id": nil,
		"model": "openai/gpt-4o", "upstream_model": "gpt-4o", "outcome": "succeeded",
		"usage_known": true, "prompt_tokens": int64(200), "completion_tokens": int64(100),
		"total_tokens": int64(300), "recorded_at": now.Add(-5 * time.Minute), "version": int64(1),
	})
	emu.seed(store.ModelUsageTable, map[string]any{
		"id": "u-turn", "tenant_id": "t1", "project_id": "p1", "principal_id": "coder",
		"thread_id": "thr-1", "execution_id": nil, "action_id": nil, "turn_id": "turn-1",
		"model": "openai/gpt-4o", "upstream_model": "gpt-4o", "outcome": "succeeded",
		"usage_known": true, "prompt_tokens": int64(50), "completion_tokens": int64(50),
		"total_tokens": int64(100), "recorded_at": now.Add(-time.Minute), "version": int64(1),
	})
	emu.seed(store.BudgetReservationsTable, map[string]any{
		"id": "res-active", "tenant_id": "t1", "project_id": "p1",
		"thread_id": "thr-1", "execution_id": nil, "action_id": nil, "turn_id": "turn-other",
		"reserved_tokens": int64(250), "reserved_cost_micros": int64(0),
		"state": "active", "lease_expires_at": now.Add(5 * time.Minute),
		"created_at": now.Add(-time.Minute), "updated_at": now.Add(-time.Minute),
	})
	emu.seed(store.BudgetReservationsTable, map[string]any{
		"id": "res-expired", "tenant_id": "t1", "project_id": "p1",
		"thread_id": "thr-1", "execution_id": nil, "action_id": nil, "turn_id": "turn-old",
		"reserved_tokens": int64(9999), "reserved_cost_micros": int64(0),
		"state": "active", "lease_expires_at": now.Add(-time.Second),
		"created_at": now.Add(-6 * time.Minute), "updated_at": now.Add(-6 * time.Minute),
	})
	emu.seed(store.BudgetReservationsTable, map[string]any{
		"id": "res-reconciled", "tenant_id": "t1", "project_id": "p1",
		"thread_id": "thr-1", "execution_id": nil, "action_id": nil, "turn_id": "turn-done",
		"reserved_tokens": int64(9999), "reserved_cost_micros": int64(0),
		"state": "reconciled", "lease_expires_at": now.Add(5 * time.Minute),
		"created_at": now.Add(-time.Minute), "updated_at": now.Add(-time.Minute),
	})

	rec := &recordingBudgetDB{inner: emu}
	pg := New(rec)

	var gotSnap gateway.BudgetUsageSnapshot
	res, err := pg.TryReserve(ctx, gateway.AtomicReserveRequest{
		Scope:                   scope,
		ThreadID:                "thr-1",
		ExecutionID:             "exec-1",
		ActionID:                "act-1",
		TurnID:                  "turn-1",
		IncludeThreadExecutions: true,
		Now:                     now,
	}, func(snap gateway.BudgetUsageSnapshot) (gateway.BudgetReservation, error) {
		gotSnap = snap
		return gateway.BudgetReservation{
			ID:             "bres-pg-1",
			ThreadID:       "thr-1",
			ExecutionID:    "exec-1",
			ActionID:       "act-1",
			TurnID:         "turn-1",
			ReservedTokens: 400,
			LeaseExpiresAt: now.Add(5 * time.Minute),
		}, nil
	})
	if err != nil {
		t.Fatalf("TryReserve: %v", err)
	}
	if res.ID != "bres-pg-1" || res.State != "active" {
		t.Fatalf("reserved = %+v; want id=bres-pg-1 state=active", res)
	}

	// Verify sorted advisory lock order: budget:exec:... < budget:thread:... < budget:turn:...
	wantLocks := []string{
		"budget:exec:t1:p1:exec-1",
		"budget:thread:t1:p1:thr-1",
		"budget:turn:t1:p1:turn-1",
	}
	if len(rec.advisory) != len(wantLocks) {
		t.Fatalf("advisory locks = %v; want %v", rec.advisory, wantLocks)
	}
	for i := range wantLocks {
		if rec.advisory[i] != wantLocks[i] {
			t.Fatalf("advisory[%d] = %q; want %q (all=%v)", i, rec.advisory[i], wantLocks[i], rec.advisory)
		}
	}

	// Verify transaction committed BEFORE TryReserve returned (no open tx held!).
	if rec.committed != 1 || rec.rolled != 0 {
		t.Fatalf("tx committed=%d rolled=%d; want committed=1 rolled=0", rec.committed, rec.rolled)
	}
	for _, conn := range emu.conns {
		if !conn.closed {
			t.Fatal("transaction remained open after TryReserve returned")
		}
	}

	// Expired, unreconciled holds remain chargeable. Settled calls do not.
	if len(gotSnap.Usage) != 2 {
		t.Fatalf("snapshot usage count = %d (%+v); want 2", len(gotSnap.Usage), gotSnap.Usage)
	}
	if len(gotSnap.ActiveReservations) != 2 || gotSnap.ActiveReservations[0].ID != "res-expired" || gotSnap.ActiveReservations[1].ID != "res-active" {
		t.Fatalf("snapshot active reservations = %+v; want expired and active", gotSnap.ActiveReservations)
	}

	// Verify CompleteReservation transitions active -> reconciled.
	if err := pg.CompleteReservation(ctx, scope, "bres-pg-1", "reconciled", now.Add(time.Second)); err != nil {
		t.Fatalf("CompleteReservation: %v", err)
	}
	row, err := pg.Read(ctx, scope, store.BudgetReservationsTable, "bres-pg-1")
	if err != nil {
		t.Fatalf("Read reconciled reservation: %v", err)
	}
	if row.Values["state"] != "reconciled" {
		t.Fatalf("reservation state = %v; want reconciled", row.Values["state"])
	}
}

func TestBudgetReservation_PostgresStoreTryReserveRollsBackOnBudgetExceededAndDBErrors(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	scope := tenancy.Scope{TenantID: "t1", ProjectID: "p1"}

	t.Run("rollback on evaluate budget_exceeded inserts zero rows", func(t *testing.T) {
		emu := newEmuDB("kodema_runtime", now)
		rec := &recordingBudgetDB{inner: emu}
		pg := New(rec)

		_, err := pg.TryReserve(ctx, gateway.AtomicReserveRequest{
			Scope:    scope,
			ThreadID: "thr-1",
			TurnID:   "turn-1",
			Now:      now,
		}, func(gateway.BudgetUsageSnapshot) (gateway.BudgetReservation, error) {
			return gateway.BudgetReservation{}, fault.New(fault.BudgetExceeded, "cap reached")
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.BudgetExceeded {
			t.Fatalf("err = %v; want budget_exceeded", err)
		}
		if rec.committed != 0 || rec.rolled != 1 {
			t.Fatalf("tx committed=%d rolled=%d; want committed=0 rolled=1", rec.committed, rec.rolled)
		}
		if len(emu.rows[store.BudgetReservationsTable]) != 0 {
			t.Fatalf("budget_reservations rows = %d; want 0", len(emu.rows[store.BudgetReservationsTable]))
		}
	})

	t.Run("fail-closed on advisory lock error rolls back cleanly", func(t *testing.T) {
		emu := newEmuDB("kodema_runtime", now)
		rec := &recordingBudgetDB{
			inner: emu,
			failExec: func(sql string) error {
				if strings.Contains(strings.ToLower(sql), "pg_advisory_xact_lock") {
					return errors.New("lock timeout")
				}
				return nil
			},
		}
		pg := New(rec)
		_, err := pg.TryReserve(ctx, gateway.AtomicReserveRequest{
			Scope:    scope,
			ThreadID: "thr-1",
			TurnID:   "turn-1",
			Now:      now,
		}, func(gateway.BudgetUsageSnapshot) (gateway.BudgetReservation, error) {
			t.Fatal("evaluate must not run after advisory lock failure")
			return gateway.BudgetReservation{}, nil
		})
		if err == nil {
			t.Fatal("TryReserve succeeded despite advisory lock error")
		}
		if rec.committed != 0 || rec.rolled != 1 {
			t.Fatalf("tx committed=%d rolled=%d; want committed=0 rolled=1", rec.committed, rec.rolled)
		}
	})

	t.Run("fail-closed on Commit error via BudgetTracker returns dependency_unavailable", func(t *testing.T) {
		emu := newEmuDB("kodema_runtime", now)
		rec := &recordingBudgetDB{
			inner:      emu,
			failCommit: errors.New("connection reset on commit"),
		}
		pg := New(rec)

		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{Scanner: pg},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(pg, func() time.Time { return now }, func() (string, error) {
			return "bres-commit-fail", nil
		})

		_, err = tracker.Acquire(ctx, gateway.BudgetCheckRequest{
			Scope:           scope,
			ThreadID:        id.ThreadID("thr-1"),
			TurnID:          "turn-1",
			EstimatedTokens: 500,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("err = %v; want dependency_unavailable", err)
		}
		if len(emu.rows[store.BudgetReservationsTable]) != 0 {
			t.Fatalf("budget_reservations rows after failed commit = %d; want 0", len(emu.rows[store.BudgetReservationsTable]))
		}
	})
}
