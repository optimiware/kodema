package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestBudgetReservation_MemoryStoreAtomicAcrossIndependentTrackers(t *testing.T) {
	ctx := context.Background()
	scope := projectScope()
	now := fixedTime()

	t.Run("two independent trackers sharing one memory store admit exactly 1 of 2 concurrent 1000-token calls", func(t *testing.T) {
		mem := NewWithClock(func() time.Time { return now })
		seedRow(t, mem, tenantScope(), "tenants", testTenantID, insertValues("tenants"))
		seedRow(t, mem, scope, "projects", testProjectID, insertValues("projects"))

		start := make(chan struct{})
		type result struct {
			hold *gateway.BudgetHold
			err  error
		}
		ch := make(chan result, 2)

		for _, turnID := range []string{"t1", "t2"} {
			tracker, err := gateway.NewBudgetTracker(
				gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
				nil,
				&gateway.StoreBudgetReader{Scanner: mem},
				nil,
			)
			if err != nil {
				t.Fatalf("NewBudgetTracker: %v", err)
			}
			tid := turnID
			tracker.SetAtomicReservationStore(mem, func() time.Time { return now }, func() (string, error) {
				return "bres-" + tid, nil
			})
			go func() {
				<-start
				hold, err := tracker.Acquire(ctx, gateway.BudgetCheckRequest{
					Scope:           scope,
					ThreadID:        "thr-shared",
					TurnID:          tid,
					EstimatedTokens: 1000,
				})
				ch <- result{hold: hold, err: err}
			}()
		}
		close(start)

		var (
			allowed  int
			exceeded int
			holds    []*gateway.BudgetHold
		)
		for range 2 {
			r := <-ch
			if r.err == nil {
				allowed++
				holds = append(holds, r.hold)
			} else if class, ok := fault.ClassOf(r.err); ok && class == fault.BudgetExceeded {
				exceeded++
			} else {
				t.Fatalf("unexpected error: %v", r.err)
			}
		}
		if allowed != 1 || exceeded != 1 {
			t.Fatalf("allowed=%d exceeded=%d; want allowed=1 exceeded=1", allowed, exceeded)
		}

		// Verify exactly 1 active row in budget_reservations.
		page, err := mem.Query(ctx, scope, store.ScanQuery{
			Table:   store.BudgetReservationsTable,
			Equals:  map[string]any{"state": "active"},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   10,
		})
		if err != nil {
			t.Fatalf("query active reservations: %v", err)
		}
		if len(page.Rows) != 1 {
			t.Fatalf("active budget_reservations rows = %d; want 1", len(page.Rows))
		}

		// Releasing the hold transitions it to "released" and allows a new call.
		holds[0].Release()
		page, err = mem.Query(ctx, scope, store.ScanQuery{
			Table:   store.BudgetReservationsTable,
			Equals:  map[string]any{"state": "released"},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   10,
		})
		if err != nil || len(page.Rows) != 1 {
			t.Fatalf("released budget_reservations = (%d, %v); want 1", len(page.Rows), err)
		}
	})

	t.Run("FailNextCommit causes TryReserve to fail closed with dependency_unavailable and zero rows", func(t *testing.T) {
		mem := NewWithClock(func() time.Time { return now })
		seedRow(t, mem, tenantScope(), "tenants", testTenantID, insertValues("tenants"))
		seedRow(t, mem, scope, "projects", testProjectID, insertValues("projects"))
		mem.FailNextCommit(errors.New("simulated storage outage"))

		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{Scanner: mem},
			nil,
		)
		if err != nil {
			t.Fatalf("NewBudgetTracker: %v", err)
		}
		tracker.SetAtomicReservationStore(mem, func() time.Time { return now }, func() (string, error) {
			return "bres-fail-1", nil
		})

		_, err = tracker.Acquire(ctx, gateway.BudgetCheckRequest{
			Scope:           scope,
			ThreadID:        "thr-fail",
			TurnID:          "t-fail",
			EstimatedTokens: 500,
		})
		assertFault(t, err, fault.DependencyUnavailable)
		assertAbsent(t, mem, scope, store.BudgetReservationsTable, "bres-fail-1")
	})

	t.Run("SetReservationStore unwraps StoreBudgetReservationStore over memory.Store to atomic TryReserve", func(t *testing.T) {
		mem := NewWithClock(func() time.Time { return now })
		seedRow(t, mem, tenantScope(), "tenants", testTenantID, insertValues("tenants"))
		seedRow(t, mem, scope, "projects", testProjectID, insertValues("projects"))

		var wg sync.WaitGroup
		start := make(chan struct{})
		results := make(chan error, 4)
		for i := range 4 {
			tracker, err := gateway.NewBudgetTracker(
				gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
				nil,
				&gateway.StoreBudgetReader{Scanner: mem},
				nil,
			)
			if err != nil {
				t.Fatal(err)
			}
			idx := i
			tracker.SetReservationStore(
				gateway.StoreBudgetReservationStore{Executor: mem, Scanner: mem},
				func() time.Time { return now },
				func() (string, error) { return fmt.Sprintf("bres-unwrap-%d", idx), nil },
			)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := tracker.Acquire(ctx, gateway.BudgetCheckRequest{
					Scope:           scope,
					ThreadID:        "thr-unwrap",
					TurnID:          fmt.Sprintf("turn-%d", idx),
					EstimatedTokens: 1000,
				})
				results <- err
			}()
		}
		close(start)
		wg.Wait()
		close(results)

		allowed := 0
		for err := range results {
			if err == nil {
				allowed++
			}
		}
		if allowed != 1 {
			t.Fatalf("allowed = %d; want exactly 1", allowed)
		}
	})

	t.Run("expired reservations still count but other-project reservations do not", func(t *testing.T) {
		current := now
		mem := NewWithClock(func() time.Time { return current })
		seedRow(t, mem, tenantScope(), "tenants", testTenantID, insertValues("tenants"))
		seedRow(t, mem, scope, "projects", testProjectID, insertValues("projects"))
		otherProj := insertValues("projects")
		otherProj["name"] = "app-2"
		seedRow(t, mem, otherProjectScope(), "projects", otherProjectID, otherProj)

		// Seed an active reservation in otherProjectScope for the same thread ID.
		seedRow(t, mem, otherProjectScope(), store.BudgetReservationsTable, "bres-other-proj", map[string]any{
			"thread_id":            "thr-iso",
			"reserved_tokens":      int64(10000),
			"reserved_cost_micros": int64(0),
			"state":                "active",
			"lease_expires_at":     now.Add(5 * time.Minute),
			"created_at":           now,
			"updated_at":           now,
		})
		// Seed an already-expired reservation in scope.
		seedRow(t, mem, scope, store.BudgetReservationsTable, "bres-expired", map[string]any{
			"thread_id":            "thr-iso",
			"reserved_tokens":      int64(10000),
			"reserved_cost_micros": int64(0),
			"state":                "active",
			"lease_expires_at":     now,
			"created_at":           now.Add(-5 * time.Minute),
			"updated_at":           now.Add(-5 * time.Minute),
		})

		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{Scanner: mem},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(mem, func() time.Time { return current }, func() (string, error) {
			return "bres-fresh", nil
		})
		hold, err := tracker.Acquire(ctx, gateway.BudgetCheckRequest{
			Scope:           scope,
			ThreadID:        "thr-iso",
			TurnID:          "turn-iso",
			EstimatedTokens: 1000,
		})
		if class, _ := fault.ClassOf(err); class != fault.BudgetExceeded || hold != nil {
			t.Fatalf("expired hold released capacity: %v", err)
		}
		if err := mem.CompleteReservation(ctx, scope, "bres-expired", "released", now); err != nil {
			t.Fatal(err)
		}
		hold, err = tracker.Acquire(ctx, gateway.BudgetCheckRequest{Scope: scope, ThreadID: "thr-iso", TurnID: "turn-iso", EstimatedTokens: 1000})
		if err != nil {
			t.Fatalf("cross-project hold blocked admission: %v", err)
		}
		hold.Reconcile()

		// Confirm reconciled state persisted.
		row := mustSnapshot(t, mem, scope, store.BudgetReservationsTable, "bres-fresh")
		if rowString(t, row, "state") != "reconciled" {
			t.Fatalf("state = %q; want reconciled", row.Values["state"])
		}
	})

	t.Run("sibling execution usage inside thread is observed atomically", func(t *testing.T) {
		mem := NewWithClock(func() time.Time { return now })
		seedRow(t, mem, tenantScope(), "tenants", testTenantID, insertValues("tenants"))
		seedRow(t, mem, scope, "projects", testProjectID, insertValues("projects"))
		execVals := insertValues("executions")
		execVals["thread_id"] = "thr-sib"
		seedRow(t, mem, scope, "executions", "exec-sib-1", execVals)
		seedRow(t, mem, scope, store.ModelUsageTable, "usage-sib-1", map[string]any{
			"principal_id":      testPrincipalID,
			"execution_id":      "exec-sib-1",
			"model":             "openai/gpt-4o",
			"upstream_model":    "gpt-4o",
			"outcome":           "succeeded",
			"usage_known":       true,
			"prompt_tokens":     int64(700),
			"completion_tokens": int64(300),
			"total_tokens":      int64(1000),
			"recorded_at":       now.Add(-time.Minute),
			"version":           int64(1),
		})

		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{Scanner: mem},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(mem, func() time.Time { return now }, func() (string, error) {
			return "bres-sib-2", nil
		})
		_, err = tracker.Acquire(ctx, gateway.BudgetCheckRequest{
			Scope:    tenancy.Scope{TenantID: id.TenantID(testTenantID), ProjectID: id.ProjectID(testProjectID)},
			ThreadID: "thr-sib",
			TurnID:   "turn-after-exec",
		})
		assertFault(t, err, fault.BudgetExceeded)
		assertAbsent(t, mem, scope, store.BudgetReservationsTable, "bres-sib-2")
	})
}
