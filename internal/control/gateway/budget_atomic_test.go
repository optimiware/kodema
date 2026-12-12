package gateway_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type atomicMemoryReservations struct {
	mu              sync.Mutex
	usage           []gateway.UsageSummaryRow
	holds           map[string]gateway.BudgetReservation
	failTry         error
	completeCalls   map[string][]string
	activeTxCounter atomic.Int32
	maxConcurrentTx atomic.Int32
}

func newAtomicMemoryReservations() *atomicMemoryReservations {
	return &atomicMemoryReservations{
		holds:         make(map[string]gateway.BudgetReservation),
		completeCalls: make(map[string][]string),
	}
}

func (s *atomicMemoryReservations) TryReserve(
	ctx context.Context,
	req gateway.AtomicReserveRequest,
	evaluate func(gateway.BudgetUsageSnapshot) (gateway.BudgetReservation, error),
) (gateway.BudgetReservation, error) {
	if err := ctx.Err(); err != nil {
		return gateway.BudgetReservation{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	cur := s.activeTxCounter.Add(1)
	defer s.activeTxCounter.Add(-1)
	if cur > s.maxConcurrentTx.Load() {
		s.maxConcurrentTx.Store(cur)
	}

	var active []gateway.BudgetReservation
	for _, h := range s.holds {
		if h.Scope != req.Scope || h.State != "active" {
			continue
		}
		if !h.LeaseExpiresAt.IsZero() && !req.Now.Before(h.LeaseExpiresAt) {
			continue
		}
		matches := (req.ThreadID != "" && h.ThreadID == req.ThreadID) ||
			(req.ExecutionID != "" && h.ExecutionID == req.ExecutionID) ||
			(req.TurnID != "" && h.TurnID == req.TurnID)
		if matches {
			active = append(active, h)
		}
	}
	res, err := evaluate(gateway.BudgetUsageSnapshot{
		Usage:              append([]gateway.UsageSummaryRow(nil), s.usage...),
		ActiveReservations: active,
	})
	if err != nil {
		return gateway.BudgetReservation{}, err
	}
	if s.failTry != nil {
		return gateway.BudgetReservation{}, s.failTry
	}
	res.Scope = req.Scope
	res.State = "active"
	s.holds[res.ID] = res
	return res, nil
}

func (s *atomicMemoryReservations) CompleteReservation(_ context.Context, _ tenancy.Scope, resID string, state string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completeCalls[resID] = append(s.completeCalls[resID], state)
	if h, ok := s.holds[resID]; ok && h.State == "active" {
		h.State = state
		s.holds[resID] = h
	}
	return nil
}

func (s *atomicMemoryReservations) activeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, h := range s.holds {
		if h.State == "active" {
			n++
		}
	}
	return n
}

func (s *atomicMemoryReservations) stateOf(resID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holds[resID].State
}

func (s *atomicMemoryReservations) completions(resID string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.completeCalls[resID]...)
}

type failingLegacyReservations struct {
	failCreate error
	failList   error
	holds      []gateway.BudgetReservation
}

func (f *failingLegacyReservations) ListActiveReservations(context.Context, tenancy.Scope, id.ThreadID, id.ExecutionID, string, time.Time) ([]gateway.BudgetReservation, error) {
	if f.failList != nil {
		return nil, f.failList
	}
	return append([]gateway.BudgetReservation(nil), f.holds...), nil
}

func (f *failingLegacyReservations) CreateReservation(_ context.Context, res gateway.BudgetReservation, _ time.Time) error {
	if f.failCreate != nil {
		return f.failCreate
	}
	f.holds = append(f.holds, res)
	return nil
}

func (f *failingLegacyReservations) CompleteReservation(context.Context, tenancy.Scope, string, string, time.Time) error {
	return nil
}

func TestReview159Budget(t *testing.T) {
	scope := tenancy.Scope{TenantID: "tenant", ProjectID: "p"}

	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "atomic_serialization_admits_exactly_one", true: "persistence_failure_admits_zero"}[fail], func(t *testing.T) {
			resStore := newAtomicMemoryReservations()
			if fail {
				resStore.failTry = errors.New("database unavailable")
			}

			start := make(chan struct{})
			type outcome struct {
				hold *gateway.BudgetHold
				err  error
			}
			results := make(chan outcome, 2)
			for _, turnID := range []string{"t1", "t2"} {
				tracker, err := gateway.NewBudgetTracker(
					gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
					nil,
					&gateway.StoreBudgetReader{},
					nil,
				)
				if err != nil {
					t.Fatal(err)
				}
				tid := turnID
				tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) {
					return "reservation-" + tid, nil
				})
				go func() {
					<-start
					hold, err := tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
						ThreadID:        "thread",
						TurnID:          tid,
						Scope:           scope,
						EstimatedTokens: 1000,
					})
					results <- outcome{hold: hold, err: err}
				}()
			}
			close(start)

			var (
				allowed int
				holds   []*gateway.BudgetHold
			)
			for range 2 {
				res := <-results
				if res.err == nil {
					allowed++
					holds = append(holds, res.hold)
				} else if fail {
					if class, ok := fault.ClassOf(res.err); !ok || class != fault.DependencyUnavailable {
						t.Errorf("fail=true error class = %q (%v); want dependency_unavailable (err=%v)", class, ok, res.err)
					}
				} else {
					if class, ok := fault.ClassOf(res.err); !ok || class != fault.BudgetExceeded {
						t.Errorf("fail=false rejected error class = %q (%v); want budget_exceeded (err=%v)", class, ok, res.err)
					}
				}
			}

			// Verify active reservation state BEFORE releasing holds.
			if fail {
				if allowed != 0 {
					t.Fatalf("fail=true: admitted %d of 2 calls; want 0", allowed)
				}
				if resStore.activeCount() != 0 {
					t.Fatalf("fail=true: active reservations = %d; want 0", resStore.activeCount())
				}
			} else {
				if allowed != 1 {
					t.Fatalf("fail=false: admitted %d of 2 concurrent calls (1000 tokens each, cap 1000); want 1", allowed)
				}
				if resStore.activeCount() != 1 {
					t.Fatalf("fail=false: active reservations = %d; want 1", resStore.activeCount())
				}
			}
			for _, h := range holds {
				h.Reconcile()
			}
			if resStore.activeCount() != 0 {
				t.Fatalf("active reservations after reconcile = %d; want 0", resStore.activeCount())
			}
		})
	}
}

func TestUnclassifiedHoldUsesHigherRateRoundedUp(t *testing.T) {
	for _, maxCost := range []float64{0.000001, 0.000002} {
		tr, err := gateway.NewBudgetTracker(gateway.BudgetConfig{
			DefaultTurn: gateway.BudgetLimits{MaxCostUSD: maxCost},
			Pricing:     []gateway.ModelPricing{{Model: "m", InputUSDPerMillionTokens: 0.1, OutputUSDPerMillionTokens: 1.1}},
		}, nil, &gateway.StoreBudgetReader{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tr.SetAtomicReservationStore(newAtomicMemoryReservations(), func() time.Time { return fixedNow }, func() (string, error) { return "cost", nil })
		hold, err := tr.Acquire(t.Context(), gateway.BudgetCheckRequest{Scope: testScope(), TurnID: "t", Model: "m", EstimatedTokens: 1})
		if maxCost < 0.000002 {
			if class, _ := fault.ClassOf(err); class != fault.BudgetExceeded {
				t.Fatalf("sub-micro rounding: %v", err)
			}
		} else if err != nil {
			t.Fatal(err)
		} else {
			hold.Release()
		}
	}
}

func TestBudgetExactFitAcrossUsageAndHolds(t *testing.T) {
	// Scaling the float64 limit by 1e6 produces 248.99999999999997.
	tr, err := gateway.NewBudgetTracker(gateway.BudgetConfig{
		DefaultTurn: gateway.BudgetLimits{MaxCostUSD: 0.000249},
		Pricing:     []gateway.ModelPricing{{Model: "m", OutputUSDPerMillionTokens: 1}},
	}, nil, &gateway.StoreBudgetReader{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	reservations := newAtomicMemoryReservations()
	reservations.usage = []gateway.UsageSummaryRow{{ID: "prior", TurnID: "t", Model: "m", UsageKnown: true, CompletionTokens: 100, TotalTokens: 100}}
	reservations.holds["active"] = gateway.BudgetReservation{ID: "active", State: "active", Scope: testScope(), TurnID: "t", ReservedCostMicros: 100}
	tr.SetAtomicReservationStore(reservations, func() time.Time { return fixedNow }, func() (string, error) { return "new", nil })
	req := gateway.BudgetCheckRequest{Scope: testScope(), TurnID: "t", Model: "m", EstimatedTokens: 50}
	if _, err := tr.Acquire(t.Context(), req); err == nil {
		t.Fatal("admitted a hold one microdollar above the limit")
	} else if class, _ := fault.ClassOf(err); class != fault.BudgetExceeded {
		t.Fatal(err)
	}
	req.EstimatedTokens = 49
	hold, err := tr.Acquire(t.Context(), req)
	if err != nil {
		t.Fatalf("rejected exact fit: %v", err)
	}
	hold.Release()
}

func TestBudgetTracker_FailClosedPersistenceAndIDAllocation(t *testing.T) {
	scope := testScope()

	t.Run("legacy reservation store CreateReservation error fails closed with dependency_unavailable", func(t *testing.T) {
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetReservationStore(
			&failingLegacyReservations{failCreate: errors.New("database unavailable")},
			func() time.Time { return fixedNow },
			func() (string, error) { return "res-1", nil },
		)
		release, err := tracker.CheckAndAcquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:           scope,
			ThreadID:        "thr-1",
			TurnID:          "turn-1",
			EstimatedTokens: 500,
		})
		defer release()
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("err = %v; want dependency_unavailable", err)
		}
	})

	t.Run("nil newIDFn fails closed on atomic reservation store", func(t *testing.T) {
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(newAtomicMemoryReservations(), func() time.Time { return fixedNow }, nil)
		_, err = tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:    scope,
			ThreadID: "thr-1",
			TurnID:   "turn-1",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("err = %v; want dependency_unavailable", err)
		}
	})

	t.Run("failing newIDFn fails closed with dependency_unavailable", func(t *testing.T) {
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultThread: gateway.BudgetLimits{MaxTokens: 1000}},
			nil,
			&gateway.StoreBudgetReader{},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(
			newAtomicMemoryReservations(),
			func() time.Time { return fixedNow },
			func() (string, error) { return "", errors.New("entropy exhausted") },
		)
		_, err = tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			EstimatedTokens: 1000,
			Scope:           scope,
			ThreadID:        "thr-1",
			TurnID:          "turn-1",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("err = %v; want dependency_unavailable", err)
		}
	})

	t.Run("StoreBudgetReservationStore fails closed when Executor or Scanner is nil", func(t *testing.T) {
		sb := gateway.StoreBudgetReservationStore{}
		if _, err := sb.ListActiveReservations(context.Background(), scope, "thr-1", "", "turn-1", fixedNow); err == nil {
			t.Fatal("ListActiveReservations with nil Scanner succeeded; want dependency_unavailable")
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("ListActiveReservations err = %v; want dependency_unavailable", err)
		}
		if err := sb.CreateReservation(context.Background(), gateway.BudgetReservation{ID: "r1", Scope: scope}, fixedNow); err == nil {
			t.Fatal("CreateReservation with nil Executor succeeded; want dependency_unavailable")
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("CreateReservation err = %v; want dependency_unavailable", err)
		}
		if err := sb.CompleteReservation(context.Background(), scope, "r1", "reconciled", fixedNow); err == nil {
			t.Fatal("CompleteReservation with nil Executor succeeded; want dependency_unavailable")
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("CompleteReservation err = %v; want dependency_unavailable", err)
		}
	})
}

func TestBudgetTracker_SingleReconciliationAndPreDispatchRelease(t *testing.T) {
	scope := testScope()

	t.Run("hold reconciles or releases exactly once", func(t *testing.T) {
		resStore := newAtomicMemoryReservations()
		var seq atomic.Int64
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultTurn: gateway.BudgetLimits{MaxTokens: 2000}},
			nil,
			&gateway.StoreBudgetReader{},
			nil,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) {
			if seq.Add(1) == 1 {
				return "res-reconcile", nil
			}
			return "res-release", nil
		})

		h1, err := tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:  scope,
			TurnID: "turn-1",
		})
		if err != nil {
			t.Fatalf("Acquire 1: %v", err)
		}
		h1.Reconcile()
		h1.Reconcile()
		h1.Release()
		if got := resStore.completions("res-reconcile"); len(got) != 1 || got[0] != "reconciled" {
			t.Fatalf("res-reconcile completions = %v; want [reconciled]", got)
		}

		h2, err := tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:  scope,
			TurnID: "turn-1",
		})
		if err != nil {
			t.Fatalf("Acquire 2: %v", err)
		}
		h2.Release()
		h2.Reconcile()
		if got := resStore.completions("res-release"); len(got) != 1 || got[0] != "released" {
			t.Fatalf("res-release completions = %v; want [released]", got)
		}
	})

	t.Run("gateway pre-dispatch secret failure releases reservation instead of reconciling", func(t *testing.T) {
		fake := newFakes()
		fake.secrets.err = errors.New("kms unavailable")
		resStore := newAtomicMemoryReservations()

		cfg := validConfig()
		cfg.Budgets = gateway.BudgetConfig{
			DefaultExecution: gateway.BudgetLimits{MaxTokens: 5000},
		}
		tracker, err := gateway.NewBudgetTracker(cfg.Budgets, cfg.Models, &fakeBudgetReader{store: fake.store}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) {
			return "res-pre-dispatch", nil
		})

		gw, err := gateway.New(
			cfg,
			fake.dependencies(),
			gateway.WithExecutionReader(fake.executions),
			gateway.WithBudgetTracker(tracker),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, err = gw.Invoke(context.Background(), gateway.Invocation{
			Credential: testCredential,
			ProjectID:  testProject,
			Request:    validRequest(),
		})
		if err == nil {
			t.Fatal("Invoke succeeded despite secret error")
		}
		if fake.transport.count() != 0 {
			t.Fatalf("upstream transport calls = %d; want 0", fake.transport.count())
		}
		if got := resStore.stateOf("res-pre-dispatch"); got != "released" {
			t.Fatalf("pre-dispatch abort reservation state = %q; want released", got)
		}
		if got := resStore.completions("res-pre-dispatch"); len(got) != 1 || got[0] != "released" {
			t.Fatalf("pre-dispatch completions = %v; want [released]", got)
		}
	})

	t.Run("gateway dispatched call reconciles reservation once", func(t *testing.T) {
		fake := newFakes()
		fake.transport.handler = func(*http.Request) (*http.Response, error) {
			return fake.transport.reply(http.StatusOK, "application/json", []byte(completionWithUsage(100, 50))), nil
		}
		resStore := newAtomicMemoryReservations()

		cfg := validConfig()
		cfg.Budgets = gateway.BudgetConfig{
			DefaultExecution: gateway.BudgetLimits{MaxTokens: 5000},
		}
		tracker, err := gateway.NewBudgetTracker(cfg.Budgets, cfg.Models, &fakeBudgetReader{store: fake.store}, nil)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) {
			return "res-dispatched", nil
		})

		gw, err := gateway.New(
			cfg,
			fake.dependencies(),
			gateway.WithExecutionReader(fake.executions),
			gateway.WithBudgetTracker(tracker),
		)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gw.Invoke(context.Background(), gateway.Invocation{
			Credential: testCredential,
			ProjectID:  testProject,
			Request:    validRequest(),
		}); err != nil {
			t.Fatalf("Invoke: %v", err)
		}
		if got := resStore.stateOf("res-dispatched"); got != "reconciled" {
			t.Fatalf("dispatched reservation state = %q; want reconciled", got)
		}
		if got := resStore.completions("res-dispatched"); len(got) != 1 || got[0] != "reconciled" {
			t.Fatalf("dispatched completions = %v; want [reconciled]", got)
		}
	})
}

func TestBudgetTracker_ConservativeUnknownUsageAndTighterScopeLimits(t *testing.T) {
	scope := testScope()

	t.Run("uncertain usage row with usage_known=false charges ConservativeUnknownUsageTokens", func(t *testing.T) {
		resStore := newAtomicMemoryReservations()
		resStore.usage = []gateway.UsageSummaryRow{{
			ID:         "u-uncertain-1",
			ThreadID:   "thr-1",
			TurnID:     "turn-1",
			Model:      "openai/gpt-4o",
			Outcome:    gateway.UsageUncertain,
			UsageKnown: false,
			RecordedAt: fixedNow.Add(-time.Minute),
		}}
		events := &fakeBudgetEvents{}
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{DefaultTurn: gateway.BudgetLimits{MaxTokens: gateway.ConservativeUnknownUsageTokens}},
			nil,
			&gateway.StoreBudgetReader{},
			events,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) { return "res-1", nil })

		_, err = tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:    scope,
			ThreadID: "thr-1",
			TurnID:   "turn-1",
			Model:    "openai/gpt-4o",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.BudgetExceeded {
			t.Fatalf("err = %v; want budget_exceeded from conservative unknown usage charge", err)
		}
		evs := events.list()
		if len(evs) != 1 || evs[0].UsedTokens != gateway.ConservativeUnknownUsageTokens || evs[0].ScopeKind != "turn" {
			t.Fatalf("events = %+v; want 1 turn event with UsedTokens=%d", evs, gateway.ConservativeUnknownUsageTokens)
		}
	})

	t.Run("tighter action and execution limits preserved alongside rolling 30-day thread limit", func(t *testing.T) {
		resStore := newAtomicMemoryReservations()
		// One historical row from 35 days ago (outside 30-day thread window, still inside execution!)
		// plus one recent row inside action-1.
		resStore.usage = []gateway.UsageSummaryRow{
			{
				ID:          "u-old-exec",
				ThreadID:    "thr-1",
				ExecutionID: testExecution,
				ActionID:    "act-0",
				Model:       "openai/gpt-4o",
				Outcome:     gateway.UsageSucceeded,
				UsageKnown:  true,
				TotalTokens: 1500,
				RecordedAt:  fixedNow.Add(-35 * 24 * time.Hour),
			},
			{
				ID:          "u-act-1",
				ThreadID:    "thr-1",
				ExecutionID: testExecution,
				ActionID:    "act-1",
				Model:       "openai/gpt-4o",
				Outcome:     gateway.UsageSucceeded,
				UsageKnown:  true,
				TotalTokens: 400,
				RecordedAt:  fixedNow.Add(-time.Hour),
			},
		}
		reader := &fakeBudgetReader{
			actionCtx: map[string]gateway.ExecutionBudgetContext{
				string(testExecution) + "/act-1": {
					ExecutionID: testExecution,
					ThreadID:    "thr-1",
					Pipeline:    gateway.BudgetLimits{MaxTokens: 2000},
					Action:      gateway.BudgetLimits{MaxTokens: 400},
				},
				string(testExecution) + "/act-2": {
					ExecutionID: testExecution,
					ThreadID:    "thr-1",
					Pipeline:    gateway.BudgetLimits{MaxTokens: 1900},
					Action:      gateway.BudgetLimits{MaxTokens: 1000},
				},
			},
		}
		events := &fakeBudgetEvents{}
		tracker, err := gateway.NewBudgetTracker(
			gateway.BudgetConfig{
				DefaultThread:    gateway.BudgetLimits{MaxTokens: 1000},
				ThreadWindowDays: 30,
			},
			nil,
			reader,
			events,
		)
		if err != nil {
			t.Fatal(err)
		}
		tracker.SetAtomicReservationStore(resStore, func() time.Time { return fixedNow }, func() (string, error) { return "res-x", nil })

		// Action 1 hits tighter action limit (400/400) even though thread window only has 400/1000.
		_, err = tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			Scope:       scope,
			ExecutionID: testExecution,
			ActionID:    "act-1",
			Model:       "openai/gpt-4o",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.BudgetExceeded {
			t.Fatalf("act-1 err = %v; want budget_exceeded", err)
		}
		// Action 2 has 0/1000 action usage and 400/1000 thread-window usage,
		// BUT execution total is 1500+400 = 1900 >= 1900 pipeline limit!
		_, err = tracker.Acquire(context.Background(), gateway.BudgetCheckRequest{
			EstimatedTokens: 600,
			Scope:           scope,
			ExecutionID:     testExecution,
			ActionID:        "act-2",
			Model:           "openai/gpt-4o",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.BudgetExceeded {
			t.Fatalf("act-2 err = %v; want budget_exceeded", err)
		}
		evs := events.list()
		if len(evs) != 2 || evs[0].ScopeKind != "action" || evs[1].ScopeKind != "execution" {
			t.Fatalf("events = %+v; want [action, execution]", evs)
		}
	})
}
