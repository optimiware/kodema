package server

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// DefaultThreadInactivitySettleWindow is the substantive inactivity window
	// after which an idle open thread with no active work auto-settles.
	DefaultThreadInactivitySettleWindow = 30 * 24 * time.Hour

	// DefaultThreadSettledPurgeWindow is the retention window after settled_at
	// during which a settled room remains read-only and replayable before purge.
	DefaultThreadSettledPurgeWindow = 30 * 24 * time.Hour

	defaultThreadRetentionSweepInterval = 5 * time.Minute
)

// threadRetentionConfig configures the idempotent, bounded thread inactivity
// settlement and post-settlement purge sweeper.
type threadRetentionConfig struct {
	Store             store.Executor
	Scanner           store.Scanner
	TurnStore         turn.Store
	Bus               thread.ThreadBus
	Scopes            func(context.Context) ([]tenancy.Scope, error)
	Clock             Clock
	Logger            *slog.Logger
	InactivityWindow  time.Duration
	PurgeWindow       time.Duration
	SweepInterval     time.Duration
	MaxThreadsPerPass int
}

// threadRetentionSweeper replaces immediate archive-and-purge with two
// idempotent, crash-safe passes:
//  1. Auto-settle open threads after 30 days of substantive inactivity, refusing
//     to settle across active turns, nonterminal executions, open handoffs, or
//     pending room deliveries.
//  2. Purge settled threads at settled_at + 30 days: ThreadBus.Purge, expire
//     disposable turns and staged delivery payloads (keeping content-free retry
//     receipts, model_usage, metadata, plan/summary, executions, and approvals),
//     and stamp threads.purged_at so late replay cannot repopulate purged history.
type threadRetentionSweeper struct {
	store             store.Executor
	scanner           store.Scanner
	turnStore         turn.Store
	bus               thread.ThreadBus
	scopes            func(context.Context) ([]tenancy.Scope, error)
	clock             Clock
	logger            *slog.Logger
	inactivityWindow  time.Duration
	purgeWindow       time.Duration
	sweepInterval     time.Duration
	maxThreadsPerPass int

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newThreadRetentionSweeper(cfg threadRetentionConfig) (*threadRetentionSweeper, error) {
	switch {
	case cfg.Store == nil:
		return nil, fault.New(fault.InvalidInput, "thread retention sweeper requires a store")
	case cfg.Scanner == nil:
		return nil, fault.New(fault.InvalidInput, "thread retention sweeper requires a scanner")
	case cfg.TurnStore == nil:
		return nil, fault.New(fault.InvalidInput, "thread retention sweeper requires a turn store")
	case cfg.Bus == nil:
		return nil, fault.New(fault.InvalidInput, "thread retention sweeper requires a thread bus")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "thread retention sweeper requires a clock")
	}
	inactivity := cfg.InactivityWindow
	if inactivity <= 0 {
		inactivity = DefaultThreadInactivitySettleWindow
	}
	purge := cfg.PurgeWindow
	if purge <= 0 {
		purge = DefaultThreadSettledPurgeWindow
	}
	interval := cfg.SweepInterval
	if interval <= 0 {
		interval = defaultThreadRetentionSweepInterval
	}
	maxPerPass := cfg.MaxThreadsPerPass
	if maxPerPass <= 0 {
		maxPerPass = 100
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &threadRetentionSweeper{
		store:             cfg.Store,
		scanner:           cfg.Scanner,
		turnStore:         cfg.TurnStore,
		bus:               cfg.Bus,
		scopes:            cfg.Scopes,
		clock:             cfg.Clock,
		logger:            logger,
		inactivityWindow:  inactivity,
		purgeWindow:       purge,
		sweepInterval:     interval,
		maxThreadsPerPass: maxPerPass,
		ctx:               ctx,
		cancel:            cancel,
	}
	s.wg.Add(1)
	go s.loop()
	return s, nil
}

func (s *threadRetentionSweeper) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() { s.cancel() })
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *threadRetentionSweeper) loop() {
	defer s.wg.Done()
	ticker := time.NewTicker(s.sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(s.ctx, 30*time.Second)
			_, _, _ = s.SweepOnce(sweepCtx)
			cancel()
		}
	}
}

// SweepOnce runs one bounded pass of inactivity auto-settlement and
// post-settlement purge across all known scopes. Returns (settledCount, purgedCount, err).
func (s *threadRetentionSweeper) SweepOnce(ctx context.Context) (int, int, error) {
	if s == nil || s.scopes == nil {
		return 0, 0, nil
	}
	scopes, err := s.scopes(ctx)
	if err != nil {
		return 0, 0, err
	}
	now := s.clock.Now().UTC()
	var settledCount, purgedCount int
	for _, scope := range scopes {
		if !scope.ProjectScoped() {
			continue
		}
		st, err := s.sweepScopeInactivity(ctx, scope, now)
		if err != nil {
			s.logger.Warn("thread inactivity settlement sweep failed", "tenant_id", string(scope.TenantID), "project_id", string(scope.ProjectID), "error", err)
		}
		settledCount += st

		pg, err := s.sweepScopePurge(ctx, scope, now)
		if err != nil {
			s.logger.Warn("thread retention purge sweep failed", "tenant_id", string(scope.TenantID), "project_id", string(scope.ProjectID), "error", err)
		}
		purgedCount += pg
	}
	return settledCount, purgedCount, nil
}

func (s *threadRetentionSweeper) sweepScopeInactivity(ctx context.Context, scope tenancy.Scope, now time.Time) (int, error) {
	cutoff := now.Add(-s.inactivityWindow)
	page, err := s.scanner.Query(ctx, scope, store.ScanQuery{
		Table:   "threads",
		Equals:  map[string]any{"state": string(thread.StateOpen)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   s.maxThreadsPerPass,
	})
	if err != nil {
		return 0, err
	}
	settled := 0
	for _, row := range page.Rows {
		threadIDStr, _ := row.Values["id"].(string)
		if threadIDStr == "" {
			continue
		}
		threadID := id.ThreadID(threadIDStr)
		lastAct, hasLastAct := row.Values["last_activity_at"].(time.Time)
		if !hasLastAct || lastAct.IsZero() {
			lastAct, _ = row.Values["created_at"].(time.Time)
		}
		if lastAct.IsZero() || lastAct.After(cutoff) {
			continue
		}
		// Never auto-settle across unresolved questions/handoffs, active turns,
		// nonterminal executions, or pending room deliveries!
		if row.Values["question_id"] != nil {
			continue
		}
		if blocked, checkErr := s.threadHasActiveWork(ctx, scope, threadID); checkErr != nil || blocked {
			continue
		}
		lifecycleVer, _ := row.Values["lifecycle_version"].(int64)
		expect := map[string]any{
			"state":             string(thread.StateOpen),
			"lifecycle_version": lifecycleVer,
		}
		if hasLastAct && !lastAct.IsZero() {
			expect["last_activity_at"] = lastAct
		}
		if _, err := s.store.Execute(ctx, scope, store.Unit{
			Writes: []store.Write{{
				Table:  "threads",
				ID:     threadIDStr,
				Expect: expect,
				Values: map[string]any{
					"state":             string(thread.StateSettled),
					"lifecycle_version": lifecycleVer + 1,
					"settled_at":        now,
					"settled_reason":    "inactive_30d",
				},
			}},
		}); err != nil {
			// Concurrent new activity changed last_activity_at or lifecycle_version; skip cleanly.
			continue
		}
		settled++
	}
	return settled, nil
}

func (s *threadRetentionSweeper) threadHasActiveWork(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (bool, error) {
	// 1. Active turns (queued or running).
	activeTurns, err := s.turnStore.ListTurns(ctx, scope, turn.ListFilter{
		ThreadID:   threadID,
		ActiveOnly: true,
		Limit:      1,
	})
	if err != nil {
		return true, err
	}
	if len(activeTurns) > 0 {
		return true, nil
	}
	// 2. Pending room deliveries.
	pendingDeliveries, err := s.turnStore.ListPendingDeliveries(ctx, scope, threadID, 1)
	if err != nil {
		return true, err
	}
	if len(pendingDeliveries) > 0 {
		return true, nil
	}
	// 3. Open scoped handoffs.
	handoffs, err := s.scanner.Query(ctx, scope, store.ScanQuery{
		Table:   store.ThreadHandoffsTable,
		Equals:  map[string]any{"thread_id": string(threadID), "state": "open"},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return true, err
	}
	if len(handoffs.Rows) > 0 {
		return true, nil
	}
	// 4. Any nonterminal execution on this thread.
	execPage, err := s.scanner.Query(ctx, scope, store.ScanQuery{
		Table:   "executions",
		Equals:  map[string]any{"thread_id": string(threadID)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return true, err
	}
	for _, row := range execPage.Rows {
		st, _ := row.Values["state"].(string)
		if !engine.ExecutionState(st).Terminal() {
			return true, nil
		}
	}
	return false, nil
}

func (s *threadRetentionSweeper) sweepScopePurge(ctx context.Context, scope tenancy.Scope, now time.Time) (int, error) {
	cutoff := now.Add(-s.purgeWindow)
	purged := 0
	for _, settledState := range []thread.State{thread.StateSettled, thread.StateDone, thread.StateCancelled} {
		page, err := s.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   "threads",
			Equals:  map[string]any{"state": string(settledState)},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   s.maxThreadsPerPass,
		})
		if err != nil {
			return purged, err
		}
		for _, row := range page.Rows {
			if row.Values["purged_at"] != nil {
				continue
			}
			threadIDStr, _ := row.Values["id"].(string)
			if threadIDStr == "" {
				continue
			}
			settledAt, ok := row.Values["settled_at"].(time.Time)
			if !ok || settledAt.IsZero() {
				continue
			}
			if settledAt.After(cutoff) {
				continue
			}
			if err := s.PurgeThreadNow(ctx, scope, id.ThreadID(threadIDStr), settledState, row); err != nil {
				s.logger.Warn("thread purge step deferred", "thread_id", threadIDStr, "error", err)
				continue
			}
			purged++
		}
	}
	return purged, nil
}

// PurgeThreadNow executes the idempotent 3-step purge for one settled thread
// past its retention window:
//  1. Purge the exact JetStream room via ThreadBus.Purge
//  2. Delete disposable turns and clear staged delivery payload bytes (keeping
//     content-free retry receipts, model_usage, thread metadata, plan/summary,
//     executions, and approvals)
//  3. Stamp threads.purged_at so late replay never repopulates purged history
//
// Safe to retry if the broker is unavailable or the process dies between steps.
func (s *threadRetentionSweeper) PurgeThreadNow(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	state thread.State,
	row store.Row,
) error {
	room := thread.Room{Scope: scope, ThreadID: threadID}
	if err := s.bus.Purge(ctx, room); err != nil {
		return fmt.Errorf("purge room %s: %w", threadID, err)
	}
	now := s.clock.Now().UTC()
	if err := s.turnStore.PurgeThreadTurnsAndDeliveries(ctx, scope, threadID, now); err != nil {
		return fmt.Errorf("purge turns/deliveries for %s: %w", threadID, err)
	}
	lifecycleVer, _ := row.Values["lifecycle_version"].(int64)
	_, err := s.store.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table: "threads",
			ID:    string(threadID),
			Expect: map[string]any{
				"state":             string(state),
				"lifecycle_version": lifecycleVer,
			},
			Values: map[string]any{
				"purged_at": now,
			},
		}},
	})
	return err
}
