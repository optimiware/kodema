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

	retryMu    sync.Mutex
	retryPurge map[thread.Room]time.Time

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
		retryPurge:        make(map[thread.Room]time.Time),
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
	purgedCount += s.drainRetryPurges(ctx, now)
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
		// Re-read authoritative row so stale scan snapshots never override new activity.
		freshRow, readErr := s.store.Read(ctx, scope, "threads", threadIDStr)
		if readErr != nil {
			continue
		}
		if st, _ := freshRow.Values["state"].(string); thread.State(st) != thread.StateOpen {
			continue
		}
		if freshRow.Values["purged_at"] != nil {
			continue
		}
		lastAct, hasLastAct := freshRow.Values["last_activity_at"].(time.Time)
		effectiveAct := lastAct
		if !hasLastAct || lastAct.IsZero() {
			effectiveAct, _ = freshRow.Values["created_at"].(time.Time)
		}
		if effectiveAct.IsZero() || effectiveAct.After(cutoff) {
			continue
		}
		// Never auto-settle across unresolved questions/handoffs, active turns,
		// nonterminal executions, or pending room deliveries!
		if freshRow.Values["question_id"] != nil {
			continue
		}
		if blocked, checkErr := s.threadHasActiveWork(ctx, scope, threadID); checkErr != nil || blocked {
			continue
		}
		lifecycleVer, _ := freshRow.Values["lifecycle_version"].(int64)
		contentVer, hasContentVer := freshRow.Values["content_version"].(int64)
		nextAdmissionSeq, hasAdmissionSeq := freshRow.Values["next_admission_seq"].(int64)
		expect := map[string]any{
			"state":             string(thread.StateOpen),
			"lifecycle_version": lifecycleVer,
			"question_id":       nil,
			"purged_at":         nil,
		}
		if hasContentVer {
			expect["content_version"] = contentVer
		}
		if hasAdmissionSeq {
			expect["next_admission_seq"] = nextAdmissionSeq
		}
		if hasLastAct && !lastAct.IsZero() {
			expect["last_activity_at"] = lastAct
		} else {
			expect["last_activity_at"] = nil
		}
		writerExec, _ := freshRow.Values["writer_execution_id"].(string)
		if writerExec == "" {
			expect["writer_execution_id"] = nil
		} else {
			expect["writer_execution_id"] = writerExec
		}
		if _, err := s.store.Execute(ctx, scope, store.Unit{
			Locks: []store.Lock{{
				Table:  "threads",
				IDs:    []string{threadIDStr},
				Expect: expect,
			}},
			Writes: []store.Write{{
				Table:  "threads",
				ID:     threadIDStr,
				Expect: expect,
				Values: map[string]any{
					"state":               string(thread.StateSettled),
					"lifecycle_version":   lifecycleVer + 1,
					"writer_execution_id": nil,
					"settled_at":          now,
					"settled_reason":      "inactive_30d",
				},
			}},
		}); err != nil {
			// Concurrent new activity changed lifecycle_version, content_version,
			// next_admission_seq, last_activity_at, or writer_execution_id; skip cleanly.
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

// PurgeThreadNow executes the fenced 3-step purge for one settled thread past
// its retention window:
//  1. Re-verify durable state (settled/done/cancelled, settled_at <= cutoff,
//     purged_at IS NULL, matching lifecycle_version, no active work) and
//     atomically stamp threads.purged_at FIRST via CAS so a concurrent reopen
//     cannot race room destruction and a reopened thread can never be wiped by
//     an old purge job.
//  2. Purge the exact JetStream room via ThreadBus.Purge
//  3. Delete disposable turns and clear staged delivery payload bytes (keeping
//     content-free retry receipts, model_usage, thread metadata, plan/summary,
//     executions, and approvals)
func (s *threadRetentionSweeper) PurgeThreadNow(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	state thread.State,
	row store.Row,
) error {
	now := s.clock.Now().UTC()
	cutoff := now.Add(-s.purgeWindow)

	fresh, err := s.store.Read(ctx, scope, "threads", string(threadID))
	if err != nil {
		return err
	}
	if fresh.Values["purged_at"] != nil {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q is already purged", threadID))
	}
	curStateText, _ := fresh.Values["state"].(string)
	curState := thread.State(curStateText)
	if curState != thread.StateSettled && curState != thread.StateDone && curState != thread.StateCancelled {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q state %q is not eligible for purge", threadID, curState))
	}
	if state != "" && curState != state {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q state changed from %q to %q before purge", threadID, state, curState))
	}
	curSettledAt, ok := fresh.Values["settled_at"].(time.Time)
	if !ok || curSettledAt.IsZero() || curSettledAt.After(cutoff) {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q is no longer past retention cutoff", threadID))
	}
	curLifecycleVer, _ := fresh.Values["lifecycle_version"].(int64)
	if expectedVer, ok := row.Values["lifecycle_version"].(int64); ok && expectedVer > 0 && curLifecycleVer != expectedVer {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q lifecycle_version changed from %d to %d before purge", threadID, expectedVer, curLifecycleVer))
	}
	if blocked, checkErr := s.threadHasActiveWork(ctx, scope, threadID); checkErr != nil {
		return checkErr
	} else if blocked {
		return fault.New(fault.VersionConflict, fmt.Sprintf("thread %q has active work and cannot be purged", threadID))
	}

	// Fence FIRST in durable store so a concurrent reopen fails closed before
	// any room or turn data is deleted (and conversely, if reopen already won,
	// this CAS fails and the reopened room is untouched).
	expect := map[string]any{
		"state":             string(curState),
		"lifecycle_version": curLifecycleVer,
		"settled_at":        curSettledAt,
		"purged_at":         nil,
	}
	if _, err := s.store.Execute(ctx, scope, store.Unit{
		Locks: []store.Lock{{
			Table:  "threads",
			IDs:    []string{string(threadID)},
			Expect: expect,
		}},
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Expect: expect,
			Values: map[string]any{
				"purged_at": now,
			},
		}},
	}); err != nil {
		return err
	}

	room := thread.Room{Scope: scope, ThreadID: threadID}
	if err := s.finishPurgeCleanup(ctx, room, now); err != nil {
		s.recordRetryPurge(room, now)
		return err
	}
	return nil
}

func (s *threadRetentionSweeper) finishPurgeCleanup(ctx context.Context, room thread.Room, at time.Time) error {
	if err := s.bus.Purge(ctx, room); err != nil {
		return fmt.Errorf("purge room %s: %w", room.ThreadID, err)
	}
	if err := s.turnStore.PurgeThreadTurnsAndDeliveries(ctx, room.Scope, room.ThreadID, at); err != nil {
		return fmt.Errorf("purge turns/deliveries for %s: %w", room.ThreadID, err)
	}
	return nil
}

func (s *threadRetentionSweeper) recordRetryPurge(room thread.Room, at time.Time) {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	if s.retryPurge == nil {
		s.retryPurge = make(map[thread.Room]time.Time)
	}
	s.retryPurge[room] = at
}

func (s *threadRetentionSweeper) drainRetryPurges(ctx context.Context, now time.Time) int {
	s.retryMu.Lock()
	if len(s.retryPurge) == 0 {
		s.retryMu.Unlock()
		return 0
	}
	pending := make([]thread.Room, 0, len(s.retryPurge))
	for room := range s.retryPurge {
		pending = append(pending, room)
	}
	s.retryMu.Unlock()

	completed := 0
	for _, room := range pending {
		if err := s.finishPurgeCleanup(ctx, room, now); err != nil {
			s.logger.Warn("deferred thread purge cleanup retry failed", "thread_id", room.ThreadID, "error", err)
			continue
		}
		s.retryMu.Lock()
		delete(s.retryPurge, room)
		s.retryMu.Unlock()
		completed++
	}
	return completed
}
