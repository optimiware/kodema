package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultThreadSettlerWorkers   = 4
	defaultThreadSettlerQueueSize = 256
	defaultThreadSettleTimeout    = 30 * time.Second

	threadSystemEventMetaKey = "system_event"
	threadSystemEventSettled = "thread.settled"
)

// threadSettlerConfig supplies the dependencies for the post-commit idempotent
// thread room settler.
type threadSettlerConfig struct {
	Bus       thread.ThreadBus
	Tasks     threadEntityReader
	Store     store.Executor
	Clock     Clock
	Logger    *slog.Logger
	Workers   int
	QueueSize int
}

type settleJob struct {
	room  thread.Room
	state thread.State
}

// threadSettler stamps settled_at/settled_reason via CAS and broadcasts the
// final deterministic settled decision frame while leaving settled rooms
// replayable in JetStream until retention purge (settled_at + 30 days).
//
// It is triggered asynchronously post-commit from all three task settlement
// paths (thread.complete, thread.cancel, and taskSettlement/thread.Progress), never
// blocks or rolls back Postgres task transitions, and converges idempotently
// across multiple replicas.
type threadSettler struct {
	bus    thread.ThreadBus
	tasks  threadEntityReader
	store  store.Executor
	clock  Clock
	logger *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu       sync.Mutex
	closed   bool
	inFlight map[thread.Room]struct{}
	pending  map[thread.Room]thread.State
	queue    chan settleJob

	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newThreadSettler(cfg threadSettlerConfig) (*threadSettler, error) {
	switch {
	case cfg.Bus == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a thread bus")
	case cfg.Tasks == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a task reader")
	case cfg.Store == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a store executor")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "thread settler requires a clock")
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultThreadSettlerWorkers
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultThreadSettlerQueueSize
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	settler := &threadSettler{
		bus:      cfg.Bus,
		tasks:    cfg.Tasks,
		store:    cfg.Store,
		clock:    cfg.Clock,
		logger:   logger,
		ctx:      ctx,
		cancel:   cancel,
		inFlight: make(map[thread.Room]struct{}),
		pending:  make(map[thread.Room]thread.State),
		queue:    make(chan settleJob, queueSize),
	}
	for range workers {
		settler.wg.Add(1)
		go settler.worker()
	}
	return settler, nil
}

// Trigger schedules asynchronous thread room settlement for one terminal task.
// It never blocks the caller and coalesces duplicate triggers for the same
// (scope, threadID) while a settlement is already queued or in flight.
func (s *threadSettler) Trigger(scope tenancy.Scope, threadID id.ThreadID, state thread.State) {
	if s == nil {
		return
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
	if err := room.Validate(); err != nil {
		return
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if _, active := s.inFlight[room]; active {
		s.pending[room] = state
		s.mu.Unlock()
		return
	}
	s.inFlight[room] = struct{}{}
	select {
	case s.queue <- settleJob{room: room, state: state}:
		s.mu.Unlock()
	default:
		delete(s.inFlight, room)
		s.mu.Unlock()
		s.logger.Warn("thread settlement queue full; dropping settlement trigger",
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"thread_id", string(threadID))
	}
}

// Close stops accepting new settlement triggers, drains queued work (or cancels
// if ctx expires), and waits for all worker goroutines to exit cleanly.
func (s *threadSettler) Close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		s.mu.Lock()
		s.closed = true
		close(s.queue)
		s.mu.Unlock()
	})

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.cancel()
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
		s.cancel()
		<-done
		return ctx.Err()
	}
}

func (s *threadSettler) worker() {
	defer s.wg.Done()
	for job := range s.queue {
		current := job
		for {
			runCtx, cancel := context.WithTimeout(s.ctx, defaultThreadSettleTimeout)
			if err := s.SettleNow(runCtx, current.room.Scope, current.room.ThreadID, current.state); err != nil && s.ctx.Err() == nil {
				s.logger.Warn("thread room settlement failed",
					"tenant_id", string(current.room.Scope.TenantID),
					"project_id", string(current.room.Scope.ProjectID),
					"thread_id", string(current.room.ThreadID),
					"error", err)
			}
			cancel()

			s.mu.Lock()
			nextState, rerun := s.pending[current.room]
			if rerun && !s.closed && s.ctx.Err() == nil {
				delete(s.pending, current.room)
				current.state = nextState
				s.mu.Unlock()
				continue
			}
			delete(s.pending, current.room)
			delete(s.inFlight, current.room)
			s.mu.Unlock()
			break
		}
	}
}

// SettleNow marks a settled thread's room read-only by ensuring settled_at is
// recorded and publishing one deterministic settled decision frame so live SSE
// subscribers observe settlement. It does NOT create new immutable KV room
// archives and does NOT immediately purge the room: settled rooms remain
// read-only and replayable in JetStream until threadRetentionSweeper purges
// them at settled_at + 30 days.
func (s *threadSettler) SettleNow(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, state thread.State) error {
	if s == nil {
		return fault.New(fault.InternalFailure, "thread settler is nil")
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
	if err := room.Validate(); err != nil {
		return err
	}

	// 1. Read authoritative task state from durable store.
	taskView, err := s.tasks.Get(ctx, scope, threadID)
	if err != nil {
		return err
	}
	if taskView.Scope != scope {
		return fault.New(fault.NotFound, "task is not present in this scope")
	}
	if !isTaskSettled(taskView.State) {
		return nil
	}
	resolvedState := taskView.State
	if !resolvedState.Valid() && isTaskSettled(state) {
		resolvedState = state
	}

	now := s.clock.Now().UTC()
	// 2. Ensure settled_at is stamped for the 30-day retention purge sweeper.
	// If the CAS fails (e.g. thread reopened concurrently), abort WITHOUT
	// publishing a misleading thread.settled decision frame.
	if taskView.SettledAt == nil && s.store != nil {
		if _, err := s.store.Execute(ctx, scope, store.Unit{
			Locks: []store.Lock{{
				Table: "threads",
				IDs:   []string{string(threadID)},
				Expect: map[string]any{
					"state":             string(taskView.State),
					"lifecycle_version": int64(taskView.LifecycleVersion),
				},
			}},
			Writes: []store.Write{{
				Table: "threads",
				ID:    string(threadID),
				Expect: map[string]any{
					"state":             string(taskView.State),
					"lifecycle_version": int64(taskView.LifecycleVersion),
				},
				Values: map[string]any{
					"settled_at": now,
				},
			}},
		}); err != nil {
			if class, ok := fault.ClassOf(err); ok && (class == fault.VersionConflict || class == fault.NotFound) {
				return nil
			}
			return err
		}
	}

	// Re-verify the thread is still settled at the exact lifecycle version
	// before publishing the settled decision frame so a concurrent reopen never
	// receives a stale thread.settled frame.
	latest, err := s.tasks.Get(ctx, scope, threadID)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return nil
		}
		return err
	}
	if latest.Scope != scope || !isTaskSettled(latest.State) || latest.LifecycleVersion != taskView.LifecycleVersion {
		return nil
	}
	if s.store != nil && latest.SettledAt == nil {
		return nil
	}

	// 3. Publish final settled decision frame (best-effort, deterministic ID)
	// so live subscribers observe settlement cleanly while the room remains
	// replayable in JetStream until settled_at + 30 days.
	summaryBody := fmt.Sprintf("Thread settled (%s); room is read-only until retention purge.", resolvedState)
	s.publishSettledDecision(ctx, room, taskView.LifecycleVersion, resolvedState, now, summaryBody)
	return nil
}

func (s *threadSettler) publishSettledDecision(
	ctx context.Context,
	room thread.Room,
	lifecycleVersion uint64,
	state thread.State,
	now time.Time,
	body string,
) {
	frame := thread.Frame{
		ID:     settledDecisionFrameID(room.ThreadID, lifecycleVersion),
		TS:     now,
		Kind:   thread.KindDecision,
		Author: thread.SystemAuthor,
		Body:   body,
		Meta: map[string]string{
			"verdict":                "settled",
			"state":                  string(state),
			"lifecycle_version":      strconv.FormatUint(lifecycleVersion, 10),
			threadSystemEventMetaKey: threadSystemEventSettled,
		},
	}
	if _, err := s.bus.PublishFrame(ctx, room, frame); err != nil {
		s.logger.Warn("thread settled decision frame publish failed",
			"tenant_id", string(room.Scope.TenantID),
			"project_id", string(room.Scope.ProjectID),
			"thread_id", string(room.ThreadID),
			"error", err)
	}
}

func threadArchiveMessageIDPrefix(scope tenancy.Scope, threadID id.ThreadID) string {
	hasher := sha256.New()
	hasher.Write([]byte("task-message:thread-archive:"))
	hasher.Write([]byte(scope.TenantID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(scope.ProjectID))
	hasher.Write([]byte{0})
	hasher.Write([]byte(threadID))
	sum := hasher.Sum(nil)
	return "tmsg-thread-archive-" + hex.EncodeToString(sum[:12]) + "-v"
}

func threadArchiveMessageID(scope tenancy.Scope, threadID id.ThreadID, lifecycleVersion uint64) string {
	return threadArchiveMessageIDPrefix(scope, threadID) + strconv.FormatUint(lifecycleVersion, 10)
}

func settledDecisionFrameID(threadID id.ThreadID, lifecycleVersion uint64) string {
	candidate := fmt.Sprintf("settled-%s-v%d", threadID, lifecycleVersion)
	if len(candidate) <= thread.MaxIDBytes {
		return candidate
	}
	sum := sha256.Sum256([]byte(candidate))
	return "settled-" + hex.EncodeToString(sum[:16])
}
