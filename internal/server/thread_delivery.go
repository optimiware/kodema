package server

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultDeliverySweepInterval = 2 * time.Second
	defaultDeliveryDrainTimeout  = 10 * time.Second
	defaultDeliveryNotifyQueue   = 256
)

// threadDeliveryConfig configures the crash-safe room publication drainer and
// turn deadline reaper.
type threadDeliveryConfig struct {
	Bus           thread.ThreadBus
	Store         turn.Store
	Turns         *turn.Service
	Clock         Clock
	Logger        *slog.Logger
	SweepInterval time.Duration
	OnDelivered   func(scope tenancy.Scope, threadID id.ThreadID)
}

// threadDeliveryCoordinator drains Postgres-committed room publication intents
// into JetStream in strict per-room admission order, reconciles ambiguous acks
// against retained room frames even beyond JetStream's DuplicateWindow, clears
// staged payload bytes on confirmation, and periodically reaps expired turns
// without requiring NATS.
type threadDeliveryCoordinator struct {
	bus           thread.ThreadBus
	store         turn.Store
	turns         *turn.Service
	clock         Clock
	logger        *slog.Logger
	sweepInterval time.Duration
	onDelivered   func(scope tenancy.Scope, threadID id.ThreadID)

	ctx    context.Context
	cancel context.CancelFunc

	roomMu sync.Mutex
	rooms  map[thread.Room]*sync.Mutex

	notifyCh  chan thread.Room
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newThreadDeliveryCoordinator(cfg threadDeliveryConfig) (*threadDeliveryCoordinator, error) {
	switch {
	case cfg.Bus == nil:
		return nil, fault.New(fault.InvalidInput, "thread delivery coordinator requires a thread bus")
	case cfg.Store == nil:
		return nil, fault.New(fault.InvalidInput, "thread delivery coordinator requires a turn store")
	case cfg.Turns == nil:
		return nil, fault.New(fault.InvalidInput, "thread delivery coordinator requires a turn service")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "thread delivery coordinator requires a clock")
	}
	interval := cfg.SweepInterval
	if interval <= 0 {
		interval = defaultDeliverySweepInterval
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	coord := &threadDeliveryCoordinator{
		bus:           cfg.Bus,
		store:         cfg.Store,
		turns:         cfg.Turns,
		clock:         cfg.Clock,
		logger:        logger,
		sweepInterval: interval,
		onDelivered:   cfg.OnDelivered,
		ctx:           ctx,
		cancel:        cancel,
		rooms:         make(map[thread.Room]*sync.Mutex),
		notifyCh:      make(chan thread.Room, defaultDeliveryNotifyQueue),
	}
	coord.wg.Add(1)
	go coord.loop()
	return coord, nil
}

// Notify signals the background drainer to drain pending deliveries for
// (scope, threadID). Never blocks callers.
func (c *threadDeliveryCoordinator) Notify(scope tenancy.Scope, threadID id.ThreadID) {
	if c == nil || !scope.ProjectScoped() || threadID == "" {
		return
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
	select {
	case c.notifyCh <- room:
	default:
	}
}

// Close stops the background loop and waits for in-flight drains to exit.
func (c *threadDeliveryCoordinator) Close(ctx context.Context) error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.cancel()
	})
	done := make(chan struct{})
	go func() {
		c.wg.Wait()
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

func (c *threadDeliveryCoordinator) roomLock(room thread.Room) *sync.Mutex {
	c.roomMu.Lock()
	defer c.roomMu.Unlock()
	mu, ok := c.rooms[room]
	if !ok {
		mu = &sync.Mutex{}
		c.rooms[room] = mu
	}
	return mu
}

// DeliverNow drains pending deliveries for (scope, threadID) synchronously and
// reports the resulting delivery status and broker sequence for frameID.
// Broker unavailability does NOT return an error: it leaves the delivery
// pending for automatic retry and returns ("pending", 0, nil).
func (c *threadDeliveryCoordinator) DeliverNow(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	frameID string,
) (uint64, string, error) {
	if c == nil {
		return 0, api.ThreadDeliveryStatusPending, nil
	}
	_ = c.DrainRoom(ctx, thread.Room{Scope: scope, ThreadID: threadID})
	dlv, found, err := c.store.GetDeliveryByFrame(ctx, scope, threadID, frameID)
	if err != nil {
		return 0, "", err
	}
	if !found {
		return 0, api.ThreadDeliveryStatusPending, nil
	}
	if dlv.State == turn.DeliveryStateDelivered {
		return dlv.BrokerSeq, api.ThreadDeliveryStatusDelivered, nil
	}
	return 0, api.ThreadDeliveryStatusPending, nil
}

// DrainRoom drains all pending deliveries for room in strict admission_order.
// On any broker failure, it records the attempt error (so the next retry
// performs retained-room reconciliation beyond JetStream's dedup window) and
// stops advancing later frames in that room until the head succeeds.
func (c *threadDeliveryCoordinator) DrainRoom(ctx context.Context, room thread.Room) error {
	if c == nil {
		return nil
	}
	if err := room.Validate(); err != nil {
		return err
	}
	mu := c.roomLock(room)
	mu.Lock()
	defer mu.Unlock()

	pending, err := c.store.ListPendingDeliveries(ctx, room.Scope, room.ThreadID, 100)
	if err != nil {
		return err
	}
	for _, dlv := range pending {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := c.deliverOne(ctx, room, dlv); err != nil {
			return err
		}
	}
	return nil
}

func (c *threadDeliveryCoordinator) deliverOne(ctx context.Context, room thread.Room, dlv turn.Delivery) error {
	if dlv.State != turn.DeliveryStatePending {
		return nil
	}
	if dlv.Payload == nil {
		// Corrupted or already-cleared payload without delivered state; inspect room.
		if seq, ok, err := c.reconcileRetainedFrame(ctx, room, dlv); err == nil && ok {
			return c.finishDelivery(ctx, dlv, seq)
		}
		return fault.New(fault.InternalFailure, fmt.Sprintf("pending delivery %q has no staged payload", dlv.ID))
	}

	// Ambiguous ack reconciliation: if a prior attempt may have reached the
	// broker without a recorded ack (including after JetStream's 1h
	// DuplicateWindow has elapsed!), inspect retained room history before
	// publishing again so we never duplicate a logical frame or conflate
	// a different payload.
	if dlv.Attempts > 0 {
		seq, found, err := c.reconcileRetainedFrame(ctx, room, dlv)
		if err != nil {
			_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
			return err
		}
		if found {
			return c.finishDelivery(ctx, dlv, seq)
		}
	}

	pubRes, err := c.bus.PublishFrame(ctx, room, *dlv.Payload)
	if err != nil {
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}
	return c.finishDelivery(ctx, dlv, pubRes.Seq)
}

func (c *threadDeliveryCoordinator) finishDelivery(ctx context.Context, dlv turn.Delivery, brokerSeq uint64) error {
	if err := c.turns.MarkDelivered(ctx, dlv, brokerSeq); err != nil {
		// Mark that an attempt succeeded on broker so any retry reconciles
		// against retained history rather than re-publishing.
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}
	if c.onDelivered != nil {
		c.onDelivered(dlv.Scope, dlv.ThreadID)
	}
	return nil
}

// reconcileRetainedFrame scans retained frames in room to find an already
// accepted copy of dlv.FrameID whose author, kind, and body match the
// authoritative delivery payload. Never silently acknowledges a mismatched
// payload.
func (c *threadDeliveryCoordinator) reconcileRetainedFrame(
	ctx context.Context,
	room thread.Room,
	dlv turn.Delivery,
) (uint64, bool, error) {
	frames, err := c.bus.ReadFrames(ctx, room, 0, thread.MaxRoomMessages)
	if err != nil {
		return 0, false, err
	}
	for _, f := range frames {
		if f.ID != dlv.FrameID {
			continue
		}
		if dlv.Payload != nil {
			if f.Author != dlv.Payload.Author || f.Kind != dlv.Payload.Kind || f.Body != dlv.Payload.Body {
				return 0, false, fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q in room %q does not match staged delivery payload", dlv.FrameID, room.ThreadID))
			}
		}
		return f.Seq, true, nil
	}
	return 0, false, nil
}

// SweepOnce drains all pending deliveries across all scopes and reaps expired
// turns. Safe to call in deterministic tests or background loops.
func (c *threadDeliveryCoordinator) SweepOnce(ctx context.Context) {
	if c == nil {
		return
	}
	// Always reap expired turns first (must work even when NATS is down!).
	if _, err := c.turns.ReapExpired(ctx); err != nil && ctx.Err() == nil {
		c.logger.Warn("turn deadline reaper sweep failed", "error", err)
	}

	pending, err := c.store.ListAllPendingDeliveries(ctx, 200)
	if err != nil {
		if ctx.Err() == nil {
			c.logger.Warn("pending thread delivery scan failed", "error", err)
		}
		return
	}
	seen := make(map[thread.Room]struct{})
	for _, dlv := range pending {
		room := thread.Room{Scope: dlv.Scope, ThreadID: dlv.ThreadID}
		if _, ok := seen[room]; ok {
			continue
		}
		seen[room] = struct{}{}
		drainCtx, cancel := context.WithTimeout(ctx, defaultDeliveryDrainTimeout)
		if err := c.DrainRoom(drainCtx, room); err != nil && ctx.Err() == nil {
			c.logger.Debug("pending thread delivery drain deferred",
				"tenant_id", string(room.Scope.TenantID),
				"project_id", string(room.Scope.ProjectID),
				"thread_id", string(room.ThreadID),
				"error", err)
		}
		cancel()
	}
}

func (c *threadDeliveryCoordinator) loop() {
	defer c.wg.Done()
	ticker := time.NewTicker(c.sweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.ctx.Done():
			return
		case room := <-c.notifyCh:
			drainCtx, cancel := context.WithTimeout(c.ctx, defaultDeliveryDrainTimeout)
			_ = c.DrainRoom(drainCtx, room)
			cancel()
		case <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(c.ctx, defaultDeliveryDrainTimeout)
			c.SweepOnce(sweepCtx)
			cancel()
		}
	}
}
