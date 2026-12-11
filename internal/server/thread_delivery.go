package server

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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
	defaultDeliverySweepInterval      = 2 * time.Second
	defaultDeliveryDrainTimeout       = 10 * time.Second
	defaultDeliveryLeaseDuration      = 10 * time.Second
	defaultDeliveryNotifyQueue        = 256
	deliveryLeaseContentionMaxRetries = 5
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

// DrainRoom drains all pending deliveries for room in strict head-of-line
// admission_order. Across replicas, each head delivery is serialized with a
// short-lived optimistic DB lease (when supported by the store) and ALWAYS
// reconciled against retained room history before publishing so crashes before
// recording attempts or acks never duplicate a logical frame or reorder frames.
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

	leaseStore, hasLeaseStore := c.store.(turn.DeliveryLeaseStore)
	var (
		lastContendedID string
		contentionCount int
	)

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Always fetch the single head-of-line pending delivery so rooms with
		// >100 pending rows drain completely and no later frame can ever
		// overtake an undelivered predecessor.
		pending, err := c.store.ListPendingDeliveries(ctx, room.Scope, room.ThreadID, 1)
		if err != nil {
			return err
		}
		if len(pending) == 0 {
			return nil
		}
		dlv := pending[0]

		if !hasLeaseStore {
			if err := c.deliverOne(ctx, room, dlv); err != nil {
				return err
			}
			continue
		}

		leaseStart := c.clock.Now().UTC()
		leaseExpiresAt := leaseStart.Add(defaultDeliveryLeaseDuration)
		leaseAttempt, acquired, err := leaseStore.AcquireDeliveryLease(
			ctx,
			dlv.Scope,
			dlv.ID,
			leaseStart,
			defaultDeliveryLeaseDuration,
		)
		if err != nil {
			return err
		}
		if !acquired {
			if dlv.ID != lastContendedID {
				lastContendedID = dlv.ID
				contentionCount = 0
			}
			contentionCount++
			if contentionCount >= deliveryLeaseContentionMaxRetries {
				// Another replica currently holds an active lease on this
				// room's head delivery. Defer cleanly; if that replica crashes,
				// the lease expires automatically and a subsequent drain/sweep
				// will recover it.
				return nil
			}
			backoff := time.Duration(1<<min(contentionCount-1, 3)) * time.Millisecond
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
			continue
		}

		lastContendedID = ""
		contentionCount = 0
		if err := c.deliverOneWithLease(ctx, room, dlv, leaseStore, leaseAttempt, leaseExpiresAt); err != nil {
			return err
		}
	}
}

func (c *threadDeliveryCoordinator) deliverOneWithLease(
	ctx context.Context,
	room thread.Room,
	dlv turn.Delivery,
	leaseStore turn.DeliveryLeaseStore,
	leaseAttempt int,
	leaseExpiresAt time.Time,
) error {
	if dlv.State != turn.DeliveryStatePending {
		return nil
	}

	failAttempt := func(err error) error {
		_ = leaseStore.ReleaseDeliveryLease(ctx, dlv.Scope, dlv.ID, leaseAttempt, err.Error())
		return err
	}

	// ALWAYS reconcile against retained room history BEFORE publishing, even
	// when dlv.Attempts == 0 or dlv.Payload == nil: a process crash right after
	// broker acceptance and before any DB write leaves attempts == 0, and
	// recovery after JetStream's 1h DuplicateWindow would otherwise append a
	// duplicate frame.
	seq, found, err := c.reconcileRetainedFrame(ctx, room, dlv)
	if err != nil {
		return failAttempt(err)
	}
	if found {
		if err := c.finishDelivery(ctx, dlv, seq); err != nil {
			return failAttempt(err)
		}
		return nil
	}

	if dlv.Payload == nil {
		return failAttempt(fault.New(fault.InternalFailure, fmt.Sprintf("pending delivery %q has no staged payload", dlv.ID)))
	}

	if !c.clock.Now().UTC().Before(leaseExpiresAt) {
		_ = leaseStore.ReleaseDeliveryLease(ctx, dlv.Scope, dlv.ID, leaseAttempt, "")
		return fault.New(fault.VersionConflict, fmt.Sprintf("delivery lease for frame %q expired before publish", dlv.FrameID))
	}

	pubRes, err := c.bus.PublishFrame(ctx, room, *dlv.Payload)
	if err != nil {
		return failAttempt(err)
	}
	if err := c.finishDelivery(ctx, dlv, pubRes.Seq); err != nil {
		return failAttempt(err)
	}
	return nil
}

func (c *threadDeliveryCoordinator) deliverOne(ctx context.Context, room thread.Room, dlv turn.Delivery) error {
	if dlv.State != turn.DeliveryStatePending {
		return nil
	}

	// ALWAYS reconcile against retained room history BEFORE publishing, even
	// when dlv.Attempts == 0 or dlv.Payload == nil.
	seq, found, err := c.reconcileRetainedFrame(ctx, room, dlv)
	if err != nil {
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}
	if found {
		if err := c.finishDelivery(ctx, dlv, seq); err != nil {
			_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
			return err
		}
		return nil
	}

	if dlv.Payload == nil {
		err := fault.New(fault.InternalFailure, fmt.Sprintf("pending delivery %q has no staged payload", dlv.ID))
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}

	pubRes, err := c.bus.PublishFrame(ctx, room, *dlv.Payload)
	if err != nil {
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}
	if err := c.finishDelivery(ctx, dlv, pubRes.Seq); err != nil {
		_ = c.store.RecordDeliveryAttemptError(ctx, dlv.Scope, dlv.ID, err.Error())
		return err
	}
	return nil
}

func (c *threadDeliveryCoordinator) finishDelivery(ctx context.Context, dlv turn.Delivery, brokerSeq uint64) error {
	if err := c.turns.MarkDelivered(ctx, dlv, brokerSeq); err != nil {
		return err
	}
	if c.onDelivered != nil {
		c.onDelivered(dlv.Scope, dlv.ThreadID)
	}
	return nil
}

// reconcileRetainedFrame scans retained frames in room to find an already
// accepted copy of dlv.FrameID whose full logical identity, actor, and payload
// match the authoritative delivery intent. Never silently acknowledges a
// mismatched payload or actor.
func (c *threadDeliveryCoordinator) reconcileRetainedFrame(
	ctx context.Context,
	room thread.Room,
	dlv turn.Delivery,
) (uint64, bool, error) {
	var afterSeq uint64
	for {
		frames, err := c.bus.ReadFrames(ctx, room, afterSeq, thread.MaxRoomMessages)
		if err != nil {
			return 0, false, err
		}
		if len(frames) == 0 {
			return 0, false, nil
		}
		for _, f := range frames {
			if f.ID != dlv.FrameID {
				continue
			}
			if err := verifyRetainedFrameMatchesDelivery(f, dlv); err != nil {
				return 0, false, err
			}
			return f.Seq, true, nil
		}
		lastSeq := frames[len(frames)-1].Seq
		if lastSeq <= afterSeq || len(frames) < thread.MaxRoomMessages {
			return 0, false, nil
		}
		afterSeq = lastSeq
	}
}

func verifyRetainedFrameMatchesDelivery(retained thread.Frame, dlv turn.Delivery) error {
	if retained.ID != dlv.FrameID {
		return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q does not match delivery frame %q", retained.ID, dlv.FrameID))
	}
	if dlv.Payload != nil {
		if !retainedFrameMatchesPayload(retained, *dlv.Payload) {
			return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q in room %q does not match staged delivery payload", dlv.FrameID, dlv.ThreadID))
		}
		if dlv.ContentSHA256 != ([32]byte{}) {
			gotHash := turn.ComputeFrameContentHash(
				dlv.Scope,
				dlv.ThreadID,
				dlv.ActorID,
				retained.Kind,
				retained.Mentions,
				retained.Body,
				retained.Refs,
				retained.Meta,
			)
			if gotHash != dlv.ContentSHA256 {
				return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q in room %q does not match delivery content hash", dlv.FrameID, dlv.ThreadID))
			}
		}
		return nil
	}

	// When staged payload bytes are absent, verify both the authoritative actor
	// identity and ComputeFrameContentHash against dlv.ContentSHA256.
	if dlv.ContentSHA256 == ([32]byte{}) {
		return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("pending delivery %q has no staged payload or content hash to verify retained frame %q", dlv.ID, dlv.FrameID))
	}
	if !retainedFrameMatchesDeliveryActor(retained, dlv) {
		return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q in room %q has mismatched author %q for actor %q", dlv.FrameID, dlv.ThreadID, retained.Author, dlv.ActorID))
	}
	gotHash := turn.ComputeFrameContentHash(
		dlv.Scope,
		dlv.ThreadID,
		dlv.ActorID,
		retained.Kind,
		retained.Mentions,
		retained.Body,
		retained.Refs,
		retained.Meta,
	)
	if gotHash != dlv.ContentSHA256 {
		return fault.New(fault.ChangedIdempotencyContent, fmt.Sprintf("retained frame %q in room %q does not match delivery content hash", dlv.FrameID, dlv.ThreadID))
	}
	return nil
}

func retainedFrameMatchesPayload(retained thread.Frame, expected thread.Frame) bool {
	return retained.ID == expected.ID &&
		retained.Kind == expected.Kind &&
		retained.Author == expected.Author &&
		retained.Body == expected.Body &&
		slices.Equal(retained.Mentions, expected.Mentions) &&
		slices.Equal(retained.Refs, expected.Refs) &&
		maps.Equal(retained.Meta, expected.Meta) &&
		slices.Equal(retained.ToolSummaries, expected.ToolSummaries)
}

func retainedFrameMatchesDeliveryActor(retained thread.Frame, dlv turn.Delivery) bool {
	switch dlv.Kind {
	case turn.DeliveryKindControl:
		return retained.Author == thread.SystemAuthor
	case turn.DeliveryKindReply:
		return retained.Author == "service/"+string(dlv.ActorID)
	case turn.DeliveryKindInput:
		actor := string(dlv.ActorID)
		return retained.Author == "human/"+actor ||
			retained.Author == "service/"+actor ||
			retained.Author == "execution/"+actor
	default:
		return false
	}
}

// SweepOnce drains all pending deliveries across all scopes and reaps expired
// turns. Safe to call in deterministic tests or background loops.
func (c *threadDeliveryCoordinator) SweepOnce(ctx context.Context) {
	if c == nil {
		return
	}
	// Always reap expired turns first (must work even when NATS is down!).
	reapCtx, cancelReap := context.WithTimeout(ctx, defaultDeliveryDrainTimeout)
	if _, err := c.turns.ReapExpired(reapCtx); err != nil && ctx.Err() == nil {
		c.logger.Warn("turn deadline reaper sweep failed", "error", err)
	}
	cancelReap()

	rooms, err := c.pendingRooms(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.logger.Warn("pending thread delivery scan failed", "error", err)
		}
		return
	}
	for _, room := range rooms {
		if ctx.Err() != nil {
			return
		}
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

func (c *threadDeliveryCoordinator) pendingRooms(ctx context.Context) ([]thread.Room, error) {
	if lister, ok := c.store.(turn.PendingRoomLister); ok {
		return lister.ListPendingRooms(ctx)
	}
	pending, err := c.store.ListAllPendingDeliveries(ctx, 0)
	if err != nil {
		return nil, err
	}
	seen := make(map[thread.Room]struct{})
	var rooms []thread.Room
	for _, dlv := range pending {
		room := thread.Room{Scope: dlv.Scope, ThreadID: dlv.ThreadID}
		if _, ok := seen[room]; ok {
			continue
		}
		seen[room] = struct{}{}
		rooms = append(rooms, room)
	}
	return rooms, nil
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
			c.SweepOnce(c.ctx)
		}
	}
}
