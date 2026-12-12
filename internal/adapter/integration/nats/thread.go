package nats

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/fault"
)

// threadLiveBuffer bounds the ephemeral live frames buffered for one thread
// room subscription. When full, incoming live frames are dropped and counted so
// the consumer receives an explicit StreamEventLiveOverflow marker.
const threadLiveBuffer = 64

// threadDurableBuffer bounds the internal JetStream callback queue between the
// driver consumer callback and the subscription pump goroutine.
const threadDurableBuffer = 64

// ThreadBus adapts a *Broker to thread.ThreadBus. Because *Broker already
// declares PublishLive (for live logs) and Subscribe (for authenticated
// invalidations) with distinct signatures, ThreadBus provides a focused view
// over the shared broker connection and lifecycle.
type ThreadBus struct {
	broker *Broker
}

var _ thread.ThreadBus = (*ThreadBus)(nil)

// ThreadBus returns a thread.ThreadBus view backed by broker.
func (broker *Broker) ThreadBus() *ThreadBus {
	return &ThreadBus{broker: broker}
}

// ThreadFrameBrokerID returns a stable, scope- and room-qualified JetStream
// Nats-Msg-Id for one logical frame ID. Because JetStream deduplication IDs are
// stream-wide across all rooms in KODEMA_THREADS, qualifying by
// (tenant, project, thread) prevents two rooms from conflating identical frame
// IDs while preserving per-room idempotent retry semantics.
func ThreadFrameBrokerID(room thread.Room, frameID string) string {
	return string(room.Scope.TenantID) + "/" + string(room.Scope.ProjectID) + "/" + string(room.ThreadID) + "/" + frameID
}

// PublishFrame validates and publishes one durable thread frame to JetStream
// using a scope- and room-qualified deduplication identity. Retries preserve
// the same broker ID so JetStream deduplicates retries after transient errors.
func (bus *ThreadBus) PublishFrame(ctx context.Context, room thread.Room, frame thread.Frame) (thread.PublishResult, error) {
	if bus == nil || bus.broker == nil {
		return thread.PublishResult{}, fault.New(fault.InvalidInput, "nats thread bus is nil")
	}
	if err := room.Validate(); err != nil {
		return thread.PublishResult{}, err
	}
	if err := frame.ValidateForPublish(); err != nil {
		return thread.PublishResult{}, err
	}
	subject, err := ThreadSubject(room.Scope, room.ThreadID)
	if err != nil {
		return thread.PublishResult{}, err
	}
	payload, err := json.Marshal(frame)
	if err != nil {
		return thread.PublishResult{}, fault.Wrap(fault.InternalFailure, "thread frame payload could not be encoded", err)
	}

	broker := bus.broker
	var lastErr error
	for attempt := 1; attempt <= broker.maxPublishAttempts; attempt++ {
		if broker.isClosed() {
			return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "broker adapter is closed")
		}
		if err := ctx.Err(); err != nil {
			return thread.PublishResult{}, fault.Wrap(fault.DeadlineExpired, "thread frame publication was canceled", err)
		}
		client, err := broker.ensureClient(ctx)
		if err != nil {
			lastErr = err
			if broker.isClosed() {
				return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "broker adapter is closed")
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return thread.PublishResult{}, fault.Wrap(fault.DeadlineExpired, "thread frame publication was canceled", ctxErr)
			}
		} else {
			tc, ok := client.(ThreadClient)
			if !ok {
				return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "broker client does not support JetStream thread rooms")
			}
			brokerID := ThreadFrameBrokerID(room, frame.ID)
			ack, pubErr := tc.PublishJetStreamSeq(ctx, subject, brokerID, payload)
			if pubErr == nil {
				return thread.PublishResult{
					ID:        frame.ID,
					Seq:       ack.Seq,
					Duplicate: ack.Duplicate,
				}, nil
			}
			lastErr = pubErr
			if ctxErr := ctx.Err(); ctxErr != nil {
				return thread.PublishResult{}, fault.Wrap(fault.DeadlineExpired, "thread frame publication was canceled", ctxErr)
			}
			broker.discardClient(ctx, client)
		}
		if attempt == broker.maxPublishAttempts {
			break
		}
		if err := broker.clock.Sleep(ctx, broker.backoff(attempt)); err != nil {
			return thread.PublishResult{}, fault.Wrap(fault.DeadlineExpired, "thread frame publication was canceled", err)
		}
	}
	return thread.PublishResult{}, fault.Wrap(fault.DependencyUnavailable, "thread frame publication failed", lastErr)
}

// PublishLive validates and publishes one ephemeral live frame on Core NATS.
func (bus *ThreadBus) PublishLive(ctx context.Context, room thread.Room, liveFrame thread.LiveFrame) error {
	if bus == nil || bus.broker == nil {
		return fault.New(fault.InvalidInput, "nats thread bus is nil")
	}
	if err := room.Validate(); err != nil {
		return err
	}
	if err := liveFrame.Validate(); err != nil {
		return err
	}
	subject, err := ThreadLiveSubject(room.Scope, room.ThreadID)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(liveFrame)
	if err != nil {
		return fault.Wrap(fault.InternalFailure, "thread live payload could not be encoded", err)
	}
	if err := ctx.Err(); err != nil {
		return fault.Wrap(fault.DeadlineExpired, "thread live publication was canceled", err)
	}
	client, err := bus.broker.ensureClient(ctx)
	if err != nil {
		return dependencyError("thread live publication failed", err)
	}
	if err := client.PublishCore(ctx, subject, payload); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fault.Wrap(fault.DeadlineExpired, "thread live publication was canceled", ctxErr)
		}
		return fault.Wrap(fault.DependencyUnavailable, "thread live publication failed", err)
	}
	return nil
}

// ReadFrames reads durable frames for room with sequence strictly greater than
// afterSeq, stamping each frame's Seq from the authoritative JetStream
// sequence and returning frames ordered ascending by Seq.
func (bus *ThreadBus) ReadFrames(ctx context.Context, room thread.Room, afterSeq uint64, limit int) ([]thread.Frame, error) {
	if bus == nil || bus.broker == nil {
		return nil, fault.New(fault.InvalidInput, "nats thread bus is nil")
	}
	if err := room.Validate(); err != nil {
		return nil, err
	}
	subject, err := ThreadSubject(room.Scope, room.ThreadID)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fault.Wrap(fault.DeadlineExpired, "thread read was canceled", err)
	}
	client, err := bus.broker.ensureClient(ctx)
	if err != nil {
		return nil, dependencyError("thread read failed", err)
	}
	tc, ok := client.(ThreadClient)
	if !ok {
		return nil, fault.New(fault.DependencyUnavailable, "broker client does not support JetStream thread rooms")
	}
	messages, err := tc.ReadJetStreamSubject(ctx, ThreadsStreamName, subject, afterSeq, limit)
	if err != nil {
		return nil, dependencyError("thread read failed", err)
	}
	if len(messages) == 0 {
		return nil, nil
	}
	frames := make([]thread.Frame, 0, len(messages))
	for _, msg := range messages {
		var frame thread.Frame
		if err := json.Unmarshal(msg.Payload, &frame); err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "stored thread frame payload is invalid", err)
		}
		frame.Seq = msg.Seq
		frames = append(frames, frame)
	}
	slices.SortFunc(frames, func(a, b thread.Frame) int {
		return cmp.Compare(a.Seq, b.Seq)
	})
	return frames, nil
}

// Purge idempotently purges all stored JetStream frames for room.
func (bus *ThreadBus) Purge(ctx context.Context, room thread.Room) error {
	if bus == nil || bus.broker == nil {
		return fault.New(fault.InvalidInput, "nats thread bus is nil")
	}
	if err := room.Validate(); err != nil {
		return err
	}
	subject, err := ThreadSubject(room.Scope, room.ThreadID)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fault.Wrap(fault.DeadlineExpired, "thread purge was canceled", err)
	}
	client, err := bus.broker.ensureClient(ctx)
	if err != nil {
		return dependencyError("thread purge failed", err)
	}
	tc, ok := client.(ThreadClient)
	if !ok {
		return fault.New(fault.DependencyUnavailable, "broker client does not support JetStream thread rooms")
	}
	if err := tc.PurgeJetStreamSubject(ctx, ThreadsStreamName, subject); err != nil {
		return dependencyError("thread purge failed", err)
	}
	return nil
}

// Subscribe opens a live thread room subscription. It subscribes to both
// project-scoped InvalidationSubject(room.Scope) and tenant-wide
// InvalidationSubject(tenancy.Scope{TenantID: room.Scope.TenantID}) first
// (fail-closed on any covering scope invalidation), optionally subscribes to
// Core NATS ThreadLiveSubject with a bounded 64-frame buffer, and opens an
// ordered JetStream consumer from opts.AfterSeq.
func (bus *ThreadBus) Subscribe(ctx context.Context, room thread.Room, opts thread.SubscribeOptions) (thread.Subscription, error) {
	if bus == nil || bus.broker == nil {
		return nil, fault.New(fault.InvalidInput, "nats thread bus is nil")
	}
	if ctx == nil {
		return nil, fault.New(fault.InvalidInput, "thread subscription context is nil")
	}
	if err := room.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fault.Wrap(fault.DeadlineExpired, "thread subscription was canceled", err)
	}
	threadSubject, err := ThreadSubject(room.Scope, room.ThreadID)
	if err != nil {
		return nil, err
	}
	invalidationSubject, err := InvalidationSubject(room.Scope)
	if err != nil {
		return nil, err
	}
	tenantInvalidationSubject, err := InvalidationSubject(tenancy.Scope{TenantID: room.Scope.TenantID})
	if err != nil {
		return nil, err
	}
	var liveSubject Subject
	if opts.IncludeLive {
		liveSubject, err = ThreadLiveSubject(room.Scope, room.ThreadID)
		if err != nil {
			return nil, err
		}
	}

	broker := bus.broker
	client, err := broker.ensureClient(ctx)
	if err != nil {
		return nil, dependencyError("thread subscription failed", err)
	}
	tc, ok := client.(ThreadClient)
	if !ok {
		return nil, fault.New(fault.DependencyUnavailable, "broker client does not support JetStream thread rooms")
	}

	subCtx, cancel := context.WithCancel(ctx)
	sub := &threadSubscription{
		broker:        broker,
		client:        client,
		room:          room,
		ctx:           subCtx,
		cancel:        cancel,
		eventsCh:      make(chan thread.StreamEvent, 1),
		durableCh:     make(chan thread.StreamEvent, threadDurableBuffer),
		liveCh:        make(chan thread.LiveFrame, threadLiveBuffer),
		liveNotify:    make(chan struct{}, 1),
		invalidatedCh: make(chan string, 1),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go sub.run()

	var (
		invalidationSub       Subscription
		tenantInvalidationSub Subscription
		liveSub               Subscription
		jsSub                 Subscription
	)
	closeOpened := func() {
		if jsSub != nil {
			_ = jsSub.Close(context.Background())
		}
		if liveSub != nil {
			_ = liveSub.Close(context.Background())
		}
		if tenantInvalidationSub != nil {
			_ = tenantInvalidationSub.Close(context.Background())
		}
		if invalidationSub != nil {
			_ = invalidationSub.Close(context.Background())
		}
	}

	// 1. Open project and tenant scope invalidation watches FIRST before any
	// replay or live frames.
	invalidationSub, err = client.Subscribe(subCtx, invalidationSubject, sub.handleInvalidation)
	if err != nil {
		_ = sub.Close(context.Background())
		return nil, fault.Wrap(fault.DependencyUnavailable, "thread invalidation subscription failed", err)
	}
	tenantInvalidationSub, err = client.Subscribe(subCtx, tenantInvalidationSubject, sub.handleInvalidation)
	if err != nil {
		closeOpened()
		_ = sub.Close(context.Background())
		return nil, fault.Wrap(fault.DependencyUnavailable, "thread tenant invalidation subscription failed", err)
	}

	// 2. Open optional Core NATS live subscription with bounded buffer.
	if opts.IncludeLive {
		liveSub, err = client.Subscribe(subCtx, liveSubject, sub.handleLive)
		if err != nil {
			closeOpened()
			_ = sub.Close(context.Background())
			return nil, fault.Wrap(fault.DependencyUnavailable, "thread live subscription failed", err)
		}
	}

	// 3. Open JetStream ordered replay/live subscription.
	jsSub, err = tc.SubscribeJetStreamSubject(subCtx, ThreadsStreamName, threadSubject, opts.AfterSeq, ThreadStreamCallbacks{
		OnMessage:  sub.handleDurable,
		OnCaughtUp: sub.handleCaughtUp,
	})
	if err != nil {
		closeOpened()
		_ = sub.Close(context.Background())
		return nil, dependencyError("thread JetStream subscription failed", err)
	}

	broker.mu.Lock()
	if broker.closed || broker.client != client {
		closed := broker.closed
		broker.mu.Unlock()
		closeOpened()
		_ = sub.Close(context.Background())
		if closed {
			return nil, fault.New(fault.DependencyUnavailable, "broker adapter is closed")
		}
		return nil, fault.New(fault.DependencyUnavailable, "broker connection was reset")
	}
	sub.mu.Lock()
	if sub.closed {
		// Subscription already terminated during setup (e.g. scope invalidated).
		sub.mu.Unlock()
		broker.mu.Unlock()
		closeOpened()
		return sub, nil
	}
	sub.invalidationSub = invalidationSub
	sub.tenantInvalidationSub = tenantInvalidationSub
	sub.liveSub = liveSub
	sub.jsSub = jsSub
	sub.mu.Unlock()
	broker.threadSubscriptions[sub] = struct{}{}
	broker.mu.Unlock()

	return sub, nil
}

// threadSubscription multiplexes JetStream durable frames, caught_up signals,
// bounded Core NATS live frames, and fail-closed scope invalidations onto a
// single Events() channel.
type threadSubscription struct {
	broker *Broker
	client Client
	room   thread.Room

	ctx    context.Context
	cancel context.CancelFunc

	eventsCh      chan thread.StreamEvent
	durableCh     chan thread.StreamEvent
	liveCh        chan thread.LiveFrame
	liveNotify    chan struct{}
	invalidatedCh chan string

	stopOnce    sync.Once
	stopCh      chan struct{}
	doneCh      chan struct{}
	invalidated atomic.Bool
	liveDropped atomic.Uint64

	mu                    sync.Mutex
	closed                bool
	err                   error
	invalidationSub       Subscription
	tenantInvalidationSub Subscription
	liveSub               Subscription
	jsSub                 Subscription
}

var _ thread.Subscription = (*threadSubscription)(nil)

func (sub *threadSubscription) Events() <-chan thread.StreamEvent {
	return sub.eventsCh
}

func (sub *threadSubscription) Err() error {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub.err
}

// Close terminates the subscription, closes all underlying NATS subscriptions,
// and waits for the pump goroutine to exit. It is idempotent and concurrency-safe.
func (sub *threadSubscription) Close(context.Context) error {
	sub.shutdown(nil)
	sub.wait()
	return nil
}

func (sub *threadSubscription) usesClient(client Client) bool {
	return sub.client == client
}

func (sub *threadSubscription) setErr(err error) {
	if err == nil {
		return
	}
	sub.mu.Lock()
	if sub.err == nil {
		sub.err = err
	}
	sub.mu.Unlock()
}

func (sub *threadSubscription) shutdown(termErr error) {
	sub.setErr(termErr)
	sub.stopOnce.Do(func() {
		close(sub.stopCh)
	})
	sub.cancel()
}

func (sub *threadSubscription) wait() {
	<-sub.doneCh
}

func (sub *threadSubscription) closeUnderlying() {
	sub.stopOnce.Do(func() {
		close(sub.stopCh)
	})
	sub.cancel()

	sub.mu.Lock()
	sub.closed = true
	jsSub := sub.jsSub
	liveSub := sub.liveSub
	invalidationSub := sub.invalidationSub
	tenantInvalidationSub := sub.tenantInvalidationSub
	sub.jsSub = nil
	sub.liveSub = nil
	sub.invalidationSub = nil
	sub.tenantInvalidationSub = nil
	sub.mu.Unlock()

	sub.broker.unregisterThread(sub)
	if jsSub != nil {
		_ = jsSub.Close(context.Background())
	}
	if liveSub != nil {
		_ = liveSub.Close(context.Background())
	}
	if tenantInvalidationSub != nil {
		_ = tenantInvalidationSub.Close(context.Background())
	}
	if invalidationSub != nil {
		_ = invalidationSub.Close(context.Background())
	}
}

func (sub *threadSubscription) handleInvalidation(ctx context.Context, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var invalidation token.Invalidation
	if err := json.Unmarshal(payload, &invalidation); err != nil {
		return fault.Wrap(fault.InvalidInput, "invalidation payload is not JSON", err)
	}
	if err := invalidation.Validate(); err != nil {
		return err
	}
	if !invalidation.Scope.Contains(sub.room.Scope) {
		return fault.New(fault.InvalidInput, "invalidation names another scope")
	}
	sub.invalidated.Store(true)
	select {
	case sub.invalidatedCh <- string(invalidation.Reason):
	default:
	}
	return nil
}

func (sub *threadSubscription) handleLive(ctx context.Context, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sub.invalidated.Load() {
		return nil
	}
	var liveFrame thread.LiveFrame
	if err := json.Unmarshal(payload, &liveFrame); err != nil {
		return fault.Wrap(fault.InvalidInput, "thread live payload is not JSON", err)
	}
	if err := liveFrame.Validate(); err != nil {
		return err
	}
	if sub.invalidated.Load() {
		return nil
	}
	select {
	case sub.liveCh <- liveFrame:
	default:
		sub.liveDropped.Add(1)
		select {
		case sub.liveNotify <- struct{}{}:
		default:
		}
	}
	return nil
}

func (sub *threadSubscription) handleDurable(ctx context.Context, msg ThreadMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sub.invalidated.Load() {
		return nil
	}
	var frame thread.Frame
	if err := json.Unmarshal(msg.Payload, &frame); err != nil {
		err = fault.Wrap(fault.InternalFailure, "thread frame payload is invalid", err)
		sub.shutdown(err)
		return err
	}
	frame.Seq = msg.Seq
	ev := thread.StreamEvent{
		Kind:  thread.StreamEventFrame,
		Frame: &frame,
	}
	select {
	case sub.durableCh <- ev:
		return nil
	case <-sub.stopCh:
		return nil
	case <-sub.ctx.Done():
		return nil
	}
}

func (sub *threadSubscription) handleCaughtUp(lastSeq uint64) {
	if sub.invalidated.Load() {
		return
	}
	ev := thread.StreamEvent{
		Kind:    thread.StreamEventCaughtUp,
		LastSeq: lastSeq,
	}
	select {
	case sub.durableCh <- ev:
	case <-sub.stopCh:
	case <-sub.ctx.Done():
	}
}

func (sub *threadSubscription) run() {
	defer func() {
		sub.closeUnderlying()
		close(sub.eventsCh)
		close(sub.doneCh)
	}()

	for {
		// Priority 1: fail-closed scope invalidation preempts everything.
		select {
		case reason := <-sub.invalidatedCh:
			sub.deliverInvalidated(reason)
			return
		default:
		}

		// Priority 2: explicit close or context cancellation.
		select {
		case <-sub.stopCh:
			return
		case <-sub.ctx.Done():
			return
		default:
		}

		// Priority 3: flush live overflow marker as soon as space opens.
		if dropped := sub.liveDropped.Swap(0); dropped > 0 {
			if !sub.emit(thread.StreamEvent{
				Kind:    thread.StreamEventLiveOverflow,
				Dropped: dropped,
			}) {
				return
			}
			continue
		}

		// Priority 4: multiplex durable, live, overflow notification, invalidation, and close.
		select {
		case reason := <-sub.invalidatedCh:
			sub.deliverInvalidated(reason)
			return
		case <-sub.stopCh:
			return
		case <-sub.ctx.Done():
			return
		case ev := <-sub.durableCh:
			if sub.invalidated.Load() {
				sub.drainInvalidated()
				return
			}
			if !sub.emit(ev) {
				return
			}
		case liveFrame := <-sub.liveCh:
			if sub.invalidated.Load() {
				sub.drainInvalidated()
				return
			}
			if dropped := sub.liveDropped.Swap(0); dropped > 0 {
				if !sub.emit(thread.StreamEvent{
					Kind:    thread.StreamEventLiveOverflow,
					Dropped: dropped,
				}) {
					return
				}
			}
			cloned := liveFrame.Clone()
			if !sub.emit(thread.StreamEvent{
				Kind: thread.StreamEventLive,
				Live: &cloned,
			}) {
				return
			}
		case <-sub.liveNotify:
		}
	}
}

func (sub *threadSubscription) emit(ev thread.StreamEvent) bool {
	select {
	case reason := <-sub.invalidatedCh:
		sub.deliverInvalidated(reason)
		return false
	case <-sub.stopCh:
		return false
	case <-sub.ctx.Done():
		return false
	case sub.eventsCh <- ev:
		return true
	}
}

func (sub *threadSubscription) drainInvalidated() {
	select {
	case reason := <-sub.invalidatedCh:
		sub.deliverInvalidated(reason)
	default:
		sub.deliverInvalidated("")
	}
}

func (sub *threadSubscription) deliverInvalidated(reason string) {
	sub.setErr(fault.New(fault.Unauthenticated, "thread subscription invalidated"))
	// Drain any buffered unread event so StreamEventInvalidated is immediately
	// delivered without blocking and no post-invalidation frame is surfaced.
	for {
		select {
		case <-sub.eventsCh:
		default:
			sub.eventsCh <- thread.StreamEvent{
				Kind:   thread.StreamEventInvalidated,
				Reason: reason,
			}
			return
		}
	}
}
