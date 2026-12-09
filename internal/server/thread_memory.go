package server

import (
	"context"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	// threadLiveBufferSize bounds buffered ephemeral live frames per subscriber
	// before shedding load with an explicit StreamEventLiveOverflow marker.
	threadLiveBufferSize = 64

	// threadSubEventChannelSize buffers outbound stream events on one
	// subscription pump to smooth bursts without masking slow consumers.
	threadSubEventChannelSize = 16
)

type threadDedupeEntry struct {
	seq       uint64
	expiresAt time.Time
}

type threadDedupeOrderItem struct {
	id        string
	expiresAt time.Time
}

type inMemoryThreadRoom struct {
	nextSeq     uint64
	frames      []thread.Frame
	dedupe      map[string]threadDedupeEntry
	dedupeOrder []threadDedupeOrderItem
	subs        map[*inMemoryThreadSub]struct{}
}

// inMemoryThreadBus is an in-process ThreadBus implementation for development
// and testing. It enforces JetStream-equivalent bounded retention
// (MaxRoomMessages per room), 1h frame-ID deduplication, non-blocking bounded
// live fan-out with explicit overflow markers, and fail-closed scope
// invalidation.
type inMemoryThreadBus struct {
	clock Clock

	mu      sync.Mutex
	closed  bool
	rooms   map[thread.Room]*inMemoryThreadRoom
	lastSeq map[thread.Room]uint64

	wg sync.WaitGroup
}

var _ thread.ThreadBus = (*inMemoryThreadBus)(nil)

// newInMemoryThreadBus constructs an in-memory ThreadBus backed by clock.
func newInMemoryThreadBus(clock Clock) *inMemoryThreadBus {
	return &inMemoryThreadBus{
		clock:   clock,
		rooms:   make(map[thread.Room]*inMemoryThreadRoom),
		lastSeq: make(map[thread.Room]uint64),
	}
}

func (bus *inMemoryThreadBus) now() time.Time {
	if bus != nil && bus.clock != nil {
		return bus.clock.Now().UTC()
	}
	return time.Now().UTC()
}

// PublishFrame durably appends one validated frame to room with monotonic
// per-room sequencing and 1h frame-ID deduplication.
func (bus *inMemoryThreadBus) PublishFrame(ctx context.Context, room thread.Room, frame thread.Frame) (thread.PublishResult, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return thread.PublishResult{}, err
		}
	}
	if err := room.Validate(); err != nil {
		return thread.PublishResult{}, err
	}
	if err := frame.ValidateForPublish(); err != nil {
		return thread.PublishResult{}, err
	}

	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.closed {
		return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "in-memory thread bus is closed")
	}

	now := bus.now()
	state := bus.ensureRoomLocked(room)
	state.pruneDedupe(now)

	if existing, ok := state.dedupe[frame.ID]; ok && now.Before(existing.expiresAt) {
		return thread.PublishResult{
			ID:        frame.ID,
			Seq:       existing.seq,
			Duplicate: true,
		}, nil
	}

	state.nextSeq++
	seq := state.nextSeq
	bus.lastSeq[room] = seq

	committed := frame.Clone()
	committed.Seq = seq
	state.appendFrame(committed)

	expiresAt := now.Add(thread.DuplicateWindow)
	if state.dedupe == nil {
		state.dedupe = make(map[string]threadDedupeEntry)
	}
	state.dedupe[committed.ID] = threadDedupeEntry{
		seq:       seq,
		expiresAt: expiresAt,
	}
	state.dedupeOrder = append(state.dedupeOrder, threadDedupeOrderItem{
		id:        committed.ID,
		expiresAt: expiresAt,
	})

	for sub := range state.subs {
		sub.enqueueDurable(committed.Clone())
	}

	return thread.PublishResult{
		ID:        committed.ID,
		Seq:       seq,
		Duplicate: false,
	}, nil
}

// PublishLive fans out one ephemeral live frame to active subscribers with
// IncludeLive enabled. It never blocks on slow subscribers; when a subscriber's
// 64-frame live buffer is full, the frame is dropped and an overflow marker is
// recorded for that subscriber.
func (bus *inMemoryThreadBus) PublishLive(ctx context.Context, room thread.Room, frame thread.LiveFrame) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := room.Validate(); err != nil {
		return err
	}
	if err := frame.Validate(); err != nil {
		return err
	}

	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.closed {
		return fault.New(fault.DependencyUnavailable, "in-memory thread bus is closed")
	}

	state := bus.rooms[room]
	if state == nil || len(state.subs) == 0 {
		return nil
	}
	for sub := range state.subs {
		if !sub.includeLive {
			continue
		}
		sub.enqueueLive(frame.Clone())
	}
	return nil
}

// ReadFrames returns deep-cloned durable frames with Seq > afterSeq in
// ascending Seq order (up to limit when limit > 0).
func (bus *inMemoryThreadBus) ReadFrames(ctx context.Context, room thread.Room, afterSeq uint64, limit int) ([]thread.Frame, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	if err := room.Validate(); err != nil {
		return nil, err
	}
	if limit < 0 {
		return nil, fault.New(fault.InvalidInput, "thread read limit must be non-negative")
	}

	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.closed {
		return nil, fault.New(fault.DependencyUnavailable, "in-memory thread bus is closed")
	}

	state := bus.rooms[room]
	if state == nil || len(state.frames) == 0 {
		return nil, nil
	}
	out := make([]thread.Frame, 0, len(state.frames))
	for _, frame := range state.frames {
		if frame.Seq <= afterSeq {
			continue
		}
		out = append(out, frame.Clone())
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// Subscribe registers a live subscription on room, replays all durable frames
// with Seq > opts.AfterSeq, emits StreamEventCaughtUp, and continues streaming
// durable frames and (when enabled) ephemeral live frames without missing
// concurrent publishes.
func (bus *inMemoryThreadBus) Subscribe(ctx context.Context, room thread.Room, opts thread.SubscribeOptions) (thread.Subscription, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := room.Validate(); err != nil {
		return nil, err
	}

	bus.mu.Lock()
	if bus.closed {
		bus.mu.Unlock()
		return nil, fault.New(fault.DependencyUnavailable, "in-memory thread bus is closed")
	}
	state := bus.ensureRoomLocked(room)
	backlog := make([]thread.Frame, 0, len(state.frames))
	for _, frame := range state.frames {
		if frame.Seq > opts.AfterSeq {
			backlog = append(backlog, frame.Clone())
		}
	}
	sub := &inMemoryThreadSub{
		bus:           bus,
		room:          room,
		ctx:           ctx,
		afterSeq:      opts.AfterSeq,
		includeLive:   opts.IncludeLive,
		backlog:       backlog,
		events:        make(chan thread.StreamEvent, threadSubEventChannelSize),
		wake:          make(chan struct{}, 1),
		invalidatedCh: make(chan struct{}),
		closed:        make(chan struct{}),
		pumpDone:      make(chan struct{}),
	}
	state.subs[sub] = struct{}{}
	bus.wg.Add(1)
	bus.mu.Unlock()

	go sub.pump()
	return sub, nil
}

// Purge clears durable frames and the deduplication table for room
// idempotently. Purging a nonexistent room is a no-op.
func (bus *inMemoryThreadBus) Purge(ctx context.Context, room thread.Room) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := room.Validate(); err != nil {
		return err
	}

	bus.mu.Lock()
	defer bus.mu.Unlock()
	if bus.closed {
		return fault.New(fault.DependencyUnavailable, "in-memory thread bus is closed")
	}

	state := bus.rooms[room]
	if state == nil {
		return nil
	}
	state.frames = nil
	state.dedupe = nil
	state.dedupeOrder = nil
	if state.nextSeq > bus.lastSeq[room] {
		bus.lastSeq[room] = state.nextSeq
	}
	if len(state.subs) == 0 {
		delete(bus.rooms, room)
	}
	return nil
}

// NotifyInvalidation immediately emits StreamEventInvalidated and closes all
// active subscriptions in rooms covered by scope (exact tenant+project or
// tenant-wide when scope.ProjectID == "").
func (bus *inMemoryThreadBus) NotifyInvalidation(scope tenancy.Scope) {
	if bus == nil || scope.TenantID == "" {
		return
	}
	bus.mu.Lock()
	var affected []*inMemoryThreadSub
	for room, state := range bus.rooms {
		if !scope.Contains(room.Scope) {
			continue
		}
		for sub := range state.subs {
			affected = append(affected, sub)
			delete(state.subs, sub)
		}
		if len(state.frames) == 0 && len(state.dedupe) == 0 && len(state.subs) == 0 {
			if state.nextSeq > bus.lastSeq[room] {
				bus.lastSeq[room] = state.nextSeq
			}
			delete(bus.rooms, room)
		}
	}
	bus.mu.Unlock()

	for _, sub := range affected {
		sub.invalidate("credential or scope invalidated")
	}
}

// Close cleanly and idempotently terminates all active subscriptions.
func (bus *inMemoryThreadBus) Close(ctx context.Context) error {
	if bus == nil {
		return nil
	}
	bus.mu.Lock()
	if bus.closed {
		bus.mu.Unlock()
		return bus.waitClosed(ctx)
	}
	bus.closed = true
	var active []*inMemoryThreadSub
	for room, state := range bus.rooms {
		for sub := range state.subs {
			active = append(active, sub)
			delete(state.subs, sub)
		}
		delete(bus.rooms, room)
	}
	clear(bus.lastSeq)
	bus.mu.Unlock()

	for _, sub := range active {
		sub.signalClose()
	}
	return bus.waitClosed(ctx)
}

func (bus *inMemoryThreadBus) waitClosed(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		bus.wg.Wait()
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

func (bus *inMemoryThreadBus) ensureRoomLocked(room thread.Room) *inMemoryThreadRoom {
	state := bus.rooms[room]
	if state == nil {
		state = &inMemoryThreadRoom{
			nextSeq: bus.lastSeq[room],
			dedupe:  make(map[string]threadDedupeEntry),
			subs:    make(map[*inMemoryThreadSub]struct{}),
		}
		bus.rooms[room] = state
	}
	return state
}

func (bus *inMemoryThreadBus) unregister(room thread.Room, sub *inMemoryThreadSub) {
	bus.mu.Lock()
	defer bus.mu.Unlock()
	if state := bus.rooms[room]; state != nil {
		delete(state.subs, sub)
		if len(state.frames) == 0 && len(state.dedupe) == 0 && len(state.subs) == 0 {
			if state.nextSeq > bus.lastSeq[room] {
				bus.lastSeq[room] = state.nextSeq
			}
			delete(bus.rooms, room)
		}
	}
}

func (state *inMemoryThreadRoom) appendFrame(frame thread.Frame) {
	state.frames = append(state.frames, frame)
	if len(state.frames) > thread.MaxRoomMessages {
		excess := len(state.frames) - thread.MaxRoomMessages
		// Compact into a fresh slice when the discarded prefix grows large so
		// evicted frames do not pin backing-array memory indefinitely.
		if cap(state.frames) > thread.MaxRoomMessages*2 {
			compacted := make([]thread.Frame, thread.MaxRoomMessages)
			copy(compacted, state.frames[excess:])
			state.frames = compacted
		} else {
			copy(state.frames, state.frames[excess:])
			clear(state.frames[thread.MaxRoomMessages:])
			state.frames = state.frames[:thread.MaxRoomMessages]
		}
	}
}

func (state *inMemoryThreadRoom) pruneDedupe(now time.Time) {
	if len(state.dedupeOrder) == 0 {
		return
	}
	drop := 0
	for drop < len(state.dedupeOrder) && !now.Before(state.dedupeOrder[drop].expiresAt) {
		item := state.dedupeOrder[drop]
		if current, ok := state.dedupe[item.id]; ok && !now.Before(current.expiresAt) {
			delete(state.dedupe, item.id)
		}
		drop++
	}
	if drop == 0 {
		return
	}
	remaining := len(state.dedupeOrder) - drop
	if remaining == 0 {
		state.dedupeOrder = state.dedupeOrder[:0]
		return
	}
	if drop >= remaining {
		copy(state.dedupeOrder, state.dedupeOrder[drop:])
		clear(state.dedupeOrder[remaining:])
		state.dedupeOrder = state.dedupeOrder[:remaining]
	} else {
		state.dedupeOrder = state.dedupeOrder[drop:]
	}
}

type inMemoryThreadSub struct {
	bus         *inMemoryThreadBus
	room        thread.Room
	ctx         context.Context
	afterSeq    uint64
	includeLive bool
	backlog     []thread.Frame

	events        chan thread.StreamEvent
	wake          chan struct{}
	invalidatedCh chan struct{}

	closeOnce sync.Once
	closed    chan struct{}
	pumpDone  chan struct{}

	mu               sync.Mutex
	durable          []thread.Frame
	durableHead      int
	live             []thread.LiveFrame
	liveHead         int
	liveDropped      uint64
	slowClosed       bool
	invalidated      bool
	invalidateReason string
	err              error
}

var _ thread.Subscription = (*inMemoryThreadSub)(nil)

func (sub *inMemoryThreadSub) Events() <-chan thread.StreamEvent {
	return sub.events
}

func (sub *inMemoryThreadSub) Err() error {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub.err
}

func (sub *inMemoryThreadSub) Close(ctx context.Context) error {
	sub.bus.unregister(sub.room, sub)
	sub.signalClose()
	if ctx == nil {
		<-sub.pumpDone
		return nil
	}
	select {
	case <-sub.pumpDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (sub *inMemoryThreadSub) signalClose() {
	sub.closeOnce.Do(func() {
		close(sub.closed)
	})
}

func (sub *inMemoryThreadSub) signalWake() {
	select {
	case sub.wake <- struct{}{}:
	default:
	}
}

func (sub *inMemoryThreadSub) enqueueDurable(frame thread.Frame) {
	sub.mu.Lock()
	if sub.invalidated || sub.slowClosed {
		sub.mu.Unlock()
		return
	}
	if len(sub.durable)-sub.durableHead >= thread.MaxRoomMessages {
		sub.slowClosed = true
		sub.durable = nil
		sub.durableHead = 0
		sub.live = nil
		sub.liveHead = 0
		sub.liveDropped = 0
		if sub.err == nil {
			sub.err = fault.New(fault.DependencyUnavailable, "thread subscription exceeded durable queue limit")
		}
		sub.mu.Unlock()
		sub.signalClose()
		return
	}
	sub.durable = append(sub.durable, frame)
	sub.mu.Unlock()
	sub.signalWake()
}

func (sub *inMemoryThreadSub) enqueueLive(frame thread.LiveFrame) {
	sub.mu.Lock()
	if !sub.invalidated && !sub.slowClosed {
		if len(sub.live)-sub.liveHead >= threadLiveBufferSize {
			sub.liveDropped++
		} else {
			sub.live = append(sub.live, frame)
		}
	}
	sub.mu.Unlock()
	sub.signalWake()
}

func (sub *inMemoryThreadSub) invalidate(reason string) {
	sub.mu.Lock()
	if !sub.invalidated {
		sub.invalidated = true
		sub.invalidateReason = reason
		sub.err = fault.New(fault.Unauthenticated, reason)
		sub.durable = nil
		sub.durableHead = 0
		sub.live = nil
		sub.liveHead = 0
		sub.liveDropped = 0
		close(sub.invalidatedCh)
	}
	sub.mu.Unlock()
	sub.signalWake()
}

func (sub *inMemoryThreadSub) send(evt thread.StreamEvent) bool {
	select {
	case <-sub.invalidatedCh:
		return false
	default:
	}
	select {
	case sub.events <- evt:
		return true
	case <-sub.invalidatedCh:
		return false
	case <-sub.ctx.Done():
		return false
	case <-sub.closed:
		return false
	}
}

func (sub *inMemoryThreadSub) sendInvalidated(reason string) {
	// Drain any buffered events so zero stale frames leak after invalidation.
	for {
		select {
		case <-sub.events:
		default:
			goto drained
		}
	}
drained:
	select {
	case sub.events <- thread.StreamEvent{Kind: thread.StreamEventInvalidated, Reason: reason}:
	case <-sub.ctx.Done():
	case <-sub.closed:
	}
}

func (sub *inMemoryThreadSub) checkInvalidated() (string, bool) {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub.invalidateReason, sub.invalidated
}

func (sub *inMemoryThreadSub) pump() {
	defer func() {
		sub.bus.unregister(sub.room, sub)
		close(sub.events)
		close(sub.pumpDone)
		sub.bus.wg.Done()
	}()

	lastDeliveredSeq := sub.afterSeq

	// Phase 1: replay snapshotted backlog frames.
	for index := range sub.backlog {
		if reason, invalidated := sub.checkInvalidated(); invalidated {
			sub.sendInvalidated(reason)
			return
		}
		frame := sub.backlog[index]
		if frame.Seq <= lastDeliveredSeq {
			continue
		}
		frameCopy := frame.Clone()
		if !sub.send(thread.StreamEvent{Kind: thread.StreamEventFrame, Frame: &frameCopy}) {
			if reason, invalidated := sub.checkInvalidated(); invalidated {
				sub.sendInvalidated(reason)
			}
			return
		}
		lastDeliveredSeq = frameCopy.Seq
	}
	sub.backlog = nil

	if reason, invalidated := sub.checkInvalidated(); invalidated {
		sub.sendInvalidated(reason)
		return
	}

	// Phase 2: signal caught_up even if the room was empty.
	if !sub.send(thread.StreamEvent{Kind: thread.StreamEventCaughtUp, LastSeq: lastDeliveredSeq}) {
		if reason, invalidated := sub.checkInvalidated(); invalidated {
			sub.sendInvalidated(reason)
		}
		return
	}

	// Phase 3: stream live durable frames, overflow markers, ephemeral live
	// frames, and fail-closed invalidations.
	for {
		sub.mu.Lock()
		if sub.invalidated {
			reason := sub.invalidateReason
			sub.mu.Unlock()
			sub.sendInvalidated(reason)
			return
		}
		if sub.slowClosed {
			sub.mu.Unlock()
			return
		}
		if sub.liveDropped > 0 {
			dropped := sub.liveDropped
			sub.liveDropped = 0
			sub.mu.Unlock()
			if !sub.send(thread.StreamEvent{Kind: thread.StreamEventLiveOverflow, Dropped: dropped}) {
				if reason, invalidated := sub.checkInvalidated(); invalidated {
					sub.sendInvalidated(reason)
				}
				return
			}
			continue
		}
		if sub.durableHead < len(sub.durable) {
			frame := sub.durable[sub.durableHead]
			sub.durable[sub.durableHead] = thread.Frame{}
			sub.durableHead++
			remaining := len(sub.durable) - sub.durableHead
			if remaining == 0 {
				sub.durable = nil
				sub.durableHead = 0
			} else if sub.durableHead >= cap(sub.durable)/2 {
				if cap(sub.durable) > 64 && remaining <= cap(sub.durable)/4 {
					compacted := make([]thread.Frame, remaining, remaining*2)
					copy(compacted, sub.durable[sub.durableHead:])
					sub.durable = compacted
				} else {
					copy(sub.durable, sub.durable[sub.durableHead:])
					clear(sub.durable[remaining:])
					sub.durable = sub.durable[:remaining]
				}
				sub.durableHead = 0
			}
			sub.mu.Unlock()
			if frame.Seq <= lastDeliveredSeq {
				continue
			}
			frameCopy := frame.Clone()
			if !sub.send(thread.StreamEvent{Kind: thread.StreamEventFrame, Frame: &frameCopy}) {
				if reason, invalidated := sub.checkInvalidated(); invalidated {
					sub.sendInvalidated(reason)
				}
				return
			}
			lastDeliveredSeq = frameCopy.Seq
			continue
		}
		if sub.liveHead < len(sub.live) {
			live := sub.live[sub.liveHead]
			sub.live[sub.liveHead] = thread.LiveFrame{}
			sub.liveHead++
			remaining := len(sub.live) - sub.liveHead
			if remaining == 0 {
				sub.live = nil
				sub.liveHead = 0
			} else if sub.liveHead >= cap(sub.live)/2 {
				if cap(sub.live) > 64 && remaining <= cap(sub.live)/4 {
					compacted := make([]thread.LiveFrame, remaining, remaining*2)
					copy(compacted, sub.live[sub.liveHead:])
					sub.live = compacted
				} else {
					copy(sub.live, sub.live[sub.liveHead:])
					clear(sub.live[remaining:])
					sub.live = sub.live[:remaining]
				}
				sub.liveHead = 0
			}
			sub.mu.Unlock()
			liveCopy := live.Clone()
			if !sub.send(thread.StreamEvent{Kind: thread.StreamEventLive, Live: &liveCopy}) {
				if reason, invalidated := sub.checkInvalidated(); invalidated {
					sub.sendInvalidated(reason)
				}
				return
			}
			continue
		}
		sub.mu.Unlock()

		select {
		case <-sub.invalidatedCh:
			if reason, invalidated := sub.checkInvalidated(); invalidated {
				sub.sendInvalidated(reason)
			}
			return
		case <-sub.wake:
		case <-sub.ctx.Done():
			return
		case <-sub.closed:
			return
		}
	}
}
