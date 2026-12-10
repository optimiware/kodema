package server

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type threadTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newThreadTestClock(t time.Time) *threadTestClock {
	return &threadTestClock{now: t.UTC()}
}

func (c *threadTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *threadTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *threadTestClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func testThreadRoom(tenant, project, threadID string) thread.Room {
	return thread.Room{
		Scope: tenancy.Scope{
			TenantID:  id.TenantID(tenant),
			ProjectID: id.ProjectID(project),
		},
		ThreadID: id.ThreadID(threadID),
	}
}

func TestInMemoryThreadBus_PublishReadDedupeAndRingBound(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	roomA := testThreadRoom("tenant-a", "proj-a", "task-1")
	roomB := testThreadRoom("tenant-a", "proj-a", "task-2")

	// First publish gets seq 1.
	f1 := thread.Frame{
		ID:       "frm-1",
		TS:       clock.Now(),
		Kind:     thread.KindChat,
		Author:   "human/alice",
		Body:     "hello",
		Mentions: []string{"@bob"},
		Refs:     []string{"kv://sha256:0000000000000000000000000000000000000000000000000000000000000000"},
		Meta:     map[string]string{"k": "v"},
	}
	res1, err := bus.PublishFrame(ctx, roomA, f1)
	if err != nil {
		t.Fatalf("PublishFrame 1: %v", err)
	}
	if res1.ID != "frm-1" || res1.Seq != 1 || res1.Duplicate {
		t.Fatalf("res1 = %+v; want ID=frm-1 Seq=1 Duplicate=false", res1)
	}

	// Mutating caller slices/maps must not mutate stored frames.
	f1.Mentions[0] = "mutated"
	f1.Meta["k"] = "mutated"

	// Duplicate publish within 1h returns original seq and Duplicate=true.
	clock.Advance(30 * time.Minute)
	resDup, err := bus.PublishFrame(ctx, roomA, thread.Frame{
		ID:     "frm-1",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "duplicate",
	})
	if err != nil {
		t.Fatalf("PublishFrame dup: %v", err)
	}
	if !resDup.Duplicate || resDup.Seq != 1 || resDup.ID != "frm-1" {
		t.Fatalf("resDup = %+v; want Duplicate=true Seq=1", resDup)
	}

	// Same frame ID in a different room is independent and starts at seq 1.
	resB, err := bus.PublishFrame(ctx, roomB, thread.Frame{
		ID:     "frm-1",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "other room",
	})
	if err != nil {
		t.Fatalf("PublishFrame roomB: %v", err)
	}
	if resB.Duplicate || resB.Seq != 1 {
		t.Fatalf("resB = %+v; want Duplicate=false Seq=1", resB)
	}

	// After 1h dedupe window expires, the same frame ID is accepted again with a new seq.
	clock.Advance(31 * time.Minute)
	resAfterWindow, err := bus.PublishFrame(ctx, roomA, thread.Frame{
		ID:     "frm-1",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "after window",
	})
	if err != nil {
		t.Fatalf("PublishFrame after window: %v", err)
	}
	if resAfterWindow.Duplicate || resAfterWindow.Seq != 2 {
		t.Fatalf("resAfterWindow = %+v; want Duplicate=false Seq=2", resAfterWindow)
	}

	// ReadFrames returns deep clones and honors afterSeq + limit.
	frames, err := bus.ReadFrames(ctx, roomA, 0, 1)
	if err != nil {
		t.Fatalf("ReadFrames limit 1: %v", err)
	}
	if len(frames) != 1 || frames[0].Seq != 1 || frames[0].Mentions[0] != "@bob" || frames[0].Meta["k"] != "v" {
		t.Fatalf("frames[0] = %+v; want seq 1 with unmutated mentions/meta", frames)
	}
	frames[0].Meta["k"] = "caller-mutated"
	framesAgain, err := bus.ReadFrames(ctx, roomA, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames all: %v", err)
	}
	if len(framesAgain) != 2 || framesAgain[0].Meta["k"] != "v" || framesAgain[1].Seq != 2 {
		t.Fatalf("framesAgain = %+v; want 2 intact frames", framesAgain)
	}

	// Ring buffer bound: publishing MaxRoomMessages+50 retains only the latest MaxRoomMessages.
	const extra = 50
	for i := 0; i < thread.MaxRoomMessages+extra; i++ {
		_, err := bus.PublishFrame(ctx, roomA, thread.Frame{
			ID:     fmt.Sprintf("ring-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindAgent,
			Author: "execution/exec-1",
			Body:   "msg",
		})
		if err != nil {
			t.Fatalf("PublishFrame ring %d: %v", i, err)
		}
	}
	retained, err := bus.ReadFrames(ctx, roomA, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames retained: %v", err)
	}
	if len(retained) != thread.MaxRoomMessages {
		t.Fatalf("retained len = %d; want %d", len(retained), thread.MaxRoomMessages)
	}
	wantLastSeq := uint64(2 + thread.MaxRoomMessages + extra)
	wantFirstSeq := wantLastSeq - uint64(thread.MaxRoomMessages) + 1
	if retained[0].Seq != wantFirstSeq || retained[len(retained)-1].Seq != wantLastSeq {
		t.Fatalf("retained seq range = [%d..%d]; want [%d..%d]",
			retained[0].Seq, retained[len(retained)-1].Seq, wantFirstSeq, wantLastSeq)
	}
}

func TestInMemoryThreadBus_SubscribeReplayCaughtUpAndLive(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-a", "task-sub")

	// Empty room emits caught_up with LastSeq == opts.AfterSeq.
	emptySub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 7, IncludeLive: false})
	if err != nil {
		t.Fatalf("Subscribe empty: %v", err)
	}
	select {
	case evt := <-emptySub.Events():
		if evt.Kind != thread.StreamEventCaughtUp || evt.LastSeq != 7 {
			t.Fatalf("empty room evt = %+v; want caught_up LastSeq=7", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for empty room caught_up")
	}
	_ = emptySub.Close(ctx)

	// Publish 3 durable frames.
	for i := 1; i <= 3; i++ {
		if _, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("f-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   fmt.Sprintf("msg-%d", i),
		}); err != nil {
			t.Fatalf("PublishFrame %d: %v", i, err)
		}
	}

	// Subscribe after seq 1 with live enabled.
	subLive, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 1, IncludeLive: true})
	if err != nil {
		t.Fatalf("Subscribe live: %v", err)
	}
	defer func() { _ = subLive.Close(ctx) }()

	// Subscribe with live disabled.
	subNoLive, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 3, IncludeLive: false})
	if err != nil {
		t.Fatalf("Subscribe no-live: %v", err)
	}
	defer func() { _ = subNoLive.Close(ctx) }()

	// Expect seq 2, seq 3, caught_up(3) on subLive.
	nextEvent := func(ch <-chan thread.StreamEvent) thread.StreamEvent {
		t.Helper()
		select {
		case evt, ok := <-ch:
			if !ok {
				t.Fatal("subscription closed unexpectedly")
			}
			return evt
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for stream event")
			return thread.StreamEvent{}
		}
	}

	e1 := nextEvent(subLive.Events())
	e2 := nextEvent(subLive.Events())
	e3 := nextEvent(subLive.Events())
	if e1.Kind != thread.StreamEventFrame || e1.Frame.Seq != 2 {
		t.Fatalf("e1 = %+v; want frame seq 2", e1)
	}
	if e2.Kind != thread.StreamEventFrame || e2.Frame.Seq != 3 {
		t.Fatalf("e2 = %+v; want frame seq 3", e2)
	}
	if e3.Kind != thread.StreamEventCaughtUp || e3.LastSeq != 3 {
		t.Fatalf("e3 = %+v; want caught_up LastSeq=3", e3)
	}

	// Drain caught_up on subNoLive.
	if cu := nextEvent(subNoLive.Events()); cu.Kind != thread.StreamEventCaughtUp || cu.LastSeq != 3 {
		t.Fatalf("subNoLive caught_up = %+v; want LastSeq=3", cu)
	}

	// Publish live delta -> delivered only to subLive, not subNoLive.
	if err := bus.PublishLive(ctx, room, thread.LiveFrame{
		TS:     clock.Now(),
		Kind:   thread.LiveKindDelta,
		Author: "execution/exec-1",
		Body:   "token-1",
	}); err != nil {
		t.Fatalf("PublishLive: %v", err)
	}
	liveEvt := nextEvent(subLive.Events())
	if liveEvt.Kind != thread.StreamEventLive || liveEvt.Live == nil || liveEvt.Live.Body != "token-1" {
		t.Fatalf("liveEvt = %+v; want live token-1", liveEvt)
	}

	// Publish durable frame 4 -> delivered to both subLive and subNoLive (and subNoLive never saw live).
	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID:     "f-4",
		TS:     clock.Now(),
		Kind:   thread.KindAgent,
		Author: "execution/exec-1",
		Body:   "final",
	}); err != nil {
		t.Fatalf("PublishFrame 4: %v", err)
	}
	if evt := nextEvent(subLive.Events()); evt.Kind != thread.StreamEventFrame || evt.Frame.Seq != 4 {
		t.Fatalf("subLive frame 4 = %+v", evt)
	}
	if evt := nextEvent(subNoLive.Events()); evt.Kind != thread.StreamEventFrame || evt.Frame.Seq != 4 {
		t.Fatalf("subNoLive frame 4 = %+v (must not receive live frames)", evt)
	}
}

func TestInMemoryThreadBus_LiveOverflowNonBlocking(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-a", "task-overflow")
	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{IncludeLive: true})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(ctx) }()

	// Do NOT drain sub.Events() while flooding live frames well past buffer capacity
	// (threadSubEventChannelSize + threadLiveBufferSize). PublishLive must never block.
	const totalLive = threadSubEventChannelSize + threadLiveBufferSize + 100
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < totalLive; i++ {
			if err := bus.PublishLive(ctx, room, thread.LiveFrame{
				TS:     clock.Now(),
				Kind:   thread.LiveKindDelta,
				Author: "execution/exec-1",
				Body:   fmt.Sprintf("chunk-%d", i),
			}); err != nil {
				t.Errorf("PublishLive %d: %v", i, err)
				return
			}
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("PublishLive blocked on slow subscriber")
	}

	// Publish a sentinel durable frame so we know when the subscriber has caught up.
	if _, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID:     "sentinel",
		TS:     clock.Now(),
		Kind:   thread.KindDecision,
		Author: thread.SystemAuthor,
		Body:   "done",
	}); err != nil {
		t.Fatalf("PublishFrame sentinel: %v", err)
	}

	var totalDropped uint64
	sawSentinel := false
	timeout := time.After(3 * time.Second)
	for !sawSentinel {
		select {
		case evt, ok := <-sub.Events():
			if !ok {
				t.Fatal("sub closed before sentinel")
			}
			switch evt.Kind {
			case thread.StreamEventLiveOverflow:
				totalDropped += evt.Dropped
			case thread.StreamEventFrame:
				if evt.Frame != nil && evt.Frame.ID == "sentinel" {
					sawSentinel = true
				}
			}
		case <-timeout:
			t.Fatal("timed out draining events")
		}
	}
	if totalDropped == 0 {
		t.Fatal("expected StreamEventLiveOverflow with Dropped > 0 for slow subscriber")
	}
}

func TestInMemoryThreadBus_PurgeAndInvalidation(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	roomP1 := testThreadRoom("tenant-a", "proj-1", "task-1")
	roomP2 := testThreadRoom("tenant-a", "proj-2", "task-2")
	roomOtherTenant := testThreadRoom("tenant-b", "proj-1", "task-3")

	// Purging nonexistent room is idempotent and returns nil.
	if err := bus.Purge(ctx, roomP1); err != nil {
		t.Fatalf("Purge empty: %v", err)
	}

	if _, err := bus.PublishFrame(ctx, roomP1, thread.Frame{
		ID:     "f-purge",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "before purge",
	}); err != nil {
		t.Fatalf("PublishFrame before purge: %v", err)
	}
	if err := bus.Purge(ctx, roomP1); err != nil {
		t.Fatalf("Purge roomP1: %v", err)
	}
	frames, err := bus.ReadFrames(ctx, roomP1, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames after purge: %v", err)
	}
	if len(frames) != 0 {
		t.Fatalf("ReadFrames after purge = %d; want 0", len(frames))
	}
	// Dedupe table cleared on purge: same ID publishes as non-duplicate, and nextSeq remains monotonic.
	res, err := bus.PublishFrame(ctx, roomP1, thread.Frame{
		ID:     "f-purge",
		TS:     clock.Now(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "after purge",
	})
	if err != nil {
		t.Fatalf("PublishFrame after purge: %v", err)
	}
	if res.Duplicate || res.Seq != 2 {
		t.Fatalf("expected non-duplicate seq=2 after purge, got %+v", res)
	}

	// Open subscriptions across rooms.
	subP1, err := bus.Subscribe(ctx, roomP1, thread.SubscribeOptions{})
	if err != nil {
		t.Fatalf("Subscribe P1: %v", err)
	}
	subP2, err := bus.Subscribe(ctx, roomP2, thread.SubscribeOptions{})
	if err != nil {
		t.Fatalf("Subscribe P2: %v", err)
	}
	subOther, err := bus.Subscribe(ctx, roomOtherTenant, thread.SubscribeOptions{})
	if err != nil {
		t.Fatalf("Subscribe Other: %v", err)
	}
	defer func() { _ = subOther.Close(ctx) }()

	// Drain initial caught_up on all three.
	drainCaughtUp := func(sub thread.Subscription) {
		t.Helper()
		for {
			select {
			case evt, ok := <-sub.Events():
				if !ok {
					t.Fatal("closed before caught_up")
				}
				if evt.Kind == thread.StreamEventCaughtUp {
					return
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for caught_up")
			}
		}
	}
	drainCaughtUp(subP1)
	drainCaughtUp(subP2)
	drainCaughtUp(subOther)

	// Project-scoped invalidation affects ONLY proj-1 in tenant-a.
	bus.NotifyInvalidation(tenancy.Scope{TenantID: "tenant-a", ProjectID: "proj-1"})
	expectInvalidated := func(name string, sub thread.Subscription) {
		t.Helper()
		sawInvalidated := false
		timeout := time.After(2 * time.Second)
		for {
			select {
			case evt, ok := <-sub.Events():
				if !ok {
					if !sawInvalidated {
						t.Fatalf("%s closed without StreamEventInvalidated", name)
					}
					if class, ok := fault.ClassOf(sub.Err()); !ok || class != fault.Unauthenticated {
						t.Fatalf("%s Err() = %v; want Unauthenticated", name, sub.Err())
					}
					return
				}
				if evt.Kind == thread.StreamEventInvalidated {
					sawInvalidated = true
				}
			case <-timeout:
				t.Fatalf("%s timed out waiting for invalidation close", name)
			}
		}
	}
	expectInvalidated("subP1", subP1)

	// subP2 and subOther must still be alive.
	if _, err := bus.PublishFrame(ctx, roomP2, thread.Frame{
		ID: "alive-p2", TS: clock.Now(), Kind: thread.KindChat, Author: "human/a", Body: "still open",
	}); err != nil {
		t.Fatalf("PublishFrame P2: %v", err)
	}
	select {
	case evt := <-subP2.Events():
		if evt.Kind != thread.StreamEventFrame || evt.Frame.ID != "alive-p2" {
			t.Fatalf("subP2 evt = %+v; want alive-p2", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subP2 did not receive frame after unrelated project invalidation")
	}

	// Tenant-wide invalidation on tenant-a closes subP2, while tenant-b stays alive.
	bus.NotifyInvalidation(tenancy.Scope{TenantID: "tenant-a"})
	expectInvalidated("subP2", subP2)

	if _, err := bus.PublishFrame(ctx, roomOtherTenant, thread.Frame{
		ID: "alive-other", TS: clock.Now(), Kind: thread.KindChat, Author: "human/b", Body: "still open",
	}); err != nil {
		t.Fatalf("PublishFrame Other: %v", err)
	}
	select {
	case evt := <-subOther.Events():
		if evt.Kind != thread.StreamEventFrame || evt.Frame.ID != "alive-other" {
			t.Fatalf("subOther evt = %+v; want alive-other", evt)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subOther did not receive frame after other tenant invalidation")
	}

	// Close is idempotent and terminates remaining subscriptions cleanly.
	if err := bus.Close(ctx); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := bus.Close(ctx); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
}

func TestInMemoryThreadBus_ConcurrentSubscribeAndPublishNoMiss(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-a", "task-race")
	const total = 200

	var pubWG sync.WaitGroup
	pubWG.Add(1)
	go func() {
		defer pubWG.Done()
		for i := 1; i <= total; i++ {
			_, err := bus.PublishFrame(ctx, room, thread.Frame{
				ID:     fmt.Sprintf("race-%d", i),
				TS:     clock.Now(),
				Kind:   thread.KindAgent,
				Author: "execution/exec-1",
				Body:   fmt.Sprintf("body-%d", i),
			})
			if err != nil {
				t.Errorf("PublishFrame %d: %v", i, err)
				return
			}
		}
	}()

	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 0, IncludeLive: false})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(ctx) }()

	var seenSeq uint64
	timeout := time.After(5 * time.Second)
	for seenSeq < total {
		select {
		case evt, ok := <-sub.Events():
			if !ok {
				t.Fatalf("sub closed early at seq %d/%d", seenSeq, total)
			}
			if evt.Kind != thread.StreamEventFrame {
				continue
			}
			if evt.Frame.Seq != seenSeq+1 {
				t.Fatalf("out-of-order or duplicate frame: got seq %d, want %d", evt.Frame.Seq, seenSeq+1)
			}
			seenSeq = evt.Frame.Seq
		case <-timeout:
			t.Fatalf("timed out at seq %d/%d", seenSeq, total)
		}
	}
	pubWG.Wait()
}

func TestInMemoryThreadBus_InvalidationPreemptsBlockedSendAndDrainsStaleFrames(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-inv", "task-inv")
	// Pre-populate more frames than threadSubEventChannelSize so pump() fills
	// sub.events completely and blocks inside sub.send(...).
	const total = threadSubEventChannelSize + 12
	for i := 1; i <= total; i++ {
		if _, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("stale-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   fmt.Sprintf("frame-%d", i),
		}); err != nil {
			t.Fatalf("PublishFrame %d: %v", i, err)
		}
	}

	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 0, IncludeLive: false})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Wait until pump has filled the outbound events channel and is blocked.
	memSub := sub.(*inMemoryThreadSub)
	deadline := time.Now().Add(2 * time.Second)
	for len(memSub.events) < threadSubEventChannelSize {
		if time.Now().After(deadline) {
			t.Fatalf("sub.events len = %d; expected channel to fill", len(memSub.events))
		}
		time.Sleep(time.Millisecond)
	}

	// Invalidate while pump is blocked in send(); must preempt immediately,
	// drain all buffered stale frames, and emit ONLY StreamEventInvalidated.
	bus.NotifyInvalidation(room.Scope)

	select {
	case <-memSub.pumpDone:
	case <-time.After(2 * time.Second):
		t.Fatal("pump did not exit promptly after NotifyInvalidation while blocked on send")
	}

	var got []thread.StreamEvent
	for evt := range sub.Events() {
		got = append(got, evt)
	}
	if len(got) != 1 || got[0].Kind != thread.StreamEventInvalidated {
		t.Fatalf("events after blocked invalidation = %+v; want exactly [StreamEventInvalidated] with zero stale frames", got)
	}
	if class, ok := fault.ClassOf(sub.Err()); !ok || class != fault.Unauthenticated {
		t.Fatalf("sub.Err() = %v; want Unauthenticated", sub.Err())
	}
}

func TestInMemoryThreadBus_SlowConsumerDurableQueueCap(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-slow", "task-slow")
	sub, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{AfterSeq: 0, IncludeLive: false})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	memSub := sub.(*inMemoryThreadSub)

	// Flood more durable frames than thread.MaxRoomMessages + channel buffer
	// without reading sub.Events(). PublishFrame must never block and sub must
	// close with a slow-consumer error.
	const flood = thread.MaxRoomMessages + threadSubEventChannelSize + 32
	for i := 1; i <= flood; i++ {
		if _, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("slow-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindAgent,
			Author: "execution/exec-1",
			Body:   "msg",
		}); err != nil {
			t.Fatalf("PublishFrame %d: %v", i, err)
		}
	}

	select {
	case <-memSub.pumpDone:
	case <-time.After(2 * time.Second):
		t.Fatal("slow subscriber pump did not exit after durable queue overflow")
	}
	if class, ok := fault.ClassOf(sub.Err()); !ok || class != fault.DependencyUnavailable {
		t.Fatalf("slow consumer sub.Err() = %v; want DependencyUnavailable", sub.Err())
	}
	// Drain channel to confirm it is closed.
	for range sub.Events() {
	}
}

func TestInMemoryThreadBus_MonotonicSeqAcrossPurge(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	room := testThreadRoom("tenant-a", "proj-mono", "task-mono")
	for i := 1; i <= 3; i++ {
		res, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("stage1-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   "s1",
		})
		if err != nil {
			t.Fatalf("PublishFrame stage1-%d: %v", i, err)
		}
		if res.Seq != uint64(i) {
			t.Fatalf("stage1-%d seq = %d; want %d", i, res.Seq, i)
		}
	}

	if err := bus.Purge(ctx, room); err != nil {
		t.Fatalf("Purge: %v", err)
	}

	for i := 1; i <= 2; i++ {
		res, err := bus.PublishFrame(ctx, room, thread.Frame{
			ID:     fmt.Sprintf("stage2-%d", i),
			TS:     clock.Now(),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   "s2",
		})
		if err != nil {
			t.Fatalf("PublishFrame stage2-%d: %v", i, err)
		}
		wantSeq := uint64(3 + i)
		if res.Seq != wantSeq {
			t.Fatalf("stage2-%d seq = %d; want %d (must stay monotonic across Purge)", i, res.Seq, wantSeq)
		}
	}
}
