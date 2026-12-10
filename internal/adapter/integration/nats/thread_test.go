package nats_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/integration/nats"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

var _ thread.ThreadBus = (*nats.ThreadBus)(nil)

type fakeThreadSub struct {
	mu       sync.Mutex
	subject  nats.Subject
	afterSeq uint64
	cb       nats.ThreadStreamCallbacks
	closed   bool
	closeCh  chan struct{}
}

func (s *fakeThreadSub) Close(context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.closeCh)
	}
	s.mu.Unlock()
	return nil
}

func (s *fakeThreadSub) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// fakeThreadClient embeds fakeClient and implements the optional nats.ThreadClient extension.
type fakeThreadClient struct {
	*fakeClient

	tmu            sync.Mutex
	subscribeOrder []string
	nextSeq        uint64
	byMsgID        map[string]uint64
	stored         map[nats.Subject][]nats.ThreadMessage
	publishSeqErr  error
	readErr        error
	subJSErr       error
	purgeErr       error
	jsSubs         []*fakeThreadSub
	purgeCalls     int
	autoReplay     bool
	onSubscribeJS  func()
}

func newFakeThreadClient() *fakeThreadClient {
	return &fakeThreadClient{
		fakeClient: newFakeClient(),
		byMsgID:    make(map[string]uint64),
		stored:     make(map[nats.Subject][]nats.ThreadMessage),
		autoReplay: true,
	}
}

func (c *fakeThreadClient) Subscribe(ctx context.Context, subject nats.Subject, handler func(context.Context, []byte) error) (nats.Subscription, error) {
	c.tmu.Lock()
	c.subscribeOrder = append(c.subscribeOrder, "core:"+string(subject))
	c.tmu.Unlock()
	return c.fakeClient.Subscribe(ctx, subject, handler)
}

func (c *fakeThreadClient) PublishJetStreamSeq(_ context.Context, subject nats.Subject, msgID string, payload []byte) (nats.ThreadPublishAck, error) {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	if c.publishSeqErr != nil {
		return nats.ThreadPublishAck{}, c.publishSeqErr
	}
	if seq, exists := c.byMsgID[msgID]; exists {
		return nats.ThreadPublishAck{Seq: seq, Duplicate: true}, nil
	}
	c.nextSeq++
	seq := c.nextSeq
	c.byMsgID[msgID] = seq
	msg := nats.ThreadMessage{Seq: seq, Payload: append([]byte(nil), payload...)}
	c.stored[subject] = append(c.stored[subject], msg)
	subs := append([]*fakeThreadSub(nil), c.jsSubs...)
	// Deliver to matching open JS subs asynchronously so PublishFrame doesn't block on test readers.
	go func() {
		for _, s := range subs {
			if s.subject == subject && !s.isClosed() && msg.Seq > s.afterSeq {
				_ = s.cb.OnMessage(context.Background(), msg)
			}
		}
	}()
	return nats.ThreadPublishAck{Seq: seq, Duplicate: false}, nil
}

func (c *fakeThreadClient) ReadJetStreamSubject(_ context.Context, stream string, subject nats.Subject, afterSeq uint64, limit int) ([]nats.ThreadMessage, error) {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	if c.readErr != nil {
		return nil, c.readErr
	}
	if stream != nats.ThreadsStreamName {
		return nil, errors.New("unexpected stream: " + stream)
	}
	var out []nats.ThreadMessage
	for _, msg := range c.stored[subject] {
		if msg.Seq <= afterSeq {
			continue
		}
		out = append(out, nats.ThreadMessage{Seq: msg.Seq, Payload: append([]byte(nil), msg.Payload...)})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (c *fakeThreadClient) SubscribeJetStreamSubject(_ context.Context, stream string, subject nats.Subject, afterSeq uint64, cb nats.ThreadStreamCallbacks) (nats.Subscription, error) {
	c.tmu.Lock()
	c.subscribeOrder = append(c.subscribeOrder, "js:"+string(subject))
	if c.subJSErr != nil {
		err := c.subJSErr
		c.tmu.Unlock()
		return nil, err
	}
	if stream != nats.ThreadsStreamName {
		c.tmu.Unlock()
		return nil, errors.New("unexpected stream: " + stream)
	}
	sub := &fakeThreadSub{
		subject:  subject,
		afterSeq: afterSeq,
		cb:       cb,
		closeCh:  make(chan struct{}),
	}
	c.jsSubs = append(c.jsSubs, sub)
	var replay []nats.ThreadMessage
	if c.autoReplay {
		for _, msg := range c.stored[subject] {
			if msg.Seq > afterSeq {
				replay = append(replay, nats.ThreadMessage{Seq: msg.Seq, Payload: append([]byte(nil), msg.Payload...)})
			}
		}
	}
	autoReplay := c.autoReplay
	onSubscribeJS := c.onSubscribeJS
	c.tmu.Unlock()

	if onSubscribeJS != nil {
		onSubscribeJS()
	}

	if autoReplay {
		go func() {
			lastSeq := afterSeq
			for _, msg := range replay {
				if sub.isClosed() {
					return
				}
				_ = cb.OnMessage(context.Background(), msg)
				lastSeq = msg.Seq
			}
			if !sub.isClosed() && cb.OnCaughtUp != nil {
				cb.OnCaughtUp(lastSeq)
			}
		}()
	}
	return sub, nil
}

func (c *fakeThreadClient) PurgeJetStreamSubject(_ context.Context, stream string, subject nats.Subject) error {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	c.purgeCalls++
	if c.purgeErr != nil {
		return c.purgeErr
	}
	if stream != nats.ThreadsStreamName {
		return errors.New("unexpected stream: " + stream)
	}
	delete(c.stored, subject)
	return nil
}

func (c *fakeThreadClient) subOrder() []string {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	return append([]string(nil), c.subscribeOrder...)
}

func (c *fakeThreadClient) jsSubscriptions() []*fakeThreadSub {
	c.tmu.Lock()
	defer c.tmu.Unlock()
	return append([]*fakeThreadSub(nil), c.jsSubs...)
}

func testThreadRoom() thread.Room {
	return thread.Room{
		Scope:    testScope(),
		ThreadID: id.ThreadID("task-1"),
	}
}

func testThreadFrame(frameID, body string) thread.Frame {
	return thread.Frame{
		ID:     frameID,
		TS:     testNow(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   body,
	}
}

func testLiveFrame(body string) thread.LiveFrame {
	return thread.LiveFrame{
		TS:     testNow(),
		Kind:   thread.LiveKindDelta,
		Author: "execution/exec-1",
		Body:   body,
	}
}

func nextThreadEvent(t *testing.T, ch <-chan thread.StreamEvent) (thread.StreamEvent, bool) {
	t.Helper()
	select {
	case ev, ok := <-ch:
		return ev, ok
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for thread stream event")
		return thread.StreamEvent{}, false
	}
}

func TestThreadBusPublishReadPurgeAndRetryDedupe(t *testing.T) {
	// First client fails PublishJetStreamSeq once; second client succeeds.
	failing := newFakeThreadClient()
	failing.publishSeqErr = errBrokerDown
	healthy := newFakeThreadClient()

	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{failing, healthy}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	// Tenant-wide room is refused before dialing.
	badRoom := thread.Room{Scope: tenancy.Scope{TenantID: "tenant-a"}, ThreadID: "task-1"}
	if _, err := bus.PublishFrame(context.Background(), badRoom, testThreadFrame("f-bad", "nope")); err == nil {
		t.Fatal("accepted tenant-wide room")
	} else {
		requireClass(t, err, fault.InvalidInput)
	}
	if env.connector.callCount() != 0 {
		t.Fatalf("validation dialed %d times; want 0", env.connector.callCount())
	}

	// Publish retries across client discard preserving frame.ID and not mutating caller frame.
	frame := testThreadFrame("frame-1", "hello world")
	res, err := bus.PublishFrame(context.Background(), room, frame)
	if err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}
	if res.ID != "frame-1" || res.Seq != 1 || res.Duplicate {
		t.Fatalf("PublishResult = %+v; want ID=frame-1 Seq=1 Duplicate=false", res)
	}
	if frame.Seq != 0 {
		t.Fatalf("caller frame.Seq was mutated to %d", frame.Seq)
	}
	if env.connector.callCount() != 2 {
		t.Fatalf("connect calls = %d; want 2 (retry after discard)", env.connector.callCount())
	}

	// Duplicate publish reports Duplicate=true and same Seq.
	dupRes, err := bus.PublishFrame(context.Background(), room, frame)
	if err != nil {
		t.Fatalf("PublishFrame duplicate: %v", err)
	}
	if !dupRes.Duplicate || dupRes.Seq != 1 {
		t.Fatalf("duplicate PublishResult = %+v; want Seq=1 Duplicate=true", dupRes)
	}

	// Publish a second frame and verify ReadFrames stamps authoritative JetStream Seq and sorts ascending.
	res2, err := bus.PublishFrame(context.Background(), room, testThreadFrame("frame-2", "second"))
	if err != nil {
		t.Fatalf("PublishFrame 2: %v", err)
	}
	if res2.Seq != 2 {
		t.Fatalf("res2.Seq = %d; want 2", res2.Seq)
	}

	// Corrupt stored Seq in JSON to prove ReadFrames overwrites with authoritative msg.Seq.
	subj, _ := nats.ThreadSubject(room.Scope, room.ThreadID)
	healthy.tmu.Lock()
	healthy.stored[subj] = []nats.ThreadMessage{healthy.stored[subj][1], healthy.stored[subj][0]}
	healthy.tmu.Unlock()

	frames, err := bus.ReadFrames(context.Background(), room, 0, 10)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 2 || frames[0].Seq != 1 || frames[0].ID != "frame-1" || frames[1].Seq != 2 || frames[1].ID != "frame-2" {
		t.Fatalf("ReadFrames = %+v; want sorted seq 1 then seq 2", frames)
	}

	// PublishLive writes to ThreadLiveSubject via PublishCore.
	if err := bus.PublishLive(context.Background(), room, testLiveFrame("delta-1")); err != nil {
		t.Fatalf("PublishLive: %v", err)
	}
	coreCalls := healthy.coreCalls()
	wantLiveSubj, _ := nats.ThreadLiveSubject(room.Scope, room.ThreadID)
	if len(coreCalls) != 1 || coreCalls[0].subject != wantLiveSubj {
		t.Fatalf("coreCalls = %+v; want 1 call on %q", coreCalls, wantLiveSubj)
	}

	// Purge is idempotent and clears stored frames.
	if err := bus.Purge(context.Background(), room); err != nil {
		t.Fatalf("Purge 1: %v", err)
	}
	if err := bus.Purge(context.Background(), room); err != nil {
		t.Fatalf("Purge 2: %v", err)
	}
	frames, err = bus.ReadFrames(context.Background(), room, 0, 10)
	if err != nil || len(frames) != 0 {
		t.Fatalf("ReadFrames after purge = %+v, %v; want empty", frames, err)
	}
}

func TestThreadBusUnsupportedClientReturnsDependencyUnavailable(t *testing.T) {
	// Plain fakeClient does NOT implement nats.ThreadClient.
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{newFakeClient()}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	if _, err := bus.PublishFrame(context.Background(), room, testThreadFrame("f1", "body")); err == nil {
		t.Fatal("expected DependencyUnavailable for client without ThreadClient")
	} else {
		requireClass(t, err, fault.DependencyUnavailable)
	}
	if _, err := bus.ReadFrames(context.Background(), room, 0, 10); err == nil {
		t.Fatal("expected DependencyUnavailable for ReadFrames")
	} else {
		requireClass(t, err, fault.DependencyUnavailable)
	}
	if _, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{}); err == nil {
		t.Fatal("expected DependencyUnavailable for Subscribe")
	} else {
		requireClass(t, err, fault.DependencyUnavailable)
	}
	if err := bus.Purge(context.Background(), room); err == nil {
		t.Fatal("expected DependencyUnavailable for Purge")
	} else {
		requireClass(t, err, fault.DependencyUnavailable)
	}
}

func TestThreadBusSubscribeOrderReplayLiveAndCaughtUp(t *testing.T) {
	client := newFakeThreadClient()
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{client}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	if _, err := bus.PublishFrame(context.Background(), room, testThreadFrame("f1", "first")); err != nil {
		t.Fatalf("publish f1: %v", err)
	}
	if _, err := bus.PublishFrame(context.Background(), room, testThreadFrame("f2", "second")); err != nil {
		t.Fatalf("publish f2: %v", err)
	}

	sub, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{
		AfterSeq:    0,
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	// Verify project and tenant invalidation subscriptions were opened FIRST
	// before live and JetStream.
	order := client.subOrder()
	wantInv, _ := nats.InvalidationSubject(room.Scope)
	wantTenantInv, _ := nats.InvalidationSubject(tenancy.Scope{TenantID: room.Scope.TenantID})
	wantLive, _ := nats.ThreadLiveSubject(room.Scope, room.ThreadID)
	wantJS, _ := nats.ThreadSubject(room.Scope, room.ThreadID)
	if len(order) != 4 ||
		order[0] != "core:"+string(wantInv) ||
		order[1] != "core:"+string(wantTenantInv) ||
		order[2] != "core:"+string(wantLive) ||
		order[3] != "js:"+string(wantJS) {
		t.Fatalf("subscribe order = %v; want [core:%s core:%s core:%s js:%s]", order, wantInv, wantTenantInv, wantLive, wantJS)
	}

	// Receive replay frames 1 and 2, then caught_up(2).
	ev1, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev1.Kind != thread.StreamEventFrame || ev1.Frame == nil || ev1.Frame.ID != "f1" || ev1.Frame.Seq != 1 {
		t.Fatalf("ev1 = %+v (ok=%v); want frame f1 seq 1", ev1, ok)
	}
	ev2, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev2.Kind != thread.StreamEventFrame || ev2.Frame == nil || ev2.Frame.ID != "f2" || ev2.Frame.Seq != 2 {
		t.Fatalf("ev2 = %+v (ok=%v); want frame f2 seq 2", ev2, ok)
	}
	ev3, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev3.Kind != thread.StreamEventCaughtUp || ev3.LastSeq != 2 {
		t.Fatalf("ev3 = %+v (ok=%v); want caught_up lastSeq=2", ev3, ok)
	}

	// Deliver a live Core NATS frame.
	liveSub := client.subscriptions()[2]
	livePayload, _ := json.Marshal(testLiveFrame("streaming token"))
	if err := liveSub.deliver(context.Background(), livePayload); err != nil {
		t.Fatalf("deliver live: %v", err)
	}
	evLive, ok := nextThreadEvent(t, sub.Events())
	if !ok || evLive.Kind != thread.StreamEventLive || evLive.Live == nil || evLive.Live.Body != "streaming token" {
		t.Fatalf("evLive = %+v (ok=%v); want live streaming token", evLive, ok)
	}

	// Publish a new durable frame while subscribed.
	if _, err := bus.PublishFrame(context.Background(), room, testThreadFrame("f3", "live durable")); err != nil {
		t.Fatalf("publish f3: %v", err)
	}
	ev4, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev4.Kind != thread.StreamEventFrame || ev4.Frame == nil || ev4.Frame.ID != "f3" || ev4.Frame.Seq != 3 {
		t.Fatalf("ev4 = %+v (ok=%v); want frame f3 seq 3", ev4, ok)
	}
}

func TestThreadBusSubscribeLiveBufferOverflowNeverBlocksAndReportsDropped(t *testing.T) {
	client := newFakeThreadClient()
	client.autoReplay = false
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{client}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	sub, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	liveSub := client.subscriptions()[2]
	livePayload, _ := json.Marshal(testLiveFrame("burst"))

	// Flood 100 live frames without reading from sub.Events(): must never block.
	const total = 100
	for range total {
		if err := liveSub.deliver(context.Background(), livePayload); err != nil {
			t.Fatalf("deliver live frame: %v", err)
		}
	}

	// Drain until we see StreamEventLiveOverflow with Dropped > 0.
	var sawOverflow bool
	var dropped uint64
	var received int
	for range total {
		ev, ok := nextThreadEvent(t, sub.Events())
		if !ok {
			t.Fatal("events channel closed unexpectedly")
		}
		switch ev.Kind {
		case thread.StreamEventLiveOverflow:
			sawOverflow = true
			dropped += ev.Dropped
		case thread.StreamEventLive:
			received++
		}
		if sawOverflow {
			break
		}
	}
	if !sawOverflow || dropped == 0 {
		t.Fatalf("sawOverflow=%v dropped=%d received=%d; want overflow with dropped > 0", sawOverflow, dropped, received)
	}
}

func TestThreadBusSubscribeFailsClosedOnScopeInvalidation(t *testing.T) {
	client := newFakeThreadClient()
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{client}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	sub, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Wait for initial caught_up on empty room.
	ev, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev.Kind != thread.StreamEventCaughtUp {
		t.Fatalf("first event = %+v (ok=%v); want caught_up", ev, ok)
	}

	invSub := client.subscriptions()[0]

	// Cross-scope invalidation is refused and does NOT close the subscription.
	otherInv := mustJSON(t, validInvalidation(otherScope(), id.PrincipalID("service-1"), service.ServiceID("service-1")))
	if err := invSub.deliver(context.Background(), otherInv); err == nil {
		t.Fatal("cross-scope invalidation accepted; want refusal")
	}

	// Matching-scope invalidation immediately emits StreamEventInvalidated and closes.
	matchInv := mustJSON(t, validInvalidation(room.Scope, id.PrincipalID("service-1"), service.ServiceID("service-1")))
	if err := invSub.deliver(context.Background(), matchInv); err != nil {
		t.Fatalf("deliver matching invalidation: %v", err)
	}

	invEv, ok := nextThreadEvent(t, sub.Events())
	if !ok || invEv.Kind != thread.StreamEventInvalidated {
		t.Fatalf("event after invalidation = %+v (ok=%v); want invalidated", invEv, ok)
	}

	// Events channel closes immediately afterwards.
	if _, ok := nextThreadEvent(t, sub.Events()); ok {
		t.Fatal("received event after StreamEventInvalidated; want closed channel")
	}
	requireClass(t, sub.Err(), fault.Unauthenticated)

	// Underlying subscriptions are closed.
	invSub.waitClosed(t)
	client.subscriptions()[1].waitClosed(t)
	client.subscriptions()[2].waitClosed(t)
	for _, jsSub := range client.jsSubscriptions() {
		if !jsSub.isClosed() {
			t.Fatal("underlying JetStream subscription was not closed on invalidation")
		}
	}
}

func TestThreadBusSubscribeFailsClosedOnTenantWideInvalidation(t *testing.T) {
	client := newFakeThreadClient()
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{client}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	sub, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Wait for initial caught_up on empty room.
	ev, ok := nextThreadEvent(t, sub.Events())
	if !ok || ev.Kind != thread.StreamEventCaughtUp {
		t.Fatalf("first event = %+v (ok=%v); want caught_up", ev, ok)
	}

	subs := client.subscriptions()
	if len(subs) != 3 {
		t.Fatalf("core subscriptions = %d; want 3 (project inv, tenant inv, live)", len(subs))
	}
	projInvSub := subs[0]
	tenantInvSub := subs[1]
	liveSub := subs[2]

	wantTenantInv, err := nats.InvalidationSubject(tenancy.Scope{TenantID: room.Scope.TenantID})
	if err != nil {
		t.Fatalf("InvalidationSubject(tenant): %v", err)
	}
	if tenantInvSub.subject != wantTenantInv {
		t.Fatalf("tenant invalidation subject = %q; want %q", tenantInvSub.subject, wantTenantInv)
	}

	// Different-tenant tenant-wide invalidation and sibling-project invalidation
	// are both refused and must NOT close the subscription.
	otherTenantInv := mustJSON(t, validInvalidation(tenancy.Scope{TenantID: id.TenantID("tenant-b")}, id.PrincipalID("service-1"), service.ServiceID("service-1")))
	if err := tenantInvSub.deliver(context.Background(), otherTenantInv); err == nil {
		t.Fatal("other-tenant invalidation accepted; want refusal")
	}
	siblingProjectInv := mustJSON(t, validInvalidation(tenancy.Scope{TenantID: room.Scope.TenantID, ProjectID: id.ProjectID("project-other")}, id.PrincipalID("service-1"), service.ServiceID("service-1")))
	if err := tenantInvSub.deliver(context.Background(), siblingProjectInv); err == nil {
		t.Fatal("sibling-project invalidation accepted; want refusal")
	}

	// Tenant-wide invalidation covering room.Scope immediately emits
	// StreamEventInvalidated and closes the subscription.
	tenantWideInv := validInvalidation(tenancy.Scope{TenantID: room.Scope.TenantID}, id.PrincipalID("service-1"), service.ServiceID("service-1"))
	if err := tenantInvSub.deliver(context.Background(), mustJSON(t, tenantWideInv)); err != nil {
		t.Fatalf("deliver tenant-wide invalidation: %v", err)
	}

	invEv, ok := nextThreadEvent(t, sub.Events())
	if !ok || invEv.Kind != thread.StreamEventInvalidated || invEv.Reason != string(tenantWideInv.Reason) {
		t.Fatalf("event after tenant-wide invalidation = %+v (ok=%v); want invalidated with reason %q", invEv, ok, tenantWideInv.Reason)
	}

	// Events channel closes immediately afterwards.
	if _, ok := nextThreadEvent(t, sub.Events()); ok {
		t.Fatal("received event after StreamEventInvalidated; want closed channel")
	}
	requireClass(t, sub.Err(), fault.Unauthenticated)

	// All underlying subscriptions (project inv, tenant inv, live, JetStream) are closed.
	projInvSub.waitClosed(t)
	tenantInvSub.waitClosed(t)
	liveSub.waitClosed(t)
	for _, jsSub := range client.jsSubscriptions() {
		if !jsSub.isClosed() {
			t.Fatal("underlying JetStream subscription was not closed on tenant-wide invalidation")
		}
	}
}

func TestThreadBusSubscribeFailsCleanlyOnConcurrentDiscardClient(t *testing.T) {
	cases := []struct {
		name        string
		dialReplace bool
	}{
		{name: "client replaced by eager reconnect", dialReplace: true},
		{name: "client discarded with reconnect failure", dialReplace: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			baseline := runtime.NumGoroutine()

			first := newFakeThreadClient()
			first.autoReplay = false
			first.publishSeqErr = errBrokerDown

			var connector *fakeConnector
			var second *fakeThreadClient
			if tc.dialReplace {
				second = newFakeThreadClient()
				connector = &fakeConnector{clients: []nats.Client{first, second}}
			} else {
				connector = &fakeConnector{
					clients: []nats.Client{first},
					errs:    []error{nil, errBrokerDown},
				}
			}

			env := newBrokerEnv(t, brokerOptions{
				connector:   connector,
				maxAttempts: 1,
			})
			bus := env.broker.ThreadBus()
			room := testThreadRoom()

			enteredJS := make(chan struct{})
			discardDone := make(chan struct{})
			first.onSubscribeJS = func() {
				close(enteredJS)
				<-discardDone
			}

			// Trigger a concurrent discardClient between ensureClient and
			// registration in ThreadBus.Subscribe.
			discardErrCh := make(chan error, 1)
			go func() {
				<-enteredJS
				_, err := bus.PublishFrame(context.Background(), room, testThreadFrame("f-trigger", "trigger discard"))
				discardErrCh <- err
				close(discardDone)
			}()

			sub, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{
				IncludeLive: true,
			})
			requireClass(t, err, fault.DependencyUnavailable)
			if sub != nil {
				t.Fatalf("Subscribe returned non-nil sub %v on reset race", sub)
			}
			requireClass(t, <-discardErrCh, fault.DependencyUnavailable)

			// Every underlying subscription opened on the discarded client must be closed.
			coreSubs := first.subscriptions()
			if len(coreSubs) != 3 {
				t.Fatalf("opened core subscriptions on first client = %d; want 3", len(coreSubs))
			}
			for i, s := range coreSubs {
				if !s.isClosed() {
					t.Fatalf("core subscription %d (%s) leaked open after discard race", i, s.subject)
				}
			}
			jsSubs := first.jsSubscriptions()
			if len(jsSubs) != 1 {
				t.Fatalf("opened JS subscriptions on first client = %d; want 1", len(jsSubs))
			}
			if !jsSubs[0].isClosed() {
				t.Fatal("JS subscription leaked open after discard race")
			}

			if second != nil && (len(second.subscriptions()) != 0 || len(second.jsSubscriptions()) != 0) {
				t.Fatalf("replacement client received unexpected subscriptions: core=%d js=%d",
					len(second.subscriptions()), len(second.jsSubscriptions()))
			}

			// Zero goroutine leak.
			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) && runtime.NumGoroutine() > baseline+2 {
				time.Sleep(10 * time.Millisecond)
			}
			if got := runtime.NumGoroutine(); got > baseline+2 {
				t.Fatalf("goroutine count = %d; baseline = %d (possible leak)", got, baseline)
			}
		})
	}
}

func TestThreadBusCloseBrokerCloseAndContextCancelCleanly(t *testing.T) {
	baseline := runtime.NumGoroutine()

	client := newFakeThreadClient()
	env := newBrokerEnv(t, brokerOptions{
		connector: &fakeConnector{clients: []nats.Client{client}},
	})
	bus := env.broker.ThreadBus()
	room := testThreadRoom()

	// Context cancellation closes subscription cleanly with nil Err().
	ctx, cancel := context.WithCancel(context.Background())
	sub1, err := bus.Subscribe(ctx, room, thread.SubscribeOptions{IncludeLive: true})
	if err != nil {
		t.Fatalf("Subscribe 1: %v", err)
	}
	_, _ = nextThreadEvent(t, sub1.Events())
	cancel()
	for range sub1.Events() {
	}
	if err := sub1.Err(); err != nil {
		t.Fatalf("canceled sub Err() = %v; want nil", err)
	}
	// Idempotent concurrent Close calls never deadlock.
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_ = sub1.Close(context.Background())
		})
	}
	wg.Wait()

	// Broker.Close shuts down open thread subscriptions cleanly.
	sub2, err := bus.Subscribe(context.Background(), room, thread.SubscribeOptions{IncludeLive: true})
	if err != nil {
		t.Fatalf("Subscribe 2: %v", err)
	}
	_, _ = nextThreadEvent(t, sub2.Events())

	if err := env.broker.Close(context.Background()); err != nil {
		t.Fatalf("broker.Close: %v", err)
	}
	for range sub2.Events() {
	}
	if err := sub2.Err(); err != nil {
		t.Fatalf("closed sub2 Err() = %v; want nil", err)
	}

	// No goroutine leak.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > baseline+2 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+2 {
		t.Fatalf("goroutine count = %d; baseline = %d (possible leak)", got, baseline)
	}
}
