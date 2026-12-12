//go:build component

package messaging_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/id"
	natsdriver "github.com/optimiware/kodema/internal/server/drivers/nats"
	support "github.com/optimiware/kodema/test/support/infrastructure/messaging"
)

// TestJetStreamThreadRoomLifecycle proves EnsureStreams provisions
// KODEMA_THREADS with the declared bounds, and that the NATS ThreadBus
// delivers deduplicated durable publication, monotonic sequence assignment,
// cursor replay, live subscription with caught_up and Core NATS live deltas,
// and idempotent purge against a real JetStream server.
func TestJetStreamThreadRoomLifecycle(t *testing.T) {
	support.TrackTest(t)
	instance := support.StartNATS(t)
	ctx := instance.Shard.Context()

	driverClient := instance.DialDriver(t, instance.DriverConfig("conn-thread-streams"))
	if err := driverClient.EnsureStreams(ctx, natsdriver.StreamConfig{}); err != nil {
		t.Fatalf("EnsureStreams: %v", err)
	}
	// Repeat call is idempotent.
	if err := driverClient.EnsureStreams(ctx, natsdriver.StreamConfig{}); err != nil {
		t.Fatalf("EnsureStreams repeat: %v", err)
	}

	info := instance.StreamInfo(t, natsdriver.ThreadsStreamName)
	cfg := info.Config
	if len(cfg.Subjects) != 1 || cfg.Subjects[0] != natsdriver.ThreadsStreamSubjects {
		t.Fatalf("KODEMA_THREADS subjects = %v; want [%s]", cfg.Subjects, natsdriver.ThreadsStreamSubjects)
	}
	if cfg.Storage != jetstream.FileStorage {
		t.Fatalf("KODEMA_THREADS storage = %v; want file", cfg.Storage)
	}
	if cfg.Retention != jetstream.LimitsPolicy {
		t.Fatalf("KODEMA_THREADS retention = %v; want limits", cfg.Retention)
	}
	if cfg.Discard != jetstream.DiscardNew {
		t.Fatalf("KODEMA_THREADS discard = %v; want new", cfg.Discard)
	}
	if cfg.MaxAge != natsdriver.DefaultThreadsMaxAge {
		t.Fatalf("KODEMA_THREADS max age = %v; want %v", cfg.MaxAge, natsdriver.DefaultThreadsMaxAge)
	}
	if cfg.MaxBytes != natsdriver.DefaultThreadsMaxBytes {
		t.Fatalf("KODEMA_THREADS max bytes = %d; want %d", cfg.MaxBytes, natsdriver.DefaultThreadsMaxBytes)
	}
	if cfg.MaxMsgsPerSubject != natsdriver.DefaultThreadsMaxMsgsPerSubject {
		t.Fatalf("KODEMA_THREADS max msgs per subject = %d; want %d", cfg.MaxMsgsPerSubject, natsdriver.DefaultThreadsMaxMsgsPerSubject)
	}
	if cfg.MaxMsgSize != natsdriver.DefaultThreadsMaxMsgSize {
		t.Fatalf("KODEMA_THREADS max msg size = %d; want %d", cfg.MaxMsgSize, natsdriver.DefaultThreadsMaxMsgSize)
	}
	if cfg.Duplicates != natsdriver.DefaultDuplicateWindow {
		t.Fatalf("KODEMA_THREADS duplicates = %v; want %v", cfg.Duplicates, natsdriver.DefaultDuplicateWindow)
	}
	if cfg.DenyPurge {
		t.Fatal("KODEMA_THREADS deny purge = true; want false")
	}

	directory, _, _ := serviceIdentity("service-thread", projectScope())
	adapter := newBroker(t, instance, directory, "conn-thread-bus")
	bus := adapter.ThreadBus()

	room := thread.Room{
		Scope:    projectScope(),
		ThreadID: id.ThreadID("task-thread-1"),
	}

	// Reading an empty room returns immediately without hanging.
	emptyFrames, err := bus.ReadFrames(ctx, room, 0, 10)
	if err != nil {
		t.Fatalf("ReadFrames(empty): %v", err)
	}
	if len(emptyFrames) != 0 {
		t.Fatalf("ReadFrames(empty) = %d frames; want 0", len(emptyFrames))
	}

	// PublishFrame deduplicates via Nats-Msg-Id and assigns monotonic sequences.
	frame1 := thread.Frame{
		ID:     "frame-1",
		TS:     testNow(),
		Kind:   thread.KindChat,
		Author: "human/alice",
		Body:   "hello room",
	}
	res1, err := bus.PublishFrame(ctx, room, frame1)
	if err != nil {
		t.Fatalf("PublishFrame 1: %v", err)
	}
	if res1.ID != "frame-1" || res1.Seq == 0 || res1.Duplicate {
		t.Fatalf("res1 = %+v; want ID=frame-1 Seq>0 Duplicate=false", res1)
	}

	dup1, err := bus.PublishFrame(ctx, room, frame1)
	if err != nil {
		t.Fatalf("PublishFrame duplicate: %v", err)
	}
	if !dup1.Duplicate || dup1.Seq != res1.Seq {
		t.Fatalf("dup1 = %+v; want Seq=%d Duplicate=true", dup1, res1.Seq)
	}

	frame2 := thread.Frame{
		ID:     "frame-2",
		TS:     testNow().Add(time.Second),
		Kind:   thread.KindPrompt,
		Author: "human/alice",
		Body:   "run tests",
	}
	res2, err := bus.PublishFrame(ctx, room, frame2)
	if err != nil {
		t.Fatalf("PublishFrame 2: %v", err)
	}
	if res2.Seq <= res1.Seq || res2.Duplicate {
		t.Fatalf("res2 = %+v; want Seq > %d Duplicate=false", res2, res1.Seq)
	}

	// ReadFrames replays all frames and cursor-filtered frames with authoritative Seq.
	allFrames, err := bus.ReadFrames(ctx, room, 0, 10)
	if err != nil {
		t.Fatalf("ReadFrames(all): %v", err)
	}
	if len(allFrames) != 2 || allFrames[0].Seq != res1.Seq || allFrames[1].Seq != res2.Seq {
		t.Fatalf("ReadFrames(all) = %+v; want seqs %d, %d", allFrames, res1.Seq, res2.Seq)
	}
	afterFirst, err := bus.ReadFrames(ctx, room, res1.Seq, 10)
	if err != nil {
		t.Fatalf("ReadFrames(afterSeq=%d): %v", res1.Seq, err)
	}
	if len(afterFirst) != 1 || afterFirst[0].ID != "frame-2" || afterFirst[0].Seq != res2.Seq {
		t.Fatalf("ReadFrames(afterSeq) = %+v; want only frame-2", afterFirst)
	}

	// Subscribe replays backlog, emits caught_up, and delivers live durable + Core NATS frames.
	subCtx, cancelSub := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSub()
	sub, err := bus.Subscribe(subCtx, room, thread.SubscribeOptions{
		AfterSeq:    0,
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	ev1 := receive(t, sub.Events(), 10*time.Second, "replay frame 1")
	if ev1.Kind != thread.StreamEventFrame || ev1.Frame == nil || ev1.Frame.ID != "frame-1" || ev1.Frame.Seq != res1.Seq {
		t.Fatalf("ev1 = %+v; want frame-1 seq %d", ev1, res1.Seq)
	}
	ev2 := receive(t, sub.Events(), 10*time.Second, "replay frame 2")
	if ev2.Kind != thread.StreamEventFrame || ev2.Frame == nil || ev2.Frame.ID != "frame-2" || ev2.Frame.Seq != res2.Seq {
		t.Fatalf("ev2 = %+v; want frame-2 seq %d", ev2, res2.Seq)
	}
	evCaught := receive(t, sub.Events(), 10*time.Second, "caught_up")
	if evCaught.Kind != thread.StreamEventCaughtUp || evCaught.LastSeq != res2.Seq {
		t.Fatalf("evCaught = %+v; want caught_up lastSeq=%d", evCaught, res2.Seq)
	}

	// Publish a live Core NATS delta and a new durable frame.
	if err := bus.PublishLive(ctx, room, thread.LiveFrame{
		TS:     testNow().Add(2 * time.Second),
		Kind:   thread.LiveKindDelta,
		Author: "execution/exec-1",
		Body:   "partial output",
	}); err != nil {
		t.Fatalf("PublishLive: %v", err)
	}
	evLive := receive(t, sub.Events(), 10*time.Second, "live delta")
	if evLive.Kind != thread.StreamEventLive || evLive.Live == nil || evLive.Live.Body != "partial output" {
		t.Fatalf("evLive = %+v; want live delta 'partial output'", evLive)
	}

	res3, err := bus.PublishFrame(ctx, room, thread.Frame{
		ID:     "frame-3",
		TS:     testNow().Add(3 * time.Second),
		Kind:   thread.KindAgent,
		Author: "execution/exec-1",
		Body:   "done",
	})
	if err != nil {
		t.Fatalf("PublishFrame 3: %v", err)
	}
	ev3 := receive(t, sub.Events(), 10*time.Second, "live durable frame 3")
	if ev3.Kind != thread.StreamEventFrame || ev3.Frame == nil || ev3.Frame.ID != "frame-3" || ev3.Frame.Seq != res3.Seq {
		t.Fatalf("ev3 = %+v; want frame-3 seq %d", ev3, res3.Seq)
	}

	if err := sub.Close(context.Background()); err != nil {
		t.Fatalf("sub.Close: %v", err)
	}

	// Purge is idempotent and removes all stored frames for the room.
	if err := bus.Purge(ctx, room); err != nil {
		t.Fatalf("Purge 1: %v", err)
	}
	if err := bus.Purge(ctx, room); err != nil {
		t.Fatalf("Purge 2: %v", err)
	}
	afterPurge, err := bus.ReadFrames(ctx, room, 0, 10)
	if err != nil {
		t.Fatalf("ReadFrames after purge: %v", err)
	}
	if len(afterPurge) != 0 {
		t.Fatalf("ReadFrames after purge = %d frames; want 0", len(afterPurge))
	}

	// Subscribing to an empty room delivers caught_up immediately without hanging.
	emptySub, err := bus.Subscribe(subCtx, room, thread.SubscribeOptions{AfterSeq: 0})
	if err != nil {
		t.Fatalf("Subscribe(empty): %v", err)
	}
	defer func() { _ = emptySub.Close(context.Background()) }()
	emptyCaught := receive(t, emptySub.Events(), 5*time.Second, "empty room caught_up")
	if emptyCaught.Kind != thread.StreamEventCaughtUp || emptyCaught.LastSeq != 0 {
		t.Fatalf("emptyCaught = %+v; want caught_up lastSeq=0", emptyCaught)
	}
}

// TestJetStreamCrashRecoveryReconciliation proves against real JetStream that
// if a frame is published to the room before the database records an attempt or
// delivery acknowledgement (attempts == 0), reconciling via ReadFrames finds the
// exact retained logical frame and sequence without appending a duplicate.
func TestJetStreamCrashRecoveryReconciliation(t *testing.T) {
	support.TrackTest(t)
	instance := support.StartNATS(t)
	ctx := instance.Shard.Context()

	driverClient := instance.DialDriver(t, instance.DriverConfig("conn-thread-crash"))
	if err := driverClient.EnsureStreams(ctx, natsdriver.StreamConfig{}); err != nil {
		t.Fatalf("EnsureStreams: %v", err)
	}

	directory, _, _ := serviceIdentity("service-thread-crash", projectScope())
	adapter := newBroker(t, instance, directory, "conn-thread-crash-bus")
	bus := adapter.ThreadBus()

	room := thread.Room{
		Scope:    projectScope(),
		ThreadID: id.ThreadID("task-thread-crash-1"),
	}
	frame := thread.Frame{
		ID:       "frm-js-crash-1",
		TS:       testNow(),
		Kind:     thread.KindChat,
		Author:   "human/alice",
		Mentions: []string{"service/coder"},
		Body:     "Explain CI failure",
		Meta:     map[string]string{"mode": "chat"},
	}

	// Simulate first publish succeeding on JetStream followed by process death
	// before Postgres records attempts or delivered state.
	pub, err := bus.PublishFrame(ctx, room, frame)
	if err != nil {
		t.Fatalf("PublishFrame initial: %v", err)
	}
	if pub.Seq == 0 {
		t.Fatalf("PublishFrame seq = 0; want > 0")
	}

	// Recovery reads retained room history before attempting a second publish.
	retained, err := bus.ReadFrames(ctx, room, 0, thread.MaxRoomMessages)
	if err != nil {
		t.Fatalf("ReadFrames reconciliation: %v", err)
	}
	if len(retained) != 1 {
		t.Fatalf("retained frames = %d; want 1", len(retained))
	}
	got := retained[0]
	if got.ID != frame.ID || got.Seq != pub.Seq || got.Author != frame.Author || got.Body != frame.Body || len(got.Mentions) != 1 || got.Mentions[0] != "service/coder" {
		t.Fatalf("reconciled frame = %+v; want exact match for %+v at seq %d", got, frame, pub.Seq)
	}
}
