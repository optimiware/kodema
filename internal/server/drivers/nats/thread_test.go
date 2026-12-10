package natsdriver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/nats-io/nats.go/jetstream"

	broker "github.com/optimiware/kodema/internal/adapter/integration/nats"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeThreadStore struct {
	mu           sync.Mutex
	nextSeq      uint64
	byMsgID      map[string]uint64
	streams      map[string]*fakeThreadStream
	publishErr   error
	streamErr    error
	publishCalls int
}

func newFakeThreadStore() *fakeThreadStore {
	return &fakeThreadStore{
		byMsgID: make(map[string]uint64),
		streams: make(map[string]*fakeThreadStream),
	}
}

func (s *fakeThreadStore) Publish(_ context.Context, subject string, payload []byte, msgID string) error {
	_, err := s.PublishSeq(context.Background(), subject, payload, msgID)
	return err
}

func (s *fakeThreadStore) PublishSeq(ctx context.Context, subject string, payload []byte, msgID string) (broker.ThreadPublishAck, error) {
	if err := ctx.Err(); err != nil {
		return broker.ThreadPublishAck{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publishCalls++
	if s.publishErr != nil {
		return broker.ThreadPublishAck{}, s.publishErr
	}
	if seq, exists := s.byMsgID[msgID]; exists {
		return broker.ThreadPublishAck{Seq: seq, Duplicate: true}, nil
	}
	s.nextSeq++
	seq := s.nextSeq
	s.byMsgID[msgID] = seq
	stream, ok := s.streams[ThreadsStreamName]
	if !ok {
		stream = newFakeThreadStream()
		s.streams[ThreadsStreamName] = stream
	}
	stream.appendMessage(subject, broker.ThreadMessage{Seq: seq, Payload: append([]byte(nil), payload...)})
	return broker.ThreadPublishAck{Seq: seq, Duplicate: false}, nil
}

func (s *fakeThreadStore) ThreadStream(ctx context.Context, name string) (threadStreamHandle, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streamErr != nil {
		return nil, s.streamErr
	}
	stream, ok := s.streams[name]
	if !ok {
		return nil, errStreamNotFound
	}
	return stream, nil
}

func (s *fakeThreadStore) ensureStream(name string) *fakeThreadStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream, ok := s.streams[name]
	if !ok {
		stream = newFakeThreadStream()
		s.streams[name] = stream
	}
	return stream
}

type fakeThreadStream struct {
	mu           sync.Mutex
	messages     map[string][]broker.ThreadMessage
	readCalls    int
	lastLimit    int
	purgeCalls   int
	subDriver    *fakeDriverSubscription
	onMessage    func(broker.ThreadMessage, uint64)
	onEmpty      func()
	forceEmpty   bool
	readErr      error
	subscribeErr error
	purgeErr     error
	lastSeqErr   error
}

func newFakeThreadStream() *fakeThreadStream {
	return &fakeThreadStream{
		messages: make(map[string][]broker.ThreadMessage),
	}
}

func (s *fakeThreadStream) appendMessage(subject string, msg broker.ThreadMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages[subject] = append(s.messages[subject], msg)
}

func (s *fakeThreadStream) LastSeqForSubject(ctx context.Context, subject string) (uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastSeqErr != nil {
		return 0, false, s.lastSeqErr
	}
	msgs := s.messages[subject]
	if len(msgs) == 0 {
		return 0, false, nil
	}
	return msgs[len(msgs)-1].Seq, true, nil
}

func (s *fakeThreadStream) ReadSubject(ctx context.Context, subject string, afterSeq uint64, targetSeq uint64, limit int) ([]broker.ThreadMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.readCalls++
	s.lastLimit = limit
	if s.readErr != nil {
		return nil, s.readErr
	}
	var out []broker.ThreadMessage
	for _, msg := range s.messages[subject] {
		if msg.Seq <= afterSeq || msg.Seq > targetSeq {
			continue
		}
		out = append(out, broker.ThreadMessage{Seq: msg.Seq, Payload: append([]byte(nil), msg.Payload...)})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *fakeThreadStream) SubscribeSubject(
	ctx context.Context,
	subject string,
	afterSeq uint64,
	onMessage func(msg broker.ThreadMessage, numPending uint64),
	onEmpty func(),
) (driverSubscription, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.subscribeErr != nil {
		err := s.subscribeErr
		s.mu.Unlock()
		return nil, err
	}
	driver := &fakeDriverSubscription{}
	s.subDriver = driver
	s.onMessage = onMessage
	s.onEmpty = onEmpty
	forceEmpty := s.forceEmpty
	s.mu.Unlock()

	if forceEmpty {
		onEmpty()
	}
	return driver, nil
}

func (s *fakeThreadStream) PurgeSubject(ctx context.Context, subject string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.purgeCalls++
	if s.purgeErr != nil {
		return s.purgeErr
	}
	delete(s.messages, subject)
	return nil
}

func testThreadSubject(t *testing.T, threadID id.ThreadID) broker.Subject {
	t.Helper()
	subj, err := broker.ThreadSubject(tenancy.Scope{
		TenantID:  id.TenantID("tenant-a"),
		ProjectID: id.ProjectID("project-1"),
	}, threadID)
	if err != nil {
		t.Fatalf("ThreadSubject: %v", err)
	}
	return subj
}

func newThreadTestClient(t *testing.T) (*Client, *fakeThreadStore) {
	t.Helper()
	store := newFakeThreadStore()
	client := newClient(&fakeCore{}, store, Config{})
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client, store
}

func TestPublishJetStreamSeqDeduplicatesAndValidates(t *testing.T) {
	client, store := newThreadTestClient(t)
	subj := testThreadSubject(t, "task-1")

	ack1, err := client.PublishJetStreamSeq(context.Background(), subj, "frame-1", []byte(`{"id":"frame-1"}`))
	if err != nil {
		t.Fatalf("PublishJetStreamSeq 1: %v", err)
	}
	if ack1.Seq != 1 || ack1.Duplicate {
		t.Fatalf("ack1 = %+v; want seq=1 duplicate=false", ack1)
	}

	ack2, err := client.PublishJetStreamSeq(context.Background(), subj, "frame-1", []byte(`{"id":"frame-1"}`))
	if err != nil {
		t.Fatalf("PublishJetStreamSeq duplicate: %v", err)
	}
	if ack2.Seq != 1 || !ack2.Duplicate {
		t.Fatalf("ack2 = %+v; want seq=1 duplicate=true", ack2)
	}

	// Empty msgID and invalid subject are refused before touching the store.
	if _, err := client.PublishJetStreamSeq(context.Background(), subj, " ", []byte(`{}`)); err == nil {
		t.Fatal("accepted empty msgID")
	} else if class, _ := fault.ClassOf(err); class != fault.InvalidInput {
		t.Fatalf("fault class = %q; want invalid_input", class)
	}
	if _, err := client.PublishJetStreamSeq(context.Background(), broker.Subject("kodema.v1.tenant-a._.thread.task-1"), "frame-2", []byte(`{}`)); err == nil {
		t.Fatal("accepted tenant-wide thread subject")
	}

	// Dependency errors are mapped without leaking secrets.
	store.mu.Lock()
	store.publishErr = errors.New("nats error with token=supersecret")
	store.mu.Unlock()
	if _, err := client.PublishJetStreamSeq(context.Background(), subj, "frame-3", []byte(`{}`)); err == nil {
		t.Fatal("expected publish error")
	} else {
		if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
			t.Fatalf("fault class = %q; want dependency_unavailable", class)
		}
		if strings.Contains(err.Error(), "supersecret") {
			t.Fatalf("error leaked secret: %v", err)
		}
	}
}

func TestReadJetStreamSubjectEmptyAndCursor(t *testing.T) {
	client, store := newThreadTestClient(t)
	subj := testThreadSubject(t, "task-empty")

	// Missing stream returns empty slice without error.
	msgs, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, 10)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadJetStreamSubject(missing stream) = %v, %v; want nil, nil", msgs, err)
	}

	// Existing stream with empty subject returns immediately without calling ReadSubject.
	stream := store.ensureStream(ThreadsStreamName)
	msgs, err = client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, 10)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadJetStreamSubject(empty subject) = %v, %v; want nil, nil", msgs, err)
	}
	if stream.readCalls != 0 {
		t.Fatalf("ReadSubject called %d times on empty subject; want 0", stream.readCalls)
	}

	// Seed three messages.
	for i := range 3 {
		if _, err := client.PublishJetStreamSeq(context.Background(), subj, "id-"+string(rune('1'+i)), []byte(`{"n":1}`)); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	// afterSeq >= lastSeq returns immediately without calling ReadSubject.
	msgs, err = client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 3, 10)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadJetStreamSubject(afterSeq=3) = %v, %v; want nil, nil", msgs, err)
	}
	if stream.readCalls != 0 {
		t.Fatalf("ReadSubject called %d times when afterSeq >= lastSeq; want 0", stream.readCalls)
	}

	// afterSeq=1 with limit=0 passes unlimited (0) to ReadSubject and returns seqs 2 and 3.
	msgs, err = client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 1, 0)
	if err != nil {
		t.Fatalf("ReadJetStreamSubject(afterSeq=1): %v", err)
	}
	if len(msgs) != 2 || msgs[0].Seq != 2 || msgs[1].Seq != 3 {
		t.Fatalf("msgs = %+v; want seqs 2, 3", msgs)
	}
	if stream.lastLimit != 0 {
		t.Fatalf("limit passed to ReadSubject = %d; want 0", stream.lastLimit)
	}
}

func TestSubscribeJetStreamSubjectCaughtUpSemanticsAndCleanup(t *testing.T) {
	t.Run("empty subject fires caught_up immediately", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		store.ensureStream(ThreadsStreamName)
		subj := testThreadSubject(t, "task-sub-empty")

		var (
			mu       sync.Mutex
			caughtUp []uint64
			received []uint64
		)
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage: func(_ context.Context, msg broker.ThreadMessage) error {
				mu.Lock()
				received = append(received, msg.Seq)
				mu.Unlock()
				return nil
			},
			OnCaughtUp: func(lastSeq uint64) {
				mu.Lock()
				caughtUp = append(caughtUp, lastSeq)
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}

		mu.Lock()
		if len(caughtUp) != 1 || caughtUp[0] != 0 {
			t.Fatalf("caughtUp = %v; want [0]", caughtUp)
		}
		mu.Unlock()

		// Live message arriving after caught_up does not trigger a second OnCaughtUp.
		stream := store.ensureStream(ThreadsStreamName)
		stream.onMessage(broker.ThreadMessage{Seq: 1, Payload: []byte(`{"id":"1"}`)}, 0)

		mu.Lock()
		if len(caughtUp) != 1 || len(received) != 1 || received[0] != 1 {
			t.Fatalf("caughtUp=%v received=%v; want caughtUp=[0] received=[1]", caughtUp, received)
		}
		mu.Unlock()

		if err := sub.Close(context.Background()); err != nil {
			t.Fatalf("sub.Close: %v", err)
		}
		// Close is idempotent.
		if err := sub.Close(context.Background()); err != nil {
			t.Fatalf("sub.Close repeat: %v", err)
		}
		if drains, _ := stream.subDriver.counts(); drains != 1 {
			t.Fatalf("driver drains = %d; want 1", drains)
		}
	})

	t.Run("backlog replay fires caught_up once at tail", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		subj := testThreadSubject(t, "task-sub-backlog")
		for _, idStr := range []string{"f1", "f2", "f3"} {
			if _, err := client.PublishJetStreamSeq(context.Background(), subj, idStr, []byte(`{}`)); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}

		var (
			mu     sync.Mutex
			events []string
		)
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage: func(_ context.Context, msg broker.ThreadMessage) error {
				mu.Lock()
				events = append(events, "msg:"+string(rune('0'+msg.Seq)))
				mu.Unlock()
				return nil
			},
			OnCaughtUp: func(lastSeq uint64) {
				mu.Lock()
				events = append(events, "caught_up:"+string(rune('0'+lastSeq)))
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}

		stream := store.ensureStream(ThreadsStreamName)
		stream.onMessage(broker.ThreadMessage{Seq: 1}, 2)
		stream.onMessage(broker.ThreadMessage{Seq: 2}, 1)
		stream.onMessage(broker.ThreadMessage{Seq: 3}, 0)
		stream.onMessage(broker.ThreadMessage{Seq: 4}, 0)

		mu.Lock()
		got := strings.Join(events, ",")
		mu.Unlock()
		want := "msg:1,msg:2,msg:3,caught_up:3,msg:4"
		if got != want {
			t.Fatalf("events = %q; want %q", got, want)
		}

		// Client.Close closes tracked thread subscriptions too.
		if err := client.Close(context.Background()); err != nil {
			t.Fatalf("client.Close: %v", err)
		}
		if drains, _ := stream.subDriver.counts(); drains != 1 {
			t.Fatalf("driver drains on client.Close = %d; want 1", drains)
		}
		_ = sub
	})

	t.Run("purged backlog triggers onEmpty caught_up", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		subj := testThreadSubject(t, "task-sub-purged")
		if _, err := client.PublishJetStreamSeq(context.Background(), subj, "f1", []byte(`{}`)); err != nil {
			t.Fatalf("publish: %v", err)
		}
		stream := store.ensureStream(ThreadsStreamName)
		stream.forceEmpty = true

		var caughtUp []uint64
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage:  func(context.Context, broker.ThreadMessage) error { return nil },
			OnCaughtUp: func(lastSeq uint64) { caughtUp = append(caughtUp, lastSeq) },
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}
		defer func() { _ = sub.Close(context.Background()) }()

		if len(caughtUp) != 1 || caughtUp[0] != 0 {
			t.Fatalf("caughtUp = %v; want [0]", caughtUp)
		}
	})
}

func TestPurgeJetStreamSubjectIsIdempotent(t *testing.T) {
	client, store := newThreadTestClient(t)
	subj := testThreadSubject(t, "task-purge")

	// Missing stream is a no-op.
	if err := client.PurgeJetStreamSubject(context.Background(), ThreadsStreamName, subj); err != nil {
		t.Fatalf("PurgeJetStreamSubject(missing stream): %v", err)
	}

	if _, err := client.PublishJetStreamSeq(context.Background(), subj, "f1", []byte(`{}`)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := client.PurgeJetStreamSubject(context.Background(), ThreadsStreamName, subj); err != nil {
		t.Fatalf("PurgeJetStreamSubject 1: %v", err)
	}
	if err := client.PurgeJetStreamSubject(context.Background(), ThreadsStreamName, subj); err != nil {
		t.Fatalf("PurgeJetStreamSubject 2: %v", err)
	}

	msgs, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, 10)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadJetStreamSubject after purge = %v, %v; want empty", msgs, err)
	}
	if got := store.ensureStream(ThreadsStreamName).purgeCalls; got != 2 {
		t.Fatalf("purgeCalls = %d; want 2", got)
	}
}

// fakeJSStream / fakeJSConsumer implement the minimal jetstream.Stream and
// jetstream.Consumer methods used by natsThreadStream so production ReadSubject
// and SubscribeSubject logic can be exercised directly without a socket.
type fakeJSStream struct {
	jetstream.Stream

	mu              sync.Mutex
	bySubject       map[string][]broker.ThreadMessage
	createdConfigs  []jetstream.ConsumerConfig
	orderedConfigs  []jetstream.OrderedConsumerConfig
	deletedNames    []string
	lastConsumer    *fakeJSConsumer
	orderedConsumer *fakeJSConsumer
}

func newFakeJSStream() *fakeJSStream {
	return &fakeJSStream{
		bySubject: make(map[string][]broker.ThreadMessage),
	}
}

func (s *fakeJSStream) seed(subject string, count int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	msgs := make([]broker.ThreadMessage, 0, count)
	for i := 1; i <= count; i++ {
		msgs = append(msgs, broker.ThreadMessage{
			Seq:     uint64(i),
			Payload: []byte(fmt.Sprintf(`{"n":%d}`, i)),
		})
	}
	s.bySubject[subject] = msgs
}

func (s *fakeJSStream) GetLastMsgForSubject(_ context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	msgs := s.bySubject[subject]
	if len(msgs) == 0 {
		return nil, jetstream.ErrMsgNotFound
	}
	last := msgs[len(msgs)-1]
	return &jetstream.RawStreamMsg{
		Subject:  subject,
		Sequence: last.Seq,
		Data:     append([]byte(nil), last.Payload...),
	}, nil
}

func (s *fakeJSStream) CreateConsumer(_ context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createdConfigs = append(s.createdConfigs, cfg)
	var matching []broker.ThreadMessage
	for _, msg := range s.bySubject[cfg.FilterSubject] {
		if cfg.DeliverPolicy == jetstream.DeliverByStartSequencePolicy && msg.Seq < cfg.OptStartSeq {
			continue
		}
		matching = append(matching, msg)
	}
	c := &fakeJSConsumer{
		name:     fmt.Sprintf("consumer-%d", len(s.createdConfigs)),
		messages: matching,
	}
	s.lastConsumer = c
	return c, nil
}

func (s *fakeJSStream) DeleteConsumer(_ context.Context, name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletedNames = append(s.deletedNames, name)
	return nil
}

func (s *fakeJSStream) OrderedConsumer(_ context.Context, cfg jetstream.OrderedConsumerConfig) (jetstream.Consumer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.orderedConfigs = append(s.orderedConfigs, cfg)
	var pending uint64
	if cfg.DeliverPolicy != jetstream.DeliverNewPolicy && len(cfg.FilterSubjects) == 1 {
		for _, msg := range s.bySubject[cfg.FilterSubjects[0]] {
			if cfg.DeliverPolicy == jetstream.DeliverByStartSequencePolicy && msg.Seq < cfg.OptStartSeq {
				continue
			}
			pending++
		}
	}
	c := &fakeJSConsumer{
		name:       fmt.Sprintf("ordered-%d", len(s.orderedConfigs)),
		numPending: pending,
	}
	s.orderedConsumer = c
	return c, nil
}

type fakeJSConsumer struct {
	jetstream.Consumer

	mu         sync.Mutex
	name       string
	messages   []broker.ThreadMessage
	cursor     int
	fetchSizes []int
	numPending uint64
	consumeCtx *fakeJSConsumeContext
}

func (c *fakeJSConsumer) CachedInfo() *jetstream.ConsumerInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	return &jetstream.ConsumerInfo{
		Name:       c.name,
		NumPending: c.numPending,
	}
}

func (c *fakeJSConsumer) FetchNoWait(batch int) (jetstream.MessageBatch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fetchSizes = append(c.fetchSizes, batch)
	end := c.cursor + batch
	if end > len(c.messages) {
		end = len(c.messages)
	}
	slice := c.messages[c.cursor:end]
	c.cursor = end

	ch := make(chan jetstream.Msg, len(slice))
	for _, msg := range slice {
		ch <- fakeJSMsg{seq: msg.Seq, payload: append([]byte(nil), msg.Payload...)}
	}
	close(ch)
	return fakeJSMessageBatch{ch: ch}, nil
}

func (c *fakeJSConsumer) Consume(_ jetstream.MessageHandler, _ ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cc := &fakeJSConsumeContext{closed: make(chan struct{})}
	c.consumeCtx = cc
	return cc, nil
}

type fakeJSMessageBatch struct {
	ch  <-chan jetstream.Msg
	err error
}

func (b fakeJSMessageBatch) Messages() <-chan jetstream.Msg { return b.ch }
func (b fakeJSMessageBatch) Error() error                   { return b.err }

type fakeJSMsg struct {
	jetstream.Msg
	seq     uint64
	payload []byte
}

func (m fakeJSMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return &jetstream.MsgMetadata{
		Sequence: jetstream.SequencePair{Stream: m.seq},
	}, nil
}

func (m fakeJSMsg) Data() []byte {
	return m.payload
}

type fakeJSConsumeContext struct {
	jetstream.ConsumeContext
	once   sync.Once
	closed chan struct{}
}

func (cc *fakeJSConsumeContext) Stop() {
	cc.once.Do(func() { close(cc.closed) })
}

func (cc *fakeJSConsumeContext) Closed() <-chan struct{} {
	return cc.closed
}

type natsStreamWrapperStore struct {
	stream *natsThreadStream
}

func (s *natsStreamWrapperStore) Publish(context.Context, string, []byte, string) error {
	return nil
}

func (s *natsStreamWrapperStore) PublishSeq(context.Context, string, []byte, string) (broker.ThreadPublishAck, error) {
	return broker.ThreadPublishAck{}, nil
}

func (s *natsStreamWrapperStore) ThreadStream(_ context.Context, name string) (threadStreamHandle, error) {
	if name != ThreadsStreamName {
		return nil, errStreamNotFound
	}
	return s.stream, nil
}

func TestReadJetStreamSubjectUnlimitedReadsOver2000Messages(t *testing.T) {
	const totalMessages = 2500
	js := newFakeJSStream()
	subj := testThreadSubject(t, "task-archive")
	js.seed(string(subj), totalMessages)

	client := newClient(&fakeCore{}, &natsStreamWrapperStore{stream: &natsThreadStream{stream: js}}, Config{})
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	// limit=0 reads the full 2500-message archive without truncating at 2000.
	msgs, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, 0)
	if err != nil {
		t.Fatalf("ReadJetStreamSubject(limit=0): %v", err)
	}
	if len(msgs) != totalMessages {
		t.Fatalf("len(msgs) = %d; want %d", len(msgs), totalMessages)
	}
	for i, msg := range msgs {
		wantSeq := uint64(i + 1)
		if msg.Seq != wantSeq {
			t.Fatalf("msgs[%d].Seq = %d; want %d", i, msg.Seq, wantSeq)
		}
	}

	js.mu.Lock()
	fetchSizes := append([]int(nil), js.lastConsumer.fetchSizes...)
	deletedCount := len(js.deletedNames)
	js.mu.Unlock()
	if len(fetchSizes) < 5 {
		t.Fatalf("fetchSizes = %v; want multiple bounded batches", fetchSizes)
	}
	for i, sz := range fetchSizes {
		if sz <= 0 || sz > threadReadBatchSize {
			t.Fatalf("fetchSizes[%d] = %d; want in [1, %d]", i, sz, threadReadBatchSize)
		}
	}
	if deletedCount != 1 {
		t.Fatalf("deleted temporary consumers = %d; want 1", deletedCount)
	}

	// Negative limit also reads completely without truncation.
	msgsNeg, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, -10)
	if err != nil {
		t.Fatalf("ReadJetStreamSubject(limit=-10): %v", err)
	}
	if len(msgsNeg) != totalMessages {
		t.Fatalf("len(msgsNeg) = %d; want %d", len(msgsNeg), totalMessages)
	}

	// Explicit positive limit stops early at exactly that limit with bounded batch sizes.
	msgsLimited, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, 700)
	if err != nil {
		t.Fatalf("ReadJetStreamSubject(limit=700): %v", err)
	}
	if len(msgsLimited) != 700 || msgsLimited[0].Seq != 1 || msgsLimited[699].Seq != 700 {
		t.Fatalf("limited read returned %d msgs (first=%d last=%d); want 700 [1..700]",
			len(msgsLimited), msgsLimited[0].Seq, msgsLimited[len(msgsLimited)-1].Seq)
	}
	js.mu.Lock()
	limitedFetches := append([]int(nil), js.lastConsumer.fetchSizes...)
	js.mu.Unlock()
	if len(limitedFetches) != 2 || limitedFetches[0] != threadReadBatchSize || limitedFetches[1] != 700-threadReadBatchSize {
		t.Fatalf("limitedFetches = %v; want [%d %d]", limitedFetches, threadReadBatchSize, 700-threadReadBatchSize)
	}
}

func TestMaxUint64AfterSeqDoesNotOverflow(t *testing.T) {
	js := newFakeJSStream()
	subj := testThreadSubject(t, "task-maxuint64")
	js.seed(string(subj), 3)
	ts := &natsThreadStream{stream: js}

	client := newClient(&fakeCore{}, &natsStreamWrapperStore{stream: ts}, Config{})
	t.Cleanup(func() { _ = client.Close(context.Background()) })

	// 1. ReadJetStreamSubject with afterSeq=math.MaxUint64 returns empty without creating a consumer.
	msgs, err := client.ReadJetStreamSubject(context.Background(), ThreadsStreamName, subj, math.MaxUint64, 0)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadJetStreamSubject(MaxUint64) = %v, %v; want nil, nil", msgs, err)
	}

	// 2. Direct natsThreadStream.ReadSubject with afterSeq=math.MaxUint64 returns immediately without overflow.
	msgs, err = ts.ReadSubject(context.Background(), string(subj), math.MaxUint64, math.MaxUint64, 0)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("ReadSubject(MaxUint64) = %v, %v; want nil, nil", msgs, err)
	}
	js.mu.Lock()
	createdConsumers := len(js.createdConfigs)
	js.mu.Unlock()
	if createdConsumers != 0 {
		t.Fatalf("ReadSubject(MaxUint64) created %d consumers; want 0", createdConsumers)
	}

	// 3. SubscribeJetStreamSubject with afterSeq=math.MaxUint64 uses DeliverNewPolicy
	//    (never DeliverByStartSequencePolicy with wrapped OptStartSeq=0) and emits OnCaughtUp(math.MaxUint64).
	var (
		mu       sync.Mutex
		caughtUp []uint64
	)
	sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, math.MaxUint64, broker.ThreadStreamCallbacks{
		OnMessage: func(context.Context, broker.ThreadMessage) error { return nil },
		OnCaughtUp: func(lastSeq uint64) {
			mu.Lock()
			caughtUp = append(caughtUp, lastSeq)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("SubscribeJetStreamSubject(MaxUint64): %v", err)
	}
	defer func() { _ = sub.Close(context.Background()) }()

	js.mu.Lock()
	ordered := append([]jetstream.OrderedConsumerConfig(nil), js.orderedConfigs...)
	js.mu.Unlock()
	if len(ordered) != 1 {
		t.Fatalf("ordered consumer calls = %d; want 1", len(ordered))
	}
	if ordered[0].DeliverPolicy != jetstream.DeliverNewPolicy {
		t.Fatalf("DeliverPolicy = %v; want DeliverNewPolicy", ordered[0].DeliverPolicy)
	}
	if ordered[0].OptStartSeq != 0 {
		t.Fatalf("OptStartSeq = %d; want 0", ordered[0].OptStartSeq)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(caughtUp) != 1 || caughtUp[0] != math.MaxUint64 {
		t.Fatalf("caughtUp = %v; want [%d]", caughtUp, uint64(math.MaxUint64))
	}
}

func TestSubscribeJetStreamSubjectOnEmptyVsLiveMessageOrdering(t *testing.T) {
	t.Run("onEmpty after message observed is a no-op", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		subj := testThreadSubject(t, "task-race-noop")
		for _, msgID := range []string{"m1", "m2"} {
			if _, err := client.PublishJetStreamSeq(context.Background(), subj, msgID, []byte(`{}`)); err != nil {
				t.Fatalf("publish %s: %v", msgID, err)
			}
		}

		var (
			mu     sync.Mutex
			events []string
		)
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage: func(_ context.Context, msg broker.ThreadMessage) error {
				mu.Lock()
				events = append(events, fmt.Sprintf("msg:%d", msg.Seq))
				mu.Unlock()
				return nil
			},
			OnCaughtUp: func(lastSeq uint64) {
				mu.Lock()
				events = append(events, fmt.Sprintf("caught_up:%d", lastSeq))
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}
		defer func() { _ = sub.Close(context.Background()) }()

		stream := store.ensureStream(ThreadsStreamName)
		stream.onMessage(broker.ThreadMessage{Seq: 1}, 1)
		// Stale onEmpty firing after seq 1 was already observed must be ignored.
		stream.onEmpty()
		stream.onMessage(broker.ThreadMessage{Seq: 2}, 0)

		mu.Lock()
		got := strings.Join(events, ",")
		mu.Unlock()
		want := "msg:1,msg:2,caught_up:2"
		if got != want {
			t.Fatalf("events = %q; want %q", got, want)
		}
	})

	t.Run("onEmpty firing during OnMessage never emits stale caught_up", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		subj := testThreadSubject(t, "task-race-inflight")
		if _, err := client.PublishJetStreamSeq(context.Background(), subj, "m1", []byte(`{}`)); err != nil {
			t.Fatalf("publish: %v", err)
		}

		stream := store.ensureStream(ThreadsStreamName)
		var (
			mu     sync.Mutex
			events []string
		)
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage: func(_ context.Context, msg broker.ThreadMessage) error {
				// Simulate onEmpty racing while OnMessage is in flight.
				stream.onEmpty()
				mu.Lock()
				events = append(events, fmt.Sprintf("msg:%d", msg.Seq))
				mu.Unlock()
				return nil
			},
			OnCaughtUp: func(lastSeq uint64) {
				mu.Lock()
				events = append(events, fmt.Sprintf("caught_up:%d", lastSeq))
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}
		defer func() { _ = sub.Close(context.Background()) }()

		stream.onMessage(broker.ThreadMessage{Seq: 1}, 0)

		mu.Lock()
		got := strings.Join(events, ",")
		mu.Unlock()
		want := "msg:1,caught_up:1"
		if got != want {
			t.Fatalf("events = %q; want %q", got, want)
		}
	})

	t.Run("emitCaughtUp clamps LastSeq to maxSeenSeq", func(t *testing.T) {
		client, store := newThreadTestClient(t)
		subj := testThreadSubject(t, "task-race-clamp")
		for i := range 5 {
			if _, err := client.PublishJetStreamSeq(context.Background(), subj, fmt.Sprintf("m%d", i+1), []byte(`{}`)); err != nil {
				t.Fatalf("publish: %v", err)
			}
		}

		var (
			mu       sync.Mutex
			caughtUp []uint64
		)
		sub, err := client.SubscribeJetStreamSubject(context.Background(), ThreadsStreamName, subj, 0, broker.ThreadStreamCallbacks{
			OnMessage: func(context.Context, broker.ThreadMessage) error { return nil },
			OnCaughtUp: func(lastSeq uint64) {
				mu.Lock()
				caughtUp = append(caughtUp, lastSeq)
				mu.Unlock()
			},
		})
		if err != nil {
			t.Fatalf("SubscribeJetStreamSubject: %v", err)
		}
		defer func() { _ = sub.Close(context.Background()) }()

		stream := store.ensureStream(ThreadsStreamName)
		// Observe seq 4 while still pending, then trigger caughtUp with a smaller seq 2.
		stream.onMessage(broker.ThreadMessage{Seq: 4}, 1)
		stream.onMessage(broker.ThreadMessage{Seq: 2}, 0)

		mu.Lock()
		defer mu.Unlock()
		if len(caughtUp) != 1 || caughtUp[0] != 4 {
			t.Fatalf("caughtUp = %v; want [4] (clamped to maxSeenSeq)", caughtUp)
		}
	})
}
