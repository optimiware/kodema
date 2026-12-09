package natsdriver

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	broker "github.com/optimiware/kodema/internal/adapter/integration/nats"
	"github.com/optimiware/kodema/internal/fault"
)

// threadReadBatchSize bounds each pull batch fetched by ReadSubject so large
// archives (including unlimited reads when limit <= 0) stream in bounded
// chunks without truncating at a hardcoded total.
const threadReadBatchSize = 512

var _ broker.ThreadClient = (*Client)(nil)

// threadStreamHandle is the minimal per-stream JetStream surface consumed by
// *Client for durable task thread rooms.
type threadStreamHandle interface {
	LastSeqForSubject(ctx context.Context, subject string) (seq uint64, found bool, err error)
	ReadSubject(ctx context.Context, subject string, afterSeq uint64, targetSeq uint64, limit int) ([]broker.ThreadMessage, error)
	SubscribeSubject(
		ctx context.Context,
		subject string,
		afterSeq uint64,
		onMessage func(msg broker.ThreadMessage, numPending uint64),
		onEmpty func(),
	) (driverSubscription, error)
	PurgeSubject(ctx context.Context, subject string) error
}

// jetStreamThreadStore is the minimal JetStream thread-room seam consumed by
// *Client. Production clients satisfy it via *natsJetStream; unit tests inject
// a deterministic fake without opening a socket.
type jetStreamThreadStore interface {
	PublishSeq(ctx context.Context, subject string, payload []byte, msgID string) (broker.ThreadPublishAck, error)
	ThreadStream(ctx context.Context, stream string) (threadStreamHandle, error)
}

func (c *Client) threadStore() (jetStreamThreadStore, error) {
	if store, ok := c.jetStream.(jetStreamThreadStore); ok && store != nil {
		return store, nil
	}
	if store, ok := c.streams.(jetStreamThreadStore); ok && store != nil {
		return store, nil
	}
	return nil, fault.New(fault.DependencyUnavailable, "broker thread JetStream support is unavailable")
}

// PublishJetStreamSeq publishes one deduplicated thread frame to JetStream and
// returns its authoritative stream sequence and duplicate flag.
func (c *Client) PublishJetStreamSeq(ctx context.Context, subject broker.Subject, msgID string, payload []byte) (broker.ThreadPublishAck, error) {
	if c == nil {
		return broker.ThreadPublishAck{}, fault.New(fault.InvalidInput, "broker client is nil")
	}
	if err := subject.Validate(); err != nil {
		return broker.ThreadPublishAck{}, err
	}
	if strings.TrimSpace(msgID) == "" {
		return broker.ThreadPublishAck{}, fault.New(fault.InvalidInput, "broker thread publication identity is empty")
	}
	if err := c.ready(ctx); err != nil {
		return broker.ThreadPublishAck{}, err
	}
	store, err := c.threadStore()
	if err != nil {
		return broker.ThreadPublishAck{}, err
	}
	ack, err := store.PublishSeq(ctx, string(subject), payload, msgID)
	if err != nil {
		return broker.ThreadPublishAck{}, mapError("broker thread publication failed", err)
	}
	return ack, nil
}

// ReadJetStreamSubject reads stored messages on subject from stream with
// stream sequence strictly greater than afterSeq, returning immediately with
// an empty slice when the stream or subject has no matching messages.
func (c *Client) ReadJetStreamSubject(ctx context.Context, streamName string, subject broker.Subject, afterSeq uint64, limit int) ([]broker.ThreadMessage, error) {
	if c == nil {
		return nil, fault.New(fault.InvalidInput, "broker client is nil")
	}
	if strings.TrimSpace(streamName) == "" {
		return nil, fault.New(fault.InvalidInput, "broker stream name is empty")
	}
	if err := subject.Validate(); err != nil {
		return nil, err
	}
	if err := c.ready(ctx); err != nil {
		return nil, err
	}
	if limit < 0 {
		limit = 0
	}
	store, err := c.threadStore()
	if err != nil {
		return nil, err
	}
	stream, err := store.ThreadStream(ctx, streamName)
	if err != nil {
		if errors.Is(err, errStreamNotFound) {
			return nil, nil
		}
		return nil, mapError("broker thread stream lookup failed", err)
	}
	lastSeq, found, err := stream.LastSeqForSubject(ctx, string(subject))
	if err != nil {
		return nil, mapError("broker thread subject lookup failed", err)
	}
	if !found || lastSeq <= afterSeq {
		return nil, nil
	}
	messages, err := stream.ReadSubject(ctx, string(subject), afterSeq, lastSeq, limit)
	if err != nil {
		return nil, mapError("broker thread read failed", err)
	}
	return messages, nil
}

// SubscribeJetStreamSubject opens an ordered JetStream subscription on subject
// starting strictly after afterSeq. OnCaughtUp fires exactly once after replay
// reaches the backlog tail (or immediately when the subject has no backlog).
func (c *Client) SubscribeJetStreamSubject(ctx context.Context, streamName string, subject broker.Subject, afterSeq uint64, cb broker.ThreadStreamCallbacks) (broker.Subscription, error) {
	if c == nil {
		return nil, fault.New(fault.InvalidInput, "broker client is nil")
	}
	if strings.TrimSpace(streamName) == "" {
		return nil, fault.New(fault.InvalidInput, "broker stream name is empty")
	}
	if err := subject.Validate(); err != nil {
		return nil, err
	}
	if cb.OnMessage == nil {
		return nil, fault.New(fault.InvalidInput, "broker thread message handler is nil")
	}
	if err := c.ready(ctx); err != nil {
		return nil, err
	}
	store, err := c.threadStore()
	if err != nil {
		return nil, err
	}
	stream, err := store.ThreadStream(ctx, streamName)
	if err != nil {
		if errors.Is(err, errStreamNotFound) {
			return nil, fault.New(fault.DependencyUnavailable, "broker thread stream not found")
		}
		return nil, mapError("broker thread stream lookup failed", err)
	}
	lastSeq, found, err := stream.LastSeqForSubject(ctx, string(subject))
	if err != nil {
		return nil, mapError("broker thread subject lookup failed", err)
	}
	targetSeq := uint64(0)
	if found {
		targetSeq = lastSeq
	}

	var (
		caughtUpOnce sync.Once
		seenAny      atomic.Bool
		maxSeenSeq   atomic.Uint64
	)
	recordSeen := func(seq uint64) {
		seenAny.Store(true)
		for {
			cur := maxSeenSeq.Load()
			if seq <= cur || maxSeenSeq.CompareAndSwap(cur, seq) {
				return
			}
		}
	}
	emitCaughtUp := func(seq uint64) {
		if cb.OnCaughtUp == nil {
			return
		}
		caughtUpOnce.Do(func() {
			if maxSeq := maxSeenSeq.Load(); maxSeq > seq {
				seq = maxSeq
			}
			cb.OnCaughtUp(seq)
		})
	}

	handlerCtx, cancel := context.WithCancel(ctx)
	sub := &subscription{client: c, cancel: cancel}

	onMessage := func(msg broker.ThreadMessage, numPending uint64) {
		if targetSeq <= afterSeq {
			emitCaughtUp(afterSeq)
		}
		recordSeen(msg.Seq)
		if err := cb.OnMessage(handlerCtx, msg); err != nil && c.handlerError != nil {
			c.handlerError(string(subject), err)
		}
		if msg.Seq >= targetSeq || numPending == 0 {
			emitCaughtUp(msg.Seq)
		}
	}
	onEmpty := func() {
		if seenAny.Load() {
			return
		}
		emitCaughtUp(afterSeq)
	}

	driverSub, err := stream.SubscribeSubject(handlerCtx, string(subject), afterSeq, onMessage, onEmpty)
	if err != nil {
		cancel()
		return nil, mapError("broker thread subscription failed", err)
	}
	sub.driver = driverSub

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		cancel()
		_ = driverSub.Unsubscribe()
		return nil, fault.New(fault.DependencyUnavailable, "broker client is closed")
	}
	if c.subs == nil {
		c.subs = make(map[*subscription]struct{})
	}
	c.subs[sub] = struct{}{}
	c.mu.Unlock()

	if targetSeq <= afterSeq {
		emitCaughtUp(afterSeq)
	}
	return sub, nil
}

// PurgeJetStreamSubject idempotently purges all stored messages for subject
// from streamName. A missing stream or already-empty subject succeeds with nil.
func (c *Client) PurgeJetStreamSubject(ctx context.Context, streamName string, subject broker.Subject) error {
	if c == nil {
		return fault.New(fault.InvalidInput, "broker client is nil")
	}
	if strings.TrimSpace(streamName) == "" {
		return fault.New(fault.InvalidInput, "broker stream name is empty")
	}
	if err := subject.Validate(); err != nil {
		return err
	}
	if err := c.ready(ctx); err != nil {
		return err
	}
	store, err := c.threadStore()
	if err != nil {
		return err
	}
	stream, err := store.ThreadStream(ctx, streamName)
	if err != nil {
		if errors.Is(err, errStreamNotFound) {
			return nil
		}
		return mapError("broker thread stream lookup failed", err)
	}
	if err := stream.PurgeSubject(ctx, string(subject)); err != nil {
		if errors.Is(err, errStreamNotFound) {
			return nil
		}
		return mapError("broker thread purge failed", err)
	}
	return nil
}

var _ jetStreamThreadStore = (*natsJetStream)(nil)

func (publisher *natsJetStream) PublishSeq(ctx context.Context, subject string, payload []byte, msgID string) (broker.ThreadPublishAck, error) {
	ack, err := publisher.stream.Publish(ctx, subject, payload, jetstream.WithMsgID(msgID))
	if err != nil {
		return broker.ThreadPublishAck{}, err
	}
	return broker.ThreadPublishAck{
		Seq:       ack.Sequence,
		Duplicate: ack.Duplicate,
	}, nil
}

func (publisher *natsJetStream) ThreadStream(ctx context.Context, name string) (threadStreamHandle, error) {
	stream, err := publisher.stream.Stream(ctx, name)
	if err != nil {
		if errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil, errStreamNotFound
		}
		return nil, err
	}
	return &natsThreadStream{stream: stream}, nil
}

type natsThreadStream struct {
	stream jetstream.Stream
}

func (s *natsThreadStream) LastSeqForSubject(ctx context.Context, subject string) (uint64, bool, error) {
	msg, err := s.stream.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	return msg.Sequence, true, nil
}

func (s *natsThreadStream) ReadSubject(ctx context.Context, subject string, afterSeq uint64, targetSeq uint64, limit int) ([]broker.ThreadMessage, error) {
	if afterSeq == math.MaxUint64 {
		return nil, nil
	}
	cfg := jetstream.ConsumerConfig{
		FilterSubject:     subject,
		DeliverPolicy:     jetstream.DeliverAllPolicy,
		AckPolicy:         jetstream.AckNonePolicy,
		MemoryStorage:     true,
		InactiveThreshold: 10 * time.Second,
	}
	if afterSeq > 0 {
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = afterSeq + 1
	}
	consumer, err := s.stream.CreateConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if info := consumer.CachedInfo(); info != nil && info.Name != "" {
		consumerName := info.Name
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = s.stream.DeleteConsumer(cleanupCtx, consumerName)
		}()
	}

	out := make([]broker.ThreadMessage, 0)
	for limit <= 0 || len(out) < limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batchSize := threadReadBatchSize
		if limit > 0 {
			remaining := limit - len(out)
			if remaining < batchSize {
				batchSize = remaining
			}
		}
		batch, err := consumer.FetchNoWait(batchSize)
		if err != nil {
			return nil, err
		}
		got := 0
		var lastDelivered uint64
		var metaErr error
		for msg := range batch.Messages() {
			if metaErr != nil {
				continue
			}
			meta, err := msg.Metadata()
			if err != nil {
				metaErr = err
				continue
			}
			seq := meta.Sequence.Stream
			lastDelivered = seq
			got++
			if seq > afterSeq && (limit <= 0 || len(out) < limit) {
				out = append(out, broker.ThreadMessage{
					Seq:     seq,
					Payload: append([]byte(nil), msg.Data()...),
				})
			}
		}
		if metaErr != nil {
			return nil, metaErr
		}
		if err := batch.Error(); err != nil {
			return nil, err
		}
		if got == 0 || lastDelivered >= targetSeq {
			break
		}
	}
	return out, nil
}

func (s *natsThreadStream) SubscribeSubject(
	ctx context.Context,
	subject string,
	afterSeq uint64,
	onMessage func(msg broker.ThreadMessage, numPending uint64),
	onEmpty func(),
) (driverSubscription, error) {
	cfg := jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{subject},
		DeliverPolicy:  jetstream.DeliverAllPolicy,
	}
	switch {
	case afterSeq == math.MaxUint64:
		cfg.DeliverPolicy = jetstream.DeliverNewPolicy
	case afterSeq > 0:
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = afterSeq + 1
	}
	consumer, err := s.stream.OrderedConsumer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	cc, err := consumer.Consume(func(msg jetstream.Msg) {
		meta, err := msg.Metadata()
		if err != nil {
			return
		}
		onMessage(broker.ThreadMessage{
			Seq:     meta.Sequence.Stream,
			Payload: append([]byte(nil), msg.Data()...),
		}, meta.NumPending)
	})
	if err != nil {
		return nil, err
	}
	if info := consumer.CachedInfo(); info != nil && info.NumPending == 0 {
		onEmpty()
	}
	return &jetStreamConsumeSubscription{cc: cc}, nil
}

func (s *natsThreadStream) PurgeSubject(ctx context.Context, subject string) error {
	err := s.stream.Purge(ctx, jetstream.WithPurgeSubject(subject))
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	return err
}

// jetStreamConsumeSubscription adapts a jetstream.ConsumeContext to
// driverSubscription so *Client.Close drains and joins it alongside Core NATS
// subscriptions.
type jetStreamConsumeSubscription struct {
	cc   jetstream.ConsumeContext
	once sync.Once
}

func (s *jetStreamConsumeSubscription) Drain() error {
	s.once.Do(func() {
		if s.cc != nil {
			s.cc.Stop()
			<-s.cc.Closed()
		}
	})
	return nil
}

func (s *jetStreamConsumeSubscription) Unsubscribe() error {
	if s.cc != nil {
		s.cc.Stop()
	}
	return nil
}
