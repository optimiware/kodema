package thread

import (
	"context"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Room identifies one project-scoped task thread room.
type Room struct {
	Scope    tenancy.Scope
	ThreadID id.ThreadID
}

// Validate checks that the room names a valid project-scoped tenancy scope and
// a valid task identity. Tenant-wide scopes (ProjectID == "") are refused.
func (r Room) Validate() error {
	if err := r.Scope.Validate(); err != nil {
		return err
	}
	if !r.Scope.ProjectScoped() {
		return fault.New(fault.InvalidInput, "thread room requires a project scope")
	}
	if _, err := id.ParseThreadID(string(r.ThreadID)); err != nil {
		return fault.Wrap(fault.InvalidInput, "thread room task id is invalid", err)
	}
	return nil
}

// PublishResult reports the authoritative sequence and deduplication outcome
// assigned by the ThreadBus.
type PublishResult struct {
	ID        string
	Seq       uint64
	Duplicate bool
}

// SubscribeOptions configures a live thread room subscription.
type SubscribeOptions struct {
	AfterSeq    uint64
	IncludeLive bool
}

// StreamEventKind classifies one event delivered by a Subscription.
type StreamEventKind string

const (
	// StreamEventFrame delivers a durable room frame.
	StreamEventFrame StreamEventKind = "frame"
	// StreamEventLive delivers an ephemeral live frame.
	StreamEventLive StreamEventKind = "live"
	// StreamEventCaughtUp signals that replay has reached the live tail.
	StreamEventCaughtUp StreamEventKind = "caught_up"
	// StreamEventLiveOverflow reports dropped ephemeral live frames.
	StreamEventLiveOverflow StreamEventKind = "live_overflow"
	// StreamEventInvalidated reports fail-closed subscription invalidation.
	StreamEventInvalidated StreamEventKind = "invalidated"
)

var streamEventKinds = [...]StreamEventKind{
	StreamEventFrame,
	StreamEventLive,
	StreamEventCaughtUp,
	StreamEventLiveOverflow,
	StreamEventInvalidated,
}

// Valid reports whether kind is one of the declared stream event kinds.
func (k StreamEventKind) Valid() bool {
	for _, candidate := range streamEventKinds {
		if k == candidate {
			return true
		}
	}
	return false
}

// StreamEvent is one item yielded by a ThreadBus subscription.
type StreamEvent struct {
	Kind    StreamEventKind
	Frame   *Frame
	Live    *LiveFrame
	LastSeq uint64 // set on CaughtUp
	Dropped uint64 // set on LiveOverflow
	Reason  string // optional reason on Invalidated
}

// Subscription is one open live subscription to a thread room.
// Events() closes when the subscription ends (cancellation, Close, or fail-closed invalidation).
// Err() returns the terminal error (nil on normal close/cancel, or fault error on failure/invalidation).
type Subscription interface {
	Events() <-chan StreamEvent
	Err() error
	Close(ctx context.Context) error
}

// ThreadBus is the 5-method port for Live Thread Rooms (JetStream + Core NATS
// or in-memory).
type ThreadBus interface {
	PublishFrame(ctx context.Context, room Room, frame Frame) (PublishResult, error)
	PublishLive(ctx context.Context, room Room, frame LiveFrame) error
	ReadFrames(ctx context.Context, room Room, afterSeq uint64, limit int) ([]Frame, error)
	Subscribe(ctx context.Context, room Room, opts SubscribeOptions) (Subscription, error)
	Purge(ctx context.Context, room Room) error
}
