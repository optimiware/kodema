package turn

import (
	"context"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/id"
)

// Clock supplies authoritative UTC timestamps.
type Clock interface {
	Now() time.Time
}

// IDSource mints unique identities for turns, deliveries, events, and claims.
type IDSource interface {
	NewEventID() (id.EventID, error)
}

// TokenSource mints cryptographically random unguessable claim tokens.
type TokenSource interface {
	NewClaimToken() (string, error)
}

// ServiceReader looks up a service account in project scope.
type ServiceReader interface {
	ReadService(context.Context, service.ServiceReadRequest) (service.Service, error)
}

// ThreadReader looks up a thread row in project scope.
type ThreadReader interface {
	Get(context.Context, tenancy.Scope, id.ThreadID) (thread.Thread, error)
}

// ListFilter scopes bounded turn reads for a thread or service.
type ListFilter struct {
	ThreadID   id.ThreadID
	ServiceID  service.ServiceID
	ActiveOnly bool
	Limit      int
	IncludeAll bool
}

// CheckoutResolver holds an authorized repository observation through one
// admission. Bound threads already own their exact checkout.
type CommitCheckout func(PinnedContext, []store.Lock) error
type CheckoutResolver func(context.Context, identity.Principal, ThreadMeta, CommitCheckout) error

// AdmitUnit is the complete atomic commit unit for admitting a durable room
// frame plus zero or more disposable agent turns under a thread row lock.
type AdmitUnit struct {
	Scope                  tenancy.Scope
	ThreadID               id.ThreadID
	ExpectedContentVersion uint64
	ExpectedNextSeq        uint64
	ExpectedPin            PinnedContext // relational observation, including private binding identity
	CheckoutLocks          []store.Lock
	ServiceVersions        map[service.ServiceID]uint64
	NextAdmissionSeq       uint64
	Delivery               Delivery
	Turns                  []Turn
	At                     time.Time
	Authority              []authorize.AuthorityRead
	Audit                  []event.Audit
	Events                 []event.Envelope
}

// MarkDeliveredUnit atomically records broker acknowledgement, clears staged
// payload bytes, and unlocks any linked queued turns for claiming.
type MarkDeliveredUnit struct {
	Scope      tenancy.Scope
	DeliveryID string
	ThreadID   id.ThreadID
	FrameID    string
	Kind       DeliveryKind
	BrokerSeq  uint64
	At         time.Time
	TurnIDs    []TurnID
	Events     []event.Envelope
}

// ClaimUnit atomically claims a FIFO head or reclaims an expired lease.
type ClaimUnit struct {
	Scope           tenancy.Scope
	ThreadID        id.ThreadID
	ServiceID       service.ServiceID
	ServiceVersion  uint64
	TurnID          TurnID
	ExpectedVersion uint64
	ExpectedState   State
	ExpectedPin     PinnedContext
	ExpectedAttempt int
	ExpectedLease   *time.Time
	NextAttempt     int
	ClaimTokenHash  [32]byte
	ClaimedAt       time.Time
	LeaseExpiresAt  time.Time
	At              time.Time
	Events          []event.Envelope
}

// HeartbeatUnit renews a still-live claim. Concurrent valid completions
// may retry the bumped row version under the same claim proof.
type HeartbeatUnit struct {
	Scope              tenancy.Scope
	TurnID             TurnID
	ServiceVersion     uint64
	ExpectedAttempt    int
	ExpectedClaimHash  [32]byte
	NextLeaseExpiresAt time.Time
	At                 time.Time
}

// CompleteUnit atomically completes an active turn and stages the immutable
// reply delivery intent in one transaction.
type CompleteUnit struct {
	Scope                tenancy.Scope
	ThreadID             id.ThreadID
	TurnID               TurnID
	ServiceVersion       uint64
	ExpectedAttempt      int
	ExpectedClaimHash    [32]byte
	ExpectedVersion      uint64
	ReplyFrameID         string
	Result               Result
	Delivery             Delivery
	ExpectedPlanRevision *uint64
	At                   time.Time
	Audit                []event.Audit
	Events               []event.Envelope
}

// FailUnit atomically fails or re-queues an active turn.
type FailUnit struct {
	Scope             tenancy.Scope
	TurnID            TurnID
	ServiceVersion    uint64
	ExpectedAttempt   int
	ExpectedClaimHash [32]byte
	ExpectedVersion   uint64
	NextState         State
	FailureCode       string
	FailureReason     string
	At                time.Time
	Events            []event.Envelope
}

// CancelUnit atomically cancels a queued or running turn (including pause).
type CancelUnit struct {
	Scope           tenancy.Scope
	TurnID          TurnID
	ExpectedVersion uint64
	ExpectedState   State
	FailureCode     string
	FailureReason   string
	At              time.Time
	Authority       []authorize.AuthorityRead
	Audit           []event.Audit
	Events          []event.Envelope
}

// SteerUnit atomically records an authorized steer directive on a running turn
// and stages a server-authored system control delivery hint.
type SteerUnit struct {
	Scope           tenancy.Scope
	ThreadID        id.ThreadID
	TurnID          TurnID
	ExpectedVersion uint64
	Directive       ControlDirective
	Delivery        Delivery
	At              time.Time
	Authority       []authorize.AuthorityRead
	Audit           []event.Audit
	Events          []event.Envelope
}

// ExpireUnit atomically expires a queued or running turn whose deadline or
// max attempts have elapsed.
type ExpireUnit struct {
	Scope           tenancy.Scope
	TurnID          TurnID
	ExpectedVersion uint64
	ExpectedState   State
	ExpectedExpiry  time.Time
	FailureCode     string
	FailureReason   string
	At              time.Time
	Events          []event.Envelope
}

// Store is the narrow persistence port implemented by the store adapter.
type Store interface {
	GetTurn(ctx context.Context, scope tenancy.Scope, turnID TurnID) (Turn, error)
	ListTurns(ctx context.Context, scope tenancy.Scope, filter ListFilter) ([]Turn, error)
	// ListAllActiveTurns scans active turns across all known project scopes.
	// A non-positive limit scans all active turns across all scopes and pages.
	ListAllActiveTurns(ctx context.Context, limit int) ([]Turn, error)
	GetDeliveryByFrame(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, frameID string) (Delivery, bool, error)
	HasPendingReplyDelivery(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, serviceID service.ServiceID) (bool, error)
	// ListPendingDeliveries lists pending deliveries ordered ascending by
	// admission_order. A non-positive limit scans all pages without truncation.
	ListPendingDeliveries(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, limit int) ([]Delivery, error)
	// ListAllPendingDeliveries scans pending deliveries across all known project
	// scopes. A non-positive limit scans all scopes and pages without truncation.
	ListAllPendingDeliveries(ctx context.Context, limit int) ([]Delivery, error)
	CountPendingDeliveries(ctx context.Context, scope tenancy.Scope) (int, error)
	GetThreadMeta(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (ThreadMeta, error)

	CommitAdmit(ctx context.Context, unit AdmitUnit) error
	CommitMarkDelivered(ctx context.Context, unit MarkDeliveredUnit) error
	RecordDeliveryAttemptError(ctx context.Context, scope tenancy.Scope, deliveryID string, errMsg string) error
	CommitClaim(ctx context.Context, unit ClaimUnit) error
	CommitHeartbeat(ctx context.Context, unit HeartbeatUnit) error
	CommitComplete(ctx context.Context, unit CompleteUnit) error
	CommitFail(ctx context.Context, unit FailUnit) error
	CommitCancel(ctx context.Context, unit CancelUnit) error
	CommitSteer(ctx context.Context, unit SteerUnit) error
	CommitExpire(ctx context.Context, unit ExpireUnit) error
	PurgeThreadTurnsAndDeliveries(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, at time.Time) error
}

// DeliveryLeaseStore is an optional Store extension that serializes room
// delivery across replicas with short-lived optimistic leases on the
// head-of-line pending delivery row. Leases expire automatically on crash.
type DeliveryLeaseStore interface {
	AcquireDeliveryLease(ctx context.Context, scope tenancy.Scope, deliveryID string, now time.Time, leaseDuration time.Duration) (leaseAttempt int, acquired bool, err error)
	ReleaseDeliveryLease(ctx context.Context, scope tenancy.Scope, deliveryID string, leaseAttempt int, errMsg string) error
}

// PendingRoomLister is an optional Store extension that returns every distinct
// room currently holding at least one pending delivery across all known scopes
// and pages so one stalled or high-volume room cannot starve other rooms.
type PendingRoomLister interface {
	ListPendingRooms(ctx context.Context) ([]thread.Room, error)
}

// ThreadMeta carries the thread row fields needed for atomic turn admission
// and plan revision CAS without altering lifecycle_version.
type ThreadMeta struct {
	ID               id.ThreadID
	Scope            tenancy.Scope
	State            thread.State
	ContentVersion   uint64
	LifecycleVersion uint64
	NextAdmissionSeq uint64
	PinnedContext
	SettledAt *time.Time
}

// ClaimableTurn is one service-inbox candidate offered to an eligible service.
type ClaimableTurn struct {
	Turn    Turn
	Reclaim bool
}

// AdmitResult reports the committed (or idempotently replayed) room frame and
// per-target turn admission outcomes.
type AdmitResult struct {
	FrameID        string
	DeliveryID     string
	BrokerSeq      uint64
	DeliveryStatus string
	Replayed       bool
	Turns          []api.ThreadTurnOutcome
}

// ClaimResult returns the claimed turn and its one-time unguessable claim token.
type ClaimResult struct {
	Turn       Turn
	ClaimToken string
}
