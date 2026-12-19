// Package observation defines Control's live-only coding read boundary.
package observation

import (
	"context"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type FirstBinding struct {
	Binding   store.Row // exact selection, never caller-provided metadata
	TargetRef string
	Explore   bool // observe the source only; do not reserve a work ref
}

// Source distinguishes a live authenticated caller from a Control-owned
// reauthorization of a stored principal. Never populate it from wire input.
type Source uint8

const (
	Authenticated     Source = iota
	BoundContinuation        // stored human or project-service initiator
	ParentSettlement         // internal running parent execution, not a bearer
)

type Request struct {
	Source            Source `json:"-"`
	Scope             tenancy.Scope
	ThreadID          id.ThreadID
	Actor             identity.Principal
	First             *FirstBinding // only before the first binding is persisted
	ObserveTarget     bool
	RequireDescendant bool   // strict descent from the recorded checkout
	FenceReceives     bool   // hold through the decision; implicit for First
	Repair            bool   // require live human write access
	RecoveryRef       string // fresh on mutation; original result on replay
}

// RepairAccess identifies only the immutable binding and policy targets
// recorded by a repair. Replaying a receipt has no checkout or live lease.
type RepairAccess struct {
	BindingID                   string
	BindingSHA256               [32]byte
	ResourceID, Repository, Ref string
	Version                     uint64
}

type RepairReader interface {
	Reader
	AuthorizeRepairReplay(context.Context, Request, RepairAccess) error
}

type GitObservation struct {
	Fence     store.CodingFence
	WorkTip   string       // "" only on confirmed absence, including deletion
	TargetTip string       // only for First or ObserveTarget
	Authority []store.Lock `json:"-"` // same current grants checked before disclosure
}

// GuardAuthority also belongs in the final scoped unit, alongside Fence.Bind,
// Guard, Publish or repair and the operation's own authority requirements.
func (o GitObservation) GuardAuthority(unit *store.Unit) error {
	if unit == nil || len(o.Authority) == 0 {
		return fault.New(fault.Forbidden, "missing Git read authority")
	}
	unit.Locks = append(unit.Locks, o.Authority...)
	return nil
}

// Outcome is positive knowledge about the SQL decision, never inferred from
// a canceled context or a driver error. A lost commit reply is Uncertain.
type Outcome uint8

const (
	Uncertain Outcome = iota
	Committed
	RolledBack // also a definite refusal before attempting SQL
)

// Reader verifies the current principal and binding, then protects the objects
// before entering decide at most once. Execute the complete guarded unit there;
// compare WorkTip to the expected old tip for writers, not for readers. Never
// call from inside a transaction. Replays belong to the operation receipt.
type Reader interface {
	WithObservation(ctx context.Context, req Request, decide func(GitObservation) (Outcome, error)) error
}
