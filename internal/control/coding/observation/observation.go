// Package observation defines Control's live-only coding read boundary.
package observation

import (
	"context"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

type FirstBinding struct {
	Binding   store.Row // exact selection, never caller-provided metadata
	TargetRef string
}

type Request struct {
	Scope             tenancy.Scope
	ThreadID          id.ThreadID
	Actor             identity.Principal
	First             *FirstBinding // only before the first binding is persisted
	ObserveTarget     bool
	RequireDescendant bool // strict descent from the recorded checkout
	FenceReceives     bool // hold through the decision; implicit for First
}

type GitObservation struct {
	Fence     store.CodingFence
	WorkTip   string // "" only on confirmed absence, including deletion
	TargetTip string // only for First or ObserveTarget
}

// Reader verifies the current principal and binding, then protects the objects
// before entering decide at most once. Execute the complete guarded unit there;
// compare WorkTip to the expected old tip for writers, not for readers. Never
// call from inside a transaction. Replays belong to the operation receipt.
type Reader interface {
	WithObservation(ctx context.Context, req Request, decide func(GitObservation) error) error
}
