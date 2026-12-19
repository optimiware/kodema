package verify

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/tenancy"
)

// AppliedWorkQuery identifies the original producer reservation, including
// the checkout even when the old tip is absent after a reset.
type AppliedWorkQuery struct {
	Scope                          tenancy.Scope
	Lease                          api.VerifiedWorkPush
	ResourceID, WorkRef, Candidate string
}

type AppliedWorkReader interface {
	// A missing report returns false,nil. A failed read never means absence.
	ReadAppliedWorkUpdate(context.Context, AppliedWorkQuery) (api.AppliedWorkUpdate, bool, error)
	// RecoverStagedWorkUpdate recovers the version from an applied report
	// after output staging advanced the same, single-activation action.
	RecoverStagedWorkUpdate(context.Context, AppliedWorkQuery, uint64) (api.AppliedWorkUpdate, bool, error)
	// HasAppliedWorkUpdate checks the reservation irrespective of candidate.
	// A nonzero staged version uses the same pre-staging rules as recovery.
	HasAppliedWorkUpdate(context.Context, AppliedWorkQuery, uint64) (bool, error)
}
