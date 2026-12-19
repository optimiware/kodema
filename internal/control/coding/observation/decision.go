package observation

import (
	"context"
	"errors"
	"sync"

	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

// AfterCommit classifies only errors returned by a commit port. Preparation
// failures are always RolledBack. A lost acknowledgement must retain the hold.
func AfterCommit(err error) Outcome {
	if err == nil {
		return Committed
	}
	switch class, _ := fault.ClassOf(err); class {
	case fault.InvalidInput, fault.Forbidden, fault.Unauthenticated, fault.NotFound, fault.VersionConflict, fault.ChangedIdempotencyContent:
		return RolledBack
	case fault.DeadlineExpired:
		if errors.Is(err, store.ErrDeadlineGuardExpired) {
			return RolledBack
		}
	}
	return Uncertain
}

// Decide permits one synchronous decision under a provider's hold. Neither
// skipping the callback nor swallowing a refusal can manufacture success.
func Decide[R any](ctx context.Context, reader Reader, q Request, decide func(GitObservation) (R, Outcome, error)) (R, error) {
	var mu sync.Mutex
	var result, zero R
	var called, closed bool
	var decisionErr error
	var outcome Outcome
	err := reader.WithObservation(ctx, q, func(value GitObservation) (Outcome, error) {
		mu.Lock()
		defer mu.Unlock()
		if closed || called {
			return Uncertain, fault.New(fault.InternalFailure, "repeated observation decision")
		}
		called = true
		result, outcome, decisionErr = decide(value)
		if outcome != Committed && outcome != RolledBack {
			outcome = Uncertain
		}
		return outcome, decisionErr
	})
	mu.Lock()
	defer mu.Unlock()
	closed = true
	if outcome == Committed && decisionErr == nil {
		return result, nil
	}
	if err != nil {
		return zero, err
	}
	if decisionErr != nil {
		return zero, decisionErr
	}
	return zero, fault.New(fault.InternalFailure, "observation did not commit")
}

// Transact keeps the live observation until the scoped SQL decision. The
// planner supplies operation-specific guards; authority is never optional.
func Transact[R any](ctx context.Context, reader Reader, q Request, unit store.Unit,
	plan func(GitObservation, *store.Unit) error, commit func(store.Unit) (R, error),
) (R, error) {
	return Decide(ctx, reader, q, func(o GitObservation) (R, Outcome, error) {
		var zero R
		if o.Fence.ThreadID != q.ThreadID {
			return zero, RolledBack, fault.New(fault.VersionConflict, "observed thread changed")
		}
		if err := o.GuardAuthority(&unit); err != nil {
			return zero, RolledBack, err
		}
		if err := plan(o, &unit); err != nil {
			return zero, RolledBack, err
		}
		result, err := commit(unit)
		return result, AfterCommit(err), err
	})
}
