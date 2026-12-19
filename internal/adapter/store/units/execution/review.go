package executionstore

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// CodingReview selects the live-only path from durable admission, never
// from a request field or a mutable thread selection.
func (s *Store) CodingReview(ctx context.Context, scope tenancy.Scope, exec id.ExecutionID) (bool, error) {
	row, err := s.executor.Read(ctx, scope, tableExecutions, string(exec))
	if err != nil || row.Values["thread_id"] == nil {
		return false, err
	}
	raw, _ := row.Values["snapshot"].([]byte)
	doc, err := snapshotdoc.Decode(raw)
	if err != nil {
		return false, err
	}
	w := doc.Snapshot.WorkOrder
	return w != nil && w.Version == 2, nil
}

func (s *Store) resolveReview(ctx context.Context, row store.Row, u request.ResolveUnit, tx store.Unit, review snapshotdoc.ReviewGuard) (store.UnitResult, error) {
	var result store.UnitResult
	current, err := s.executor.Read(ctx, u.Owner, tableTasks, string(review.ThreadID))
	if err != nil {
		return result, err
	}
	for key, want := range review.Lock.Expect {
		if current.Values[key] != want {
			return result, s.reviewConflict(ctx, u.Owner, row, &review.Lock, fault.New(fault.VersionConflict, "review was superseded"))
		}
	}
	unavailable := fault.New(fault.DependencyUnavailable, "live review target unavailable")
	if s.publisher.Git == nil {
		return result, unavailable
	}
	q := observation.Request{ThreadID: review.ThreadID, Scope: u.Owner, Actor: u.Respondent, ObserveTarget: true, FenceReceives: true}
	var attempted, committed bool
	err = s.publisher.Git.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
		if attempted {
			return observation.RolledBack, unavailable
		}
		attempted = true
		switch thread.ReviewReason(o, review.ThreadID, &review.Pin, review.Target.ExpectedBase) {
		case "":
		case "target_moved":
			if !u.AllowStale {
				return observation.RolledBack, &api.Error{Code: api.CodeVersionConflict, Message: "Review target moved.", Details: &api.ContinuityErrorDetails{Reason: "target_moved", CurrentRefCommit: o.TargetTip}}
			}
		case "stale_candidate", "superseded":
			return observation.RolledBack, fault.New(fault.VersionConflict, "review was superseded")
		default:
			return observation.RolledBack, unavailable
		}
		if err := o.GuardAuthority(&tx); err != nil {
			return observation.RolledBack, err
		}
		if err := o.Fence.Guard(&tx); err != nil {
			return observation.RolledBack, err
		}
		var commitErr error
		result, commitErr = s.executor.Execute(ctx, u.Owner, tx)
		committed = commitErr == nil
		return thread.ReviewOutcome(commitErr), commitErr
	})
	if committed {
		return result, nil
	}
	if err == nil || !attempted {
		// Do not expose companion errors or an unauthorized observation.
		err = unavailable
		if next, readErr := s.executor.Read(ctx, u.Owner, tableTasks, string(review.ThreadID)); readErr == nil && (next.Values["work_revision"] != current.Values["work_revision"] || next.Values["work_commit"] != current.Values["work_commit"]) {
			err = fault.New(fault.VersionConflict, "review was superseded")
		}
	}
	return result, s.reviewConflict(ctx, u.Owner, row, &review.Lock, err)
}
