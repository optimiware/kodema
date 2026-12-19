package thread

import (
	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/id"
)

// ReviewReason compares a freshly authorized observation against the
// action's own subject. Only target_moved permits disclosure of TargetTip.
func ReviewReason(o observation.GitObservation, tid id.ThreadID, pin *api.CodingPin, base string) string {
	if pin == nil || o.Fence.ThreadID != tid || len(o.Authority) == 0 || !coding.ValidOID(o.TargetTip) || len(o.TargetTip) != len(base) {
		return "unavailable"
	}
	current := Thread{Pin: o.Fence.Pin}.CodingPin()
	if current == nil || current.RepositoryResourceID != pin.RepositoryResourceID {
		return "unavailable"
	}
	if current.WorkRevision != pin.WorkRevision || current.WorkCommit != pin.WorkCommit {
		return "stale_candidate"
	}
	if !sameWork(current, pin) {
		return "superseded"
	}
	if o.TargetTip != base {
		return "target_moved"
	}
	return ""
}

// ReviewOutcome releases a receive fence only on a definite SQL outcome.
func ReviewOutcome(err error) observation.Outcome {
	switch commitOutcome(err) {
	case WorkspaceCommitted:
		return observation.Committed
	case WorkspaceRolledBack:
		return observation.RolledBack
	default:
		return observation.Uncertain
	}
}
