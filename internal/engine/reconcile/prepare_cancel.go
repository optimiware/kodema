package reconcile

// A Prepare call is an external effect that happens after the issued launch
// marker is durable and before Start is requested. The invocation that performed
// it is the only place that knows whether that exact attempt ever called Start.
// If the attempt expires or loses to a terminal transition during Prepare,
// persist that knowledge for cleanup. A reconstructed engine cannot infer
// nonexecution from cancellation, an issued marker or an absent workload.

import (
	"context"
	"time"

	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
)

// prepareCancelNeverStartedProof is the affirmative evidence emitted by the
// Start-less Prepare invocation that lost the commit boundary. It records the
// source of the knowledge (the engine's own effect ordering), not an inference
// from any later observation.
const prepareCancelNeverStartedProof = "preparation completed without a start request after a concurrent terminal transition won"

// maxPrepareWitnessAttempts bounds the reload/revalidation of the witness
// commit after competing version conflicts.
const maxPrepareWitnessAttempts = 4

// finishPrepare rechecks the exact issued attempt after Prepare and on every
// commit conflict. Only commits made before Start are safe to retry here.
func (e *Engine) finishPrepare(ctx context.Context, index int, identity EffectIdentity, prepareErr error) (bool, bool, error) {
	var lastErr error
	for range maxPrepareWitnessAttempts {
		if err := ctx.Err(); err != nil {
			return false, false, err
		}
		current, err := e.state.Load(ctx, identity.ExecutionID)
		if err != nil {
			if ctx.Err() != nil {
				return false, false, ctx.Err()
			}
			return false, false, err
		}
		if index < 0 || index >= len(current.Actions) {
			return false, true, nil
		}
		action := current.Actions[index]
		if action.Container == nil || action.Container.Launch.State != engine.LaunchIssued ||
			identity.WorkloadID == "" || identity.IdempotencyKey == "" || effectIdentity(current.ID, action) != identity {
			// A retired or replaced attempt cannot inherit this invocation's proof.
			return true, false, nil
		}

		switch {
		case current.State.Terminal():
			// Preserve the winner, even if Prepare itself failed.
			if (action.State != engine.ActionCancelled && action.State != engine.ActionFailed) ||
				action.Container.Observation.ProofOfNonexecution() {
				return true, false, nil
			}
			err = e.commitNeverStartedEvidence(ctx, current, action, engine.NeverStarted(prepareCancelNeverStartedProof))
		case current.State != engine.ExecutionRunning || current.CurrentAction != index || action.State != engine.ActionRunning:
			return true, false, nil
		case prepareErr != nil:
			_, _, err = e.failPreparation(ctx, current, action, "preparation_failed", prepareErr)
		default:
			now := e.now()
			if action.Deadline.IsZero() || now.Before(action.Deadline) {
				return e.startPrepared(ctx, current, index, identity)
			}
			err = e.expirePrepared(ctx, current, action, now)
		}
		if isVersionConflict(err) {
			lastErr = err
			continue
		}
		if err != nil {
			return false, false, err
		}
		return true, false, nil
	}
	return false, false, lastErr
}

// expirePrepared records timeout and proof atomically. The issued marker
// normally requires a stop, but this invocation knows it never called Start.
func (e *Engine) expirePrepared(ctx context.Context, execution engine.Execution, action engine.Action, at time.Time) error {
	_, commit, err := flow.Reduce(execution, flow.ExpireFact{
		ExecutionID: execution.ID,
		ActionID:    action.ID,
		At:          at,
	})
	if err != nil || commit == nil {
		return err
	}
	proof := engine.NeverStarted("deadline reached before the start request was issued")
	commit.Observation = &proof
	commit.Stop = nil
	_, err = e.state.Commit(ctx, *commit)
	return err
}

func isVersionConflict(err error) bool {
	class, ok := fault.ClassOf(err)
	return ok && class == fault.VersionConflict
}
