package thread

import (
	"context"
	"time"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Ask, restart and cancel project the reduction from the same pre-image
// they fence at commit. A terminal predecessor contributes only its version.
type cancellation struct {
	ExecutionCancel
	events []event.Envelope
}

func (s *Service) planCancellation(ctx context.Context, scope tenancy.Scope, target id.ExecutionID, at time.Time, restart *string) (cancellation, error) {
	pre, err := s.config.Aggregates.Load(ctx, scope, target)
	if err != nil {
		return cancellation{}, err
	}
	if pre.ID != target {
		return cancellation{}, fault.New(fault.InvalidInput, "execution aggregate does not match cancellation target")
	}
	plan := cancellation{ExecutionCancel: ExecutionCancel{ExecutionID: target, ExpectedExecutionVersion: pre.Version}}
	if pre.State.Terminal() {
		return plan, nil
	}
	fact := flow.CancelFact{ExecutionID: target, Reason: flow.CancelRequested, At: at}
	if restart != nil {
		fact.Reason, fact.Detail = flow.CancelSuperseded, *restart
	}
	_, plan.Commit, err = flow.Reduce(pre, fact)
	if err != nil {
		return cancellation{}, err
	}
	if err := ValidateCancellationCommit(pre.Version, target, pre, plan.Commit); err != nil {
		return cancellation{}, err
	}
	plan.events, err = event.AppendLifecycleProjection(nil, event.NewExecutionPreImage(scope, pre), *plan.Commit)
	return plan, err
}
