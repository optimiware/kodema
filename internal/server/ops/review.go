package opsapp

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// One observation per thread on the authorized response page. Never share
// across principals, cache across calls or fall back to report arrival order.
type reviewTargets map[id.ThreadID]observation.GitObservation

func (targets reviewTargets) status(ctx context.Context, reader observation.Reader, call ops.AuthorizedCall, tid id.ThreadID, pin *api.CodingPin, base string) (reason, tip string) {
	if reader == nil || pin == nil || base == "" {
		return "unavailable", ""
	}
	o, ok := targets[tid]
	if !ok {
		q := observation.Request{Scope: call.Scope, ThreadID: tid, Actor: call.Principal, ObserveTarget: true}
		err := reader.WithObservation(ctx, q, func(live observation.GitObservation) (observation.Outcome, error) {
			o = live
			return observation.Committed, nil
		})
		if err != nil {
			o = observation.GitObservation{}
		}
		targets[tid] = o
	}
	reason = thread.ReviewReason(o, tid, pin, base)
	if reason == "target_moved" {
		tip = o.TargetTip
	}
	return reason, tip
}
