package thread

import (
	"context"
	"errors"
	"reflect"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/fault"
)

func observeWorkspace[R any](ctx context.Context, req workspacePlan, reader observation.Reader, decide func(observation.GitObservation) (R, observation.Outcome, error)) (R, error) {
	var zero R
	target := req.Policy.NeedsExpectedBase && req.Operation != "thread.ask"
	interrupt := req.Operation == "thread.ask" || req.Operation == "thread.restart"
	q := observation.Request{
		Scope: req.Thread.Scope, ThreadID: req.Thread.ID, Actor: req.Actor,
		ObserveTarget: target, FenceReceives: interrupt || req.Policy.WritesWorkRef,
	}
	if req.Operation == "thread.reply" {
		if req.Bound == nil || len(req.Authority) != 0 {
			return zero, fault.New(fault.Forbidden, "missing bound continuation")
		}
		q.Source = observation.BoundContinuation
	}
	if req.Bound == nil {
		if len(req.Authority) == 0 || req.Intent != api.IntentBuild || req.Thread.BaseCommit != "" {
			return zero, conflict("binding_changed", "missing first Build selection")
		}
		q.First = &observation.FirstBinding{Binding: req.Binding, TargetRef: req.TargetRef}
	}
	var decided bool
	var decisionErr error
	result, err := observation.Decide(ctx, reader, q, func(o observation.GitObservation) (R, observation.Outcome, error) {
		p := o.Fence.Pin
		if req.Bound != nil && !reflect.DeepEqual(*req.Bound, o.Fence) {
			return zero, observation.RolledBack, conflict("stale_observation", "workspace changed before Git observation")
		}
		if q.First != nil && (!reflect.DeepEqual(o.Fence.Binding, q.First.Binding) || p.TargetRef != q.First.TargetRef ||
			p.RepositoryResourceID != req.RepositoryResourceID || p.Repository != req.Repository ||
			p.BaseCommit != o.TargetTip || p.WorkRevision != 0 ||
			p.WorkRef != "refs/heads/work/"+string(q.ThreadID) || !p.WorkRefUnborn) {
			return zero, observation.RolledBack, conflict("binding_changed", "invalid initial workspace observation")
		}
		if p.PlanRevision != req.Thread.PlanRevision || p.PlanRef != req.Thread.PlanRef {
			return zero, observation.RolledBack, conflict("stale_observation", "workspace plan changed")
		}
		if len(o.Authority) == 0 || !p.ValidFor(string(q.ThreadID)) || o.Fence.ThreadID != q.ThreadID ||
			target && (!coding.ValidOID(o.TargetTip) || len(o.TargetTip) != len(p.BaseCommit)) ||
			o.WorkTip != "" && (!coding.ValidOID(o.WorkTip) || len(o.WorkTip) != len(p.BaseCommit)) {
			return zero, observation.RolledBack, fault.New(fault.DependencyUnavailable, "incomplete Git observation")
		}
		checkTip := req.Policy.WritesWorkRef || q.First != nil || interrupt && req.Thread.WriterExecutionID != ""
		if checkTip && o.WorkTip != p.CodingPin().ExpectedTip() {
			message := "Work ref changed; reconcile the unpublished change before retrying."
			if q.First != nil {
				message = "Work ref already exists; preserve it and start a new thread with explicit context."
			}
			return zero, observation.RolledBack, &api.Error{Code: api.CodeRevisionDrift, Message: message, Details: &api.ContinuityErrorDetails{
				Reason: "work_ref_mismatch", WorkRef: p.WorkRef, WorkRevision: &p.WorkRevision,
				RecordedWorkCommit: &p.WorkCommit, ObservedWorkCommit: &o.WorkTip,
			}}
		}
		decided = true
		result, outcome, err := decide(o)
		decisionErr = err
		return result, outcome, err
	})
	if err == nil || q.Source != observation.BoundContinuation {
		return result, err
	}
	// Assignment permits answering, not inspecting the initiator's Git
	// observations. Hide even the distinction between a missing target,
	// access refusal and divergent tip. Never forward a companion's message.
	if !decided {
		return zero, fault.New(fault.Forbidden, "continuation denied")
	}
	if class, _ := fault.ClassOf(err); class != fault.UncertainExternalEffect && errors.Is(err, decisionErr) {
		return zero, decisionErr
	}
	return zero, fault.New(fault.UncertainExternalEffect, "continuation outcome is uncertain")
}
