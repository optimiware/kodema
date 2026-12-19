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

// GitWorkspace uses the exact selection made by the command. The observer
// owns live authorization, object retention and receive exclusion through
// the synchronous store decision, including a possibly lost commit reply.
type GitWorkspace struct {
	Reader observation.Reader
}

func (g GitWorkspace) WithWorkspace(ctx context.Context, req WorkspaceRequest, decide func(Workspace) (WorkspaceOutcome, error)) error {
	if g.Reader == nil {
		return fault.New(fault.DependencyUnavailable, "live Git observation unavailable")
	}
	target := req.Policy.NeedsExpectedBase && req.Operation != "thread.ask"
	interrupt := req.Operation == "thread.ask" || req.Operation == "thread.restart"
	q := observation.Request{
		Scope: req.Thread.Scope, ThreadID: req.Thread.ID, Actor: req.Actor,
		ObserveTarget: target, FenceReceives: req.FenceReceives || interrupt || req.Policy.WritesWorkRef,
	}
	if req.Operation == "thread.reply" {
		if req.Respondent == nil || req.Bound == nil || req.Selected != nil {
			return fault.New(fault.Forbidden, "missing bound continuation")
		}
		q.Source = observation.BoundContinuation
	}
	if req.Bound == nil {
		if req.Selected == nil || req.Intent != api.IntentBuild || req.Thread.BaseCommit != "" {
			return conflict("binding_changed", "missing first Build selection")
		}
		q.First = &observation.FirstBinding{Binding: req.Selected.Binding, TargetRef: req.Selected.TargetRef}
	}
	var decided bool
	var decisionErr error
	err := g.Reader.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
		p := o.Fence.Pin
		if req.Bound != nil && !reflect.DeepEqual(*req.Bound, o.Fence) {
			return observation.RolledBack, conflict("stale_observation", "workspace changed before Git observation")
		}
		if q.First != nil && (!reflect.DeepEqual(o.Fence.Binding, q.First.Binding) || p.TargetRef != q.First.TargetRef ||
			p.RepositoryResourceID != req.Selected.RepositoryResourceID || p.Repository != req.Selected.Repository ||
			p.BaseCommit != o.TargetTip || p.WorkRevision != 0 ||
			p.WorkRef != "refs/heads/work/"+string(q.ThreadID) || !p.WorkRefUnborn) {
			return observation.RolledBack, conflict("binding_changed", "invalid initial workspace observation")
		}
		w := Workspace{Fence: o.Fence, GuardAuthority: o.GuardAuthority}
		if target {
			w.ExpectedBase = o.TargetTip
		}
		if len(o.Authority) == 0 || !p.ValidFor(string(q.ThreadID)) || o.Fence.ThreadID != q.ThreadID ||
			target && (!coding.ValidOID(o.TargetTip) || len(o.TargetTip) != len(p.BaseCommit)) ||
			o.WorkTip != "" && (!coding.ValidOID(o.WorkTip) || len(o.WorkTip) != len(p.BaseCommit)) {
			return observation.RolledBack, fault.New(fault.DependencyUnavailable, "incomplete Git observation")
		}
		// A reset retains the published checkout but rotates to an absent
		// branch. Never use checkout or revision number as the Git lease.
		want := p.WorkCommit
		if p.WorkRefUnborn {
			want = ""
		}
		checkTip := req.Policy.WritesWorkRef || q.First != nil || interrupt && req.Thread.WriterExecutionID != ""
		if checkTip && o.WorkTip != want {
			message := "Work ref changed; reconcile the unpublished change before retrying."
			if q.First != nil {
				message = "Work ref already exists; preserve it and start a new thread with explicit context."
			}
			return observation.RolledBack, &api.Error{Code: api.CodeRevisionDrift, Message: message, Details: &api.ContinuityErrorDetails{
				Reason: "work_ref_mismatch", WorkRef: p.WorkRef, WorkRevision: &p.WorkRevision,
				RecordedWorkCommit: &p.WorkCommit, ObservedWorkCommit: &o.WorkTip,
			}}
		}
		decided = true
		outcome, err := decide(w)
		decisionErr = err
		switch outcome {
		case WorkspaceCommitted:
			return observation.Committed, err
		case WorkspaceRolledBack:
			return observation.RolledBack, err
		default:
			return observation.Uncertain, err
		}
	})
	if err == nil || q.Source != observation.BoundContinuation {
		return err
	}
	// Assignment permits answering, not inspecting the initiator's Git
	// observations. Hide even the distinction between a missing target,
	// access refusal and divergent tip. Never forward a companion's message.
	if !decided {
		return fault.New(fault.Forbidden, "continuation denied")
	}
	if class, _ := fault.ClassOf(err); class != fault.UncertainExternalEffect && errors.Is(err, decisionErr) {
		return decisionErr
	}
	return fault.New(fault.UncertainExternalEffect, "continuation outcome is uncertain")
}
