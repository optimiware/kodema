package storetest

import (
	"context"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
)

// SeededWorkspace replaces only live observation. Selection, authorization,
// compiler, binding CAS, admission and handoff use the real implementations.
type SeededWorkspace struct {
	Target, Tip      string
	Pending, Offline bool
	Before           func(thread.WorkspaceRequest)
	AuthorityLocks   []store.Lock
	Requests         []thread.WorkspaceRequest
	Outcomes         []thread.WorkspaceOutcome
}

func (s *SeededWorkspace) WithWorkspace(ctx context.Context, req thread.WorkspaceRequest, decide func(thread.Workspace) (thread.WorkspaceOutcome, error)) error {
	s.Requests = append(s.Requests, req)
	resolver := thread.GitWorkspace{Reader: seededObservation{s, req}}
	return resolver.WithWorkspace(ctx, req, func(w thread.Workspace) (thread.WorkspaceOutcome, error) {
		if s.Before != nil {
			s.Before(req)
		}
		outcome, err := decide(w)
		s.Outcomes = append(s.Outcomes, outcome)
		return outcome, err
	})
}

type seededObservation struct {
	*SeededWorkspace
	req thread.WorkspaceRequest
}

func (s seededObservation) WithObservation(_ context.Context, q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	req := s.req
	if s.Offline || s.Pending && q.FenceReceives {
		return fault.New(fault.DependencyUnavailable, "observation unavailable")
	}
	var f store.CodingFence
	if req.Bound != nil {
		f = *req.Bound
	} else {
		sel := req.Selected
		f = store.CodingFence{ThreadID: req.Thread.ID, Binding: sel.Binding, Pin: coding.Pin{
			RepositoryResourceID: sel.RepositoryResourceID, Repository: sel.Repository,
			RepositoryBindingVersion: uint64(sel.Binding.Values["version"].(int64)),
			TargetRef:                sel.TargetRef, BaseCommit: s.Target, WorkRef: "refs/heads/work/" + string(req.Thread.ID),
			WorkRefUnborn: true, PlanRevision: req.Thread.PlanRevision, PlanRef: req.Thread.PlanRef,
		}}
	}
	o := observation.GitObservation{Fence: f, WorkTip: s.Tip,
		Authority: append(s.AuthorityLocks, store.Lock{Table: "resources", IDs: []string{f.Pin.RepositoryResourceID}, ReferenceOnly: true})}
	if q.ObserveTarget || q.First != nil {
		o.TargetTip = s.Target
	}
	_, err := decide(o)
	return err
}
