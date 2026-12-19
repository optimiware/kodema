package storetest

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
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

func (s *SeededWorkspace) WithWorkspace(_ context.Context, req thread.WorkspaceRequest, decide func(thread.Workspace) (thread.WorkspaceOutcome, error)) error {
	s.Requests = append(s.Requests, req)
	if s.Offline || s.Pending && req.FenceReceives {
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
	want := f.Pin.WorkCommit
	if f.Pin.WorkRefUnborn {
		want = ""
	}
	if req.Policy.WritesWorkRef && want != s.Tip {
		return &api.Error{Code: api.CodeRevisionDrift, Message: "work ref changed", Details: &api.ContinuityErrorDetails{
			Reason: "work_ref_mismatch", WorkRef: f.Pin.WorkRef, WorkRevision: &f.Pin.WorkRevision,
			RecordedWorkCommit: &f.Pin.WorkCommit, ObservedWorkCommit: &s.Tip}}
	}
	w := thread.Workspace{Fence: f, GuardAuthority: func(u *store.Unit) error {
		u.Locks = append(u.Locks, s.AuthorityLocks...)
		u.Locks = append(u.Locks, store.Lock{Table: "resources", IDs: []string{f.Pin.RepositoryResourceID}, ReferenceOnly: true})
		return nil
	}}
	if req.Policy.NeedsExpectedBase && req.Operation != "thread.ask" {
		w.ExpectedBase = s.Target
	}
	if s.Before != nil {
		s.Before(req)
	}
	outcome, err := decide(w)
	s.Outcomes = append(s.Outcomes, outcome)
	return err
}
