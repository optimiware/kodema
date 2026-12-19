package storetest

import (
	"context"

	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

// SeededWorkspace replaces only live observation. Selection, authorization,
// compiler, binding CAS, admission and handoff use the real implementations.
type SeededWorkspace struct {
	DB               store.Executor
	Target, Tip      string
	Pending, Offline bool
	Before           func()
	AuthorityLocks   []store.Lock
	Requests         []observation.Request
	Outcomes         []observation.Outcome
}

func (s *SeededWorkspace) WithObservation(ctx context.Context, q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	s.Requests = append(s.Requests, q)
	if s.Offline || s.Pending && q.FenceReceives {
		return fault.New(fault.DependencyUnavailable, "observation unavailable")
	}
	f, err := readers.ReadWorkspaceFence(ctx, s.DB, q)
	if err != nil {
		return err
	}
	if q.First != nil {
		f.Pin.BaseCommit = s.Target
	}
	o := observation.GitObservation{Fence: f, WorkTip: s.Tip,
		Authority: append(s.AuthorityLocks, store.Lock{Table: "resources", IDs: []string{f.Pin.RepositoryResourceID}, ReferenceOnly: true})}
	if q.ObserveTarget || q.First != nil {
		o.TargetTip = s.Target
	}
	if s.Before != nil {
		s.Before()
	}
	outcome, err := decide(o)
	s.Outcomes = append(s.Outcomes, outcome)
	return err
}
