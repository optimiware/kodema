package executionstore

import (
	"context"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

// Store is the membership reader the execution adapter confirms against. The
// capability services may also use it to pin both rows into an authority read.
var _ authorize.MembershipReader = (*Store)(nil)

// Execution commits require membership-bearing reads to resolve to a human
// or service. Workload authority travels in its own execution guards.
func (s *Store) authorityLocks(ctx context.Context, reads []authorize.AuthorityRead) ([]store.Lock, error) {
	locks := make([]store.Lock, 0, len(reads))
	index := make(map[string][]int, len(reads))
	for _, read := range reads {
		pins, err := authrow.Locks(ctx, s.executor, s.scanner, read, authrow.RefuseExecution)
		if err != nil {
			return nil, err
		}
		for _, lock := range pins {
			locks = authrow.AppendLock(locks, index, lock)
		}
	}
	return locks, nil
}

// ReadMembership observes both applicable membership rows of one principal for
// a project-scoped read and only the tenant-wide row for a tenant-scoped read.
// Each present row carries its memberships.id identity and version; a missing
// row is reported as an absent MembershipRow.
func (s *Store) ReadMembership(ctx context.Context, scope tenancy.Scope, principal id.PrincipalID) (authorize.MembershipRows, error) {
	return guard.ReadMembership(ctx, s.scanner, scope, principal, nil)
}
