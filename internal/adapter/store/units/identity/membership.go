package identity

import (
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

// Compile-time pin: the consumer-owned membership reader is implemented by the
// identity store adapter.
var _ authorize.MembershipReader = (*Adapter)(nil)

// ReadMembership observes the membership rows that apply to one principal in
// one scope. A project-scoped read returns the exact-project row and the
// tenant-wide row; a tenant-scoped read returns only the tenant-wide row. Each
// present row carries its committed memberships.id identity and version, and an
// absent row carries no identity. Reading is not authority: the commit unit
// re-reads both rows, compares the confirmed pins and re-evaluates the union.
func (a *Adapter) ReadMembership(ctx context.Context, scope tenancy.Scope, principal id.PrincipalID) (authorize.MembershipRows, error) {
	return guard.ReadMembership(ctx, a.scanner, scope, principal, nil)
}

func (a *Adapter) membershipRowInScope(ctx context.Context, scope tenancy.Scope, principal id.PrincipalID) (store.Row, tenancy.Membership, bool, error) {
	row, err := guard.ExactMembership(ctx, a.scanner, scope, principal)
	if err != nil || row == nil {
		return store.Row{}, tenancy.Membership{}, false, err
	}
	membership, err := decodeMembership(*row)
	return *row, membership, err == nil, err
}

// findExactMembership returns the membership row that belongs to exactly the
// supplied scope. A grant or revoke mutates that row and nothing else; the
// union read is never used to pick a row to write, because a tenant-wide row
// must never be updated or deleted as if it were the project grant.
func (a *Adapter) findExactMembership(ctx context.Context, scope tenancy.Scope, principal id.PrincipalID) (store.Row, bool, error) {
	row, _, found, err := a.membershipRowInScope(ctx, scope, principal)
	if err != nil {
		return store.Row{}, false, err
	}
	return row, found, nil
}
