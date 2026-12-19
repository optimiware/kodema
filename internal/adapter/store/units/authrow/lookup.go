// Package authrow shares scoped row lookups and lock planning across commit
// adapters. The owning operation decides which facts must be confirmed.
package authrow

import (
	"cmp"
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func Fact(read authorize.AuthorityRead) authorize.AuthorityFact {
	return authorize.AuthorityFact{
		Check: read.Check, Scope: read.Scope, PrincipalID: read.PrincipalID, TargetID: read.TargetID,
	}
}

// observation lives for one authority read. Only the adapter sees the row
// containing credential material. The public principal never carries it.
type observation struct {
	identity.Principal
	row        store.Row
	membership authorize.EffectiveMembership
	raw        map[string][]byte
}

func ReadPrincipal(ctx context.Context, db store.Executor, scanner store.Scanner, scope tenancy.Scope, key id.PrincipalID) (identity.Principal, error) {
	o, err := observe(ctx, db, scanner, scope, key, false)
	if err != nil {
		return identity.Principal{}, err
	}
	if o.Kind == "" {
		return identity.Principal{}, fault.New(fault.NotFound, "no committed principal exists in the requested scope")
	}
	return o.Principal, nil
}

// Explicit service checks name a resource, not the acting identity. For
// actors, reject collisions rather than letting lookup order choose a grant.
func observe(ctx context.Context, db store.Executor, scanner store.Scanner, scope tenancy.Scope, key id.PrincipalID, serviceOnly bool) (observation, error) {
	var o observation
	if err := ctx.Err(); err != nil {
		return o, err
	}
	if err := scope.Validate(); err != nil {
		return o, err
	}
	if _, err := id.ParsePrincipalID(string(key)); err != nil {
		return o, err
	}
	o.ID, o.Scope = key, scope
	pair, err := guard.ObserveService(ctx, db, scope, key)
	if err != nil {
		return o, err
	}
	if !serviceOnly && scanner == nil {
		return o, fault.New(fault.InternalFailure, "principal observation requires a scanner")
	}
	if !serviceOnly && scope.ProjectScoped() {
		page, err := scanner.Query(ctx, scope, store.ScanQuery{Table: "executions", Equals: map[string]any{"principal_id": string(key)}, Limit: 2})
		if err != nil {
			return o, err
		}
		if page.HasMore || len(page.Rows) > 1 {
			return o, fault.New(fault.Forbidden, "ambiguous execution principal")
		}
		if len(page.Rows) == 1 {
			o.row = page.Rows[0]
			v, _ := o.row.Values["version"].(int64)
			execution, _ := o.row.Values["id"].(string)
			if v <= 0 || !id.Valid(execution) || o.row.Values["principal_id"] != string(key) || o.row.Values["tenant_id"] != string(scope.TenantID) || o.row.Values["project_id"] != string(scope.ProjectID) {
				return o, fault.New(fault.InternalFailure, "invalid scoped execution principal")
			}
			o.Kind, o.ExecutionID, o.Version = identity.KindExecution, id.ExecutionID(execution), uint64(v)
			o.Enabled = o.row.Values["state"] == "running"
		}
	}
	service := pair.Project != nil || pair.Tenant != nil
	if !serviceOnly {
		human, err := guard.ObserveMembership(ctx, scanner, scope, key)
		if err != nil {
			return o, err
		}
		member := human.Project != nil || human.Tenant != nil
		if service && member || o.Kind != "" && (service || member) {
			return o, fault.New(fault.Forbidden, "ambiguous principal kind")
		}
		if !service {
			pair = human
		}
	}
	if o.Kind == identity.KindExecution {
		return o, nil
	}
	o.raw = make(map[string][]byte, 2)
	rows, err := pair.Decode(scope, key, o.raw)
	if err != nil {
		return o, err
	}
	o.membership, err = rows.Resolve(scope, key, service)
	if err != nil || pair.Project == nil && pair.Tenant == nil {
		return o, err
	}
	o.Version, o.Roles = o.membership.Version(), o.membership.Roles()
	o.Kind, o.Enabled = identity.KindHuman, true
	if service {
		o.row = *cmp.Or(pair.Project, pair.Tenant)
		o.Kind, o.Enabled = identity.KindService, o.row.Values["state"] == "enabled"
	}
	return o, nil
}

// CodingServiceLock guards the service incarnation without blocking the
// service FK of a binding registration waiting on the project fence.
func CodingServiceLock(row store.Row, key string, version uint64) store.Lock {
	v := row.Values
	return store.Lock{Table: "services", IDs: []string{key}, ExpectVersion: version,
		TenantWide: v["project_id"] == nil, ReferenceOnly: true, Expect: map[string]any{
			"state": "enabled", "roles": v["roles"], "created_at": v["created_at"],
		}}
}

// GitPrincipal returns the principal and predicates from one observation.
// The caller checks the source, credential lifetime and running action.
func GitPrincipal(ctx context.Context, db store.Executor, scanner store.Scanner, scope tenancy.Scope, key id.PrincipalID) (identity.Principal, []store.Lock, error) {
	o, err := observe(ctx, db, scanner, scope, key, false)
	if err != nil {
		return identity.Principal{}, nil, err
	}
	if !o.Enabled || o.Validate() != nil || o.Kind == identity.KindHuman && len(o.Roles) == 0 {
		return identity.Principal{}, nil, fault.New(fault.Forbidden, "Git read refused")
	}
	switch o.Kind {
	case identity.KindExecution:
		lock := RunningLock(string(o.ExecutionID), o.row, o.Version)
		lock.Expect["principal_id"] = string(key)
		return o.Principal, []store.Lock{lock}, nil
	case identity.KindService:
		return o.Principal, []store.Lock{CodingServiceLock(o.row, string(key), o.Version)}, nil
	default:
		read := authorize.AuthorityRead{Scope: scope, PrincipalID: key}
		locks, err := guard.MembershipLocks(read, false, o.membership.Targets(), o.raw)
		return o.Principal, locks, err
	}
}

// Service observes an explicitly selected service, never a same-named human.
func Service(ctx context.Context, db store.Executor, scope tenancy.Scope, key id.PrincipalID) (identity.Principal, []store.Lock, error) {
	o, err := observe(ctx, db, nil, scope, key, true)
	if err != nil || !o.Enabled {
		return o.Principal, nil, err
	}
	read := authorize.AuthorityRead{Scope: scope, PrincipalID: key}
	locks, err := guard.MembershipLocks(read, true, o.membership.Targets(), o.raw)
	return o.Principal, locks, err
}
