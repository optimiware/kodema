package authrow

import (
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Execution principals have no membership rows. The operation determines
// whether they are refused, granted by registry permission, or guarded by
// separate platform execution and deadline checks.
type ExecutionPolicy uint8

const (
	RefuseExecution ExecutionPolicy = iota
	RegistryPermission
	SeparateExecutionGuards
)

func grantLocks(ctx context.Context, db store.Executor, scanner store.Scanner, read authorize.AuthorityRead, policy ExecutionPolicy) ([]store.Lock, error) {
	fact, locks, err := Grant(ctx, db, scanner, read, policy)
	if err != nil {
		return nil, err
	}
	if !fact.Allowed {
		// An unpinned presence probe contributes only a row predicate.
		// Tenant creation has no principal row in the new scope; credential
		// writes guard their own principal and nonce at the transaction.
		if read.Check == authorize.CheckPrincipalEnabled && policy != SeparateExecutionGuards && len(read.Targets) == 0 {
			return locks, nil
		}
		if read.Check == authorize.CheckServiceEnabled && read.TargetID != "" && policy != SeparateExecutionGuards && len(read.Targets) == 0 {
			return nil, fault.New(fault.VersionConflict, "target service is disabled or out of scope")
		}
		return nil, fault.New(fault.Forbidden, fact.Detail)
	}
	return locks, nil
}

// Grant returns the same current fact for preflight and commit. A denial is
// a diagnostic fact; a changed pin or failed observation is an error.
func Grant(ctx context.Context, db store.Executor, scanner store.Scanner, read authorize.AuthorityRead, policy ExecutionPolicy) (authorize.AuthorityFact, []store.Lock, error) {
	fact := Fact(read)
	serviceCheck := read.Check == authorize.CheckServiceEnabled
	simple := (serviceCheck || read.Check == authorize.CheckPrincipalEnabled) && policy != SeparateExecutionGuards && len(read.Targets) == 0
	if serviceCheck && read.TargetID != "" {
		read.PrincipalID = id.PrincipalID(read.TargetID)
	}
	o, err := observe(ctx, db, scanner, read.Scope, read.PrincipalID, serviceCheck && (!simple || read.TargetID != ""))
	if err != nil {
		return fact, nil, err
	}
	fact.Version = o.Version
	service := o.Kind == identity.KindService
	if serviceCheck && !service {
		if simple {
			// Only an acting service has a service state. A named target
			// must resolve as a service even if the caller is human.
			fact.Allowed = o.Kind != "" && read.TargetID == ""
			if !fact.Allowed {
				fact.Detail = "service or acting principal missing"
			}
			return fact, nil, nil
		}
		return fact, nil, fault.New(fault.VersionConflict, "service is missing or out of scope")
	}
	evaluated := authorize.MembershipRead(read)
	if o.Kind == identity.KindExecution {
		if len(read.Targets) != 0 {
			return fact, nil, fault.New(fault.VersionConflict, "membership principal changed")
		}
		if read.Check == authorize.CheckPrincipalEnabled {
			version := o.Version
			if policy == SeparateExecutionGuards {
				version = read.ExpectedVersion
			}
			fact.Allowed = o.Enabled
			if !o.Enabled {
				fact.Detail = "execution is not running"
			}
			return fact, []store.Lock{RunningLock(string(o.ExecutionID), o.row, version)}, nil
		}
		switch policy {
		case RegistryPermission:
			permission := evaluated.Required.Execution
			fact.Allowed = permission.Valid() && permission != authorize.ExecNone && o.Enabled
		case SeparateExecutionGuards:
			fact.Allowed = read.Check == authorize.CheckMembership
		}
		if !fact.Allowed {
			fact.Detail = "execution cannot satisfy this membership grant"
		}
		return fact, nil, nil
	}
	// An unpinned enablement check may require presence alone. A role
	// grant, including every previously pinned read, always checks the union.
	presence := read.Check == authorize.CheckPrincipalEnabled && len(read.Targets) == 0 &&
		(service && len(read.Required.ServiceRoles) == 0 || !service && len(read.Required.HumanRoles) == 0)
	var targets []authorize.AuthorityTarget
	if simple || presence {
		if fact.Version == 0 {
			fact.Detail = "current principal is missing or out of scope"
			return fact, nil, nil
		}
		targets = o.membership.Targets()
	} else {
		grant, err := o.membership.Evaluate(evaluated)
		if class, _ := fault.ClassOf(err); class == fault.Forbidden {
			fact.Detail = grant.Detail
			return fact, nil, nil
		}
		if err != nil {
			return fact, nil, err
		}
		targets = grant.Targets
	}
	if !o.Enabled {
		fact.Detail = "principal is not enabled"
	}
	fact.Allowed = o.Enabled
	locks, err := guard.MembershipLocks(read, service, targets, o.raw)
	return fact, locks, err
}

// RunningLock guards the live credential. Only an explicit version fences
// routine execution progress, which does not itself change authority.
func RunningLock(key string, row store.Row, version uint64) store.Lock {
	return store.Lock{Table: "executions", IDs: []string{key}, ExpectVersion: version,
		Expect: map[string]any{"state": "running", "token_nonce": row.Values["token_nonce"]}}
}
