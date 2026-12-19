package event

import (
	"context"
	"fmt"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// This file holds the shared authorization/confirmation sequence the authorized
// event read and subscribe-setup handlers use. It mirrors the capability
// service pattern: apply the shared matrix grant first, re-read the current
// principal, then confirm the registry's current-authority reads inside the
// read boundary. A previously calculated allow is never durable permission.

// registryOperation returns the declared registry row for one operation.
func registryOperation(name authorize.OperationName) (authorize.Operation, error) {
	operation, ok := authorize.LookupOperation(name)
	if !ok {
		return authorize.Operation{}, fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", name))
	}
	return operation, nil
}

// authorizeGrant applies the shared matrix to a human or service principal.
// An execution principal is refused here: event.read and event.subscribe
// declare no execution permission, so an execution credential can never read
// events or set up a subscription. A future row that admitted executions would
// need an explicit admitted execution context rather than an implicit allow.
func authorizeGrant(ctx context.Context, authorizer authorize.Authorizer, actor identity.Principal, operation authorize.Operation, scope tenancy.Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if err := actor.Validate(); err != nil {
		return fault.Wrap(fault.Unauthenticated, "actor principal is invalid", err)
	}
	if actor.Kind == identity.KindExecution {
		if operation.Requires.Execution == authorize.ExecNone {
			return fault.New(fault.Forbidden, fmt.Sprintf("execution principal has no permission for %q", operation.Name))
		}
		return fault.New(fault.Forbidden, fmt.Sprintf("execution principal for %q requires an admitted execution context", operation.Name))
	}
	decision, err := authorizer.Authorize(ctx, actor, operation.Name, scope)
	if err != nil {
		return err
	}
	if decision != authorize.DecisionAllow {
		return fault.New(fault.Forbidden, fmt.Sprintf("principal is not authorized for %q", operation.Name))
	}
	return nil
}

// confirmCurrentPrincipal re-reads the actor's current principal so a stale
// snapshot can never substitute for current enablement, scope and membership.
func confirmCurrentPrincipal(ctx context.Context, principals identity.PrincipalReader, actor identity.Principal, operation authorize.Operation, scope tenancy.Scope) (identity.Principal, error) {
	readScope := actor.Scope
	if !actor.Scope.ProjectScoped() && scope.ProjectScoped() && actor.Scope.TenantID == scope.TenantID {
		readScope = scope
	}
	principal, err := principals.ReadPrincipal(ctx, identity.PrincipalRequest{
		Scope:       readScope,
		PrincipalID: actor.ID,
	})
	if err != nil {
		return identity.Principal{}, err
	}
	if principal.ID != actor.ID {
		return identity.Principal{}, fault.New(fault.InternalFailure, "principal reader returned another principal")
	}
	if principal.Scope != readScope && principal.Scope != actor.Scope {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal is not present in the actor scope")
	}
	if principal.Kind != actor.Kind {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal kind does not match the authenticated actor")
	}
	if !principal.Enabled {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal is disabled")
	}
	if principal.Kind == identity.KindExecution {
		if operation.Requires.Execution == authorize.ExecNone {
			return identity.Principal{}, fault.New(fault.Forbidden, fmt.Sprintf("execution principal has no permission for %q", operation.Name))
		}
		if principal.ExecutionID == "" || principal.ExecutionID != actor.ExecutionID {
			return identity.Principal{}, fault.New(fault.Forbidden, "execution principal identity does not match the authenticated actor")
		}
		return principal, nil
	}
	if !principal.Scope.Contains(scope) {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal scope does not cover the requested scope")
	}
	if !operation.Requires.Allows(principal) {
		return identity.Principal{}, fault.New(fault.Forbidden, fmt.Sprintf("principal does not currently hold the grant for %q", operation.Name))
	}
	if principal.Kind == identity.KindHuman {
		principal = principal.WithVerifiedExpiry(actor.VerifiedExpiry())
	}
	return principal, nil
}
