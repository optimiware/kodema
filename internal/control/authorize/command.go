package authorize

import (
	"context"
	"fmt"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// CheckCurrentGrant checks both the authenticated and current principal for
// administration commands. A later commit must still guard the same grant.
func CheckCurrentGrant(ctx context.Context, authorizer Authorizer, principals identity.PrincipalReader, actor Principal, name OperationName, scope tenancy.Scope) (Operation, error) {
	if err := scope.Validate(); err != nil {
		return Operation{}, err
	}
	if !actor.Scope.Contains(scope) {
		return Operation{}, fault.New(fault.Forbidden, "actor scope does not match the command scope")
	}
	op, err := AdmitPrincipalKind(actor, name)
	if err != nil {
		return Operation{}, err
	}
	decision, err := authorizer.Authorize(ctx, actor, name, scope)
	if err != nil {
		return Operation{}, err
	}
	if decision != DecisionAllow {
		return Operation{}, fault.New(fault.Forbidden, fmt.Sprintf("principal is not authorized for %q", name))
	}
	current, err := identity.Current(ctx, principals, identity.PrincipalRequest{Scope: scope, PrincipalID: actor.ID})
	if err != nil {
		return Operation{}, err
	}
	if current.Kind != actor.Kind || !op.RequiresForScope(scope).Allows(current) {
		return Operation{}, fault.New(fault.Forbidden, fmt.Sprintf("principal does not currently hold the grant for %q", name))
	}
	return op, nil
}

// CheckProjectActor validates the inputs to execution and request operations.
// The operation-specific grant and execution ownership checks follow.
func CheckProjectActor(actor Principal, scope tenancy.Scope) error {
	if actor.ID == "" {
		return fault.New(fault.Unauthenticated, "operation requires a verified principal")
	}
	if err := actor.Validate(); err != nil {
		return fault.Wrap(fault.InvalidInput, "operation principal is invalid", err)
	}
	return scope.RequireProject()
}

func CheckOperation(ctx context.Context, authorizer Authorizer, actor Principal, name OperationName, scope tenancy.Scope) (Operation, error) {
	op, ok := LookupOperation(name)
	if !ok {
		return Operation{}, fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", name))
	}
	decision, err := authorizer.Authorize(ctx, actor, name, scope)
	if err != nil {
		if _, ok := fault.ClassOf(err); ok {
			return Operation{}, err
		}
		return Operation{}, fault.Wrap(fault.InternalFailure, "operation authorization failed", err)
	}
	if decision != DecisionAllow {
		return Operation{}, fault.New(fault.Forbidden, fmt.Sprintf("principal %q may not perform %q", actor.ID, name))
	}
	return op, nil
}
