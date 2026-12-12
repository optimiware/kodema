package authorize

import (
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"slices"
)

// ConditionalGrantChecks returns the conditional current-authority checks the
// principal's grant for the operation depends on. The grant stage still answers
// "allow" for a listed role, but a conditional grant is not complete until
// every returned check has been read at the atomic commit boundary. A caller
// that builds a commit unit must therefore carry one AuthorityRead per returned
// check; an adapter must refuse a unit whose actor holds only the conditional
// grant and omitted the read.
//
// There is one such grant: thread.start admits the operator role only as a
// failed-task retry. The condition is evaluated only when the grant comes from
// the operator role and not from the admin or engineer grant, so an admin or
// engineer (even when also holding operator) returns no conditional check. The
// operator gets no pipeline-selection privilege and no other operation carries
// this condition.
func ConditionalGrantChecks(operation Operation, principal Principal) []AuthorityCheck {
	if principal.Kind != identity.KindHuman || !principal.Enabled {
		return nil
	}
	if principal.HasRole(tenancy.RoleAdmin) || principal.HasRole(tenancy.RoleEngineer) {
		return nil
	}
	if !principal.HasRole(tenancy.RoleOperator) {
		return nil
	}
	if operation.Name != "thread.start" || !declaresAuthorityCheck(operation, CheckFailedThreadOperatorStart) {
		return nil
	}
	return []AuthorityCheck{CheckFailedThreadOperatorStart}
}

// declaresAuthorityCheck reports whether the registry row declares the check.
func declaresAuthorityCheck(operation Operation, want AuthorityCheck) bool {
	return slices.Contains(operation.Authority, want)
}
