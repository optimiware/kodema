package authorize

import (
	"context"
	"fmt"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// CapabilityName names one server-enforced authorization capability that is not
// a standalone REST/MCP RPC operation (for example, invoking a conversational
// agent turn on a thread room frame).
type CapabilityName string

const (
	// CapabilityAgentInvoke authorizes a verified human principal to invoke an
	// eligible enabled harness service for a read-only chat or plan turn, or to
	// issue targeted steer/pause directives against an active turn.
	//
	// It is distinct from thread.comment (posting a note) and pipeline/thread
	// start (admitting a governed execution). It is never granted to services,
	// executions, viewers, reviewers, operators, or unverified external
	// identities.
	CapabilityAgentInvoke CapabilityName = "agent.invoke"
)

// Capability is one declared capability row in the authorization matrix.
type Capability struct {
	Name      CapabilityName
	Scope     ScopeKind
	Requires  Requires
	Authority []AuthorityCheck
}

var capabilityRegistry = []Capability{
	{
		Name:  CapabilityAgentInvoke,
		Scope: ScopeProject,
		Requires: Requires{
			HumanRoles:        []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
			ServiceRoles:      nil,
			AnyEnabledService: false,
			Execution:         ExecNone,
		},
		Authority: []AuthorityCheck{CheckMembership, CheckPrincipalEnabled},
	},
}

var capabilityByName = func() map[CapabilityName]Capability {
	byName := make(map[CapabilityName]Capability, len(capabilityRegistry))
	for _, cap := range capabilityRegistry {
		byName[cap.Name] = cap
	}
	return byName
}()

// Capabilities returns every registered authorization capability in declaration
// order.
func Capabilities() []Capability {
	out := make([]Capability, len(capabilityRegistry))
	for i, cap := range capabilityRegistry {
		out[i] = cloneCapability(cap)
	}
	return out
}

// LookupCapability returns the declared capability row for name. Unknown and
// empty names fail closed.
func LookupCapability(name CapabilityName) (Capability, bool) {
	cap, ok := capabilityByName[name]
	if !ok {
		return Capability{}, false
	}
	return cloneCapability(cap), true
}

// AuthorizeCapability answers whether a verified principal currently holds the
// grant for capability in scope. Like matrix.Authorize, it holds no per-call
// state and checks only the declared matrix row and verified principal; callers
// must still re-read current membership/authority at the commit boundary.
func AuthorizeCapability(_ context.Context, principal Principal, name CapabilityName, scope tenancy.Scope) (Decision, error) {
	cap, ok := LookupCapability(name)
	if !ok {
		return DecisionDeny, fault.New(fault.InvalidInput, fmt.Sprintf("unknown capability %q", name))
	}
	if err := scope.Validate(); err != nil {
		return DecisionDeny, err
	}
	if err := principal.Validate(); err != nil {
		return DecisionDeny, err
	}
	if !principal.Enabled {
		return DecisionDeny, nil
	}
	if principal.Scope.TenantID == "" || scope.TenantID == "" || principal.Scope.TenantID != scope.TenantID {
		return DecisionDeny, nil
	}
	if !principal.Scope.Contains(scope) {
		return DecisionDeny, nil
	}
	switch cap.Scope {
	case ScopeTenant:
		if scope.ProjectScoped() {
			return DecisionDeny, fault.New(fault.InvalidInput, fmt.Sprintf("capability %q is tenant-scoped; project scope %q is not valid", cap.Name, scope.ProjectID))
		}
	case ScopeProject:
		if !scope.ProjectScoped() {
			return DecisionDeny, fault.New(fault.InvalidInput, fmt.Sprintf("capability %q is project-scoped; a project is required", cap.Name))
		}
	default:
		return DecisionDeny, fault.New(fault.InternalFailure, fmt.Sprintf("capability %q has unknown scope kind %q", cap.Name, cap.Scope))
	}

	switch principal.Kind {
	case identity.KindHuman:
		if cap.Requires.Allows(principal) {
			return DecisionAllow, nil
		}
	case identity.KindService:
		if cap.Requires.Allows(principal) {
			return DecisionAllow, nil
		}
	case identity.KindExecution:
		return DecisionDeny, nil
	}
	return DecisionDeny, nil
}

func cloneCapability(cap Capability) Capability {
	cap.Requires.HumanRoles = append([]tenancy.Role(nil), cap.Requires.HumanRoles...)
	cap.Requires.ServiceRoles = append([]tenancy.Role(nil), cap.Requires.ServiceRoles...)
	cap.Authority = append([]AuthorityCheck(nil), cap.Authority...)
	return cap
}
