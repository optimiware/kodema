// Service-account creation values.
//
// The package owns the pure initial service-account construction rules; live
// administration operations live in Admin, the atomic credential commit is
// token.MutationUnit, and the operation registry owns authorization decisions.
package service

import "github.com/optimiware/kodema/internal/control/tenancy"

// CreateRequest is one service-account creation input. A created service starts
// at version 1 with no credential pair.
type CreateRequest struct {
	ID           ServiceID      `json:"id"`
	Scope        tenancy.Scope  `json:"scope"`
	State        State          `json:"state"`
	Roles        []tenancy.Role `json:"roles,omitempty"`
	Capabilities []Capability   `json:"capabilities,omitempty"`
}

// NewService builds a structurally valid service account at version 1 with no
// credential pair. Admin and unknown roles are refused.
func NewService(request CreateRequest) (Service, error) {
	created := Service{
		ID:           request.ID,
		Scope:        request.Scope,
		State:        request.State,
		Roles:        copyRoles(request.Roles),
		Capabilities: normalizeCapabilities(request.Capabilities),
		Version:      1,
	}
	if err := created.Validate(); err != nil {
		return Service{}, err
	}
	return created, nil
}

func normalizeCapabilities(caps []Capability) []Capability {
	if len(caps) == 0 {
		return nil
	}
	seen := make(map[Capability]struct{}, len(caps))
	out := make([]Capability, 0, len(caps))
	for _, c := range caps {
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		out = append(out, c)
	}
	return out
}

func copyRoles(roles []tenancy.Role) []tenancy.Role {
	if roles == nil {
		return nil
	}
	copied := make([]tenancy.Role, len(roles))
	copy(copied, roles)
	return copied
}
