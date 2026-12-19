package tenancy

// ApplicableMemberships selects the same rows for role evaluation and
// commit pins. A project grant adds to, never replaces, the tenant grant.
func (scope Scope) ApplicableMemberships(tenant, project *Membership) (*Membership, *Membership) {
	if tenant != nil && tenant.Scope != (Scope{TenantID: scope.TenantID}) {
		tenant = nil
	}
	if !scope.ProjectScoped() || project != nil && project.Scope != scope {
		project = nil
	}
	return tenant, project
}

// EffectiveRoles returns roles in declaration order. A present row with no
// roles is distinct from no applicable membership (false).
func EffectiveRoles(scope Scope, tenantWide, project *Membership) ([]Role, bool) {
	return effectiveRoles(scope, tenantWide, project, false)
}

// EffectiveServiceRoles excludes Admin even for corrupt stored grants.
func EffectiveServiceRoles(scope Scope, tenantWide, project *Membership) ([]Role, bool) {
	return effectiveRoles(scope, tenantWide, project, true)
}

// AssignableServiceRoles filters a single service row in its original order.
func AssignableServiceRoles(roles []Role) []Role {
	filtered := make([]Role, 0, len(roles))
	for _, role := range roles {
		if role.ServiceAssignable() {
			filtered = append(filtered, role)
		}
	}
	return filtered
}

func effectiveRoles(scope Scope, tenant, project *Membership, service bool) ([]Role, bool) {
	tenant, project = scope.ApplicableMemberships(tenant, project)
	if tenant == nil && project == nil {
		return nil, false
	}
	var roles []Role
	for _, role := range roleTable {
		if service && !role.ServiceAssignable() {
			continue
		}
		if tenant != nil && tenant.Has(role) || project != nil && project.Has(role) {
			roles = append(roles, role)
		}
	}
	return roles, true
}
