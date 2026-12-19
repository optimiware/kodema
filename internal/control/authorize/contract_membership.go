package authorize

import "github.com/optimiware/kodema/internal/control/tenancy"

// AuthorityTarget pins an observed row or its absence. A re-grant can
// restart the version counter, so both identity and version must match.
type AuthorityTarget struct {
	Scope           tenancy.Scope `json:"scope"`
	RowID           string        `json:"row_id,omitempty"`
	ExpectedVersion uint64        `json:"expected_version,omitempty"`
	Absent          bool          `json:"absent,omitempty"`
}

// MembershipTargets orders the exact project first, then the tenant.
// Tenant operations never observe a project. Missing rows are pinned too,
// so a concurrent first grant conflicts even if the other row still applies.
func MembershipTargets(scope tenancy.Scope, tenantWide, project *tenancy.Membership, tenantWideRowID, projectRowID string) []AuthorityTarget {
	tenantWide, project = scope.ApplicableMemberships(tenantWide, project)
	target := func(s tenancy.Scope, row *tenancy.Membership, key string) AuthorityTarget {
		if row == nil {
			return AuthorityTarget{Scope: s, Absent: true}
		}
		return AuthorityTarget{Scope: s, RowID: key, ExpectedVersion: row.Version}
	}
	tenant := target(tenancy.Scope{TenantID: scope.TenantID}, tenantWide, tenantWideRowID)
	if !scope.ProjectScoped() {
		return []AuthorityTarget{tenant}
	}
	return []AuthorityTarget{target(scope, project, projectRowID), tenant}
}
