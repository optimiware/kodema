package authorize

import (
	"context"
	"fmt"
	"slices"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// MembershipRow couples a grant to its durable row identity. Nil means absent.
type MembershipRow struct {
	RowID      string
	Membership *tenancy.Membership
}

// MembershipRows is the complete observation of one principal's applicable
// membership rows in one scope. TenantWide is always the tenant-wide row of the
// scope's tenant. Project is the exact-project row and is ignored by a
// tenant-scoped decision.
type MembershipRows struct {
	TenantWide MembershipRow
	Project    MembershipRow
}

// MembershipReader observes the applicable rows without granting authority.
// Commit must obtain a fresh observation and compare the original targets.
type MembershipReader interface {
	ReadMembership(context.Context, tenancy.Scope, id.PrincipalID) (MembershipRows, error)
}

// MembershipFact is the current membership fact of one principal in one scope.
// It extends the single-fact shape with the operation grant context and the
// observed row pins, so a commit unit can compare the confirmed rows with the
// fact instead of trusting a version alone.
//
// Targets is never empty: a project-scoped fact pins the exact-project row and
// the tenant-wide row (project first), a tenant-scoped fact pins only the
// tenant-wide row. Version on the embedded AuthorityFact is not meaningful for
// a membership union; each target carries its own observed version.
type MembershipFact struct {
	AuthorityFact
	Required Requires          `json:"required,omitempty"`
	Service  bool              `json:"service,omitempty"`
	Targets  []AuthorityTarget `json:"targets,omitempty"`

	read AuthorityRead
}

// PinnedRead returns the authority read this fact was evaluated from with
// Targets replaced by the observed pins. The caller stores that read on its
// commit unit, so the atomic boundary can confirm the fact against the rows it
// re-reads.
func (fact MembershipFact) PinnedRead() AuthorityRead {
	read := fact.read
	read.Targets = append([]AuthorityTarget(nil), fact.Targets...)
	return read
}

// EvaluateMembership evaluates the union of the observed rows against the
// grant set the read's operation requires and returns the fact with both row
// pins populated. service selects the service union and the operation's
// ServiceRoles; otherwise the human union and HumanRoles apply.
//
// A structurally invalid read or an applicable present row without its
// observed identity is invalid_input/internal_failure. A well-formed read whose
// union grants nothing (neither row applies, or the effective roles do not
// include a required role) is a forbidden refusal: the fact is returned for
// diagnostics with Allowed false, and the error class is fault.Forbidden. A
// service never gains Admin, even from a corrupt row. If this is a re-read,
// compare the original targets before accepting or refusing the current grant.
func EvaluateMembership(read AuthorityRead, service bool, rows MembershipRows) (MembershipFact, error) {
	current, err := rows.Resolve(read.Scope, read.PrincipalID, service)
	if err != nil {
		return MembershipFact{}, err
	}
	return current.Evaluate(read)
}

// MembershipRead normalizes one membership-family authority read to the
// membership check the union evaluator expects. The conditional push-service
// Admin grant is the same union with Admin as its whole requirement, so a copy
// of that rule in an adapter cannot drift from the union's own definition: a
// human must hold Admin in the effective membership set, a service can never
// hold it, and no execution permission satisfies it whatever the operation
// itself grants an execution. Tenant-scoped service administration mutations
// (service.create and service.credential.issue) likewise narrow to RoleAdmin at
// tenant scope so non-admin engineers can never create or issue credentials for
// tenant-wide services even if a caller passes the project-scoped Requires.
// Every other read keeps its own grant.
func MembershipRead(read AuthorityRead) AuthorityRead {
	evaluated := read
	evaluated.Check = CheckMembership
	if read.Check == CheckPushServiceAdmin {
		evaluated.Required = Requires{
			HumanRoles:   []tenancy.Role{tenancy.RoleAdmin},
			ServiceRoles: []tenancy.Role{tenancy.RoleAdmin},
			Execution:    ExecNone,
		}
		return evaluated
	}
	if !read.Scope.ProjectScoped() &&
		(read.Operation == "service.create" || read.Operation == "service.credential.issue" ||
			read.Operation == "secret.write" || read.Operation == "secret.delete") &&
		len(evaluated.Required.HumanRoles) > 0 {
		evaluated.Required.HumanRoles = []tenancy.Role{tenancy.RoleAdmin}
		if read.Operation == "secret.write" || read.Operation == "secret.delete" {
			evaluated.Required.ServiceRoles = nil
		}
	}
	return evaluated
}

// ConfirmMembership requires earlier pins and checks them against fresh rows.
func ConfirmMembership(read AuthorityRead, service bool, confirmed MembershipRows) error {
	if len(read.Targets) == 0 {
		return fault.New(fault.InvalidInput, "a membership authority read carries no observed row targets")
	}
	_, err := EvaluateMembership(read, service, confirmed)
	return err
}

// EffectiveMembership is one scoped observation, not durable permission.
// Roles and targets are derived together and never alias the reader's rows.
type EffectiveMembership struct {
	scope            tenancy.Scope
	principal        id.PrincipalID
	service, present bool
	roles            []tenancy.Role
	targets          []AuthorityTarget
}

func (rows MembershipRows) Resolve(scope tenancy.Scope, principal id.PrincipalID, service bool) (EffectiveMembership, error) {
	if err := scope.Validate(); err != nil {
		return EffectiveMembership{}, err
	}
	if _, err := id.ParsePrincipalID(string(principal)); err != nil {
		return EffectiveMembership{}, fault.Wrap(fault.InvalidInput, "membership authority principal id is invalid", err)
	}
	// Scope applicability is shared by the tenancy union and target builder.
	for _, row := range []*MembershipRow{&rows.TenantWide, &rows.Project} {
		if row.Membership != nil && row.Membership.PrincipalID != principal {
			*row = MembershipRow{}
		}
	}
	tenant, project := rows.TenantWide.Membership, rows.Project.Membership
	m := EffectiveMembership{scope: scope, principal: principal, service: service,
		targets: MembershipTargets(scope, tenant, project, rows.TenantWide.RowID, rows.Project.RowID)}
	for _, target := range m.targets {
		if !target.Absent && target.RowID == "" {
			return EffectiveMembership{}, fault.New(fault.InternalFailure, "an applicable membership row carries no observed identity")
		}
	}
	union := tenancy.EffectiveRoles
	if service {
		union = tenancy.EffectiveServiceRoles
	}
	m.roles, m.present = union(scope, tenant, project)
	return m, nil
}

func (m EffectiveMembership) Roles() []tenancy.Role      { return slices.Clone(m.roles) }
func (m EffectiveMembership) Targets() []AuthorityTarget { return slices.Clone(m.targets) }

// Version is diagnostic only. The full target set guards a commit.
func (m EffectiveMembership) Version() uint64 {
	for _, target := range m.targets {
		if !target.Absent {
			return target.ExpectedVersion
		}
	}
	return 0
}

// Evaluate checks a grant against this observation, comparing any earlier
// pins before deciding whether the current roles suffice.
func (m EffectiveMembership) Evaluate(read AuthorityRead) (MembershipFact, error) {
	if read.Check != CheckMembership || read.Scope != m.scope || read.PrincipalID != m.principal || len(m.targets) == 0 {
		return MembershipFact{}, fault.New(fault.InvalidInput, "membership check does not match its observation")
	}
	if len(read.Targets) != 0 {
		if err := compareMembershipTargets(read.Targets, m.targets); err != nil {
			return MembershipFact{}, err
		}
	}
	fact := MembershipFact{Check: CheckMembership, Scope: m.scope, PrincipalID: m.principal,
		TargetID: read.TargetID, Required: read.Required, Service: m.service, Targets: m.Targets(), read: read}
	switch {
	case !m.present:
		fact.Detail = "no applicable membership row exists in scope"
	case !read.Required.AllowsRoles(m.service, m.roles):
		fact.Detail = "the effective membership does not grant the required role"
	default:
		fact.Allowed = true
		return fact, nil
	}
	return fact, fault.New(fault.Forbidden, fact.Detail)
}

// compareMembershipTargets refuses any difference between the pins a fact
// captured and the pins derived from the rows a commit unit re-read. A present
// pin without a row identity is invalid and is refused rather than matched as a
// wildcard.
func compareMembershipTargets(expected, confirmed []AuthorityTarget) error {
	if len(expected) != len(confirmed) {
		return fault.New(fault.VersionConflict, fmt.Sprintf("membership authority pins changed: %d observed targets, want %d", len(confirmed), len(expected)))
	}
	for index := range expected {
		want, got := expected[index], confirmed[index]
		if !want.Absent && want.RowID == "" {
			return fault.New(fault.VersionConflict, fmt.Sprintf("membership authority target %d is a present pin without a row identity", index))
		}
		if want.Scope != got.Scope || want.Absent != got.Absent || want.RowID != got.RowID || want.ExpectedVersion != got.ExpectedVersion {
			return fault.New(fault.VersionConflict, fmt.Sprintf("membership authority target %d changed: observed scope %+v row %q version %d absent %t; want scope %+v row %q version %d absent %t", index, got.Scope, got.RowID, got.ExpectedVersion, got.Absent, want.Scope, want.RowID, want.ExpectedVersion, want.Absent))
		}
	}
	return nil
}
