// Package guard plans scoped authority predicates for Control and its store adapters.
package guard

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// ExactMembership never falls back to a broader grant. Grant/revoke uses
// this lookup, whereas authorization must observe both rows, even on a hit.
func ExactMembership(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, principal id.PrincipalID) (*store.Row, error) {
	if scanner == nil {
		return nil, fault.New(fault.InternalFailure, "membership reader requires a scanner")
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{Table: "memberships", Equals: map[string]any{"principal_id": string(principal)}, OrderBy: []store.Order{{Column: "id"}}, Limit: 2})
	if err != nil {
		return nil, err
	}
	if page.HasMore || len(page.Rows) > 1 {
		return nil, fault.New(fault.InternalFailure, "ambiguous membership")
	}
	if len(page.Rows) == 0 {
		return nil, nil
	}
	row := &page.Rows[0]
	var project any
	if scope.ProjectScoped() {
		project = string(scope.ProjectID)
	}
	if row.Values["tenant_id"] != string(scope.TenantID) || row.Values["project_id"] != project || row.Values["principal_id"] != string(principal) {
		return nil, fault.New(fault.InternalFailure, "membership scope mismatch")
	}
	return row, nil
}

type MembershipPair struct {
	Tenant, Project *store.Row
}

func ObserveMembership(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, principal id.PrincipalID) (MembershipPair, error) {
	if err := ctx.Err(); err != nil {
		return MembershipPair{}, err
	}
	if err := scope.Validate(); err != nil {
		return MembershipPair{}, err
	}
	if !id.Valid(string(principal)) {
		return MembershipPair{}, fault.New(fault.InvalidInput, "invalid membership principal")
	}
	var pair MembershipPair
	var err error
	pair.Tenant, err = ExactMembership(ctx, scanner, tenancy.Scope{TenantID: scope.TenantID}, principal)
	if err == nil && scope.ProjectScoped() {
		pair.Project, err = ExactMembership(ctx, scanner, scope, principal)
	}
	if err != nil {
		return MembershipPair{}, err
	}
	return pair, nil
}

// Decode also accepts the platform's service-role pair. Its owner checks
// enabled state separately; the common form is just identity, roles and version.
func (p MembershipPair) Decode(scope tenancy.Scope, principal id.PrincipalID, raw map[string][]byte) (authorize.MembershipRows, error) {
	decode := func(row *store.Row, s tenancy.Scope) (authorize.MembershipRow, error) {
		if row == nil {
			return authorize.MembershipRow{}, nil
		}
		key, _ := row.Values["id"].(string)
		version, ok := Version(row.Values["version"])
		data, _ := row.Values["roles"].([]byte)
		switch roles := row.Values["roles"].(type) {
		case []string, []any:
			data, _ = json.Marshal(roles)
		}
		m := tenancy.Membership{Scope: s, PrincipalID: principal, Version: version}
		if key == "" || !ok || json.Unmarshal(data, &m.Roles) != nil || m.Validate() != nil {
			return authorize.MembershipRow{}, fault.New(fault.InternalFailure, "invalid committed membership")
		}
		if raw != nil {
			raw[key] = bytes.Clone(data)
		}
		return authorize.MembershipRow{RowID: key, Membership: &m}, nil
	}
	tenant, err := decode(p.Tenant, tenancy.Scope{TenantID: scope.TenantID})
	if err != nil {
		return authorize.MembershipRows{}, err
	}
	project, err := decode(p.Project, scope)
	if err != nil {
		return authorize.MembershipRows{}, err
	}
	return authorize.MembershipRows{TenantWide: tenant, Project: project}, nil
}

func ReadMembership(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, principal id.PrincipalID, raw map[string][]byte) (authorize.MembershipRows, error) {
	pair, err := ObserveMembership(ctx, scanner, scope, principal)
	if err != nil {
		return authorize.MembershipRows{}, err
	}
	return pair.Decode(scope, principal, raw)
}

func MembershipAbsence(scope tenancy.Scope, principal id.PrincipalID) store.Lock {
	var project any
	if scope.ProjectScoped() {
		project = string(scope.ProjectID)
	}
	return store.Lock{Table: "memberships", ExpectAbsent: true, Key: map[string]any{
		"tenant_id": string(scope.TenantID), "project_id": project, "principal_id": string(principal),
	}}
}

// MembershipLocks consumes evaluator targets (project first). Only human
// rows have a registered absence key; service IDs are unique per tenant.
func MembershipLocks(read authorize.AuthorityRead, service bool, targets []authorize.AuthorityTarget, raw map[string][]byte) ([]store.Lock, error) {
	want := 1
	if read.Scope.ProjectScoped() {
		want++
	}
	if len(targets) != want || !id.Valid(string(read.PrincipalID)) {
		return nil, fault.New(fault.InvalidInput, "incomplete membership targets")
	}
	locks := make([]store.Lock, 0, len(targets))
	// Older reads supplied only the version of the most specific present
	// row. Check it without replacing either of the current row pins.
	legacy := len(read.Targets) == 0 && read.ExpectedVersion != 0
	for i, target := range targets {
		if !target.Scope.Contains(read.Scope) || target.Scope.TenantScoped() != (i == want-1) {
			return nil, fault.New(fault.InvalidInput, "foreign membership scope")
		}
		if target.Absent {
			if target.RowID != "" || target.ExpectedVersion != 0 {
				return nil, fault.New(fault.InvalidInput, "invalid membership absence guard")
			}
			if !service {
				locks = append(locks, MembershipAbsence(target.Scope, read.PrincipalID))
			}
			continue
		}
		roles, ok := raw[target.RowID]
		if !ok || target.RowID == "" || target.ExpectedVersion == 0 {
			return nil, fault.New(fault.InternalFailure, "incomplete membership observation")
		}
		if legacy && read.ExpectedVersion != target.ExpectedVersion {
			return nil, fault.New(fault.VersionConflict, "membership version changed")
		}
		legacy = false
		lock := store.Lock{Table: "memberships", IDs: []string{target.RowID}, ExpectVersion: target.ExpectedVersion,
			TenantWide: target.Scope.TenantScoped(), Expect: map[string]any{"roles": roles}}
		if service {
			lock.Table = "services"
			lock.Expect["state"] = "enabled"
		} else {
			lock.Expect["principal_id"] = string(read.PrincipalID)
		}
		locks = append(locks, lock)
	}
	return locks, nil
}

// Actor guards a known principal kind. Execution permissions and deadlines
// belong to the invoking operation, never to a human or service membership.
func Actor(ctx context.Context, db store.Executor, scanner store.Scanner, scope tenancy.Scope, actor id.PrincipalID, kind identity.PrincipalKind, operation string) ([]store.Lock, error) {
	op, ok := authorize.LookupOperation(authorize.OperationName(operation))
	if !ok {
		return nil, fault.New(fault.InternalFailure, "unregistered operation")
	}
	read := authorize.NewRead(op.Name, op.RequiresForScope(scope), authorize.CheckMembership, scope, actor, "", 0)
	service := kind == identity.KindService
	var pair MembershipPair
	var err error
	switch kind {
	case identity.KindHuman:
		pair, err = ObserveMembership(ctx, scanner, scope, actor)
	case identity.KindService:
		pair, err = ObserveService(ctx, db, scope, actor)
		if row := cmp.Or(pair.Project, pair.Tenant); err == nil && (row == nil || row.Values["state"] != "enabled") {
			return nil, fault.New(fault.Forbidden, "acting service disabled or out of scope")
		}
	default:
		return nil, fault.New(fault.Forbidden, "operation requires a human or service")
	}
	if err != nil {
		return nil, err
	}
	raw := make(map[string][]byte, 2)
	rows, err := pair.Decode(scope, actor, raw)
	if err != nil {
		return nil, err
	}
	if service && slices.Contains(cmp.Or(rows.Project.Membership, rows.TenantWide.Membership).Roles, tenancy.RoleAdmin) {
		return nil, fault.New(fault.Forbidden, "service cannot hold Admin")
	}
	fact, err := authorize.EvaluateMembership(read, service, rows)
	if err != nil {
		return nil, err
	}
	return MembershipLocks(read, service, fact.Targets, raw)
}

// ObserveService checks both possible owners. A service ID is tenant-unique;
// a concurrent move must never combine grants from two incarnations.
func ObserveService(ctx context.Context, db store.Executor, scope tenancy.Scope, principal id.PrincipalID) (MembershipPair, error) {
	var pair MembershipPair
	if db == nil {
		return pair, fault.New(fault.InternalFailure, "principal observation requires an executor")
	}
	load := func(s tenancy.Scope) (*store.Row, error) {
		row, err := db.Read(ctx, s, "services", string(principal))
		if class, _ := fault.ClassOf(err); class == fault.NotFound {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		var project any
		if s.ProjectScoped() {
			project = string(s.ProjectID)
		}
		if row.Values["id"] != string(principal) || row.Values["tenant_id"] != string(s.TenantID) || row.Values["project_id"] != project {
			return nil, fault.New(fault.InternalFailure, "service identity mismatch")
		}
		return &row, nil
	}
	var err error
	if scope.ProjectScoped() {
		pair.Project, err = load(scope)
		if err != nil {
			return MembershipPair{}, err
		}
	}
	pair.Tenant, err = load(tenancy.Scope{TenantID: scope.TenantID})
	if err == nil && pair.Project != nil && pair.Tenant != nil {
		return MembershipPair{}, fault.New(fault.Forbidden, "ambiguous service scope")
	}
	return pair, err
}

// Version accepts the positive integer shapes returned by store adapters.
func Version(value any) (uint64, bool) {
	switch number := value.(type) {
	case int64:
		if number <= 0 {
			return 0, false
		}
		return uint64(number), true
	case uint64:
		return number, number > 0
	case int:
		if number <= 0 {
			return 0, false
		}
		return uint64(number), true
	case uint32:
		return uint64(number), number > 0
	case float64:
		if number <= 0 || number != float64(uint64(number)) {
			return 0, false
		}
		return uint64(number), true
	default:
		return 0, false
	}
}
