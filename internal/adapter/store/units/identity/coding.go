package identity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"slices"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	tenancyadmin "github.com/optimiware/kodema/internal/control/tenancy/admin"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

var _ tenancyadmin.CodingDefaultsPort = (*Adapter)(nil)

// CodingAuthority pins the current grant before selection. Use the verified
// actor kind: a same-named service can never stand in for a human or vice versa.
func (a *Adapter) CodingAuthority(ctx context.Context, actor authorize.Principal, reads []authorize.AuthorityRead) ([]store.Lock, error) {
	if len(reads) == 0 {
		return nil, fault.New(fault.Forbidden, "missing coding authority")
	}
	scope := reads[0].Scope
	// A starter's full role set also participates in Git script reads.
	// Holding just one qualifying role through commit is not sufficient.
	starter := false
	for _, read := range reads {
		if read.Check != authorize.CheckMembership || read.Scope != scope || !scope.ProjectScoped() || read.PrincipalID != actor.ID || !actor.Scope.Contains(scope) {
			return nil, fault.New(fault.Forbidden, "invalid coding authority")
		}
		starter = starter || read.Operation == "thread.start"
	}
	var rows authorize.MembershipRows
	var serviceLock store.Lock
	var roles map[string][]byte
	switch actor.Kind {
	case identity.KindService:
		// Both initial admission and a bound continuation must identify the
		// same project-owned starter. A tenant worker is not that starter.
		if starter && actor.Scope != scope {
			return nil, fault.New(fault.Forbidden, "coding requires a project service")
		}
		svc, lock, err := a.ReadCodingService(ctx, service.ServiceReadRequest{Scope: actor.Scope, ServiceID: service.ServiceID(actor.ID)})
		if err != nil {
			return nil, err
		}
		if !svc.Active() || starter && svc.Version != actor.Version {
			return nil, fault.New(fault.Forbidden, "starter credentials or grants changed")
		}
		serviceLock = lock
		row := authorize.MembershipRow{RowID: string(svc.ID), Membership: &tenancy.Membership{
			PrincipalID: actor.ID, Scope: svc.Scope, Version: svc.Version, Roles: svc.Roles,
		}}
		if svc.Scope.ProjectScoped() {
			rows.Project = row
		} else {
			rows.TenantWide = row
		}
	case identity.KindHuman:
		// Keep the stored JSON to guard a same-ID, same-version regrant.
		roles = make(map[string][]byte, 2)
		var err error
		rows, err = guard.ReadMembership(ctx, a.scanner, scope, actor.ID, roles)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fault.New(fault.Forbidden, "invalid coding principal")
	}
	current, err := rows.Resolve(scope, actor.ID, actor.Kind == identity.KindService)
	if err != nil {
		return nil, err
	}
	for _, read := range reads {
		if _, err := current.Evaluate(read); err != nil {
			return nil, err
		}
	}
	if starter && !sameStarterRoles(current.Roles(), actor.Roles) {
		return nil, fault.New(fault.Forbidden, "starter grants changed")
	}
	if actor.Kind == identity.KindService {
		return []store.Lock{serviceLock}, nil
	}
	return guard.MembershipLocks(reads[0], false, current.Targets(), roles)
}

func sameStarterRoles(a, b []tenancy.Role) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// ReadCodingService guards the same scoped row used for the grant, including
// service roles and explicit capabilities, without carrying credential bytes.
func (a *Adapter) ReadCodingService(ctx context.Context, req service.ServiceReadRequest) (service.Service, store.Lock, error) {
	row, err := a.executor.Read(ctx, req.Scope, "services", string(req.ServiceID))
	if err != nil {
		return service.Service{}, store.Lock{}, err
	}
	svc, err := decodeService(row)
	if err != nil {
		return service.Service{}, store.Lock{}, err
	}
	if svc.ID != req.ServiceID || svc.Scope != req.Scope || svc.Version == 0 {
		return service.Service{}, store.Lock{}, fault.New(fault.NotFound, "service not found")
	}
	svc.TokenNonce, svc.TokenExpiry = nil, nil
	lock := authrow.CodingServiceLock(row, string(svc.ID), svc.Version)
	lock.Expect["capabilities"] = row.Values["capabilities"]
	return svc, lock, nil
}

// ReadCodingDefinition returns the stored bytes, never a fresh expansion.
func (a *Adapter) ReadCodingDefinition(ctx context.Context, scope tenancy.Scope, key pipeline.PipelineID) (pipeline.Definition, error) {
	if !scope.ProjectScoped() || !id.Valid(string(key)) {
		return pipeline.Definition{}, fault.New(fault.InvalidInput, "invalid project pipeline")
	}
	row, err := a.executor.Read(ctx, scope, "pipelines", string(key))
	if err != nil {
		return pipeline.Definition{}, err
	}
	owner, err := decodeScope(row)
	if err != nil || owner != scope || row.Values["id"] != string(key) {
		return pipeline.Definition{}, fault.New(fault.NotFound, "project pipeline not found")
	}
	yaml, err := rowBytes(row, "yaml")
	if err != nil {
		return pipeline.Definition{}, err
	}
	hash := sha256.Sum256(yaml)
	stored, _ := row.Values["yaml_sha256"].([]byte)
	if !bytes.Equal(hash[:], stored) {
		return pipeline.Definition{}, fault.New(fault.InternalFailure, "stored pipeline hash mismatch")
	}
	version, err := rowUint(row, "version")
	if err != nil {
		return pipeline.Definition{}, err
	}
	name, err := rowString(row, "name")
	if err != nil {
		return pipeline.Definition{}, err
	}
	return pipeline.Definition{ID: key, Name: name, YAML: yaml, Version: version}, nil
}

func (a *Adapter) ReadCodingBindings(ctx context.Context, scope tenancy.Scope, resourceID string) ([]selection.Binding, error) {
	if !scope.ProjectScoped() {
		return nil, fault.New(fault.InvalidInput, "binding lookup requires project scope")
	}
	var bindings []selection.Binding
	for b, err := range readers.Bindings(ctx, a.scanner, scope, resourceID) {
		if err != nil {
			return nil, err
		}
		bindings = append(bindings, b)
	}
	return bindings, nil
}

func (a *Adapter) CommitCodingDefaults(ctx context.Context, unit tenancyadmin.CodingDefaultsUnit) (store.UnitResult, error) {
	if !unit.Scope.ProjectScoped() || len(unit.Authority) == 0 {
		return store.UnitResult{}, fault.New(fault.InvalidInput, "project coding defaults require current project authority")
	}
	change := store.Unit{Locks: unit.Authority, Receipt: &unit.Receipt, Audit: []event.Audit{unit.Audit}, Events: []event.Envelope{unit.Event}}
	if unit.Next != nil {
		if string(unit.Selection.Definition.ID) != unit.Next.DefaultCodingPipelineID ||
			unit.Selection.RepositoryResourceID != unit.Next.DefaultRepositoryResourceID ||
			unit.Next.DefaultAgentServiceID != "" && unit.Next.DefaultAgentServiceID != unit.Selection.Policy.ProducerServiceID {
			return store.UnitResult{}, fault.New(fault.VersionConflict, "coding defaults observation changed")
		}
		if err := unit.Selection.Guard(&change); err != nil {
			return store.UnitResult{}, err
		}
	}
	if err := change.ReplaceCodingDefaults(unit.Scope.ProjectID, unit.ExpectedVersion, unit.Next); err != nil {
		return store.UnitResult{}, err
	}
	return a.executor.Execute(ctx, unit.Scope, change)
}
