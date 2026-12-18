package identity

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	tenancyadmin "github.com/optimiware/kodema/internal/control/tenancy/admin"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

var _ tenancyadmin.CodingDefaultsPort = (*Adapter)(nil)

// CodingAuthority pins the current grant before selection. Use the verified
// actor kind: a same-named service can never stand in for a human or vice versa.
func (a *Adapter) CodingAuthority(ctx context.Context, actor authorize.Principal, reads []authorize.AuthorityRead) ([]store.Lock, error) {
	var locks []store.Lock
	for _, read := range reads {
		if read.Check != authorize.CheckMembership || !read.Scope.ProjectScoped() || read.PrincipalID != actor.ID || !actor.Scope.Contains(read.Scope) {
			return nil, fault.New(fault.Forbidden, "invalid coding authority")
		}
		var fact authorize.AuthorityFact
		var pins []store.Lock
		var err error
		switch actor.Kind {
		case identity.KindHuman:
			fact, pins, err = a.humanMembershipFact(ctx, read, authorityFact(read))
		case identity.KindService:
			row, readErr := a.executor.Read(ctx, actor.Scope, "services", string(actor.ID))
			if readErr != nil {
				return nil, readErr
			}
			fact, pins, err = a.serviceMembershipFact(read, authorityFact(read), row, actor.Scope.TenantScoped())
		default:
			return nil, fault.New(fault.Forbidden, "invalid coding principal")
		}
		if err != nil {
			return nil, err
		}
		if !fact.Allowed {
			return nil, fault.New(fault.Forbidden, "coding authority denied")
		}
		locks = append(locks, pins...)
	}
	return locks, nil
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
	query := store.ScanQuery{Table: bindingsTable, OrderBy: []store.Order{{Column: "id"}}, Limit: store.MaxQueryLimit}
	if resourceID != "" {
		query.Equals = map[string]any{"resource_id": resourceID}
	}
	var bindings []selection.Binding
	for {
		page, err := a.scanner.Query(ctx, scope, query)
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			b, err := decodeBinding(row)
			if err != nil {
				return nil, err
			}
			bindings = append(bindings, selection.Binding{Binding: b, Row: row})
		}
		if !page.HasMore {
			return bindings, nil
		}
		query.After = page.Next
	}
}

func (a *Adapter) CommitCodingDefaults(ctx context.Context, unit tenancyadmin.CodingDefaultsUnit) (api.CodingDefaultsResult, error) {
	if !unit.Scope.ProjectScoped() || len(unit.Authority) == 0 {
		return api.CodingDefaultsResult{}, fault.New(fault.InvalidInput, "project coding defaults require current project authority")
	}
	change := store.Unit{Locks: unit.Authority, Receipt: &unit.Receipt, Audit: []event.Audit{unit.Audit}, Events: []event.Envelope{unit.Event}}
	if unit.Next != nil {
		if string(unit.Selection.Definition.ID) != unit.Next.DefaultCodingPipelineID ||
			unit.Selection.RepositoryResourceID != unit.Next.DefaultRepositoryResourceID ||
			unit.Next.DefaultAgentServiceID != "" && unit.Next.DefaultAgentServiceID != unit.Selection.Policy.ProducerServiceID {
			return api.CodingDefaultsResult{}, fault.New(fault.VersionConflict, "coding defaults observation changed")
		}
		if err := unit.Selection.Guard(&change); err != nil {
			return api.CodingDefaultsResult{}, err
		}
	}
	if err := change.ReplaceCodingDefaults(unit.Scope.ProjectID, unit.ExpectedVersion, unit.Next); err != nil {
		return api.CodingDefaultsResult{}, err
	}
	result, err := a.executor.Execute(ctx, unit.Scope, change)
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	if replay, ok, err := decodeReceiptResult[api.CodingDefaultsResult](result); ok {
		return replay, err
	}
	return api.CodingDefaultsResult{ProjectID: string(unit.Scope.ProjectID), CodingDefaultsVersion: unit.ExpectedVersion + 1,
		CodingDefaults: (*api.CodingDefaults)(unit.Next)}, nil
}
