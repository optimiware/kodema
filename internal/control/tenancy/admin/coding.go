package tenancyadmin

import (
	"context"
	"encoding/json"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// ProjectStore is implemented by the identity adapter. Rename and defaults
// deliberately use different scopes, grants, versions and commit methods.
type ProjectStore interface {
	ProjectUpdatePort
	CodingDefaultsPort
}

type CodingDefaultsPort interface {
	selection.Reader
	CommitCodingDefaults(context.Context, CodingDefaultsUnit) (store.UnitResult, error)
}

type CodingDefaultsCommand struct {
	Actor           authorize.Principal
	Scope           tenancy.Scope
	ExpectedVersion uint64
	Next            *tenancy.CodingDefaults // nil clears, non-nil replaces every field
	CallerKey       string
	Content         receipt.Content
}

type CodingDefaultsUnit struct {
	Scope           tenancy.Scope
	ExpectedVersion uint64
	Next            *tenancy.CodingDefaults
	Authority       []store.Lock
	Selection       selection.Result
	Receipt         receipt.Record
	Audit           event.Audit
	Event           event.Envelope
}

func (s *Service) defaultsAuthority(ctx context.Context, actor authorize.Principal, scope tenancy.Scope, name authorize.OperationName) ([]store.Lock, error) {
	op, err := authorize.AdmitPrincipalKind(actor, name)
	if err != nil {
		return nil, err
	}
	if !scope.ProjectScoped() || !actor.Scope.Contains(scope) {
		return nil, fault.New(fault.NotFound, "project not found")
	}
	if !op.Requires.Allows(actor) {
		return nil, fault.New(fault.Forbidden, "coding defaults access denied")
	}
	return s.projectUpdate.CodingAuthority(ctx, actor, authorityReads(op, scope, actor.ID))
}

func (s *Service) observeDefaults(ctx context.Context, actor authorize.Principal, scope tenancy.Scope, name authorize.OperationName) (api.CodingDefaultsResult, []store.Lock, error) {
	locks, err := s.defaultsAuthority(ctx, actor, scope, name)
	if err != nil {
		return api.CodingDefaultsResult{}, nil, err
	}
	p, err := s.projectUpdate.ReadProject(ctx, scope)
	if err != nil {
		return api.CodingDefaultsResult{}, nil, err
	}
	if p.ID != scope.ProjectID || p.TenantID != scope.TenantID {
		return api.CodingDefaultsResult{}, nil, fault.New(fault.NotFound, "project not found")
	}
	return api.CodingDefaultsResult{ProjectID: string(p.ID), CodingDefaultsVersion: p.CodingDefaultsVersion,
		CodingDefaults: (*api.CodingDefaults)(p.CodingDefaults)}, locks, nil
}

func (s *Service) ReadCodingDefaults(ctx context.Context, actor authorize.Principal, scope tenancy.Scope) (api.CodingDefaultsResult, error) {
	result, _, err := s.observeDefaults(ctx, actor, scope, api.OperationCodingDefaultsRead)
	return result, err
}

// ChangeCodingDefaults runs only after the operation's current-authority
// receipt lookup. In particular, clear never revalidates a deleted dependency.
func (s *Service) ChangeCodingDefaults(ctx context.Context, cmd CodingDefaultsCommand) (api.CodingDefaultsResult, error) {
	name := api.OperationCodingDefaultsClear
	if cmd.Next != nil {
		name = api.OperationCodingDefaultsSet
	}
	before, locks, err := s.observeDefaults(ctx, cmd.Actor, cmd.Scope, authorize.OperationName(name))
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	if cmd.ExpectedVersion == 0 || cmd.ExpectedVersion >= coding.MaxRevision {
		return api.CodingDefaultsResult{}, fault.New(fault.InvalidInput, "invalid or exhausted coding defaults version")
	}
	if before.CodingDefaultsVersion != cmd.ExpectedVersion {
		return api.CodingDefaultsResult{}, &api.Error{Code: api.CodeVersionConflict, Message: "project coding defaults changed",
			Details: &api.ContinuityErrorDetails{Reason: "selection_changed"}}
	}
	var observed selection.Result
	if cmd.Next != nil {
		resolver := selection.Resolver{Reader: s.projectUpdate}
		observed, err = resolver.ValidateDefaults(ctx, cmd.Scope, *cmd.Next)
		if err != nil {
			return api.CodingDefaultsResult{}, err
		}
	}
	next := api.CodingDefaultsResult{ProjectID: before.ProjectID, CodingDefaultsVersion: cmd.ExpectedVersion + 1,
		CodingDefaults: (*api.CodingDefaults)(cmd.Next)}
	if err := next.Validate(); err != nil {
		return api.CodingDefaultsResult{}, err
	}
	at := s.clock.Now()
	record, err := s.buildReceipt(cmd.Scope, cmd.Actor.ID, name, cmd.CallerKey, cmd.Content, at, next)
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	audit, err := s.buildAudit(cmd.Scope, cmd.Actor.ID, name, at)
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	detail, err := json.Marshal(map[string]api.CodingDefaultsResult{"before": before, "after": next})
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	audit.Detail = string(detail)
	envelope, err := s.buildConfigEvent(cmd.Scope, next.ProjectID, next.CodingDefaultsVersion, cmd.Actor.ID, at)
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	envelope.Type, envelope.Data = event.TypeCodingDefaultsCleared, record.Result
	if cmd.Next != nil {
		envelope.Type = event.TypeCodingDefaultsSet
	}
	result, err := s.projectUpdate.CommitCodingDefaults(ctx, CodingDefaultsUnit{
		Scope: cmd.Scope, ExpectedVersion: cmd.ExpectedVersion, Next: cmd.Next, Authority: locks,
		Selection: observed, Receipt: record, Audit: audit, Event: envelope,
	})
	if err != nil {
		return api.CodingDefaultsResult{}, err
	}
	if result.Replayed {
		// Another request won between the CMD-01 miss and commit. Both
		// executors return its receipt before taking the fresh-write locks.
		// Recheck only the current write grant, never mutable dependencies.
		if _, err := s.defaultsAuthority(ctx, cmd.Actor, cmd.Scope, authorize.OperationName(name)); err != nil {
			return api.CodingDefaultsResult{}, err
		}
		var replay api.CodingDefaultsResult
		if json.Unmarshal(result.Receipt.Result, &replay) != nil || replay.Validate() != nil || replay.ProjectID != string(cmd.Scope.ProjectID) {
			return api.CodingDefaultsResult{}, fault.New(fault.InternalFailure, "invalid coding defaults receipt")
		}
		return replay, nil
	}
	return next, nil
}
