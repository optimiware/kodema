// Service-account administration operations.
//
// Admin builds one complete commit unit per declared registry operation:
// service.create, service.update, service.enable and service.disable. Each
// command authorizes against the single operation matrix, re-reads the current
// principal (enablement, scope, role and the execution exclusion), validates
// the project scope, carries the registry authority reads, and applies exactly
// one AdminPort commit. The unit carries the receipt, audit and event intent so
// the adapter commits the service row and its evidence in one transaction.
//
// A disablement carries the mandatory RevokeAll obligation, which clears the
// service's one current nonce/expiry pair in that same transaction. Established
// connections are invalidated only after the commit succeeded; an unacknowledged
// invalidation is retryable intent, never evidence that it ran or did not run.
// An enablement carries no credential and can never resurrect a revoked one.
// Update replaces roles only: it has no enablement input and the built unit
// never carries a credential pair.
package service

import (
	"context"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Clock is the injected authoritative time source for administration commits.
// Every receipt, audit row, event and unit timestamp comes from it.
type Clock interface {
	Now() time.Time
}

// IDSource allocates the durable audit, receipt and event identities a commit
// unit carries. Identity generation is injected so production uses secure
// randomness while a test can use a deterministic sequence.
type IDSource interface {
	NewEventID() (id.EventID, error)
	NewReceiptID() (id.ReceiptID, error)
}

// ServiceInvalidation names one disabled service whose established connections
// must stop being authorized. It carries no credential material and no durable
// permission: it is a post-commit effect for one committed disablement.
type ServiceInvalidation struct {
	Scope     tenancy.Scope
	ServiceID ServiceID
	At        time.Time
}

// Invalidator delivers one committed disablement to live consumers. It runs
// after the disable commit and is retried on failure; an unacknowledged
// invalidation is never treated as executed or as not executed.
type Invalidator interface {
	InvalidateService(context.Context, ServiceInvalidation) error
}

// AdminConfig binds every service-administration dependency. A missing port is
// a construction failure rather than a partially wired service.
type AdminConfig struct {
	Authorizer    authorize.Authorizer
	Authority     authorize.AuthorityReader
	Principals    identity.PrincipalReader
	Services      ServiceReader
	Port          AdminPort
	Invalidations Invalidator
	Clock         Clock
	IDs           IDSource
}

// Admin builds the complete atomic commit units for service administration. It
// holds no cached authority and no mutable state, so concurrent commands re-read
// current state independently and exactly one versioned commit wins.
type Admin struct {
	config AdminConfig
}

// NewAdmin validates the injected boundaries and returns the administration
// service.
func NewAdmin(config AdminConfig) (*Admin, error) {
	switch {
	case config.Authorizer == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires an authorizer")
	case config.Authority == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires an authority reader")
	case config.Principals == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires a principal reader")
	case config.Services == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires a service reader")
	case config.Port == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires an admin port")
	case config.Invalidations == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires an invalidation port")
	case config.Clock == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires a clock")
	case config.IDs == nil:
		return nil, fault.New(fault.InternalFailure, "service administration requires an identity source")
	}
	return &Admin{config: config}, nil
}

// The declared registry names used by this capability. They are looked up
// rather than duplicated so the grant, checks and receipt policy always come
// from the single operation matrix.
const (
	operationServiceCreate  authorize.OperationName = "service.create"
	operationServiceUpdate  authorize.OperationName = "service.update"
	operationServiceEnable  authorize.OperationName = "service.enable"
	operationServiceDisable authorize.OperationName = "service.disable"
)

// CreateCommand asks to create one service account in the actor's project.
type CreateCommand struct {
	Actor        authorize.Principal `json:"actor"`
	ID           ServiceID           `json:"id"`
	Scope        tenancy.Scope       `json:"scope"`
	State        State               `json:"state"`
	Roles        []tenancy.Role      `json:"roles,omitempty"`
	Capabilities []Capability        `json:"capabilities,omitempty"`
	CallerKey    string              `json:"caller_key"`
	Content      receipt.Content     `json:"content"`
}

// UpdateCommand asks to replace one service account's complete role set at an
// expected version. It deliberately has no enablement or credential input:
// enablement is StatusCommand's job and credentials are token.MutationUnit's.
type UpdateCommand struct {
	Actor           authorize.Principal `json:"actor"`
	Scope           tenancy.Scope       `json:"scope"`
	ServiceID       ServiceID           `json:"service_id"`
	ExpectedVersion uint64              `json:"expected_version"`
	Roles           []tenancy.Role      `json:"roles"`
	Capabilities    []Capability        `json:"capabilities,omitempty"`
	CallerKey       string              `json:"caller_key"`
	Content         receipt.Content     `json:"content"`
}

// StatusCommand asks to enable or disable one service account at an expected
// version.
type StatusCommand struct {
	Actor           authorize.Principal `json:"actor"`
	Scope           tenancy.Scope       `json:"scope"`
	ServiceID       ServiceID           `json:"service_id"`
	ExpectedVersion uint64              `json:"expected_version"`
	CallerKey       string              `json:"caller_key"`
	Content         receipt.Content     `json:"content"`
}

// readTarget reads one service's current committed state and confirms it is the
// command's target in the command scope. The fact is current evidence for this
// command, never durable permission.
func (admin *Admin) readTarget(ctx context.Context, scope tenancy.Scope, serviceID ServiceID) (Service, error) {
	if _, err := ParseServiceID(string(serviceID)); err != nil {
		return Service{}, err
	}
	current, err := admin.config.Services.ReadService(ctx, ServiceReadRequest{Scope: scope, ServiceID: serviceID})
	if err != nil {
		return Service{}, err
	}
	if err := current.Validate(); err != nil {
		return Service{}, fault.Wrap(fault.InvalidInput, "current service is invalid", err)
	}
	if current.ID != serviceID || current.Scope != scope {
		return Service{}, fault.New(fault.Forbidden, "service is outside the command scope")
	}
	return current, nil
}

// Create commits one new service account together with its receipt, audit and
// event intent. The created service starts at version 1 with no credential.
func (admin *Admin) Create(ctx context.Context, command CreateCommand) (CreateResult, error) {
	op, err := authorize.CheckCurrentGrant(ctx, admin.config.Authorizer, admin.config.Principals, command.Actor, operationServiceCreate, command.Scope)
	if err != nil {
		return CreateResult{}, err
	}
	created, err := NewService(CreateRequest{
		ID:           command.ID,
		Scope:        command.Scope,
		State:        command.State,
		Roles:        command.Roles,
		Capabilities: command.Capabilities,
	})
	if err != nil {
		return CreateResult{}, err
	}
	reads := op.Reads(command.Scope, command.Actor.ID)
	if err := authorize.ConfirmCurrent(ctx, admin.config.Authority, reads); err != nil {
		return CreateResult{}, err
	}
	at := admin.config.Clock.Now()
	if at.IsZero() {
		return CreateResult{}, fault.New(fault.InvalidInput, "service administration clock returned zero time")
	}
	result := CreateResult{ServiceID: created.ID, Version: created.Version}
	record, audit, err := event.CommandRecords(admin.config.IDs, command.Scope, command.Actor.ID, string(operationServiceCreate), command.CallerKey, command.Content, at, result)
	if err != nil {
		return CreateResult{}, err
	}
	envelope, err := event.ShellEvent(admin.config.IDs, event.TypeServiceChanged, command.Scope, string(created.ID), created.Version, command.Actor.ID, at)
	if err != nil {
		return CreateResult{}, err
	}
	unit := CreateUnit{
		Owner:      command.Scope,
		Service:    created,
		Actor:      command.Actor.ID,
		At:         at,
		Receipt:    record,
		Audit:      []event.Audit{audit},
		Events:     []event.Envelope{envelope},
		Authority:  reads,
		PostCommit: []event.PostCommitEffect{event.PublishEffect()},
	}
	if err := unit.Validate(); err != nil {
		return CreateResult{}, err
	}
	return admin.config.Port.Create(ctx, unit)
}

// Update commits one complete role replacement at the expected version. The
// next value keeps the current enablement and never carries a credential pair.
func (admin *Admin) Update(ctx context.Context, command UpdateCommand) (UpdateResult, error) {
	op, err := authorize.CheckCurrentGrant(ctx, admin.config.Authorizer, admin.config.Principals, command.Actor, operationServiceUpdate, command.Scope)
	if err != nil {
		return UpdateResult{}, err
	}
	if command.ExpectedVersion == 0 {
		return UpdateResult{}, fault.New(fault.InvalidInput, "service update expected version is zero")
	}
	if command.Roles == nil {
		return UpdateResult{}, fault.New(fault.InvalidInput, "service update requires the complete role set")
	}
	current, err := admin.readTarget(ctx, command.Scope, command.ServiceID)
	if err != nil {
		return UpdateResult{}, err
	}
	caps := current.Capabilities
	if command.Capabilities != nil {
		caps = normalizeCapabilities(command.Capabilities)
	}
	next := Service{
		ID:           command.ServiceID,
		Scope:        command.Scope,
		State:        current.State,
		Roles:        copyRoles(command.Roles),
		Capabilities: caps,
		Version:      command.ExpectedVersion + 1,
	}
	if err := next.Validate(); err != nil {
		return UpdateResult{}, err
	}
	reads := op.Reads(command.Scope, command.Actor.ID)
	if err := authorize.ConfirmCurrent(ctx, admin.config.Authority, reads); err != nil {
		return UpdateResult{}, err
	}
	at := admin.config.Clock.Now()
	if at.IsZero() {
		return UpdateResult{}, fault.New(fault.InvalidInput, "service administration clock returned zero time")
	}
	result := UpdateResult{Version: next.Version}
	record, audit, err := event.CommandRecords(admin.config.IDs, command.Scope, command.Actor.ID, string(operationServiceUpdate), command.CallerKey, command.Content, at, result)
	if err != nil {
		return UpdateResult{}, err
	}
	envelope, err := event.ShellEvent(admin.config.IDs, event.TypeServiceChanged, command.Scope, string(command.ServiceID), next.Version, command.Actor.ID, at)
	if err != nil {
		return UpdateResult{}, err
	}
	unit := UpdateUnit{
		Owner:           command.Scope,
		ServiceID:       command.ServiceID,
		ExpectedVersion: command.ExpectedVersion,
		ExpectedState:   current.State,
		Service:         next,
		Actor:           command.Actor.ID,
		At:              at,
		Receipt:         record,
		Audit:           []event.Audit{audit},
		Events:          []event.Envelope{envelope},
		Authority:       reads,
		PostCommit:      []event.PostCommitEffect{event.PublishEffect()},
	}
	if err := unit.Validate(); err != nil {
		return UpdateResult{}, err
	}
	return admin.config.Port.Update(ctx, unit)
}

// Enable marks the service enabled. It never carries a credential and cannot
// resurrect a revoked one.
func (admin *Admin) Enable(ctx context.Context, command StatusCommand) (StatusResult, error) {
	return admin.setStatus(ctx, command, operationServiceEnable, StateEnabled)
}

// Disable marks the service disabled with the mandatory RevokeAll obligation,
// then invalidates established connections after the commit.
func (admin *Admin) Disable(ctx context.Context, command StatusCommand) (StatusResult, error) {
	return admin.setStatus(ctx, command, operationServiceDisable, StateDisabled)
}

func (admin *Admin) setStatus(
	ctx context.Context,
	command StatusCommand,
	name authorize.OperationName,
	state State,
) (StatusResult, error) {
	op, err := authorize.CheckCurrentGrant(ctx, admin.config.Authorizer, admin.config.Principals, command.Actor, name, command.Scope)
	if err != nil {
		return StatusResult{}, err
	}
	if command.ExpectedVersion == 0 {
		return StatusResult{}, fault.New(fault.InvalidInput, "service status expected version is zero")
	}
	current, err := admin.readTarget(ctx, command.Scope, command.ServiceID)
	if err != nil {
		return StatusResult{}, err
	}
	reads := op.Reads(command.Scope, command.Actor.ID)
	if err := authorize.ConfirmCurrent(ctx, admin.config.Authority, reads); err != nil {
		return StatusResult{}, err
	}
	at := admin.config.Clock.Now()
	if at.IsZero() {
		return StatusResult{}, fault.New(fault.InvalidInput, "service administration clock returned zero time")
	}
	result := StatusResult{State: state, Version: command.ExpectedVersion + 1}
	if state == StateDisabled && serviceHasCredential(current) {
		result.RevokedCredentials = 1
	}
	record, audit, err := event.CommandRecords(admin.config.IDs, command.Scope, command.Actor.ID, string(name), command.CallerKey, command.Content, at, result)
	if err != nil {
		return StatusResult{}, err
	}
	envelope, err := event.ShellEvent(admin.config.IDs, event.TypeServiceChanged, command.Scope, string(command.ServiceID), result.Version, command.Actor.ID, at)
	if err != nil {
		return StatusResult{}, err
	}
	unit := StatusUnit{
		Owner:           command.Scope,
		ServiceID:       command.ServiceID,
		ExpectedVersion: command.ExpectedVersion,
		State:           state,
		Actor:           command.Actor.ID,
		At:              at,
		Receipt:         record,
		Audit:           []event.Audit{audit},
		Events:          []event.Envelope{envelope},
		Authority:       reads,
		PostCommit:      []event.PostCommitEffect{event.PublishEffect()},
	}
	if state == StateDisabled {
		unit.RevokeAll = &RevokeAll{}
	}
	if err := unit.Validate(); err != nil {
		return StatusResult{}, err
	}
	committed, err := admin.config.Port.SetStatus(ctx, unit)
	if err != nil {
		return StatusResult{}, err
	}
	if state == StateDisabled {
		invalidation := ServiceInvalidation{Scope: command.Scope, ServiceID: command.ServiceID, At: at}
		if err := admin.config.Invalidations.InvalidateService(ctx, invalidation); err != nil {
			return committed, fault.Wrap(fault.UncertainExternalEffect, "service invalidation failed", err)
		}
	}
	return committed, nil
}
