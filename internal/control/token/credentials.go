// Registry-aware service credential operations.
//
// service.credential.issue, service.credential.rotate and
// service.credential.revoke are public registry operations, not raw Manager
// calls. CredentialAdmin authorizes the human caller against the declared
// matrix (Admin for rotate, revoke and tenant-scoped issue; Admin or Engineer
// for project-scoped issue), re-reads the current principal and the target
// service/credential state, builds the receipt, audit, event and
// authority-read intent, and delegates the atomic nonce/expiry mutation to the
// existing token.Manager. The Manager keeps the TTL, nonce, derivation,
// delivery and replay rules unchanged.
//
// Authorization, current-principal confirmation and the disabled-service
// refusal run before any mutation port call. The durable receipt is then
// consulted before the credential-presence preflight, so an equal-content retry
// after a lost response replays the original secret-free result instead of
// failing on the credential its own commit installed.
//
// The freshly derived token is returned only by the issuing response. Receipts,
// audit rows, events and errors never carry a stored secret: the durable receipt
// body is the secret-free result, and a replayed mutation returns no token.
package token

import (
	"context"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// IDSource allocates the durable audit, receipt and event identities a
// credential commit unit carries.
type IDSource interface {
	NewEventID() (id.EventID, error)
	NewReceiptID() (id.ReceiptID, error)
}

// CredentialManager is the existing credential mutation path. The Manager
// implements it; a test can substitute a recording fake.
type CredentialManager interface {
	Issue(context.Context, IssueRequest) (IssueResult, error)
	Rotate(context.Context, IssueRequest) (IssueResult, error)
	Revoke(context.Context, RevokeRequest) (RevokeResult, error)
}

// CredentialAdminConfig binds every registry-aware credential dependency.
type CredentialAdminConfig struct {
	Authorizer  authorize.Authorizer
	Authority   authorize.AuthorityReader
	Principals  identity.PrincipalReader
	Services    service.ServiceReader
	Credentials CredentialReader
	Manager     CredentialManager
	Receipts    ReceiptLookup
	Clock       Clock
	IDs         IDSource
}

// CredentialAdmin authorizes and builds the receipt/audit/event/authority-read
// intent for service credential operations before delegating the atomic
// mutation. It holds no cached authority or mutable state.
type CredentialAdmin struct {
	config CredentialAdminConfig
}

// NewCredentialAdmin validates the injected boundaries.
func NewCredentialAdmin(config CredentialAdminConfig) (*CredentialAdmin, error) {
	switch {
	case config.Authorizer == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires an authorizer")
	case config.Authority == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires an authority reader")
	case config.Principals == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a principal reader")
	case config.Services == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a service reader")
	case config.Credentials == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a credential reader")
	case config.Manager == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a credential manager")
	case config.Receipts == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a receipt lookup")
	case config.Clock == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires a clock")
	case config.IDs == nil:
		return nil, fault.New(fault.InternalFailure, "credential administration requires an identity source")
	}
	return &CredentialAdmin{config: config}, nil
}

// The declared registry names used by this capability.
const (
	operationCredentialIssue  authorize.OperationName = "service.credential.issue"
	operationCredentialRotate authorize.OperationName = "service.credential.rotate"
	operationCredentialRevoke authorize.OperationName = "service.credential.revoke"
)

// ServiceCredentialCommand asks to issue or rotate one service credential.
type ServiceCredentialCommand struct {
	Actor           authorize.Principal `json:"actor"`
	Scope           tenancy.Scope       `json:"scope"`
	ServiceID       service.ServiceID   `json:"service_id"`
	TTL             time.Duration       `json:"ttl"`
	ExpectedVersion uint64              `json:"expected_version"`
	CallerKey       string              `json:"caller_key"`
	Content         receipt.Content     `json:"content"`
}

// ServiceCredentialRevokeCommand asks to revoke one service credential.
type ServiceCredentialRevokeCommand struct {
	Actor           authorize.Principal `json:"actor"`
	Scope           tenancy.Scope       `json:"scope"`
	ServiceID       service.ServiceID   `json:"service_id"`
	ExpectedVersion uint64              `json:"expected_version"`
	CallerKey       string              `json:"caller_key"`
	Content         receipt.Content     `json:"content"`
}

// Issue commits a first service credential pair and returns the fresh token.
func (admin *CredentialAdmin) Issue(ctx context.Context, command ServiceCredentialCommand) (IssueResult, error) {
	return admin.mutate(ctx, command, MutationIssue)
}

// Rotate replaces the current service credential pair and returns the fresh
// token. An absent pair is refused rather than silently issued.
func (admin *CredentialAdmin) Rotate(ctx context.Context, command ServiceCredentialCommand) (IssueResult, error) {
	return admin.mutate(ctx, command, MutationRotate)
}

func (admin *CredentialAdmin) mutate(ctx context.Context, command ServiceCredentialCommand, kind MutationKind) (IssueResult, error) {
	name := operationCredentialIssue
	if kind == MutationRotate {
		name = operationCredentialRotate
	}
	op, err := authorize.CheckCurrentGrant(ctx, admin.config.Authorizer, admin.config.Principals, command.Actor, name, command.Scope)
	if err != nil {
		return IssueResult{}, err
	}
	if command.ExpectedVersion == 0 {
		return IssueResult{}, fault.New(fault.InvalidInput, "credential command expected version is zero")
	}
	at := admin.config.Clock.Now()
	if at.IsZero() {
		return IssueResult{}, fault.New(fault.InvalidInput, "credential administration clock returned zero time")
	}
	if err := admin.readEnabledService(ctx, command.Scope, command.ServiceID); err != nil {
		return IssueResult{}, err
	}
	// A lost-response retry must reach the durable receipt before the
	// credential-presence preflight: the original attempt already installed (or
	// cleared) the pair, so refusing on the now-current state would hide the
	// committed result. The Manager performs the receipt-first replay decision;
	// this lookup only tells the preflight to stand aside. A changed-content
	// retry is refused by the Manager with changed_idempotency_content.
	replayed, err := admin.receiptExists(ctx, command.Scope, command.Actor.ID, string(name), command.CallerKey)
	if err != nil {
		return IssueResult{}, err
	}
	if !replayed {
		fact, err := admin.readFact(ctx, command.Scope, command.ServiceID)
		if err != nil {
			return IssueResult{}, err
		}
		switch kind {
		case MutationIssue:
			if fact.Credential.State(at) == StateCurrent {
				return IssueResult{}, fault.New(fault.InvalidInput, "service already has a current credential; rotate it instead")
			}
		case MutationRotate:
			if !fact.Credential.Present() {
				return IssueResult{}, fault.New(fault.Unauthenticated, "no current service credential to rotate")
			}
		}
	}
	reads := credentialAuthorityReads(op, command.Scope, command.Actor.ID, command.ServiceID)
	if err := authorize.ConfirmCurrent(ctx, admin.config.Authority, reads); err != nil {
		return IssueResult{}, err
	}
	result := IssueResult{State: StateCurrent, Version: command.ExpectedVersion + 1}
	record, audit, err := event.CommandRecords(admin.config.IDs, command.Scope, command.Actor.ID, string(name), command.CallerKey, command.Content, at, result)
	if err != nil {
		return IssueResult{}, err
	}
	envelope, err := event.ShellEvent(admin.config.IDs, event.TypeServiceChanged, command.Scope, string(command.ServiceID), result.Version, command.Actor.ID, at)
	if err != nil {
		return IssueResult{}, err
	}
	request := IssueRequest{
		Scope:           command.Scope,
		PrincipalID:     id.PrincipalID(command.ServiceID),
		ServiceID:       command.ServiceID,
		TTL:             command.TTL,
		ExpectedVersion: command.ExpectedVersion,
		Receipt:         record,
		Audit:           []event.Audit{audit},
		Events:          []event.Envelope{envelope},
		Authority:       reads,
	}
	if kind == MutationRotate {
		return admin.config.Manager.Rotate(ctx, request)
	}
	return admin.config.Manager.Issue(ctx, request)
}

// Revoke clears the current service credential pair and invalidates live
// consumers through the Manager's existing commit-then-invalidate path. It never
// returns a token.
func (admin *CredentialAdmin) Revoke(ctx context.Context, command ServiceCredentialRevokeCommand) (RevokeResult, error) {
	op, err := authorize.CheckCurrentGrant(ctx, admin.config.Authorizer, admin.config.Principals, command.Actor, operationCredentialRevoke, command.Scope)
	if err != nil {
		return RevokeResult{}, err
	}
	if command.ExpectedVersion == 0 {
		return RevokeResult{}, fault.New(fault.InvalidInput, "credential revocation expected version is zero")
	}
	at := admin.config.Clock.Now()
	if at.IsZero() {
		return RevokeResult{}, fault.New(fault.InvalidInput, "credential administration clock returned zero time")
	}
	if err := admin.readEnabledService(ctx, command.Scope, command.ServiceID); err != nil {
		return RevokeResult{}, err
	}
	if _, err := admin.readFact(ctx, command.Scope, command.ServiceID); err != nil {
		return RevokeResult{}, err
	}
	reads := credentialAuthorityReads(op, command.Scope, command.Actor.ID, command.ServiceID)
	if err := authorize.ConfirmCurrent(ctx, admin.config.Authority, reads); err != nil {
		return RevokeResult{}, err
	}
	result := RevokeResult{Mutation: MutationResult{State: StateAbsent, Version: command.ExpectedVersion + 1}}
	record, audit, err := event.CommandRecords(admin.config.IDs, command.Scope, command.Actor.ID, string(operationCredentialRevoke), command.CallerKey, command.Content, at, result)
	if err != nil {
		return RevokeResult{}, err
	}
	envelope, err := event.ShellEvent(admin.config.IDs, event.TypeServiceChanged, command.Scope, string(command.ServiceID), result.Mutation.Version, command.Actor.ID, at)
	if err != nil {
		return RevokeResult{}, err
	}
	return admin.config.Manager.Revoke(ctx, RevokeRequest{
		Scope:           command.Scope,
		PrincipalID:     id.PrincipalID(command.ServiceID),
		ServiceID:       command.ServiceID,
		ExpectedVersion: command.ExpectedVersion,
		Reason:          InvalidationRevoked,
		Receipt:         record,
		Audit:           []event.Audit{audit},
		Events:          []event.Envelope{envelope},
		Authority:       reads,
	})
}

func credentialAuthorityReads(op authorize.Operation, scope tenancy.Scope, principal id.PrincipalID, serviceID service.ServiceID) []authorize.AuthorityRead {
	reads := op.Reads(scope, principal)
	for i := range reads {
		if reads[i].Check == authorize.CheckServiceEnabled {
			reads[i].TargetID = string(serviceID)
		}
	}
	return reads
}

func credentialReceiptKey(scope tenancy.Scope, principal id.PrincipalID, operation string, callerKey string) receipt.Key {
	return receipt.Key{
		TenantID:    scope.TenantID,
		ProjectID:   scope.ProjectID,
		PrincipalID: principal,
		Operation:   operation,
		CallerKey:   callerKey,
	}
}

// receiptExists reports whether the operation already committed a receipt for
// this caller key. It does not decode or trust the result; the Manager performs
// the content comparison and replay decision.
func (admin *CredentialAdmin) receiptExists(ctx context.Context, scope tenancy.Scope, principal id.PrincipalID, operation string, callerKey string) (bool, error) {
	if admin.config.Receipts == nil || callerKey == "" {
		return false, nil
	}
	key := credentialReceiptKey(scope, principal, operation, callerKey)
	if err := key.Validate(); err != nil {
		return false, err
	}
	_, found, err := admin.config.Receipts.Lookup(ctx, key)
	if err != nil {
		return false, publicFault("credential receipt is unavailable", err, fault.DependencyUnavailable)
	}
	return found, nil
}

// readEnabledService reads the target service and refuses a missing, foreign or
// disabled service before any mutation. The fact is current evidence, never
// durable permission.
func (admin *CredentialAdmin) readEnabledService(ctx context.Context, scope tenancy.Scope, serviceID service.ServiceID) error {
	if _, err := service.ParseServiceID(string(serviceID)); err != nil {
		return err
	}
	current, err := admin.config.Services.ReadService(ctx, service.ServiceReadRequest{Scope: scope, ServiceID: serviceID})
	if err != nil {
		return err
	}
	if err := current.Validate(); err != nil {
		return publicFault("current service is invalid", err, fault.InvalidInput)
	}
	if current.ID != serviceID || current.Scope != scope {
		return fault.New(fault.Forbidden, "service is outside the command scope")
	}
	if current.State != service.StateEnabled {
		return fault.New(fault.Forbidden, "service is disabled")
	}
	return nil
}

// readFact reads the target service's current credential fact. The fact never
// carries token plaintext.
func (admin *CredentialAdmin) readFact(ctx context.Context, scope tenancy.Scope, serviceID service.ServiceID) (CredentialFact, error) {
	request := CredentialRequest{
		Scope:       scope,
		PrincipalID: id.PrincipalID(serviceID),
		ServiceID:   serviceID,
	}
	if err := request.Validate(); err != nil {
		return CredentialFact{}, err
	}
	fact, err := admin.config.Credentials.ReadCredential(ctx, request)
	if err != nil {
		return CredentialFact{}, publicFault("credential state is unavailable", err, fault.DependencyUnavailable)
	}
	if fact.Scope != scope || fact.PrincipalID != request.PrincipalID || fact.ServiceID != serviceID || fact.ExecutionID != "" {
		return CredentialFact{}, fault.New(fault.Unauthenticated, "credential fact is for another service")
	}
	if !fact.Enabled {
		return CredentialFact{}, fault.New(fault.Forbidden, "service credential is disabled")
	}
	return fact, nil
}
