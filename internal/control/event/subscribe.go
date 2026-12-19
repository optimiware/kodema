package event

import (
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// subscribeOperation is the declared registry operation every event.subscribe
// setup commits against.
const subscribeOperation = authorize.OperationName("event.subscribe")

// SubscribeCommand is one authorized event.subscribe setup invocation. Actor is
// the verified principal supplied by the authentication boundary; Scope is the
// requested subscription scope. The handler applies the authorized scope to the
// setup, so a caller can never subscribe to another scope.
type SubscribeCommand struct {
	Actor identity.Principal `json:"actor"`
	Scope tenancy.Scope      `json:"scope"`
	Setup SubscribeSetup     `json:"setup"`
}

// SubscribeConfig is the complete event.subscribe setup composition. Cursor
// reads the event-table resume point and Validity bounds the grant by the
// principal's current credential.
type SubscribeConfig struct {
	Authorizer authorize.Authorizer
	Authority  authorize.AuthorityReader
	Principals identity.PrincipalReader
	Cursor     CursorPort
	Validity   CredentialValidity
	Clock      Clock
}

// Subscriber orchestrates one authorized subscription setup. It returns a
// validated grant value only; it never opens a broker connection or stores a
// credential.
type Subscriber struct {
	config SubscribeConfig
}

// NewSubscriber validates the composition and returns a subscriber.
func NewSubscriber(config SubscribeConfig) (*Subscriber, error) {
	switch {
	case config.Authorizer == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires an authorizer")
	case config.Authority == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires an authority reader")
	case config.Principals == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires a current-principal reader")
	case config.Cursor == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires a cursor reader")
	case config.Validity == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires a credential-validity reader")
	case config.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "event subscriber requires a clock")
	}
	return &Subscriber{config: config}, nil
}

// Setup authorizes event.subscribe, confirms the current principal and the
// registry's current-authority reads, applies the authorized scope, derives the
// scope-qualified event subjects, reads the event-table resume point, bounds the
// grant by the current credential validity and returns the validated grant. The
// grant carries no credential or token material.
func (subscriber *Subscriber) Setup(ctx context.Context, command SubscribeCommand) (SubscribeGrant, error) {
	operation, err := registryOperation(subscribeOperation)
	if err != nil {
		return SubscribeGrant{}, err
	}
	if err := authorizeGrant(ctx, subscriber.config.Authorizer, command.Actor, operation, command.Scope); err != nil {
		return SubscribeGrant{}, err
	}
	principal, err := confirmCurrentPrincipal(ctx, subscriber.config.Principals, command.Actor, operation, command.Scope)
	if err != nil {
		return SubscribeGrant{}, err
	}
	if command.Setup.Scope != (tenancy.Scope{}) && command.Setup.Scope != command.Scope {
		return SubscribeGrant{}, fault.New(fault.Forbidden, "event subscribe setup names a foreign scope")
	}
	setup := command.Setup
	setup.Scope = command.Scope
	if err := setup.Validate(); err != nil {
		return SubscribeGrant{}, err
	}
	reads := operation.Reads(command.Scope, principal.ID)
	if err := authorize.ConfirmCurrent(ctx, subscriber.config.Authority, reads); err != nil {
		return SubscribeGrant{}, err
	}

	now := subscriber.config.Clock.Now()
	validUntil, err := subscriber.config.Validity.ValidUntil(ctx, principal)
	if err != nil {
		return SubscribeGrant{}, err
	}
	if validUntil.IsZero() || !validUntil.After(now) {
		return SubscribeGrant{}, fault.New(fault.Forbidden, "principal credential has no remaining validity")
	}
	current, err := subscriber.config.Cursor.Cursor(ctx, command.Scope)
	if err != nil {
		return SubscribeGrant{}, err
	}
	if setup.Cursor > current {
		return SubscribeGrant{}, fault.New(fault.InvalidInput, "event subscribe resume cursor is ahead of the committed event table")
	}
	if retained, ok := subscriber.config.Cursor.(CheckpointPort); ok && setup.Cursor != 0 && setup.Cursor != current {
		if err := retained.Checkpoint(ctx, command.Scope, setup.Cursor); err != nil {
			return SubscribeGrant{}, err
		}
	}
	cursor := setup.Cursor
	if cursor == 0 {
		cursor = current
	}
	subject, err := EventSubject(command.Scope)
	if err != nil {
		return SubscribeGrant{}, err
	}
	grant := SubscribeGrant{
		Subjects:  []string{subject},
		Cursor:    cursor,
		ExpiresAt: validUntil,
	}
	if err := grant.Validate(); err != nil {
		return SubscribeGrant{}, fault.Wrap(fault.InternalFailure, "built event subscribe grant is invalid", err)
	}
	if err := grant.ValidateFor(command.Scope); err != nil {
		return SubscribeGrant{}, fault.Wrap(fault.InternalFailure, "built event subscribe grant names a foreign scope", err)
	}
	return grant, nil
}
