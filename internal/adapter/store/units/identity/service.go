package identity

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// Compile-time pins: service administration and the service read seam are
// implemented by one adapter.
var (
	_ service.AdminPort     = (*Adapter)(nil)
	_ service.ServiceReader = (*Adapter)(nil)
)

// Create commits one service row with no credential pair. Credential issuance
// stays token.MutationUnit.
func (a *Adapter) Create(ctx context.Context, unit service.CreateUnit) (service.CreateResult, error) {
	if err := unit.Validate(); err != nil {
		return service.CreateResult{}, err
	}
	roles, err := encodeRoles(unit.Service.Roles)
	if err != nil {
		return service.CreateResult{}, err
	}
	capabilities, err := encodeCapabilities(unit.Service.Capabilities)
	if err != nil {
		return service.CreateResult{}, err
	}
	locks, err := a.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return service.CreateResult{}, err
	}
	commit := store.Unit{
		Locks: locks,
		Writes: []store.Write{{
			Table:  "services",
			ID:     string(unit.Service.ID),
			Insert: true,
			Values: map[string]any{
				"name":             string(unit.Service.ID),
				"state":            string(unit.Service.State),
				"roles":            roles,
				"capabilities":     capabilities,
				"token_nonce":      nil,
				"token_expires_at": nil,
				"version":          int64(unit.Service.Version),
				"created_at":       unit.At,
			},
		}},
		Receipt: &unit.Receipt,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	}
	result, err := a.executor.Execute(ctx, unit.Owner, commit)
	if err != nil {
		return service.CreateResult{}, a.mapServiceCreateConflict(ctx, err, unit.Owner, unit.Service.ID)
	}
	if replayed, ok, err := decodeReceiptResult[service.CreateResult](result); ok {
		if err != nil {
			return service.CreateResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return service.CreateResult{ServiceID: unit.Service.ID, Version: unit.Service.Version}, nil
}

// mapServiceCreateConflict turns an opaque unique-constraint violation from a
// services insert (such as services_pkey or an already-existing primary key)
// into a clear 409 conflict naming the duplicate service ID (and owning scope
// when visible in the caller's tenant). Non-unique conflicts such as authority
// lock mismatches pass through unchanged.
func (a *Adapter) mapServiceCreateConflict(
	ctx context.Context,
	err error,
	owner tenancy.Scope,
	serviceID service.ServiceID,
) error {
	if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		return err
	}
	message, _ := fault.MessageOf(err)
	if !strings.Contains(message, "services_pkey") &&
		!strings.Contains(message, "services_scope_name") &&
		!strings.Contains(message, "services_tenant_id") &&
		!strings.Contains(message, "unique constraint violated") &&
		!strings.Contains(message, "an inserted row already exists") {
		return err
	}
	if _, readErr := a.executor.Read(ctx, owner, "services", string(serviceID)); readErr == nil {
		if owner.TenantScoped() {
			return fault.Wrap(
				fault.VersionConflict,
				fmt.Sprintf("service %q already exists in this tenant", serviceID),
				err,
			)
		}
		return fault.Wrap(
			fault.VersionConflict,
			fmt.Sprintf("service %q already exists in project %q", serviceID, owner.ProjectID),
			err,
		)
	}
	if !owner.TenantScoped() {
		if _, readErr := a.executor.Read(ctx, tenancy.Scope{TenantID: owner.TenantID}, "services", string(serviceID)); readErr == nil {
			return fault.Wrap(
				fault.VersionConflict,
				fmt.Sprintf("service %q already exists as a tenant-scoped service", serviceID),
				err,
			)
		}
	}
	return fault.Wrap(
		fault.VersionConflict,
		fmt.Sprintf("service %q already exists (service IDs are globally unique; choose a different service ID)", serviceID),
		err,
	)
}

// Update replaces one service's roles under its expected version and expected
// enablement. It never changes enablement or the credential pair.
func (a *Adapter) Update(ctx context.Context, unit service.UpdateUnit) (service.UpdateResult, error) {
	if err := unit.Validate(); err != nil {
		return service.UpdateResult{}, err
	}
	roles, err := encodeRoles(unit.Service.Roles)
	if err != nil {
		return service.UpdateResult{}, err
	}
	capabilities, err := encodeCapabilities(unit.Service.Capabilities)
	if err != nil {
		return service.UpdateResult{}, err
	}
	locks, err := a.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return service.UpdateResult{}, err
	}
	locks = append(locks, store.Lock{
		Table:         "services",
		IDs:           []string{string(unit.ServiceID)},
		ExpectVersion: unit.ExpectedVersion,
		Expect:        map[string]any{"state": string(unit.ExpectedState)},
	})
	commit := store.Unit{
		Locks: locks,
		Writes: []store.Write{{
			Table:         "services",
			ID:            string(unit.ServiceID),
			ExpectVersion: unit.ExpectedVersion,
			Expect:        map[string]any{"state": string(unit.ExpectedState)},
			Values: map[string]any{
				"roles":        roles,
				"capabilities": capabilities,
			},
		}},
		Receipt: &unit.Receipt,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	}
	result, err := a.executor.Execute(ctx, unit.Owner, commit)
	if err != nil {
		return service.UpdateResult{}, err
	}
	if replayed, ok, err := decodeReceiptResult[service.UpdateResult](result); ok {
		if err != nil {
			return service.UpdateResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return service.UpdateResult{Version: unit.Service.Version}, nil
}

// SetStatus commits one enablement change. A disablement carries the mandatory
// RevokeAll obligation and clears the service's one current nonce/expiry pair
// in the same commit, guarded by the expected service version.
func (a *Adapter) SetStatus(ctx context.Context, unit service.StatusUnit) (service.StatusResult, error) {
	if err := unit.Validate(); err != nil {
		return service.StatusResult{}, err
	}
	current, err := a.executor.Read(ctx, unit.Owner, "services", string(unit.ServiceID))
	if err != nil {
		return service.StatusResult{}, err
	}
	nonce, err := rowBytes(current, "token_nonce")
	if err != nil {
		return service.StatusResult{}, err
	}
	revoked := 0
	values := map[string]any{"state": string(unit.State)}
	if unit.State == service.StateDisabled {
		if len(nonce) > 0 {
			revoked = 1
		}
		values["token_nonce"] = nil
		values["token_expires_at"] = nil
	}
	locks, err := a.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return service.StatusResult{}, err
	}
	locks = append(locks, store.Lock{
		Table:         "services",
		IDs:           []string{string(unit.ServiceID)},
		ExpectVersion: unit.ExpectedVersion,
	})
	commit := store.Unit{
		Locks: locks,
		Writes: []store.Write{{
			Table:         "services",
			ID:            string(unit.ServiceID),
			ExpectVersion: unit.ExpectedVersion,
			Values:        values,
		}},
		Receipt: &unit.Receipt,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	}
	result, err := a.executor.Execute(ctx, unit.Owner, commit)
	if err != nil {
		return service.StatusResult{}, err
	}
	if replayed, ok, err := decodeReceiptResult[service.StatusResult](result); ok {
		if err != nil {
			return service.StatusResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return service.StatusResult{
		State:              unit.State,
		Version:            unit.ExpectedVersion + 1,
		RevokedCredentials: revoked,
	}, nil
}

// ReadService returns one service account's current committed state, roles,
// scope, version and credential metadata.
func (a *Adapter) ReadService(ctx context.Context, request service.ServiceReadRequest) (service.Service, error) {
	if err := request.Scope.Validate(); err != nil {
		return service.Service{}, err
	}
	if _, err := service.ParseServiceID(string(request.ServiceID)); err != nil {
		return service.Service{}, err
	}
	row, err := a.executor.Read(ctx, request.Scope, "services", string(request.ServiceID))
	if err != nil {
		return service.Service{}, err
	}
	return decodeService(row)
}

// decodeService rebuilds one service value from its committed row.
func decodeService(row store.Row) (service.Service, error) {
	scope, err := decodeScope(row)
	if err != nil {
		return service.Service{}, err
	}
	identity, err := rowString(row, "id")
	if err != nil {
		return service.Service{}, err
	}
	state, err := rowString(row, "state")
	if err != nil {
		return service.Service{}, err
	}
	roles, err := decodeRolesFromRow(row)
	if err != nil {
		return service.Service{}, err
	}
	capabilities, err := decodeCapabilitiesFromRow(row)
	if err != nil {
		return service.Service{}, err
	}
	version, err := rowUint(row, "version")
	if err != nil {
		return service.Service{}, err
	}
	nonce, err := rowBytes(row, "token_nonce")
	if err != nil {
		return service.Service{}, err
	}
	expiry, err := rowNullableTime(row, "token_expires_at")
	if err != nil {
		return service.Service{}, err
	}
	return service.Service{
		ID:           service.ServiceID(identity),
		Scope:        scope,
		State:        service.State(state),
		Roles:        roles,
		Capabilities: capabilities,
		Version:      version,
		TokenNonce:   nonce,
		TokenExpiry:  expiry,
	}, nil
}

func encodeCapabilities(caps []service.Capability) ([]byte, error) {
	if len(caps) == 0 {
		return []byte("[]"), nil
	}
	raw := make([]string, len(caps))
	for i, c := range caps {
		raw[i] = string(c)
	}
	return encodeJSON(raw)
}

func decodeCapabilitiesFromRow(row store.Row) ([]service.Capability, error) {
	raw, err := rowBytes(row, "capabilities")
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var names []string
	if err := json.Unmarshal(raw, &names); err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "service capabilities JSON is corrupt", err)
	}
	if len(names) == 0 {
		return nil, nil
	}
	caps := make([]service.Capability, 0, len(names))
	for _, n := range names {
		caps = append(caps, service.Capability(n))
	}
	return caps, nil
}
