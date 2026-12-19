// Secret management: encrypted current-value writes and metadata-only reads.
//
// Every mutation validates and seals before it asks the neutral store executor
// to commit one complete unit. The sealed envelope is the only value the row
// carries; the plaintext exists only in memory for the seal call and never
// enters the receipt result, audit detail, event data or an error message.
//
// A replacement and a delete re-read the current stored row but always commit
// the caller's expected version as the optimistic guard. A retry therefore
// reaches the executor's receipt replay instead of failing on a row that its
// own earlier attempt advanced, while a genuinely stale caller still fails the
// guard with version_conflict.
package secret

import (
	"context"
	"encoding/json"
	"time"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	secretsTable          = "secrets"
	secretWriteOperation  = "secret.write"
	secretDeleteOperation = "secret.delete"
	secretTableVersionCol = "version"
	secretTableCreatedCol = "created_at"
	secretTableUpdatedCol = "updated_at"
	secretTableProjectCol = "project_id"
	secretTableTenantCol  = "tenant_id"
	secretTableNameCol    = "name"
	secretTableIDCol      = "id"
	secretTableKeyRefCol  = "key_ref"
	secretTableKeyVerCol  = "key_version"
	secretTableNonceCol   = "nonce"
	secretTableWrappedCol = "wrapped_key"
	secretTableWrapNonce  = "wrap_nonce"
	secretTableCipherCol  = "ciphertext"
)

// Manager writes, replaces and deletes one current secret value through one
// guarded store commit unit. Reads return Metadata only.
type Manager struct {
	config ManagerConfig
}

// NewManager validates every injected boundary and returns the management
// service. A missing port, an empty installation id or a non-positive key
// version is a construction failure rather than a partially wired manager.
func NewManager(config ManagerConfig) (*Manager, error) {
	switch {
	case config.InstallationID == "":
		return nil, fault.New(fault.InvalidInput, "secret manager requires an installation id")
	case config.KeyVersion < MinKeyVersion:
		return nil, fault.New(fault.InvalidInput, "secret manager requires a positive key version")
	case config.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires a clock")
	case config.IDs == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires an identity source")
	case config.Executor == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires a store executor")
	case config.Scanner == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires a store scanner")
	case config.Cipher == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires an envelope cipher")
	case config.Lookup == nil:
		return nil, fault.New(fault.InvalidInput, "secret manager requires a name lookup")
	}
	return &Manager{config: config}, nil
}

// Put inserts or replaces one current encrypted value and returns its readable
// metadata. The plaintext is sealed before the commit and never serialized.
func (manager *Manager) Put(ctx context.Context, command PutCommand) (Metadata, error) {
	contentHash, err := manager.validatePut(command)
	if err != nil {
		return Metadata{}, err
	}
	now := manager.config.Clock.Now()
	if now.IsZero() {
		return Metadata{}, fault.New(fault.InvalidInput, "secret commit time is zero")
	}

	var (
		secretID  SecretID
		createdAt time.Time
		version   uint64
		expected  uint64
		insert    bool
	)
	if command.ExpectedVersion == 0 {
		allocated, err := manager.config.IDs.NewSecretID()
		if err != nil {
			return Metadata{}, err
		}
		secretID = allocated
		createdAt = now
		version = 1
		insert = true
	} else {
		stored, err := manager.config.Lookup.Lookup(ctx, command.Scope, command.Name)
		if err != nil {
			return Metadata{}, err
		}
		if err := validateStoredIdentity(stored, command.Scope, command.Name); err != nil {
			return Metadata{}, err
		}
		// Keep the caller's expected version as the write guard even when the
		// stored row is already newer. A retry then reaches the executor's
		// receipt replay instead of failing here, while a genuinely stale caller
		// still fails the write guard with version_conflict.
		secretID = stored.Metadata.ID
		createdAt = stored.CreatedAt
		expected = command.ExpectedVersion
		version = command.ExpectedVersion + 1
	}

	associated := AssociatedData{
		InstallationID: manager.config.InstallationID,
		TenantID:       command.Scope.TenantID,
		ProjectID:      command.Scope.ProjectID,
		SecretID:       secretID,
		Name:           command.Name,
		KeyVersion:     manager.config.KeyVersion,
	}
	if err := associated.Validate(); err != nil {
		return Metadata{}, err
	}
	envelope, err := manager.config.Cipher.Seal(ctx, associated, []byte(command.Value))
	if err != nil {
		return Metadata{}, err
	}
	if err := envelope.ValidateFor(associated); err != nil {
		return Metadata{}, err
	}

	metadata := Metadata{
		ID:        secretID,
		Scope:     command.Scope,
		Name:      command.Name,
		Version:   version,
		UpdatedAt: now,
	}
	write := store.Write{
		Table:         secretsTable,
		ID:            string(secretID),
		Insert:        insert,
		ExpectVersion: expected,
		Values:        secretRowValues(command.Name, createdAt, now, version, envelope, insert),
	}
	unit, err := manager.commitUnit(ctx, command.Scope, command.Actor, command.ActorKind, secretWriteOperation, command.CallerKey, contentHash, string(secretID), version, metadata, now)
	if err != nil {
		return Metadata{}, err
	}
	unit.Writes = []store.Write{write}
	result, err := manager.config.Executor.Execute(ctx, command.Scope, unit)
	if err != nil {
		return Metadata{}, err
	}
	if result.Replayed {
		// The executor replayed an equal receipt, so this attempt's freshly
		// allocated identity and metadata were never committed. Return the
		// original durable metadata instead of the speculative one.
		return replayedMetadata(result.Receipt)
	}
	return metadata, nil
}

// replayedMetadata decodes the durable metadata stored in the original receipt
// result of an equal secret write. A receipt without usable committed metadata
// is an internal inconsistency, never a silent zero value.
func replayedMetadata(record receipt.Record) (Metadata, error) {
	var committed Metadata
	if err := json.Unmarshal(record.Result, &committed); err != nil {
		return Metadata{}, fault.Wrap(fault.InternalFailure, "replayed secret result could not be decoded", err)
	}
	if committed.ID == "" || committed.Version == 0 {
		return Metadata{}, fault.New(fault.InternalFailure, "replayed secret result has no committed metadata")
	}
	return committed, nil
}

// Delete removes one current value with a guarded delete. It never seals and
// never writes a value row.
func (manager *Manager) Delete(ctx context.Context, command DeleteCommand) error {
	contentHash, err := manager.validateDelete(command)
	if err != nil {
		return err
	}
	now := manager.config.Clock.Now()
	if now.IsZero() {
		return fault.New(fault.InvalidInput, "secret commit time is zero")
	}
	stored, err := manager.config.Lookup.Lookup(ctx, command.Scope, command.Name)
	switch {
	case err == nil:
		if err := validateStoredIdentity(stored, command.Scope, command.Name); err != nil {
			return err
		}
	case isNotFound(err):
		// The current row is not visible. A retried delete must still reach the
		// executor's receipt replay, and a delete with no matching receipt must
		// fail its guard instead of silently succeeding. Guard a fresh identity
		// that cannot alias a committed row with the caller's expected version.
		placeholder, allocErr := manager.config.IDs.NewSecretID()
		if allocErr != nil {
			return allocErr
		}
		stored = Stored{
			Metadata: Metadata{
				ID:      placeholder,
				Scope:   command.Scope,
				Name:    command.Name,
				Version: command.ExpectedVersion,
			},
		}
	default:
		return err
	}
	write := store.Write{
		Table:         secretsTable,
		ID:            string(stored.Metadata.ID),
		Delete:        true,
		ExpectVersion: command.ExpectedVersion,
	}
	unit, err := manager.commitUnit(ctx, command.Scope, command.Actor, command.ActorKind, secretDeleteOperation, command.CallerKey, contentHash, string(stored.Metadata.ID), command.ExpectedVersion, nil, now)
	if err != nil {
		return err
	}
	unit.Writes = []store.Write{write}
	_, err = manager.config.Executor.Execute(ctx, command.Scope, unit)
	return err
}

// Get reads one stored row through the scoped store executor and returns
// metadata only. The ciphertext column is deliberately never decoded into the
// result.
func (manager *Manager) Get(ctx context.Context, scope tenancy.Scope, secretID SecretID) (Metadata, error) {
	if err := scope.Validate(); err != nil {
		return Metadata{}, err
	}
	if _, err := ParseSecretID(string(secretID)); err != nil {
		return Metadata{}, err
	}
	row, err := manager.config.Executor.Read(ctx, scope, secretsTable, string(secretID))
	if err != nil {
		return Metadata{}, err
	}
	return metadataFromRow(row, scope)
}

// GetByName reads one stored secret by its scoped declared name through the
// name lookup seam and returns metadata only. The encrypted envelope is never
// returned or opened.
func (manager *Manager) GetByName(ctx context.Context, scope tenancy.Scope, name id.SecretName) (Metadata, error) {
	if err := scope.Validate(); err != nil {
		return Metadata{}, err
	}
	parsed, err := id.ParseSecretName(string(name))
	if err != nil {
		return Metadata{}, fault.Wrap(fault.InvalidInput, "secret name is invalid", err)
	}
	stored, err := manager.config.Lookup.Lookup(ctx, scope, parsed)
	if err != nil {
		return Metadata{}, err
	}
	if err := validateStoredIdentity(stored, scope, parsed); err != nil {
		return Metadata{}, err
	}
	return stored.Metadata, nil
}

func (manager *Manager) validatePut(command PutCommand) (string, error) {
	if err := command.Scope.Validate(); err != nil {
		return "", err
	}
	if _, err := id.ParseSecretName(string(command.Name)); err != nil {
		return "", fault.Wrap(fault.InvalidInput, "secret name is invalid", err)
	}
	if err := DefaultBounds.CheckValue(len(command.Value)); err != nil {
		return "", err
	}
	if _, err := id.ParsePrincipalID(string(command.Actor)); err != nil {
		return "", fault.Wrap(fault.InvalidInput, "secret actor is invalid", err)
	}
	if err := validateSecretActorKind(command.ActorKind); err != nil {
		return "", err
	}
	if command.CallerKey == "" {
		return "", fault.New(fault.InvalidInput, "secret caller key is empty")
	}
	return receipt.Fingerprint(command.Content)
}

func (manager *Manager) validateDelete(command DeleteCommand) (string, error) {
	if err := command.Scope.Validate(); err != nil {
		return "", err
	}
	if _, err := id.ParseSecretName(string(command.Name)); err != nil {
		return "", fault.Wrap(fault.InvalidInput, "secret name is invalid", err)
	}
	if command.ExpectedVersion == 0 {
		return "", fault.New(fault.InvalidInput, "secret delete expected version is zero")
	}
	if _, err := id.ParsePrincipalID(string(command.Actor)); err != nil {
		return "", fault.Wrap(fault.InvalidInput, "secret actor is invalid", err)
	}
	if err := validateSecretActorKind(command.ActorKind); err != nil {
		return "", err
	}
	if command.CallerKey == "" {
		return "", fault.New(fault.InvalidInput, "secret caller key is empty")
	}
	return receipt.Fingerprint(command.Content)
}

// validateSecretActorKind accepts only the two principal kinds a secret
// mutation can carry. An execution principal never writes or deletes a stored
// secret, and an unknown kind fails closed rather than guessing a guard.
func validateSecretActorKind(kind identity.PrincipalKind) error {
	switch kind {
	case identity.KindHuman, identity.KindService:
		return nil
	default:
		return fault.New(fault.InvalidInput, "secret actor kind must be human or service")
	}
}

// commitUnit builds the receipt, audit row and config.changed publication
// intent that commit with the business write. It never carries the plaintext.
func (manager *Manager) commitUnit(
	ctx context.Context,
	scope tenancy.Scope,
	actor id.PrincipalID,
	actorKind identity.PrincipalKind,
	operation string,
	callerKey string,
	contentHash string,
	subject string,
	subjectVersion uint64,
	result any,
	at time.Time,
) (store.Unit, error) {
	guards, err := guard.Actor(ctx, manager.config.Executor, manager.config.Scanner, scope, actor, actorKind, operation)
	if err != nil {
		return store.Unit{}, err
	}
	// Historical delete receipts contain a completed JSON null, not SQL NULL.
	if result == nil {
		result = json.RawMessage("null")
	}
	record, audit, err := event.HashedCommandRecords(manager.config.IDs, scope, actor, operation, callerKey, contentHash, at, result)
	if err != nil {
		return store.Unit{}, err
	}
	envelope, err := event.ShellEvent(manager.config.IDs, event.TypeConfigChanged, scope, subject, subjectVersion, actor, at)
	if err != nil {
		return store.Unit{}, err
	}
	return store.Unit{Locks: guards, Receipt: &record, Audit: []event.Audit{audit}, Events: []event.Envelope{envelope}}, nil
}

// secretRowValues renders the caller-owned durable row columns for one sealed
// value. The adapter supplies id, tenant_id and project_id from the commit
// scope and the row identity, so they are deliberately absent here; a
// tenant-wide row is therefore stored with a SQL NULL project id by the
// adapter, never by an empty-string guess from the caller.
func secretRowValues(
	name id.SecretName,
	createdAt time.Time,
	updatedAt time.Time,
	version uint64,
	envelope Envelope,
	insert bool,
) map[string]any {
	values := map[string]any{
		secretTableNameCol:    string(name),
		secretTableKeyRefCol:  string(envelope.KeyRef),
		secretTableKeyVerCol:  uint32(envelope.KeyVersion),
		secretTableNonceCol:   append([]byte(nil), envelope.Nonce...),
		secretTableWrappedCol: append([]byte(nil), envelope.WrappedKey...),
		secretTableWrapNonce:  append([]byte(nil), envelope.WrapNonce...),
		secretTableCipherCol:  append([]byte(nil), envelope.Ciphertext...),
		secretTableCreatedCol: createdAt,
		secretTableUpdatedCol: updatedAt,
	}
	// Only an insert supplies the initial version. The adapter advances the
	// version column of an update itself, so an update value set that also
	// carried a version would be refused by both adapters.
	if insert {
		values[secretTableVersionCol] = version
	}
	return values
}

// validateStoredIdentity refuses a lookup result that does not exactly name the
// requested scope and name. A cross-scope or cross-name row must never be
// treated as the caller's current value.
func validateStoredIdentity(stored Stored, scope tenancy.Scope, name id.SecretName) error {
	if _, err := ParseSecretID(string(stored.Metadata.ID)); err != nil {
		return fault.Wrap(fault.InvalidInput, "stored secret id is invalid", err)
	}
	if stored.Metadata.Scope != scope {
		return fault.New(fault.InvalidInput, "stored secret is outside the requested scope")
	}
	if stored.Metadata.Name != name {
		return fault.New(fault.InvalidInput, "stored secret name does not match the request")
	}
	return nil
}

func metadataFromRow(row store.Row, scope tenancy.Scope) (Metadata, error) {
	idValue, ok := row.Values[secretTableIDCol].(string)
	if !ok {
		return Metadata{}, fault.New(fault.InvalidInput, "stored secret row has no usable id")
	}
	secretID, err := ParseSecretID(idValue)
	if err != nil {
		return Metadata{}, err
	}
	tenantID, ok := row.Values[secretTableTenantCol].(string)
	if !ok {
		return Metadata{}, fault.New(fault.InvalidInput, "stored secret row has no usable tenant id")
	}
	projectID := ""
	if value, present := row.Values[secretTableProjectCol]; present && value != nil {
		text, ok := value.(string)
		if !ok {
			return Metadata{}, fault.New(fault.InvalidInput, "stored secret row has no usable project id")
		}
		projectID = text
	}
	nameValue, ok := row.Values[secretTableNameCol].(string)
	if !ok {
		return Metadata{}, fault.New(fault.InvalidInput, "stored secret row has no usable name")
	}
	name, err := id.ParseSecretName(nameValue)
	if err != nil {
		return Metadata{}, fault.Wrap(fault.InvalidInput, "stored secret name is invalid", err)
	}
	version, err := rowUint64(row.Values[secretTableVersionCol])
	if err != nil {
		return Metadata{}, err
	}
	updatedAt, ok := row.Values[secretTableUpdatedCol].(time.Time)
	if !ok {
		return Metadata{}, fault.New(fault.InvalidInput, "stored secret row has no usable update time")
	}
	metadata := Metadata{
		ID:        secretID,
		Scope:     tenancy.Scope{TenantID: id.TenantID(tenantID), ProjectID: id.ProjectID(projectID)},
		Name:      name,
		Version:   version,
		UpdatedAt: updatedAt,
	}
	if metadata.Scope != scope {
		return Metadata{}, fault.New(fault.InvalidInput, "stored secret row is outside the requested scope")
	}
	return metadata, nil
}

func rowUint64(value any) (uint64, error) {
	switch number := value.(type) {
	case uint64:
		return number, nil
	case int64:
		if number < 0 {
			return 0, fault.New(fault.InvalidInput, "stored secret version is negative")
		}
		return uint64(number), nil
	case int:
		if number < 0 {
			return 0, fault.New(fault.InvalidInput, "stored secret version is negative")
		}
		return uint64(number), nil
	default:
		return 0, fault.New(fault.InvalidInput, "stored secret row has no usable version")
	}
}
