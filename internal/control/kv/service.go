package kv

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/store/guard"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	kvPutOperation       = "kv.put"
	kvGetOperation       = "kv.get"
	executionsTable      = "executions"
	actionsTable         = "actions"
	executionRunning     = "running"
	actionContainerKind  = "container"
	actionRunningState   = "running"
	rowIDColumn          = "id"
	rowVersionColumn     = "version"
	rowStateColumn       = "state"
	rowPrincipalColumn   = "principal_id"
	rowExecutionIDColumn = "execution_id"
	rowDeadlineColumn    = "deadline"
)

// Config constructs the project-scoped KV capability service.
// Objects is optional: when nil, NewService wires the default StoreBackend
// over Executor so local relational blob storage works out of the box.
type Config struct {
	Clock    Clock
	IDs      IDSource
	Executor store.Executor
	Scanner  store.Scanner
	Objects  ObjectStore
}

// Service implements authorized, project-scoped, content-addressed immutable
// KV storage.
type Service struct {
	config Config
}

// NewService validates all required ports and returns the KV service.
func NewService(config Config) (*Service, error) {
	switch {
	case config.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "kv service requires a clock")
	case config.IDs == nil:
		return nil, fault.New(fault.InvalidInput, "kv service requires an identity source")
	case config.Executor == nil:
		return nil, fault.New(fault.InvalidInput, "kv service requires a store executor")
	case config.Scanner == nil:
		return nil, fault.New(fault.InvalidInput, "kv service requires a store scanner")
	}
	if config.Objects == nil {
		backend, err := NewStoreBackend(config.Executor)
		if err != nil {
			return nil, err
		}
		config.Objects = backend
	}
	return &Service{config: config}, nil
}

// Put stores bounded immutable bytes under command.Scope. The key is derived
// strictly server-side from SHA-256(bytes). Re-putting identical bytes in the
// same project scope returns Existed=true with the existing metadata without
// mutating the stored object.
func (service *Service) Put(ctx context.Context, command PutCommand) (PutResult, error) {
	if err := validateActor(command.Scope, command.Actor); err != nil {
		return PutResult{}, err
	}
	if len(command.Data) > MaxValueBytes {
		return PutResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("kv value is %d bytes; at most %d are allowed", len(command.Data), MaxValueBytes))
	}
	contentType, err := NormalizeContentType(command.ContentType, DefaultContentType)
	if err != nil {
		return PutResult{}, err
	}
	now := service.config.Clock.Now()
	if now.IsZero() {
		return PutResult{}, fault.New(fault.InvalidInput, "kv commit time is zero")
	}

	// Verify current authority BEFORE probing object existence so an
	// unauthorized caller can never distinguish existing vs missing hashes.
	locks, err := service.authorityLocks(ctx, command.Scope, command.Actor, kvPutOperation, now)
	if err != nil {
		return PutResult{}, err
	}

	key := KeyFor(command.Data)
	rowID, err := RowID(command.Scope, key)
	if err != nil {
		return PutResult{}, err
	}
	auditID, err := service.config.IDs.NewEventID()
	if err != nil {
		return PutResult{}, err
	}
	record := PutRecord{
		RowID: rowID,
		Metadata: Metadata{
			Key:         key,
			Scope:       command.Scope,
			ContentType: contentType,
			SizeBytes:   int64(len(command.Data)),
			CreatedBy:   command.Actor.ID,
			CreatedAt:   now,
		},
		Data:  command.Data,
		Locks: locks,
		Audit: []event.Audit{{
			ID:        auditID,
			Scope:     command.Scope,
			Actor:     command.Actor.ID,
			Operation: kvPutOperation,
			At:        now,
			Detail:    string(key),
		}},
	}
	meta, existed, err := service.config.Objects.Put(ctx, record)
	if err != nil {
		if isVersionConflict(err) {
			// A concurrent identical put in the same project may have inserted
			// the same content hash first. Re-verify current authority before
			// converging idempotently on the committed object.
			if obj, getErr := service.config.Objects.Get(ctx, command.Scope, key); getErr == nil && bytes.Equal(obj.Data, command.Data) {
				if _, authErr := service.authorityLocks(ctx, command.Scope, command.Actor, kvPutOperation, service.config.Clock.Now()); authErr != nil {
					return PutResult{}, authErr
				}
				return PutResult{Metadata: obj.Metadata, Existed: true}, nil
			}
		}
		return PutResult{}, err
	}
	return PutResult{Metadata: meta, Existed: existed}, nil
}

// Get retrieves the immutable bytes and metadata for one canonical KV key in
// command.Scope. Keys belonging to another project or tenant return not_found.
func (service *Service) Get(ctx context.Context, command GetCommand) (Object, error) {
	if err := validateActor(command.Scope, command.Actor); err != nil {
		return Object{}, err
	}
	key, err := ParseKey(string(command.Key))
	if err != nil {
		return Object{}, err
	}
	now := service.config.Clock.Now()
	if now.IsZero() {
		return Object{}, fault.New(fault.InvalidInput, "kv read time is zero")
	}
	if _, err := service.authorityLocks(ctx, command.Scope, command.Actor, kvGetOperation, now); err != nil {
		return Object{}, err
	}
	return service.config.Objects.Get(ctx, command.Scope, key)
}

func validateActor(scope tenancy.Scope, actor identity.Principal) error {
	if err := scope.RequireProject(); err != nil {
		return err
	}
	if err := actor.Validate(); err != nil {
		return err
	}
	if !actor.Enabled || !actor.Scope.Contains(scope) {
		return fault.New(fault.Forbidden, "acting principal is disabled or out of scope")
	}
	return nil
}

// authorityLocks re-reads the acting principal's current durable authority
// rows for operation in scope and returns the commit-boundary locks that pin
// them. Both Put and Get use this so authorization never relies on a stale
// principal snapshot.
func (service *Service) authorityLocks(
	ctx context.Context,
	scope tenancy.Scope,
	actor identity.Principal,
	operation string,
	now time.Time,
) ([]store.Lock, error) {
	if actor.Kind == identity.KindExecution {
		return service.executionGuard(ctx, scope, actor, operation, now)
	}
	return guard.Actor(ctx, service.config.Executor, service.config.Scanner, scope, actor.ID, actor.Kind, operation)
}

func (service *Service) executionGuard(
	ctx context.Context,
	scope tenancy.Scope,
	actor identity.Principal,
	operation string,
	now time.Time,
) ([]store.Lock, error) {
	registered, ok := authorize.LookupOperation(authorize.OperationName(operation))
	if !ok {
		return nil, fault.New(fault.InternalFailure, "kv operation is not registered")
	}
	if registered.Requires.Execution == authorize.ExecNone {
		return nil, fault.New(fault.Forbidden, "execution is not authorized for operation "+operation)
	}
	if actor.ExecutionID == "" {
		return nil, fault.New(fault.Forbidden, "execution principal has no execution id")
	}
	execRow, err := service.config.Executor.Read(ctx, scope, executionsTable, string(actor.ExecutionID))
	if err != nil {
		if isNotFound(err) {
			return nil, fault.New(fault.Forbidden, "execution is not visible in scope")
		}
		return nil, err
	}
	principalID, ok := execRow.Values[rowPrincipalColumn].(string)
	if !ok || principalID != string(actor.ID) {
		return nil, fault.New(fault.Forbidden, "execution principal does not match stored execution")
	}
	state, ok := execRow.Values[rowStateColumn].(string)
	if !ok || state != executionRunning {
		return nil, fault.New(fault.Forbidden, "execution is not running")
	}
	execVersion, ok := guard.Version(execRow.Values[rowVersionColumn])
	if !ok {
		return nil, fault.New(fault.InternalFailure, "execution row has no usable version")
	}

	// Verify the execution currently has an active, unexpired container action.
	page, err := service.config.Scanner.Query(ctx, scope, store.ScanQuery{
		Table: actionsTable,
		Equals: map[string]any{
			rowExecutionIDColumn: string(actor.ExecutionID),
			"kind":               actionContainerKind,
			rowStateColumn:       actionRunningState,
		},
		OrderBy: []store.Order{{Column: rowIDColumn}},
		Limit:   2,
	})
	if err != nil {
		return nil, err
	}
	if len(page.Rows) == 0 {
		return nil, fault.New(fault.Forbidden, "execution has no running container action")
	}
	if len(page.Rows) > 1 {
		return nil, fault.New(fault.InternalFailure, "execution has more than one running container action")
	}
	actionRow := page.Rows[0]
	actionID, ok := actionRow.Values[rowIDColumn].(string)
	if !ok || actionID == "" {
		return nil, fault.New(fault.InternalFailure, "running action has no usable id")
	}
	actionVersion, ok := guard.Version(actionRow.Values[rowVersionColumn])
	if !ok {
		return nil, fault.New(fault.InternalFailure, "running action has no usable version")
	}
	deadline, ok := actionRow.Values[rowDeadlineColumn].(time.Time)
	if !ok || !deadline.After(now) {
		return nil, fault.New(fault.DeadlineExpired, "running container action deadline has expired")
	}

	return []store.Lock{
		{
			Table:         executionsTable,
			IDs:           []string{string(actor.ExecutionID)},
			ExpectVersion: execVersion,
			Expect:        map[string]any{rowStateColumn: executionRunning},
		},
		{
			Table:         actionsTable,
			IDs:           []string{actionID},
			ExpectVersion: actionVersion,
			Expect: map[string]any{
				rowStateColumn: actionRunningState,
				"kind":         actionContainerKind,
			},
			Deadline: &store.DeadlineGuard{Column: rowDeadlineColumn},
		},
	}, nil
}
