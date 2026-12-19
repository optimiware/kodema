// Package platform holds the store-backed adapters for the event, verification,
// secret and platform ports.
//
// Every adapter here is deliberately thin: the owning capability decides and
// builds one complete domain commit unit, and the adapter maps that unit to
// exactly one store.Unit. The adapter never re-derives policy, never issues SQL
// and never imports a concrete persistence adapter in production code; it uses
// only the neutral store.Executor/store.Scanner seams and the capability
// packages that own the values it persists.
//
// Reads map a scoped request to store.Scanner.Query or store.Executor.Read and
// decode the declared schema columns back into the capability values. Writes
// map the unit's domain row, receipt, audit rows and event publication intent
// into one Execute call so they commit or roll back together. A replayed
// receipt returns the original durable result decoded from Receipt.Result;
// store faults are returned unchanged.
//
// Ports that are not adapters here, and why:
//
//   - event.Outbox is implemented directly by the memory and PostgreSQL stores
//     under the publisher role; it is not an adapter of this package.
//   - secret.NamePolicy is configuration-backed (secret.ConfiguredNamePolicy),
//     not a store table.
//   - gateway.ContentRecorder is gateway.StoreContentRecorder over
//     store.Executor.
//
// mcpproxy.ExecutionReader is implemented here; its permission comes from the
// injected consumer-owned PermissionSource because no declared column stores
// it.
package platform

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Schema table and column names used by these adapters. The names come
// only from store.SchemaDesign(); a name that is not declared there is a bug.
const (
	eventsTable            = "events"
	membershipsTable       = "memberships"
	servicesTable          = "services"
	executionsTable        = "executions"
	actionsTable           = "actions"
	resourceBindingsTable  = "resource_bindings"
	resourcesTable         = "resources"
	verificationsTable     = "verifications"
	approvalDecisionsTable = store.ApprovalDecisionsTable
	secretsTable           = "secrets"
	tasksTable             = "threads"
	pipelinesTable         = "pipelines"
	idColumn               = "id"
	principalColumn        = "principal_id"
	stateColumn            = "state"
	versionColumn          = "version"
	lifecycleVersionColumn = "lifecycle_version"
	publishSequenceColumn  = "publish_sequence"
	runningExecutionState  = "running"
	enabledServiceState    = "enabled"
	requestActionKind      = "request"
	succeededActionState   = "succeeded"
	runningActionState     = "running"
	passRequestDecision    = "pass"
	nameColumn             = "name"
	subjectColumn          = "subject"
	assignmentColumn       = "request_assignment"
	decisionAssignmentCol  = "assignment"
	requestSubjectColumn   = "request_subject"
	requestDecisionColumn  = "request_decision"
	requestResolvedAtCol   = "request_resolved_at"
	executionIDColumn      = "execution_id"
	actionIDColumn         = "action_id"
	threadIDColumn         = "thread_id"
	serviceIDColumn        = "service_id"
	bindingIDColumn        = "binding_id"
	resourceIDColumn       = "resource_id"
	operationColumn        = "operation"
	resultColumn           = "result"
	approvedColumn         = "approved"
	createdAtColumn        = "created_at"
	actorIDColumn          = "actor_id"
	subjectIDColumn        = "subject_id"
	subjectVersionColumn   = "subject_version"
	typeColumn             = "type"
	reportTypeColumn       = "report_type"
	sourceKindColumn       = "source_kind"
	sourcePrincipalColumn  = "source_principal"
	correlationIDColumn    = "correlation_id"
	causationIDColumn      = "causation_id"
	atColumn               = "at"
	dataColumn             = "data"
	requestedApprovalCol   = "requested_approval"
	decisionIDColumn       = "decision_id"
	approverColumn         = "approver"
	resolvedAtColumn       = "resolved_at"
	expiresAtColumn        = "expires_at"
	revokedAtColumn        = "revoked_at"
	revokedReasonColumn    = "revoked_reason"
	deadlineColumn         = "deadline"
	ciphertextColumn       = "ciphertext"
	wrappedKeyColumn       = "wrapped_key"
	wrapNonceColumn        = "wrap_nonce"
	keyRefColumn           = "key_ref"
	keyVersionColumn       = "key_version"
	nonceColumn            = "nonce"
	updatedAtColumn        = "updated_at"
	tenantIDColumn         = "tenant_id"
	projectIDColumn        = "project_id"
)

// missingColumn reports a durable row that does not carry a required declared
// column. It is an internal-failure class: the row violates the schema.
func missingColumn(table, column string) error {
	return fault.New(fault.InternalFailure, fmt.Sprintf("%s row has no usable %q column", table, column))
}

// corruptRow reports a durable row whose column has the wrong decoded shape.
func corruptRow(table, column string, value any) error {
	return fault.New(fault.InternalFailure, fmt.Sprintf("%s row column %q has unexpected type %T", table, column, value))
}

func textValue(row store.Row, column string) (string, error) {
	value, ok := row.Values[column].(string)
	if !ok {
		if row.Values[column] == nil {
			return "", missingColumn(row.Table, column)
		}
		return "", corruptRow(row.Table, column, row.Values[column])
	}
	return value, nil
}

func nullableTextValue(row store.Row, column string) (string, error) {
	value, present := row.Values[column]
	if !present || value == nil {
		return "", nil
	}
	text, ok := value.(string)
	if !ok {
		return "", corruptRow(row.Table, column, value)
	}
	return text, nil
}

func intValue(row store.Row, column string) (int64, error) {
	value, ok := row.Values[column].(int64)
	if !ok {
		if row.Values[column] == nil {
			return 0, missingColumn(row.Table, column)
		}
		return 0, corruptRow(row.Table, column, row.Values[column])
	}
	return value, nil
}

func nullableUintValue(row store.Row, column string) (uint64, error) {
	value, present := row.Values[column]
	if !present || value == nil {
		return 0, nil
	}
	number, ok := value.(int64)
	if !ok {
		return 0, corruptRow(row.Table, column, value)
	}
	if number < 0 {
		return 0, fault.New(fault.InternalFailure, fmt.Sprintf("%s row column %q is negative", row.Table, column))
	}
	return uint64(number), nil
}

func bytesValue(row store.Row, column string) ([]byte, error) {
	value, present := row.Values[column]
	if !present || value == nil {
		return nil, nil
	}
	bytes, ok := value.([]byte)
	if !ok {
		return nil, corruptRow(row.Table, column, value)
	}
	return append([]byte(nil), bytes...), nil
}

func timeValue(row store.Row, column string) (time.Time, error) {
	value, ok := row.Values[column].(time.Time)
	if !ok {
		if row.Values[column] == nil {
			return time.Time{}, missingColumn(row.Table, column)
		}
		return time.Time{}, corruptRow(row.Table, column, row.Values[column])
	}
	return value, nil
}

func nullableTimeValue(row store.Row, column string) (time.Time, error) {
	value, present := row.Values[column]
	if !present || value == nil {
		return time.Time{}, nil
	}
	moment, ok := value.(time.Time)
	if !ok {
		return time.Time{}, corruptRow(row.Table, column, value)
	}
	return moment, nil
}

// jsonValue encodes one retained value exactly. A JSONB column round-trips
// through the encoding/json representation the capability supplied.
func jsonValue(value any) ([]byte, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "value could not be encoded for a jsonb column", err)
	}
	return encoded, nil
}

func decodeJSON(data []byte, target any, column string) error {
	if len(data) == 0 {
		return missingColumn("row", column)
	}
	if err := json.Unmarshal(data, target); err != nil {
		return fault.Wrap(fault.InternalFailure, fmt.Sprintf("column %q does not decode", column), err)
	}
	return nil
}

// nullableJSON returns nil for an absent JSONB value and the raw bytes
// otherwise, so an optional column can be persisted as SQL NULL.
func nullableJSON(value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	encoded, err := jsonValue(value)
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// authorityFacts carries the unit-local facts a generic authority read needs
// when its AuthorityRead does not name a row identity itself.
type authorityFacts struct {
	ExecutionID id.ExecutionID
	ActionID    id.ActionID
	// ActorKind is the principal kind the capability verified. The
	// actor.verify registry lists execution_running and action_deadline for
	// every actor, but only a human membership or a service row carries actor
	// authority without an execution: for those two kinds an empty target is
	// not applicable and adds no lock. Every other kind, including an
	// execution actor, must name the execution and action it is read against.
	ActorKind identity.PrincipalKind
}

// Human and service callers may have no execution. Explicit targets always
// apply; a workload requires both a live execution and an action deadline.
func authorityLocks(ctx context.Context, executor store.Executor, scanner store.Scanner, scope tenancy.Scope, reads []authorize.AuthorityRead, facts authorityFacts) ([]store.Lock, error) {
	var locks []store.Lock
	for _, read := range reads {
		if read.Scope != scope {
			return nil, fault.New(fault.Forbidden, "authority read names a foreign scope")
		}
		if !read.Check.Valid() || read.Check == authorize.CheckFailedThreadOperatorStart {
			return nil, fault.New(fault.InternalFailure, fmt.Sprintf("unknown authority check %q", read.Check))
		}
		if read.TargetID == "" && (read.Check == authorize.CheckExecutionRunning || read.Check == authorize.CheckActionDeadline) {
			read.TargetID = string(facts.ExecutionID)
			if read.Check == authorize.CheckActionDeadline {
				read.TargetID = string(facts.ActionID)
			}
			if read.TargetID == "" && (facts.ActorKind == identity.KindHuman || facts.ActorKind == identity.KindService) {
				continue
			}
		}
		pins, err := authrow.Locks(ctx, executor, scanner, read, authrow.SeparateExecutionGuards)
		if err != nil {
			return nil, err
		}
		locks = append(locks, pins...)
	}
	return locks, nil
}
