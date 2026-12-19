package snapshotdoc

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"time"

	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// A separate envelope discriminator prevents missing coding data from
// turning an incomplete v2 admission into a legacy one.
const (
	documentVersion       = 1
	codingDocumentVersion = 2
)

// TriggerMetadata is the optional push-trigger provenance persisted inside the
// immutable executions.snapshot document for automatically started executions.
type TriggerMetadata struct {
	EventID        id.EventID `json:"event_id"`
	Repository     string     `json:"repository,omitempty"`
	Ref            string     `json:"ref,omitempty"`
	Commit         string     `json:"commit,omitempty"`
	PreviousCommit string     `json:"previous_commit,omitempty"`
}

// Only the v1 storage boundary accepts the old, unresolved YAML alias.
type storedSnapshot struct {
	pipeline.Snapshot
	SettlesThread *bool `json:"settles_thread,omitempty"`
}

// document is the exact persisted executions.snapshot shape. See doc.go.
type document struct {
	Version         int                       `json:"version"`
	YAML            []byte                    `json:"yaml"`
	Snapshot        storedSnapshot            `json:"snapshot"`
	Actions         []pipeline.AdmittedAction `json:"actions"`
	PipelineID      pipeline.PipelineID       `json:"pipeline_id,omitempty"`
	PipelineVersion uint64                    `json:"pipeline_version,omitempty"`
	StartedBy       id.PrincipalID            `json:"started_by,omitempty"`
	StartedByKind   identity.PrincipalKind    `json:"started_by_kind,omitempty"`
	Trigger         *TriggerMetadata          `json:"trigger,omitempty"`
}

// Admitted is the minimal admitted input one start path owns: the immutable
// snapshot, its ordered admitted actions, the pipeline revision they came
// from, and optional execution provenance (initiating principal and trigger).
// Encode and Decode both use it, so a writer and a reader agree on the whole
// admitted set.
type Admitted struct {
	PipelineID      pipeline.PipelineID
	PipelineVersion uint64
	Snapshot        pipeline.Snapshot
	Actions         []pipeline.AdmittedAction
	StartedBy       id.PrincipalID
	StartedByKind   identity.PrincipalKind
	Trigger         *TriggerMetadata
}

func (admitted Admitted) validateEnvelope() error {
	if err := validateActions(admitted.Actions); err != nil {
		return err
	}
	coding := admitted.Snapshot.WorkOrder.IsCoding()
	if coding && (admitted.PipelineID == "" || admitted.Trigger != nil) {
		return fault.New(fault.InvalidInput, "coding snapshot requires a stored non-trigger pipeline")
	}
	if coding || admitted.StartedByKind != "" {
		if _, err := id.ParsePrincipalID(string(admitted.StartedBy)); err != nil ||
			(admitted.StartedByKind != identity.KindHuman && admitted.StartedByKind != identity.KindService) {
			return fault.New(fault.InvalidInput, "invalid starter identity in execution snapshot")
		}
	}
	return nil
}

// Encode renders the authoritative executions.snapshot document. It validates
// the admitted action list so a writer cannot persist a document a reader must
// refuse.
func Encode(admitted Admitted) ([]byte, error) {
	if err := admitted.validateEnvelope(); err != nil {
		return nil, err
	}
	if err := admitted.Snapshot.ValidateRevisions(admitted.Actions); err != nil {
		return nil, err
	}
	document := document{
		Version:         documentVersion,
		YAML:            admitted.Snapshot.YAMLBytes(),
		Snapshot:        storedSnapshot{Snapshot: admitted.Snapshot},
		Actions:         admitted.Actions,
		PipelineID:      admitted.PipelineID,
		PipelineVersion: admitted.PipelineVersion,
		StartedBy:       admitted.StartedBy,
		StartedByKind:   admitted.StartedByKind,
		Trigger:         admitted.Trigger,
	}
	if admitted.Snapshot.WorkOrder.IsCoding() {
		document.Version = codingDocumentVersion
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "execution snapshot could not be encoded", err)
	}
	return encoded, nil
}

// Decode rebuilds the admitted input from a stored document. Malformed,
// truncated, tampered or unknown-version documents are internal_failure: a
// stored snapshot is never silently dropped or partially accepted.
func Decode(data []byte) (Admitted, error) {
	if len(data) == 0 {
		return Admitted{}, fault.New(fault.InternalFailure, "execution snapshot row is empty")
	}
	var document document
	if err := json.Unmarshal(data, &document); err != nil {
		return Admitted{}, fault.Wrap(fault.InternalFailure, "execution snapshot row is malformed", err)
	}
	coding := document.Snapshot.WorkOrder.IsCoding()
	switch document.Version {
	case documentVersion:
		if coding {
			return Admitted{}, fault.New(fault.InternalFailure, "coding work order in legacy execution snapshot")
		}
		if document.Snapshot.CompletesThread == nil {
			document.Snapshot.CompletesThread = document.Snapshot.SettlesThread
		}
	case codingDocumentVersion:
		if !coding || document.Snapshot.SettlesThread != nil || !exactCodingDocument(data, document) {
			return Admitted{}, fault.New(fault.InternalFailure, "incomplete or malformed coding execution snapshot")
		}
	default:
		return Admitted{}, fault.New(fault.InternalFailure, fmt.Sprintf("execution snapshot version %d is not supported", document.Version))
	}
	admitted := Admitted{
		PipelineID:      document.PipelineID,
		PipelineVersion: document.PipelineVersion,
		Snapshot:        document.Snapshot.Snapshot,
		Actions:         document.Actions,
		StartedBy:       document.StartedBy,
		StartedByKind:   document.StartedByKind,
		Trigger:         document.Trigger,
	}
	if err := admitted.validateEnvelope(); err != nil {
		return Admitted{}, fault.Wrap(fault.InternalFailure, "execution snapshot definition is malformed", err)
	}
	snapshot, err := admitted.Snapshot.Restore(document.YAML, admitted.Actions)
	if err != nil {
		return Admitted{}, fault.Wrap(fault.InternalFailure, "execution snapshot could not be rebuilt", err)
	}
	admitted.Snapshot = snapshot
	return admitted, nil
}

// The v1 decoder tolerates unknown members and collapses explicit nulls to
// zero values. Require the exact typed v2 shape, including nested mappings,
// before rebuilding any defaults. JSONB can reorder members and change
// whitespace/escaping; compare canonical values, preserving integer precision.
func exactCodingDocument(data []byte, doc document) bool {
	raw := jsontext.Value(data).Clone()
	encoded, err := json.Marshal(doc)
	if err != nil {
		return false
	}
	typed := jsontext.Value(encoded)
	return raw.Canonicalize(jsontext.CanonicalizeRawInts(false)) == nil &&
		typed.Canonicalize(jsontext.CanonicalizeRawInts(false)) == nil && bytes.Equal(raw, typed)
}

// validateActions refuses an empty, non-contiguous or invalid admitted action
// list. A started execution always has at least one admitted action.
func validateActions(actions []pipeline.AdmittedAction) error {
	if len(actions) == 0 {
		return fault.New(fault.InvalidInput, "admitted action list is empty")
	}
	for position, action := range actions {
		if err := action.Validate(); err != nil {
			return err
		}
		if action.Index != position {
			return fault.New(fault.InvalidInput, "admitted actions must be contiguous and ordered from index zero")
		}
	}
	return nil
}

// Queue builds one atomic execution and its actions from the same validated
// document. Legacy trigger context is descriptive; a coding order must
// identify the exact thread that owns the execution.
func (a Admitted) Queue(exec id.ExecutionID, principal id.PrincipalID, thread id.ThreadID, at time.Time) ([]store.Write, error) {
	if _, err := id.ParseExecutionID(string(exec)); err != nil {
		return nil, fault.Wrap(fault.InvalidInput, "start execution id is invalid", err)
	}
	if principal == "" || at.IsZero() || a.Snapshot.WorkOrder.IsCoding() && a.Snapshot.ThreadID != thread {
		return nil, fault.New(fault.InvalidInput, "invalid execution owner or admission time")
	}
	document, err := Encode(a)
	if err != nil {
		return nil, err
	}
	values := map[string]any{
		"principal_id": string(principal), "state": string(engine.ExecutionQueued), "version": int64(1),
		"yaml_sha256": a.Snapshot.YAMLSHA256[:], "snapshot": document, "created_at": at,
		"workspace_id": string(DeriveWorkspaceID(exec)), "token_nonce": nil, "token_expires_at": nil,
		"pipeline_id": nil, "thread_id": nil,
	}
	if a.PipelineID != "" {
		values["pipeline_id"] = string(a.PipelineID)
	}
	if thread != "" {
		values["thread_id"] = string(thread)
	}
	writes := make([]store.Write, 1, len(a.Actions)+1)
	writes[0] = store.Write{Table: "executions", ID: string(exec), Insert: true, Values: values}
	return appendActions(writes, exec, a.Actions)
}

// ActionRows renders the ordered actions rows one start writes beside the
// snapshot document. The container or request definition has no actions
// column, so it is not projected here: it lives in the snapshot document and
// Load pairs the row with the admitted action at the same index.
//
// A request row carries its immutable admitted assignment from the moment it is
// inserted. The Kernel reconciler activates a request by committing a
// flow.Commit through the state port rather than through the Shell activation
// port, so this insert is the only writer that can persist the assignment
// before the row becomes answerable; a later activation must never be the first
// writer of an immutable admitted fact.
func ActionRows(executionID id.ExecutionID, actions []pipeline.AdmittedAction) ([]store.Write, error) {
	if err := validateActions(actions); err != nil {
		return nil, err
	}
	return appendActions(nil, executionID, actions)
}

func appendActions(rows []store.Write, executionID id.ExecutionID, actions []pipeline.AdmittedAction) ([]store.Write, error) {
	for _, action := range actions {
		values := map[string]any{
			"execution_id":       string(executionID),
			"index":              int64(action.Index),
			"name":               string(action.Name),
			"kind":               string(action.Kind),
			"state":              string(engine.ActionPending),
			"version":            int64(1),
			"timeout_ms":         action.Timeout.Milliseconds(),
			"staged_outputs_set": false,
			"launch_state":       string(engine.LaunchNotIssued),
		}
		assignment, err := RequestAssignment(action)
		if err != nil {
			return nil, err
		}
		if assignment != nil {
			values["request_assignment"] = assignment
		}
		rows = append(rows, store.Write{Table: "actions", ID: string(DeriveActionID(executionID, action.Index)), Insert: true, Values: values})
	}
	return rows, nil
}

// RequestAssignment encodes the immutable assignment of one admitted request
// action into the exact actions.request_assignment JSON shape. A container
// action has no request assignment and returns nil; the caller persists SQL
// NULL by omitting the column.
func RequestAssignment(action pipeline.AdmittedAction) ([]byte, error) {
	if action.Kind != definition.ActionKindRequest {
		return nil, nil
	}
	if action.Request == nil {
		return nil, fault.New(fault.InvalidInput, "admitted request action has no request declaration")
	}
	assignment, err := request.ParseAssignment(action.Request.Assignment)
	if err != nil {
		return nil, err
	}
	return EncodeAssignment(assignment)
}

// EncodeAssignment is the single encoder of the actions.request_assignment
// column. The start insert, the Kernel activation commit and the Shell
// activation port all use it, so every writer persists byte-identical JSON for
// the same immutable assignment.
func EncodeAssignment(assignment request.Assignment) ([]byte, error) {
	if !assignment.Valid() {
		return nil, fault.New(fault.InvalidInput, "request assignment is invalid")
	}
	encoded, err := json.Marshal(assignment)
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "request assignment could not be encoded", err)
	}
	return encoded, nil
}

// DeriveActionID is the durable actions.id of one admitted action. See doc.go
// for the exact derivation.
func DeriveActionID(executionID id.ExecutionID, index int) id.ActionID {
	sum := sha256.Sum256([]byte(string(executionID) + "\x00action\x00" + fmt.Sprintf("%d", index)))
	return id.ActionID("act-" + hex.EncodeToString(sum[:16]))
}

// DeriveWorkspaceID is the durable executions.workspace_id of one execution.
// See doc.go for the exact derivation.
func DeriveWorkspaceID(executionID id.ExecutionID) id.WorkspaceID {
	sum := sha256.Sum256([]byte(string(executionID) + "\x00workspace"))
	return id.WorkspaceID("ws-" + hex.EncodeToString(sum[:16]))
}
