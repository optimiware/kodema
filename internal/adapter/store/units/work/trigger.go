package work

import (
	"context"
	"encoding/json"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/trigger"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// startOperationName is the declared shared operation of a push selection and
// its eventual start. The common receipt is keyed by it and by
// "<pipeline>/<event>".
const startOperationName = "pipeline.start"

// Pending scans the indexed due set, not a high-water mark or completed
// history. Reserve room for both retries and arrivals when both are busy.
func (adapter *Triggers) Pending(ctx context.Context, after event.Sequence, limit int) ([]event.PendingEvent, error) {
	if limit <= 0 || limit > store.MaxQueryLimit {
		limit = store.MaxQueryLimit
	}
	pending := make([]event.PendingEvent, 0, limit)
	now := adapter.clock().UnixMilli()
	for _, retry := range []bool{true, false} {
		n := limit - len(pending)
		if n == 0 {
			break
		}
		due := store.RangeFilter{Column: "trigger_due", Before: int64(1)}
		if retry {
			n = (limit + 1) / 2
			due = store.RangeFilter{Column: "trigger_due", After: int64(0), Before: now + 1}
		}
		page, err := adapter.controller.Scan(ctx, store.ControllerScan{
			Table:   "events",
			Range:   []store.RangeFilter{due, {Column: "publish_sequence", After: int64(after)}},
			OrderBy: []store.Order{{Column: "trigger_due"}, {Column: "publish_sequence"}},
			Limit:   n})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			entry, err := pendingEvent(row)
			if err != nil {
				return nil, err
			}
			pending = append(pending, entry)
		}
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].Sequence < pending[j].Sequence })
	return pending, nil
}

func (adapter *Triggers) Blocked(ctx context.Context, row event.PendingEvent, ref string, pipelineID pipeline.PipelineID) (bool, error) {
	page, err := adapter.scanner.Query(ctx, row.Event.Scope, store.ScanQuery{Table: "events", PendingPipeline: string(pipelineID), TriggerRef: ref,
		Equals: map[string]any{"subject_id": row.Event.SubjectID}, Range: []store.RangeFilter{{Column: "publish_sequence", Before: int64(row.Sequence)}},
		OrderBy: []store.Order{{Column: "publish_sequence"}}, Limit: 1})
	return len(page.Rows) > 0, err
}

func triggerSchedule(row store.Row, due int64, blockers []byte) store.Write {
	return store.Write{Table: "events", ID: textValue(row, "id"), Expect: map[string]any{"trigger_due": intValue(row, "trigger_due"), "publish_sequence": intValue(row, "publish_sequence")},
		Values: map[string]any{"trigger_due": due, "trigger_blockers": blockers}}
}

func (adapter *Triggers) Defer(ctx context.Context, work event.PendingEvent, blocked []pipeline.PipelineID) error {
	row, err := adapter.executor.Read(ctx, work.Event.Scope, "events", string(work.Event.ID))
	if err != nil {
		return err
	}
	now := adapter.clock()
	if intValue(row, "trigger_due") > now.UnixMilli() {
		return nil
	}
	if len(blocked) == 0 {
		blocked = []pipeline.PipelineID{"*"}
	}
	data, err := json.Marshal(blocked)
	if err != nil {
		return err
	}
	_, err = execute(ctx, adapter.executor, work.Event.Scope, store.Unit{Writes: []store.Write{triggerSchedule(row, now.Add(time.Second).UnixMilli(), data)}})
	return err
}

// pendingEvent decodes one committed events row into its durable envelope.
func pendingEvent(row store.Row) (event.PendingEvent, error) {
	envelope := event.Envelope{
		ID:             id.EventID(textValue(row, "id")),
		Type:           event.Type(textValue(row, "type")),
		ReportType:     event.ReportType(textValue(row, "report_type")),
		Source:         event.Source{Kind: event.SourceKind(textValue(row, "source_kind")), PrincipalID: id.PrincipalID(textValue(row, "source_principal"))},
		At:             timeValue(row, "at"),
		Scope:          tenancy.Scope{TenantID: id.TenantID(textValue(row, "tenant_id")), ProjectID: id.ProjectID(textValue(row, "project_id"))},
		SubjectID:      textValue(row, "subject_id"),
		SubjectVersion: versionValue(row, "subject_version"),
		CorrelationID:  textValue(row, "correlation_id"),
		CausationID:    textValue(row, "causation_id"),
		Data:           bytesValue(row, "data"),
	}
	if err := envelope.Validate(); err != nil {
		return event.PendingEvent{}, fault.Wrap(fault.InternalFailure, "a stored event row is not a valid envelope", err)
	}
	return event.PendingEvent{Sequence: event.Sequence(versionValue(row, "publish_sequence")), Event: envelope}, nil
}

// Complete writes the durable event_consumptions marker for one fully settled
// event: consumer "trigger", id = event id, version = the event's durable
// sequence and completed_at from the adapter clock. The event row is read under
// the controller authority first, so the marker always lands in the event's own
// scope and a wrong scope or sequence is refused. Completing the same event
// twice applies nothing and is not an error.
func (adapter *Triggers) Complete(ctx context.Context, unit trigger.CompletionUnit) error {
	if err := unit.Owner.Validate(); err != nil {
		return err
	}
	if err := requireNonEmpty("event id", string(unit.EventID)); err != nil {
		return err
	}
	if unit.Sequence == 0 {
		return fault.New(fault.InvalidInput, "event completion sequence is zero")
	}
	row, err := adapter.controller.Read(ctx, "events", string(unit.EventID))
	if err != nil {
		return err
	}
	owner := tenancy.Scope{TenantID: id.TenantID(textValue(row, "tenant_id")), ProjectID: id.ProjectID(textValue(row, "project_id"))}
	if owner != unit.Owner {
		return fault.New(fault.Forbidden, "event completion scope does not match the event row")
	}
	if sequence := event.Sequence(versionValue(row, "publish_sequence")); sequence != unit.Sequence {
		return fault.New(fault.VersionConflict, "event completion sequence does not match the event row")
	}
	if err := adapter.completionMatches(ctx, unit); err == nil {
		return nil
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		return err
	}
	_, err = execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Writes: []store.Write{triggerSchedule(row, math.MaxInt64, []byte("[]")), {
			Table:  store.EventConsumptionsTable,
			ID:     string(unit.EventID),
			Insert: true,
			Values: map[string]any{
				"consumer":     trigger.CompletionConsumer,
				"completed_at": adapter.clock(),
				"version":      int64(unit.Sequence),
			},
		}},
	})
	if err == nil {
		return nil
	}
	// A concurrent completer may have inserted the same marker between the read
	// and the insert. Re-read and converge on an equal marker.
	if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
		return adapter.completionMatches(ctx, unit)
	}
	return err
}

// completionMatches reads the marker and reports whether it already records this
// exact completion. A missing marker is not_found; a different marker is
// version_conflict.
func (adapter *Triggers) completionMatches(ctx context.Context, unit trigger.CompletionUnit) error {
	row, err := readRow(ctx, adapter.executor, unit.Owner, store.EventConsumptionsTable, string(unit.EventID))
	if err != nil {
		return err
	}
	if textValue(row, "consumer") != trigger.CompletionConsumer || versionValue(row, "version") != uint64(unit.Sequence) {
		return fault.New(fault.VersionConflict, "the event completion marker changed")
	}
	return nil
}

// Select inserts the common receipt of one (pipeline, event) pair in the
// incomplete mode and commits the selection's audit and publication intent. The
// shared Start completes that exact key by compare-and-set. An equal-key retry
// applies nothing and returns the first selection carried by the unit.
//
// The receipt rules let the incomplete insert carry an in-progress result,
// so the exact first selection (YAML, service, inputs, event fingerprint and
// pipeline identity) is durable before admission. Start later overwrites it with
// the final result under the compare-and-set; an equal-key replay returns the
// stored first selection and applies nothing.
func (adapter *Triggers) Select(ctx context.Context, unit trigger.SelectUnit) (trigger.Result, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return trigger.Result{}, err
	}
	if err := requireNonEmpty("pipeline id", string(unit.PipelineID)); err != nil {
		return trigger.Result{}, err
	}
	if err := requireNonEmpty("event id", string(unit.EventID)); err != nil {
		return trigger.Result{}, err
	}
	if unit.Selection.PipelineID != unit.PipelineID || unit.Selection.EventID != unit.EventID {
		return trigger.Result{}, fault.New(fault.InvalidInput, "selection identity does not match the select unit")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return trigger.Result{}, err
	}
	result := trigger.Result{
		ReceiptID: unit.Receipt.ID,
		Status:    trigger.StatusSelected,
		Selection: unit.Selection,
		Receipt:   unit.Receipt,
	}
	record, err := withSelectionResult(unit.Receipt, result)
	if err != nil {
		return trigger.Result{}, err
	}
	locks, err := adapter.versionedLocks(ctx, unit.PipelineID, unit.ExpectedPipelineVersion, unit.ExpectedBindingVersion, unit.Authority)
	if err != nil {
		return trigger.Result{}, err
	}
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:       locks,
		Receipt:     &record,
		ReceiptMode: store.ReceiptInsertIncomplete,
		Audit:       unit.Audit,
		Events:      unit.Events,
	})
	if err != nil {
		return trigger.Result{}, err
	}
	if committed.Replayed {
		// The stored in-progress payload is the FIRST selection; a retry after a
		// definition edit must never replace it with the retrying unit's bytes.
		stored, err := decodeSelectionResult(committed.Receipt.Result)
		if err != nil {
			return trigger.Result{}, err
		}
		stored.Replayed = true
		return stored, nil
	}
	return result, nil
}

// versionedLocks renders the current pipeline/binding version guards and every
// current-authority guard of one selection or start. A stale or revoked
// authority guard is a permanent selection refusal. A refusal for an orphaned
// selection carries zero expected versions and no versioned authority read; the
// non-versioned authority guards still apply.
func (adapter *Triggers) versionedLocks(
	ctx context.Context,
	pipelineID pipeline.PipelineID,
	pipelineVersion, bindingVersion uint64,
	reads []authorize.AuthorityRead,
) ([]store.Lock, error) {
	var locks []store.Lock
	if pipelineVersion != 0 {
		locks = append(locks, pipelineLock(pipelineID, pipelineVersion))
	}
	bindingID := authorityTarget(reads, "binding_version")
	if bindingVersion != 0 {
		if bindingID == "" {
			return nil, fault.New(fault.InvalidInput, "a versioned selection requires its binding authority target")
		}
		locks = append(locks, store.Lock{Table: "resource_bindings", IDs: []string{bindingID}, ExpectVersion: bindingVersion})
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, reads, authorityContext{})
	if err != nil {
		return nil, err
	}
	locks = append(locks, authority...)
	return locks, nil
}

// Start completes the selection's common receipt with the execution/actions and
// queued event, or with a permanent refusal. A completed-receipt replay applies
// nothing and returns the original result; a changed-content completion is
// refused. When a StatusSelected unit's current authority no longer holds, the
// canonical pipeline.start_refused event is committed instead of the queued
// execution and its dispatch effect.
func (adapter *Triggers) Start(ctx context.Context, unit trigger.StartUnit) (trigger.Result, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return trigger.Result{}, err
	}
	if err := requireNonEmpty("pipeline id", string(unit.PipelineID)); err != nil {
		return trigger.Result{}, err
	}
	if err := requireNonEmpty("event id", string(unit.EventID)); err != nil {
		return trigger.Result{}, err
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return trigger.Result{}, err
	}
	if unit.ReceiptMode() != trigger.ReceiptComplete {
		return trigger.Result{}, fault.New(fault.InvalidInput, "a start unit must complete the common receipt")
	}
	if unit.Selection.PipelineID != unit.PipelineID || unit.Selection.EventID != unit.EventID {
		return trigger.Result{}, fault.New(fault.InvalidInput, "selection identity does not match the start unit")
	}
	switch unit.Status {
	case trigger.StatusSelected:
		if len(unit.Events) != 1 || unit.Events[0].Type != event.TypeExecutionQueued {
			return trigger.Result{}, fault.New(fault.InvalidInput, "a selected start must commit exactly one execution.queued event")
		}
	case trigger.StatusRefused:
		if len(unit.Events) != 1 || unit.Events[0].Type != event.TypePipelineStartRefused {
			return trigger.Result{}, fault.New(fault.InvalidInput, "a refused start must commit exactly one pipeline.start_refused event")
		}
	case trigger.StatusDeferred:
		return trigger.Result{}, fault.New(fault.InvalidInput, "a deferred selection is not a start unit")
	default:
		return trigger.Result{}, fault.New(fault.InvalidInput, "unknown start status")
	}
	selected, err := adapter.startSelected(ctx, unit)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && unit.Status == trigger.StatusSelected && permanentAuthorityClass(class) {
			// A colliding execution identity is an internal fault, not a stale
			// authority refusal.
			if class == fault.VersionConflict {
				if _, readErr := readRow(ctx, adapter.executor, unit.Owner, "executions", string(unit.NewExecutionID)); readErr == nil {
					return trigger.Result{}, fault.New(fault.InternalFailure, "the start execution identity already exists")
				}
			}
			return adapter.startRefused(ctx, unit, trigger.RefusalReasonAuthorityRefused)
		}
		return trigger.Result{}, err
	}
	return selected, nil
}

// startSelected commits the queued execution and its admitted actions with the
// completed receipt and the unit's queued event.
func (adapter *Triggers) startSelected(ctx context.Context, unit trigger.StartUnit) (trigger.Result, error) {
	if unit.Status == trigger.StatusRefused {
		return adapter.startRefused(ctx, unit, "")
	}
	if err := requireNonEmpty("execution id", string(unit.NewExecutionID)); err != nil {
		return trigger.Result{}, err
	}
	result := trigger.Result{
		ExecutionID: unit.NewExecutionID,
		ReceiptID:   unit.Receipt.ID,
		Status:      trigger.StatusSelected,
		Selection:   unit.Selection,
		Receipt:     unit.Receipt,
	}
	record, err := withSelectionResult(unit.Receipt, result)
	if err != nil {
		return trigger.Result{}, err
	}
	pipelineVersion := unit.Admission.PipelineVersion
	if pipelineVersion == 0 {
		pipelineVersion = unit.ExpectedPipelineVersion
	}
	plan := executionPlan{
		executionID:     unit.NewExecutionID,
		pipelineID:      unit.PipelineID,
		pipelineVersion: pipelineVersion,
		threadID:        unit.Selection.ThreadID,
		principal:       unit.ExecutionPrincipal,
		startedBy:       unit.Initiator,
		trigger:         triggerMetadata(unit),
		snapshot:        unit.Admission.Snapshot,
		actions:         unit.Admission.Actions,
		at:              unit.At,
	}
	if plan.threadID != "" {
		plan.startedByKind = identity.KindService
	}
	writes, err := plan.writes()
	if err != nil {
		return trigger.Result{}, err
	}
	locks, err := adapter.versionedLocks(ctx, unit.PipelineID, unit.ExpectedPipelineVersion, unit.ExpectedBindingVersion, unit.Authority)
	if err != nil {
		return trigger.Result{}, err
	}
	if unit.Selection.ThreadID != "" {
		threadRow, readErr := adapter.executor.Read(ctx, unit.Owner, "threads", string(unit.Selection.ThreadID))
		if readErr != nil {
			return trigger.Result{}, readErr
		}
		cols, decErr := decodeTaskColumns(threadRow)
		if decErr != nil {
			return trigger.Result{}, decErr
		}
		// A frozen selection cannot move to a different topic. Cancellation
		// and purge are permanent, so settle the receipt and unblock the lane.
		if cols.state == thread.StateCancelled || cols.purgedAt != nil {
			return trigger.Result{}, fault.New(fault.Forbidden, "topic thread is permanently closed")
		}
		if cols.state == thread.StateWaiting {
			return trigger.Result{}, fault.New(fault.DependencyUnavailable, "topic thread is waiting for a reply")
		}
		var activeWriter bool
		var staleWriterLock *store.Lock
		if cols.writerExecutionID != "" {
			wRow, wErr := adapter.executor.Read(ctx, unit.Owner, "executions", string(cols.writerExecutionID))
			if wErr != nil {
				return trigger.Result{}, wErr
			}
			wState := engine.ExecutionState(textValue(wRow, "state"))
			if !wState.Terminal() {
				activeWriter = true
			} else {
				lk := executionStateLock(cols.writerExecutionID, wState)
				staleWriterLock = &lk
			}
		}
		writesWorkRef := unit.Admission.Snapshot.WritesWorkRefEnabled()
		if writesWorkRef && activeWriter {
			// Active writer contention on the topic thread is transient: defer
			// rather than permanently refusing the push as authority_refused.
			return trigger.Result{}, fault.New(
				fault.DependencyUnavailable,
				"thread "+string(unit.Selection.ThreadID)+" already has active writer execution "+string(cols.writerExecutionID),
			)
		}
		history := make([]id.ExecutionID, 0, len(cols.history)+1)
		history = append(history, cols.history...)
		history = append(history, unit.NewExecutionID)
		historyValue, histErr := jsonColumn(history)
		if histErr != nil {
			return trigger.Result{}, histErr
		}
		taskExpect := map[string]any{
			"state":               string(cols.state),
			"purged_at":           nil,
			"lifecycle_version":   int64(cols.lifecycleVersion),
			"writer_execution_id": nullableText(string(cols.writerExecutionID)),
		}
		taskValues := map[string]any{
			"lifecycle_version": int64(cols.lifecycleVersion + 1),
			"execution_history": historyValue,
			"last_activity_at":  unit.At,
		}
		parallel := activeWriter
		if !writesWorkRef && !activeWriter && cols.currentExecution != "" {
			current, err := adapter.executor.Read(ctx, unit.Owner, "executions", string(cols.currentExecution))
			if err != nil {
				return trigger.Result{}, err
			}
			state := engine.ExecutionState(textValue(current, "state"))
			locks = append(locks, executionStateLock(cols.currentExecution, state))
			parallel = !state.Terminal()
		}
		if writesWorkRef {
			taskValues["writer_execution_id"] = string(unit.NewExecutionID)
		}
		if !parallel {
			taskValues["current_execution_id"] = string(unit.NewExecutionID)
			taskValues["pipeline_id"] = string(unit.PipelineID)
			taskValues["initiator_id"] = string(unit.Initiator)
			taskValues["inputs"], err = jsonColumn(unit.Admission.Snapshot.Inputs)
			if err != nil {
				return trigger.Result{}, err
			}
		}
		locks = append(locks, store.Lock{
			Table:  "threads",
			IDs:    []string{string(unit.Selection.ThreadID)},
			Expect: taskExpect,
		})
		if staleWriterLock != nil {
			locks = append(locks, *staleWriterLock)
		}
		writes = append([]store.Write{taskWrite(unit.Selection.ThreadID, taskExpect, taskValues)}, writes...)
	}
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:         locks,
		Writes:        writes,
		Receipt:       &record,
		ReceiptMode:   store.ReceiptComplete,
		ReceiptExpect: &store.ReceiptExpect{ContentHash: unit.Receipt.ContentHash},
		Audit:         unit.Audit,
		Events:        unit.Events,
	})
	if err != nil {
		return trigger.Result{}, err
	}
	return adapter.completedResult(committed, result)
}

// startRefused completes the receipt with a permanent refusal and the canonical
// pipeline.start_refused event. No execution, action or queued event is
// committed.
func (adapter *Triggers) startRefused(ctx context.Context, unit trigger.StartUnit, reason trigger.RefusalReason) (trigger.Result, error) {
	result := trigger.Result{
		Status:    trigger.StatusRefused,
		Selection: unit.Selection,
		Receipt:   unit.Receipt,
	}
	record, err := withSelectionResult(unit.Receipt, result)
	if err != nil {
		return trigger.Result{}, err
	}
	events := unit.Events
	if reason != "" {
		eventID, err := adapter.newEventID()
		if err != nil {
			return trigger.Result{}, err
		}
		refusal, err := trigger.NewStartRefusedEvent(eventID, unit.Owner, unit.Selection, unit.ExpectedPipelineVersion, reason, unit.Initiator, unit.At)
		if err != nil {
			return trigger.Result{}, err
		}
		events = []event.Envelope{refusal}
	}
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Receipt:       &record,
		ReceiptMode:   store.ReceiptComplete,
		ReceiptExpect: &store.ReceiptExpect{ContentHash: unit.Receipt.ContentHash},
		Audit:         unit.Audit,
		Events:        events,
	})
	if err != nil {
		// When Select refused on current authority (for example, a disabled or
		// unprivileged automatic service), no incomplete receipt was inserted.
		// Commit the refusal receipt and its pipeline.start_refused event via
		// ReceiptInsert so the refusal is durable and queryable via event.read
		// instead of stalling the processor indefinitely.
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict && reason == "" {
			committed, err = execute(ctx, adapter.executor, unit.Owner, store.Unit{
				Receipt:     &record,
				ReceiptMode: store.ReceiptInsert,
				Audit:       unit.Audit,
				Events:      events,
			})
		}
		if err != nil {
			return trigger.Result{}, err
		}
	}
	return adapter.completedResult(committed, result)
}

// triggerMetadata builds the credential-free push-trigger provenance persisted
// in executions.snapshot for one push-started execution.
func triggerMetadata(unit trigger.StartUnit) *snapshotdoc.TriggerMetadata {
	if unit.EventID == "" {
		return nil
	}
	repo := string(unit.Selection.Repository)
	if repo == "" {
		repo = unit.Selection.Inputs[id.InputKey("repository")]
	}
	ref := unit.Selection.Ref
	if ref == "" {
		ref = unit.Selection.Inputs[id.InputKey("ref")]
	}
	commit := unit.Selection.Commit
	if commit == "" {
		commit = unit.Selection.Inputs[id.InputKey("commit")]
	}
	previous := unit.Selection.PreviousCommit
	if previous == "" {
		previous = unit.Selection.Inputs[id.InputKey("previous_commit")]
	}
	return &snapshotdoc.TriggerMetadata{
		EventID:        unit.EventID,
		Repository:     repo,
		Ref:            ref,
		Commit:         commit,
		PreviousCommit: previous,
	}
}

// withSelectionResult stores the common-receipt result envelope, which carries
// the exact first-selected YAML bytes beside the trigger result.
func withSelectionResult(record receipt.Record, result trigger.Result) (receipt.Record, error) {
	encoded, err := encodeSelectionResult(result)
	if err != nil {
		return receipt.Record{}, err
	}
	record.Result = encoded
	return record, nil
}

// completedResult returns the committed or replayed start result.
func (adapter *Triggers) completedResult(committed store.UnitResult, result trigger.Result) (trigger.Result, error) {
	if !committed.Replayed {
		return result, nil
	}
	replayed, err := decodeSelectionResult(committed.Receipt.Result)
	if err != nil {
		return trigger.Result{}, err
	}
	replayed.Replayed = true
	return replayed, nil
}

// permanentAuthorityClass reports whether one authority-lock fault is a
// permanent current-authority refusal that must be recorded as a start refusal
// instead of retried forever. An unmappable check (invalid_input) is a
// programming error, not a recorded refusal.
func permanentAuthorityClass(class fault.Class) bool {
	switch class {
	case fault.Forbidden, fault.NotFound, fault.VersionConflict:
		return true
	default:
		return false
	}
}

// authorityTarget returns the target identity of one authority check, if the
// unit carries it.
func authorityTarget(reads []authorize.AuthorityRead, check string) string {
	for _, read := range reads {
		if string(read.Check) == check && read.TargetID != "" {
			return read.TargetID
		}
	}
	return ""
}

// Lookup reads the persisted first selection for one (pipeline, event) pair.
// The selection is the common receipt: Select inserted it and Start completes
// the same identity. Lookup never consults a current definition or binding, so
// an edited definition cannot rebuild an existing selection. The receipt
// identity also carries the selecting principal; if more than one principal
// committed a receipt for the same caller key, the earliest committed row is
// the first selection.
func (adapter *Triggers) Lookup(ctx context.Context, scope tenancy.Scope, pipelineID pipeline.PipelineID, eventID id.EventID) (trigger.Result, bool, error) {
	if err := validProjectScope(scope); err != nil {
		return trigger.Result{}, false, err
	}
	if err := requireNonEmpty("pipeline id", string(pipelineID)); err != nil {
		return trigger.Result{}, false, err
	}
	if err := requireNonEmpty("event id", string(eventID)); err != nil {
		return trigger.Result{}, false, err
	}
	page, err := adapter.scanner.Query(ctx, scope, store.ScanQuery{
		Table: "receipts",
		Equals: map[string]any{
			"operation":  startOperationName,
			"caller_key": selectionCallerKey(pipelineID, eventID),
		},
		OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return trigger.Result{}, false, err
	}
	if len(page.Rows) == 0 {
		return trigger.Result{}, false, nil
	}
	if len(bytesValue(page.Rows[0], "result")) == 0 {
		// An incomplete receipt may carry no payload; then there is no durable
		// first selection to return.
		return trigger.Result{}, false, nil
	}
	result, err := decodeSelection(page.Rows[0])
	if err != nil {
		return trigger.Result{}, false, err
	}
	if result.Selection.PipelineID != pipelineID || result.Selection.EventID != eventID {
		return trigger.Result{}, false, fault.New(fault.InternalFailure, "a stored selection receipt does not match its caller key")
	}
	result.Replayed = true
	return result, true, nil
}

// Unfinished lists every persisted selection of one event that still has no
// durable result, including a selection whose current definition or binding no
// longer exists. The processor resumes or refuses each one before it advances
// the event cursor.
func (adapter *Triggers) Unfinished(ctx context.Context, scope tenancy.Scope, eventID id.EventID) ([]trigger.Result, error) {
	if err := validProjectScope(scope); err != nil {
		return nil, err
	}
	if err := requireNonEmpty("event id", string(eventID)); err != nil {
		return nil, err
	}
	rows, err := scanAll(ctx, adapter.scanner, scope, store.ScanQuery{
		Table:           "receipts",
		UnfinishedEvent: string(eventID),
		Equals:          map[string]any{"operation": startOperationName},
		OrderBy:         []store.Order{{Column: "created_at"}, {Column: "id"}},
		Limit:           store.MaxQueryLimit,
	})
	if err != nil {
		return nil, err
	}
	unfinished := make([]trigger.Result, 0, len(rows))
	for _, row := range rows {
		// Only an incomplete receipt can be an unfinished selection. An
		// ordinary pipeline.start receipt (the bare execution.StartResult JSON)
		// is completed at insert and shares this operation name, so it must be
		// skipped before its result is decoded as a trigger selection.
		if row.Values["completed_at"] != nil {
			continue
		}
		if len(bytesValue(row, "result")) == 0 {
			continue
		}
		result, err := decodeSelection(row)
		if err != nil {
			return nil, err
		}
		if result.Selection.EventID != eventID {
			continue
		}
		if result.Status != trigger.StatusSelected || result.ExecutionID != "" {
			continue
		}
		result.Replayed = true
		unfinished = append(unfinished, result)
	}
	sort.SliceStable(unfinished, func(left, right int) bool {
		return unfinished[left].Selection.PipelineID < unfinished[right].Selection.PipelineID
	})
	return unfinished, nil
}

// selectionCallerKey is the declared receipt caller key of one selection.
func selectionCallerKey(pipelineID pipeline.PipelineID, eventID id.EventID) string {
	return string(pipelineID) + "/" + string(eventID)
}

// selectionRecord is the durable common-receipt result shape. trigger.Selection
// keeps its exact admitted YAML bytes out of JSON (json:"-"), so the adapter
// stores them beside the result and rebuilds the selection on read. Without this
// envelope an edited or deleted definition could not be replayed exactly.
type selectionRecord struct {
	Result trigger.Result `json:"result"`
	YAML   []byte         `json:"yaml"`
}

// encodeSelectionResult renders one common selection receipt result.
func encodeSelectionResult(result trigger.Result) ([]byte, error) {
	encoded, err := json.Marshal(selectionRecord{Result: result, YAML: result.Selection.YAML})
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "selection result cannot be encoded", err)
	}
	return encoded, nil
}

// decodeSelectionResult reads one common selection receipt result and restores
// the exact first-selected YAML bytes.
func decodeSelectionResult(raw []byte) (trigger.Result, error) {
	if len(raw) == 0 {
		return trigger.Result{}, fault.New(fault.InternalFailure, "a stored selection receipt has no durable result")
	}
	var record selectionRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return trigger.Result{}, fault.Wrap(fault.InternalFailure, "a stored selection receipt result is not readable", err)
	}
	if !record.Result.Status.Valid() {
		return trigger.Result{}, fault.New(fault.InternalFailure, "a stored selection receipt has an unknown status")
	}
	record.Result.Selection.YAML = record.YAML
	return record.Result, nil
}

// decodeSelection decodes one pipeline.start receipt result. An unreadable or
// empty durable decision is an internal failure, never an absent selection.
func decodeSelection(row store.Row) (trigger.Result, error) {
	return decodeSelectionResult(bytesValue(row, "result"))
}

// compile-time proof that the pipeline admission service already satisfies the
// trigger admission seam; it is not a store adapter and needs no duplicate.
var (
	_ trigger.AdmissionPort   = (*pipeline.AdmissionService)(nil)
	_ trigger.TopicThreadPort = (*Triggers)(nil)
)

// FindOrOpenTopicThread atomically finds the single open thread matching topic
// in scope or creates one under the threads_open_topic partial unique index
// (WHERE settled_at IS NULL AND topic_kind IS NOT NULL). Concurrent callers
// converge on the single open winner; once a prior thread settles, a later
// call for the same topic opens a fresh thread cleanly.
func (adapter *Triggers) FindOrOpenTopicThread(
	ctx context.Context,
	scope tenancy.Scope,
	topic trigger.TopicKey,
	title string,
	initiator id.PrincipalID,
	resourceID string,
	workRef string,
) (id.ThreadID, bool, error) {
	if err := validProjectScope(scope); err != nil {
		return "", false, err
	}
	if err := topic.Validate(); err != nil {
		return "", false, err
	}
	findOpen := func() (id.ThreadID, bool, error) {
		page, err := adapter.scanner.Query(ctx, scope, store.ScanQuery{
			Table: "threads",
			Equals: map[string]any{
				"topic_kind": topic.Kind,
				"topic_key":  topic.Key,
			},
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return "", false, err
		}
		for _, row := range page.Rows {
			if row.Values["settled_at"] == nil {
				st := thread.State(textValue(row, "state"))
				if st == thread.StateOpen || st == thread.StateWaiting {
					return id.ThreadID(textValue(row, "id")), true, nil
				}
			}
		}
		return "", false, nil
	}

	if existing, found, err := findOpen(); err != nil {
		return "", false, err
	} else if found {
		return existing, false, nil
	}

	evID, err := adapter.newEventID()
	if err != nil {
		return "", false, err
	}
	newID := id.ThreadID("thr-" + string(evID))
	now := adapter.clock().UTC()
	if strings.TrimSpace(title) == "" {
		title = topic.Kind + ": " + workRef
	}
	if _, err := adapter.executor.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(newID),
			Insert: true,
			Values: map[string]any{
				"content_version":        int64(1),
				"lifecycle_version":      int64(1),
				"state":                  string(thread.StateOpen),
				"next_admission_seq":     int64(0),
				"plan_revision":          int64(0),
				"work_revision":          int64(0),
				"last_activity_at":       now,
				"initiator_id":           string(initiator),
				"title":                  title,
				"topic_kind":             topic.Kind,
				"topic_key":              topic.Key,
				"repository_resource_id": nullableText(resourceID),
				"work_ref":               nullableText(workRef),
				"created_at":             now,
			},
		}},
	}); err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			// Another concurrent replica won the threads_open_topic unique race; adopt the winner!
			if winner, found, findErr := findOpen(); findErr == nil && found {
				return winner, false, nil
			}
		}
		return "", false, err
	}
	return newID, true, nil
}

// SettleTopicThreadIfCausal settles the currently open thread for topic in
// scope when outcomeSucceeded is true and eventOccurredAt is causally newer
// than the thread's last_activity_at (enforced by trigger.ShouldSettleTopicOnOutcome).
// Returns (threadID, settled, err); delayed older events return settled=false
// without modifying the thread.
func (adapter *Triggers) SettleTopicThreadIfCausal(
	ctx context.Context,
	scope tenancy.Scope,
	topic trigger.TopicKey,
	eventOccurredAt time.Time,
	outcomeSucceeded bool,
	reason string,
) (id.ThreadID, bool, error) {
	if err := validProjectScope(scope); err != nil {
		return "", false, err
	}
	if err := topic.Validate(); err != nil {
		return "", false, err
	}
	page, err := adapter.scanner.Query(ctx, scope, store.ScanQuery{
		Table: "threads",
		Equals: map[string]any{
			"topic_kind": topic.Kind,
			"topic_key":  topic.Key,
		},
		OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return "", false, err
	}
	for _, row := range page.Rows {
		if row.Values["settled_at"] != nil {
			continue
		}
		st := thread.State(textValue(row, "state"))
		if st != thread.StateOpen && st != thread.StateWaiting {
			continue
		}
		tid := id.ThreadID(textValue(row, "id"))
		lastActivity := timeValue(row, "last_activity_at")
		if lastActivity.IsZero() {
			lastActivity = timeValue(row, "created_at")
		}
		if !trigger.ShouldSettleTopicOnOutcome(lastActivity, eventOccurredAt, outcomeSucceeded) {
			return tid, false, nil
		}
		// Never settle across nonterminal executions or active turns.
		execPage, execErr := adapter.scanner.Query(ctx, scope, store.ScanQuery{
			Table:  "executions",
			Equals: map[string]any{"thread_id": string(tid)},
			Limit:  store.MaxQueryLimit,
		})
		if execErr != nil {
			return tid, false, execErr
		}
		for _, er := range execPage.Rows {
			if !engine.ExecutionState(textValue(er, "state")).Terminal() {
				return tid, false, nil
			}
		}
		turnPage, turnErr := adapter.scanner.Query(ctx, scope, store.ScanQuery{
			Table:  store.TurnsTable,
			Equals: map[string]any{"thread_id": string(tid)},
			Limit:  store.MaxQueryLimit,
		})
		if turnErr != nil {
			return tid, false, turnErr
		}
		for _, tr := range turnPage.Rows {
			tst := textValue(tr, "state")
			if tst == "queued" || tst == "running" {
				return tid, false, nil
			}
		}
		now := adapter.clock().UTC()
		lifecycleVer := versionValue(row, "lifecycle_version")
		writerExecID := textValue(row, "writer_execution_id")
		settledReason := strings.TrimSpace(reason)
		if settledReason == "" {
			settledReason = "topic_outcome_succeeded"
		}
		expect := map[string]any{
			"lifecycle_version":   int64(lifecycleVer),
			"settled_at":          nil,
			"writer_execution_id": nullableText(writerExecID),
		}
		_, err := adapter.executor.Execute(ctx, scope, store.Unit{
			Locks: []store.Lock{{
				Table:  "threads",
				IDs:    []string{string(tid)},
				Expect: expect,
			}},
			Writes: []store.Write{taskWrite(tid, expect, map[string]any{
				"state":               string(thread.StateDone),
				"lifecycle_version":   int64(lifecycleVer + 1),
				"writer_execution_id": nil,
				"settled_at":          now,
				"settled_reason":      settledReason,
				"last_activity_at":    now,
			})},
		})
		if err != nil {
			return tid, false, err
		}
		return tid, true, nil
	}
	return "", false, nil
}
