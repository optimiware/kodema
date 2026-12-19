package work

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"time"

	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// defaultHistoryLimit is the history page size when the caller asks for zero.
const defaultHistoryLimit = 50

// executionPlan is one queued execution plus its ordered admitted actions.
type executionPlan struct {
	executionID     id.ExecutionID
	pipelineID      pipeline.PipelineID
	pipelineVersion uint64
	threadID        id.ThreadID
	principal       id.PrincipalID
	startedBy       id.PrincipalID
	startedByKind   identity.PrincipalKind
	trigger         *snapshotdoc.TriggerMetadata
	snapshot        pipeline.Snapshot
	actions         []pipeline.AdmittedAction
	at              time.Time
}

// writes renders the queued execution row and every admitted action row through
// the shared snapshot document codec, so a task or trigger start round-trips
// through the Kernel engine exactly like a thread-free execution start.
func (plan executionPlan) writes() ([]store.Write, error) {
	if err := requireNonEmpty("execution id", string(plan.executionID)); err != nil {
		return nil, err
	}
	if err := requireNonEmpty("execution principal", string(plan.principal)); err != nil {
		return nil, err
	}
	if plan.at.IsZero() {
		return nil, fault.New(fault.InvalidInput, "execution commit time is zero")
	}
	document, err := snapshotdoc.Encode(snapshotdoc.Admitted{
		PipelineID:      plan.pipelineID,
		PipelineVersion: plan.pipelineVersion,
		Snapshot:        plan.snapshot,
		Actions:         plan.actions,
		StartedBy:       plan.startedBy,
		StartedByKind:   plan.startedByKind,
		Trigger:         plan.trigger,
	})
	if err != nil {
		return nil, err
	}
	actions, err := snapshotdoc.ActionRows(plan.executionID, plan.actions)
	if err != nil {
		return nil, err
	}
	digest := plan.snapshot.YAMLSHA256
	writes := []store.Write{{
		Table:  "executions",
		ID:     string(plan.executionID),
		Insert: true,
		Values: map[string]any{
			"pipeline_id":      nullableText(string(plan.pipelineID)),
			"thread_id":        nullableText(string(plan.threadID)),
			"principal_id":     string(plan.principal),
			"state":            string(engine.ExecutionQueued),
			"version":          int64(1),
			"yaml_sha256":      digest[:],
			"snapshot":         document,
			"token_nonce":      nil,
			"token_expires_at": nil,
			"workspace_id":     string(snapshotdoc.DeriveWorkspaceID(plan.executionID)),
			"created_at":       plan.at,
		},
	}}
	for _, action := range actions {
		writes = append(writes, store.Write{
			Table:  "actions",
			ID:     action.ID,
			Insert: true,
			Values: action.Values,
		})
	}
	return writes, nil
}

// taskWrite renders one guarded tasks update. The tasks table has no single
// version column, so every update carries an explicit Expect guard.
func taskWrite(identity id.ThreadID, expect map[string]any, values map[string]any) store.Write {
	return store.Write{Table: "threads", ID: string(identity), Expect: expect, Values: values}
}

// taskLock renders one guarded tasks lock.
func taskLock(identity id.ThreadID, expect map[string]any) store.Lock {
	return store.Lock{Table: "threads", IDs: []string{string(identity)}, Expect: expect}
}

// pipelineLock renders one guarded pipelines lock.
func pipelineLock(identity pipeline.PipelineID, version uint64) store.Lock {
	return store.Lock{Table: "pipelines", IDs: []string{string(identity)}, ExpectVersion: version}
}

// executionLock renders one guarded executions lock.
func executionLock(identity id.ExecutionID, version uint64) store.Lock {
	return store.Lock{Table: "executions", IDs: []string{string(identity)}, ExpectVersion: version}
}

// executionStateLock renders one guarded executions lock pinning the observed
// state (useful for terminal executions whose version may advance during
// post-terminal cleanup).
func executionStateLock(identity id.ExecutionID, state engine.ExecutionState) store.Lock {
	return store.Lock{Table: "executions", IDs: []string{string(identity)}, Expect: map[string]any{"state": string(state)}}
}

// executionWritesWorkRefEnabled decodes whether the execution's immutable
// snapshot permits writing the thread work_ref. Legacy or absent snapshots
// default conservatively to true.
func (adapter *Task) executionWritesWorkRefEnabled(ctx context.Context, scope tenancy.Scope, identity id.ExecutionID) (bool, error) {
	row, err := readRow(ctx, adapter.executor, scope, "executions", string(identity))
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return true, nil
		}
		return false, err
	}
	raw := bytesValue(row, "snapshot")
	if len(raw) == 0 {
		return true, nil
	}
	admitted, err := snapshotdoc.Decode(raw)
	if err != nil {
		return false, err
	}
	return admitted.Snapshot.WritesWorkRefEnabled(), nil
}

// taskColumns is the decoded durable task conversation.
type taskColumns struct {
	parentID          id.ThreadID
	contentVersion    uint64
	lifecycleVersion  uint64
	state             thread.State
	title             string
	description       string
	metadata          map[string]string
	inputs            map[id.InputKey]string
	history           []id.ExecutionID
	threadArchiveRefs []thread.ThreadArchiveStage
	pipelineID        pipeline.PipelineID
	currentExecution  id.ExecutionID
	writerExecutionID id.ExecutionID
	settledAt         *time.Time
	settledReason     string
	lastActivityAt    *time.Time
	purgedAt          *time.Time
	topicKind         string
	topicKey          string
	pin               coding.Pin
	initiator         id.PrincipalID
	question          *thread.Question
}

// readTaskRow reads and decodes one scoped tasks row.
func (adapter *Task) readTaskRow(ctx context.Context, scope tenancy.Scope, identity id.ThreadID) (store.Row, error) {
	if err := validProjectScope(scope); err != nil {
		return store.Row{}, err
	}
	if err := requireNonEmpty("task id", string(identity)); err != nil {
		return store.Row{}, err
	}
	return readRow(ctx, adapter.executor, scope, "threads", string(identity))
}

func (adapter *Task) ReadCodingFence(ctx context.Context, scope tenancy.Scope, identity id.ThreadID) (store.CodingFence, error) {
	return readers.ReadCodingFence(ctx, adapter.executor, scope, identity)
}

func (adapter *Task) ReadThreadReceipt(ctx context.Context, key receipt.Key, content receipt.Content, kind identity.PrincipalKind) ([]byte, error) {
	lookup, err := readers.NewReceiptLookup(adapter.scanner)
	if err != nil {
		return nil, err
	}
	record, found, err := lookup.Lookup(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	op, ok := authorize.LookupOperation(authorize.OperationName(key.Operation))
	if !ok {
		return nil, fault.New(fault.InternalFailure, "unknown thread receipt operation")
	}
	read := authorize.AuthorityRead{Operation: op.Name, Required: thread.ReplayGrant(op.Requires, kind), Check: authorize.CheckMembership,
		PrincipalID: key.PrincipalID, Scope: tenancy.Scope{TenantID: key.TenantID, ProjectID: key.ProjectID}}
	if _, err := authorityLocks(ctx, adapter.executor, adapter.scanner, []authorize.AuthorityRead{read}, authorityContext{}); err != nil {
		return nil, err
	}
	hash, err := receipt.Fingerprint(content)
	if err != nil {
		return nil, err
	}
	if outcome, err := receipt.Match(&record, receipt.Record{Key: key, ContentHash: hash}); err != nil || outcome != receipt.OutcomeReplay {
		return nil, err
	}
	if len(record.Result) == 0 {
		return nil, fault.New(fault.InternalFailure, "missing thread receipt result")
	}
	return record.Result, nil
}

// Guard the complete mutation, including a create's own insert, before the
// executor begins its receipt-first transaction. Guards perform no I/O.
func (adapter *Task) admit(ctx context.Context, scope tenancy.Scope, guard thread.AdmissionGuard, unit store.Unit) (store.UnitResult, error) {
	if guard != nil {
		if err := guard(&unit); err != nil {
			return store.UnitResult{}, err
		}
		// The starter or respondent can also be the enforcing service.
		// Membership locks must not upgrade #175's shared FK-safe locks.
		for i, lock := range unit.Locks {
			if (lock.Table == "services" || lock.Table == "resources") && lock.ExpectBindingCount == 0 {
				unit.Locks[i].ReferenceOnly = true
			}
		}
	}
	return execute(ctx, adapter.executor, scope, unit)
}

// decodeTaskColumns decodes the durable columns of one tasks row.
func decodeTaskColumns(row store.Row) (taskColumns, error) {
	pin, err := readers.CodingPin(row)
	if err != nil {
		return taskColumns{}, err
	}
	columns := taskColumns{
		parentID:          id.ThreadID(textValue(row, "parent_id")),
		contentVersion:    versionValue(row, "content_version"),
		lifecycleVersion:  versionValue(row, "lifecycle_version"),
		state:             thread.State(textValue(row, "state")),
		title:             textValue(row, "title"),
		description:       textValue(row, "description"),
		pipelineID:        pipeline.PipelineID(textValue(row, "pipeline_id")),
		currentExecution:  id.ExecutionID(textValue(row, "current_execution_id")),
		writerExecutionID: id.ExecutionID(textValue(row, "writer_execution_id")),
		settledReason:     textValue(row, "settled_reason"),
		topicKind:         textValue(row, "topic_kind"),
		topicKey:          textValue(row, "topic_key"),
		pin:               pin,
		initiator:         id.PrincipalID(textValue(row, "initiator_id")),
	}
	if ts := timeValue(row, "settled_at"); !ts.IsZero() {
		columns.settledAt = &ts
	}
	if ts := timeValue(row, "last_activity_at"); !ts.IsZero() {
		columns.lastActivityAt = &ts
	}
	if ts := timeValue(row, "purged_at"); !ts.IsZero() {
		columns.purgedAt = &ts
	}
	metadata, err := decodeJSON[map[string]string](bytesValue(row, "metadata"))
	if err != nil {
		return taskColumns{}, err
	}
	columns.metadata = metadata
	inputs, err := decodeJSON[map[id.InputKey]string](bytesValue(row, "inputs"))
	if err != nil {
		return taskColumns{}, err
	}
	columns.inputs = inputs
	history, err := decodeJSON[[]id.ExecutionID](bytesValue(row, "execution_history"))
	if err != nil {
		return taskColumns{}, err
	}
	columns.history = history
	archiveRefs, err := decodeJSON[[]thread.ThreadArchiveStage](bytesValue(row, "thread_archive_refs"))
	if err != nil {
		return taskColumns{}, err
	}
	columns.threadArchiveRefs = archiveRefs
	if questionID := textValue(row, "question_id"); questionID != "" {
		selection, err := decodeJSON[*thread.Continuation](bytesValue(row, "question_selection"))
		if err != nil {
			return taskColumns{}, err
		}
		assignment, err := decodeJSON[request.Assignment](bytesValue(row, "question_assignment"))
		if err != nil {
			return taskColumns{}, err
		}
		references, err := decodeJSON[[]string](bytesValue(row, "question_references"))
		if err != nil {
			return taskColumns{}, err
		}
		columns.question = &thread.Question{
			Selection:  selection,
			ID:         thread.QuestionID(questionID),
			Body:       textValue(row, "question_body"),
			Assignment: assignment,
			References: references,
			Version:    versionValue(row, "question_version"),
			AskedBy:    id.PrincipalID(textValue(row, "question_asked_by")),
			At:         timeValue(row, "question_at"),
		}
	}
	return columns, nil
}

// taskValue shapes one decoded task row as the capability value.
func taskValue(identity id.ThreadID, scope tenancy.Scope, columns taskColumns, messages []thread.Message) thread.Thread {
	return thread.Thread{
		ID:                identity,
		ParentID:          columns.parentID,
		Scope:             scope,
		Title:             columns.title,
		Description:       columns.description,
		Metadata:          columns.metadata,
		Messages:          messages,
		ThreadArchiveRefs: columns.threadArchiveRefs,
		ContentVersion:    columns.contentVersion,
		LifecycleVersion:  columns.lifecycleVersion,
		State:             columns.state,
		SelectedPipeline:  columns.pipelineID,
		Inputs:            columns.inputs,
		Initiator:         columns.initiator,
		ExecutionHistory:  columns.history,
		CurrentExecution:  columns.currentExecution,
		WriterExecutionID: columns.writerExecutionID,
		SettledAt:         columns.settledAt,
		SettledReason:     columns.settledReason,
		LastActivityAt:    columns.lastActivityAt,
		PurgedAt:          columns.purgedAt,
		TopicKind:         columns.topicKind,
		TopicKey:          columns.topicKey,
		Pin:               columns.pin,
		Question:          columns.question,
	}
}

// lifecycleMessageID derives a deterministic, bounded thread_messages row
// identity prefixed with the zero-padded committed lifecycle version so
// thread.ask and thread.reply messages preserve causal order in (at, id) scans
// even when two transitions share the same timestamp.
func lifecycleMessageID(lifecycleVersion uint64, kind string, receiptID id.ReceiptID) string {
	sum := sha256.Sum256([]byte("task-message:" + kind + ":" + string(receiptID)))
	return fmt.Sprintf("msg-l%020d-%s", lifecycleVersion, hex.EncodeToString(sum[:16]))
}

// commentMessageID derives a deterministic, bounded thread_messages row identity
// prefixed with the zero-padded committed content version so same-timestamp
// thread.comment appends preserve causal order in (at, id) scans.
func commentMessageID(contentVersion uint64, receiptID id.ReceiptID) string {
	sum := sha256.Sum256([]byte("task-message:comment:" + string(receiptID)))
	return fmt.Sprintf("msg-c%020d-%s", contentVersion, hex.EncodeToString(sum[:16]))
}

// legacyQuestionMessageID derives a deterministic, bounded thread_messages row
// identity for backfilling an unanswered question that predates Ask writing to
// thread_messages directly. Using the question's committed lifecycle version
// orders it before the reply committed at lifecycleVersion+1 when both share a
// timestamp.
func legacyQuestionMessageID(questionLifecycleVersion uint64, receiptID id.ReceiptID) string {
	return lifecycleMessageID(questionLifecycleVersion, "legacy-ask", receiptID)
}

// messagesContainQuestion reports whether the durable thread_messages rows
// already contain a message matching the outstanding question.
func messagesContainQuestion(messages []thread.Message, question *thread.Question) bool {
	if question == nil {
		return false
	}
	for _, message := range messages {
		if message.Author == question.AskedBy &&
			message.At.Equal(question.At) &&
			message.Body == question.Body &&
			slices.Equal(message.References, question.References) {
			return true
		}
	}
	return false
}

// messages reads every thread_messages row of one task in (at, id) order.
func (adapter *Task) messages(ctx context.Context, scope tenancy.Scope, identity id.ThreadID) ([]thread.Message, error) {
	rows, err := scanAll(ctx, adapter.scanner, scope, store.ScanQuery{
		Table:   "thread_messages",
		Equals:  map[string]any{"thread_id": string(identity)},
		OrderBy: []store.Order{{Column: "at"}, {Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return nil, err
	}
	messages := make([]thread.Message, 0, len(rows))
	for _, row := range rows {
		references, err := decodeJSON[[]string](bytesValue(row, "refs"))
		if err != nil {
			return nil, err
		}
		messages = append(messages, thread.Message{
			Author:     id.PrincipalID(textValue(row, "author_id")),
			At:         timeValue(row, "at"),
			Body:       textValue(row, "body"),
			References: references,
		})
	}
	return messages, nil
}

// discardStagedOutputsExcluding clears the staged output of every action row
// the Kernel commit does not already clear. The Kernel plan owns the primary
// action and every pending cancellation, so their staged-output columns are
// cleared on that same guarded write; issuing a second update for the same row
// would conflict with the plan's own version guard. Every other action is
// discarded with one guarded update.
func (adapter *Task) discardStagedOutputsExcluding(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID, planned []store.Write) ([]store.Write, error) {
	rows, err := scanAll(ctx, adapter.scanner, scope, store.ScanQuery{
		Table:   "actions",
		Equals:  map[string]any{"execution_id": string(executionID)},
		OrderBy: []store.Order{{Column: "index"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return nil, err
	}
	plannedActions := make(map[string]int, len(planned))
	for position, write := range planned {
		if write.Table == "actions" {
			plannedActions[write.ID] = position
		}
	}
	var writes []store.Write
	for _, row := range rows {
		if !boolValue(row, "staged_outputs_set") && len(bytesValue(row, "staged_outputs")) == 0 {
			continue
		}
		identity := textValue(row, "id")
		if position, ok := plannedActions[identity]; ok {
			planned[position].Values["staged_outputs"] = nil
			planned[position].Values["staged_outputs_set"] = false
			continue
		}
		writes = append(writes, store.Write{
			Table:         "actions",
			ID:            identity,
			ExpectVersion: versionValue(row, "version"),
			Values: map[string]any{
				"staged_outputs":     nil,
				"staged_outputs_set": false,
			},
		})
	}
	return writes, nil
}

// cancellationPlanFor validates and maps a Kernel cancel commit for one
// explicit execution pointer belonging to a thread onto the same atomic store
// unit. It NEVER writes executions.state directly:
//
//   - a live predecessor must carry the Kernel cancel commit, which is mapped
//     by the execution adapter's PlanScopedCommit (execution state, credential,
//     primary action, pending cancellations and cleanup progress);
//   - a terminal predecessor is preserved: the unit pins only its version so a
//     concurrent change refuses the task operation, and writes nothing on the
//     execution, action or credential rows;
//   - a unit that declares an expected execution version but carries no commit
//     for a live predecessor is invalid_input.
func (adapter *Task) cancellationPlanFor(
	ctx context.Context,
	scope tenancy.Scope,
	pointer id.ExecutionID,
	expectedExecutionVersion uint64,
	commit *flow.Commit,
	credential *token.Credential,
) ([]store.Lock, []store.Write, error) {
	if pointer == "" {
		if err := thread.ValidateCancellationCommit(expectedExecutionVersion, "", engine.Execution{}, commit); err != nil {
			return nil, nil, err
		}
		return nil, nil, nil
	}
	pre, err := executionstore.New(adapter.executor, adapter.scanner).Load(ctx, scope, pointer)
	if err != nil {
		// A lost-response retry whose predecessor is no longer readable is
		// accepted only as "no aggregate" when the unit declares no version and
		// carries no commit; anything else fails closed with the reader's class.
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound && commit == nil && expectedExecutionVersion == 0 {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	if err := thread.ValidateCancellationCommit(expectedExecutionVersion, pointer, pre, commit); err != nil {
		return nil, nil, err
	}
	if commit == nil {
		return []store.Lock{executionLock(pointer, expectedExecutionVersion)}, nil, nil
	}
	read := func(ctx context.Context, table, identity string) (store.Row, error) {
		return adapter.executor.Read(ctx, scope, table, identity)
	}
	plan, err := executionstore.PlanScopedCommit(ctx, read, *commit, credential, nil)
	if err != nil {
		return nil, nil, err
	}
	discards, err := adapter.discardStagedOutputsExcluding(ctx, scope, pointer, plan.Writes)
	if err != nil {
		return nil, nil, err
	}
	return plan.Locks, append(plan.Writes, discards...), nil
}

// Create applies one complete task-creation commit unit, optionally with the
// nested admission/start rows in the same store.Unit.
func (adapter *Task) Create(ctx context.Context, unit thread.CreateUnit) (thread.CreateResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.CreateResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.CreateResult{}, err
	}
	if err := requireNonEmpty("task initiator", string(unit.Initiator)); err != nil {
		return thread.CreateResult{}, err
	}
	if unit.ParentID != "" {
		if _, err := id.ParseThreadID(string(unit.ParentID)); err != nil {
			return thread.CreateResult{}, fault.Wrap(fault.InvalidInput, "parent task id is invalid", err)
		}
		if unit.ParentID == unit.ThreadID {
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "task cannot be its own parent")
		}
	}
	if unit.At.IsZero() {
		return thread.CreateResult{}, fault.New(fault.InvalidInput, "task creation time is zero")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.CreateResult{}, err
	}
	lifecycle := uint64(1)
	if unit.Start != nil {
		start := *unit.Start
		switch {
		case start.Snapshot.WorkOrder != nil && start.Snapshot.WorkOrder.Version == 2 && start.Guard == nil:
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "coding creation requires a workspace guard")
		case start.Owner != unit.Owner:
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "nested start owner does not match the creation scope")
		case start.ThreadID != unit.ThreadID:
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "nested start task does not match the created task")
		case start.ExpectedLifecycleVersion > 1:
			// The task is inserted at lifecycle version 1, so a create-and-start
			// unit carries no prior lifecycle version (0) and the nested update
			// is guarded on the row this same unit inserts.
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "nested start cannot expect an existing lifecycle version")
		case start.PipelineID == "":
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "nested start requires a pipeline id")
		case start.ExpectedPipelineVersion == 0:
			return thread.CreateResult{}, fault.New(fault.InvalidInput, "nested start requires an expected pipeline version")
		}
		lifecycle = 2
	}
	result := thread.CreateResult{
		ThreadID:         unit.ThreadID,
		ContentVersion:   1,
		LifecycleVersion: lifecycle,
	}
	if unit.Start != nil {
		result.ExecutionID = unit.Start.NewExecutionID
	}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.CreateResult{}, err
	}
	writes, locks, err := creationWrites(unit)
	if err != nil {
		return thread.CreateResult{}, err
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.CreateResult{}, err
	}
	locks = append(locks, authority...)
	var guard thread.AdmissionGuard
	if unit.Start != nil {
		guard = unit.Start.Guard
	}
	committed, err := adapter.admit(ctx, unit.Owner, guard, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.CreateResult{}, err
	}
	replayed, isReplay, err := replay[thread.CreateResult](committed)
	if err != nil {
		return thread.CreateResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// creationWrites renders the tasks insert plus the optional nested start rows.
func creationWrites(unit thread.CreateUnit) ([]store.Write, []store.Lock, error) {
	values := map[string]any{
		"content_version":    int64(1),
		"lifecycle_version":  int64(1),
		"state":              string(thread.StateOpen),
		"next_admission_seq": int64(0),
		"plan_revision":      int64(0),
		"work_revision":      int64(0),
		"last_activity_at":   unit.At,
		"initiator_id":       string(unit.Initiator),
		"title":              unit.Title,
		"created_at":         unit.At,
	}
	var locks []store.Lock
	if unit.ParentID != "" {
		values["parent_id"] = string(unit.ParentID)
		// Pin the parent task row in the exact same (tenant_id, project_id)
		// scope so both memory and postgres refuse missing or cross-scope
		// parent links atomically.
		locks = append(locks, store.Lock{Table: "threads", IDs: []string{string(unit.ParentID)}})
	}
	if unit.Description != "" {
		values["description"] = unit.Description
	}
	if len(unit.Metadata) > 0 {
		encoded, err := jsonColumn(unit.Metadata)
		if err != nil {
			return nil, nil, err
		}
		values["metadata"] = encoded
	}
	if unit.SelectedPipeline != "" {
		values["pipeline_id"] = string(unit.SelectedPipeline)
	}
	if len(unit.Inputs) > 0 {
		encoded, err := jsonColumn(unit.Inputs)
		if err != nil {
			return nil, nil, err
		}
		values["inputs"] = encoded
	}
	writes := []store.Write{{Table: "threads", ID: string(unit.ThreadID), Insert: true, Values: values}}
	if unit.Start == nil {
		if unit.SelectedPipeline != "" {
			// No foreign key backs tasks.pipeline_id, so the unit pins the
			// selected pipeline itself. The unguarded lock fails when the row is
			// absent or outside the unit scope. The executor reads the receipt
			// first, so a lost-response retry still replays after the pipeline
			// was deleted.
			locks = append(locks, store.Lock{Table: "pipelines", IDs: []string{string(unit.SelectedPipeline)}})
		}
		return writes, locks, nil
	}
	start := *unit.Start
	plan := executionPlan{
		executionID:     start.NewExecutionID,
		pipelineID:      start.PipelineID,
		pipelineVersion: start.ExpectedPipelineVersion,
		threadID:        unit.ThreadID,
		principal:       start.ExecutionPrincipal,
		startedBy:       start.Initiator,
		startedByKind:   start.InitiatorKind,
		snapshot:        start.Snapshot,
		actions:         start.Actions,
		at:              start.At,
	}
	executionWrites, err := plan.writes()
	if err != nil {
		return nil, nil, err
	}
	history, err := jsonColumn([]id.ExecutionID{start.NewExecutionID})
	if err != nil {
		return nil, nil, err
	}
	writes = append(writes, executionWrites...)
	startTaskValues := map[string]any{
		"state":                string(thread.StateOpen),
		"lifecycle_version":    int64(2),
		"pipeline_id":          string(start.PipelineID),
		"current_execution_id": string(start.NewExecutionID),
		"execution_history":    history,
		"last_activity_at":     start.At,
	}
	if start.Snapshot.WritesWorkRefEnabled() {
		startTaskValues["writer_execution_id"] = string(start.NewExecutionID)
	}
	writes = append(writes, taskWrite(unit.ThreadID, map[string]any{"lifecycle_version": int64(1)}, startTaskValues))
	if start.PipelineID != "" {
		locks = append(locks, pipelineLock(start.PipelineID, start.ExpectedPipelineVersion))
	}
	return writes, locks, nil
}

// committedReceipt delegates to the shared pre-flight receipt lookup.
func (adapter *Task) committedReceipt(ctx context.Context, scope tenancy.Scope, key receipt.Key) (bool, error) {
	return committedReceipt(ctx, adapter.scanner, scope, key)
}

// Start applies one complete start/admission commit unit.
func (adapter *Task) Start(ctx context.Context, unit thread.StartUnit) (thread.StartResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.StartResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.StartResult{}, err
	}
	if err := requireNonEmpty("pipeline id", string(unit.PipelineID)); err != nil {
		return thread.StartResult{}, err
	}
	if unit.ExpectedLifecycleVersion == 0 {
		return thread.StartResult{}, fault.New(fault.InvalidInput, "start requires an expected lifecycle version")
	}
	if unit.ExpectedPipelineVersion == 0 {
		return thread.StartResult{}, fault.New(fault.InvalidInput, "start requires an expected pipeline version")
	}
	if unit.At.IsZero() {
		return thread.StartResult{}, fault.New(fault.InvalidInput, "start commit time is zero")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.StartResult{}, err
	}
	expectedState := unit.ExpectedState
	if expectedState == "" {
		expectedState = thread.StateOpen
	}
	if expectedState != thread.StateOpen && expectedState != thread.StateDone && expectedState != thread.StateSettled {
		return thread.StartResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("start expected state %q is not permitted", expectedState))
	}
	curRow, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
	if err != nil {
		return thread.StartResult{}, err
	}
	curCols, err := decodeTaskColumns(curRow)
	if err != nil {
		return thread.StartResult{}, err
	}
	history := make([]id.ExecutionID, 0, len(curCols.history)+1)
	history = append(history, curCols.history...)
	history = append(history, unit.NewExecutionID)
	result := thread.StartResult{
		ExecutionID:      unit.NewExecutionID,
		LifecycleVersion: unit.ExpectedLifecycleVersion + 1,
	}
	if unit.CancelCommit != nil {
		result.SupersededExecution = unit.CancelCommit.ExecutionID
	}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.StartResult{}, err
	}
	plan := executionPlan{
		executionID:     unit.NewExecutionID,
		pipelineID:      unit.PipelineID,
		pipelineVersion: unit.ExpectedPipelineVersion,
		threadID:        unit.ThreadID,
		principal:       unit.ExecutionPrincipal,
		startedBy:       unit.Initiator,
		startedByKind:   unit.InitiatorKind,
		snapshot:        unit.Snapshot,
		actions:         unit.Actions,
		at:              unit.At,
	}
	writes, err := plan.writes()
	if err != nil {
		return thread.StartResult{}, err
	}
	historyValue, err := jsonColumn(history)
	if err != nil {
		return thread.StartResult{}, err
	}
	taskExpect := map[string]any{
		"state":             string(expectedState),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion),
		"purged_at":         nil,
	}
	if unit.Guard == nil {
		if unit.Snapshot.WorkOrder != nil && unit.Snapshot.WorkOrder.Version == 2 {
			return thread.StartResult{}, fault.New(fault.InvalidInput, "coding start requires a workspace guard")
		}
		// Generic admission did not observe a bound workspace. Never
		// commit it over a concurrent first binding, even after writer exit.
		taskExpect["base_commit"] = nil
	}
	taskValues := map[string]any{
		"state":                string(thread.StateOpen),
		"lifecycle_version":    int64(unit.ExpectedLifecycleVersion + 1),
		"pipeline_id":          string(unit.PipelineID),
		"current_execution_id": string(unit.NewExecutionID),
		"execution_history":    historyValue,
		"last_activity_at":     unit.At,
		"settled_at":           nil,
		"settled_reason":       nil,
	}
	if unit.UpdateInputs {
		if len(unit.Inputs) > 0 {
			encoded, err := jsonColumn(unit.Inputs)
			if err != nil {
				return thread.StartResult{}, err
			}
			taskValues["inputs"] = encoded
		} else {
			taskValues["inputs"] = nil
		}
	}
	if unit.UpdateInitiator && unit.Initiator != "" {
		taskValues["initiator_id"] = string(unit.Initiator)
	}
	locks := []store.Lock{
		pipelineLock(unit.PipelineID, unit.ExpectedPipelineVersion),
	}
	// A durable receipt with this idempotency identity means the invocation
	// already committed (or reused its key with changed content). The
	// conditional failed-task operator grant is a fresh-start admission gate:
	// once the first operator retry commits, the task's current execution is the
	// newly queued one, so re-evaluating the gate would refuse a lost-response
	// retry before the executor can replay its receipt. Take the replay path
	// while still carrying the start membership read, which the commit boundary
	// re-evaluates inside the transaction (a revoked operator is refused).
	authorityReads := unit.Authority
	replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
	if err != nil {
		return thread.StartResult{}, err
	}
	if !replaying && (unit.CancelCommit != nil || unit.ExpectedExecutionVersion != 0) {
		cancelTarget := curCols.currentExecution
		if unit.CancelCommit != nil && unit.CancelCommit.ExecutionID != "" && curCols.writerExecutionID != "" && unit.CancelCommit.ExecutionID == curCols.writerExecutionID {
			cancelTarget = curCols.writerExecutionID
		}
		cancelLocks, cancelWrites, cancelErr := adapter.cancellationPlanFor(
			ctx, unit.Owner, cancelTarget, unit.ExpectedExecutionVersion, unit.CancelCommit, unit.CredentialUpdate,
		)
		if cancelErr != nil {
			committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
			if lookupErr != nil {
				return thread.StartResult{}, lookupErr
			}
			if !committed {
				return thread.StartResult{}, cancelErr
			}
			replaying = true
		} else {
			locks = append(locks, cancelLocks...)
			writes = append(writes, cancelWrites...)
		}
	}
	if replaying {
		// The ordinary membership read (when the unit carries one) stays and is
		// re-evaluated by authorityLocks below; only the fresh-start failed-task
		// admission read is dropped.
		authorityReads = withoutFailedTaskOperatorStart(authorityReads)
	} else if err := requireOperatorStartCondition(ctx, adapter.executor, adapter.scanner, unit.Owner, authorityReads); err != nil {
		return thread.StartResult{}, err
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, authorityReads, authorityContext{ThreadID: unit.ThreadID})
	if err != nil && !replaying {
		// A concurrent identical retry may have committed between the pre-flight
		// read and the failed-task re-read, so the fresh-start condition no
		// longer holds. If the receipt now exists, re-evaluate only the
		// remaining authority reads and let the executor replay; a genuinely
		// fresh start with no receipt keeps the refusal.
		committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
		if lookupErr != nil {
			return thread.StartResult{}, lookupErr
		}
		if committed {
			replaying = true
			authorityReads = withoutFailedTaskOperatorStart(authorityReads)
			authority, err = authorityLocks(ctx, adapter.executor, adapter.scanner, authorityReads, authorityContext{ThreadID: unit.ThreadID})
		}
	}
	if err != nil {
		return thread.StartResult{}, err
	}
	// Authoritative writer ownership & reopen fencing (after authorization checks
	// so unauthorized callers receive 403 Forbidden). Every decision is pinned
	// inside the atomic transaction via taskExpect + execution state locks.
	isWriter := unit.Snapshot.WritesWorkRefEnabled()
	if !replaying && curCols.purgedAt != nil {
		return thread.StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("thread %q has been purged and cannot be reopened", unit.ThreadID))
	}
	var supersededWriter id.ExecutionID
	if unit.CancelCommit != nil {
		supersededWriter = unit.CancelCommit.ExecutionID
	}
	writerLocks, err := adapter.planWriterAdmission(
		ctx, unit.Owner, unit.ThreadID, curCols.writerExecutionID, supersededWriter,
		unit.NewExecutionID, isWriter, replaying, taskExpect, taskValues,
	)
	if err != nil {
		return thread.StartResult{}, err
	}
	locks = append(locks, writerLocks...)
	if !replaying && !isWriter && unit.CancelCommit == nil && curCols.currentExecution != "" {
		owner := curCols.currentExecution
		taskExpect["current_execution_id"] = string(owner)
		state := unit.ObservedState
		if unit.ObservedCurrent != "" && unit.ObservedCurrent != owner {
			return thread.StartResult{}, fault.New(fault.VersionConflict, "current execution changed during admission")
		}
		if state == "" {
			row, err := adapter.executor.Read(ctx, unit.Owner, "executions", string(owner))
			if err != nil {
				return thread.StartResult{}, err
			}
			state = engine.ExecutionState(textValue(row, "state"))
		}
		locks = append(locks, executionStateLock(owner, state))
		if !state.Terminal() {
			for _, key := range []string{"current_execution_id", "pipeline_id", "inputs", "initiator_id"} {
				delete(taskValues, key)
			}
		}
	}
	writes = append(writes, taskWrite(unit.ThreadID, taskExpect, taskValues))
	locks = append(locks, taskLock(unit.ThreadID, taskExpect))
	locks = append(locks, authority...)
	committed, err := adapter.admit(ctx, unit.Owner, unit.Guard, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		if !replaying && isWriter && unit.Guard == nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				if latestRow, rErr := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID); rErr == nil {
					if activeWriter := id.ExecutionID(textValue(latestRow, "writer_execution_id")); activeWriter != "" {
						if writerRow, wErr := readRow(ctx, adapter.executor, unit.Owner, "executions", string(activeWriter)); wErr == nil {
							if !engine.ExecutionState(textValue(writerRow, "state")).Terminal() {
								return thread.StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("writer execution %q is already active on thread %q", activeWriter, unit.ThreadID))
							}
						}
					}
				}
			}
		}
		return thread.StartResult{}, err
	}
	replayed, isReplay, err := replay[thread.StartResult](committed)
	if err != nil {
		return thread.StartResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Ask applies one complete conversation-handoff commit unit: question, waiting
// state, cancelled execution, cleared credential and discarded staged outputs.
func (adapter *Task) Ask(ctx context.Context, unit thread.AskUnit) (thread.AskResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.AskResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.AskResult{}, err
	}
	if err := requireNonEmpty("question id", string(unit.QuestionID)); err != nil {
		return thread.AskResult{}, err
	}
	if unit.Question == "" {
		return thread.AskResult{}, fault.New(fault.InvalidInput, "question body is empty")
	}
	if !unit.Assignment.Valid() {
		return thread.AskResult{}, fault.New(fault.InvalidInput, "question assignment is invalid")
	}
	if unit.ExpectedLifecycleVersion == 0 {
		return thread.AskResult{}, fault.New(fault.InvalidInput, "ask requires an expected lifecycle version")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.AskResult{}, err
	}
	assignment, err := jsonColumn(unit.Assignment)
	if err != nil {
		return thread.AskResult{}, err
	}
	references, err := jsonColumn(unit.References)
	if err != nil {
		return thread.AskResult{}, err
	}
	result := thread.AskResult{
		LifecycleVersion: unit.ExpectedLifecycleVersion + 1,
		QuestionVersion:  1,
	}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.AskResult{}, err
	}
	values := map[string]any{
		"state":               string(thread.StateWaiting),
		"lifecycle_version":   int64(unit.ExpectedLifecycleVersion + 1),
		"last_activity_at":    record.At,
		"question_id":         string(unit.QuestionID),
		"question_body":       unit.Question,
		"question_assignment": assignment,
		"question_references": references,
		"question_version":    int64(1),
		"question_asked_by":   string(record.Key.PrincipalID),
		"question_at":         record.At,
	}
	var messageRefs any
	if len(unit.References) > 0 {
		messageRefs = references
	}
	var sourceExec any
	if unit.SourceExecution != "" {
		sourceExec = string(unit.SourceExecution)
	}
	if unit.Commit != nil && unit.Commit.ExecutionID != "" {
		sourceExec = string(unit.Commit.ExecutionID)
	}
	taskExpect := map[string]any{
		"state":             string(thread.StateOpen),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion),
	}
	var locks []store.Lock
	var extraCancelWrites []store.Write
	if unit.Guard == nil && (unit.SourceExecution != "" || unit.Selection != nil && unit.Selection.PipelineID != "") {
		// A legacy ask prepared before first binding must not interrupt a
		// coding execution without a live receive fence.
		taskExpect["base_commit"] = nil
	}
	if unit.Selection != nil {
		values["question_selection"], err = jsonColumn(unit.Selection)
		if err != nil {
			return thread.AskResult{}, err
		}
		if unit.DefinitionVersion != 0 {
			locks = append(locks, pipelineLock(unit.Selection.PipelineID, unit.DefinitionVersion))
		}
	}
	replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
	if err != nil {
		return thread.AskResult{}, err
	}
	if !replaying {
		if unit.ActorExecutionID != "" {
			allowed, err := adapter.executionWritesWorkRefEnabled(ctx, unit.Owner, unit.ActorExecutionID)
			if err != nil {
				return thread.AskResult{}, err
			}
			if !allowed {
				return thread.AskResult{}, fault.New(fault.Forbidden, "read-only execution (writes_work_ref=false) may not ask a thread handoff")
			}
		}
		row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
		if err != nil {
			return thread.AskResult{}, err
		}
		columns, err := decodeTaskColumns(row)
		if err != nil {
			return thread.AskResult{}, err
		}
		cancelTarget := columns.currentExecution
		if unit.Commit != nil && unit.Commit.ExecutionID != "" && columns.writerExecutionID != "" && unit.Commit.ExecutionID == columns.writerExecutionID {
			cancelTarget = columns.writerExecutionID
		}
		cancelLocks, cancelWrites, cancelErr := adapter.cancellationPlanFor(
			ctx, unit.Owner, cancelTarget, unit.ExpectedExecutionVersion, unit.Commit, unit.CredentialUpdate,
		)
		if cancelErr != nil {
			committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
			if lookupErr != nil {
				return thread.AskResult{}, lookupErr
			}
			if !committed {
				return thread.AskResult{}, cancelErr
			}
			replaying = true
		} else {
			locks = append(locks, cancelLocks...)
			extraCancelWrites = append(extraCancelWrites, cancelWrites...)
		}
		if !replaying {
			if columns.writerExecutionID == "" {
				taskExpect["writer_execution_id"] = nil
			} else if columns.writerExecutionID == cancelTarget {
				// Only clear writer_execution_id when it matches the execution
				// being cancelled (or confirmed terminal by cancellationPlanFor).
				taskExpect["writer_execution_id"] = string(columns.writerExecutionID)
				values["writer_execution_id"] = nil
			} else {
				writerRow, wErr := readRow(ctx, adapter.executor, unit.Owner, "executions", string(columns.writerExecutionID))
				if wErr != nil {
					if class, ok := fault.ClassOf(wErr); !ok || class != fault.NotFound {
						return thread.AskResult{}, wErr
					}
					taskExpect["writer_execution_id"] = string(columns.writerExecutionID)
					values["writer_execution_id"] = nil
				} else {
					writerState := engine.ExecutionState(textValue(writerRow, "state"))
					if !writerState.Terminal() {
						return thread.AskResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot ask handoff while active writer execution %q is %q", columns.writerExecutionID, writerState))
					}
					taskExpect["writer_execution_id"] = string(columns.writerExecutionID)
					locks = append(locks, executionStateLock(columns.writerExecutionID, writerState))
					values["writer_execution_id"] = nil
				}
			}
		}
	}
	writes := []store.Write{
		taskWrite(unit.ThreadID, taskExpect, values),
		{
			Table:  store.ThreadHandoffsTable,
			ID:     lifecycleMessageID(unit.ExpectedLifecycleVersion+1, "handoff", unit.Receipt.ID),
			Insert: true,
			Values: map[string]any{
				"thread_id":           string(unit.ThreadID),
				"source_execution_id": sourceExec,
				"question_body":       unit.Question,
				"assignment":          assignment,
				"references_json":     references,
				"asked_by":            string(record.Key.PrincipalID),
				"state":               "open",
				"version":             int64(1),
				"created_at":          record.At,
			},
		},
		// The asked question and its durable references are committed as a
		// durable conversation message with the handoff so thread.read,
		// thread.history and the post-reply /kodema/thread.json snapshot retain
		// them after the waiting question slot is cleared.
		{
			Table:  "thread_messages",
			ID:     lifecycleMessageID(unit.ExpectedLifecycleVersion+1, "ask", unit.Receipt.ID),
			Insert: true,
			Values: map[string]any{
				"thread_id": string(unit.ThreadID),
				"author_id": string(record.Key.PrincipalID),
				"at":        record.At,
				"body":      unit.Question,
				"refs":      messageRefs,
			},
		},
	}
	writes = append(writes, extraCancelWrites...)
	locks = append([]store.Lock{taskLock(unit.ThreadID, taskExpect)}, locks...)
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.AskResult{}, err
	}
	locks = append(locks, authority...)
	committed, err := adapter.admit(ctx, unit.Owner, unit.Guard, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.AskResult{}, err
	}
	replayed, isReplay, err := replay[thread.AskResult](committed)
	if err != nil {
		return thread.AskResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// planWriterAdmission enforces the single-active-writer invariant for an
// admitted thread execution (Start, Restart, or Reply) by updating taskExpect
// and taskValues, and returning any execution-state locks required to pin a
// stale terminal writer pointer inside the atomic store unit.
func (adapter *Task) planWriterAdmission(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	activeWriter id.ExecutionID,
	supersededWriter id.ExecutionID,
	newExecutionID id.ExecutionID,
	isWriter bool,
	replaying bool,
	taskExpect map[string]any,
	taskValues map[string]any,
) ([]store.Lock, error) {
	if replaying {
		if isWriter {
			taskValues["writer_execution_id"] = string(newExecutionID)
		}
		return nil, nil
	}
	if activeWriter == "" {
		taskExpect["writer_execution_id"] = nil
		if isWriter {
			taskValues["writer_execution_id"] = string(newExecutionID)
		}
		return nil, nil
	}
	setOrClear := func() {
		taskExpect["writer_execution_id"] = string(activeWriter)
		if isWriter {
			taskValues["writer_execution_id"] = string(newExecutionID)
		} else {
			taskValues["writer_execution_id"] = nil
		}
	}
	if supersededWriter != "" && supersededWriter == activeWriter {
		// Restart is atomically superseding activeWriter in this transaction;
		// superseding a writer with a non-writer clears writer_execution_id.
		setOrClear()
		return nil, nil
	}
	writerRow, wErr := readRow(ctx, adapter.executor, scope, "executions", string(activeWriter))
	if wErr != nil {
		if class, ok := fault.ClassOf(wErr); !ok || class != fault.NotFound {
			return nil, wErr
		}
		// Stale pointer to missing execution row: replace/clear guarded on pointer.
		setOrClear()
		return nil, nil
	}
	writerState := engine.ExecutionState(textValue(writerRow, "state"))
	if !writerState.Terminal() {
		// An active nonterminal writer owns this thread.
		if isWriter {
			return nil, fault.New(fault.VersionConflict, fmt.Sprintf("writer execution %q is already active on thread %q", activeWriter, threadID))
		}
		// Parallel non-writer: keep writer_execution_id AND keep
		// current_execution_id pointing to the active writer.
		taskExpect["writer_execution_id"] = string(activeWriter)
		taskValues["current_execution_id"] = string(activeWriter)
		return nil, nil
	}
	// Stale pointer to an already-terminal writer: pin its terminal state
	// in the transaction and cleanly replace or clear.
	setOrClear()
	return []store.Lock{executionStateLock(activeWriter, writerState)}, nil
}

// Reply applies one complete reply commit unit: answer, reopen, cleared
// question, and—when a pipeline is selected—exactly one fresh queued execution.
func (adapter *Task) Reply(ctx context.Context, unit thread.ReplyUnit) (thread.ReplyResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.ReplyResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.ReplyResult{}, err
	}
	if err := requireNonEmpty("question id", string(unit.QuestionID)); err != nil {
		return thread.ReplyResult{}, err
	}
	if unit.Answer == "" {
		return thread.ReplyResult{}, fault.New(fault.InvalidInput, "reply answer is empty")
	}
	if unit.ExpectedLifecycleVersion == 0 || unit.ExpectedQuestionVersion == 0 {
		return thread.ReplyResult{}, fault.New(fault.InvalidInput, "reply requires expected lifecycle and question versions")
	}
	admitsExecution := unit.PipelineID != "" || unit.NewExecutionID != "" || unit.ExpectedPipelineVersion != 0
	if admitsExecution {
		if err := requireNonEmpty("pipeline id", string(unit.PipelineID)); err != nil {
			return thread.ReplyResult{}, err
		}
		if unit.ExpectedPipelineVersion == 0 {
			return thread.ReplyResult{}, fault.New(fault.InvalidInput, "reply requires an expected pipeline version")
		}
	}
	if unit.At.IsZero() {
		return thread.ReplyResult{}, fault.New(fault.InvalidInput, "reply commit time is zero")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.ReplyResult{}, err
	}
	row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
	if err != nil {
		return thread.ReplyResult{}, err
	}
	columns, err := decodeTaskColumns(row)
	if err != nil {
		return thread.ReplyResult{}, err
	}
	result := thread.ReplyResult{
		ExecutionID:      unit.NewExecutionID,
		LifecycleVersion: unit.ExpectedLifecycleVersion + 1,
		QuestionVersion:  unit.ExpectedQuestionVersion + 1,
	}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.ReplyResult{}, err
	}
	var writes []store.Write
	taskValues := map[string]any{
		"state":               string(thread.StateOpen),
		"lifecycle_version":   int64(unit.ExpectedLifecycleVersion + 1),
		"last_activity_at":    unit.At,
		"settled_at":          nil,
		"settled_reason":      nil,
		"question_id":         nil,
		"question_body":       nil,
		"question_assignment": nil,
		"question_references": nil,
		"question_version":    nil,
		"question_asked_by":   nil,
		"question_at":         nil,
		"question_selection":  nil,
	}
	taskExpect := map[string]any{
		"state":             string(thread.StateWaiting),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion),
		"question_version":  int64(unit.ExpectedQuestionVersion),
		"question_id":       string(unit.QuestionID),
	}
	if admitsExecution && unit.Guard == nil {
		if unit.Snapshot.WorkOrder != nil && unit.Snapshot.WorkOrder.Version == 2 {
			return thread.ReplyResult{}, fault.New(fault.InvalidInput, "coding reply requires a workspace guard")
		}
		taskExpect["base_commit"] = nil
	}
	var locks []store.Lock
	replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
	if err != nil {
		return thread.ReplyResult{}, err
	}
	if admitsExecution {
		if !replaying {
			if err := requireOperatorStartCondition(ctx, adapter.executor, adapter.scanner, unit.Owner, unit.Authority); err != nil {
				return thread.ReplyResult{}, err
			}
		}
	}
	if !replaying && unit.Assignment.Valid() {
		if columns.question == nil || columns.question.Assignment != unit.Assignment {
			return thread.ReplyResult{}, fault.New(fault.VersionConflict, "question assignment changed")
		}
		taskExpect["question_assignment"] = bytesValue(row, "question_assignment")
		bound := columns.question.Selection
		if admitsExecution && columns.pin.BaseCommit != "" && (bound == nil || bound.InitiatorKind == "") {
			return thread.ReplyResult{}, fault.New(fault.VersionConflict, "missing coding starter provenance")
		}
		if bound != nil && bound.InitiatorKind != "" {
			if bound.InitiatorKind != unit.InitiatorKind || bound.Initiator != unit.Initiator {
				return thread.ReplyResult{}, fault.New(fault.VersionConflict, "question starter changed")
			}
			taskExpect["question_selection"] = bytesValue(row, "question_selection")
		}
		if unit.Assignment.Kind == request.AssignmentService {
			// The principal reader projects service roles into the project.
			// Only authentication supplies the credential's actual owner
			// scope and version. Never replace these with a newer service row.
			if unit.RespondentVersion == 0 || !unit.RespondentScope.Contains(unit.Owner) ||
				string(unit.Assignment.ServiceID) != string(unit.Receipt.Key.PrincipalID) {
				return thread.ReplyResult{}, fault.New(fault.Forbidden, "invalid service respondent")
			}
			locks = append(locks, store.Lock{Table: "services", IDs: []string{string(unit.Assignment.ServiceID)},
				ReferenceOnly: true, TenantWide: unit.RespondentScope.TenantScoped(), ExpectVersion: unit.RespondentVersion,
				Expect: map[string]any{"state": serviceStateEnabled}, Deadline: &store.DeadlineGuard{Column: "token_expires_at"}})
		}
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.ReplyResult{}, err
	}
	if admitsExecution {
		history := make([]id.ExecutionID, 0, len(columns.history)+1)
		history = append(history, columns.history...)
		history = append(history, unit.NewExecutionID)
		historyValue, err := jsonColumn(history)
		if err != nil {
			return thread.ReplyResult{}, err
		}
		plan := executionPlan{
			executionID:     unit.NewExecutionID,
			pipelineID:      unit.PipelineID,
			pipelineVersion: unit.ExpectedPipelineVersion,
			threadID:        unit.ThreadID,
			principal:       unit.ExecutionPrincipal,
			startedBy:       unit.Initiator,
			startedByKind:   unit.InitiatorKind,
			snapshot:        unit.Snapshot,
			actions:         unit.Actions,
			at:              unit.At,
		}
		writes, err = plan.writes()
		if err != nil {
			return thread.ReplyResult{}, err
		}
		taskValues["pipeline_id"] = string(unit.PipelineID)
		taskValues["initiator_id"] = string(unit.Initiator)
		taskValues["inputs"] = nil
		if ordinary := unit.Snapshot.OrdinaryInputs(); len(ordinary) > 0 {
			taskValues["inputs"], err = jsonColumn(ordinary)
			if err != nil {
				return thread.ReplyResult{}, err
			}
		}
		taskValues["current_execution_id"] = string(unit.NewExecutionID)
		taskValues["execution_history"] = historyValue
		writerLocks, err := adapter.planWriterAdmission(
			ctx, unit.Owner, unit.ThreadID, columns.writerExecutionID, "",
			unit.NewExecutionID, unit.Snapshot.WritesWorkRefEnabled(), replaying, taskExpect, taskValues,
		)
		if err != nil {
			return thread.ReplyResult{}, err
		}
		locks = append(locks, writerLocks...)
		locks = append(locks, pipelineLock(unit.PipelineID, unit.ExpectedPipelineVersion))
	}
	// Mark matching open scoped thread_handoffs row answered if present.
	if openHandoffs, hErr := scanAll(ctx, adapter.scanner, unit.Owner, store.ScanQuery{
		Table:   store.ThreadHandoffsTable,
		Equals:  map[string]any{"thread_id": string(unit.ThreadID), "state": "open"},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	}); hErr != nil {
		return thread.ReplyResult{}, hErr
	} else {
		var replyExecVal any
		if admitsExecution {
			replyExecVal = string(unit.NewExecutionID)
		}
		for _, handoffRow := range openHandoffs {
			hID := textValue(handoffRow, "id")
			hVer := versionValue(handoffRow, "version")
			if hID == "" || hVer == 0 {
				continue
			}
			writes = append(writes, store.Write{
				Table:         store.ThreadHandoffsTable,
				ID:            hID,
				ExpectVersion: hVer,
				Expect:        map[string]any{"state": "open"},
				Values: map[string]any{
					"state":              "answered",
					"answer_body":        unit.Answer,
					"answered_by":        string(record.Key.PrincipalID),
					"answered_at":        unit.At,
					"reply_execution_id": replyExecVal,
				},
			})
		}
	}
	writes = append(writes, taskWrite(unit.ThreadID, taskExpect, taskValues))
	// If the outstanding question was persisted before Ask began writing
	// thread_messages directly (e.g. a pre-upgrade waiting task), preserve it
	// durably alongside the reply so thread.read and thread.history retain the
	// asked question and its durable references.
	if columns.question != nil &&
		columns.question.ID == unit.QuestionID &&
		columns.question.Body != "" &&
		columns.question.AskedBy != "" &&
		!columns.question.At.IsZero() {
		existing, err := adapter.messages(ctx, unit.Owner, unit.ThreadID)
		if err != nil {
			return thread.ReplyResult{}, err
		}
		if !messagesContainQuestion(existing, columns.question) {
			var questionRefs any
			if len(columns.question.References) > 0 {
				encoded, err := jsonColumn(columns.question.References)
				if err != nil {
					return thread.ReplyResult{}, err
				}
				questionRefs = encoded
			}
			writes = append(writes, store.Write{
				Table:  "thread_messages",
				ID:     legacyQuestionMessageID(unit.ExpectedLifecycleVersion, unit.Receipt.ID),
				Insert: true,
				Values: map[string]any{
					"thread_id": string(unit.ThreadID),
					"author_id": string(columns.question.AskedBy),
					"at":        columns.question.At,
					"body":      columns.question.Body,
					"refs":      questionRefs,
				},
			})
		}
	}
	// The answer is a durable conversation message committed with the reply:
	// the reader and history expose it, and the next reply's admitted
	// conversation snapshot includes it.
	writes = append(writes, store.Write{
		Table:  "thread_messages",
		ID:     lifecycleMessageID(unit.ExpectedLifecycleVersion+1, "reply", unit.Receipt.ID),
		Insert: true,
		Values: map[string]any{
			"thread_id": string(unit.ThreadID),
			"author_id": string(record.Key.PrincipalID),
			"at":        unit.At,
			"body":      unit.Answer,
			"refs":      nil,
		},
	})
	locks = append(locks, taskLock(unit.ThreadID, taskExpect))
	locks = append(locks, authority...)
	committed, err := adapter.admit(ctx, unit.Owner, unit.Guard, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.ReplyResult{}, err
	}
	replayed, isReplay, err := replay[thread.ReplyResult](committed)
	if err != nil {
		return thread.ReplyResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Cancel applies one complete task-cancellation commit unit.
func (adapter *Task) Cancel(ctx context.Context, unit thread.CancelUnit) (thread.CancelResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.CancelResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.CancelResult{}, err
	}
	if unit.ExpectedLifecycleVersion == 0 {
		return thread.CancelResult{}, fault.New(fault.InvalidInput, "cancel requires an expected lifecycle version")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.CancelResult{}, err
	}
	result := thread.CancelResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.CancelResult{}, err
	}
	replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
	if err != nil {
		return thread.CancelResult{}, err
	}
	lockExpect := map[string]any{"lifecycle_version": int64(unit.ExpectedLifecycleVersion)}
	writeExpect := map[string]any{"lifecycle_version": int64(unit.ExpectedLifecycleVersion)}
	var columns taskColumns
	if !replaying {
		row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
		if err != nil {
			return thread.CancelResult{}, err
		}
		columns, err = decodeTaskColumns(row)
		if err != nil {
			return thread.CancelResult{}, err
		}
		if columns.state != thread.StateOpen && columns.state != thread.StateWaiting {
			replaying, err = adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
			if err != nil {
				return thread.CancelResult{}, err
			}
			if !replaying {
				return thread.CancelResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit cancel", columns.state))
			}
		} else {
			lockExpect["state"] = string(columns.state)
			writeExpect["state"] = string(columns.state)
			if columns.writerExecutionID == "" {
				lockExpect["writer_execution_id"] = nil
				writeExpect["writer_execution_id"] = nil
			} else {
				lockExpect["writer_execution_id"] = string(columns.writerExecutionID)
				writeExpect["writer_execution_id"] = string(columns.writerExecutionID)
			}
		}
	}
	var cancelLocks []store.Lock
	var cancelWrites []store.Write
	if !replaying {
		primaryLocks, primaryWrites, cancelErr := adapter.cancellationPlanFor(
			ctx, unit.Owner, columns.currentExecution, unit.ExpectedExecutionVersion, unit.Commit, unit.CredentialUpdate,
		)
		if cancelErr != nil {
			committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
			if lookupErr != nil {
				return thread.CancelResult{}, lookupErr
			}
			if !committed {
				return thread.CancelResult{}, cancelErr
			}
			replaying = true
		} else {
			cancelLocks = append(cancelLocks, primaryLocks...)
			cancelWrites = append(cancelWrites, primaryWrites...)
		}
	}
	if !replaying {
		additionalByID := make(map[id.ExecutionID]thread.ExecutionCancel, len(unit.AdditionalCancels))
		for _, ac := range unit.AdditionalCancels {
			if ac.ExecutionID == "" {
				return thread.CancelResult{}, fault.New(fault.InvalidInput, "additional cancellation entry requires an execution id")
			}
			if ac.ExecutionID == columns.currentExecution {
				continue
			}
			additionalByID[ac.ExecutionID] = ac
		}
		cancelledInTx := map[id.ExecutionID]bool{}
		if unit.Commit != nil && unit.Commit.ExecutionID != "" {
			cancelledInTx[unit.Commit.ExecutionID] = true
		}
		// Scan every execution belonging to this thread so thread.cancel NEVER
		// orphans a running writer or parallel reader.
		execRows, err := scanAll(ctx, adapter.scanner, unit.Owner, store.ScanQuery{
			Table:   "executions",
			Equals:  map[string]any{"thread_id": string(unit.ThreadID)},
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return thread.CancelResult{}, err
		}
		sawWriter := columns.writerExecutionID == "" || columns.writerExecutionID == columns.currentExecution
		for _, execRow := range execRows {
			execID := id.ExecutionID(textValue(execRow, "id"))
			if execID == "" || execID == columns.currentExecution {
				continue
			}
			if execID == columns.writerExecutionID {
				sawWriter = true
			}
			execState := engine.ExecutionState(textValue(execRow, "state"))
			if ac, provided := additionalByID[execID]; provided {
				delete(additionalByID, execID)
				extraLocks, extraWrites, extraErr := adapter.cancellationPlanFor(
					ctx, unit.Owner, execID, ac.ExpectedExecutionVersion, ac.Commit, unit.CredentialUpdate,
				)
				if extraErr != nil {
					committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
					if lookupErr != nil {
						return thread.CancelResult{}, lookupErr
					}
					if !committed {
						return thread.CancelResult{}, extraErr
					}
					replaying = true
					break
				}
				cancelLocks = append(cancelLocks, extraLocks...)
				cancelWrites = append(cancelWrites, extraWrites...)
				if ac.Commit != nil {
					cancelledInTx[execID] = true
				}
			} else if !execState.Terminal() {
				committed, lookupErr := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
				if lookupErr != nil {
					return thread.CancelResult{}, lookupErr
				}
				if committed {
					replaying = true
					break
				}
				return thread.CancelResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot cancel thread %q while execution %q is %q without a cancel commit", unit.ThreadID, execID, execState))
			} else if execID == columns.writerExecutionID {
				cancelLocks = append(cancelLocks, executionStateLock(execID, execState))
			}
		}
		if !replaying && !sawWriter && columns.writerExecutionID != "" {
			writerRow, wErr := readRow(ctx, adapter.executor, unit.Owner, "executions", string(columns.writerExecutionID))
			if wErr != nil {
				if class, ok := fault.ClassOf(wErr); !ok || class != fault.NotFound {
					return thread.CancelResult{}, wErr
				}
			} else {
				writerState := engine.ExecutionState(textValue(writerRow, "state"))
				if !writerState.Terminal() && !cancelledInTx[columns.writerExecutionID] {
					return thread.CancelResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot cancel thread %q while writer execution %q is %q without a cancel commit", unit.ThreadID, columns.writerExecutionID, writerState))
				}
				if writerState.Terminal() {
					cancelLocks = append(cancelLocks, executionStateLock(columns.writerExecutionID, writerState))
				}
			}
		}
		if !replaying && len(additionalByID) > 0 {
			for execID, ac := range additionalByID {
				extraLocks, extraWrites, extraErr := adapter.cancellationPlanFor(
					ctx, unit.Owner, execID, ac.ExpectedExecutionVersion, ac.Commit, unit.CredentialUpdate,
				)
				if extraErr != nil {
					return thread.CancelResult{}, extraErr
				}
				cancelLocks = append(cancelLocks, extraLocks...)
				cancelWrites = append(cancelWrites, extraWrites...)
			}
		}
	}
	writes := []store.Write{taskWrite(unit.ThreadID, writeExpect, map[string]any{
		"state":               string(thread.StateCancelled),
		"lifecycle_version":   int64(unit.ExpectedLifecycleVersion + 1),
		"writer_execution_id": nil,
		"settled_at":          record.At,
		"settled_reason":      "cancelled",
		"last_activity_at":    record.At,
		"question_id":         nil,
		"question_body":       nil,
		"question_assignment": nil,
		"question_references": nil,
		"question_version":    nil,
		"question_asked_by":   nil,
		"question_at":         nil,
		"question_selection":  nil,
	})}
	locks := []store.Lock{taskLock(unit.ThreadID, lockExpect)}
	if !replaying {
		locks = append(locks, cancelLocks...)
		writes = append(writes, cancelWrites...)
		handoffs, err := scanAll(ctx, adapter.scanner, unit.Owner, store.ScanQuery{
			Table: store.ThreadHandoffsTable, Equals: map[string]any{"thread_id": string(unit.ThreadID), "state": "open"},
			OrderBy: []store.Order{{Column: "id"}}, Limit: store.MaxQueryLimit,
		})
		if err != nil {
			return thread.CancelResult{}, err
		}
		for _, h := range handoffs {
			writes = append(writes, store.Write{Table: store.ThreadHandoffsTable, ID: textValue(h, "id"),
				ExpectVersion: versionValue(h, "version"), Expect: map[string]any{"state": "open"}, Values: map[string]any{"state": "cancelled"}})
		}
		// Atomically revoke any active approval decisions belonging to this
		// task so cross-execution verification immediately rejects them.
		decisionRows, err := scanAll(ctx, adapter.scanner, unit.Owner, store.ScanQuery{
			Table:   store.ApprovalDecisionsTable,
			Equals:  map[string]any{"thread_id": string(unit.ThreadID)},
			OrderBy: []store.Order{{Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return thread.CancelResult{}, err
		}
		for _, decisionRow := range decisionRows {
			if decisionRow.Values["revoked_at"] != nil {
				continue
			}
			decisionID := textValue(decisionRow, "id")
			ver := versionValue(decisionRow, "version")
			if decisionID == "" || ver == 0 {
				continue
			}
			locks = append(locks, store.Lock{
				Table:         store.ApprovalDecisionsTable,
				IDs:           []string{decisionID},
				ExpectVersion: ver,
			})
			writes = append(writes, store.Write{
				Table:         store.ApprovalDecisionsTable,
				ID:            decisionID,
				ExpectVersion: ver,
				Values: map[string]any{
					"revoked_at":     unit.Receipt.At,
					"revoked_reason": "thread_cancelled",
				},
			})
		}
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.CancelResult{}, err
	}
	locks = append(locks, authority...)
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.CancelResult{}, err
	}
	replayed, isReplay, err := replay[thread.CancelResult](committed)
	if err != nil {
		return thread.CancelResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Complete applies one complete explicit-task-completion commit unit,
// transitioning an open task with no nonterminal current execution to done.
func (adapter *Task) Complete(ctx context.Context, unit thread.CompleteUnit) (thread.CompleteResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.CompleteResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.CompleteResult{}, err
	}
	if unit.ExpectedLifecycleVersion == 0 {
		return thread.CompleteResult{}, fault.New(fault.InvalidInput, "complete requires an expected lifecycle version")
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.CompleteResult{}, err
	}
	result := thread.CompleteResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.CompleteResult{}, err
	}
	replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
	if err != nil {
		return thread.CompleteResult{}, err
	}
	lockExpect := map[string]any{
		"state":             string(thread.StateOpen),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion),
	}
	writeExpect := map[string]any{
		"state":             string(thread.StateOpen),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion),
	}
	var extraLocks []store.Lock
	if !replaying {
		row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
		if err != nil {
			return thread.CompleteResult{}, err
		}
		columns, err := decodeTaskColumns(row)
		if err != nil {
			return thread.CompleteResult{}, err
		}
		if columns.state != thread.StateOpen {
			replaying, err = adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
			if err != nil {
				return thread.CompleteResult{}, err
			}
			if !replaying {
				return thread.CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit complete", columns.state))
			}
		} else {
			if columns.writerExecutionID == "" {
				lockExpect["writer_execution_id"] = nil
				writeExpect["writer_execution_id"] = nil
			} else {
				lockExpect["writer_execution_id"] = string(columns.writerExecutionID)
				writeExpect["writer_execution_id"] = string(columns.writerExecutionID)
			}
			if err := adapter.completionBarrier(ctx, unit.Owner, unit.ThreadID, row, lockExpect); err != nil {
				return thread.CompleteResult{}, err
			}
			// Refuse to complete a thread if ANY execution on the thread
			// (writer, current, or parallel reader) is still nonterminal.
			execRows, err := scanAll(ctx, adapter.scanner, unit.Owner, store.ScanQuery{
				Table:   "executions",
				Equals:  map[string]any{"thread_id": string(unit.ThreadID)},
				OrderBy: []store.Order{{Column: "id"}},
				Limit:   store.MaxQueryLimit,
			})
			if err != nil {
				return thread.CompleteResult{}, err
			}
			sawCurrent := columns.currentExecution == ""
			sawWriter := columns.writerExecutionID == "" || columns.writerExecutionID == columns.currentExecution
			for _, execRow := range execRows {
				execID := id.ExecutionID(textValue(execRow, "id"))
				execState := engine.ExecutionState(textValue(execRow, "state"))
				if !execState.Terminal() {
					return thread.CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete task while execution %q is %q", execID, execState))
				}
				if execID == columns.currentExecution {
					sawCurrent = true
					if unit.ExpectedExecutionVersion != 0 {
						extraLocks = append(extraLocks, executionLock(columns.currentExecution, unit.ExpectedExecutionVersion))
					} else {
						extraLocks = append(extraLocks, executionStateLock(execID, execState))
					}
				} else if execID == columns.writerExecutionID {
					sawWriter = true
					extraLocks = append(extraLocks, executionStateLock(execID, execState))
				}
			}
			if !sawCurrent {
				execRow, err := readRow(ctx, adapter.executor, unit.Owner, "executions", string(columns.currentExecution))
				if err != nil {
					if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
						return thread.CompleteResult{}, err
					}
				} else {
					execState := engine.ExecutionState(textValue(execRow, "state"))
					if !execState.Terminal() {
						return thread.CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete task while current execution %q is %q", columns.currentExecution, execState))
					}
					if unit.ExpectedExecutionVersion != 0 {
						extraLocks = append(extraLocks, executionLock(columns.currentExecution, unit.ExpectedExecutionVersion))
					} else {
						extraLocks = append(extraLocks, executionStateLock(columns.currentExecution, execState))
					}
				}
			}
			if !sawWriter {
				writerRow, err := readRow(ctx, adapter.executor, unit.Owner, "executions", string(columns.writerExecutionID))
				if err != nil {
					if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
						return thread.CompleteResult{}, err
					}
				} else {
					writerState := engine.ExecutionState(textValue(writerRow, "state"))
					if !writerState.Terminal() {
						return thread.CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete task while writer execution %q is %q", columns.writerExecutionID, writerState))
					}
					extraLocks = append(extraLocks, executionStateLock(columns.writerExecutionID, writerState))
				}
			}
		}
	}
	locks := append([]store.Lock{taskLock(unit.ThreadID, lockExpect)}, extraLocks...)
	writes := []store.Write{taskWrite(unit.ThreadID, writeExpect, map[string]any{
		"state":               string(thread.StateDone),
		"lifecycle_version":   int64(unit.ExpectedLifecycleVersion + 1),
		"writer_execution_id": nil,
		"settled_at":          record.At,
		"settled_reason":      "completed",
		"last_activity_at":    record.At,
	})}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.CompleteResult{}, err
	}
	locks = append(locks, authority...)
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.CompleteResult{}, err
	}
	replayed, isReplay, err := replay[thread.CompleteResult](committed)
	if err != nil {
		return thread.CompleteResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Edit applies one complete task-edit commit unit.
func (adapter *Task) Edit(ctx context.Context, unit thread.EditUnit) (thread.EditResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.EditResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.EditResult{}, err
	}
	if err := validateReceipt(unit.Receipt); err != nil {
		return thread.EditResult{}, err
	}
	if unit.ActorExecutionID != "" {
		replaying, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
		if err != nil {
			return thread.EditResult{}, err
		}
		if !replaying {
			allowed, err := adapter.executionWritesWorkRefEnabled(ctx, unit.Owner, unit.ActorExecutionID)
			if err != nil {
				return thread.EditResult{}, err
			}
			if !allowed {
				return thread.EditResult{}, fault.New(fault.Forbidden, "read-only execution (writes_work_ref=false) may not mutate thread content")
			}
		}
	}
	var (
		result thread.EditResult
		writes []store.Write
		locks  []store.Lock
		err    error
	)
	switch unit.Kind {
	case thread.EditContent:
		if unit.ExpectedContentVersion == 0 {
			return thread.EditResult{}, fault.New(fault.InvalidInput, "content edit requires an expected content version")
		}
		result = thread.EditResult{ContentVersion: unit.ExpectedContentVersion + 1}
		values := map[string]any{
			"content_version": int64(unit.ExpectedContentVersion + 1),
			"title":           unit.Title,
			"description":     nullableText(unit.Description),
		}
		if len(unit.Metadata) > 0 {
			encoded, err := jsonColumn(unit.Metadata)
			if err != nil {
				return thread.EditResult{}, err
			}
			values["metadata"] = encoded
		} else {
			values["metadata"] = nil
		}
		writes = []store.Write{taskWrite(unit.ThreadID, map[string]any{"content_version": int64(unit.ExpectedContentVersion)}, values)}
		locks = []store.Lock{taskLock(unit.ThreadID, map[string]any{"content_version": int64(unit.ExpectedContentVersion)})}
	case thread.EditComment:
		if unit.ExpectedContentVersion == 0 {
			return thread.EditResult{}, fault.New(fault.InvalidInput, "comment edit requires an expected content version")
		}
		if unit.Message == nil || unit.Message.Body == "" {
			return thread.EditResult{}, fault.New(fault.InvalidInput, "comment edit requires a message body")
		}
		references, err := jsonColumn(unit.Message.References)
		if err != nil {
			return thread.EditResult{}, err
		}
		result = thread.EditResult{ContentVersion: unit.ExpectedContentVersion + 1}
		writes = []store.Write{
			taskWrite(unit.ThreadID, map[string]any{"content_version": int64(unit.ExpectedContentVersion)}, map[string]any{
				"content_version": int64(unit.ExpectedContentVersion + 1),
			}),
			{
				Table:  "thread_messages",
				ID:     commentMessageID(unit.ExpectedContentVersion+1, unit.Receipt.ID),
				Insert: true,
				Values: map[string]any{
					"thread_id": string(unit.ThreadID),
					"author_id": string(unit.Message.Author),
					"at":        unit.Message.At,
					"body":      unit.Message.Body,
					"refs":      references,
				},
			},
		}
		locks = []store.Lock{taskLock(unit.ThreadID, map[string]any{"content_version": int64(unit.ExpectedContentVersion)})}
	case thread.EditSelectPipeline:
		if unit.ExpectedLifecycleVersion == 0 {
			return thread.EditResult{}, fault.New(fault.InvalidInput, "pipeline selection requires an expected lifecycle version")
		}
		if unit.PipelineID == "" {
			return thread.EditResult{}, fault.New(fault.InvalidInput, "pipeline selection requires a pipeline id")
		}
		result = thread.EditResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}
		values := map[string]any{
			"lifecycle_version":    int64(unit.ExpectedLifecycleVersion + 1),
			"pipeline_id":          string(unit.PipelineID),
			"inputs":               nil,
			"current_execution_id": nil,
			"writer_execution_id":  nil,
		}
		// Explicit selection begins an unstarted stage. Keep the prior
		// execution in history for the stop barrier, but do not let it
		// supply the new stage's continuation or close it on a late success.
		expect := map[string]any{"state": string(thread.StateOpen), "lifecycle_version": int64(unit.ExpectedLifecycleVersion)}
		replayed, err := adapter.committedReceipt(ctx, unit.Owner, unit.Receipt.Key)
		if err != nil {
			return thread.EditResult{}, err
		}
		if !replayed {
			row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
			if err != nil {
				return thread.EditResult{}, err
			}
			for _, column := range []string{"current_execution_id", "writer_execution_id"} {
				owner := textValue(row, column)
				expect[column] = nullableText(owner)
				if owner == "" || column == "writer_execution_id" && owner == textValue(row, "current_execution_id") {
					continue
				}
				exec, err := adapter.executor.Read(ctx, unit.Owner, "executions", owner)
				if err != nil {
					return thread.EditResult{}, err
				}
				state := engine.ExecutionState(textValue(exec, "state"))
				if !state.Terminal() {
					return thread.EditResult{}, fault.New(fault.VersionConflict, "cannot reselect an active execution")
				}
				locks = append(locks, executionStateLock(id.ExecutionID(owner), state))
			}
		}
		if unit.StartAuthority != "" {
			// A selection records the selecting principal as the start
			// authority Start and Reply read as tasks.initiator_id.
			values["initiator_id"] = string(unit.StartAuthority)
		}
		if len(unit.Inputs) > 0 {
			encoded, err := jsonColumn(unit.Inputs)
			if err != nil {
				return thread.EditResult{}, err
			}
			values["inputs"] = encoded
		}
		writes = []store.Write{taskWrite(unit.ThreadID, expect, values)}
		locks = append(locks, taskLock(unit.ThreadID, expect))
		if unit.ExpectedPipelineVersion != 0 {
			locks = append(locks, pipelineLock(unit.PipelineID, unit.ExpectedPipelineVersion))
		}
	default:
		return thread.EditResult{}, fault.New(fault.InvalidInput, "unknown task edit kind")
	}
	record, err := withResult(unit.Receipt, result)
	if err != nil {
		return thread.EditResult{}, err
	}
	authority, err := authorityLocks(ctx, adapter.executor, adapter.scanner, unit.Authority, authorityContext{ThreadID: unit.ThreadID})
	if err != nil {
		return thread.EditResult{}, err
	}
	locks = append(locks, authority...)
	committed, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:   locks,
		Writes:  writes,
		Receipt: &record,
		Audit:   unit.Audit,
		Events:  unit.Events,
	})
	if err != nil {
		return thread.EditResult{}, err
	}
	replayed, isReplay, err := replay[thread.EditResult](committed)
	if err != nil {
		return thread.EditResult{}, err
	}
	if isReplay {
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Apply commits one current-only completion. ProgressUnit carries no receipt,
// so the commit is guarded by the exact lifecycle version and current execution
// instead of an idempotency record; a stale retry is a version_conflict.
func (adapter *Task) Apply(ctx context.Context, unit thread.ProgressUnit) (thread.ProgressResult, error) {
	if err := validProjectScope(unit.Owner); err != nil {
		return thread.ProgressResult{}, err
	}
	if err := requireNonEmpty("task id", string(unit.ThreadID)); err != nil {
		return thread.ProgressResult{}, err
	}
	if err := requireNonEmpty("execution id", string(unit.ExecutionID)); err != nil {
		return thread.ProgressResult{}, err
	}
	if unit.ExpectedLifecycleVersion == 0 {
		return thread.ProgressResult{}, fault.New(fault.InvalidInput, "progress requires an expected lifecycle version")
	}
	row, err := adapter.readTaskRow(ctx, unit.Owner, unit.ThreadID)
	if err != nil {
		return thread.ProgressResult{}, err
	}
	columns, err := decodeTaskColumns(row)
	if err != nil {
		return thread.ProgressResult{}, err
	}
	lockExpect := map[string]any{
		"state":                string(thread.StateOpen),
		"lifecycle_version":    int64(unit.ExpectedLifecycleVersion),
		"current_execution_id": string(unit.ExecutionID),
	}
	writeExpect := map[string]any{
		"state":                string(thread.StateOpen),
		"lifecycle_version":    int64(unit.ExpectedLifecycleVersion),
		"current_execution_id": string(unit.ExecutionID),
	}
	values := map[string]any{
		"state":             string(thread.StateDone),
		"lifecycle_version": int64(unit.ExpectedLifecycleVersion + 1),
		"settled_at":        unit.At,
		"settled_reason":    "pipeline_succeeded",
	}
	// Only clear writer_execution_id if it matches unit.ExecutionID; never
	// clobber a newer writer execution.
	if columns.writerExecutionID == unit.ExecutionID {
		lockExpect["writer_execution_id"] = string(unit.ExecutionID)
		writeExpect["writer_execution_id"] = string(unit.ExecutionID)
		values["writer_execution_id"] = nil
	} else if columns.writerExecutionID == "" {
		lockExpect["writer_execution_id"] = nil
		writeExpect["writer_execution_id"] = nil
	} else {
		if writerRow, wErr := readRow(ctx, adapter.executor, unit.Owner, "executions", string(columns.writerExecutionID)); wErr == nil {
			if writerState := engine.ExecutionState(textValue(writerRow, "state")); !writerState.Terminal() {
				return thread.ProgressResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete thread while active writer execution %q is %q", columns.writerExecutionID, writerState))
			}
		}
		lockExpect["writer_execution_id"] = string(columns.writerExecutionID)
		writeExpect["writer_execution_id"] = string(columns.writerExecutionID)
	}
	if columns.currentExecution != unit.ExecutionID {
		return thread.ProgressResult{}, fault.New(fault.VersionConflict, "execution is not current")
	}
	if err := adapter.deliveryGuard(ctx, unit, row, lockExpect); err != nil {
		return thread.ProgressResult{}, err
	}
	if err := adapter.completionBarrier(ctx, unit.Owner, unit.ThreadID, row, lockExpect); err != nil {
		return thread.ProgressResult{}, err
	}
	result := thread.ProgressResult{LifecycleVersion: unit.ExpectedLifecycleVersion + 1}
	if _, err := execute(ctx, adapter.executor, unit.Owner, store.Unit{
		Locks:  []store.Lock{taskLock(unit.ThreadID, lockExpect), executionStateLock(unit.ExecutionID, engine.ExecutionSucceeded)},
		Writes: []store.Write{taskWrite(unit.ThreadID, writeExpect, values)},
	}); err != nil {
		return thread.ProgressResult{}, err
	}
	return result, nil
}

// Lifecycle and turn admission counters fence new siblings between scan and
// commit. Existing terminal rows cannot become active again.
func (adapter *Task) completionBarrier(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, row store.Row, expect map[string]any) error {
	expect["next_admission_seq"] = row.Values["next_admission_seq"]
	expect["question_id"] = nil
	for _, check := range []struct{ table, state string }{
		{store.TurnsTable, "queued"}, {store.TurnsTable, "running"}, {store.ThreadHandoffsTable, "open"},
		{"executions", "queued"}, {"executions", "running"},
	} {
		page, err := adapter.scanner.Query(ctx, scope, store.ScanQuery{Table: check.table,
			Equals: map[string]any{"thread_id": string(threadID), "state": check.state}, OrderBy: []store.Order{{Column: "id"}}, Limit: 1})
		if err != nil {
			return err
		}
		if len(page.Rows) > 0 {
			return fault.New(fault.VersionConflict, "thread still has active work")
		}
	}
	return nil
}

// Get reads one scoped task and its conversation.
func (adapter *Task) Get(ctx context.Context, scope tenancy.Scope, identity id.ThreadID) (thread.Thread, error) {
	row, err := adapter.readTaskRow(ctx, scope, identity)
	if err != nil {
		return thread.Thread{}, err
	}
	columns, err := decodeTaskColumns(row)
	if err != nil {
		return thread.Thread{}, err
	}
	messages, err := adapter.messages(ctx, scope, identity)
	if err != nil {
		return thread.Thread{}, err
	}
	return taskValue(identity, scope, columns, messages), nil
}

// History reads one stable history page merged from the task's executions,
// conversation messages and its outstanding question.
func (adapter *Task) History(ctx context.Context, scope tenancy.Scope, identity id.ThreadID, query thread.HistoryQuery) (thread.HistoryPage, error) {
	row, err := adapter.readTaskRow(ctx, scope, identity)
	if err != nil {
		return thread.HistoryPage{}, err
	}
	columns, err := decodeTaskColumns(row)
	if err != nil {
		return thread.HistoryPage{}, err
	}
	limit := query.Limit
	if limit < 0 || limit > store.MaxQueryLimit {
		return thread.HistoryPage{}, fault.New(fault.InvalidInput, "history limit is outside the allowed range")
	}
	if limit == 0 {
		limit = defaultHistoryLimit
	}
	var cursor *historyCursor
	if query.Cursor != "" {
		decoded, err := decodeHistoryCursor(query.Cursor, scope, identity)
		if err != nil {
			return thread.HistoryPage{}, err
		}
		cursor = &decoded
	}
	records, err := adapter.historyEntries(ctx, scope, identity, columns)
	if err != nil {
		return thread.HistoryPage{}, err
	}
	sort.SliceStable(records, func(left, right int) bool {
		return historyLess(records[left], records[right])
	})
	filtered := records
	if cursor != nil {
		filtered = make([]historyRecord, 0, len(records))
		for _, record := range records {
			if historyAfter(record, *cursor) {
				filtered = append(filtered, record)
			}
		}
	}
	page := thread.HistoryPage{}
	if len(filtered) > limit {
		filtered = filtered[:limit]
		last := filtered[len(filtered)-1]
		next, err := encodeHistoryCursor(scope, identity, last.entry.At, string(last.entry.Kind), last.identity)
		if err != nil {
			return thread.HistoryPage{}, err
		}
		page.NextCursor = next
	}
	page.Entries = make([]thread.HistoryEntry, 0, len(filtered))
	for _, record := range filtered {
		page.Entries = append(page.Entries, record.entry)
	}
	return page, nil
}

// historyRecord is one merged history entry with its durable row identity. The
// identity is the keyset tie-breaker, so two messages with identical bodies at
// the same instant still page without duplication.
type historyRecord struct {
	entry    thread.HistoryEntry
	identity string
}

// historyEntries merges the three durable history sources.
func (adapter *Task) historyEntries(ctx context.Context, scope tenancy.Scope, identity id.ThreadID, columns taskColumns) ([]historyRecord, error) {
	var records []historyRecord
	executions, err := scanAll(ctx, adapter.scanner, scope, store.ScanQuery{
		Table:   "executions",
		Equals:  map[string]any{"thread_id": string(identity)},
		OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return nil, err
	}
	for _, row := range executions {
		executionID := id.ExecutionID(textValue(row, "id"))
		records = append(records, historyRecord{
			entry: thread.HistoryEntry{
				Kind:        thread.HistoryExecution,
				ExecutionID: executionID,
				State:       engine.ExecutionState(textValue(row, "state")),
				At:          timeValue(row, "created_at"),
			},
			identity: string(executionID),
		})
	}
	messages, err := scanAll(ctx, adapter.scanner, scope, store.ScanQuery{
		Table:   "thread_messages",
		Equals:  map[string]any{"thread_id": string(identity)},
		OrderBy: []store.Order{{Column: "at"}, {Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return nil, err
	}
	for _, row := range messages {
		references, err := decodeJSON[[]string](bytesValue(row, "refs"))
		if err != nil {
			return nil, err
		}
		message := thread.Message{
			Author:     id.PrincipalID(textValue(row, "author_id")),
			At:         timeValue(row, "at"),
			Body:       textValue(row, "body"),
			References: references,
		}
		records = append(records, historyRecord{
			entry: thread.HistoryEntry{
				Kind:    thread.HistoryMessage,
				Message: &message,
				At:      message.At,
			},
			identity: textValue(row, "id"),
		})
	}
	if columns.question != nil {
		question := *columns.question
		records = append(records, historyRecord{
			entry: thread.HistoryEntry{
				Kind:     thread.HistoryQuestion,
				Question: &question,
				At:       question.At,
			},
			identity: string(question.ID),
		})
	}
	return records, nil
}

// historyLess orders records by (at, kind, identity).
func historyLess(left, right historyRecord) bool {
	if !left.entry.At.Equal(right.entry.At) {
		return left.entry.At.Before(right.entry.At)
	}
	leftRank, rightRank := historyKindRank(string(left.entry.Kind)), historyKindRank(string(right.entry.Kind))
	if leftRank != rightRank {
		return leftRank < rightRank
	}
	return left.identity < right.identity
}

// historyAfter reports whether one record sorts strictly after the cursor key.
func historyAfter(record historyRecord, cursor historyCursor) bool {
	switch {
	case record.entry.At.After(cursor.At):
		return true
	case record.entry.At.Before(cursor.At):
		return false
	}
	rank, cursorRank := historyKindRank(string(record.entry.Kind)), historyKindRank(cursor.Kind)
	if rank != cursorRank {
		return rank > cursorRank
	}
	return record.identity > cursor.ID
}
