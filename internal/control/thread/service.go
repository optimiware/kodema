package thread

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// maxRestartReasonBytes bounds the optional restart reason text, matching
// api.MaxSubjectValueBytes so the recorded failure detail always passes public
// inspection validation.
const maxRestartReasonBytes = 4096

// Service orchestrates authorized task operations. Each mutation builds one
// complete commit unit: current membership and the initiator's current start
// authority are confirmed before the port, while versioned expectations travel
// in the unit so the port re-checks them at its atomic boundary and a
// lost-response retry reaches the receipt-first replay instead of failing
// early.
type Service struct {
	coding          *CodingAdmission
	clock           Clock
	ids             IDSource
	authorizer      authorize.Authorizer
	authority       authorize.AuthorityReader
	principals      identity.PrincipalReader
	pipelines       PipelineReader
	reader          Reader
	executions      ExecutionReader
	aggregates      ExecutionAggregateReader
	admission       Admission
	creates         CreatePort
	edits           EditPort
	starts          StartPort
	asks            AskPort
	replies         ReplyPort
	cancels         CancelPort
	completes       CompletePort
	progress        ProgressPort
	threadSnapshots ThreadSnapshotReader
	defaultTimeout  time.Duration
}

// NewService validates the task boundary dependencies.
func NewService(config ServiceConfig) (*Service, error) {
	if config.Clock == nil || config.IDs == nil || config.Authorizer == nil ||
		config.Authority == nil || config.Principals == nil || config.Pipelines == nil ||
		config.Reader == nil || config.Executions == nil || config.Aggregates == nil ||
		config.Admission == nil ||
		config.Creates == nil || config.Edits == nil || config.Starts == nil ||
		config.Asks == nil || config.Replies == nil || config.Cancels == nil ||
		config.Completes == nil || config.Progress == nil || config.DefaultTimeout <= 0 {
		return nil, fault.New(fault.InternalFailure, "task service requires clock, ids, authorizer, authority, principals, pipelines, reader, executions, aggregates, admission, every commit port and a positive default timeout")
	}
	return &Service{
		coding:          config.Coding,
		clock:           config.Clock,
		ids:             config.IDs,
		authorizer:      config.Authorizer,
		authority:       config.Authority,
		principals:      config.Principals,
		pipelines:       config.Pipelines,
		reader:          config.Reader,
		executions:      config.Executions,
		aggregates:      config.Aggregates,
		admission:       config.Admission,
		creates:         config.Creates,
		edits:           config.Edits,
		starts:          config.Starts,
		asks:            config.Asks,
		replies:         config.Replies,
		cancels:         config.Cancels,
		completes:       config.Completes,
		progress:        config.Progress,
		threadSnapshots: config.ThreadSnapshots,
		defaultTimeout:  config.DefaultTimeout,
	}, nil
}

// Create authorizes and commits one task creation. A plain create starts
// nothing; Start asks for creation plus admission in the same commit unit.
func (service *Service) Create(ctx context.Context, command CreateCommand) (CreateResult, error) {
	if err := validateProjectScope(command.Scope); err != nil {
		return CreateResult{}, err
	}
	operation := authorize.OperationName("thread.create")
	if command.Start {
		operation = "thread.create_and_start"
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return CreateResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return CreateResult{}, err
	}
	if command.ParentID != "" {
		if _, err := id.ParseThreadID(string(command.ParentID)); err != nil {
			return CreateResult{}, fault.Wrap(fault.InvalidInput, "parent_id is invalid", err)
		}
	}
	if err := validateTitle(command.Title); err != nil {
		return CreateResult{}, err
	}
	metadata, err := parseMetadata(command.Metadata)
	if err != nil {
		return CreateResult{}, err
	}
	if !command.Start && command.Run.HasRunOptions() || command.Run.Intent != "" && command.Run.Intent != api.IntentBuild {
		return CreateResult{}, fault.New(fault.InvalidInput, "only create_and_start accepts Build intent")
	}
	if err := validateRun(command.Run, command.PipelineID, command.Inputs, command.CompletesThread); err != nil {
		return CreateResult{}, err
	}
	if command.Start && command.PipelineID == "" && command.Run.Intent != api.IntentBuild {
		return CreateResult{}, fault.New(fault.InvalidInput, "create_and_start requires a selected pipeline")
	}
	if result, hit, err := recoverCommand[CreateResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return CreateResult{}, err
	}
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := service.confirm(ctx, []authorize.AuthorityRead{membership}); err != nil {
		return CreateResult{}, err
	}
	var extra []authorize.AuthorityRead
	if command.Start {
		for _, op := range []authorize.OperationName{"thread.start", "thread.select_pipeline"} {
			if err := service.authorize(ctx, command.Actor, op, command.Scope); err != nil {
				return CreateResult{}, err
			}
			required, err := registryRequires(op)
			if err != nil {
				return CreateResult{}, err
			}
			extra = append(extra, newAuthorityRead(op, starterGrant(UnconditionalStartRequires(required), actor.Kind), authorize.CheckMembership, command.Scope, actor.ID, "", 0))
		}
		if err := service.confirm(ctx, extra); err != nil {
			return CreateResult{}, err
		}
	}
	if command.ParentID != "" {
		parent, err := service.reader.Get(ctx, command.Scope, command.ParentID)
		if err != nil {
			return CreateResult{}, err
		}
		if parent.Scope != command.Scope {
			return CreateResult{}, fault.New(fault.NotFound, "parent task is not present in this scope")
		}
	}
	// A plain create admits nothing, so it never reads the pipeline through
	// admission. No foreign key backs tasks.pipeline_id, so the scoped read is
	// what refuses a selection that is unknown or belongs to another project.
	var missingPipeline error
	if command.PipelineID != "" && !command.Start {
		if _, err := service.pipelines.Get(ctx, command.Scope, command.PipelineID); err != nil {
			if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
				return CreateResult{}, err
			}
			// The pipeline may be gone because it was deleted after this exact
			// create committed and its response was lost. The receipt-first
			// create port still has to observe the unit so the retry converges
			// on the original result; the port pins the pipeline row, so a
			// fresh create cannot commit against the missing selection.
			missingPipeline = err
		}
	}
	threadID, err := service.ids.NewThreadID()
	if err != nil {
		return CreateResult{}, err
	}
	if command.ParentID != "" && command.ParentID == threadID {
		return CreateResult{}, fault.New(fault.InvalidInput, "task cannot be its own parent")
	}
	now := service.clock.Now()
	created, err := service.newTaskEvent(event.TypeThreadCreated, command.Actor.ID, now, command.Scope, string(threadID), 1, command.ParentID, "")
	if err != nil {
		return CreateResult{}, err
	}
	unit := CreateUnit{
		Owner:            command.Scope,
		ThreadID:         threadID,
		ParentID:         command.ParentID,
		Title:            command.Title,
		Description:      command.Description,
		Metadata:         metadata,
		SelectedPipeline: command.PipelineID,
		Inputs:           cloneInputs(command.Inputs),
		Initiator:        command.Actor.ID,
		At:               now,
		Events:           []event.Envelope{created},
		Authority:        []authorize.AuthorityRead{membership},
		PostCommit:       []event.PostCommitEffect{{Kind: event.PostPublishEvent}},
	}
	commit := func(executionID id.ExecutionID, snapshotHash *[32]byte) (CreateResult, error) {
		record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, executionID, snapshotHash)
		if err != nil {
			return CreateResult{}, err
		}
		unit.Receipt = record
		unit.Audit = []event.Audit{audit}
		result, err := service.creates.Create(ctx, unit)
		if err != nil && missingPipeline != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return CreateResult{}, missingPipeline
			}
		}
		return result, err
	}
	if !command.Start {
		return commit("", nil)
	}
	run := runPlan{
		operation: operation, actor: actor, authenticated: command.Actor, options: command.Run,
		current: Thread{Scope: command.Scope, ID: threadID, ParentID: command.ParentID,
			Title: command.Title, Description: command.Description, Metadata: metadata},
		pipelineID: command.PipelineID, inputs: command.Inputs, completes: command.CompletesThread,
		conversation: []byte(emptyConversationJSON), metadata: command.Metadata,
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, authority []authorize.AuthorityRead) (CreateResult, error) {
		executionPrincipal, err := service.ids.NewPrincipalID()
		if err != nil {
			return CreateResult{}, err
		}
		newExecutionID, err := service.ids.NewExecutionID()
		if err != nil {
			return CreateResult{}, err
		}
		unit.SelectedPipeline = admitted.PipelineID
		if command.Run.Intent != "" {
			unit.Inputs = admitted.Snapshot.OrdinaryInputs()
		}
		unit.Start = &StartUnit{
			Guard:                    guard,
			Owner:                    command.Scope,
			ThreadID:                 threadID,
			PipelineID:               admitted.PipelineID,
			ExpectedLifecycleVersion: 0,
			ExpectedPipelineVersion:  admitted.PipelineVersion,
			Snapshot:                 admitted.Snapshot,
			Actions:                  cloneActions(admitted.Actions),
			Initiator:                command.Actor.ID,
			InitiatorKind:            actor.Kind,
			ExecutionPrincipal:       executionPrincipal,
			NewExecutionID:           newExecutionID,
			At:                       now,
		}
		unit.Authority = append(unit.Authority, extra...)
		unit.Authority = append(unit.Authority, authority...)
		unit.Authority = append(unit.Authority, newAuthorityRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(admitted.PipelineID), admitted.PipelineVersion))
		hash := admitted.Snapshot.YAMLSHA256
		queued, err := service.newEvent(event.TypeExecutionQueued, command.Actor.ID, now, command.Scope, string(newExecutionID), 1)
		if err != nil {
			return CreateResult{}, err
		}
		unit.Events = append(unit.Events, queued)
		unit.PostCommit = append(unit.PostCommit, event.PostCommitEffect{Kind: event.PostDispatch, Target: string(newExecutionID)})
		return commit(newExecutionID, &hash)
	})
}

// Edit authorizes and commits one content, comment or explicit selection edit.
func (service *Service) Edit(ctx context.Context, command EditCommand) (EditResult, error) {
	operation, err := editOperation(command.Kind)
	if err != nil {
		return EditResult{}, err
	}
	if err := validateProjectScope(command.Scope); err != nil {
		return EditResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return EditResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return EditResult{}, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return EditResult{}, err
	}
	if current.Scope != command.Scope {
		return EditResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	if err := service.confirmExecutionBinding(ctx, actor, current, false); err != nil {
		return EditResult{}, err
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return EditResult{}, err
	}
	now := service.clock.Now()
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	unit := EditUnit{
		Owner:     command.Scope,
		ThreadID:  command.ThreadID,
		Kind:      command.Kind,
		Authority: []authorize.AuthorityRead{membership},
	}
	if actor.Kind == identity.KindExecution {
		unit.ActorExecutionID = actor.ExecutionID
	}
	switch command.Kind {
	case EditContent:
		if err := validateTitle(command.Title); err != nil {
			return EditResult{}, err
		}
		metadata, err := parseMetadata(command.Metadata)
		if err != nil {
			return EditResult{}, err
		}
		unit.ExpectedContentVersion = command.ExpectedContentVersion
		unit.Title = command.Title
		unit.Description = command.Description
		unit.Metadata = metadata
		unit.Authority = append(unit.Authority, newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", 0))
	case EditComment:
		if command.Body == "" {
			return EditResult{}, fault.New(fault.InvalidInput, "comment body is empty")
		}
		for _, ref := range command.References {
			if strings.HasPrefix(strings.TrimSpace(ref), api.ThreadArchiveRefPrefix) {
				return EditResult{}, fault.New(fault.InvalidInput, "task comment references may not use the reserved thread-archive: prefix")
			}
		}
		unit.ExpectedContentVersion = command.ExpectedContentVersion
		unit.Message = &Message{
			Author:     command.Actor.ID,
			At:         now,
			Body:       command.Body,
			References: cloneStrings(command.References),
		}
		unit.Authority = append(unit.Authority, newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", 0))
	case EditSelectPipeline:
		if command.PipelineID == "" {
			return EditResult{}, fault.New(fault.InvalidInput, "select_pipeline requires a pipeline id")
		}
		definition, err := service.pipelines.Get(ctx, command.Scope, command.PipelineID)
		if err != nil {
			return EditResult{}, err
		}
		unit.ExpectedLifecycleVersion = command.ExpectedLifecycleVersion
		unit.PipelineID = command.PipelineID
		unit.Inputs = cloneInputs(command.Inputs)
		unit.StartAuthority = command.Actor.ID
		unit.ExpectedPipelineVersion = definition.Version
		unit.Authority = append(unit.Authority,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
			newAuthorityRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(command.PipelineID), definition.Version),
		)
	default:
		return EditResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("unknown edit kind %q", command.Kind))
	}
	if err := service.confirm(ctx, nonVersionedReads(unit.Authority)); err != nil {
		return EditResult{}, err
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return EditResult{}, err
	}
	unit.Receipt = record
	unit.Audit = []event.Audit{audit}
	return service.edits.Edit(ctx, unit)
}

// Start authorizes and commits one task start, optionally switching the task's
// selected pipeline and/or inputs atomically in the same transaction.
func (service *Service) Start(ctx context.Context, command StartCommand) (StartResult, error) {
	const operation authorize.OperationName = "thread.start"
	const selectOperation authorize.OperationName = "thread.select_pipeline"
	if err := validateProjectScope(command.Scope); err != nil {
		return StartResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return StartResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return StartResult{}, err
	}
	if err := validateRun(command.Run, command.PipelineID, command.Inputs, command.CompletesThread); err != nil {
		return StartResult{}, err
	}
	registered, ok := authorize.LookupOperation(operation)
	if !ok {
		return StartResult{}, fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", operation))
	}
	conditional := authorize.ConditionalGrantChecks(registered, actor)
	operator := len(conditional) != 0
	if operator && !command.AllowsOperatorRetry() {
		return StartResult{}, fault.New(fault.Forbidden, "operator retries cannot override the failed execution")
	}
	if result, hit, err := recoverCommand[StartResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return StartResult{}, err
	}
	if current.Scope != command.Scope {
		return StartResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	pipelineChanged := command.PipelineID != "" && command.PipelineID != current.SelectedPipeline
	inputsProvided := command.Inputs != nil
	changingSelection := command.PipelineID != "" || inputsProvided || command.Run.Intent != ""
	if changingSelection {
		if err := service.authorize(ctx, command.Actor, selectOperation, command.Scope); err != nil {
			return StartResult{}, err
		}
		if _, err := service.confirmActor(ctx, command.Actor, selectOperation, command.Scope); err != nil {
			return StartResult{}, err
		}
	}
	if current.PurgedAt != nil {
		return StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("thread %q has been purged and cannot be reopened", current.ID))
	}
	switch current.State {
	case StateOpen:
	case StateDone:
		// A completed stage may transition atomically to a different pipeline
		// stage when authorized with pipeline-selection authority; an ordinary
		// start without a pipeline switch keeps done terminal.
		if !pipelineChanged && command.Run.Intent != api.IntentBuild {
			return StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit start", current.State))
		}
	case StateSettled:
		// An unpurged settled thread may be reopened by starting work.
	default:
		return StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit start", current.State))
	}
	targetPipeline := current.SelectedPipeline
	if command.PipelineID != "" || command.Run.Intent != "" {
		targetPipeline = command.PipelineID
	}
	if targetPipeline == "" && command.Run.Intent != api.IntentBuild && !operator {
		return StartResult{}, fault.New(fault.InvalidInput, "task has no selected pipeline")
	}
	targetInputs := cloneInputs(current.Inputs)
	if inputsProvided || command.Run.Intent != "" {
		targetInputs = cloneInputs(command.Inputs)
	}
	requires := registered.Requires
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if !operator {
		// A demotion during preparation must not turn a fresh start into a
		// conditional retry without the failed-current execution guard.
		membership.Required = UnconditionalStartRequires(requires)
	}
	membership.Required = starterGrant(membership.Required, actor.Kind)
	preConfirm := []authorize.AuthorityRead{membership}
	var selectMembership *authorize.AuthorityRead
	if changingSelection {
		selectRequires, err := registryRequires(selectOperation)
		if err != nil {
			return StartResult{}, err
		}
		read := newAuthorityRead(selectOperation, selectRequires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
		selectMembership = &read
		preConfirm = append(preConfirm, read)
	}
	if err := service.confirm(ctx, preConfirm); err != nil {
		return StartResult{}, err
	}
	now := service.clock.Now()
	conversation, err := service.conversationSnapshot(ctx, current)
	if err != nil {
		return StartResult{}, err
	}
	executionPrincipal, err := service.ids.NewPrincipalID()
	if err != nil {
		return StartResult{}, err
	}
	newExecutionID, err := service.ids.NewExecutionID()
	if err != nil {
		return StartResult{}, err
	}
	predecessor, known, err := service.predecessor(ctx, command.Scope, current.CurrentExecution)
	if err != nil {
		return StartResult{}, err
	}
	run := runPlan{
		operation: operation, current: current, actor: actor, authenticated: command.Actor, expected: command.ExpectedLifecycleVersion,
		options: command.Run, pipelineID: targetPipeline, inputs: targetInputs, completes: command.CompletesThread,
		prior: predecessor, conversation: conversation, operator: operator,
	}
	if operator {
		if current.State != StateOpen || !known || predecessor.State != engine.ExecutionFailed ||
			predecessor.Selection == nil || predecessor.Selection.PipelineID == "" {
			return StartResult{}, fault.New(fault.Forbidden, "operator retry requires a failed current execution")
		}
		run.resume(predecessor.Selection)
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, selected []authorize.AuthorityRead) (StartResult, error) {
		dispatch := !admitted.Snapshot.WritesWorkRefEnabled() || current.CurrentExecution == "" || (known && (predecessor.ReadOnly || predecessor.StopEvidence.IsConfirmed()))
		if dispatch && admitted.Snapshot.WritesWorkRefEnabled() {
			dispatch, err = service.otherWritersStopped(ctx, current)
			if err != nil {
				return StartResult{}, err
			}
		}
		authority := []authorize.AuthorityRead{
			membership,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
			newAuthorityRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(admitted.PipelineID), admitted.PipelineVersion),
		}
		if selectMembership != nil {
			authority = append(authority, *selectMembership)
		}
		for _, check := range conditional {
			authority = append(authority, newAuthorityRead(operation, requires, check, command.Scope, actor.ID, string(current.CurrentExecution), predecessor.Version))
		}
		hash := admitted.Snapshot.YAMLSHA256
		record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, newExecutionID, &hash)
		if err != nil {
			return StartResult{}, err
		}
		queued, err := service.newEvent(event.TypeExecutionQueued, command.Actor.ID, now, command.Scope, string(newExecutionID), 1)
		if err != nil {
			return StartResult{}, err
		}
		effects := []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
		if dispatch {
			effects = append(effects, event.PostCommitEffect{Kind: event.PostDispatch, Target: string(newExecutionID)})
		}
		unit := StartUnit{
			Guard:                    guard,
			ObservedCurrent:          current.CurrentExecution,
			ObservedState:            predecessor.State,
			Owner:                    command.Scope,
			ThreadID:                 command.ThreadID,
			PipelineID:               admitted.PipelineID,
			ExpectedState:            current.State,
			ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
			ExpectedPipelineVersion:  admitted.PipelineVersion,
			Inputs:                   cloneInputs(command.Inputs),
			UpdateInputs:             inputsProvided,
			UpdateInitiator:          true,
			Snapshot:                 admitted.Snapshot,
			Actions:                  cloneActions(admitted.Actions),
			Initiator:                actor.ID,
			InitiatorKind:            actor.Kind,
			ExecutionPrincipal:       executionPrincipal,
			NewExecutionID:           newExecutionID,
			At:                       now,
			Receipt:                  record,
			Audit:                    []event.Audit{audit},
			Events:                   []event.Envelope{queued},
			Authority:                append(authority, selected...),
			PostCommit:               effects,
		}
		if command.Run.Intent != "" || operator {
			unit.Inputs, unit.UpdateInputs = admitted.Snapshot.OrdinaryInputs(), true
		}
		return service.starts.Start(ctx, unit)
	})
}

// Restart atomically cancels any active nonterminal execution on an open task
// as superseded (without faking a review rejection), optionally updates the
// selected pipeline and/or inputs, and queues a fresh replacement execution
// that honors Kodema's confirmed-stop predecessor dispatch barrier.
func (service *Service) Restart(ctx context.Context, command RestartCommand) (RestartResult, error) {
	const operation authorize.OperationName = "thread.restart"
	const startOperation authorize.OperationName = "thread.start"
	const cancelOperation authorize.OperationName = "thread.cancel"
	const selectOperation authorize.OperationName = "thread.select_pipeline"
	if err := validateProjectScope(command.Scope); err != nil {
		return RestartResult{}, err
	}
	if !utf8.ValidString(command.Reason) || strings.ContainsRune(command.Reason, 0) {
		return RestartResult{}, fault.New(fault.InvalidInput, "restart reason is not valid UTF-8")
	}
	if len(command.Reason) > maxRestartReasonBytes {
		return RestartResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("restart reason is %d bytes; at most %d are allowed", len(command.Reason), maxRestartReasonBytes))
	}
	if err := validateRun(command.Run, command.PipelineID, command.Inputs, command.CompletesThread); err != nil {
		return RestartResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return RestartResult{}, err
	}
	if _, err := service.confirmActor(ctx, command.Actor, operation, command.Scope); err != nil {
		return RestartResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, startOperation, command.Scope); err != nil {
		return RestartResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, startOperation, command.Scope)
	if err != nil {
		return RestartResult{}, err
	}
	if result, hit, err := recoverCommand[RestartResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return RestartResult{}, err
	}
	if current.Scope != command.Scope {
		return RestartResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	if current.State != StateOpen {
		return RestartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit restart", current.State))
	}
	inputsProvided := command.Inputs != nil
	changingSelection := command.PipelineID != "" || inputsProvided || command.Run.Intent != ""
	if changingSelection {
		if err := service.authorize(ctx, command.Actor, selectOperation, command.Scope); err != nil {
			return RestartResult{}, err
		}
		if _, err := service.confirmActor(ctx, command.Actor, selectOperation, command.Scope); err != nil {
			return RestartResult{}, err
		}
	}
	targetPipeline := current.SelectedPipeline
	if command.PipelineID != "" || command.Run.Intent != "" {
		targetPipeline = command.PipelineID
	}
	if targetPipeline == "" && command.Run.Intent != api.IntentBuild {
		return RestartResult{}, fault.New(fault.InvalidInput, "task has no selected pipeline")
	}
	targetInputs := cloneInputs(current.Inputs)
	if inputsProvided || command.Run.Intent != "" {
		targetInputs = cloneInputs(command.Inputs)
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return RestartResult{}, err
	}
	startRequires, err := registryRequires(startOperation)
	if err != nil {
		return RestartResult{}, err
	}
	now := service.clock.Now()
	targetPredecessor, predecessor, known, err := service.resolveLifecycleTargetExecution(ctx, command.Scope, current)
	if err != nil {
		return RestartResult{}, err
	}
	var (
		aggregate    engine.Execution
		cancelCommit *flow.Commit
	)
	if known {
		aggregate, cancelCommit, err = service.cancelReductionWithReason(ctx, command.Scope, targetPredecessor, flow.CancelSuperseded, command.Reason, now)
		if err != nil {
			return RestartResult{}, err
		}
		if err := ValidateCancellationCommit(aggregate.Version, targetPredecessor, aggregate, cancelCommit); err != nil {
			return RestartResult{}, err
		}
	}
	if err := service.authorize(ctx, command.Actor, cancelOperation, command.Scope); err != nil {
		return RestartResult{}, err
	}
	if _, err := service.confirmActor(ctx, command.Actor, cancelOperation, command.Scope); err != nil {
		return RestartResult{}, err
	}
	membershipReads := []authorize.AuthorityRead{
		newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0),
		newAuthorityRead(startOperation, starterGrant(UnconditionalStartRequires(startRequires), actor.Kind), authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0),
	}
	cancelRequires, err := registryRequires(cancelOperation)
	if err != nil {
		return RestartResult{}, err
	}
	membershipReads = append(membershipReads, newAuthorityRead(cancelOperation, cancelRequires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0))
	if changingSelection {
		selectRequires, err := registryRequires(selectOperation)
		if err != nil {
			return RestartResult{}, err
		}
		membershipReads = append(membershipReads, newAuthorityRead(selectOperation, selectRequires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0))
	}
	if err := service.confirm(ctx, membershipReads); err != nil {
		return RestartResult{}, err
	}
	conversation, err := service.conversationSnapshot(ctx, current)
	if err != nil {
		return RestartResult{}, err
	}
	executionPrincipal, err := service.ids.NewPrincipalID()
	if err != nil {
		return RestartResult{}, err
	}
	newExecutionID, err := service.ids.NewExecutionID()
	if err != nil {
		return RestartResult{}, err
	}
	run := runPlan{
		operation: operation, current: current, actor: actor, authenticated: command.Actor, expected: command.ExpectedLifecycleVersion,
		options: command.Run, pipelineID: targetPipeline, inputs: targetInputs, completes: command.CompletesThread,
		prior: predecessor, conversation: conversation,
	}
	if command.Run.Intent == "" && predecessor.Selection != nil && predecessor.Selection.Intent != "" {
		if changingSelection || command.CompletesThread != nil {
			return RestartResult{}, fault.New(fault.InvalidInput, "changing a coding selection requires explicit intent")
		}
		run.resume(predecessor.Selection)
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, selected []authorize.AuthorityRead) (RestartResult, error) {
		authority := append(membershipReads, selected...)
		authority = append(authority,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
			newAuthorityRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(admitted.PipelineID), admitted.PipelineVersion),
		)
		if known {
			authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(targetPredecessor), aggregate.Version))
		}
		hash := admitted.Snapshot.YAMLSHA256
		record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, newExecutionID, &hash)
		if err != nil {
			return RestartResult{}, err
		}
		audit.Detail = command.Reason
		queued, err := service.newEvent(event.TypeExecutionQueued, command.Actor.ID, now, command.Scope, string(newExecutionID), 1)
		if err != nil {
			return RestartResult{}, err
		}
		events := []event.Envelope{queued}
		if cancelCommit != nil {
			events, err = event.AppendLifecycleProjection(events, event.NewExecutionPreImage(command.Scope, aggregate), *cancelCommit)
			if err != nil {
				return RestartResult{}, err
			}
		}
		dispatch := !admitted.Snapshot.WritesWorkRefEnabled() || targetPredecessor == "" || (cancelCommit == nil && known && predecessor.StopEvidence.IsConfirmed())
		if dispatch && admitted.Snapshot.WritesWorkRefEnabled() {
			dispatch, err = service.otherWritersStopped(ctx, current)
			if err != nil {
				return RestartResult{}, err
			}
		}
		effects := []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
		if dispatch {
			effects = append(effects, event.PostCommitEffect{Kind: event.PostDispatch, Target: string(newExecutionID)})
		}
		unit := StartUnit{
			Guard:                    guard,
			ObservedCurrent:          current.CurrentExecution,
			ObservedState:            predecessor.State,
			Owner:                    command.Scope,
			ThreadID:                 command.ThreadID,
			PipelineID:               admitted.PipelineID,
			ExpectedState:            StateOpen,
			ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
			ExpectedPipelineVersion:  admitted.PipelineVersion,
			Inputs:                   cloneInputs(command.Inputs),
			UpdateInputs:             inputsProvided,
			UpdateInitiator:          true,
			Snapshot:                 admitted.Snapshot,
			Actions:                  cloneActions(admitted.Actions),
			Initiator:                actor.ID,
			InitiatorKind:            actor.Kind,
			ExecutionPrincipal:       executionPrincipal,
			NewExecutionID:           newExecutionID,
			At:                       now,
			Receipt:                  record,
			Audit:                    []event.Audit{audit},
			Events:                   events,
			Authority:                authority,
			PostCommit:               effects,
		}
		if run.options.Intent != "" {
			unit.Inputs, unit.UpdateInputs = admitted.Snapshot.OrdinaryInputs(), true
		}
		if known {
			unit.ExpectedExecutionVersion = aggregate.Version
			unit.CancelCommit = cancelCommit
			if cancelCommit != nil {
				unit.CredentialUpdate = &token.Credential{}
			}
		}
		committed, err := service.starts.Start(ctx, unit)
		if err != nil {
			return RestartResult{}, err
		}
		return RestartResult{
			ExecutionID:         committed.ExecutionID,
			SupersededExecution: committed.SupersededExecution,
			LifecycleVersion:    committed.LifecycleVersion,
			Replayed:            committed.Replayed,
		}, nil
	})
}

// Ask authorizes and commits one indivisible conversation handoff.
func (service *Service) Ask(ctx context.Context, command AskCommand) (AskResult, error) {
	const operation authorize.OperationName = "thread.ask"
	if err := validateProjectScope(command.Scope); err != nil {
		return AskResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return AskResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return AskResult{}, err
	}
	if result, hit, err := recoverCommand[AskResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return AskResult{}, err
	}
	if current.Scope != command.Scope {
		return AskResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	if err := service.confirmExecutionBinding(ctx, actor, current, false); err != nil {
		return AskResult{}, err
	}
	switch current.State {
	case StateDone, StateCancelled:
		return AskResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit ask", current.State))
	case StateOpen:
	case StateWaiting:
		// Legacy ports without a receipt reader can still recover an ask
		// at commit. Never observe coding work for a non-open thread.
		if current.BaseCommit != "" {
			return AskResult{}, conflict("lifecycle_changed", "thread is already waiting")
		}
	default:
		return AskResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit ask", current.State))
	}
	if command.Question == "" || !utf8.ValidString(command.Question) || strings.ContainsRune(command.Question, 0) {
		return AskResult{}, fault.New(fault.InvalidInput, "question is empty")
	}
	if !command.Assignment.Valid() {
		return AskResult{}, fault.New(fault.InvalidInput, "question assignment is invalid")
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return AskResult{}, err
	}
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := service.confirm(ctx, []authorize.AuthorityRead{membership}); err != nil {
		return AskResult{}, err
	}
	questionID, err := service.ids.NewQuestionID()
	if err != nil {
		return AskResult{}, err
	}
	now := service.clock.Now()
	var (
		targetExec id.ExecutionID
		view       ExecutionView
		known      bool
	)
	if actor.Kind == identity.KindExecution {
		targetExec = actor.ExecutionID
		view, known, err = service.predecessor(ctx, command.Scope, targetExec)
	} else {
		targetExec, view, known, err = service.resolveLifecycleTargetExecution(ctx, command.Scope, current)
	}
	if err != nil {
		return AskResult{}, err
	}
	authority := []authorize.AuthorityRead{
		membership,
		newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
	}
	unit := AskUnit{
		SourceExecution:          targetExec,
		Selection:                &Continuation{PipelineID: current.SelectedPipeline, Initiator: current.Initiator, Inputs: current.Inputs},
		Owner:                    command.Scope,
		ThreadID:                 command.ThreadID,
		ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
		QuestionID:               questionID,
		Question:                 command.Question,
		Assignment:               command.Assignment,
		References:               cloneStrings(command.References),
		CredentialUpdate:         &token.Credential{},
	}
	if actor.Kind == identity.KindExecution {
		unit.ActorExecutionID = actor.ExecutionID
	}
	if known && view.Selection != nil && view.Selection.PipelineID != "" {
		interrupted := *view.Selection
		unit.Selection = &interrupted
		if unit.Selection.Initiator == "" && unit.Selection.InitiatorKind == "" && current.BaseCommit == "" {
			unit.Selection.Initiator = current.Initiator
		}
	} else if current.SelectedPipeline != "" && !known && current.BaseCommit == "" {
		def, err := service.pipelines.Get(ctx, command.Scope, current.SelectedPipeline)
		if err != nil {
			return AskResult{}, err
		}
		unit.Selection.Hash = sha256.Sum256(def.YAML)
		unit.DefinitionVersion = def.Version
		if policy, err := pipeline.InspectCoding(def.YAML); err != nil || policy.Coding {
			return AskResult{}, fault.New(fault.InvalidInput, "an idle selection cannot authorize a coding handoff")
		}
	}
	coding := current.BaseCommit != "" || unit.Selection.Intent != "" || unit.Selection.Pin != nil
	// A generic handoff may interrupt a run even when its original
	// starter cannot start again. Preserve the kind and reauthorize at reply.
	if coding && unit.Selection.PipelineID != "" {
		if !unit.Selection.hasStarter() {
			return AskResult{}, fault.New(fault.VersionConflict, "missing coding starter provenance")
		}
		start, _, err := service.initiatorStartRead(ctx, current.Scope, unit.Selection.Initiator, unit.Selection.InitiatorKind)
		if err != nil {
			return AskResult{}, err
		}
		authority = append(authority, start)
	}
	if coding {
		if actor.Kind == identity.KindExecution && view.ReadOnly {
			return AskResult{}, fault.New(fault.Forbidden, "a reader may not interrupt a coding thread")
		}
		if !validHandoffText(command.Question) {
			return AskResult{}, fault.New(fault.InvalidInput, "ineligible coding handoff")
		}
		if current.BaseCommit == "" || targetExec != "" && (!known || view.Selection == nil || view.Selection.PipelineID == "") {
			return AskResult{}, fault.New(fault.VersionConflict, "missing interrupted workspace")
		}
		unit.References = normalizedRefs(command.References)
		if err := api.ValidateHandoffReferences(slices.Concat(unit.Selection.References, unit.References)); err != nil {
			return AskResult{}, fault.Wrap(fault.InvalidInput, "invalid coding handoff references", err)
		}
	}
	var aggregate engine.Execution
	if known {
		aggregate, unit.Commit, err = service.cancelReduction(ctx, command.Scope, targetExec, now)
		if err != nil {
			return AskResult{}, err
		}
		unit.ExpectedExecutionVersion = aggregate.Version
		authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(targetExec), aggregate.Version))
		if err := ValidateCancellationCommit(unit.ExpectedExecutionVersion, targetExec, aggregate, unit.Commit); err != nil {
			return AskResult{}, err
		}
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return AskResult{}, err
	}
	questionEvent, err := service.newTaskEventWithData(event.TypeThreadQuestion, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, taskEventData{
		ParentID:   current.ParentID,
		ActorKind:  actor.Kind,
		QuestionID: questionID,
		Question:   command.Question,
		Assignment: command.Assignment.String(),
		References: normalizeTaskReferences(unit.References),
	})
	if err != nil {
		return AskResult{}, err
	}
	events := []event.Envelope{questionEvent}
	if unit.Commit != nil {
		events, err = event.AppendLifecycleProjection(events, event.NewExecutionPreImage(command.Scope, aggregate), *unit.Commit)
		if err != nil {
			return AskResult{}, err
		}
	}
	unit.Receipt = record
	unit.Audit = []event.Audit{audit}
	unit.Events = events
	unit.Authority = authority
	unit.PostCommit = []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
	if coding && (unit.Selection.PipelineID != "" || targetExec != "") {
		return service.askWorkspace(ctx, current, command.Actor, view, unit)
	}
	return service.asks.Ask(ctx, unit)
}

// Reply authorizes and commits one indivisible assigned reply, clearing the
// pending question and transitioning waiting -> open. When the task has a
// selected pipeline, reply also atomically admits a fresh replacement execution.
func (service *Service) Reply(ctx context.Context, command ReplyCommand) (ReplyResult, error) {
	const operation authorize.OperationName = "thread.reply"
	if err := validateProjectScope(command.Scope); err != nil {
		return ReplyResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return ReplyResult{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return ReplyResult{}, err
	}
	if actor.Kind == identity.KindService && (command.Actor.Version == 0 || command.Actor.Version != actor.Version) {
		return ReplyResult{}, fault.New(fault.Forbidden, "respondent credential changed")
	}
	if result, hit, err := recoverCommand[ReplyResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return ReplyResult{}, err
	}
	if current.Scope != command.Scope {
		return ReplyResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	var assignment request.Assignment
	switch current.State {
	case StateDone, StateCancelled:
		return ReplyResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit reply", current.State))
	case StateWaiting:
		if current.Question == nil || current.Question.ID != command.QuestionID {
			return ReplyResult{}, fault.New(fault.VersionConflict, "task has no matching outstanding question")
		}
		if current.Question.Version != command.ExpectedQuestionVersion {
			return ReplyResult{}, fault.New(fault.VersionConflict, "stale question version")
		}
		if err := enforceAssignment(actor, current.Question.Assignment); err != nil {
			return ReplyResult{}, err
		}
		assignment = current.Question.Assignment
	case StateOpen:
		// Do not even attempt a bound observation without an outstanding
		// question and verified assignment. Older ports also replay at commit.
		if current.BaseCommit != "" {
			return ReplyResult{}, conflict("lifecycle_changed", "thread is not waiting")
		}
	default:
		return ReplyResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit reply", current.State))
	}
	if command.Answer == "" || !utf8.ValidString(command.Answer) || strings.ContainsRune(command.Answer, 0) {
		return ReplyResult{}, fault.New(fault.InvalidInput, "reply answer is empty")
	}
	var binding *Continuation
	if current.Question != nil {
		binding = current.Question.Selection
	}
	// Pre-upgrade waiting threads may only have the interrupted execution.
	if binding == nil && current.CurrentExecution != "" && current.BaseCommit == "" {
		view, _, err := service.predecessor(ctx, command.Scope, current.CurrentExecution)
		if err != nil {
			return ReplyResult{}, err
		}
		binding = view.Selection
	}
	var starterKind identity.PrincipalKind
	if binding != nil {
		starterKind = binding.InitiatorKind
		if starterKind != "" && !binding.hasStarter() {
			return ReplyResult{}, fault.New(fault.VersionConflict, "invalid handoff starter provenance")
		}
		current.SelectedPipeline, current.Inputs = binding.PipelineID, binding.Inputs
		if binding.Initiator != "" {
			current.Initiator = binding.Initiator
		}
	}
	if current.BaseCommit != "" || binding != nil && (binding.Intent != "" || binding.Pin != nil) {
		if binding == nil || binding.PipelineID == "" && (binding.Intent != "" || binding.Pin != nil || current.CurrentExecution != "") {
			return ReplyResult{}, fault.New(fault.VersionConflict, "missing coding handoff selection")
		}
		if binding.PipelineID != "" && !binding.hasStarter() {
			return ReplyResult{}, fault.New(fault.VersionConflict, "missing coding starter provenance")
		}
		if !validHandoffText(command.Answer) {
			return ReplyResult{}, fault.New(fault.InvalidInput, "invalid coding handoff answer")
		}
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return ReplyResult{}, err
	}
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	// A current grant to read a reply result does not suffice to answer a
	// live question. Carry the narrower assignment through the commit too.
	assignmentGrant := membership
	if assignment.Kind == request.AssignmentRole {
		assignmentGrant.Required = authorize.Requires{HumanRoles: []tenancy.Role{assignment.Role}, Execution: authorize.ExecNone}
	} else if assignment.Kind == request.AssignmentService {
		assignmentGrant.Required = authorize.Requires{AnyEnabledService: true, Execution: authorize.ExecNone}
	}
	if current.SelectedPipeline == "" {
		if err := service.confirm(ctx, []authorize.AuthorityRead{membership}); err != nil {
			return ReplyResult{}, err
		}
		now := service.clock.Now()
		record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
		if err != nil {
			return ReplyResult{}, err
		}
		replied, err := service.newTaskEventWithData(event.TypeThreadReply, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, taskEventData{
			ParentID:   current.ParentID,
			ActorKind:  actor.Kind,
			QuestionID: command.QuestionID,
			Answer:     command.Answer,
		})
		if err != nil {
			return ReplyResult{}, err
		}
		authority := []authorize.AuthorityRead{
			membership,
			assignmentGrant,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
		}
		unit := ReplyUnit{
			RespondentVersion:        command.Actor.Version,
			RespondentScope:          command.Actor.Scope,
			Owner:                    command.Scope,
			ThreadID:                 command.ThreadID,
			ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
			QuestionID:               command.QuestionID,
			ExpectedQuestionVersion:  command.ExpectedQuestionVersion,
			Assignment:               assignment,
			Answer:                   command.Answer,
			Initiator:                current.Initiator,
			At:                       now,
			Receipt:                  record,
			Audit:                    []event.Audit{audit},
			Events:                   []event.Envelope{replied},
			Authority:                authority,
			PostCommit:               []event.PostCommitEffect{{Kind: event.PostPublishEvent}},
		}
		return service.replies.Reply(ctx, unit)
	}
	startRead, initiatorPrincipal, err := service.initiatorStartRead(ctx, command.Scope, current.Initiator, starterKind)
	if err != nil {
		return ReplyResult{}, err
	}
	if err := service.confirm(ctx, []authorize.AuthorityRead{membership, startRead}); err != nil {
		return ReplyResult{}, err
	}
	now := service.clock.Now()
	answer := &Message{Author: command.Actor.ID, At: now, Body: command.Answer}
	conversation, err := service.conversationSnapshotForReply(ctx, current, answer)
	if err != nil {
		return ReplyResult{}, err
	}
	executionPrincipal, err := service.ids.NewPrincipalID()
	if err != nil {
		return ReplyResult{}, err
	}
	newExecutionID, err := service.ids.NewExecutionID()
	if err != nil {
		return ReplyResult{}, err
	}
	var predecessor ExecutionView
	var hasPredecessor bool
	var completesThread *bool
	if current.CurrentExecution != "" {
		predecessor, hasPredecessor, err = service.predecessor(ctx, command.Scope, current.CurrentExecution)
		if err != nil {
			return ReplyResult{}, err
		}
		if hasPredecessor {
			completesThread = cloneOptionalBool(predecessor.CompletesThread)
		}
		if current.BaseCommit != "" && (predecessor.Selection == nil || predecessor.Selection.Initiator != current.Initiator ||
			predecessor.Selection.InitiatorKind != starterKind) {
			return ReplyResult{}, fault.New(fault.VersionConflict, "interrupted execution starter changed")
		}
	}
	run := runPlan{
		operation: operation, current: current, actor: initiatorPrincipal, authenticated: command.Actor, expected: command.ExpectedLifecycleVersion,
		pipelineID: current.SelectedPipeline, inputs: current.Inputs, completes: completesThread,
		prior: predecessor, conversation: conversation, answer: command.Answer,
	}
	if binding != nil {
		run.resume(binding)
	}
	if current.Question != nil && len(current.Question.References) > 0 {
		run.options.References = slices.Concat(run.options.References, current.Question.References)
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, _ []authorize.AuthorityRead) (ReplyResult, error) {
		authority := []authorize.AuthorityRead{
			membership,
			assignmentGrant,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
			newAuthorityRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(admitted.PipelineID), admitted.PipelineVersion),
			startRead,
		}
		dispatch := current.CurrentExecution == ""
		if current.CurrentExecution != "" {
			dispatch = !admitted.Snapshot.WritesWorkRefEnabled() || hasPredecessor && (predecessor.ReadOnly || predecessor.StopEvidence.IsConfirmed())
			if hasPredecessor {
				authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(predecessor.ID), predecessor.Version))
			}
		}
		if dispatch && admitted.Snapshot.WritesWorkRefEnabled() {
			dispatch, err = service.otherWritersStopped(ctx, current)
			if err != nil {
				return ReplyResult{}, err
			}
		}
		hash := admitted.Snapshot.YAMLSHA256
		record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, newExecutionID, &hash)
		if err != nil {
			return ReplyResult{}, err
		}
		replied, err := service.newTaskEventWithData(event.TypeThreadReply, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, taskEventData{
			ParentID:    current.ParentID,
			ActorKind:   actor.Kind,
			QuestionID:  command.QuestionID,
			Answer:      command.Answer,
			ExecutionID: newExecutionID,
		})
		if err != nil {
			return ReplyResult{}, err
		}
		queued, err := service.newEvent(event.TypeExecutionQueued, initiatorPrincipal.ID, now, command.Scope, string(newExecutionID), 1)
		if err != nil {
			return ReplyResult{}, err
		}
		effects := []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
		if dispatch {
			effects = append(effects, event.PostCommitEffect{Kind: event.PostDispatch, Target: string(newExecutionID)})
		}
		unit := ReplyUnit{
			RespondentVersion:        command.Actor.Version,
			RespondentScope:          command.Actor.Scope,
			Guard:                    guard,
			Owner:                    command.Scope,
			ThreadID:                 command.ThreadID,
			PipelineID:               admitted.PipelineID,
			ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
			QuestionID:               command.QuestionID,
			ExpectedQuestionVersion:  command.ExpectedQuestionVersion,
			Assignment:               assignment,
			Answer:                   command.Answer,
			Initiator:                current.Initiator,
			InitiatorKind:            initiatorPrincipal.Kind,
			ExpectedPipelineVersion:  admitted.PipelineVersion,
			Snapshot:                 admitted.Snapshot,
			Actions:                  cloneActions(admitted.Actions),
			ExecutionPrincipal:       executionPrincipal,
			NewExecutionID:           newExecutionID,
			At:                       now,
			Receipt:                  record,
			Audit:                    []event.Audit{audit},
			Events:                   []event.Envelope{replied, queued},
			Authority:                authority,
			PostCommit:               effects,
		}
		return service.replies.Reply(ctx, unit)
	})
}

// Cancel authorizes and commits one task cancellation.
func (service *Service) Cancel(ctx context.Context, command CancelCommand) (CancelResult, error) {
	const operation authorize.OperationName = "thread.cancel"
	if err := validateProjectScope(command.Scope); err != nil {
		return CancelResult{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return CancelResult{}, err
	}
	if _, err := service.confirmActor(ctx, command.Actor, operation, command.Scope); err != nil {
		return CancelResult{}, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return CancelResult{}, err
	}
	if current.Scope != command.Scope {
		return CancelResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return CancelResult{}, err
	}
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := service.confirm(ctx, []authorize.AuthorityRead{membership}); err != nil {
		return CancelResult{}, err
	}
	now := service.clock.Now()
	_, known, err := service.predecessor(ctx, command.Scope, current.CurrentExecution)
	if err != nil {
		return CancelResult{}, err
	}
	authority := []authorize.AuthorityRead{
		membership,
		newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
	}
	unit := CancelUnit{
		Owner:                    command.Scope,
		ThreadID:                 command.ThreadID,
		ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
		CredentialUpdate:         &token.Credential{},
	}
	var aggregate engine.Execution
	if known {
		aggregate, unit.Commit, err = service.cancelReduction(ctx, command.Scope, current.CurrentExecution, now)
		if err != nil {
			return CancelResult{}, err
		}
		unit.ExpectedExecutionVersion = aggregate.Version
		authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(current.CurrentExecution), aggregate.Version))
		if err := ValidateCancellationCommit(unit.ExpectedExecutionVersion, current.CurrentExecution, aggregate, unit.Commit); err != nil {
			return CancelResult{}, err
		}
	}
	// Cancel every other nonterminal execution on this thread (including an
	// active writer distinct from CurrentExecution and any parallel readers)
	// in the same atomic commit unit so thread.cancel never orphans running work.
	type additionalAggregate struct {
		pre    engine.Execution
		commit *flow.Commit
	}
	var additionalAggs []additionalAggregate
	for _, candidateID := range otherThreadExecutionIDs(current) {
		view, candidateKnown, err := service.predecessor(ctx, command.Scope, candidateID)
		if err != nil {
			return CancelResult{}, err
		}
		if !candidateKnown || view.State.Terminal() {
			continue
		}
		extraPre, extraCommit, err := service.cancelReduction(ctx, command.Scope, candidateID, now)
		if err != nil {
			return CancelResult{}, err
		}
		if err := ValidateCancellationCommit(extraPre.Version, candidateID, extraPre, extraCommit); err != nil {
			return CancelResult{}, err
		}
		if extraCommit == nil {
			continue
		}
		unit.AdditionalCancels = append(unit.AdditionalCancels, ExecutionCancel{
			ExecutionID:              candidateID,
			ExpectedExecutionVersion: extraPre.Version,
			Commit:                   extraCommit,
		})
		authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(candidateID), extraPre.Version))
		additionalAggs = append(additionalAggs, additionalAggregate{pre: extraPre, commit: extraCommit})
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return CancelResult{}, err
	}
	cancelled, err := service.newTaskEvent(event.TypeThreadCancelled, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, current.ParentID, "")
	if err != nil {
		return CancelResult{}, err
	}
	events := []event.Envelope{cancelled}
	if unit.Commit != nil {
		events, err = event.AppendLifecycleProjection(events, event.NewExecutionPreImage(command.Scope, aggregate), *unit.Commit)
		if err != nil {
			return CancelResult{}, err
		}
	}
	for _, extra := range additionalAggs {
		events, err = event.AppendLifecycleProjection(events, event.NewExecutionPreImage(command.Scope, extra.pre), *extra.commit)
		if err != nil {
			return CancelResult{}, err
		}
	}
	unit.Receipt = record
	unit.Audit = []event.Audit{audit}
	unit.Events = events
	unit.Authority = authority
	unit.PostCommit = []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
	return service.cancels.Cancel(ctx, unit)
}

// Complete authorizes and commits an explicit transition of an open task to
// done. Waiting and cancelled tasks are refused; a task with an active
// nonterminal (queued or running) current execution is also refused so active
// workloads are never orphaned. An already-done task still reaches the
// receipt-first port so an idempotent retry converges cleanly while a fresh
// call against a done task is refused with version_conflict.
func (service *Service) Complete(ctx context.Context, command CompleteCommand) (CompleteResult, error) {
	const operation authorize.OperationName = "thread.complete"
	if err := validateProjectScope(command.Scope); err != nil {
		return CompleteResult{}, err
	}
	if !utf8.ValidString(command.Reason) {
		return CompleteResult{}, fault.New(fault.InvalidInput, "complete reason is not valid UTF-8")
	}
	if len(command.Reason) > maxRestartReasonBytes {
		return CompleteResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("complete reason is %d bytes; at most %d are allowed", len(command.Reason), maxRestartReasonBytes))
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return CompleteResult{}, err
	}
	if _, err := service.confirmActor(ctx, command.Actor, operation, command.Scope); err != nil {
		return CompleteResult{}, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return CompleteResult{}, err
	}
	if current.Scope != command.Scope {
		return CompleteResult{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	switch current.State {
	case StateOpen, StateDone:
		// A done task may be a lost-response retry of this exact complete call:
		// let the receipt-first port replay an equal retry or refuse a fresh
		// call with version_conflict.
	default:
		return CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit complete", current.State))
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return CompleteResult{}, err
	}
	membership := newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := service.confirm(ctx, []authorize.AuthorityRead{membership}); err != nil {
		return CompleteResult{}, err
	}
	now := service.clock.Now()
	predecessor, known, err := service.predecessor(ctx, command.Scope, current.CurrentExecution)
	if err != nil {
		return CompleteResult{}, err
	}
	if current.State == StateOpen {
		if known && !predecessor.State.Terminal() {
			return CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete task while current execution %q is %q", predecessor.ID, predecessor.State))
		}
		for _, execID := range otherThreadExecutionIDs(current) {
			view, viewKnown, err := service.predecessor(ctx, command.Scope, execID)
			if err != nil {
				return CompleteResult{}, err
			}
			if viewKnown && !view.State.Terminal() {
				return CompleteResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("cannot complete task while execution %q is %q", view.ID, view.State))
			}
		}
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return CompleteResult{}, err
	}
	audit.Detail = command.Reason
	completed, err := service.newTaskEvent(event.TypeThreadCompleted, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, current.ParentID, command.Reason)
	if err != nil {
		return CompleteResult{}, err
	}
	const maxTerminalPredecessorRetries = 3
	for attempt := 0; ; attempt++ {
		authority := []authorize.AuthorityRead{
			membership,
			newAuthorityRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
		}
		unit := CompleteUnit{
			Owner:                    command.Scope,
			ThreadID:                 command.ThreadID,
			ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
			Reason:                   command.Reason,
			Receipt:                  record,
			Audit:                    []event.Audit{audit},
			Events:                   []event.Envelope{completed},
			PostCommit:               []event.PostCommitEffect{{Kind: event.PostPublishEvent}},
		}
		if known {
			unit.ExpectedExecutionVersion = predecessor.Version
			authority = append(authority, newAuthorityRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(current.CurrentExecution), predecessor.Version))
		}
		unit.Authority = authority
		result, err := service.completes.Complete(ctx, unit)
		if err == nil || attempt >= maxTerminalPredecessorRetries || !known || !predecessor.State.Terminal() {
			return result, err
		}
		if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
			return CompleteResult{}, err
		}
		// An already-terminal predecessor can still advance its execution
		// version during background post-terminal cleanup (for example
		// workspace cleanup transitioning pending -> succeeded). Retry with
		// the refreshed execution version only when the task itself stayed
		// open at the caller's expected lifecycle version and the same
		// terminal predecessor actually advanced.
		rereadTask, taskErr := service.reader.Get(ctx, command.Scope, command.ThreadID)
		if taskErr != nil || rereadTask.Scope != command.Scope || rereadTask.State != StateOpen ||
			rereadTask.LifecycleVersion != command.ExpectedLifecycleVersion ||
			rereadTask.CurrentExecution != current.CurrentExecution {
			return CompleteResult{}, err
		}
		rereadPred, rereadKnown, predErr := service.predecessor(ctx, command.Scope, current.CurrentExecution)
		if predErr != nil || !rereadKnown || rereadPred.ID != predecessor.ID ||
			!rereadPred.State.Terminal() || rereadPred.Version == predecessor.Version {
			return CompleteResult{}, err
		}
		predecessor = rereadPred
	}
}

// Progress applies one current-only execution observation. Only a success of
// the task's current execution while the task is open completes it (when the
// execution's admitted snapshot has completes_thread enabled, the default); every
// other observation is reported without a write.
func (service *Service) Progress(ctx context.Context, command ProgressCommand) (ProgressStatus, error) {
	if err := validateProjectScope(command.Scope); err != nil {
		return ProgressStatus{}, err
	}
	if command.ThreadID == "" {
		return ProgressStatus{}, fault.New(fault.InvalidInput, "progress requires a task id")
	}
	if command.ExecutionID == "" {
		return ProgressStatus{}, fault.New(fault.InvalidInput, "progress requires an execution id")
	}
	if command.Outcome != ProgressSucceeded && command.Outcome != ProgressFailed {
		return ProgressStatus{}, fault.New(fault.InvalidInput, fmt.Sprintf("unknown progress outcome %q", command.Outcome))
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return ProgressStatus{}, err
	}
	if current.Scope != command.Scope {
		return ProgressStatus{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	currentOnly := command.Outcome == ProgressSucceeded &&
		current.State == StateOpen &&
		current.CurrentExecution != "" &&
		current.CurrentExecution == command.ExecutionID
	if !currentOnly {
		return ProgressStatus{State: current.State}, nil
	}
	if view, known, err := service.predecessor(ctx, command.Scope, command.ExecutionID); err != nil {
		return ProgressStatus{}, err
	} else if known && !view.CompletesThreadOnSuccess() {
		return ProgressStatus{State: current.State}, nil
	}
	result, err := service.progress.Apply(ctx, ProgressUnit{
		Owner:                    command.Scope,
		ThreadID:                 command.ThreadID,
		ExecutionID:              command.ExecutionID,
		ExpectedLifecycleVersion: current.LifecycleVersion,
		At:                       service.clock.Now(),
	})
	if err != nil {
		return ProgressStatus{}, err
	}
	return ProgressStatus{State: StateDone, Applied: true, Replayed: result.Replayed}, nil
}

// History authorizes one scoped history read and passes the stable cursor and
// limit through unchanged.
func (service *Service) History(ctx context.Context, command HistoryCommand) (HistoryPage, error) {
	const operation authorize.OperationName = "thread.history"
	if err := validateProjectScope(command.Scope); err != nil {
		return HistoryPage{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return HistoryPage{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return HistoryPage{}, err
	}
	// An execution principal may read only the history of the task it is
	// currently running, so the target task must be read before the reader is
	// asked for its history.
	if actor.Kind == identity.KindExecution {
		current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
		if err != nil {
			return HistoryPage{}, err
		}
		if current.Scope != command.Scope {
			return HistoryPage{}, fault.New(fault.NotFound, "task is not present in this scope")
		}
		if err := service.confirmExecutionBinding(ctx, actor, current, true); err != nil {
			return HistoryPage{}, err
		}
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return HistoryPage{}, err
	}
	reads := []authorize.AuthorityRead{
		newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0),
	}
	if err := service.confirm(ctx, reads); err != nil {
		return HistoryPage{}, err
	}
	return service.reader.History(ctx, command.Scope, command.ThreadID, HistoryQuery{Limit: command.Limit, Cursor: command.Cursor})
}

// ReadCommand is one authorized task read. A read carries no receipt, commit
// unit or event, so the command has no caller key or content.
type ReadCommand struct {
	Actor    authorize.Principal
	Scope    tenancy.Scope
	ThreadID id.ThreadID
}

// Read authorizes one scoped task read and returns the authoritative task
// unchanged. The declared registry grants thread.read to all human roles and any
// enabled service in scope, and binds an execution principal to its own task's
// current execution; like History it is a pure read with no receipt, unit or
// event.
func (service *Service) Read(ctx context.Context, command ReadCommand) (Thread, error) {
	const operation authorize.OperationName = "thread.read"
	if err := validateProjectScope(command.Scope); err != nil {
		return Thread{}, err
	}
	if err := service.authorize(ctx, command.Actor, operation, command.Scope); err != nil {
		return Thread{}, err
	}
	actor, err := service.confirmActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return Thread{}, err
	}
	// An execution principal may read only the task it is currently running.
	// The binding read is the only read permitted before a foreign or stale
	// execution is refused.
	if actor.Kind == identity.KindExecution {
		current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
		if err != nil {
			return Thread{}, err
		}
		if current.Scope != command.Scope {
			return Thread{}, fault.New(fault.NotFound, "task is not present in this scope")
		}
		if err := service.confirmExecutionBinding(ctx, actor, current, true); err != nil {
			return Thread{}, err
		}
	}
	requires, err := registryRequires(operation)
	if err != nil {
		return Thread{}, err
	}
	reads := []authorize.AuthorityRead{
		newAuthorityRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0),
	}
	if err := service.confirm(ctx, reads); err != nil {
		return Thread{}, err
	}
	current, err := service.reader.Get(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return Thread{}, err
	}
	if current.Scope != command.Scope {
		return Thread{}, fault.New(fault.NotFound, "task is not present in this scope")
	}
	return current, nil
}

// predecessor reads the current execution when the task has one. A missing row
// is treated as no known predecessor, so a lost-response retry can still reach
// the receipt-first port and no dispatch is requested without stop evidence.
func (service *Service) predecessor(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (ExecutionView, bool, error) {
	if executionID == "" {
		return ExecutionView{}, false, nil
	}
	view, err := service.executions.Get(ctx, scope, executionID)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return ExecutionView{}, false, nil
		}
		return ExecutionView{}, false, err
	}
	return view, true, nil
}

// resolveLifecycleTargetExecution selects the primary execution targeted by a
// thread lifecycle transition (Restart or human Ask): an active nonterminal
// WriterExecutionID takes precedence over CurrentExecution; otherwise it falls
// back to CurrentExecution.
func (service *Service) resolveLifecycleTargetExecution(ctx context.Context, scope tenancy.Scope, current Thread) (id.ExecutionID, ExecutionView, bool, error) {
	if current.WriterExecutionID != "" && current.WriterExecutionID != current.CurrentExecution {
		writerView, writerKnown, err := service.predecessor(ctx, scope, current.WriterExecutionID)
		if err != nil {
			return "", ExecutionView{}, false, err
		}
		if writerKnown && !writerView.State.Terminal() {
			return current.WriterExecutionID, writerView, true, nil
		}
	}
	view, known, err := service.predecessor(ctx, scope, current.CurrentExecution)
	if err != nil {
		return "", ExecutionView{}, false, err
	}
	return current.CurrentExecution, view, known, nil
}

// The post-commit hint must respect the same barrier as discovery. In a
// restart chain an immediately preceding queued writer may already be
// stopped while an older workload is still being cancelled.
func (service *Service) otherWritersStopped(ctx context.Context, current Thread) (bool, error) {
	for _, execID := range otherThreadExecutionIDs(current) {
		view, known, err := service.predecessor(ctx, current.Scope, execID)
		if err != nil {
			return false, err
		}
		if !known || !view.ReadOnly && !view.StopEvidence.IsConfirmed() {
			return false, nil
		}
	}
	return true, nil
}

// otherThreadExecutionIDs returns all non-empty, deduplicated execution IDs
// belonging to current other than CurrentExecution, ordered with
// WriterExecutionID first followed by ExecutionHistory.
func otherThreadExecutionIDs(current Thread) []id.ExecutionID {
	seen := make(map[id.ExecutionID]struct{}, len(current.ExecutionHistory)+2)
	if current.CurrentExecution != "" {
		seen[current.CurrentExecution] = struct{}{}
	}
	out := make([]id.ExecutionID, 0, len(current.ExecutionHistory)+1)
	appendUnique := func(execID id.ExecutionID) {
		if execID == "" {
			return
		}
		if _, ok := seen[execID]; ok {
			return
		}
		seen[execID] = struct{}{}
		out = append(out, execID)
	}
	appendUnique(current.WriterExecutionID)
	for _, execID := range current.ExecutionHistory {
		appendUnique(execID)
	}
	return out
}

func (service *Service) authorize(ctx context.Context, actor authorize.Principal, operation authorize.OperationName, scope tenancy.Scope) error {
	if !actor.Scope.Contains(scope) {
		return fault.New(fault.Forbidden, "actor scope does not match command scope")
	}
	var (
		decision authorize.Decision
		err      error
	)
	if actor.Kind == identity.KindExecution && executionOwnTaskOperation(operation) {
		// An execution principal carries the registry's execution permission,
		// never a human or service membership grant. Only the own-task
		// content/ask operations use that admitted permission here; every
		// other operation keeps the shared authorizer, whose declared matrix
		// refuses an execution principal.
		requires, requiresErr := registryRequires(operation)
		if requiresErr != nil {
			return requiresErr
		}
		admitted := authorize.AdmittedExecution{
			Principal:   actor,
			ExecutionID: actor.ExecutionID,
			Permission:  requires.Execution,
		}
		decision, err = authorize.AuthorizeExecution(admitted, operation, scope)
	} else {
		decision, err = service.authorizer.Authorize(ctx, actor, operation, scope)
	}
	if err != nil {
		return err
	}
	if decision != authorize.DecisionAllow {
		return fault.New(fault.Forbidden, fmt.Sprintf("principal is not authorized for %q", operation))
	}
	return nil
}

// executionOwnTaskOperation reports whether the registry grants an execution
// principal this own-task operation. The closed set is task content/metadata
// reads and edits (read, history, content edit), which the commit boundary
// binds to the exact own task and current execution, and the own-task ask.
// Conversation comments, task creation, lifecycle transitions and replies stay
// outside it even where the registry row carries an execution permission, so
// they remain refused for an execution principal.
func executionOwnTaskOperation(operation authorize.OperationName) bool {
	switch operation {
	case "thread.read", "thread.history", "thread.edit", "thread.ask":
		return true
	default:
		return false
	}
}

// confirmActor re-reads the actor's current principal so a previously
// calculated allow never substitutes for current enablement and membership.
func (service *Service) confirmActor(ctx context.Context, actor authorize.Principal, operation authorize.OperationName, scope tenancy.Scope) (identity.Principal, error) {
	requires, err := registryRequires(operation)
	if err != nil {
		return identity.Principal{}, err
	}
	principal, err := service.principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: scope, PrincipalID: actor.ID})
	if err != nil {
		return identity.Principal{}, err
	}
	if principal.Scope != scope || principal.ID != actor.ID || principal.Kind != actor.Kind {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal is not present in the actor scope")
	}
	if !principal.Enabled {
		return identity.Principal{}, fault.New(fault.Forbidden, "principal is disabled")
	}
	if principal.Kind == identity.KindExecution {
		// Execution authority is the registry's execution permission, never a
		// human or service membership grant. An operation that declares no
		// execution permission therefore refuses every execution principal.
		if requires.Execution == authorize.ExecNone {
			return identity.Principal{}, fault.New(fault.Forbidden, fmt.Sprintf("execution principal has no permission for %q", operation))
		}
		if principal.ExecutionID == "" || principal.ExecutionID != actor.ExecutionID {
			return identity.Principal{}, fault.New(fault.Forbidden, "execution principal identity does not match the authenticated actor")
		}
		return principal, nil
	}
	if !requires.Allows(principal) {
		return identity.Principal{}, fault.New(fault.Forbidden, fmt.Sprintf("principal does not currently hold the grant for %q", operation))
	}
	return principal, nil
}

// confirmExecutionBinding refuses an execution actor unless the re-read
// principal is bound to the target task in the same scope. For write-oriented
// own-task operations (allowParallelReader == false: thread.edit, thread.ask),
// when an active writer_execution_id is present ONLY that writer execution is
// accepted (falling back to current_execution_id when writer_execution_id is
// unset). For read-oriented operations (allowParallelReader == true:
// thread.read, thread.history), the active writer, current execution, or a
// parallel nonterminal execution in the thread's history alongside an active
// writer is accepted.
func (service *Service) confirmExecutionBinding(ctx context.Context, principal identity.Principal, current Thread, allowParallelReader bool) error {
	if principal.Kind != identity.KindExecution {
		return nil
	}
	if principal.Scope != current.Scope || principal.ExecutionID == "" {
		return fault.New(fault.Forbidden, "execution principal is not bound to this task")
	}
	if !allowParallelReader {
		if current.WriterExecutionID != "" {
			if principal.ExecutionID == current.WriterExecutionID {
				return nil
			}
			return fault.New(fault.Forbidden, "execution principal is not the task's active writer execution")
		}
		if principal.ExecutionID == current.CurrentExecution {
			return nil
		}
		return fault.New(fault.Forbidden, "execution principal is not the task's current execution")
	}
	if principal.ExecutionID == current.CurrentExecution || (current.WriterExecutionID != "" && principal.ExecutionID == current.WriterExecutionID) {
		return nil
	}
	if current.WriterExecutionID != "" && slices.Contains(current.ExecutionHistory, principal.ExecutionID) {
		view, known, err := service.predecessor(ctx, current.Scope, principal.ExecutionID)
		if err != nil {
			return err
		}
		if known && !view.State.Terminal() {
			return nil
		}
	}
	return fault.New(fault.Forbidden, "execution principal is not an active execution of this task")
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func buildThreadContext(
	current Thread,
	conversation []byte,
	inputs map[id.InputKey]string,
	explicitInstruction string,
	handoffAnswer string,
	references []string,
) pipeline.ThreadContext {
	return pipeline.ThreadContext{
		ThreadID:             current.ID,
		ParentID:             current.ParentID,
		Title:                current.Title,
		Description:          current.Description,
		Conversation:         conversation,
		References:           cloneStrings(references),
		Metadata:             marshalMetadata(current.Metadata),
		RepositoryResourceID: firstNonEmpty(current.RepositoryResourceID, current.Metadata["repository_resource_id"], inputs["repository_resource_id"]),
		WorkRef:              firstNonEmpty(current.WorkRef, inputs["work_ref"], current.Metadata["work_ref"]),
		WorkCommit:           firstNonEmpty(inputs["work_commit"], current.Metadata["work_commit"]),
		PlanRef:              current.PlanRef,
		PlanRevision:         current.PlanRevision,
		LegacyExplicit:       explicitInstruction != "",
		Instruction:          firstNonEmpty(explicitInstruction, handoffAnswer, inputs["instruction"], current.Description),
		HandoffAnswer:        handoffAnswer,
	}
}

// initiatorStartRead confirms the task initiator's current start authority
// before admission and returns the authority read carried in the unit.
//
// The operator role is a conditional thread.start grant. This pre-admission
// membership read cannot evaluate the failed-task condition, so an initiator
// whose only start grant is the conditional operator role is refused: an
// operator-only initiator never starts a fresh execution through a reply, and
// an engineer grant is unaffected.
//
// The read carried into the unit drops the conditional operator role from its
// required human roles. A reply creates a fresh execution, so the failed-task
// condition can never apply to the initiator; keeping the operator role in the
// read would let an initiator demoted from engineer to operator-only between
// this check and the commit pass the in-transaction re-evaluation. The
// remaining grants are restricted to the observed principal kind.
func (service *Service) initiatorStartRead(ctx context.Context, scope tenancy.Scope, initiator id.PrincipalID, kind identity.PrincipalKind) (authorize.AuthorityRead, identity.Principal, error) {
	registered, ok := authorize.LookupOperation("thread.start")
	if !ok {
		return authorize.AuthorityRead{}, identity.Principal{}, fault.New(fault.InternalFailure, "operation \"thread.start\" is not registered")
	}
	requires := registered.Requires
	read := newAuthorityRead("thread.start", UnconditionalStartRequires(requires), authorize.CheckMembership, scope, initiator, "", 0)
	principal, err := service.principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: scope, PrincipalID: initiator})
	if err != nil {
		if class, _ := fault.ClassOf(err); class == fault.NotFound {
			return authorize.AuthorityRead{}, identity.Principal{}, fault.New(fault.Forbidden, "task initiator no longer holds start authority")
		}
		return authorize.AuthorityRead{}, identity.Principal{}, err
	}
	if principal.ID != initiator || kind != "" && kind != principal.Kind || principal.Scope != scope || !principal.Enabled || !requires.Allows(principal) {
		return authorize.AuthorityRead{}, identity.Principal{}, fault.New(fault.Forbidden, "task initiator no longer holds start authority")
	}
	if len(authorize.ConditionalGrantChecks(registered, principal)) > 0 {
		return authorize.AuthorityRead{}, identity.Principal{}, fault.New(fault.Forbidden, "task initiator holds only a conditional start grant")
	}
	read.Required = starterGrant(read.Required, principal.Kind)
	return read, principal, nil
}

// A start membership check must not re-evaluate the same ID through the
// other principal kind if a grant disappears during admission.
func starterGrant(requires authorize.Requires, kind identity.PrincipalKind) authorize.Requires {
	if kind != identity.KindExecution {
		requires.Execution = authorize.ExecNone
	}
	if kind != identity.KindService {
		requires.ServiceRoles = nil
		requires.AnyEnabledService = false
	}
	if kind != identity.KindHuman {
		requires.HumanRoles = nil
	}
	return requires
}

// ReplayGrant limits result visibility to the original authenticated kind
// even if a different principal now occupies the same ID.
func ReplayGrant(requires authorize.Requires, kind identity.PrincipalKind) authorize.Requires {
	return starterGrant(requires, kind)
}

// UnconditionalStartRequires returns the thread.start grant set without the
// conditional operator human role. The reply's initiator read is a fresh-start
// membership check that cannot evaluate the failed-task condition, so it must
// never accept the operator role as sufficient. Service roles and the execution
// permission are unchanged.
func UnconditionalStartRequires(requires authorize.Requires) authorize.Requires {
	humanRoles := make([]tenancy.Role, 0, len(requires.HumanRoles))
	for _, role := range requires.HumanRoles {
		if role == tenancy.RoleOperator {
			continue
		}
		humanRoles = append(humanRoles, role)
	}
	requires.HumanRoles = humanRoles
	return requires
}

func (service *Service) confirm(ctx context.Context, reads []authorize.AuthorityRead) error {
	if len(reads) == 0 {
		return nil
	}
	facts, err := service.authority.Read(ctx, reads)
	if err != nil {
		return err
	}
	return authorize.Confirm(reads, facts)
}

func (service *Service) operationRecord(scope tenancy.Scope, principal id.PrincipalID, operation, callerKey string, content receipt.Content, at time.Time, executionID id.ExecutionID, snapshotHash *[32]byte) (receipt.Record, event.Audit, error) {
	fingerprint, err := receipt.Fingerprint(content)
	if err != nil {
		return receipt.Record{}, event.Audit{}, fault.Wrap(fault.InvalidInput, "receipt content is invalid", err)
	}
	receiptID, err := service.ids.NewReceiptID()
	if err != nil {
		return receipt.Record{}, event.Audit{}, err
	}
	auditID, err := service.ids.NewEventID()
	if err != nil {
		return receipt.Record{}, event.Audit{}, err
	}
	record := receipt.Record{
		ID: receiptID,
		Key: receipt.Key{
			TenantID:    scope.TenantID,
			ProjectID:   scope.ProjectID,
			PrincipalID: principal,
			Operation:   operation,
			CallerKey:   callerKey,
		},
		ContentHash:  fingerprint,
		ExecutionID:  executionID,
		SnapshotHash: snapshotHash,
		At:           at,
	}
	if err := record.Key.Validate(); err != nil {
		return receipt.Record{}, event.Audit{}, err
	}
	return record, event.Audit{ID: auditID, Scope: scope, Actor: principal, Operation: operation, At: at}, nil
}

type taskEventData struct {
	ParentID    id.ThreadID            `json:"parent_id,omitempty"`
	Reason      string                 `json:"reason,omitempty"`
	ActorKind   identity.PrincipalKind `json:"actor_kind,omitempty"`
	QuestionID  QuestionID             `json:"question_id,omitempty"`
	Question    string                 `json:"question,omitempty"`
	Assignment  string                 `json:"assignment,omitempty"`
	References  []string               `json:"references,omitempty"`
	Answer      string                 `json:"answer,omitempty"`
	ExecutionID id.ExecutionID         `json:"execution_id,omitempty"`
}

const (
	maxThreadSnapshotMessages = 200
	maxTaskEventTextBytes     = 16 << 10
)

func normalizeTaskReferences(refs []string) []string {
	if len(refs) == 0 {
		return nil
	}
	out := make([]string, len(refs))
	for i, ref := range refs {
		out[i] = api.NormalizeKVURI(ref)
	}
	return out
}

func truncateEventUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return ""
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}

func (service *Service) conversationSnapshot(ctx context.Context, current Thread) ([]byte, error) {
	if service.threadSnapshots != nil {
		if recent, err := service.threadSnapshots.ReadRecentMessages(ctx, current.Scope, current.ID, maxThreadSnapshotMessages); err == nil && len(recent) > 0 {
			return conversationBytes(recent)
		}
	}
	return conversationBytes(current.Messages)
}

func (service *Service) conversationSnapshotForReply(ctx context.Context, current Thread, answer *Message) ([]byte, error) {
	var messages []Message
	if service.threadSnapshots != nil {
		if recent, err := service.threadSnapshots.ReadRecentMessages(ctx, current.Scope, current.ID, maxThreadSnapshotMessages); err == nil && len(recent) > 0 {
			messages = recent
		}
	}
	if len(messages) == 0 {
		messages = current.Messages
	}
	if current.Question != nil && !messagesContainQuestion(messages, current.Question) {
		messages = insertMessageChronologically(messages, questionMessage(current.Question))
	}
	return conversationBytes(messages, answer)
}

func (service *Service) newTaskEvent(eventType event.Type, actor id.PrincipalID, at time.Time, scope tenancy.Scope, subjectID string, subjectVersion uint64, parentID id.ThreadID, reason string) (event.Envelope, error) {
	return service.newTaskEventWithData(eventType, actor, at, scope, subjectID, subjectVersion, taskEventData{
		ParentID: parentID,
		Reason:   reason,
	})
}

func (service *Service) newTaskEventWithData(eventType event.Type, actor id.PrincipalID, at time.Time, scope tenancy.Scope, subjectID string, subjectVersion uint64, data taskEventData) (event.Envelope, error) {
	envelope, err := service.newEvent(eventType, actor, at, scope, subjectID, subjectVersion)
	if err != nil {
		return event.Envelope{}, err
	}
	data.Question = truncateEventUTF8(data.Question, maxTaskEventTextBytes)
	data.Answer = truncateEventUTF8(data.Answer, maxTaskEventTextBytes)
	if data.ParentID != "" || data.Reason != "" || data.ActorKind != "" ||
		data.QuestionID != "" || data.Question != "" || data.Assignment != "" ||
		len(data.References) > 0 || data.Answer != "" || data.ExecutionID != "" {
		encoded, err := json.Marshal(data)
		if err != nil {
			return event.Envelope{}, fault.Wrap(fault.InternalFailure, "task event payload could not be encoded", err)
		}
		envelope.Data = encoded
	}
	return envelope, nil
}

func cloneOptionalBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

func (service *Service) newEvent(eventType event.Type, actor id.PrincipalID, at time.Time, scope tenancy.Scope, subjectID string, subjectVersion uint64) (event.Envelope, error) {
	eventID, err := service.ids.NewEventID()
	if err != nil {
		return event.Envelope{}, err
	}
	return event.Envelope{
		ID:             eventID,
		Type:           eventType,
		Source:         event.Source{Kind: event.SourceShell, PrincipalID: actor},
		At:             at,
		Scope:          scope,
		SubjectID:      subjectID,
		SubjectVersion: subjectVersion,
	}, nil
}

func registryRequires(operation authorize.OperationName) (authorize.Requires, error) {
	registered, ok := authorize.LookupOperation(operation)
	if !ok {
		return authorize.Requires{}, fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", operation))
	}
	return registered.Requires, nil
}

func newAuthorityRead(operation authorize.OperationName, requires authorize.Requires, check authorize.AuthorityCheck, scope tenancy.Scope, principal id.PrincipalID, target string, expected uint64) authorize.AuthorityRead {
	return authorize.AuthorityRead{
		Operation:       operation,
		Required:        requires,
		Check:           check,
		Scope:           scope,
		PrincipalID:     principal,
		TargetID:        target,
		ExpectedVersion: expected,
	}
}

// nonVersionedReads drops the versioned reads a commit port must observe
// inside its atomic unit. Confirming them here would reject a lost-response
// retry whose committed write already advanced the version, so the replay
// would never be reached.
func nonVersionedReads(reads []authorize.AuthorityRead) []authorize.AuthorityRead {
	filtered := make([]authorize.AuthorityRead, 0, len(reads))
	for _, read := range reads {
		switch read.Check {
		case authorize.CheckThreadVersion, authorize.CheckExecutionVersion, authorize.CheckPipelineVersion:
			continue
		default:
			filtered = append(filtered, read)
		}
	}
	return filtered
}

func enforceAssignment(actor identity.Principal, assignment request.Assignment) error {
	if !assignment.Valid() {
		return fault.New(fault.InternalFailure, "task question carries an invalid assignment")
	}
	switch assignment.Kind {
	case request.AssignmentRole:
		if actor.Kind != identity.KindHuman || !actor.HasRole(assignment.Role) {
			return fault.New(fault.Forbidden, "reply is assigned to a human role the caller does not currently hold")
		}
	case request.AssignmentService:
		if actor.Kind != identity.KindService || actor.ID != id.PrincipalID(assignment.ServiceID) {
			return fault.New(fault.Forbidden, "reply is assigned to a different service principal")
		}
	}
	return nil
}

func editOperation(kind EditKind) (authorize.OperationName, error) {
	switch kind {
	case EditContent:
		return "thread.edit", nil
	case EditComment:
		return "thread.comment", nil
	case EditSelectPipeline:
		return "thread.select_pipeline", nil
	default:
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("unknown edit kind %q", kind))
	}
}

func validateProjectScope(scope tenancy.Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if !scope.ProjectScoped() {
		return fault.New(fault.InvalidInput, "task operations require a project scope")
	}
	return nil
}

func validateTitle(title string) error {
	if title == "" {
		return fault.New(fault.InvalidInput, "task title is empty")
	}
	return nil
}

func cloneBytes(value []byte) []byte {
	if value == nil {
		return nil
	}
	return append([]byte(nil), value...)
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	return append([]string(nil), values...)
}

func cloneInputs(values map[id.InputKey]string) map[id.InputKey]string {
	if values == nil {
		return nil
	}
	cloned := make(map[id.InputKey]string, len(values))
	maps.Copy(cloned, values)
	return cloned
}

func cloneActions(actions []pipeline.AdmittedAction) []AdmittedAction {
	if actions == nil {
		return nil
	}
	return append([]AdmittedAction(nil), actions...)
}
