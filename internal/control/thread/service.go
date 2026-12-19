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
type Service struct{ config ServiceConfig }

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
	return &Service{config: config}, nil
}

// Create authorizes and commits one task creation. A plain create starts
// nothing; Start asks for creation plus admission in the same commit unit.
func (service *Service) Create(ctx context.Context, command CreateCommand) (result CreateResult, failure error) {
	if err := command.Scope.RequireProject(); err != nil {
		return CreateResult{}, err
	}
	operation := authorize.OperationName("thread.create")
	if command.Start {
		operation = "thread.create_and_start"
	}
	actor, err := service.authorizedActor(ctx, command.Actor, operation, command.Scope)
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
	defer recoverWinner(ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content, &result, &result.Replayed, &failure)
	requires, err := authorize.RegistryRequires(operation)
	if err != nil {
		return CreateResult{}, err
	}
	membership := authorize.NewRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := authorize.ConfirmCurrent(ctx, service.config.Authority, []authorize.AuthorityRead{membership}); err != nil {
		return CreateResult{}, err
	}
	var extra []authorize.AuthorityRead
	if command.Start {
		for _, op := range []authorize.OperationName{"thread.start", "thread.select_pipeline"} {
			if err := service.authorize(ctx, command.Actor, op, command.Scope); err != nil {
				return CreateResult{}, err
			}
			required, err := authorize.RegistryRequires(op)
			if err != nil {
				return CreateResult{}, err
			}
			extra = append(extra, authorize.NewRead(op, starterGrant(UnconditionalStartRequires(required), actor.Kind), authorize.CheckMembership, command.Scope, actor.ID, "", 0))
		}
		if err := authorize.ConfirmCurrent(ctx, service.config.Authority, extra); err != nil {
			return CreateResult{}, err
		}
	}
	if command.ParentID != "" {
		if _, err := service.getThread(ctx, command.Scope, command.ParentID); err != nil {
			return CreateResult{}, err
		}
	}
	// A plain create admits nothing, so it never reads the pipeline through
	// admission. No foreign key backs tasks.pipeline_id, so the scoped read is
	// what refuses a selection that is unknown or belongs to another project.
	var missingPipeline error
	if command.PipelineID != "" && !command.Start {
		if _, err := service.config.Pipelines.Get(ctx, command.Scope, command.PipelineID); err != nil {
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
	threadID, err := service.config.IDs.NewThreadID()
	if err != nil {
		return CreateResult{}, err
	}
	if command.ParentID != "" && command.ParentID == threadID {
		return CreateResult{}, fault.New(fault.InvalidInput, "task cannot be its own parent")
	}
	now := service.config.Clock.Now()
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
		Inputs:           maps.Clone(command.Inputs),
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
		result, err := service.config.Creates.Create(ctx, unit)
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
		executionPrincipal, newExecutionID, err := service.executionIDs()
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
			Actions:                  slices.Clone(admitted.Actions),
			Initiator:                command.Actor.ID,
			InitiatorKind:            actor.Kind,
			ExecutionPrincipal:       executionPrincipal,
			NewExecutionID:           newExecutionID,
			At:                       now,
		}
		unit.Authority = append(unit.Authority, extra...)
		unit.Authority = append(unit.Authority, authority...)
		unit.Authority = append(unit.Authority, authorize.NewRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(admitted.PipelineID), admitted.PipelineVersion))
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
	if err := command.Scope.RequireProject(); err != nil {
		return EditResult{}, err
	}
	actor, err := service.authorizedActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return EditResult{}, err
	}
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return EditResult{}, err
	}
	if err := service.confirmExecutionBinding(ctx, actor, current, false); err != nil {
		return EditResult{}, err
	}
	requires, err := authorize.RegistryRequires(operation)
	if err != nil {
		return EditResult{}, err
	}
	now := service.config.Clock.Now()
	membership := authorize.NewRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	unit := EditUnit{
		Owner:     command.Scope,
		ThreadID:  command.ThreadID,
		Kind:      command.Kind,
		Authority: []authorize.AuthorityRead{membership},
	}
	if actor.Kind == identity.KindExecution {
		unit.ActorExecutionID = actor.ExecutionID
	}
	if command.Kind != EditSelectPipeline {
		unit.ExpectedContentVersion = command.ExpectedContentVersion
		unit.Authority = append(unit.Authority, authorize.NewRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", 0))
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
		unit.Title = command.Title
		unit.Description = command.Description
		unit.Metadata = metadata

	case EditComment:
		if command.Body == "" {
			return EditResult{}, fault.New(fault.InvalidInput, "comment body is empty")
		}
		for _, ref := range command.References {
			if strings.HasPrefix(strings.TrimSpace(ref), api.ThreadArchiveRefPrefix) {
				return EditResult{}, fault.New(fault.InvalidInput, "task comment references may not use the reserved thread-archive: prefix")
			}
		}
		unit.Message = &Message{
			Author:     command.Actor.ID,
			At:         now,
			Body:       command.Body,
			References: slices.Clone(command.References),
		}

	case EditSelectPipeline:
		if command.PipelineID == "" {
			return EditResult{}, fault.New(fault.InvalidInput, "select_pipeline requires a pipeline id")
		}
		definition, err := service.config.Pipelines.Get(ctx, command.Scope, command.PipelineID)
		if err != nil {
			return EditResult{}, err
		}
		unit.ExpectedLifecycleVersion = command.ExpectedLifecycleVersion
		unit.PipelineID = command.PipelineID
		unit.Inputs = maps.Clone(command.Inputs)
		unit.StartAuthority = command.Actor.ID
		unit.ExpectedPipelineVersion = definition.Version
		unit.Authority = append(unit.Authority,
			authorize.NewRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
			authorize.NewRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, command.Actor.ID, string(command.PipelineID), definition.Version),
		)
	default:
		return EditResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("unknown edit kind %q", command.Kind))
	}
	if err := authorize.ConfirmCurrent(ctx, service.config.Authority, []authorize.AuthorityRead{membership}); err != nil {
		return EditResult{}, err
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return EditResult{}, err
	}
	unit.Receipt = record
	unit.Audit = []event.Audit{audit}
	return service.config.Edits.Edit(ctx, unit)
}

func (service *Service) Start(ctx context.Context, command StartCommand) (StartResult, error) {
	return service.start(ctx, command, nil)
}

func (service *Service) Restart(ctx context.Context, command RestartCommand) (RestartResult, error) {
	if !utf8.ValidString(command.Reason) || strings.ContainsRune(command.Reason, 0) {
		return RestartResult{}, fault.New(fault.InvalidInput, "restart reason is not valid UTF-8")
	}
	if len(command.Reason) > maxRestartReasonBytes {
		return RestartResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("restart reason is %d bytes; at most %d are allowed", len(command.Reason), maxRestartReasonBytes))
	}
	return service.start(ctx, command.StartCommand, &command.Reason)
}

// A restart is an explicit start with supersession, even when its audit
// reason is empty. Both operations commit through the same StartUnit.
func (service *Service) start(ctx context.Context, command StartCommand, restartReason *string) (result StartResult, failure error) {
	const startOperation authorize.OperationName = "thread.start"
	operation := startOperation
	restart := restartReason != nil
	if restart {
		operation = "thread.restart"
	}
	if err := command.Scope.RequireProject(); err != nil {
		return StartResult{}, err
	}
	if restart {
		if _, err := service.authorizedActor(ctx, command.Actor, operation, command.Scope); err != nil {
			return StartResult{}, err
		}
	}
	actor, err := service.authorizedActor(ctx, command.Actor, startOperation, command.Scope)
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
	defer recoverWinner(ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content, &result, &result.Replayed, &failure)
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return StartResult{}, err
	}
	pipelineChanged := command.PipelineID != "" && command.PipelineID != current.SelectedPipeline
	inputsProvided := command.Inputs != nil
	changingSelection := command.PipelineID != "" || inputsProvided || command.Run.Intent != ""
	if restart && current.State != StateOpen {
		return StartResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("thread state %q does not permit restart", current.State))
	}
	membershipReads, err := service.startMemberships(ctx, command, actor, restart, changingSelection, operator)
	if err != nil {
		return StartResult{}, err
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
	targetInputs := current.Inputs
	if inputsProvided || command.Run.Intent != "" {
		targetInputs = command.Inputs
	}
	requires := registered.Requires
	now := service.config.Clock.Now()
	target := current.CurrentExecution
	var predecessor ExecutionView
	var known bool
	var cancel cancellation
	if restart {
		target, predecessor, known, err = service.resolveLifecycleTargetExecution(ctx, command.Scope, current)
		if err != nil {
			return StartResult{}, err
		}
		if known {
			cancel, err = service.planCancellation(ctx, command.Scope, target, now, restartReason)
			if err != nil {
				return StartResult{}, err
			}
		}
	} else {
		predecessor, known, err = service.predecessor(ctx, command.Scope, target)
		if err != nil {
			return StartResult{}, err
		}
	}
	conversation, err := service.conversationSnapshot(ctx, current)
	if err != nil {
		return StartResult{}, err
	}
	executionPrincipal, newExecutionID, err := service.executionIDs()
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
	if restart && command.Run.Intent == "" && predecessor.Selection != nil && predecessor.Selection.Intent != "" {
		if changingSelection || command.CompletesThread != nil {
			return StartResult{}, fault.New(fault.InvalidInput, "changing a coding selection requires explicit intent")
		}
		run.resume(predecessor.Selection)
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, selected []authorize.AuthorityRead) (StartResult, error) {
		authority := append(membershipReads, selected...)
		authority = append(authority,
			authorize.NewRead(operation, requires, authorize.CheckThreadVersion, command.Scope, actor.ID, "", command.ExpectedLifecycleVersion),
			authorize.NewRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, actor.ID, string(admitted.PipelineID), admitted.PipelineVersion),
		)
		if restart && known {
			authority = append(authority, authorize.NewRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, actor.ID, string(target), cancel.ExpectedExecutionVersion))
		}
		for _, check := range conditional {
			authority = append(authority, authorize.NewRead(operation, requires, check, command.Scope, actor.ID, string(current.CurrentExecution), predecessor.Version))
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
		if restart {
			audit.Detail = *restartReason
		}
		events := append([]event.Envelope{queued}, cancel.events...)
		ready := target == "" || known && cancel.Commit == nil && (predecessor.StopEvidence.IsConfirmed() || !restart && predecessor.ReadOnly)
		effects, err := service.dispatchEffects(ctx, current, admitted.Snapshot, newExecutionID, ready)
		if err != nil {
			return StartResult{}, err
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
			Inputs:                   maps.Clone(command.Inputs),
			UpdateInputs:             inputsProvided,
			UpdateInitiator:          true,
			Snapshot:                 admitted.Snapshot,
			Actions:                  slices.Clone(admitted.Actions),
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
		if run.options.Intent != "" || operator {
			unit.Inputs, unit.UpdateInputs = admitted.Snapshot.OrdinaryInputs(), true
		}
		if restart && known {
			unit.ExpectedExecutionVersion = cancel.ExpectedExecutionVersion
			unit.CancelCommit = cancel.Commit
			if cancel.Commit != nil {
				unit.CredentialUpdate = &token.Credential{}
			}
		}
		return service.config.Starts.Start(ctx, unit)
	})
}

// startMemberships carries every applicable grant through the commit. Start
// and restart have already been authorized before receipt lookup.
func (service *Service) startMemberships(ctx context.Context, command StartCommand, actor identity.Principal, restart, selecting, operator bool) ([]authorize.AuthorityRead, error) {
	ops := []authorize.OperationName{"thread.start"}
	if restart {
		ops = []authorize.OperationName{"thread.restart", "thread.start", "thread.cancel"}
	}
	if selecting {
		ops = append(ops, "thread.select_pipeline")
	}
	reads := make([]authorize.AuthorityRead, 0, len(ops))
	for _, op := range ops {
		if op == "thread.cancel" || op == "thread.select_pipeline" {
			if _, err := service.authorizedActor(ctx, command.Actor, op, command.Scope); err != nil {
				return nil, err
			}
		}
		grant, err := authorize.RegistryRequires(op)
		if err != nil {
			return nil, err
		}
		if op == "thread.start" {
			// A demotion must not convert a fresh start to a conditional retry.
			if !operator {
				grant = UnconditionalStartRequires(grant)
			}
			grant = starterGrant(grant, actor.Kind)
		}
		reads = append(reads, authorize.NewRead(op, grant, authorize.CheckMembership, command.Scope, actor.ID, "", 0))
	}
	return reads, authorize.ConfirmCurrent(ctx, service.config.Authority, reads)
}

// Ask authorizes and commits one indivisible conversation handoff.
func (service *Service) Ask(ctx context.Context, command AskCommand) (result AskResult, failure error) {
	const operation authorize.OperationName = "thread.ask"
	if err := command.Scope.RequireProject(); err != nil {
		return AskResult{}, err
	}
	actor, err := service.authorizedActor(ctx, command.Actor, operation, command.Scope)
	if err != nil {
		return AskResult{}, err
	}
	if result, hit, err := recoverCommand[AskResult](ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content); hit || err != nil {
		result.Replayed = hit
		return result, err
	}
	defer recoverWinner(ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content, &result, &result.Replayed, &failure)
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return AskResult{}, err
	}
	if err := service.confirmExecutionBinding(ctx, actor, current, false); err != nil {
		return AskResult{}, err
	}
	if current.State != StateOpen {
		return AskResult{}, lifecycleConflict("only an open thread accepts a question")
	}
	if command.Question == "" || !utf8.ValidString(command.Question) || strings.ContainsRune(command.Question, 0) {
		return AskResult{}, fault.New(fault.InvalidInput, "question is empty")
	}
	if !command.Assignment.Valid() {
		return AskResult{}, fault.New(fault.InvalidInput, "question assignment is invalid")
	}
	requires, err := authorize.RegistryRequires(operation)
	if err != nil {
		return AskResult{}, err
	}
	membership := authorize.NewRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	if err := authorize.ConfirmCurrent(ctx, service.config.Authority, []authorize.AuthorityRead{membership}); err != nil {
		return AskResult{}, err
	}
	questionID, err := service.config.IDs.NewQuestionID()
	if err != nil {
		return AskResult{}, err
	}
	now := service.config.Clock.Now()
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
		authorize.NewRead(operation, requires, authorize.CheckThreadVersion, command.Scope, command.Actor.ID, "", command.ExpectedLifecycleVersion),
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
		References:               slices.Clone(command.References),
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
		def, err := service.config.Pipelines.Get(ctx, command.Scope, current.SelectedPipeline)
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
		unit.References = pipeline.NormalizeReferences(command.References)
		if err := api.ValidateHandoffReferences(slices.Concat(unit.Selection.References, unit.References)); err != nil {
			return AskResult{}, fault.Wrap(fault.InvalidInput, "invalid coding handoff references", err)
		}
	}
	var cancel cancellation
	if known {
		cancel, err = service.planCancellation(ctx, command.Scope, targetExec, now, nil)
		if err != nil {
			return AskResult{}, err
		}
		unit.ExpectedExecutionVersion, unit.Commit = cancel.ExpectedExecutionVersion, cancel.Commit
		authority = append(authority, authorize.NewRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, command.Actor.ID, string(targetExec), unit.ExpectedExecutionVersion))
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
	unit.Receipt, unit.Audit = record, []event.Audit{audit}
	unit.Events = append([]event.Envelope{questionEvent}, cancel.events...)
	unit.Authority = authority
	unit.PostCommit = []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
	if coding && (unit.Selection.PipelineID != "" || targetExec != "") {
		return service.askWorkspace(ctx, current, command.Actor, view, unit)
	}
	return service.config.Asks.Ask(ctx, unit)
}

// Reply authorizes and commits one indivisible assigned reply, clearing the
// pending question and transitioning waiting -> open. When the task has a
// selected pipeline, reply also atomically admits a fresh replacement execution.
func (service *Service) Reply(ctx context.Context, command ReplyCommand) (result ReplyResult, failure error) {
	const operation authorize.OperationName = "thread.reply"
	if err := command.Scope.RequireProject(); err != nil {
		return ReplyResult{}, err
	}
	actor, err := service.authorizedActor(ctx, command.Actor, operation, command.Scope)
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
	defer recoverWinner(ctx, service, command.Scope, actor, operation, command.CallerKey, command.Content, &result, &result.Replayed, &failure)
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return ReplyResult{}, err
	}
	if current.State != StateWaiting {
		return ReplyResult{}, lifecycleConflict("thread is not waiting")
	}
	if current.Question == nil || current.Question.ID != command.QuestionID {
		return ReplyResult{}, fault.New(fault.VersionConflict, "thread has no matching outstanding question")
	}
	if current.Question.Version != command.ExpectedQuestionVersion {
		return ReplyResult{}, fault.New(fault.VersionConflict, "stale question version")
	}
	assignment := current.Question.Assignment
	if err := enforceAssignment(actor, assignment); err != nil {
		return ReplyResult{}, err
	}
	if command.Answer == "" || !utf8.ValidString(command.Answer) || strings.ContainsRune(command.Answer, 0) {
		return ReplyResult{}, fault.New(fault.InvalidInput, "reply answer is empty")
	}
	binding := current.Question.Selection
	// Use a single observation for recovery, version guards and dispatch.
	// Only a historical unbound question may lack a recorded selection.
	var predecessor ExecutionView
	var hasPredecessor bool
	if current.CurrentExecution != "" && (binding == nil || binding.PipelineID != "") {
		predecessor, hasPredecessor, err = service.predecessor(ctx, command.Scope, current.CurrentExecution)
		if err != nil {
			return ReplyResult{}, err
		}
		if binding == nil && current.BaseCommit == "" {
			binding = predecessor.Selection
		}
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
	requires, err := authorize.RegistryRequires(operation)
	if err != nil {
		return ReplyResult{}, err
	}
	membership := authorize.NewRead(operation, requires, authorize.CheckMembership, command.Scope, command.Actor.ID, "", 0)
	// A current grant to read a reply result does not suffice to answer a
	// live question. Carry the narrower assignment through the commit too.
	assignmentGrant := membership
	if assignment.Kind == request.AssignmentRole {
		assignmentGrant.Required = authorize.Requires{HumanRoles: []tenancy.Role{assignment.Role}, Execution: authorize.ExecNone}
	} else if assignment.Kind == request.AssignmentService {
		assignmentGrant.Required = authorize.Requires{AnyEnabledService: true, Execution: authorize.ExecNone}
	}
	now := service.config.Clock.Now()
	unit := ReplyUnit{
		RespondentVersion: command.Actor.Version, RespondentScope: command.Actor.Scope,
		Owner: command.Scope, ThreadID: command.ThreadID, ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
		QuestionID: command.QuestionID, ExpectedQuestionVersion: command.ExpectedQuestionVersion,
		Assignment: assignment, Answer: command.Answer, Initiator: current.Initiator, At: now,
		Authority: []authorize.AuthorityRead{
			membership, assignmentGrant,
			authorize.NewRead(operation, requires, authorize.CheckThreadVersion, command.Scope, actor.ID, "", command.ExpectedLifecycleVersion),
		},
		PostCommit: []event.PostCommitEffect{{Kind: event.PostPublishEvent}},
	}
	commit := func(hash *[32]byte) (ReplyResult, error) {
		record, audit, err := service.operationRecord(command.Scope, actor.ID, string(operation), command.CallerKey, command.Content, now, unit.NewExecutionID, hash)
		if err != nil {
			return ReplyResult{}, err
		}
		replied, err := service.newTaskEventWithData(event.TypeThreadReply, actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, taskEventData{
			ParentID: current.ParentID, ActorKind: actor.Kind, QuestionID: command.QuestionID,
			Answer: command.Answer, ExecutionID: unit.NewExecutionID,
		})
		if err != nil {
			return ReplyResult{}, err
		}
		unit.Receipt, unit.Audit, unit.Events = record, []event.Audit{audit}, []event.Envelope{replied}
		if unit.NewExecutionID != "" {
			queued, err := service.newEvent(event.TypeExecutionQueued, unit.Initiator, now, unit.Owner, string(unit.NewExecutionID), 1)
			if err != nil {
				return ReplyResult{}, err
			}
			unit.Events = append(unit.Events, queued)
		}
		return service.config.Replies.Reply(ctx, unit)
	}
	if current.SelectedPipeline == "" {
		if err := authorize.ConfirmCurrent(ctx, service.config.Authority, []authorize.AuthorityRead{membership}); err != nil {
			return ReplyResult{}, err
		}
		return commit(nil)
	}
	startRead, initiatorPrincipal, err := service.initiatorStartRead(ctx, command.Scope, current.Initiator, starterKind)
	if err != nil {
		return ReplyResult{}, err
	}
	if err := authorize.ConfirmCurrent(ctx, service.config.Authority, []authorize.AuthorityRead{membership, startRead}); err != nil {
		return ReplyResult{}, err
	}
	answer := &Message{Author: command.Actor.ID, At: now, Body: command.Answer}
	conversation, err := service.conversationSnapshotForReply(ctx, current, answer)
	if err != nil {
		return ReplyResult{}, err
	}
	executionPrincipal, newExecutionID, err := service.executionIDs()
	if err != nil {
		return ReplyResult{}, err
	}
	if current.CurrentExecution != "" && current.BaseCommit != "" && (predecessor.Selection == nil ||
		predecessor.Selection.Initiator != current.Initiator || predecessor.Selection.InitiatorKind != starterKind) {
		return ReplyResult{}, fault.New(fault.VersionConflict, "interrupted execution starter changed")
	}
	run := runPlan{
		operation: operation, current: current, actor: initiatorPrincipal, authenticated: command.Actor, expected: command.ExpectedLifecycleVersion,
		pipelineID: current.SelectedPipeline, inputs: current.Inputs, completes: predecessor.CompletesThread,
		prior: predecessor, conversation: conversation, answer: command.Answer,
	}
	if binding != nil {
		run.resume(binding)
	}
	if len(current.Question.References) > 0 {
		run.options.References = slices.Concat(run.options.References, current.Question.References)
	}
	return withAdmission(ctx, service, run, func(admitted pipeline.AdmissionResult, guard AdmissionGuard, _ []authorize.AuthorityRead) (ReplyResult, error) {
		unit.Authority = append(unit.Authority,
			authorize.NewRead(operation, requires, authorize.CheckPipelineVersion, command.Scope, actor.ID, string(admitted.PipelineID), admitted.PipelineVersion), startRead)
		if hasPredecessor {
			unit.Authority = append(unit.Authority, authorize.NewRead(operation, requires, authorize.CheckExecutionVersion, command.Scope, actor.ID, string(predecessor.ID), predecessor.Version))
		}
		ready := current.CurrentExecution == "" || hasPredecessor && (predecessor.ReadOnly || predecessor.StopEvidence.IsConfirmed())
		effects, err := service.dispatchEffects(ctx, current, admitted.Snapshot, newExecutionID, ready)
		if err != nil {
			return ReplyResult{}, err
		}
		unit.Guard, unit.PostCommit = guard, effects
		unit.PipelineID, unit.ExpectedPipelineVersion = admitted.PipelineID, admitted.PipelineVersion
		unit.Snapshot, unit.Actions = admitted.Snapshot, slices.Clone(admitted.Actions)
		unit.InitiatorKind = initiatorPrincipal.Kind
		unit.ExecutionPrincipal, unit.NewExecutionID = executionPrincipal, newExecutionID
		return commit(&admitted.Snapshot.YAMLSHA256)
	})
}

type terminalReads struct {
	membership authorize.AuthorityRead
	lifecycle  authorize.AuthorityRead
}

func (r terminalReads) execution(key id.ExecutionID, version uint64) authorize.AuthorityRead {
	read := r.lifecycle
	read.Check, read.TargetID, read.ExpectedVersion = authorize.CheckExecutionVersion, string(key), version
	return read
}

// Keep the lifecycle comparison in the receipt-first unit: a successful
// retry has already advanced it. Membership must still hold on every call.
func (s *Service) terminalAuthority(ctx context.Context, actor authorize.Principal, scope tenancy.Scope, key id.ThreadID, op authorize.OperationName, version uint64) (Thread, terminalReads, error) {
	var reads terminalReads
	if _, err := s.authorizedActor(ctx, actor, op, scope); err != nil {
		return Thread{}, reads, err
	}
	current, err := s.getThread(ctx, scope, key)
	if err != nil {
		return Thread{}, reads, err
	}
	if op == "thread.complete" && current.State != StateOpen && current.State != StateDone {
		return Thread{}, reads, fault.New(fault.VersionConflict, fmt.Sprintf("task state %q does not permit complete", current.State))
	}
	requires, err := authorize.RegistryRequires(op)
	if err != nil {
		return Thread{}, reads, err
	}
	reads.membership = authorize.NewRead(op, requires, authorize.CheckMembership, scope, actor.ID, "", 0)
	reads.lifecycle = authorize.NewRead(op, requires, authorize.CheckThreadVersion, scope, actor.ID, "", version)
	return current, reads, authorize.ConfirmCurrent(ctx, s.config.Authority, []authorize.AuthorityRead{reads.membership})
}

// Cancel authorizes and commits one task cancellation.
func (service *Service) Cancel(ctx context.Context, command CancelCommand) (CancelResult, error) {
	const operation authorize.OperationName = "thread.cancel"
	if err := command.Scope.RequireProject(); err != nil {
		return CancelResult{}, err
	}
	current, authority, err := service.terminalAuthority(ctx, command.Actor, command.Scope, command.ThreadID, operation, command.ExpectedLifecycleVersion)
	if err != nil {
		return CancelResult{}, err
	}
	now := service.config.Clock.Now()
	unit := CancelUnit{
		Authority:                []authorize.AuthorityRead{authority.membership, authority.lifecycle},
		Owner:                    command.Scope,
		ThreadID:                 command.ThreadID,
		ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
		CredentialUpdate:         &token.Credential{},
	}
	// Fence the current execution even if already terminal. Other writers
	// and parallel readers only need a reduction while still live.
	var projected []event.Envelope
	for _, target := range append([]id.ExecutionID{current.CurrentExecution}, otherThreadExecutionIDs(current)...) {
		view, known, err := service.predecessor(ctx, command.Scope, target)
		if err != nil {
			return CancelResult{}, err
		}
		primary := target == current.CurrentExecution
		if !known || !primary && view.State.Terminal() {
			continue
		}
		cancel, err := service.planCancellation(ctx, command.Scope, target, now, nil)
		if err != nil {
			return CancelResult{}, err
		}
		if primary {
			unit.ExpectedExecutionVersion, unit.Commit = cancel.ExpectedExecutionVersion, cancel.Commit
		} else if cancel.Commit != nil {
			unit.AdditionalCancels = append(unit.AdditionalCancels, cancel.ExecutionCancel)
		} else {
			continue
		}
		unit.Authority = append(unit.Authority, authority.execution(target, cancel.ExpectedExecutionVersion))
		projected = append(projected, cancel.events...)
	}
	record, audit, err := service.operationRecord(command.Scope, command.Actor.ID, string(operation), command.CallerKey, command.Content, now, "", nil)
	if err != nil {
		return CancelResult{}, err
	}
	cancelled, err := service.newTaskEvent(event.TypeThreadCancelled, command.Actor.ID, now, command.Scope, string(command.ThreadID), command.ExpectedLifecycleVersion+1, current.ParentID, "")
	if err != nil {
		return CancelResult{}, err
	}
	unit.Receipt, unit.Audit = record, []event.Audit{audit}
	unit.Events = append([]event.Envelope{cancelled}, projected...)
	unit.PostCommit = []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
	return service.config.Cancels.Cancel(ctx, unit)
}

// Complete authorizes and commits an explicit transition of an open task to
// done. Waiting and cancelled tasks are refused; a task with an active
// nonterminal (queued or running) current execution is also refused so active
// workloads are never orphaned. An already-done task still reaches the
// receipt-first port so an idempotent retry converges cleanly while a fresh
// call against a done task is refused with version_conflict.
func (service *Service) Complete(ctx context.Context, command CompleteCommand) (CompleteResult, error) {
	const operation authorize.OperationName = "thread.complete"
	if err := command.Scope.RequireProject(); err != nil {
		return CompleteResult{}, err
	}
	if !utf8.ValidString(command.Reason) {
		return CompleteResult{}, fault.New(fault.InvalidInput, "complete reason is not valid UTF-8")
	}
	if len(command.Reason) > maxRestartReasonBytes {
		return CompleteResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("complete reason is %d bytes; at most %d are allowed", len(command.Reason), maxRestartReasonBytes))
	}
	current, authority, err := service.terminalAuthority(ctx, command.Actor, command.Scope, command.ThreadID, operation, command.ExpectedLifecycleVersion)
	if err != nil {
		return CompleteResult{}, err
	}
	now := service.config.Clock.Now()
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
	unit := CompleteUnit{
		Owner: command.Scope, ThreadID: command.ThreadID, ExpectedLifecycleVersion: command.ExpectedLifecycleVersion,
		Reason: command.Reason, Receipt: record, Audit: []event.Audit{audit}, Events: []event.Envelope{completed},
		PostCommit: []event.PostCommitEffect{{Kind: event.PostPublishEvent}},
	}
	const maxTerminalPredecessorRetries = 3
	for attempt := 0; ; attempt++ {
		unit.Authority = []authorize.AuthorityRead{authority.membership, authority.lifecycle}
		if known {
			unit.ExpectedExecutionVersion = predecessor.Version
			unit.Authority = append(unit.Authority, authority.execution(current.CurrentExecution, predecessor.Version))
		}
		result, err := service.config.Completes.Complete(ctx, unit)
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
		rereadTask, taskErr := service.getThread(ctx, command.Scope, command.ThreadID)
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
	if err := command.Scope.RequireProject(); err != nil {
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
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return ProgressStatus{}, err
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
	result, err := service.config.Progress.Apply(ctx, ProgressUnit{
		Owner:                    command.Scope,
		ThreadID:                 command.ThreadID,
		ExecutionID:              command.ExecutionID,
		ExpectedLifecycleVersion: current.LifecycleVersion,
		At:                       service.config.Clock.Now(),
	})
	if err != nil {
		return ProgressStatus{}, err
	}
	return ProgressStatus{State: StateDone, Applied: true, Replayed: result.Replayed}, nil
}

// history and read both permit a parallel reader, but only on its own
// thread. Check that binding before accessing either projection.
func (s *Service) authorizeRead(ctx context.Context, actor authorize.Principal, scope tenancy.Scope, threadID id.ThreadID, op authorize.OperationName) error {
	if err := scope.RequireProject(); err != nil {
		return err
	}
	current, err := s.authorizedActor(ctx, actor, op, scope)
	if err != nil {
		return err
	}
	if current.Kind == identity.KindExecution {
		t, err := s.getThread(ctx, scope, threadID)
		if err != nil {
			return err
		}
		if err := s.confirmExecutionBinding(ctx, current, t, true); err != nil {
			return err
		}
	}
	requires, err := authorize.RegistryRequires(op)
	if err != nil {
		return err
	}
	read := authorize.NewRead(op, requires, authorize.CheckMembership, scope, actor.ID, "", 0)
	return authorize.ConfirmCurrent(ctx, s.config.Authority, []authorize.AuthorityRead{read})
}

func (service *Service) History(ctx context.Context, command HistoryCommand) (HistoryPage, error) {
	if err := service.authorizeRead(ctx, command.Actor, command.Scope, command.ThreadID, "thread.history"); err != nil {
		return HistoryPage{}, err
	}
	return service.config.Reader.History(ctx, command.Scope, command.ThreadID, HistoryQuery{Limit: command.Limit, Cursor: command.Cursor})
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
	if err := service.authorizeRead(ctx, command.Actor, command.Scope, command.ThreadID, "thread.read"); err != nil {
		return Thread{}, err
	}
	current, err := service.getThread(ctx, command.Scope, command.ThreadID)
	if err != nil {
		return Thread{}, err
	}
	if current.BaseCommit != "" {
		evidence, err := service.config.Reader.Evidence(ctx, current, false)
		if err != nil {
			return Thread{}, err
		}
		current.evidence = evidence
	}
	return current, nil
}

func (service *Service) getThread(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (Thread, error) {
	current, err := service.config.Reader.Get(ctx, scope, threadID)
	if err == nil && current.Scope != scope {
		return Thread{}, fault.New(fault.NotFound, "thread is not present in this scope")
	}
	return current, err
}

// predecessor reads the current execution when the task has one. A missing row
// is treated as no known predecessor, so a lost-response retry can still reach
// the receipt-first port and no dispatch is requested without stop evidence.
func (service *Service) predecessor(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (ExecutionView, bool, error) {
	if executionID == "" {
		return ExecutionView{}, false, nil
	}
	view, err := service.config.Executions.Get(ctx, scope, executionID)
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

func (service *Service) dispatchEffects(ctx context.Context, current Thread, snapshot pipeline.Snapshot, next id.ExecutionID, ready bool) ([]event.PostCommitEffect, error) {
	if !snapshot.WritesWorkRefEnabled() {
		ready = true
	} else if ready {
		var err error
		ready, err = service.otherWritersStopped(ctx, current)
		if err != nil {
			return nil, err
		}
	}
	effects := []event.PostCommitEffect{{Kind: event.PostPublishEvent}}
	if ready {
		effects = append(effects, event.PostCommitEffect{Kind: event.PostDispatch, Target: string(next)})
	}
	return effects, nil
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

func (service *Service) authorizedActor(ctx context.Context, actor authorize.Principal, op authorize.OperationName, scope tenancy.Scope) (identity.Principal, error) {
	if err := service.authorize(ctx, actor, op, scope); err != nil {
		return identity.Principal{}, err
	}
	return service.confirmActor(ctx, actor, op, scope)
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
		requires, requiresErr := authorize.RegistryRequires(operation)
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
		decision, err = service.config.Authorizer.Authorize(ctx, actor, operation, scope)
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
	requires, err := authorize.RegistryRequires(operation)
	if err != nil {
		return identity.Principal{}, err
	}
	principal, err := service.config.Principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: scope, PrincipalID: actor.ID})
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
	read := authorize.NewRead("thread.start", UnconditionalStartRequires(requires), authorize.CheckMembership, scope, initiator, "", 0)
	principal, err := service.config.Principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: scope, PrincipalID: initiator})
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

func (service *Service) operationRecord(scope tenancy.Scope, principal id.PrincipalID, operation, callerKey string, content receipt.Content, at time.Time, executionID id.ExecutionID, snapshotHash *[32]byte) (receipt.Record, event.Audit, error) {
	record, audit, err := event.CommandRecords(service.config.IDs, scope, principal, operation, callerKey, content, at, nil)
	if err != nil {
		return receipt.Record{}, event.Audit{}, err
	}
	record.ExecutionID, record.SnapshotHash = executionID, snapshotHash
	return record, audit, nil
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
	if service.config.ThreadSnapshots != nil {
		if recent, err := service.config.ThreadSnapshots.ReadRecentMessages(ctx, current.Scope, current.ID, maxThreadSnapshotMessages); err == nil && len(recent) > 0 {
			return conversationBytes(recent)
		}
	}
	return conversationBytes(current.Messages)
}

func (service *Service) conversationSnapshotForReply(ctx context.Context, current Thread, answer *Message) ([]byte, error) {
	var messages []Message
	if service.config.ThreadSnapshots != nil {
		if recent, err := service.config.ThreadSnapshots.ReadRecentMessages(ctx, current.Scope, current.ID, maxThreadSnapshotMessages); err == nil && len(recent) > 0 {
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
	return event.ShellEvent(service.config.IDs, eventType, scope, subjectID, subjectVersion, actor, at)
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

func validateTitle(title string) error {
	if title == "" {
		return fault.New(fault.InvalidInput, "task title is empty")
	}
	return nil
}

func (service *Service) executionIDs() (id.PrincipalID, id.ExecutionID, error) {
	principal, err := service.config.IDs.NewPrincipalID()
	if err != nil {
		return "", "", err
	}
	execution, err := service.config.IDs.NewExecutionID()
	return principal, execution, err
}
