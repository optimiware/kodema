package executionstore

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/execution"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Store is the execution and request store adapter. It maps complete commit
// units to exactly one store.Unit and reads only through the scoped seams.
type Store struct {
	executor  store.Executor
	scanner   store.Scanner
	publisher thread.Publisher
}

var (
	_ execution.StateReader    = (*Store)(nil)
	_ execution.Reader         = (*Store)(nil)
	_ execution.StartPort      = (*Store)(nil)
	_ execution.TransitionPort = (*Store)(nil)
	_ request.StateReader      = (*Store)(nil)
	_ request.ActivationPort   = (*Store)(nil)
	_ request.ResolvePort      = (*Store)(nil)
)

// New returns one adapter over the neutral executor and scanner seams.
func New(executor store.Executor, scanner store.Scanner) *Store {
	return &Store{executor: executor, scanner: scanner}
}

// aggregateSource reads the rows of one execution aggregate. The scoped store
// reads under a verified tenancy scope; the Kernel controller reads cross-scope
// and derives the owning scope only for writes.
type aggregateSource interface {
	read(ctx context.Context, table, id string) (store.Row, error)
	scanActions(ctx context.Context, executionID id.ExecutionID) (store.QueryPage, error)
}

// scopedSource reads one aggregate inside a verified tenancy scope.
type scopedSource struct {
	executor store.Executor
	scanner  store.Scanner
	scope    tenancy.Scope
}

func (source scopedSource) read(ctx context.Context, table, id string) (store.Row, error) {
	return source.executor.Read(ctx, source.scope, table, id)
}

func (source scopedSource) scanActions(ctx context.Context, executionID id.ExecutionID) (store.QueryPage, error) {
	return source.scanner.Query(ctx, source.scope, actionsQuery(executionID))
}

// controllerSource reads one aggregate through the cross-scope Kernel seam.
type controllerSource struct {
	controller store.Controller
}

func (source controllerSource) read(ctx context.Context, table, id string) (store.Row, error) {
	return source.controller.Read(ctx, table, id)
}

func (source controllerSource) scanActions(ctx context.Context, executionID id.ExecutionID) (store.QueryPage, error) {
	return source.controller.Scan(ctx, store.ControllerScan{ScanQuery: actionsQuery(executionID)})
}

// actionsQuery names the ordered action rows of one execution.
func actionsQuery(executionID id.ExecutionID) store.ScanQuery {
	return store.ScanQuery{
		Table:   tableActions,
		Equals:  map[string]any{"execution_id": string(executionID)},
		OrderBy: []store.Order{{Column: "index"}, {Column: "id"}},
		Limit:   store.MaxQueryLimit,
	}
}

// Load returns one scoped execution aggregate: the whole version-guarded
// execution (state, version, current action and every action row), not a lossy
// view, so the task service can build the Kernel cancel fact from it.
//
// The read is scoped to the caller's tenancy scope. An execution owned by
// another tenant or project, an unknown execution and a missing execution are
// uniformly not_found, never forbidden, so the read exposes no existence
// oracle. It satisfies the consumer-owned task.ExecutionAggregateReader port.
func (s *Store) Load(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (engine.Execution, error) {
	if err := ctx.Err(); err != nil {
		return engine.Execution{}, err
	}
	if err := scope.Validate(); err != nil {
		return engine.Execution{}, err
	}
	if _, err := id.ParseExecutionID(string(executionID)); err != nil {
		return engine.Execution{}, fault.Wrap(fault.InvalidInput, "execution id is invalid", err)
	}
	source := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	return loadAggregate(ctx, source, executionID)
}

// LoadWithAdmitted returns both the scoped kernel execution aggregate and its
// decoded admitted snapshot document so callers (such as task execution
// readers) can observe admission-time settings like CompletesThread without
// re-reading the execution row.
func (s *Store) LoadWithAdmitted(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (engine.Execution, snapshotdoc.Admitted, error) {
	if err := ctx.Err(); err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, err
	}
	if err := scope.Validate(); err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, err
	}
	if _, err := id.ParseExecutionID(string(executionID)); err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, fault.Wrap(fault.InvalidInput, "execution id is invalid", err)
	}
	source := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	row, err := source.read(ctx, tableExecutions, string(executionID))
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, err
	}
	aggregate, admitted, _, err := aggregateFromRowWithAdmitted(ctx, source, row)
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, err
	}
	return aggregate, admitted, nil
}

// loadAggregate rebuilds one kernel execution from its relational rows and the
// immutable admitted snapshot document.
func loadAggregate(ctx context.Context, source aggregateSource, executionID id.ExecutionID) (engine.Execution, error) {
	row, err := source.read(ctx, tableExecutions, string(executionID))
	if err != nil {
		return engine.Execution{}, err
	}
	return aggregateFromRow(ctx, source, row)
}

// aggregateFromRow rebuilds one kernel execution from one executions row.
func aggregateFromRow(ctx context.Context, source aggregateSource, row store.Row) (engine.Execution, error) {
	aggregate, _, _, err := aggregateFromRowWithAdmitted(ctx, source, row)
	return aggregate, err
}

// aggregateFromRowWithAdmitted rebuilds one kernel execution from one
// executions row and also returns the decoded admitted snapshot metadata
// (provenance/inputs) and the exact persisted request assignment of every
// request action, keyed by action identity. The assignment is the durable
// inspect fact; it is never inferred from the admitted declaration.
func aggregateFromRowWithAdmitted(ctx context.Context, source aggregateSource, row store.Row) (engine.Execution, snapshotdoc.Admitted, map[id.ActionID]request.Assignment, error) {
	executionID, err := rowString(row.Values, "id")
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	version, err := rowUint64(row.Values, "version")
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	state, err := rowString(row.Values, "state")
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	workspace, err := rowString(row.Values, "workspace_id")
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	snapshotData, err := rowBytes(row.Values, "snapshot")
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	admitted, err := snapshotdoc.Decode(snapshotData)
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	coding := admitted.Snapshot.WorkOrder != nil && admitted.Snapshot.WorkOrder.Version == 2
	if coding && row.Values["thread_id"] != string(admitted.Snapshot.ThreadID) {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, fault.New(fault.InternalFailure, "execution thread differs from coding admission")
	}
	snapshot, err := definitionSnapshot(admitted)
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	failure, err := decodeFailure(row.Values["failure"])
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	actions, current, assignments, err := actionsOf(ctx, source, id.ExecutionID(executionID), snapshot.Pipeline().Actions, id.WorkspaceID(workspace))
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	// A missing successor must not turn producer success into terminal
	// success. Both inspection and runtime recovery use this ordered read.
	if coding {
		if len(actions) != len(admitted.Actions) {
			return engine.Execution{}, snapshotdoc.Admitted{}, nil, fault.New(fault.InternalFailure, "incomplete coding execution action set")
		}
		for i, action := range actions {
			if action.Index != i {
				return engine.Execution{}, snapshotdoc.Admitted{}, nil, fault.New(fault.InternalFailure, "coding execution actions are not contiguous")
			}
		}
	}
	cleanup, err := cleanupOf(ctx, source, id.ExecutionID(executionID))
	if err != nil {
		return engine.Execution{}, snapshotdoc.Admitted{}, nil, err
	}
	return engine.Execution{
		ID:            id.ExecutionID(executionID),
		Version:       version,
		State:         engine.ExecutionState(state),
		WorkspaceID:   id.WorkspaceID(workspace),
		Snapshot:      snapshot,
		Actions:       actions,
		CurrentAction: current,
		Failure:       failure,
		Cleanup:       cleanup,
	}, admitted, assignments, nil
}

// actionsOf reads the ordered action rows and pairs each with its admitted
// definition. CurrentAction is derived from the single running action row. The
// persisted request assignment of each request action is returned beside the
// aggregate.
func actionsOf(ctx context.Context, source aggregateSource, executionID id.ExecutionID, definitions []definition.Action, workspace id.WorkspaceID) ([]engine.Action, int, map[id.ActionID]request.Assignment, error) {
	page, err := source.scanActions(ctx, executionID)
	if err != nil {
		return nil, 0, nil, err
	}
	actions := make([]engine.Action, 0, len(page.Rows))
	assignments := make(map[id.ActionID]request.Assignment, len(page.Rows))
	current := -1
	for _, row := range page.Rows {
		action, err := decodeAction(row.Values, definitions, workspace)
		if err != nil {
			return nil, 0, nil, err
		}
		if action.State == engine.ActionRunning {
			if current >= 0 {
				return nil, 0, nil, fault.New(fault.InternalFailure, "execution has more than one running action")
			}
			current = action.Index
		}
		if action.Kind == definition.ActionKindRequest {
			var assignment request.Assignment
			if err := decodeJSON(row.Values["request_assignment"], &assignment); err != nil {
				return nil, 0, nil, err
			}
			if !assignment.Valid() {
				return nil, 0, nil, fault.New(fault.InternalFailure, "request action has no readable assignment")
			}
			if assignment.String() != action.Request.Definition.Assignment {
				return nil, 0, nil, fault.New(fault.InternalFailure, "request assignment differs from admitted action")
			}
			assignments[action.ID] = assignment
		}
		actions = append(actions, action)
	}
	if page.HasMore {
		return nil, 0, nil, fault.New(fault.InternalFailure, "execution has more actions than one bounded page")
	}
	return actions, current, assignments, nil
}

// decodeAction rebuilds one kernel action from its row and admitted definition.
func decodeAction(values map[string]any, definitions []definition.Action, workspace id.WorkspaceID) (engine.Action, error) {
	actionIDText, err := rowString(values, "id")
	if err != nil {
		return engine.Action{}, err
	}
	index, err := rowInt(values, "index")
	if err != nil {
		return engine.Action{}, err
	}
	name, err := rowString(values, "name")
	if err != nil {
		return engine.Action{}, err
	}
	kind, err := rowString(values, "kind")
	if err != nil {
		return engine.Action{}, err
	}
	state, err := rowString(values, "state")
	if err != nil {
		return engine.Action{}, err
	}
	version, err := rowUint64(values, "version")
	if err != nil {
		return engine.Action{}, err
	}
	timeoutMS, err := rowUint64(values, "timeout_ms")
	if err != nil {
		return engine.Action{}, err
	}
	deadline, err := rowTime(values, "deadline")
	if err != nil {
		return engine.Action{}, err
	}
	activatedAt, err := rowTime(values, "activated_at")
	if err != nil {
		return engine.Action{}, err
	}
	stagedSet, err := rowBool(values, "staged_outputs_set")
	if err != nil {
		return engine.Action{}, err
	}
	stop, err := decodeStop(values["stop"])
	if err != nil {
		return engine.Action{}, err
	}
	observation, hasObservation, err := decodeObservation(values["observation"])
	if err != nil {
		return engine.Action{}, err
	}
	workloadID, err := rowString(values, "workload_id")
	if err != nil {
		return engine.Action{}, err
	}
	launchState, err := rowString(values, "launch_state")
	if err != nil {
		return engine.Action{}, err
	}
	launchKey, err := rowString(values, "launch_key")
	if err != nil {
		return engine.Action{}, err
	}
	var outputs engine.Outputs
	if err := decodeJSON(values["outputs"], &outputs); err != nil {
		return engine.Action{}, err
	}
	var staged engine.Outputs
	if err := decodeJSON(values["staged_outputs"], &staged); err != nil {
		return engine.Action{}, err
	}
	action := engine.Action{
		ID:               id.ActionID(actionIDText),
		Index:            index,
		Name:             id.ActionName(name),
		Kind:             definition.ActionKind(kind),
		State:            engine.ActionState(state),
		Version:          version,
		Timeout:          time.Duration(timeoutMS) * time.Millisecond,
		ActivatedAt:      activatedAt,
		Deadline:         deadline,
		Outputs:          outputs,
		StagedOutputs:    staged,
		StagedOutputsSet: stagedSet,
		Stop:             stop,
	}
	if index < 0 || index >= len(definitions) {
		return engine.Action{}, fault.New(fault.InternalFailure, fmt.Sprintf("action %q has no admitted definition", actionIDText))
	}
	admitted := definitions[index]
	admittedKind := definition.ActionKindRequest
	if admitted.Container != nil {
		admittedKind = definition.ActionKindContainer
	}
	if admitted.Name != action.Name || admittedKind != action.Kind {
		return engine.Action{}, fault.New(fault.InternalFailure, fmt.Sprintf("action %q does not match its admitted definition", actionIDText))
	}
	switch action.Kind {
	case definition.ActionKindContainer:
		container := &engine.ContainerAction{
			Definition:  cloneContainer(admitted.Container),
			WorkloadID:  id.WorkloadID(workloadID),
			WorkspaceID: workspace,
		}
		// A launch intent exists only after activation persisted one. The
		// launch_state column is NOT NULL, so the presence of the identity or
		// key (not the default enum) is the marker.
		if workloadID != "" || launchKey != "" {
			container.Launch = engine.LaunchIntent{
				WorkloadID:     id.WorkloadID(workloadID),
				State:          engine.LaunchState(launchState),
				IdempotencyKey: launchKey,
			}
		}
		if hasObservation {
			container.Observation = observation
		}
		action.Container = container
	case definition.ActionKindRequest:
		requestAction := &engine.RequestAction{Definition: cloneRequest(admitted.Request)}
		var subject definition.Subject
		if err := decodeJSON(values["request_subject"], &subject); err != nil {
			return engine.Action{}, err
		}
		if subject.Len() > 0 {
			resolved := subject
			requestAction.Subject = &resolved
		}
		decision, err := rowString(values, "request_decision")
		if err != nil {
			return engine.Action{}, err
		}
		if decision != "" {
			actor, err := rowString(values, "request_actor")
			if err != nil {
				return engine.Action{}, err
			}
			at, err := rowTime(values, "request_resolved_at")
			if err != nil {
				return engine.Action{}, err
			}
			rawProvenance, err := rowBytes(values, "answer_provenance")
			if err != nil {
				return engine.Action{}, err
			}
			note, provenance, err := decodeAnswerProvenance(rawProvenance)
			if err != nil {
				return engine.Action{}, err
			}
			requestAction.Answer = &engine.Answer{
				Decision:   engine.Decision(decision),
				Outputs:    outputs,
				Note:       note,
				Actor:      id.PrincipalID(actor),
				At:         at,
				Provenance: provenance,
			}
			// A non-passing answer (fail or revise) keeps its response
			// inspectable on Answer.Outputs but never promotes it to settled
			// downstream outputs.
			if engine.Decision(decision) != engine.DecisionPass {
				action.Outputs = nil
			}
		}
		action.Request = requestAction
	default:
		return engine.Action{}, fault.New(fault.InternalFailure, fmt.Sprintf("action %q has unknown kind %q", actionIDText, kind))
	}
	return action, nil
}

func cloneContainer(value *definition.Container) definition.Container {
	if value == nil {
		return definition.Container{}
	}
	clone := *value
	clone.Commands = append([]string(nil), value.Commands...)
	clone.Env = append([]definition.EnvVar(nil), value.Env...)
	clone.Secrets = append([]id.SecretName(nil), value.Secrets...)
	clone.Outputs = append([]id.OutputKey(nil), value.Outputs...)
	clone.Caches = append([]string(nil), value.Caches...)
	clone.Scripts = append([]definition.ScriptMount(nil), value.Scripts...)
	if value.Resources != nil {
		resources := *value.Resources
		clone.Resources = &resources
	}
	if value.Budget != nil {
		budget := *value.Budget
		clone.Budget = &budget
	}
	return clone
}

func cloneRequest(value *definition.Request) definition.Request {
	if value == nil {
		return definition.Request{}
	}
	clone := *value
	clone.Outputs = append([]id.OutputKey(nil), value.Outputs...)
	return clone
}

// cleanupOf reads the durable cleanup row. A missing row means no cleanup is owed.
func cleanupOf(ctx context.Context, source aggregateSource, executionID id.ExecutionID) (engine.Cleanup, error) {
	row, err := source.read(ctx, tableCleanup, cleanupID(executionID))
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return engine.Cleanup{State: engine.CleanupNone}, nil
		}
		return engine.Cleanup{}, err
	}
	state, err := rowString(row.Values, "state")
	if err != nil {
		return engine.Cleanup{}, err
	}
	workload, err := rowString(row.Values, "workload_id")
	if err != nil {
		return engine.Cleanup{}, err
	}
	workspace, err := rowString(row.Values, "workspace_id")
	if err != nil {
		return engine.Cleanup{}, err
	}
	attempts, err := rowInt(row.Values, "attempts")
	if err != nil {
		return engine.Cleanup{}, err
	}
	lastError, err := rowString(row.Values, "last_error")
	if err != nil {
		return engine.Cleanup{}, err
	}
	return engine.Cleanup{
		State:       engine.CleanupState(state),
		WorkloadID:  id.WorkloadID(workload),
		WorkspaceID: id.WorkspaceID(workspace),
		Attempts:    attempts,
		LastError:   lastError,
	}, nil
}

// Inspect returns the credential-free inspection projection of one execution.
func (s *Store) Inspect(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (execution.View, error) {
	if err := ctx.Err(); err != nil {
		return execution.View{}, err
	}
	if err := scope.Validate(); err != nil {
		return execution.View{}, err
	}
	if _, err := id.ParseExecutionID(string(executionID)); err != nil {
		return execution.View{}, fault.Wrap(fault.InvalidInput, "execution id is invalid", err)
	}
	source := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	row, err := source.read(ctx, tableExecutions, string(executionID))
	if err != nil {
		return execution.View{}, err
	}
	aggregate, admitted, assignments, err := aggregateFromRowWithAdmitted(ctx, source, row)
	if err != nil {
		return execution.View{}, err
	}
	decisionIDs, err := s.approvalDecisionIDs(ctx, scope, aggregate)
	if err != nil {
		return execution.View{}, err
	}
	result, err := view(scope, row, aggregate, admitted, assignments, decisionIDs)
	if err != nil || result.WorkOrder == nil || result.WorkOrder.Version != 2 {
		return result, err
	}
	facts, err := s.projectFacts(ctx, scope, aggregate, admitted, decisionIDs, result.CreatedAt)
	if err != nil {
		return execution.View{}, err
	}
	reasons, err := s.staleness(ctx, scope, row, facts)
	if err != nil {
		return execution.View{}, err
	}
	for i, a := range result.Actions {
		if fact, ok := reasons[a.ID]; ok {
			result.Actions[i].ReviewStaleness = &fact.Check.StaleReason
			result.Actions[i].ReviewPin = &fact.Pin
		}
	}
	return result, nil
}

// approvalDecisionIDs reads any persisted immutable approval decision IDs for
// passed request actions of one execution. It returns nil without scanning when
// no action in the execution is a passed request.
func (s *Store) approvalDecisionIDs(ctx context.Context, scope tenancy.Scope, aggregate engine.Execution) (map[id.ActionID]id.DecisionID, error) {
	if s.scanner == nil {
		return nil, nil
	}
	hasPassedRequest := false
	for _, action := range aggregate.Actions {
		if action.Kind == definition.ActionKindRequest && action.Request != nil &&
			action.Request.Answer != nil && action.Request.Answer.Decision == engine.DecisionPass {
			hasPassedRequest = true
			break
		}
	}
	if !hasPassedRequest {
		return nil, nil
	}
	decisions := make(map[id.ActionID]id.DecisionID)
	cursor := ""
	for {
		page, err := s.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   tableApprovalDecisions,
			Equals:  map[string]any{"execution_id": string(aggregate.ID)},
			OrderBy: []store.Order{{Column: "id"}},
			After:   cursor,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			decisionID, err := rowString(row.Values, "id")
			if err != nil {
				return nil, err
			}
			actionID, err := rowString(row.Values, "action_id")
			if err != nil {
				return nil, err
			}
			if decisionID != "" && actionID != "" {
				decisions[id.ActionID(actionID)] = id.DecisionID(decisionID)
			}
		}
		if !page.HasMore {
			return decisions, nil
		}
		cursor = page.Next
	}
}

// List returns one stable scoped execution page. The scanner applies the scope
// and keyset pagination; the adapter only maps the filter to declared columns.
func (s *Store) List(ctx context.Context, scope tenancy.Scope, filter execution.ListFilter) (execution.Page, error) {
	if err := ctx.Err(); err != nil {
		return execution.Page{}, err
	}
	if err := scope.Validate(); err != nil {
		return execution.Page{}, err
	}
	limit := filter.Limit
	if limit == 0 {
		limit = store.MaxQueryLimit
	}
	if limit < 1 || limit > store.MaxQueryLimit {
		return execution.Page{}, fault.New(fault.InvalidInput, fmt.Sprintf("execution list limit %d is outside 1..%d", limit, store.MaxQueryLimit))
	}
	query := store.ScanQuery{
		Table:   tableExecutions,
		Equals:  make(map[string]any, 3),
		OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
		After:   filter.Cursor,
		Limit:   limit,
	}
	if filter.ThreadID != "" {
		query.Equals["thread_id"] = string(filter.ThreadID)
	}
	if filter.PipelineID != "" {
		query.Equals["pipeline_id"] = string(filter.PipelineID)
	}
	if filter.State != "" {
		query.Equals["state"] = string(filter.State)
	}
	page, err := s.scanner.Query(ctx, scope, query)
	if err != nil {
		return execution.Page{}, err
	}
	source := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	result := execution.Page{Items: make([]execution.View, 0, len(page.Rows))}
	for _, row := range page.Rows {
		aggregate, admitted, assignments, err := aggregateFromRowWithAdmitted(ctx, source, row)
		if err != nil {
			return execution.Page{}, err
		}
		decisionIDs, err := s.approvalDecisionIDs(ctx, scope, aggregate)
		if err != nil {
			return execution.Page{}, err
		}
		projection, err := view(scope, row, aggregate, admitted, assignments, decisionIDs)
		if err != nil {
			return execution.Page{}, err
		}
		result.Items = append(result.Items, projection)
	}
	if page.HasMore {
		result.Next = page.Next
	}
	return result, nil
}

// view projects one kernel aggregate into the credential-free inspection view.
// assignments carries the exact persisted request assignment of every request
// action, so a responder never needs a second read.
func view(scope tenancy.Scope, row store.Row, aggregate engine.Execution, admitted snapshotdoc.Admitted, assignments map[id.ActionID]request.Assignment, decisionIDs map[id.ActionID]id.DecisionID) (execution.View, error) {
	pipelineID, err := rowString(row.Values, "pipeline_id")
	if err != nil {
		return execution.View{}, err
	}
	threadID, err := rowString(row.Values, "thread_id")
	if err != nil {
		return execution.View{}, err
	}
	createdAt, err := rowTime(row.Values, "created_at")
	if err != nil {
		return execution.View{}, err
	}
	var inputs map[id.InputKey]string
	if len(admitted.Snapshot.Inputs) > 0 {
		inputs = make(map[id.InputKey]string, len(admitted.Snapshot.Inputs))
		maps.Copy(inputs, admitted.Snapshot.Inputs)
	}
	var triggerView *execution.TriggerView
	if admitted.Trigger != nil {
		triggerView = &execution.TriggerView{
			EventID:        admitted.Trigger.EventID,
			Repository:     admitted.Trigger.Repository,
			Ref:            admitted.Trigger.Ref,
			Commit:         admitted.Trigger.Commit,
			PreviousCommit: admitted.Trigger.PreviousCommit,
		}
	}
	var writesWorkRef *bool
	if admitted.Snapshot.WritesWorkRef != nil {
		v := *admitted.Snapshot.WritesWorkRef
		writesWorkRef = &v
	}
	var completesThread *bool
	if admitted.Snapshot.ThreadID != "" {
		effective := admitted.Snapshot.CompletesThreadOnSuccess()
		completesThread = &effective
	}
	projection := execution.View{
		Owner:         scope,
		ExecutionID:   aggregate.ID,
		ThreadID:      id.ThreadID(threadID),
		PipelineID:    pipeline.PipelineID(pipelineID),
		StartedBy:     admitted.StartedBy,
		Inputs:        inputs,
		Trigger:       triggerView,
		CreatedAt:     createdAt,
		WritesWorkRef: writesWorkRef,
		WorkOrder:     pipeline.CloneWorkOrder(admitted.Snapshot.WorkOrder),
		State:         aggregate.State,
		Version:       aggregate.Version,
		CurrentAction: aggregate.CurrentAction,
		WorkspaceID:   aggregate.WorkspaceID,
		Cleanup:       aggregate.Cleanup,
		Failure:       aggregate.Failure,

		InputBindings:   maps.Clone(admitted.Snapshot.InputBindings),
		CompletesThread: completesThread,
	}
	if aggregate.Snapshot != nil && projection.ThreadID == "" {
		projection.ThreadID = aggregate.Snapshot.ThreadID()
	}
	projection.Actions = make([]execution.ActionView, 0, len(aggregate.Actions))
	for _, action := range aggregate.Actions {
		actionView := execution.ActionView{
			RevisionDeclarations: admitted.Actions[action.Index].RevisionDeclarations.Clone(),

			ID:               action.ID,
			Index:            action.Index,
			Name:             action.Name,
			Kind:             action.Kind,
			State:            action.State,
			Version:          action.Version,
			Timeout:          action.Timeout,
			ActivatedAt:      action.ActivatedAt,
			Deadline:         action.Deadline,
			Outputs:          action.Outputs,
			StagedOutputs:    action.StagedOutputs,
			StagedOutputsSet: action.StagedOutputsSet,
			Stop:             action.Stop,
		}
		if action.Request != nil {
			actionView.Subject = action.Request.Subject
			actionView.Assignment = assignments[action.ID]
			if action.Request.Answer != nil {
				actionView.Decision = string(action.Request.Answer.Decision)
				actionView.DecisionID = decisionIDs[action.ID]
				actionView.Actor = action.Request.Answer.Actor
				actionView.AnsweredAt = action.Request.Answer.At
				actionView.Note = action.Request.Answer.Note
			}
		}
		projection.Actions = append(projection.Actions, actionView)
	}
	sort.SliceStable(projection.Actions, func(left, right int) bool {
		return projection.Actions[left].Index < projection.Actions[right].Index
	})
	return projection, nil
}
