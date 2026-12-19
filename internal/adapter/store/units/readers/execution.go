package readers

import (
	"context"
	"maps"
	"slices"

	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// ExecutionReader is the store-backed thread.ExecutionReader.
//
// It reads the execution aggregate through the shared execution-store codec, so
// the version, state and persisted stop/cleanup evidence are decoded exactly as
// the Kernel wrote them. It adds no state-machine policy: the task service
// decides whether a predecessor blocks dispatch.
type ExecutionReader struct {
	store *executionstore.Store
}

// NewExecutionReader builds the execution reader over the neutral seams. Both
// an executor and a scanner are required: the aggregate spans the executions
// row and its action rows.
func NewExecutionReader(executor store.Executor, scanner store.Scanner) (*ExecutionReader, error) {
	if executor == nil || scanner == nil {
		return nil, fault.New(fault.InvalidInput, "execution reader requires an executor and a scanner")
	}
	return &ExecutionReader{store: executionstore.New(executor, scanner)}, nil
}

var _ thread.ExecutionReader = (*ExecutionReader)(nil)

// Get returns one scoped execution view. An execution owned by another tenant
// or project is not_found, never returned.
func (reader *ExecutionReader) Get(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID) (thread.ExecutionView, error) {
	if err := ctx.Err(); err != nil {
		return thread.ExecutionView{}, err
	}
	if err := scope.Validate(); err != nil {
		return thread.ExecutionView{}, err
	}
	if _, err := id.ParseExecutionID(string(executionID)); err != nil {
		return thread.ExecutionView{}, err
	}
	execution, admitted, err := reader.store.LoadWithAdmitted(ctx, scope, executionID)
	if err != nil {
		return thread.ExecutionView{}, err
	}
	selection := &thread.Continuation{
		PipelineID: admitted.PipelineID, Hash: admitted.Snapshot.YAMLSHA256,
		Inputs: admitted.Snapshot.OrdinaryInputs(), Initiator: admitted.StartedBy,
		InitiatorKind:   admitted.StartedByKind,
		CompletesThread: admitted.Snapshot.CompletesThread,
		Instruction:     admitted.Snapshot.ExplicitInstruction,
		InputBindings:   maps.Clone(admitted.Snapshot.InputBindings),
		References:      slices.Clone(admitted.Snapshot.References),
	}
	view := thread.ExecutionView{
		Selection: selection,
		ReadOnly:  !admitted.Snapshot.WritesWorkRefEnabled(),
		ID:        execution.ID,
		Version:   execution.Version,
		State:     execution.State,
		// The execution store owns the one persisted stop-evidence derivation,
		// so the task service's dispatch decision and the Shell predecessor
		// barrier used by queued discovery and activation cannot drift.
		StopEvidence:    executionstore.StopEvidence(execution),
		CompletesThread: admitted.Snapshot.CompletesThread,
	}
	if order := admitted.Snapshot.WorkOrder; order != nil {
		view.Instruction, view.HandoffAnswer = order.Instruction, order.HandoffAnswer
		selection.Intent, selection.Pin = order.Intent, order.Pin()
		for _, action := range admitted.Actions {
			if action.PublishesRevision != nil && action.Request != nil {
				assignment, err := request.ParseAssignment(action.Request.Assignment)
				if err != nil || assignment.Kind != request.AssignmentService {
					return thread.ExecutionView{}, fault.New(fault.InternalFailure, "invalid stored producer assignment")
				}
				selection.AgentServiceID = string(assignment.ServiceID)
			}
		}
	}
	return view, nil
}
