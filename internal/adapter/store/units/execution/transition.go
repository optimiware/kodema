package executionstore

import (
	"context"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/execution"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Transition applies one complete execution-transition commit unit: the
// expected execution/action versions, the Kernel commit's next states, output
// staging/promotion/discard, credential clearing, persisted launch/observation/
// failure/answer evidence, cleanup progress, the receipt, audit rows and event
// publication intent commit together.
func (s *Store) Transition(ctx context.Context, unit execution.TransitionUnit) (execution.TransitionResult, error) {
	if err := ctx.Err(); err != nil {
		return execution.TransitionResult{}, err
	}
	scope, err := scopeFromOwner(unit.Owner)
	if err != nil {
		return execution.TransitionResult{}, err
	}
	if _, err := id.ParseExecutionID(string(unit.ExecutionID)); err != nil {
		return execution.TransitionResult{}, fault.Wrap(fault.InvalidInput, "transition execution id is invalid", err)
	}
	if unit.Commit.NextActionState == engine.ActionSucceeded {
		row, err := s.executor.Read(ctx, scope, tableExecutions, string(unit.Commit.ExecutionID))
		if err != nil {
			return execution.TransitionResult{}, err
		}
		if _, producer, err := codingAction(row, unit.Commit); err != nil {
			return execution.TransitionResult{}, err
		} else if producer {
			return execution.TransitionResult{}, fault.New(fault.Forbidden, "producer requires verified settlement")
		}
	}
	result := execution.TransitionResult{
		ExecutionVersion: unit.ExpectedExecutionVersion + 1,
		NextExecution:    unit.Commit.NextExecutionState,
		NextAction:       unit.Commit.NextActionState,
	}
	if unit.Commit.ActionID != "" {
		result.ActionVersion = unit.ExpectedActionVersion + 1
	}
	record, err := resultReceipt(unit.Receipt, result)
	if err != nil {
		return execution.TransitionResult{}, err
	}
	plan, err := planCommit(ctx, scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}, unit.Commit, unit.CredentialUpdate, nil, false)
	if err != nil {
		return execution.TransitionResult{}, err
	}
	authority, err := s.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return execution.TransitionResult{}, err
	}
	plan.locks = append(plan.locks, authority...)

	if unit.Commit.NextExecutionState.Terminal() {
		if err := s.planClearWriterIfMatching(ctx, scope, unit.ExecutionID, &plan); err != nil {
			return execution.TransitionResult{}, err
		}
	}

	committed, err := s.executor.Execute(ctx, scope, store.Unit{
		Locks:   plan.locks,
		Writes:  plan.writes,
		Receipt: record,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	})
	if err != nil {
		return execution.TransitionResult{}, err
	}
	if committed.Replayed {
		replayed, err := decodeResult[execution.TransitionResult](committed.Receipt, result)
		if err != nil {
			return execution.TransitionResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// planClearWriterIfMatching atomically clears threads.writer_execution_id
// guarded by the exact matching execution ID when an execution enters a
// terminal state. A late transition of an older execution can never clear a
// replacement writer.
func (s *Store) planClearWriterIfMatching(ctx context.Context, scope tenancy.Scope, execID id.ExecutionID, plan *commitPlan) error {
	execRow, readErr := s.executor.Read(ctx, scope, tableExecutions, string(execID))
	if readErr != nil {
		if class, ok := fault.ClassOf(readErr); ok && class == fault.NotFound {
			return nil
		}
		return readErr
	}
	threadID, taskErr := rowString(execRow.Values, "thread_id")
	if taskErr != nil || threadID == "" {
		return taskErr
	}
	threadRow, err := s.executor.Read(ctx, scope, tableTasks, threadID)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return nil
		}
		return err
	}
	writerID, err := rowString(threadRow.Values, "writer_execution_id")
	if err != nil || writerID != string(execID) {
		return err
	}
	hasTaskLock := false
	for _, l := range plan.locks {
		if l.Table == tableTasks {
			for _, idStr := range l.IDs {
				if idStr == threadID {
					hasTaskLock = true
					break
				}
			}
		}
	}
	if !hasTaskLock {
		plan.locks = append(plan.locks, store.Lock{
			Table: tableTasks,
			IDs:   []string{threadID},
		})
	}
	plan.writes = append(plan.writes, store.Write{
		Table:  tableTasks,
		ID:     threadID,
		Expect: map[string]any{"writer_execution_id": string(execID)},
		Values: map[string]any{"writer_execution_id": nil},
	})
	return nil
}
