package executionstore

import (
	"context"
	"maps"
	"reflect"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/workpush"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// A mapped action is selected by its immutable identity, never an output key.
func codingAction(row store.Row, c flow.Commit) (coding, producer bool, err error) {
	if row.Values["thread_id"] == nil {
		return false, false, nil
	}
	raw, err := rowBytes(row.Values, "snapshot")
	if err != nil {
		return false, false, err
	}
	doc, err := snapshotdoc.Decode(raw)
	if err != nil {
		return false, false, err
	}
	if w := doc.Snapshot.WorkOrder; w == nil || w.Version != 2 {
		return false, false, nil
	}
	for _, d := range doc.Actions {
		if snapshotdoc.DeriveActionID(c.ExecutionID, d.Index) == c.ActionID {
			return true, d.PublishesRevision != nil, nil
		}
	}
	return true, false, fault.New(fault.VersionConflict, "action outside coding admission")
}

func (e *Engine) settle(ctx context.Context, c flow.Commit) (*engine.Execution, error) {
	row, err := e.controller.Read(ctx, tableExecutions, string(c.ExecutionID))
	if err != nil {
		return nil, err
	}
	coding, producer, err := codingAction(row, c)
	if err != nil || !coding {
		return nil, err
	}
	s := e.settlement
	if s == nil {
		// Controller-only compositions can still stop or fail work. They
		// cannot promote a producer without the scoped publication port.
		if !producer || c.NextActionState != engine.ActionSucceeded {
			return nil, nil
		}
		return nil, fault.New(fault.DependencyUnavailable, "coding settlement unavailable")
	}
	tenant, _ := row.Values["tenant_id"].(string)
	project, _ := row.Values["project_id"].(string)
	scope := tenancy.Scope{TenantID: id.TenantID(tenant), ProjectID: id.ProjectID(project)}
	if !scope.ProjectScoped() || scope.Validate() != nil {
		return nil, fault.New(fault.Forbidden, "invalid execution scope")
	}
	src := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	principal, _ := row.Values["principal_id"].(string)
	var record receipt.Record
	if producer && c.NextActionState == engine.ActionSucceeded {
		record, err = containerReceipt(scope, id.PrincipalID(principal), c)
		if err != nil {
			return nil, err
		}
		if prior, err := src.replayExit(ctx, record, row); err != nil || prior != nil {
			return prior, err
		}
	}
	current, doc, _, err := aggregateFromRowWithAdmitted(ctx, src, row)
	if err != nil {
		return nil, err
	}
	i := current.ActionIndex(c.ActionID)
	if i < 0 || current.ID != c.ExecutionID {
		return nil, fault.New(fault.VersionConflict, "foreign action")
	}
	action := current.Actions[i]
	finish := func() (*engine.Execution, error) {
		if _, err := s.finish(ctx, src, c, nil); err != nil {
			return nil, err
		}
		got, err := e.Load(ctx, c.ExecutionID)
		return &got, err
	}
	if c.NextActionState != engine.ActionSucceeded {
		for _, update := range c.PendingCancellations {
			if current.ActionIndex(update.ActionID) < 0 {
				return nil, fault.New(fault.Forbidden, "foreign cancellation")
			}
		}
		return finish()
	}
	if action.Container == nil || c.Observation == nil || !c.Observation.StopConfirmed() {
		return nil, fault.New(fault.InvalidInput, "container success requires a confirmed exit")
	}
	if current.Version != c.ExpectedExecutionVersion || action.Version != c.ExpectedActionVersion {
		return nil, fault.New(fault.VersionConflict, "stale producer")
	}
	// Reproduce the reduction from durable staging. No caller-supplied
	// promotion, other action or invented progression can cross this seam.
	next, expected, err := flow.Reduce(current, flow.ObserveFact{ExecutionID: current.ID, ActionID: action.ID, Observation: *c.Observation, At: c.At})
	if err != nil || expected == nil || !reflect.DeepEqual(*expected, c) {
		return nil, fault.New(fault.InvalidInput, "invalid producer transition")
	}
	if !producer {
		if c.NextExecutionState.Terminal() {
			return finish()
		}
		return nil, nil
	}
	plan, err := planCommit(ctx, src, c, nil, &store.DeadlineGuard{Column: "deadline"}, true)
	if err != nil {
		return nil, err
	}
	record.Result, err = exitResult(next)
	if err != nil {
		return nil, err
	}
	actor := identity.Principal{ID: id.PrincipalID(principal), Kind: identity.KindExecution, ExecutionID: current.ID, Enabled: true, Scope: scope, Version: current.Version}
	committed, err := s.publish(ctx, scope, doc, c, action.Deadline, actor, store.Unit{Locks: plan.locks, Writes: plan.writes, Events: plan.events, Receipt: &record})
	switch class, _ := fault.ClassOf(err); class {
	case fault.InvalidInput, fault.Forbidden, fault.NotFound:
		rejected, failed := flow.FailExit(current, c, &engine.Failure{Kind: engine.FailureRuntime, Reason: "invalid_publication", Detail: "required producer result could not be verified"})
		record.Result, err = exitResult(rejected)
		if err != nil {
			return nil, err
		}
		committed, err = s.finish(ctx, src, failed, &record)
	case fault.DependencyUnavailable:
		// Leave the action running and recoverable under the original deadline.
		// Persist the stop once; subsequent scans need neither workload nor push.
		if !action.Container.Observation.StopConfirmed() {
			pending := flow.Commit{ExecutionID: c.ExecutionID, ExpectedExecutionVersion: c.ExpectedExecutionVersion,
				ActionID: c.ActionID, ExpectedActionVersion: c.ExpectedActionVersion, NextExecutionState: engine.ExecutionRunning,
				NextActionState: engine.ActionRunning, Output: flow.OutputChange{Action: flow.OutputNone},
				Observation: c.Observation, StopEvidence: c.StopEvidence, At: c.At}
			if _, saveErr := s.finish(ctx, src, pending, nil); saveErr != nil {
				return nil, saveErr
			}
		}
		e.backoff(c.ExecutionID, c.At)
	}
	if err != nil {
		return nil, err
	}
	return restoreExit(committed.Receipt.Result, doc, c.ExecutionID)
}

func (s *Store) finish(ctx context.Context, src scopedSource, c flow.Commit, record *receipt.Record) (store.UnitResult, error) {
	plan, err := planCommit(ctx, src, c, nil, nil, true)
	if err != nil {
		return store.UnitResult{}, err
	}
	if c.NextExecutionState.Terminal() {
		if err := s.planClearWriterIfMatching(ctx, src.scope, c.ExecutionID, &plan); err != nil {
			return store.UnitResult{}, err
		}
	}
	return s.executor.Execute(ctx, src.scope, store.Unit{Locks: plan.locks, Writes: plan.writes, Events: plan.events, Receipt: record})
}

// The stop observation is durable. Only the retry delay is process-local:
// restart may immediately inspect proof again. Never defer the deadline
// scan or sleep inside a scan that also drives unrelated executions.
type proofRetry struct {
	next  time.Time
	delay time.Duration
}

func (e *Engine) backoff(exec id.ExecutionID, now time.Time) {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	if e.retries == nil {
		e.retries = make(map[id.ExecutionID]proofRetry)
	}
	delay := min(time.Second, max(100*time.Millisecond, e.retries[exec].delay*2))
	e.retries[exec] = proofRetry{next: now.Add(delay), delay: delay}
}

func (e *Engine) deferPendingProofs(ids map[id.ExecutionID]struct{}, now time.Time) {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	for exec, retry := range e.retries {
		if _, ok := ids[exec]; !ok || now.After(retry.next.Add(time.Second)) {
			delete(e.retries, exec)
		} else if now.Before(retry.next) {
			delete(ids, exec)
		}
	}
}

func (s *Store) publish(ctx context.Context, scope tenancy.Scope, doc snapshotdoc.Admitted, c flow.Commit, deadline time.Time, actor identity.Principal, u store.Unit) (store.UnitResult, error) {
	var zero store.UnitResult
	if !c.At.Before(deadline) {
		return zero, fault.New(fault.DeadlineExpired, "producer deadline reached")
	}
	ctx, cancel := context.WithTimeout(ctx, deadline.Sub(c.At))
	defer cancel()
	attempt := api.WorkAttempt{ExecutionID: string(c.ExecutionID), ActionID: string(c.ActionID), ExpectedActionVersion: c.ExpectedActionVersion}
	res, err := workpush.Settlement(ctx, s.executor, scope, attempt, actor)
	if err != nil {
		return zero, err
	}
	if res.ParentVersion != c.ExpectedExecutionVersion {
		return zero, fault.New(fault.VersionConflict, "producer version changed")
	}
	u.Locks = append(u.Locks, res.Locks...)
	tid := doc.Snapshot.ThreadID
	row, err := s.executor.Read(ctx, scope, tableTasks, string(tid))
	if err != nil {
		return zero, err
	}
	lifecycle, err := rowUint64(row.Values, "lifecycle_version")
	if err != nil {
		return zero, err
	}
	u.Locks = append(u.Locks, store.Lock{Table: tableTasks, IDs: []string{string(tid)}, Expect: map[string]any{"lifecycle_version": int64(lifecycle)}})
	q := observation.Request{Scope: scope, ThreadID: tid, Actor: actor}
	if actor.Kind == identity.KindExecution {
		q.Source = observation.ParentSettlement
		if c.Output.Action != flow.OutputPromote {
			return zero, fault.New(fault.InvalidInput, "missing producer output")
		}
		staged, err := encodeJSON(c.Output.Values)
		if err != nil {
			return zero, err
		}
		u.Locks = append(u.Locks, store.Lock{Table: tableActions, IDs: []string{string(c.ActionID)}, Expect: map[string]any{"staged_outputs": staged}})
	}
	for _, d := range doc.Actions {
		if d.PublishesRevision != nil && snapshotdoc.DeriveActionID(c.ExecutionID, d.Index) == c.ActionID {
			return s.publisher.Publish(ctx, s.executor, thread.Publication{
				Observation: q, Lease: res.Lease, Pin: doc.Snapshot.WorkOrder.Pin(), Mapping: *d.PublishesRevision,
				Outputs: c.Output.Values, Action: d.Name, Starter: api.Actor{Kind: string(doc.StartedByKind), ID: string(doc.StartedBy)},
				At: c.At, Lifecycle: lifecycle, Terminal: c.NextExecutionState.Terminal(),
			}, u)
		}
	}
	return zero, fault.New(fault.Forbidden, "not an admitted producer")
}

func (s *Store) resolveProducer(ctx context.Context, row store.Row, r request.ResolveUnit, u store.Unit) (store.UnitResult, error) {
	var zero store.UnitResult
	if r.Respondent.Kind != identity.KindService || r.Respondent.ID != r.Actor || r.Assignment.Kind != request.AssignmentService ||
		string(r.Assignment.ServiceID) != string(r.Actor) || !maps.Equal(r.Response, r.Commit.Answer.Outputs) || !maps.Equal(r.Response, r.Commit.Output.Values) {
		return zero, fault.New(fault.Forbidden, "invalid producer assignment or response")
	}
	src := scopedSource{executor: s.executor, scanner: s.scanner, scope: r.Owner}
	current, doc, _, err := aggregateFromRowWithAdmitted(ctx, src, row)
	if err != nil {
		return zero, err
	}
	_, expected, err := flow.Reduce(current, flow.AnswerFact{ExecutionID: r.ExecutionID, ActionID: r.ActionID, Answer: *r.Commit.Answer, At: r.Commit.At})
	if err != nil || expected == nil || !reflect.DeepEqual(*expected, r.Commit) {
		return zero, fault.New(fault.VersionConflict, "stale producer answer")
	}
	return s.publish(ctx, r.Owner, doc, r.Commit, current.Actions[current.CurrentAction].Deadline, r.Respondent, u)
}
