package executionstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Activate applies one complete request-activation commit unit: the running
// request action with its immutable subject, assignment and persisted deadline,
// the cleared execution credential, the confirmed stop evidence, the receipt,
// audit rows and event publication intent commit together.
func (s *Store) Activate(ctx context.Context, unit request.ActivationUnit) (request.ActivationResult, error) {
	if err := ctx.Err(); err != nil {
		return request.ActivationResult{}, err
	}
	scope, err := scopeFromOwner(unit.Owner)
	if err != nil {
		return request.ActivationResult{}, err
	}
	if _, err := id.ParseExecutionID(string(unit.ExecutionID)); err != nil {
		return request.ActivationResult{}, fault.Wrap(fault.InvalidInput, "activation execution id is invalid", err)
	}
	if _, err := id.ParseActionID(string(unit.ActionID)); err != nil {
		return request.ActivationResult{}, fault.Wrap(fault.InvalidInput, "activation action id is invalid", err)
	}
	if !unit.Assignment.Valid() {
		return request.ActivationResult{}, fault.New(fault.InvalidInput, "activation assignment is invalid")
	}
	result := request.ActivationResult{
		ExecutionVersion: unit.ExpectedExecutionVersion + 1,
		ActionVersion:    unit.ExpectedActionVersion + 1,
		Deadline:         unit.Deadline,
	}
	record, err := resultReceipt(unit.Receipt, result)
	if err != nil {
		return request.ActivationResult{}, err
	}

	executionValues := map[string]any{"state": "running"}
	if unit.CredentialUpdate == nil || !unit.CredentialUpdate.Present() {
		executionValues["token_nonce"] = nil
		executionValues["token_expires_at"] = nil
	} else {
		executionValues["token_nonce"] = append([]byte(nil), unit.CredentialUpdate.Nonce...)
		executionValues["token_expires_at"] = unit.CredentialUpdate.Expiry
	}

	subject, err := encodeJSON(unit.Subject)
	if err != nil {
		return request.ActivationResult{}, err
	}
	assignment, err := snapshotdoc.EncodeAssignment(unit.Assignment)
	if err != nil {
		return request.ActivationResult{}, err
	}
	stop, err := encodeStop(unit.StopEvidence)
	if err != nil {
		return request.ActivationResult{}, err
	}
	actionValues := map[string]any{
		"state":               "running",
		"deadline":            unit.Deadline,
		"timeout_ms":          int64(unit.Timeout.Milliseconds()),
		"request_subject":     subject,
		"request_assignment":  assignment,
		"request_decision":    nil,
		"request_actor":       nil,
		"request_resolved_at": nil,
	}
	if stop != nil {
		actionValues["stop"] = stop
	}

	locks := []store.Lock{
		executionVersionLock(unit.ExecutionID, unit.ExpectedExecutionVersion),
		{Table: tableActions, IDs: []string{string(unit.ActionID)}, ExpectVersion: unit.ExpectedActionVersion},
	}
	authority, err := s.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return request.ActivationResult{}, err
	}
	locks = append(locks, authority...)

	committed, err := s.executor.Execute(ctx, scope, store.Unit{
		Locks: locks,
		Writes: []store.Write{
			{
				Table:         tableExecutions,
				ID:            string(unit.ExecutionID),
				ExpectVersion: unit.ExpectedExecutionVersion,
				Values:        executionValues,
			},
			{
				Table:         tableActions,
				ID:            string(unit.ActionID),
				ExpectVersion: unit.ExpectedActionVersion,
				Values:        actionValues,
			},
		},
		Receipt: record,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	})
	if err != nil {
		return request.ActivationResult{}, err
	}
	if committed.Replayed {
		replayed, err := decodeResult[request.ActivationResult](committed.Receipt, result)
		if err != nil {
			return request.ActivationResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Resolve applies one complete request-resolution commit unit. It is
// receipt-first: an equal-content retry of a settled answer returns the original
// result and applies nothing, a changed content is refused, and only a miss
// applies the Kernel reduction the unit carries. First settlement additionally
// refuses a late answer through the transaction-clock deadline guard.
func (s *Store) Resolve(ctx context.Context, unit request.ResolveUnit) (request.ResolveResult, error) {
	if err := ctx.Err(); err != nil {
		return request.ResolveResult{}, err
	}
	scope, err := scopeFromOwner(unit.Owner)
	if err != nil {
		return request.ResolveResult{}, err
	}
	if _, err := id.ParseExecutionID(string(unit.ExecutionID)); err != nil {
		return request.ResolveResult{}, fault.Wrap(fault.InvalidInput, "resolve execution id is invalid", err)
	}
	if _, err := id.ParseActionID(string(unit.ActionID)); err != nil {
		return request.ResolveResult{}, fault.Wrap(fault.InvalidInput, "resolve action id is invalid", err)
	}
	if err := unit.ValidateReplay(); err != nil {
		return request.ResolveResult{}, err
	}
	result := request.ResolveResult{
		ExecutionVersion: unit.ExpectedExecutionVersion + 1,
		ActionVersion:    unit.ExpectedActionVersion + 1,
		Decision:         unit.Decision,
	}
	if unit.ApprovalDecision != nil {
		result.DecisionID = unit.ApprovalDecision.ID
	}
	record, err := resultReceipt(unit.Receipt, result)
	if err != nil {
		return request.ResolveResult{}, err
	}

	// A replay unit carries no reduction: it may only return an already settled
	// answer. Completion mode is a compare-and-set, so a miss is version_conflict
	// and a changed content is refused without inserting anything.
	if unit.Commit.ExecutionID == "" {
		if record == nil {
			return request.ResolveResult{}, fault.New(fault.InvalidInput, "resolve replay unit carries no receipt")
		}
		authority, err := s.authorityLocks(ctx, unit.Authority)
		if err != nil {
			return request.ResolveResult{}, err
		}
		committed, err := s.executor.Execute(ctx, scope, store.Unit{
			Locks:         authority,
			Receipt:       record,
			ReceiptMode:   store.ReceiptComplete,
			ReceiptExpect: &store.ReceiptExpect{ContentHash: unit.Receipt.ContentHash},
		})
		if err != nil {
			return request.ResolveResult{}, err
		}
		if !committed.Replayed {
			return request.ResolveResult{}, fault.New(fault.InternalFailure, "resolve replay did not find the settled receipt")
		}
		if err := s.confirmRespondent(ctx, unit); err != nil {
			return request.ResolveResult{}, err
		}
		replayed, err := decodeResult[request.ResolveResult](committed.Receipt, result)
		if err != nil {
			return request.ResolveResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}

	plan, err := planCommit(ctx, scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}, unit.Commit, nil, &store.DeadlineGuard{Column: "deadline"}, false)
	if err != nil {
		return request.ResolveResult{}, err
	}
	authority, err := s.authorityLocks(ctx, unit.Authority)
	if err != nil {
		return request.ResolveResult{}, err
	}
	plan.locks = append(plan.locks, authority...)

	// When a human role/<role> request action resolves as pass, atomically
	// persist the immutable approval decision record in the same commit unit.
	if unit.ApprovalDecision != nil {
		decision := *unit.ApprovalDecision
		threadID := string(decision.ThreadID)
		execRow, readErr := s.executor.Read(ctx, scope, tableExecutions, string(unit.ExecutionID))
		if readErr == nil {
			dbThreadID, taskErr := rowString(execRow.Values, "thread_id")
			if taskErr != nil {
				return request.ResolveResult{}, taskErr
			}
			if dbThreadID != "" {
				threadID = dbThreadID
			}
		} else if class, ok := fault.ClassOf(readErr); !ok || class != fault.NotFound {
			return request.ResolveResult{}, readErr
		}
		if threadID != "" {
			if _, existErr := s.executor.Read(ctx, scope, tableTasks, threadID); existErr == nil {
				// Lock tasks[threadID] explicitly so planLocks orders it (rank 6)
				// ahead of executions[execID] (rank 8), preventing a PostgreSQL
				// 40P01 lock-order deadlock against concurrent thread.cancel /
				// thread.ask / thread.restart when the approval_decisions_thread FK
				// acquires FOR KEY SHARE on tasks[threadID].
				plan.locks = append(plan.locks, store.Lock{
					Table: tableTasks,
					IDs:   []string{threadID},
				})
			} else if class, ok := fault.ClassOf(existErr); !ok || class != fault.NotFound {
				return request.ResolveResult{}, existErr
			}
		}
		encodedSubject, err := encodeJSON(decision.Subject)
		if err != nil {
			return request.ResolveResult{}, err
		}
		plan.writes = append(plan.writes, store.Write{
			Table:  tableApprovalDecisions,
			ID:     string(decision.ID),
			Insert: true,
			Values: map[string]any{
				"thread_id":      nullableText(threadID),
				"execution_id":   string(decision.ExecutionID),
				"action_id":      string(decision.ActionID),
				"assignment":     decision.Assignment.String(),
				"operation":      nullableText(decision.Operation),
				"resource_id":    nullableText(decision.ResourceID),
				"subject":        encodedSubject,
				"approver":       string(decision.Approver),
				"resolved_at":    decision.ResolvedAt,
				"expires_at":     decision.ExpiresAt,
				"revoked_at":     nil,
				"revoked_reason": nil,
				"version":        int64(1),
			},
		})
	}

	// When a request action on a task-associated execution resolves as revise,
	// atomically append the reviewer's feedback to the task's conversation
	// messages so the next execution receives it in /kodema/thread.json.
	if unit.Decision == request.DecisionRevise {
		execRow, readErr := s.executor.Read(ctx, scope, tableExecutions, string(unit.ExecutionID))
		if readErr == nil {
			threadID, taskErr := rowString(execRow.Values, "thread_id")
			if taskErr != nil {
				return request.ResolveResult{}, taskErr
			}
			if threadID != "" {
				if _, existErr := s.executor.Read(ctx, scope, tableTasks, threadID); existErr == nil {
					// Lock tasks[threadID] explicitly so planLocks orders it (rank 6)
					// ahead of executions[execID] (rank 8), preventing a PostgreSQL
					// 40P01 lock-order deadlock against concurrent thread.cancel /
					// thread.ask / thread.restart when the thread_messages FK acquires
					// FOR KEY SHARE on tasks[threadID].
					plan.locks = append(plan.locks, store.Lock{
						Table: tableTasks,
						IDs:   []string{threadID},
					})
					body := reviseFeedbackBody(unit.Note, unit.Response)
					plan.writes = append(plan.writes, store.Write{
						Table:  tableThreadMessages,
						ID:     reviseMessageID(unit.ExecutionID, unit.ActionID),
						Insert: true,
						Values: map[string]any{
							"thread_id": threadID,
							"author_id": string(unit.Actor),
							"at":        unit.At,
							"body":      body,
							"refs":      nil,
						},
					})
				} else if class, ok := fault.ClassOf(existErr); !ok || class != fault.NotFound {
					return request.ResolveResult{}, existErr
				}
			}
		} else if class, ok := fault.ClassOf(readErr); !ok || class != fault.NotFound {
			return request.ResolveResult{}, readErr
		}
	}

	var producer bool
	var review *snapshotdoc.ReviewGuard
	var row store.Row
	if unit.Decision == request.DecisionPass {
		row, err = s.executor.Read(ctx, scope, tableExecutions, string(unit.ExecutionID))
		if err != nil {
			return request.ResolveResult{}, err
		}
		_, producer, err = codingAction(row, unit.Commit)
		if err != nil {
			return request.ResolveResult{}, err
		}
		if !producer {
			review, err = snapshotdoc.ReviewLock(ctx, s.executor, s.scanner, scope, row, unit.ActionID, false)
			if err != nil {
				return request.ResolveResult{}, s.reviewConflict(ctx, scope, row, nil, err)
			}
			if review != nil {
				plan.locks = append(plan.locks, review.Lock)
			}
		}
	}
	if !producer && unit.Commit.NextExecutionState.Terminal() {
		if err := s.planClearWriterIfMatching(ctx, scope, unit.ExecutionID, &plan); err != nil {
			return request.ResolveResult{}, err
		}
	}

	tx := store.Unit{
		Locks:   plan.locks,
		Writes:  plan.writes,
		Receipt: record,
		Audit:   append([]event.Audit(nil), unit.Audit...),
		Events:  append([]event.Envelope(nil), unit.Events...),
	}
	var committed store.UnitResult
	if producer || review != nil {
		if producer {
			committed, err = s.resolveProducer(ctx, row, unit, tx)
		} else {
			committed, err = s.resolveReview(ctx, row, unit, tx, *review)
		}
		if err != nil && ctx.Err() == nil {
			// A competing resolution can win before or during observation.
			// Only a durable answer permits falling back to receipt-only mode.
			action, readErr := s.executor.Read(ctx, scope, tableActions, string(unit.ActionID))
			if readErr == nil && action.Values["request_decision"] != nil {
				unit.Commit = flow.Commit{}
				unit.ApprovalDecision = nil
				return s.Resolve(ctx, unit)
			}
		}
	} else {
		committed, err = s.executor.Execute(ctx, scope, tx)
	}
	if err != nil {
		return request.ResolveResult{}, err
	}
	if committed.Replayed {
		if err := s.confirmRespondent(ctx, unit); err != nil {
			return request.ResolveResult{}, err
		}
		replayed, err := decodeResult[request.ResolveResult](committed.Receipt, result)
		if err != nil {
			return request.ResolveResult{}, err
		}
		replayed.Replayed = true
		return replayed, nil
	}
	return result, nil
}

// Receipt lookup precedes business locks. Revalidate the authenticated
// service before returning protected results, even on a concurrent hit.
func (s *Store) confirmRespondent(ctx context.Context, r request.ResolveUnit) error {
	if r.Respondent.Kind != identity.KindService {
		return nil
	}
	if r.Respondent.ID != r.Actor || r.Respondent.Version == 0 || !r.Respondent.Enabled ||
		r.Assignment.Kind != request.AssignmentService || string(r.Assignment.ServiceID) != string(r.Actor) {
		return fault.New(fault.Forbidden, "service respondent required")
	}
	_, err := s.executor.Execute(ctx, r.Owner, store.Unit{Locks: []store.Lock{{Table: "services", IDs: []string{string(r.Actor)},
		TenantWide: r.Respondent.Scope.TenantScoped(), ExpectVersion: r.Respondent.Version, Expect: map[string]any{"state": "enabled"},
		Deadline: &store.DeadlineGuard{Column: "token_expires_at"}}}})
	return err
}

// reviseMessageID derives a deterministic, bounded thread_messages row identity
// for the reviewer feedback appended when a request action resolves as revise.
func reviseMessageID(executionID id.ExecutionID, actionID id.ActionID) string {
	sum := sha256.Sum256([]byte("task-message:revise:" + string(executionID) + ":" + string(actionID)))
	return "msg-rev-" + hex.EncodeToString(sum[:16])
}

// reviseFeedbackBody extracts the human-readable revision feedback from a
// revise resolution's note or declared response outputs.
func reviseFeedbackBody(note string, response engine.Outputs) string {
	if trimmed := strings.TrimSpace(note); trimmed != "" {
		return trimmed
	}
	for _, key := range []id.OutputKey{"feedback", "reason", "comment"} {
		if value := strings.TrimSpace(response[key]); value != "" {
			return value
		}
	}
	if len(response) > 0 {
		keys := make([]string, 0, len(response))
		for key := range response {
			keys = append(keys, string(key))
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, key := range keys {
			if value := strings.TrimSpace(response[id.OutputKey(key)]); value != "" {
				parts = append(parts, key+": "+value)
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, "\n")
		}
	}
	return "Revision requested"
}
