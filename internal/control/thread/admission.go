package thread

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type Evidence struct {
	Checks    []api.CandidateCheck
	Revisions []api.RevisionChange
	Feedback  []api.RevisionFeedback
}

// runPlan is local to one command. An explicit Build has no binding, even if
// its pipeline ID happens to equal the interrupted one.
type runPlan struct {
	operation     authorize.OperationName
	actor         authorize.Principal
	authenticated authorize.Principal
	current       Thread
	expected      uint64
	pipelineID    pipeline.PipelineID
	inputs        map[id.InputKey]string
	completes     *bool
	options       api.ThreadRunOptions
	prior         ExecutionView
	binding       *Continuation
	conversation  []byte
	metadata      []byte
	answer        string
	operator      bool
}

func validateRun(options api.ThreadRunOptions, pipelineID pipeline.PipelineID, inputs map[id.InputKey]string, completes *bool) error {
	if !options.HasRunOptions() {
		return nil
	}
	wire := api.ThreadStartRequest{ThreadRunOptions: options, PipelineID: string(pipelineID), CompletesThread: completes}
	if inputs != nil {
		wire.Inputs = make(map[string]string, len(inputs))
		for k, v := range inputs {
			wire.Inputs[string(k)] = v
		}
	}
	if err := wire.Validate(); err != nil {
		return fault.Wrap(fault.InvalidInput, "invalid run options", err)
	}
	return nil
}

func validHandoffText(text string) bool {
	return len(text) <= api.ThreadMaxBodyBytes && utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

// A direct service caller also needs CMD-01 before reading a potentially
// changed execution, pipeline, default or workspace. The store reader checks
// result visibility, not first-use conditions like the failed-current gate.
func recoverCommand[R any](ctx context.Context, s *Service, scope tenancy.Scope, actor authorize.Principal, operation authorize.OperationName, key string, content receipt.Content) (R, bool, error) {
	var result R
	data, err := s.config.Reader.ReadThreadReceipt(ctx, receipt.Key{Operation: string(operation), TenantID: scope.TenantID,
		ProjectID: scope.ProjectID, PrincipalID: actor.ID, CallerKey: key}, content, actor.Kind)
	if err != nil || data == nil {
		return result, false, err
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return result, false, fault.Wrap(fault.InternalFailure, "invalid committed thread result", err)
	}
	return result, true, nil
}

// An identical invocation may commit after the initial miss, even before
// this caller reaches the store (for example, during Git observation).
// Resolve that race only after the observer has handled its own outcome.
// Recheck visibility also when receipt-first SQL returned a winner without
// evaluating this invocation's admission locks.
func recoverWinner[R any](ctx context.Context, s *Service, scope tenancy.Scope, actor authorize.Principal, operation authorize.OperationName, key string, content receipt.Content, result *R, replayed *bool, failure *error) {
	if *failure == nil && !*replayed {
		return
	}
	winner, hit, err := recoverCommand[R](ctx, s, scope, actor, operation, key, content)
	if err != nil || hit {
		*result, *failure = winner, err
		*replayed = hit
	}
}

func (r *runPlan) resume(binding *Continuation) {
	r.binding = binding
	r.pipelineID, r.inputs, r.completes = binding.PipelineID, binding.Inputs, binding.CompletesThread
	r.options.Intent = binding.Intent
	if r.options.Instruction == "" {
		r.options.Instruction = binding.Instruction
	}
	if r.options.References == nil {
		r.options.References = binding.References
	}
	if r.operation != "thread.reply" {
		r.answer = r.prior.HandoffAnswer
	}
}

func (r runPlan) threadContext(coding *pipeline.ResolvedCodingContext) pipeline.ThreadContext {
	t := r.current
	task := pipeline.ThreadContext{
		ThreadID: t.ID, ParentID: t.ParentID, Title: t.Title, Description: t.Description,
		Conversation: r.conversation, Metadata: marshalMetadata(t.Metadata),
		References: slices.Clone(r.options.References), Instruction: r.options.Instruction,
		HandoffAnswer: r.answer, Coding: coding,
		RepositoryResourceID: t.RepositoryResourceID, WorkRef: t.WorkRef,
		PlanRef: t.PlanRef, PlanRevision: t.PlanRevision,
	}
	if r.operation == "thread.create_and_start" {
		task.Metadata = slices.Clone(r.metadata)
	}
	if coding == nil && r.operator {
		// Even an empty prior brief is part of the exact retry. A content
		// edit cannot supply a new instruction under the operator grant.
		task.RetryBrief = &r.prior.Instruction
	}
	if coding != nil && coding.Intent == api.IntentBuild && r.binding != nil && r.operation != "thread.reply" &&
		r.options.Instruction == "" && r.answer == "" {
		// For an interrupted Build using description fallback, freeze the
		// original brief without promoting it to explicit intent. A later
		// assigned answer still takes priority over the description.
		task.Description = r.prior.Instruction
	}
	return task
}

func (r runPlan) admit(ctx context.Context, s *Service, def pipeline.Definition, coding *pipeline.ResolvedCodingContext) (pipeline.AdmissionResult, error) {
	req := pipeline.AdmitRequest{
		Scope: r.current.Scope, Actor: r.actor, Definition: def, Inputs: maps.Clone(r.inputs),
		Thread: r.threadContext(coding), CompletesThread: cloneOptionalBool(r.completes), DefaultTimeout: s.config.DefaultTimeout,
	}
	if r.binding != nil {
		req.ExpectedYAML = &r.binding.Hash
	}
	result, err := s.config.Admission.Admit(ctx, req)
	if err != nil {
		if be, ok := errors.AsType[*pipeline.BindingError](err); ok {
			return result, &api.Error{Code: api.CodeInvalidInput, Message: "invalid bound pipeline input",
				Details: &api.ContinuityErrorDetails{Reason: be.Reason, Field: string(be.Field)}}
		}
		return result, err
	}
	if r.binding != nil && !maps.Equal(r.binding.InputBindings, result.Snapshot.InputBindings) {
		return result, conflict("selection_changed", "admitted input provenance changed")
	}
	return result, nil
}

// One preparation and commit, shared by create-and-start, start, restart
// and assigned reply. No live inputs are resolved on the receipt path.
func withAdmission[R any](ctx context.Context, s *Service, r runPlan, commit func(pipeline.AdmissionResult, AdmissionGuard, []authorize.AuthorityRead) (R, error)) (R, error) {
	var zero R
	// Workspace selection contributes observations and transaction guards;
	// it never substitutes its own pipeline admission or commit.
	finish := func(def pipeline.Definition, coding *pipeline.ResolvedCodingContext, guard AdmissionGuard, authority []authorize.AuthorityRead) (R, observation.Outcome, error) {
		admitted, err := r.admit(ctx, s, def, coding)
		if err != nil {
			return zero, observation.RolledBack, err
		}
		result, err := commit(admitted, guard, authority)
		return result, observation.AfterCommit(err), err
	}
	if r.options.Intent == "" {
		if r.options.ExpectedWorkCommit != nil || r.options.ExpectedWorkRevision != nil {
			return zero, fault.New(fault.InvalidInput, "candidate guards require coding intent or a coding continuation")
		}
		if r.binding != nil && (r.binding.Pin != nil || len(r.binding.InputBindings) != 0 || r.binding.AgentServiceID != "") {
			return zero, fault.New(fault.InvalidInput, "incomplete coding continuation")
		}
		if r.current.BaseCommit == "" {
			// A future version must never prepare against an unbound thread
			// and then succeed after a concurrent first binding.
			if r.operation != "thread.create_and_start" && r.expected > r.current.LifecycleVersion {
				return zero, fault.New(fault.VersionConflict, "thread lifecycle changed")
			}
			result, _, err := finish(pipeline.Definition{ID: r.pipelineID}, nil, nil, nil)
			return result, err
		}
	}
	req, err := r.resolveWorkspace(ctx, s)
	if err != nil {
		return zero, err
	}
	if r.prior.ID != "" {
		req.locks = append(req.locks, store.Lock{Table: "executions", IDs: []string{string(r.prior.ID)}, ExpectVersion: r.prior.Version})
	}
	return observeWorkspace(ctx, req, s.config.Coding.Workspace, func(w observation.GitObservation) (R, observation.Outcome, error) {
		var coding *pipeline.ResolvedCodingContext
		if req.Intent != "" {
			coding = &pipeline.ResolvedCodingContext{Intent: req.Intent, Pin: *w.Fence.Pin.CodingPin()}
			if req.Policy.NeedsExpectedBase {
				coding.ExpectedBase = w.TargetTip
			}
			if req.Intent == api.IntentBuild && w.Fence.Pin.WorkRevision > 0 {
				evidence, err := s.config.Reader.Evidence(ctx, req.Thread, true)
				if err != nil {
					return zero, observation.RolledBack, err
				}
				coding.Feedback = evidence.Feedback
			}
		}
		return finish(req.Definition, coding, req.guard(s, w), req.Authority)
	})
}
