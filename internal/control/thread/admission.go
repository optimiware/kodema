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
	"github.com/optimiware/kodema/internal/control/identity"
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

type EvidenceReader interface {
	Evidence(ctx context.Context, current Thread, feedbackOnly bool) (Evidence, error)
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
type commandReceipts interface {
	ReadThreadReceipt(context.Context, receipt.Key, receipt.Content, identity.PrincipalKind) ([]byte, error)
}

func recoverCommand[R any](ctx context.Context, s *Service, scope tenancy.Scope, actor authorize.Principal, operation authorize.OperationName, key string, content receipt.Content) (R, bool, error) {
	var result R
	reader, ok := s.reader.(commandReceipts)
	if !ok {
		return result, false, nil
	}
	data, err := reader.ReadThreadReceipt(ctx, receipt.Key{Operation: string(operation), TenantID: scope.TenantID,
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

// Only call after fingerprinting the submitted spelling. Opaque question
// pointers are not interpreted, fetched or promoted into caller inputs.
func normalizedRefs(refs []string) []string {
	out := slices.Clone(refs)
	for i, ref := range out {
		if key, _, ok := api.ParseKVRef(ref); ok && ref == strings.TrimSpace(ref) {
			out[i] = key
		}
	}
	return out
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
		References: normalizedRefs(r.options.References), Instruction: r.options.Instruction,
		HandoffAnswer: r.answer, LegacyExplicit: r.options.Instruction != "", Coding: coding,
	}
	if r.operation == "thread.create_and_start" {
		task.Metadata = cloneBytes(r.metadata)
	}
	if coding == nil {
		// Only legacy snapshots consult aliases. Coding gets every pin
		// from its authorized observation and instruction from the compiler.
		task.RepositoryResourceID = firstNonEmpty(t.RepositoryResourceID, t.Metadata["repository_resource_id"], r.inputs["repository_resource_id"])
		task.WorkRef = firstNonEmpty(t.WorkRef, r.inputs["work_ref"], t.Metadata["work_ref"])
		task.WorkCommit = firstNonEmpty(r.inputs["work_commit"], t.Metadata["work_commit"])
		task.PlanRef, task.PlanRevision = t.PlanRef, t.PlanRevision
		task.Instruction = firstNonEmpty(r.options.Instruction, r.answer, r.inputs["instruction"], t.Description)
	}
	if coding == nil && r.operator {
		// Even an empty prior brief is part of the exact retry. A content
		// edit cannot supply a new instruction under the operator grant.
		task.Instruction = r.prior.Instruction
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
		Scope: r.current.Scope, Actor: r.actor, Definition: def, Inputs: cloneInputs(r.inputs),
		Thread: r.threadContext(coding), CompletesThread: cloneOptionalBool(r.completes), DefaultTimeout: s.defaultTimeout,
	}
	if r.binding != nil {
		req.ExpectedYAML = &r.binding.Hash
	}
	result, err := s.admission.Admit(ctx, req)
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
	if r.options.Intent == "" {
		if r.options.ExpectedWorkCommit != nil || r.options.ExpectedWorkRevision != nil {
			return zero, fault.New(fault.InvalidInput, "candidate guards require coding intent or a coding continuation")
		}
		if r.binding != nil && (r.binding.Pin != nil || len(r.binding.InputBindings) != 0 || r.binding.AgentServiceID != "") {
			return zero, fault.New(fault.InvalidInput, "incomplete coding continuation")
		}
		if r.current.BaseCommit == "" {
			// Older versions may still replay at a legacy receipt-first port.
			// A future version must never prepare against an unbound thread
			// and then succeed after a concurrent first binding.
			if r.operation != "thread.create_and_start" && r.expected > r.current.LifecycleVersion {
				return zero, fault.New(fault.VersionConflict, "thread lifecycle changed")
			}
			result, err := r.admit(ctx, s, pipeline.Definition{ID: r.pipelineID}, nil)
			if err != nil {
				return zero, err
			}
			return commit(result, nil, nil)
		}
	}
	req, locks, err := r.resolveWorkspace(ctx, s)
	if err != nil {
		return zero, err
	}
	if r.prior.ID != "" {
		locks = append(locks, store.Lock{Table: "executions", IDs: []string{string(r.prior.ID)}, ExpectVersion: r.prior.Version})
	}
	return decideWorkspace(ctx, s.coding.Workspace, req, func(w Workspace) (R, WorkspaceOutcome, error) {
		guard, err := req.checkWorkspace(s, w, locks)
		if err != nil {
			return zero, WorkspaceRolledBack, err
		}
		var coding *pipeline.ResolvedCodingContext
		if req.Intent != "" {
			coding = &pipeline.ResolvedCodingContext{Intent: req.Intent, Pin: *Thread{Pin: w.Fence.Pin}.CodingPin(),
				ExpectedBase: w.ExpectedBase}
			if req.Intent == api.IntentBuild && w.Fence.Pin.WorkRevision > 0 {
				reader, ok := s.reader.(EvidenceReader)
				if !ok {
					return zero, WorkspaceRolledBack, fault.New(fault.DependencyUnavailable, "coding feedback unavailable")
				}
				evidence, err := reader.Evidence(ctx, req.Thread, true)
				if err != nil {
					return zero, WorkspaceRolledBack, err
				}
				coding.Feedback = evidence.Feedback
			}
		}
		admitted, err := r.admit(ctx, s, req.Definition, coding)
		if err != nil {
			return zero, WorkspaceRolledBack, err
		}
		var authority []authorize.AuthorityRead
		if req.Selected != nil {
			authority = req.Selected.Authority
		}
		result, err := commit(admitted, guard, authority)
		return result, commitOutcome(err), err
	})
}
