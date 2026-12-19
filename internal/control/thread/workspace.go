package thread

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// CodingAdmission is optional during rollout. Never substitute legacy
// admission when the workspace observer or an established binding is missing.
type CodingAdmission struct {
	RepairGit observation.RepairReader
	Repairs   RepairStore
	Reader    selection.Reader
	Fences    CodingFenceReader
	Workspace WorkspaceResolver
}

type CodingFenceReader interface {
	ReadCodingFence(context.Context, tenancy.Scope, id.ThreadID) (store.CodingFence, error)
}

// WorkspaceRequest is one authorized selection. Only a fresh Build has
// Selected, and only a first Build can have no Bound. Actor is the admitted
// starter or asker, with the authenticated credential version/expiry intact.
// Only thread.reply uses the re-read bound initiator as Actor, separately
// carrying its authenticated Respondent. Source is never a wire option.
type WorkspaceRequest struct {
	Operation     authorize.OperationName
	Actor         authorize.Principal
	Respondent    *authorize.Principal
	Thread        Thread
	Bound         *store.CodingFence
	Selected      *selection.Result
	Definition    pipeline.Definition
	Policy        pipeline.CodingPolicy
	Intent        string
	FenceReceives bool
}

// AdmissionGuard contributes already observed facts to the complete store
// transaction. It performs no I/O, and is never durable or client supplied.
type AdmissionGuard func(*store.Unit) error

type Workspace struct {
	Fence          store.CodingFence
	ExpectedBase   string
	Feedback       []api.RevisionFeedback
	GuardAuthority AdmissionGuard
}

type WorkspaceOutcome uint8

const (
	WorkspaceUncertain WorkspaceOutcome = iota
	WorkspaceCommitted
	WorkspaceRolledBack
)

// WithWorkspace must authorize and retain the checkout, verify a writer's
// live tip and hold any receive exclusion through exactly one synchronous
// decision. A panic, unknown status or uncertain commit must preserve the
// hold for reconciliation. All external observation precedes the SQL unit.
type WorkspaceResolver interface {
	WithWorkspace(context.Context, WorkspaceRequest, func(Workspace) (WorkspaceOutcome, error)) error
}

// CodingPin detaches the public projection from the relational binding.
func (t Thread) CodingPin() *api.CodingPin {
	p := t.Pin
	if p.BaseCommit == "" {
		return nil
	}
	rev := api.CodingRevision{
		RepositoryBindingVersion: p.RepositoryBindingVersion, TargetRef: p.TargetRef,
		BaseCommit: p.BaseCommit, WorkRevision: p.WorkRevision, CheckoutCommit: p.CheckoutCommit(),
		WorkRefUnborn: p.WorkRefUnborn, WorkOrigin: p.WorkOrigin,
		WorkExecutionID: p.WorkExecutionID, WorkActionName: p.WorkActionName,
	}
	if p.WorkActor != nil {
		actor := api.Actor(*p.WorkActor)
		rev.WorkActor = &actor
	}
	if p.WorkAt != nil {
		at := *p.WorkAt
		rev.WorkAt = &at
	}
	return &api.CodingPin{
		CodingRevision: rev, RepositoryResourceID: p.RepositoryResourceID, Repository: p.Repository,
		WorkRef: p.WorkRef, WorkCommit: p.WorkCommit, SummaryRef: p.SummaryRef,
		PlanRef: p.PlanRef, PlanRevision: p.PlanRevision,
	}
}

// Plan selection can change while a question is outstanding. The work tuple,
// including a rotation to an unborn ref at the same revision, cannot.
func sameWork(a, b *api.CodingPin) bool {
	if a == nil || b == nil || a.Validate() != nil || b.Validate() != nil {
		return false
	}
	return a.RepositoryResourceID == b.RepositoryResourceID && a.RepositoryBindingVersion == b.RepositoryBindingVersion &&
		a.Repository == b.Repository && a.TargetRef == b.TargetRef && a.BaseCommit == b.BaseCommit &&
		a.WorkRef == b.WorkRef && a.WorkRefUnborn == b.WorkRefUnborn && a.WorkCommit == b.WorkCommit &&
		a.WorkRevision == b.WorkRevision
}

func conflict(reason, message string) *api.Error {
	return &api.Error{Code: api.CodeVersionConflict, Message: message, Details: &api.ContinuityErrorDetails{Reason: reason}}
}

func (s *Service) askWorkspace(ctx context.Context, current Thread, actor authorize.Principal, prior ExecutionView, unit AskUnit) (AskResult, error) {
	run := runPlan{operation: "thread.ask", authenticated: actor, current: current, prior: prior, expected: unit.ExpectedLifecycleVersion,
		pipelineID: unit.Selection.PipelineID, inputs: unit.Selection.Inputs}
	if prior.Selection != nil {
		run.resume(unit.Selection)
	}
	req, locks, err := run.resolveWorkspace(ctx, s)
	if err != nil {
		return AskResult{}, err
	}
	unit.DefinitionVersion = req.Definition.Version
	unit.Selection.Hash = sha256.Sum256(req.Definition.YAML)
	if req.Intent != "" {
		// The producer may have published since admission. Bind the current
		// committed expectation, not the older checkout in its WorkOrder.
		unit.Selection.Pin = current.CodingPin()
	}
	return decideWorkspace(ctx, s.coding.Workspace, req, func(w Workspace) (AskResult, WorkspaceOutcome, error) {
		guard, err := req.checkWorkspace(s, w, locks)
		if err != nil {
			return AskResult{}, WorkspaceRolledBack, err
		}
		unit.Guard = guard
		result, err := s.asks.Ask(ctx, unit)
		return result, commitOutcome(err), err
	})
}

func (r *runPlan) resolveWorkspace(ctx context.Context, s *Service) (WorkspaceRequest, []store.Lock, error) {
	t := r.current
	req := WorkspaceRequest{Operation: r.operation, Actor: r.authenticated, Thread: t, Intent: r.options.Intent}
	if r.operation == "thread.reply" {
		req.Actor, req.Respondent = r.actor, &r.authenticated
	} else if r.operation != "thread.ask" {
		// Script resolution and workspace selection use the same scoped
		// roles. Retain the authenticated credential version and expiry.
		req.Actor.Roles = r.actor.Roles
		r.actor = req.Actor
	}
	if s.coding == nil || s.coding.Workspace == nil || s.coding.Reader == nil || s.coding.Fences == nil {
		return req, nil, fault.New(fault.UnsupportedCapability, "coding workspace admission is not enabled")
	}
	if r.operation != "thread.create_and_start" && (r.expected != t.LifecycleVersion || r.expected >= api.MaxSafeRevision || t.PurgedAt != nil) {
		return req, nil, conflict("lifecycle_changed", "thread lifecycle changed")
	}
	if req.Intent == api.IntentBuild && r.binding == nil && r.options.Instruction == "" &&
		(strings.TrimSpace(t.Description) == "" || !validHandoffText(t.Description)) {
		return req, nil, fault.New(fault.InvalidInput, "Build requires an instruction or a nonblank description")
	}
	if t.TopicKind != "" || t.TopicKey != "" || t.BaseCommit == "" && (t.RepositoryResourceID != "" || t.WorkRef != "" || t.SummaryRef != "") {
		return req, nil, conflict("binding_changed", "preserve the legacy or topic work and start a new thread with explicit context")
	}
	if r.options.ExpectedWorkCommit != nil && *r.options.ExpectedWorkCommit != t.WorkCommit ||
		r.options.ExpectedWorkRevision != nil && *r.options.ExpectedWorkRevision != t.WorkRevision {
		err := conflict("stale_candidate", "work candidate changed")
		err.Details.RecordedWorkCommit, err.Details.WorkRevision = &t.WorkCommit, &t.WorkRevision
		return req, nil, err
	}
	if t.BaseCommit != "" {
		fence, err := s.coding.Fences.ReadCodingFence(ctx, t.Scope, t.ID)
		if err != nil {
			return req, nil, err
		}
		if fence.ThreadID != t.ID || !reflect.DeepEqual(t.Pin, fence.Pin) || fence.ValidateBinding() != nil {
			return req, nil, conflict("binding_changed", "workspace binding changed")
		}
		req.Bound = &fence
	} else if req.Intent != api.IntentBuild || r.binding != nil {
		return req, nil, fault.New(fault.InvalidInput, "a bound coding workspace is required")
	}
	if r.binding != nil && r.binding.Intent != "" {
		if !r.binding.hasStarter() || r.binding.Pin == nil || r.binding.Pin.Validate() != nil || r.binding.CompletesThread == nil ||
			(r.operation == "thread.reply" && !sameWork(r.binding.Pin, t.CodingPin())) {
			return req, nil, conflict("binding_changed", "interrupted work changed")
		}
	}
	var locks []store.Lock
	if req.Intent == api.IntentBuild && r.binding == nil {
		selected, err := (selection.Resolver{Reader: s.coding.Reader}).Resolve(ctx, req.Actor, t.Scope, selection.Request{
			PipelineID: string(r.pipelineID), Inputs: r.inputs, CompletesThread: r.completes,
			AgentServiceID: r.options.AgentServiceID, RepositoryResourceID: r.options.RepositoryResourceID,
			TargetRef: r.options.TargetRef, Bound: req.Bound,
		})
		if err != nil {
			return req, nil, err
		}
		if err := s.confirm(ctx, selected.Authority); err != nil {
			return req, nil, err
		}
		req.Selected, req.Definition, req.Policy = &selected, selected.Definition, selected.Policy
		r.inputs = selected.Inputs
	} else {
		// A continuation or explicit stage does not run the fresh Build
		// selector. Pin its starter's effective roles just as selection does.
		if r.operation != "thread.ask" {
			requires, err := registryRequires("thread.start")
			if err != nil {
				return req, nil, err
			}
			if !r.operator {
				requires = UnconditionalStartRequires(requires)
			}
			read := newAuthorityRead("thread.start", requires, authorize.CheckMembership, t.Scope, req.Actor.ID, "", 0)
			locks, err = s.coding.Reader.CodingAuthority(ctx, req.Actor, []authorize.AuthorityRead{read})
			if err != nil {
				return req, nil, err
			}
		}
		def, err := s.coding.Reader.ReadCodingDefinition(ctx, t.Scope, r.pipelineID)
		if err != nil {
			return req, nil, err
		}
		hash := sha256.Sum256(def.YAML)
		if def.ID != r.pipelineID || def.Version == 0 || len(def.YAML) == 0 || r.binding != nil && hash != r.binding.Hash {
			return req, nil, conflict("selection_changed", "interrupted pipeline definition changed")
		}
		req.Definition = def
		req.Policy, err = pipeline.InspectCoding(def.YAML)
		if err != nil {
			return req, nil, err
		}
		locks = append(locks, store.Lock{Table: "pipelines", IDs: []string{string(def.ID)}, ExpectVersion: def.Version,
			Expect: map[string]any{"yaml_sha256": hash[:]}})
		if r.binding != nil && r.binding.AgentServiceID != req.Policy.ProducerServiceID {
			return req, nil, conflict("selection_changed", "interrupted producer changed")
		}
		if agent := req.Policy.ProducerServiceID; agent != "" {
			svc, lock, err := s.coding.Reader.ReadCodingService(ctx, service.ServiceReadRequest{Scope: t.Scope, ServiceID: service.ServiceID(agent)})
			if err != nil {
				return req, nil, err
			}
			if string(svc.ID) != agent || svc.Scope != t.Scope || !svc.Active() || !svc.HasCapability(service.CapabilityAgent) {
				return req, nil, fault.New(fault.Forbidden, "interrupted producer is unavailable")
			}
			locks = append(locks, lock)
		}
	}
	if t.State == StateDone && req.Definition.ID == t.SelectedPipeline {
		return req, nil, conflict("lifecycle_changed", "completed stage requires another pipeline")
	}
	completes := req.Policy.CompletesThread
	if r.completes != nil {
		completes = *r.completes
	}
	if req.Intent == "" {
		if req.Policy.Coding || req.Policy.WritesWorkRef || completes {
			return req, nil, fault.New(fault.InvalidInput, "generic stage must be a non-completing reader")
		}
	} else if err := req.Policy.ValidateIntent(req.Intent, completes); err != nil {
		return req, nil, err
	}
	if req.Policy.WritesWorkRef && r.operation == "thread.start" && t.WriterExecutionID != "" &&
		(t.WriterExecutionID != r.prior.ID || !r.prior.State.Terminal()) {
		err := conflict("writer_active", "a writer is already active")
		err.Details.WriterExecutionID = string(t.WriterExecutionID)
		return req, nil, err
	}
	req.FenceReceives = req.Policy.WritesWorkRef || r.operation == "thread.ask" || r.operation == "thread.restart"
	return req, locks, nil
}

func (req WorkspaceRequest) checkWorkspace(s *Service, w Workspace, locks []store.Lock) (AdmissionGuard, error) {
	t := req.Thread
	f := w.Fence
	if f.ThreadID != t.ID || !f.Pin.ValidFor(string(t.ID)) || w.GuardAuthority == nil ||
		f.Pin.PlanRevision != t.PlanRevision || f.Pin.PlanRef != t.PlanRef {
		return nil, conflict("stale_observation", "workspace observation does not match the thread")
	}
	if req.Bound != nil {
		if !reflect.DeepEqual(f.Pin, req.Bound.Pin) || f.ValidateBinding() != nil {
			return nil, conflict("binding_changed", "workspace changed during observation")
		}
	} else if sel := req.Selected; sel == nil || f.Pin.TargetRef != sel.TargetRef ||
		f.Pin.RepositoryResourceID != sel.RepositoryResourceID || f.Pin.Repository != sel.Repository ||
		!reflect.DeepEqual(f.Binding, sel.Binding) {
		return nil, conflict("binding_changed", "workspace does not match the selected repository")
	}
	return func(u *store.Unit) error {
		if req.Selected != nil {
			if err := req.Selected.Guard(u); err != nil {
				return err
			}
		}
		u.Locks = append(u.Locks, locks...)
		if err := w.GuardAuthority(u); err != nil {
			return err
		}
		if req.Operation != "thread.create_and_start" {
			expect := map[string]any{"content_version": int64(t.ContentVersion), "current_execution_id": nil, "writer_execution_id": nil}
			if t.CurrentExecution != "" {
				expect["current_execution_id"] = string(t.CurrentExecution)
			}
			if t.WriterExecutionID != "" {
				expect["writer_execution_id"] = string(t.WriterExecutionID)
			}
			u.Locks = append(u.Locks, store.Lock{Table: "threads", IDs: []string{string(t.ID)}, Expect: expect})
		}
		if req.Bound == nil {
			if err := f.Bind(u); err != nil {
				return err
			}
			return req.recordBinding(s, u, f)
		}
		return f.Guard(u)
	}, nil
}

// The first admission owns the lifecycle increment. Binding adds a fact at
// that same version, ordered by the project cursor, never another increment.
func (req WorkspaceRequest) recordBinding(s *Service, u *store.Unit, f store.CodingFence) error {
	if u.Receipt == nil || u.Receipt.ExecutionID == "" {
		return fault.New(fault.InternalFailure, "binding requires an execution receipt")
	}
	version := req.Thread.LifecycleVersion + 1
	if req.Operation == "thread.create_and_start" {
		version = 2
	}
	at := u.Receipt.At.UTC()
	change := api.RevisionChange{Kind: "bound", ThreadID: string(f.ThreadID), At: at, LifecycleVersion: version,
		Actor: api.Actor{ID: string(req.Actor.ID), Kind: string(req.Actor.Kind)}, Pin: *Thread{Pin: f.Pin}.CodingPin()}
	if err := change.Validate(); err != nil {
		return fault.Wrap(fault.InternalFailure, "invalid binding event", err)
	}
	bound, err := s.newEvent(event.TypeThreadWorkspaceBound, req.Actor.ID, at, req.Thread.Scope, change.ThreadID, version)
	if err != nil {
		return err
	}
	bound.Data, err = json.Marshal(change)
	if err != nil {
		return err
	}
	auditID, err := s.ids.NewEventID()
	if err != nil {
		return err
	}
	detail, err := json.Marshal(struct {
		api.RevisionChange
		Operation   string         `json:"operation"`
		ExecutionID id.ExecutionID `json:"execution_id"`
	}{change, string(req.Operation), u.Receipt.ExecutionID})
	if err != nil {
		return err
	}
	u.Audit = append(u.Audit, event.Audit{ID: auditID, Scope: req.Thread.Scope, Actor: req.Actor.ID,
		At: at, Operation: string(bound.Type), Detail: string(detail)})
	u.Events = append(u.Events, bound)
	return nil
}

// A provider cannot manufacture a successful result, swallow a failed
// decision or repeat the commit. Close the callback even on provider error.
func decideWorkspace[R any](ctx context.Context, resolver WorkspaceResolver, req WorkspaceRequest, decide func(Workspace) (R, WorkspaceOutcome, error)) (R, error) {
	var mu sync.Mutex
	var result, zero R
	var called, closed bool
	var decisionErr error
	var outcome WorkspaceOutcome
	err := resolver.WithWorkspace(ctx, req, func(w Workspace) (WorkspaceOutcome, error) {
		mu.Lock()
		defer mu.Unlock()
		if closed || called {
			return WorkspaceUncertain, fault.New(fault.InternalFailure, "repeated workspace decision")
		}
		called = true
		result, outcome, decisionErr = decide(w)
		return outcome, decisionErr
	})
	mu.Lock()
	defer mu.Unlock()
	closed = true
	if err != nil {
		return zero, err
	}
	if decisionErr != nil {
		return zero, decisionErr
	}
	if !called || outcome != WorkspaceCommitted {
		return zero, fault.New(fault.InternalFailure, "workspace decision did not commit")
	}
	return result, nil
}

// Only an explicit refusal proves rollback once the commit port was called.
// Timeouts, unknown errors, connection loss and internal failures are ambiguous.
func commitOutcome(err error) WorkspaceOutcome {
	if err == nil {
		return WorkspaceCommitted
	}
	switch class, _ := fault.ClassOf(err); class {
	case fault.InvalidInput, fault.Forbidden, fault.Unauthenticated, fault.NotFound, fault.VersionConflict, fault.ChangedIdempotencyContent:
		return WorkspaceRolledBack
	case fault.DeadlineExpired:
		if errors.Is(err, store.ErrDeadlineGuardExpired) {
			return WorkspaceRolledBack
		}
	}
	return WorkspaceUncertain
}
