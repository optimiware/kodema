package thread

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// CodingAdmission supplies the additional dependencies of a bound run.
type CodingAdmission struct {
	RepairGit observation.RepairReader
	Repairs   RepairStore
	Reader    selection.Reader
	Fences    CodingFenceReader
	Workspace observation.Reader
}

type CodingFenceReader interface {
	ReadCodingFence(context.Context, tenancy.Scope, id.ThreadID) (store.CodingFence, error)
}

// workspacePlan keeps the selected definition, its guards and the admission
// identity together. A reply observes Git as the stored initiator.
type workspacePlan struct {
	selection.Result
	Operation authorize.OperationName
	Actor     authorize.Principal
	Thread    Thread
	Bound     *store.CodingFence
	Intent    string
	locks     []store.Lock
}

// AdmissionGuard contributes already observed facts to the complete store
// transaction. It performs no I/O, and is never durable or client supplied.
type AdmissionGuard func(*store.Unit) error

func conflict(reason, message string) *api.Error {
	return &api.Error{Code: api.CodeVersionConflict, Message: message, Details: &api.ContinuityErrorDetails{Reason: reason}}
}

func lifecycleConflict(message string) error {
	return fault.Wrap(fault.VersionConflict, message, conflict("lifecycle_changed", message))
}

func (s *Service) askWorkspace(ctx context.Context, current Thread, actor authorize.Principal, prior ExecutionView, unit AskUnit) (AskResult, error) {
	run := runPlan{operation: "thread.ask", authenticated: actor, current: current, prior: prior, expected: unit.ExpectedLifecycleVersion,
		pipelineID: unit.Selection.PipelineID, inputs: unit.Selection.Inputs}
	if prior.Selection != nil {
		run.resume(unit.Selection)
	}
	req, err := run.resolveWorkspace(ctx, s)
	if err != nil {
		return AskResult{}, err
	}
	unit.DefinitionVersion = req.Definition.Version
	unit.Selection.Hash = req.Hash
	if req.Intent != "" {
		// The producer may have published since admission. Bind the current
		// committed expectation, not the older checkout in its WorkOrder.
		unit.Selection.Pin = current.CodingPin()
	}
	return observeWorkspace(ctx, req, s.config.Coding.Workspace, func(o observation.GitObservation) (AskResult, observation.Outcome, error) {
		unit.Guard = req.guard(s, o)
		result, err := s.config.Asks.Ask(ctx, unit)
		return result, observation.AfterCommit(err), err
	})
}

func (r *runPlan) resolveWorkspace(ctx context.Context, s *Service) (workspacePlan, error) {
	t := r.current
	req := workspacePlan{Operation: r.operation, Actor: r.authenticated, Thread: t, Intent: r.options.Intent}
	if r.operation == "thread.reply" {
		req.Actor = r.actor
	} else if r.operation != "thread.ask" {
		// Script resolution and workspace selection use the same scoped
		// roles. Retain the authenticated credential version and expiry.
		req.Actor.Roles = r.actor.Roles
		r.actor = req.Actor
	}
	if s.config.Coding == nil || s.config.Coding.Workspace == nil || s.config.Coding.Reader == nil || s.config.Coding.Fences == nil {
		return req, fault.New(fault.UnsupportedCapability, "coding workspace admission is not enabled")
	}
	if r.operation != "thread.create_and_start" && (r.expected != t.LifecycleVersion || r.expected >= api.MaxSafeRevision || t.PurgedAt != nil) {
		return req, conflict("lifecycle_changed", "thread lifecycle changed")
	}
	if req.Intent == api.IntentBuild && r.binding == nil && r.options.Instruction == "" &&
		(strings.TrimSpace(t.Description) == "" || !validHandoffText(t.Description)) {
		return req, fault.New(fault.InvalidInput, "Build requires an instruction or a nonblank description")
	}
	if t.TopicKind != "" || t.TopicKey != "" || t.BaseCommit == "" && (t.RepositoryResourceID != "" || t.WorkRef != "" || t.SummaryRef != "") {
		return req, conflict("binding_changed", "preserve the legacy or topic work and start a new thread with explicit context")
	}
	if r.options.ExpectedWorkCommit != nil && *r.options.ExpectedWorkCommit != t.WorkCommit ||
		r.options.ExpectedWorkRevision != nil && *r.options.ExpectedWorkRevision != t.WorkRevision {
		err := conflict("stale_candidate", "work candidate changed")
		err.Details.RecordedWorkCommit, err.Details.WorkRevision = &t.WorkCommit, &t.WorkRevision
		return req, err
	}
	if t.BaseCommit != "" {
		fence, err := s.config.Coding.Fences.ReadCodingFence(ctx, t.Scope, t.ID)
		if err != nil {
			return req, err
		}
		if fence.ThreadID != t.ID || !reflect.DeepEqual(t.Pin, fence.Pin) || fence.ValidateBinding() != nil {
			return req, conflict("binding_changed", "workspace binding changed")
		}
		req.Bound = &fence
	} else if req.Intent != api.IntentBuild || r.binding != nil {
		return req, fault.New(fault.InvalidInput, "a bound coding workspace is required")
	}
	if r.binding != nil && r.binding.Intent != "" {
		if !r.binding.hasStarter() || r.binding.Pin == nil || r.binding.Pin.Validate() != nil || r.binding.CompletesThread == nil ||
			(r.operation == "thread.reply" && !coding.SameWork(r.binding.Pin, t.CodingPin())) {
			return req, conflict("binding_changed", "interrupted work changed")
		}
	}
	resolver := selection.Resolver{Reader: s.config.Coding.Reader}
	var err error
	if req.Intent == api.IntentBuild && r.binding == nil {
		req.Result, err = resolver.Resolve(ctx, req.Actor, t.Scope, selection.Request{
			PipelineID: string(r.pipelineID), Inputs: r.inputs, CompletesThread: r.completes,
			AgentServiceID: r.options.AgentServiceID, RepositoryResourceID: r.options.RepositoryResourceID,
			TargetRef: r.options.TargetRef, Bound: req.Bound,
		})
		if err != nil {
			return req, err
		}
		if err := authorize.ConfirmCurrent(ctx, s.config.Authority, req.Authority); err != nil {
			return req, err
		}
		r.inputs = req.Inputs
	} else {
		// A continuation or explicit stage does not run the fresh Build
		// selector. Pin its starter's effective roles just as selection does.
		if r.operation != "thread.ask" {
			requires, err := authorize.RegistryRequires("thread.start")
			if err != nil {
				return req, err
			}
			if !r.operator {
				requires = UnconditionalStartRequires(requires)
			}
			read := authorize.NewRead("thread.start", requires, authorize.CheckMembership, t.Scope, req.Actor.ID, "", 0)
			req.locks, err = s.config.Coding.Reader.CodingAuthority(ctx, req.Actor, []authorize.AuthorityRead{read})
			if err != nil {
				return req, err
			}
		}
		var hash *[32]byte
		var agent string
		if r.binding != nil {
			hash, agent = &r.binding.Hash, r.binding.AgentServiceID
		}
		req.Result, err = resolver.Stage(ctx, t.Scope, r.pipelineID, hash, agent)
		if err != nil {
			return req, err
		}
	}
	if t.State == StateDone && req.Definition.ID == t.SelectedPipeline {
		return req, conflict("lifecycle_changed", "completed stage requires another pipeline")
	}
	if err := req.Policy.WithCompletion(r.completes).ValidateIntent(req.Intent); err != nil {
		return req, err
	}
	if req.Policy.WritesWorkRef && r.operation == "thread.start" && t.WriterExecutionID != "" &&
		(t.WriterExecutionID != r.prior.ID || !r.prior.State.Terminal()) {
		err := conflict("writer_active", "a writer is already active")
		err.Details.WriterExecutionID = string(t.WriterExecutionID)
		return req, err
	}
	return req, nil
}

func (req workspacePlan) guard(s *Service, o observation.GitObservation) AdmissionGuard {
	t, f := req.Thread, o.Fence
	return func(u *store.Unit) error {
		if err := req.Result.Guard(u); err != nil {
			return err
		}
		u.Locks = append(u.Locks, req.locks...)
		if err := o.GuardAuthority(u); err != nil {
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
	}
}

// The first admission owns the lifecycle increment. Binding adds a fact at
// that same version, ordered by the project cursor, never another increment.
func (req workspacePlan) recordBinding(s *Service, u *store.Unit, f store.CodingFence) error {
	if u.Receipt == nil || u.Receipt.ExecutionID == "" {
		return fault.New(fault.InternalFailure, "binding requires an execution receipt")
	}
	version := req.Thread.LifecycleVersion + 1
	if req.Operation == "thread.create_and_start" {
		version = 2
	}
	at := u.Receipt.At.UTC()
	change := api.RevisionChange{Kind: "bound", ThreadID: string(f.ThreadID), At: at, LifecycleVersion: version,
		Actor: api.Actor{ID: string(req.Actor.ID), Kind: string(req.Actor.Kind)}, Pin: *f.Pin.CodingPin()}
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
	auditID, err := s.config.IDs.NewEventID()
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
