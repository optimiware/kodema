package selection

import (
	"context"
	"crypto/sha256"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Policy is the compiler's projection of the exact stored, expanded bytes.
// An absent Inspector must fail closed during compiler rollout.
type Policy struct {
	Coding, BuildEligible, WritesWorkRef, CompletesThread, NeedsExpectedBase bool
	ProducerAction, ProducerServiceID                                        string
}

type Inspector func([]byte) (Policy, error)

type Reader interface {
	ReadProject(context.Context, tenancy.Scope) (tenancy.Project, error)
	ReadCodingDefinition(context.Context, tenancy.Scope, pipeline.PipelineID) (pipeline.Definition, error)
	ReadCodingBindings(context.Context, tenancy.Scope, string) ([]Binding, error)
	ReadService(context.Context, service.ServiceReadRequest) (service.Service, error)
	CodingAuthority(context.Context, authorize.Principal, []authorize.AuthorityRead) ([]store.Lock, error)
}

type Resolver struct {
	Reader  Reader
	Inspect Inspector
}

// Result is internal admission evidence, not a wire projection or a grant.
// Preserve Binding for CodingFence.Bind; for an established binding continue
// to guard the original CodingFence. Admission rechecks Authority for the
// actual command and applies Guard in that same commit unit.
type Result struct {
	Definition                                  pipeline.Definition
	Inputs                                      map[id.InputKey]string
	Policy                                      Policy
	Binding                                     store.Row `json:"-"`
	RepositoryResourceID, Repository, TargetRef string
	DefaultsVersion, AgentVersion               uint64
	Authority                                   []authorize.AuthorityRead
	locks                                       []store.Lock
}

func (r Result) Guard(unit *store.Unit) error {
	if len(r.locks) == 0 || r.Definition.Version == 0 {
		return fault.New(fault.InvalidInput, "missing coding selection observation")
	}
	unit.Locks = append(unit.Locks, r.locks...)
	return nil
}

// Resolve is for fresh Build only, after authorized receipt lookup. Even an
// explicit selection requires current unconditional start and selection grants.
func (r Resolver) Resolve(ctx context.Context, actor authorize.Principal, scope tenancy.Scope, req Request) (Result, error) {
	if !scope.ProjectScoped() || !actor.Scope.Contains(scope) || actor.Kind == identity.KindService && actor.Scope != scope {
		return Result{}, fault.New(fault.NotFound, "project not found")
	}
	var reads []authorize.AuthorityRead
	for _, name := range []authorize.OperationName{"thread.start", "thread.select_pipeline"} {
		op, err := authorize.AdmitPrincipalKind(actor, name)
		if err != nil {
			return Result{}, err
		}
		if !actor.Enabled || !op.Requires.Allows(actor) || len(authorize.ConditionalGrantChecks(op, actor)) > 0 {
			return Result{}, fault.New(fault.Forbidden, "Build requires unconditional start and pipeline selection")
		}
		reads = append(reads, authorize.AuthorityRead{Operation: name, Check: authorize.CheckMembership,
			Required: op.Requires, Scope: scope, PrincipalID: actor.ID})
	}
	locks, err := r.Reader.CodingAuthority(ctx, actor, reads)
	if err != nil {
		return Result{}, err
	}
	project, err := r.Reader.ReadProject(ctx, scope)
	if err != nil {
		return Result{}, err
	}
	if project.TenantID != scope.TenantID || project.ID != scope.ProjectID || project.CodingDefaultsVersion == 0 {
		return Result{}, fault.New(fault.NotFound, "project not found")
	}
	choice, err := Select(project, req)
	if err != nil {
		return Result{}, err
	}
	out, err := r.definition(ctx, scope, choice)
	if err != nil {
		return Result{}, err
	}
	out.Authority = reads
	out.locks = append(out.locks, locks...)
	if choice.DefaultsVersion != 0 {
		out.DefaultsVersion = choice.DefaultsVersion
		out.locks = append(out.locks, store.Lock{Table: "projects", IDs: []string{string(scope.ProjectID)},
			Expect: map[string]any{"coding_defaults_version": int64(choice.DefaultsVersion)}})
	}
	if req.Bound != nil {
		row := req.Bound.Binding
		if row.Values["tenant_id"] != string(scope.TenantID) || row.Values["project_id"] != string(scope.ProjectID) {
			return Result{}, fault.New(fault.NotFound, "project Git binding not found")
		}
		out.Binding, out.Repository, out.TargetRef = row, req.Bound.Pin.Repository, choice.TargetRef
		out.RepositoryResourceID = choice.RepositoryResourceID
	} else if err := r.repository(ctx, scope, choice, &out); err != nil {
		return Result{}, err
	}
	if err := r.enforcer(ctx, scope, &out); err != nil {
		return Result{}, err
	}
	return out, nil
}

// ValidateDefaults validates the dependencies named by an authorized set.
// No repository is auto-selected at configuration time. A subsequent Build
// can name one even when multiple project repositories exist.
func (r Resolver) ValidateDefaults(ctx context.Context, scope tenancy.Scope, d tenancy.CodingDefaults) (Result, error) {
	if !scope.ProjectScoped() || !store.ValidCodingDefaults(d) {
		return Result{}, invalid("invalid_field", "coding_defaults", "invalid project coding defaults")
	}
	choice := Choice{PipelineID: d.DefaultCodingPipelineID, AgentServiceID: d.DefaultAgentServiceID,
		RepositoryResourceID: d.DefaultRepositoryResourceID, TargetRef: d.DefaultTargetRef}
	out, err := r.definition(ctx, scope, choice)
	if err != nil {
		return Result{}, err
	}
	if choice.RepositoryResourceID != "" {
		if err := r.repository(ctx, scope, choice, &out); err != nil {
			return Result{}, err
		}
		if err := r.enforcer(ctx, scope, &out); err != nil {
			return Result{}, err
		}
	}
	return out, nil
}

func (r Resolver) definition(ctx context.Context, scope tenancy.Scope, choice Choice) (Result, error) {
	if r.Inspect == nil {
		return Result{}, fault.New(fault.DependencyUnavailable, "coding compiler unavailable")
	}
	def, err := r.Reader.ReadCodingDefinition(ctx, scope, pipeline.PipelineID(choice.PipelineID))
	if err != nil {
		return Result{}, err
	}
	if string(def.ID) != choice.PipelineID || def.Version == 0 {
		return Result{}, fault.New(fault.NotFound, "coding pipeline not found")
	}
	policy, err := r.Inspect(def.YAML)
	if err != nil || !policy.Coding || !policy.BuildEligible || !policy.WritesWorkRef || policy.CompletesThread || policy.ProducerAction == "" {
		return Result{}, invalid("ineligible_pipeline", "pipeline_id", "choose a non-completing Build pipeline with one revision producer")
	}
	if choice.AgentServiceID != "" && choice.AgentServiceID != policy.ProducerServiceID {
		return Result{}, invalid("invalid_field", "agent_service_id", "agent must match the pipeline's fixed service producer")
	}
	hash := sha256.Sum256(def.YAML)
	out := Result{Definition: def, Policy: policy, Inputs: choice.Inputs}
	out.locks = []store.Lock{{Table: "pipelines", IDs: []string{choice.PipelineID}, ExpectVersion: def.Version,
		Expect: map[string]any{"yaml_sha256": hash[:]}}}
	if policy.ProducerServiceID != "" {
		agent, err := r.Reader.ReadService(ctx, service.ServiceReadRequest{Scope: scope, ServiceID: service.ServiceID(policy.ProducerServiceID)})
		if err != nil {
			return Result{}, err
		}
		if agent.Scope != scope || string(agent.ID) != policy.ProducerServiceID {
			return Result{}, fault.New(fault.NotFound, "project agent not found")
		}
		if !agent.Active() || agent.Version == 0 || !agent.HasCapability(service.CapabilityAgent) {
			return Result{}, invalid("ineligible_pipeline", "agent_service_id", "producer must be an enabled project agent")
		}
		out.AgentVersion = agent.Version
		out.locks = append(out.locks, serviceLock(agent))
	}
	return out, nil
}

func (r Resolver) repository(ctx context.Context, scope tenancy.Scope, choice Choice, out *Result) error {
	bindings, err := r.Reader.ReadCodingBindings(ctx, scope, choice.RepositoryResourceID)
	if err != nil {
		return err
	}
	b, target, err := Repository(scope, choice, bindings)
	if err != nil {
		return err
	}
	if b.Version == 0 || b.Version > coding.MaxRevision {
		return fault.New(fault.VersionConflict, "invalid repository binding version")
	}
	out.Binding, out.RepositoryResourceID = b.Row, string(b.ResourceID)
	out.Repository, out.TargetRef = b.Metadata["repository"], target
	// Fence eligibility of every competing row as well as the absence of
	// new ones. A named ID only depends on bindings for that resource.
	parent := store.Lock{Table: "resources", IDs: []string{string(b.ResourceID)}, ExpectBindingCount: len(bindings)}
	if choice.RepositoryResourceID == "" {
		parent.Table, parent.IDs = "projects", []string{string(scope.ProjectID)}
	}
	out.locks = append(out.locks, parent)
	for _, other := range bindings {
		if other.ID != b.ID {
			v := other.Row.Values
			out.locks = append(out.locks, store.Lock{Table: "resource_bindings", IDs: []string{string(other.ID)},
				ExpectVersion: other.Version, Expect: map[string]any{"created_at": v["created_at"], "resource_id": v["resource_id"],
					"operations": v["operations"], "reportable_events": v["reportable_events"], "metadata": v["metadata"]}})
		}
	}
	return nil
}

func (r Resolver) enforcer(ctx context.Context, scope tenancy.Scope, out *Result) error {
	row := out.Binding.Values
	enforcer, _ := row["service_id"].(string)
	svc, err := r.Reader.ReadService(ctx, service.ServiceReadRequest{Scope: scope, ServiceID: service.ServiceID(enforcer)})
	if class, _ := fault.ClassOf(err); class == fault.NotFound {
		// The installed Git companion is normally a tenant-wide service.
		svc, err = r.Reader.ReadService(ctx, service.ServiceReadRequest{
			Scope: tenancy.Scope{TenantID: scope.TenantID}, ServiceID: service.ServiceID(enforcer)})
	}
	if err != nil {
		return err
	}
	if !svc.Scope.Contains(scope) || string(svc.ID) != enforcer || !svc.Active() || svc.Version == 0 {
		return fault.New(fault.NotFound, "active Git binding service not found")
	}
	lock, err := store.CodingBindingLock(out.Binding)
	if err != nil {
		return err
	}
	out.locks = append(out.locks, lock, serviceLock(svc), store.Lock{Table: "resources", IDs: []string{out.RepositoryResourceID}})
	return nil
}

func serviceLock(svc service.Service) store.Lock {
	return store.Lock{Table: "services", IDs: []string{string(svc.ID)}, TenantWide: svc.Scope.TenantScoped(),
		ExpectVersion: svc.Version, Expect: map[string]any{"state": string(service.StateEnabled)}}
}
