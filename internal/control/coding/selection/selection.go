// Package selection resolves a fresh Build from project configuration and
// scoped observations. It never consults execution history, a thread's last
// selection, or Git. Continuations and retries already have a selection.
package selection

import (
	"cmp"
	"maps"
	"slices"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Request contains only this Build's caller inputs. Bound must come from an
// authorized relational read, never a client pin. Only a genuinely unbound
// non-topic thread can pass nil.
type Request struct {
	PipelineID, AgentServiceID, RepositoryResourceID, TargetRef string
	Inputs                                                      map[id.InputKey]string
	CompletesThread                                             *bool
	Bound                                                       *store.CodingFence
}

// Choice is the result of precedence alone. Inputs are passed to admission
// unchanged; only the selected definition supplies defaults and bindings.
type Choice struct {
	PipelineID, AgentServiceID, RepositoryResourceID, TargetRef string
	Inputs                                                      map[id.InputKey]string
	DefaultsVersion                                             uint64
}

func Select(project tenancy.Project, req Request) (Choice, error) {
	var defaults tenancy.CodingDefaults
	if project.CodingDefaults != nil {
		defaults = *project.CodingDefaults
	}
	c := Choice{
		PipelineID: req.PipelineID, AgentServiceID: req.AgentServiceID,
		RepositoryResourceID: req.RepositoryResourceID, TargetRef: req.TargetRef,
		Inputs: maps.Clone(req.Inputs),
	}
	if req.CompletesThread != nil && *req.CompletesThread {
		return Choice{}, invalid("ineligible_pipeline", "completes_thread", "a Build cannot complete a thread")
	}
	if c.PipelineID == "" {
		c.DefaultsVersion = project.CodingDefaultsVersion
		c.PipelineID = defaults.DefaultCodingPipelineID
		if c.PipelineID == "" {
			return Choice{}, invalid("missing_defaults", "pipeline_id", "choose a coding pipeline or configure project coding defaults")
		}
		if c.AgentServiceID != "" && defaults.DefaultAgentServiceID != "" && c.AgentServiceID != defaults.DefaultAgentServiceID {
			return Choice{}, invalid("invalid_field", "agent_service_id", "select a pipeline explicitly to change producer")
		}
		c.AgentServiceID = cmp.Or(c.AgentServiceID, defaults.DefaultAgentServiceID)
	}
	if req.Bound != nil {
		if c.RepositoryResourceID != "" || c.TargetRef != "" {
			return Choice{}, invalid("invalid_field", "repository_resource_id", "cannot override an established repository or target")
		}
		if err := req.Bound.ValidateBinding(); err != nil {
			return Choice{}, err
		}
		c.RepositoryResourceID, c.TargetRef = req.Bound.Pin.RepositoryResourceID, req.Bound.Pin.TargetRef
	} else if c.RepositoryResourceID == "" || c.TargetRef == "" {
		// Observing the absence of a configured default also needs a fence.
		c.DefaultsVersion = project.CodingDefaultsVersion
		c.RepositoryResourceID = cmp.Or(c.RepositoryResourceID, defaults.DefaultRepositoryResourceID)
		c.TargetRef = cmp.Or(c.TargetRef, defaults.DefaultTargetRef)
	}
	if !id.Valid(c.PipelineID) || c.AgentServiceID != "" && !id.Valid(c.AgentServiceID) ||
		c.RepositoryResourceID != "" && !coding.ValidResourceID(c.RepositoryResourceID) ||
		c.TargetRef != "" && !coding.ValidTarget(c.TargetRef) {
		return Choice{}, invalid("invalid_field", "", "invalid coding selection")
	}
	return c, nil
}

// Binding preserves the entire scoped row for companion observation and
// CodingFence.Bind. The repository path is never a resource-ID alias.
type Binding struct {
	resource.Binding
	Row store.Row `json:"-"`
}

func eligible(b resource.Binding) bool {
	return coding.ValidResourceID(string(b.ResourceID)) && coding.ValidRepository(b.Metadata["repository"]) &&
		(b.Metadata["kind"] == "" || b.Metadata["kind"] == "git") &&
		slices.Contains(b.Operations, resource.OperationGitRead) && slices.Contains(b.Operations, resource.OperationGitRefUpdate) &&
		b.DeclaresReport("git.ref.updated")
}

// Repository requires a unique eligible binding, even for a named resource.
// Neither project-name resemblance nor registration order breaks a tie.
func Repository(scope tenancy.Scope, choice Choice, bindings []Binding) (Binding, string, error) {
	var selected *Binding
	for i := range bindings {
		b := &bindings[i]
		if b.Scope != scope || choice.RepositoryResourceID != "" && string(b.ResourceID) != choice.RepositoryResourceID || !eligible(b.Binding) {
			continue
		}
		if selected != nil {
			return Binding{}, "", invalid("ambiguous_repository", "repository_resource_id", "choose a unique project Git binding")
		}
		selected = b
	}
	if selected == nil {
		return Binding{}, "", fault.New(fault.NotFound, "project Git binding not found")
	}
	target := choice.TargetRef
	if target == "" {
		branch := selected.Metadata["default_branch"]
		if strings.HasPrefix(branch, "refs/") {
			return Binding{}, "", invalid("invalid_field", "target_ref", "binding default_branch must be a branch name")
		}
		target = "refs/heads/" + branch
	}
	if !coding.ValidTarget(target) {
		return Binding{}, "", invalid("invalid_field", "target_ref", "choose a valid target ref or configure the binding default branch")
	}
	return *selected, target, nil
}

func invalid(reason, field, message string) error {
	return &api.Error{Code: api.CodeInvalidInput, Message: message, Details: &api.ContinuityErrorDetails{Reason: reason, Field: field}}
}
