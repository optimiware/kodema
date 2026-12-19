package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/script"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Task metadata and conversation bounds. Metadata is one JSON object of string
// values; conversation bytes use the declared event data bound.
const (
	maxThreadMetadataBytes   = 16 << 10
	maxTaskConversationBytes = 64 << 10
)

// AdmittedAction is one resolved action row admitted with an execution. Index
// is the ordered position; Kind and Timeout are resolved at admission so the
// store persists them without re-deriving policy from YAML. Exactly one of
// Container or Request is present for the matching Kind. There is deliberately
// no admission-time deadline: it is set at activation.
type AdmittedAction struct {
	RevisionDeclarations
	Index     int                   `json:"index"`
	Name      id.ActionName         `json:"name"`
	Kind      definition.ActionKind `json:"kind"`
	Timeout   time.Duration         `json:"timeout"`
	Container *definition.Container `json:"container,omitempty"`
	Request   *definition.Request   `json:"request,omitempty"`
}

// Validate checks the ordered index, name, kind, finite positive timeout and
// exactly one kind-specific declaration.
func (action AdmittedAction) Validate() error {
	if action.Index < 0 {
		return fault.New(fault.InvalidInput, "admitted action index is negative")
	}
	if _, err := id.ParseActionName(string(action.Name)); err != nil {
		return fault.Wrap(fault.InvalidInput,
			fmt.Sprintf("admitted action name %q is invalid (must match %s, lowercase kebab-case without consecutive or trailing hyphens, max %d bytes)",
				action.Name, id.ActionNamePattern, id.MaxNameLength), err)
	}
	if !action.Kind.Valid() {
		return fault.New(fault.InvalidInput, fmt.Sprintf("admitted action kind %q is unknown", action.Kind))
	}
	if action.Timeout <= 0 {
		return fault.New(fault.InvalidInput, "admitted action timeout must be positive")
	}
	switch action.Kind {
	case definition.ActionKindContainer:
		if action.Container == nil || action.Request != nil {
			return fault.New(fault.InvalidInput, "container action requires exactly one container declaration")
		}
		if err := definition.ValidateCaches(action.Container.Caches); err != nil {
			return err
		}
		if err := definition.ValidateScriptMounts(action.Container.Scripts); err != nil {
			return err
		}
		if err := definition.ValidateBudget(action.Container.Budget); err != nil {
			return err
		}
	case definition.ActionKindRequest:
		if action.Request == nil || action.Container != nil {
			return fault.New(fault.InvalidInput, "request action requires exactly one request declaration")
		}
	}
	return nil
}

// ThreadContext is the optional task title/description/conversation/reference/
// metadata carried by one admission. ThreadID is empty for a thread-free inline run.
type ThreadContext struct {
	// Coding is set only by the authorized stored-thread admission path.
	// Legacy partial work fields below never establish a coding pin.
	Coding               *ResolvedCodingContext
	ThreadID             id.ThreadID
	ParentID             id.ThreadID
	Title                string
	Description          string
	Conversation         []byte
	References           []string
	Metadata             []byte
	RepositoryResourceID string
	WorkRef              string
	WorkCommit           string
	PlanRef              string
	PlanRevision         uint64
	Instruction          string
	// LegacyExplicit distinguishes caller intent from a v1 derived brief.
	// Coding orders always take only explicit text in Instruction.
	LegacyExplicit bool
	HandoffAnswer  string
}

// AdmitRequest is one admission request. Definition carries either inline YAML
// or the identity of a stored pipeline to select. When both are present, the
// supplied exact YAML bytes are authoritative: the push trigger resumes a
// persisted first selection rather than re-reading an edited definition.
// CompletesThread optionally overrides the pipeline YAML's completes_thread setting
// (defaulting to true when neither specifies it).
type AdmitRequest struct {
	ExpectedYAML    *[32]byte
	Scope           tenancy.Scope
	Actor           authorize.Principal
	Definition      Definition
	Inputs          map[id.InputKey]string
	Requirements    []string
	Thread          ThreadContext
	CompletesThread *bool
	DefaultTimeout  time.Duration
}

// AdmissionResult is the immutable admitted snapshot and its ordered actions.
type AdmissionResult struct {
	PipelineID      PipelineID
	PipelineVersion uint64
	Snapshot        Snapshot
	Actions         []AdmittedAction
}

// AdmissionConfig supplies the pre-admission registry resolver, optional Git
// script resolver, optional Git template fetcher, scoped definition reader, and
// optional project-scoped Git ref-head resolver for `expected_base: auto`. The
// reader is required only for stored definitions; Scripts is required only when
// a pipeline declares `scripts:`; GitTemplates is required only when an inline
// pipeline declares `uses: git://...`.
type AdmissionConfig struct {
	Resolver     Resolver
	Reader       Reader
	Scripts      ScriptResolver
	GitTemplates GitTemplateFetcher
	RefHeads     RefHeadResolver
}

// AdmissionService orchestrates strict decode, compile-time template expansion,
// input/reference validation, `expected_base: auto` commit SHA snapshotting,
// registry digest pinning, Git script authorization/pinning, and immutable
// snapshot construction. External resolver calls stay outside every commit;
// this service never owns a commit port.
type AdmissionService struct {
	resolver     Resolver
	reader       Reader
	scripts      ScriptResolver
	gitTemplates GitTemplateFetcher
	refHeads     RefHeadResolver
}

// NewAdmissionService validates the admission boundary dependencies.
func NewAdmissionService(config AdmissionConfig) (*AdmissionService, error) {
	if config.Resolver == nil {
		return nil, fault.New(fault.InternalFailure, "admission requires a registry resolver")
	}
	return &AdmissionService{
		resolver:     config.Resolver,
		reader:       config.Reader,
		scripts:      config.Scripts,
		gitTemplates: config.GitTemplates,
		refHeads:     config.RefHeads,
	}, nil
}

// Admit selects one definition, validates its declarations and inputs, pins
// every image digest and returns an immutable snapshot. No action deadline is
// set; activation owns that.
func (service *AdmissionService) Admit(ctx context.Context, request AdmitRequest) (AdmissionResult, error) {
	if service == nil || service.resolver == nil {
		return AdmissionResult{}, fault.New(fault.InternalFailure, "admission service is not configured")
	}
	if err := request.Scope.Validate(); err != nil {
		return AdmissionResult{}, err
	}
	if !request.Scope.ProjectScoped() {
		return AdmissionResult{}, fault.New(fault.InvalidInput, "admission requires a project scope")
	}
	selected, err := service.selectDefinition(ctx, request)
	if err != nil {
		return AdmissionResult{}, err
	}
	canonicalYAML, parsed, err := compileServerDocument(ctx, request.Scope, request.Actor, selected.YAML, DefaultLimits, service.gitTemplates)
	if err != nil {
		return AdmissionResult{}, err
	}
	selected.YAML = canonicalYAML
	if request.ExpectedYAML != nil && sha256.Sum256(canonicalYAML) != *request.ExpectedYAML {
		return AdmissionResult{}, fault.New(fault.VersionConflict, "handoff pipeline definition changed")
	}
	metadata, err := validateThreadContext(request.Thread)
	if err != nil {
		return AdmissionResult{}, err
	}
	// Task title, description and conversation belong to a task. A thread-free
	// admission carries none, even if a caller supplied stray values.
	var (
		parentID     id.ThreadID
		title        string
		description  string
		conversation []byte
	)
	if request.Thread.ThreadID != "" {
		parentID = request.Thread.ParentID
		title = request.Thread.Title
		description = request.Thread.Description
		conversation = request.Thread.Conversation
	}
	completesThread := parsed.policy.CompletesThread
	if request.CompletesThread != nil {
		completesThread = *request.CompletesThread
	}
	writesWorkRef := parsed.policy.WritesWorkRef
	var resolvedInputs, bindings map[id.InputKey]string
	var explicitInstruction string
	references := request.Thread.References
	var workOrder *WorkOrder
	if coding := request.Thread.Coding; parsed.policy.Coding || coding != nil {
		if coding == nil || request.Thread.ThreadID == "" || selected.ID == "" || selected.ID != request.Definition.ID ||
			selected.Push != nil || len(selected.PushTriggers) != 0 {
			return AdmissionResult{}, invalidInputf("coding admission requires a stored non-trigger pipeline and resolved thread context")
		}
		if err := parsed.policy.ValidateIntent(coding.Intent, completesThread); err != nil {
			return AdmissionResult{}, err
		}
		workOrder, err = request.Thread.codingOrder(metadata)
		if err != nil {
			return AdmissionResult{}, err
		}
		resolvedInputs, bindings, err = parsed.bindInputs(workOrder, request.Inputs)
		if err != nil {
			return AdmissionResult{}, err
		}
		explicitInstruction = request.Thread.Instruction
		references = workOrder.References
		if conversation == nil {
			conversation = []byte("[]")
		}
	} else {
		resolvedInputs, err = ResolveInputs(parsed.inputs, request.Inputs)
		if err != nil {
			return AdmissionResult{}, err
		}
		resolvedInputs, err = service.resolveAutoExpectedBase(ctx, request.Scope, parsed, resolvedInputs)
		if err != nil {
			return AdmissionResult{}, err
		}
	}
	if request.Thread.ThreadID != "" && workOrder == nil {
		if request.Thread.LegacyExplicit {
			explicitInstruction = request.Thread.Instruction
		}
		workOrder = &WorkOrder{
			Title:                title,
			Description:          description,
			Metadata:             cloneMetadata(metadata),
			RepositoryResourceID: request.Thread.RepositoryResourceID,
			WorkRef:              request.Thread.WorkRef,
			WorkCommit:           request.Thread.WorkCommit,
			PlanRef:              request.Thread.PlanRef,
			PlanRevision:         request.Thread.PlanRevision,
			Instruction:          request.Thread.Instruction,
			HandoffAnswer:        request.Thread.HandoffAnswer,
			References:           append([]string(nil), request.Thread.References...),
		}
	}
	actions, images, secretNames, err := service.admitActions(ctx, request.Scope, request.Actor, parsed.pipeline, resolvedInputs, request.DefaultTimeout)
	if err != nil {
		return AdmissionResult{}, err
	}
	for i := range actions {
		actions[i].RevisionDeclarations = parsed.revisions[i]
	}
	snapshot, err := NewSnapshot(SnapshotInput{
		YAML:            selected.YAML,
		Inputs:          resolvedInputs,
		Env:             parsed.pipeline.Env,
		Budget:          parsed.pipeline.Budget,
		Images:          images,
		SecretNames:     secretNames,
		Requirements:    request.Requirements,
		ThreadID:        request.Thread.ThreadID,
		ParentID:        parentID,
		Title:           title,
		Description:     description,
		Conversation:    conversation,
		References:      references,
		Metadata:        metadata,
		CompletesThread: &completesThread,
		WritesWorkRef:   &writesWorkRef,
		WorkOrder:       workOrder,

		InputBindings:       bindings,
		ExplicitInstruction: explicitInstruction,
	})
	if err != nil {
		return AdmissionResult{}, err
	}
	return AdmissionResult{
		PipelineID:      selected.ID,
		PipelineVersion: selected.Version,
		Snapshot:        snapshot,
		Actions:         actions,
	}, nil
}

func (service *AdmissionService) selectDefinition(ctx context.Context, request AdmitRequest) (Definition, error) {
	// Exact supplied bytes are authoritative. The push trigger supplies the
	// persisted first-selection YAML together with its stored identity, and a
	// definition edit after that selection commit must never change the replay.
	// Inline starts use the same path with no stored identity.
	if len(request.Definition.YAML) > 0 {
		supplied := request.Definition
		supplied.YAML = append([]byte(nil), request.Definition.YAML...)
		if supplied.ID == "" {
			// An inline selection has no stored identity or version; a caller
			// supplied version is normalized away rather than echoed.
			supplied.Version = 0
			supplied.Push = nil
			supplied.PushTriggers = nil
		}
		return supplied, nil
	}
	if request.Definition.ID != "" {
		if service.reader == nil {
			return Definition{}, fault.New(fault.InvalidInput, "admission requires a definition reader for a stored pipeline")
		}
		selected, err := service.reader.Get(ctx, request.Scope, request.Definition.ID)
		if err != nil {
			return Definition{}, err
		}
		if len(selected.YAML) == 0 {
			return Definition{}, fault.New(fault.InvalidInput, "selected pipeline has no yaml")
		}
		selected.YAML = append([]byte(nil), selected.YAML...)
		return selected, nil
	}
	return Definition{}, fault.New(fault.InvalidInput, "admission requires a stored or inline definition")
}

func (service *AdmissionService) resolveAutoExpectedBase(
	ctx context.Context,
	scope tenancy.Scope,
	parsed parsedDocument,
	inputs map[id.InputKey]string,
) (map[id.InputKey]string, error) {
	raw, present := inputs["expected_base"]
	if !present {
		return inputs, nil
	}
	isAuto, explicitRef, err := parseAutoExpectedBase(raw)
	if err != nil {
		return nil, err
	}
	if !isAuto {
		return inputs, nil
	}
	if service.refHeads == nil {
		return nil, fault.New(fault.UnsupportedCapability, "expected_base: auto is not configured on this server")
	}

	repoCandidate := firstNonEmptyInput(inputs, "resource_id", "repository", "resource", "repo_path")
	if repoCandidate == "" {
		repoCandidate = strings.TrimSpace(string(parsed.repository))
	}

	targetRef := explicitRef
	if targetRef == "" {
		rawRef := firstNonEmptyInput(inputs, "target_ref", "base_ref", "ref", "target_branch", "base_branch")
		if rawRef != "" {
			normalized, err := NormalizeGitRef(rawRef)
			if err != nil {
				return nil, fault.Wrap(fault.InvalidInput, "expected_base: auto target ref is invalid", err)
			}
			targetRef = normalized
		}
	}

	resolved, err := service.refHeads.ResolveRefHead(ctx, RefHeadResolveRequest{
		Scope:      scope,
		Repository: repoCandidate,
		Ref:        targetRef,
	})
	if err != nil {
		return nil, err
	}
	if !IsValidGitCommitSHA(resolved.Commit) {
		repoLabel := repoCandidate
		if repoLabel == "" {
			repoLabel = string(resolved.ResourceID)
		}
		if repoLabel == "" {
			repoLabel = string(scope.ProjectID)
		}
		return nil, fault.New(fault.InternalFailure, fmt.Sprintf("resolved expected_base %q for %q is not a pinned commit SHA", resolved.Commit, repoLabel))
	}

	pinned := cloneInputs(inputs)
	pinned["expected_base"] = resolved.Commit
	return pinned, nil
}

func parseAutoExpectedBase(raw string) (bool, string, error) {
	if raw == api.ExpectedBaseAuto {
		return true, "", nil
	}
	if after, ok := strings.CutPrefix(raw, api.ExpectedBaseAutoPrefix); ok {
		if after == "" {
			return false, "", fault.New(fault.InvalidInput, "expected_base auto:<ref> requires a non-empty ref")
		}
		normalized, err := NormalizeGitRef(after)
		if err != nil {
			return false, "", fault.Wrap(fault.InvalidInput, "expected_base auto ref is invalid", err)
		}
		return true, normalized, nil
	}
	return false, "", nil
}

func firstNonEmptyInput(inputs map[id.InputKey]string, keys ...id.InputKey) string {
	for _, key := range keys {
		if value := strings.TrimSpace(inputs[key]); value != "" {
			return value
		}
	}
	return ""
}

func subjectHasRemainingFields(subject definition.Subject, inputs map[id.InputKey]string) bool {
	for _, value := range subject.Fields() {
		if value.Kind != definition.SubjectReference || !value.Reference.Input || !value.Reference.Optional {
			return true
		}
		if _, present := inputs[id.InputKey(value.Reference.Key)]; present {
			return true
		}
	}
	return false
}

func (service *AdmissionService) admitActions(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, pipeline definition.Pipeline, inputs map[id.InputKey]string, defaultTimeout time.Duration) ([]AdmittedAction, []PinnedImage, []id.SecretName, error) {
	actions := make([]AdmittedAction, 0, len(pipeline.Actions))
	images := make([]PinnedImage, 0)
	secretNames := make([]id.SecretName, 0)
	secretSeen := make(map[id.SecretName]bool)
	type resolvedRefKey struct {
		repository string
		ref        string
	}
	pinnedCommits := make(map[resolvedRefKey]string)
	for index, action := range pipeline.Actions {
		timeout, err := resolveActionTimeout(action.Timeout, defaultTimeout)
		if err != nil {
			return nil, nil, nil, err
		}
		admitted := AdmittedAction{Index: index, Name: action.Name, Timeout: timeout}
		switch {
		case action.Container != nil:
			container := cloneContainer(*action.Container)
			if container.Image == "" {
				return nil, nil, nil, fault.New(fault.InvalidInput, fmt.Sprintf("action %q container image is empty", action.Name))
			}
			if _, err := script.Render(container.Commands); err != nil {
				return nil, nil, nil, fault.Wrap(fault.InvalidInput, fmt.Sprintf("action %q container commands are invalid", action.Name), err)
			}
			if err := definition.ValidateCaches(container.Caches); err != nil {
				return nil, nil, nil, err
			}
			if err := definition.ValidateBudget(container.Budget); err != nil {
				return nil, nil, nil, err
			}
			mergedScripts := definition.MergeScriptMounts(pipeline.Scripts, container.Scripts)
			if len(mergedScripts) > 0 {
				if err := definition.ValidateScriptMounts(mergedScripts); err != nil {
					return nil, nil, nil, err
				}
				if service.scripts == nil {
					return nil, nil, nil, fault.New(fault.DependencyUnavailable,
						fmt.Sprintf("action %q declares scripts but no Git script resolver is configured", action.Name))
				}
				toResolve := make([]definition.ScriptMount, len(mergedScripts))
				for i, mount := range mergedScripts {
					key := resolvedRefKey{
						repository: mount.Repository,
						ref:        mount.EffectiveRef(),
					}
					if prevCommit, ok := pinnedCommits[key]; ok && mount.Commit == "" {
						mount.Commit = prevCommit
					}
					toResolve[i] = mount
				}
				resolvedScripts, err := service.scripts.ResolveScripts(ctx, scope, actor, toResolve)
				if err != nil {
					return nil, nil, nil, scriptResolverFault(action.Name, err)
				}
				if len(resolvedScripts) != len(mergedScripts) {
					return nil, nil, nil, fault.New(fault.DependencyUnavailable,
						fmt.Sprintf("action %q script resolver returned %d mounts; want %d", action.Name, len(resolvedScripts), len(mergedScripts)))
				}
				if err := definition.ValidateScriptMounts(resolvedScripts); err != nil {
					return nil, nil, nil, fault.Wrap(fault.DependencyUnavailable,
						fmt.Sprintf("action %q script resolver returned invalid script mount", action.Name), err)
				}
				for i, pinned := range resolvedScripts {
					if !definition.IsHexCommit(pinned.Commit) {
						return nil, nil, nil, fault.New(fault.DependencyUnavailable,
							fmt.Sprintf("action %q script mount %q did not pin to an immutable 40-hex commit", action.Name, pinned.Repository))
					}
					if pinned.Repository != mergedScripts[i].Repository {
						return nil, nil, nil, fault.New(fault.DependencyUnavailable,
							fmt.Sprintf("action %q script resolver changed repository %q to %q", action.Name, mergedScripts[i].Repository, pinned.Repository))
					}
					if toResolve[i].Commit != "" && pinned.Commit != toResolve[i].Commit {
						return nil, nil, nil, fault.New(fault.DependencyUnavailable,
							fmt.Sprintf("action %q script resolver changed pinned commit %q to %q", action.Name, toResolve[i].Commit, pinned.Commit))
					}
					if mergedScripts[i].Path != "" && pinned.Path != mergedScripts[i].Path {
						return nil, nil, nil, fault.New(fault.DependencyUnavailable,
							fmt.Sprintf("action %q script resolver changed explicit path %q to %q", action.Name, mergedScripts[i].Path, pinned.Path))
					}
					key := resolvedRefKey{
						repository: mergedScripts[i].Repository,
						ref:        mergedScripts[i].EffectiveRef(),
					}
					pinnedCommits[key] = pinned.Commit
				}
				container.Scripts = resolvedScripts
			}
			image := container.Image
			resolved, err := service.resolver.Resolve(ctx, ResolveRequest{Reference: image})
			if err != nil {
				return nil, nil, nil, resolverFault(action.Name, image, err)
			}
			if err := resolved.Validate(); err != nil {
				return nil, nil, nil, fault.Wrap(fault.UnsupportedCapability, fmt.Sprintf("image %q did not resolve to an immutable digest", image), err)
			}
			container.Image = repositoryOf(image) + "@" + resolved.Digest
			admitted.Kind = definition.ActionKindContainer
			admitted.Container = &container
			images = append(images, PinnedImage{Reference: image, Digest: resolved.Digest})
			for _, secret := range container.Secrets {
				if secretSeen[secret] {
					continue
				}
				secretSeen[secret] = true
				secretNames = append(secretNames, secret)
			}
		case action.Request != nil:
			request := cloneRequest(*action.Request)
			// A request action without an assignment or subject can never be
			// activated into a verifiable unit. Authoring refuses both shapes,
			// but admission refuses them again so a stored or inline definition
			// cannot slip past the authoring boundary.
			if request.Assignment == "" {
				return nil, nil, nil, fault.New(fault.InvalidInput, fmt.Sprintf("action %q request assignment is empty", action.Name))
			}
			if request.Subject.Len() == 0 {
				return nil, nil, nil, fault.New(fault.InvalidInput, fmt.Sprintf("action %q request has no subject", action.Name))
			}
			if !subjectHasRemainingFields(request.Subject, inputs) {
				return nil, nil, nil, fault.New(fault.InvalidInput, fmt.Sprintf("action %q request subject has no remaining fields after omitting absent optional inputs", action.Name))
			}
			admitted.Kind = definition.ActionKindRequest
			admitted.Request = &request
		default:
			return nil, nil, nil, fault.New(fault.InvalidInput, fmt.Sprintf("action %q has no kind", action.Name))
		}
		if err := admitted.Validate(); err != nil {
			return nil, nil, nil, err
		}
		actions = append(actions, admitted)
	}
	return actions, images, secretNames, nil
}

// scriptResolverFault preserves typed authorization, validation, not-found and
// deadline faults from ScriptResolver while failing closed on unclassified
// errors as dependency_unavailable.
func scriptResolverFault(action id.ActionName, err error) error {
	if class, ok := fault.ClassOf(err); ok {
		detail, hasDetail := fault.MessageOf(err)
		switch class {
		case fault.Forbidden, fault.NotFound, fault.InvalidInput, fault.DependencyUnavailable, fault.DeadlineExpired:
			if hasDetail && strings.TrimSpace(detail) != "" {
				return fault.Wrap(class, fmt.Sprintf("action %q: %s", action, detail), err)
			}
			return err
		}
	}
	return fault.Wrap(fault.DependencyUnavailable, fmt.Sprintf("action %q: script repository resolver is unavailable", action), err)
}

func resolveActionTimeout(explicit, fallback time.Duration) (time.Duration, error) {
	if explicit != 0 {
		if explicit < minActionTimeout || explicit > maxActionTimeout {
			return 0, fault.New(fault.InvalidInput, fmt.Sprintf("action timeout %s is outside [%s, %s]", explicit, minActionTimeout, maxActionTimeout))
		}
		return explicit, nil
	}
	if fallback < minActionTimeout || fallback > maxActionTimeout {
		return 0, fault.New(fault.InvalidInput, fmt.Sprintf("default timeout %s is outside [%s, %s]", fallback, minActionTimeout, maxActionTimeout))
	}
	return fallback, nil
}

// resolverFault classifies one resolver failure. A reference the resolver
// cannot read as an image name is invalid input, a missing manifest (404) stays
// not_found, a deadline stays deadline_expired, and registry outages or rate
// limits stay dependency_unavailable with their diagnostic detail preserved.
func resolverFault(action id.ActionName, image string, err error) error {
	if errors.Is(err, ErrImageReference) {
		detail, ok := fault.MessageOf(err)
		if !ok {
			detail = ErrImageReference.Error()
		}
		return fault.Wrap(fault.InvalidInput, fmt.Sprintf("action %q image is not usable: %s", action, detail), err)
	}
	if class, ok := fault.ClassOf(err); ok {
		detail, hasDetail := fault.MessageOf(err)
		switch class {
		case fault.DependencyUnavailable:
			return err
		case fault.NotFound:
			if hasDetail && strings.TrimSpace(detail) != "" {
				return fault.Wrap(fault.NotFound, fmt.Sprintf("action %q: %s", action, detail), err)
			}
			return fault.Wrap(fault.NotFound, fmt.Sprintf("action %q image %q was not found", action, image), err)
		case fault.DeadlineExpired:
			return err
		case fault.Unauthenticated, fault.Forbidden:
			if hasDetail && strings.TrimSpace(detail) != "" {
				return fault.Wrap(fault.DependencyUnavailable, fmt.Sprintf("action %q: %s", action, detail), err)
			}
		}
	}
	return fault.Wrap(fault.DependencyUnavailable, "image registry is unavailable", err)
}

func repositoryOf(reference string) string {
	if before, _, ok := strings.Cut(reference, "@"); ok {
		reference = before
	}
	slash := strings.LastIndex(reference, "/")
	colon := strings.LastIndex(reference, ":")
	if colon > slash {
		return reference[:colon]
	}
	return reference
}

func cloneContainer(container definition.Container) definition.Container {
	cloned := container
	cloned.Commands = append([]string(nil), container.Commands...)
	cloned.Env = append([]definition.EnvVar(nil), container.Env...)
	cloned.Secrets = append([]id.SecretName(nil), container.Secrets...)
	cloned.Outputs = append([]id.OutputKey(nil), container.Outputs...)
	cloned.Caches = append([]string(nil), container.Caches...)
	cloned.Scripts = append([]definition.ScriptMount(nil), container.Scripts...)
	if container.Resources != nil {
		resources := *container.Resources
		cloned.Resources = &resources
	}
	if container.Budget != nil {
		budget := *container.Budget
		cloned.Budget = &budget
	}
	return cloned
}

func cloneRequest(request definition.Request) definition.Request {
	cloned := request
	cloned.Subject = definition.NewSubject(request.Subject.Fields())
	cloned.Outputs = append([]id.OutputKey(nil), request.Outputs...)
	return cloned
}

func validateThreadContext(task ThreadContext) (map[string]string, error) {
	if task.ThreadID != "" {
		if _, err := id.ParseThreadID(string(task.ThreadID)); err != nil {
			return nil, fault.Wrap(fault.InvalidInput, "task id is invalid", err)
		}
	}
	if task.ParentID != "" {
		if _, err := id.ParseThreadID(string(task.ParentID)); err != nil {
			return nil, fault.Wrap(fault.InvalidInput, "parent task id is invalid", err)
		}
	}
	if len(task.Conversation) > maxTaskConversationBytes {
		return nil, fault.New(fault.InvalidInput, fmt.Sprintf("task conversation is %d bytes; at most %d are allowed", len(task.Conversation), maxTaskConversationBytes))
	}
	// The legacy JSON decoder replaces invalid UTF-8 and unpaired surrogates.
	// A coding snapshot must retain the exact text or reject it.
	if task.Coding != nil && len(task.Metadata) > 0 && !jsontext.Value(task.Metadata).IsValid() {
		return nil, invalidInputf("invalid coding thread metadata")
	}
	metadata, err := ParseThreadMetadata(task.Metadata)
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

// ParseThreadMetadata validates and parses one opaque task metadata JSON object
// of string values. Invalid JSON, a non-object, a non-string value, a duplicate
// key, trailing bytes and oversize input are refused as invalid_input.
func ParseThreadMetadata(raw []byte) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if len(raw) > maxThreadMetadataBytes {
		return nil, fault.New(fault.InvalidInput, fmt.Sprintf("task metadata is %d bytes; at most %d are allowed", len(raw), maxThreadMetadataBytes))
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil {
		return nil, fault.Wrap(fault.InvalidInput, "task metadata must be a JSON object of string values", err)
	}
	if delimiter, ok := token.(json.Delim); !ok || delimiter != '{' {
		return nil, fault.New(fault.InvalidInput, "task metadata must be a JSON object of string values")
	}
	metadata := make(map[string]string)
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return nil, fault.Wrap(fault.InvalidInput, "task metadata must be a JSON object of string values", err)
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, fault.New(fault.InvalidInput, "task metadata must be a JSON object of string values")
		}
		if _, duplicate := metadata[key]; duplicate {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("task metadata key %q is duplicated", key))
		}
		valueToken, err := decoder.Token()
		if err != nil {
			return nil, fault.Wrap(fault.InvalidInput, "task metadata must be a JSON object of string values", err)
		}
		value, ok := valueToken.(string)
		if !ok {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("task metadata value for %q must be a string", key))
		}
		metadata[key] = value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, fault.Wrap(fault.InvalidInput, "task metadata must be a JSON object of string values", err)
	}
	if token, err := decoder.Token(); err != io.EOF {
		if err != nil {
			return nil, fault.Wrap(fault.InvalidInput, "task metadata must be a JSON object of string values", err)
		}
		_ = token
		return nil, fault.New(fault.InvalidInput, "task metadata has more than one JSON value")
	}
	return metadata, nil
}
