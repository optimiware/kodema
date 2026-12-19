package pipeline

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Clock supplies the authoritative time for one management commit.
type Clock interface {
	Now() time.Time
}

// IDSource supplies stable event/audit and receipt identities.
type IDSource interface {
	NewEventID() (id.EventID, error)
	NewReceiptID() (id.ReceiptID, error)
}

// ApplyCommand creates a pipeline or replaces an existing same-name pipeline.
type ApplyCommand struct {
	Actor     authorize.Principal
	Scope     tenancy.Scope
	Name      string
	YAML      []byte
	CallerKey string
	Content   receipt.Content
}

// UpdateCommand replaces one selected pipeline at an expected version.
type UpdateCommand struct {
	Actor           authorize.Principal
	Scope           tenancy.Scope
	PipelineID      PipelineID
	Name            string
	YAML            []byte
	ExpectedVersion uint64
	CallerKey       string
	Content         receipt.Content
}

// DeleteCommand removes one selected pipeline at an expected version.
type DeleteCommand struct {
	Actor           authorize.Principal
	Scope           tenancy.Scope
	PipelineID      PipelineID
	ExpectedVersion uint64
	CallerKey       string
	Content         receipt.Content
}

// ReadCommand reads one pipeline definition.
type ReadCommand struct {
	Actor      authorize.Principal
	Scope      tenancy.Scope
	PipelineID PipelineID
}

// ListCommand lists the pipeline definitions of one project.
type ListCommand struct {
	Actor authorize.Principal
	Scope tenancy.Scope
}

// RenderCommand expands compile-time templates (`kodema/*@v1` and authorized
// `git://`) on the server without persisting any pipeline or starting an
// execution.
type RenderCommand struct {
	Actor authorize.Principal
	Scope tenancy.Scope
	YAML  []byte
}

// ManagementConfig supplies every pipeline-management boundary. A nil
// required dependency is refused rather than defaulted. Services is optional;
// when supplied, pipeline.apply and pipeline.update verify that any referenced
// on.push service exists in scope, is enabled and holds the engineer role.
// GitTemplates is optional; when supplied, compile-time `uses: git://...`
// templates are authorized and expanded before storage or preview.
type ManagementConfig struct {
	Clock        Clock
	IDs          IDSource
	Authorizer   authorize.Authorizer
	Authority    authorize.AuthorityReader
	Changes      ChangePort
	Reader       Reader
	Services     service.ServiceReader
	GitTemplates GitTemplateFetcher
}

// Management orchestrates authorized pipeline authoring. Each mutation builds
// one complete ChangeUnit whose authority reads are re-read and confirmed
// before the unit commits.
type Management struct{ config ManagementConfig }

// NewManagement validates the management boundary dependencies.
func NewManagement(config ManagementConfig) (*Management, error) {
	if config.Clock == nil || config.IDs == nil || config.Authorizer == nil || config.Authority == nil || config.Changes == nil || config.Reader == nil {
		return nil, fault.New(fault.InternalFailure, "management requires clock, ids, authorizer, authority, changes and reader")
	}
	return &Management{config: config}, nil
}

// Apply authorizes and commits one pipeline creation or same-name replacement.
func (m *Management) Apply(ctx context.Context, c ApplyCommand) (ChangeResult, error) {
	return m.change(ctx, ChangeApply, UpdateCommand{Actor: c.Actor, Scope: c.Scope, Name: c.Name, YAML: c.YAML, CallerKey: c.CallerKey, Content: c.Content})
}

func (m *Management) Update(ctx context.Context, c UpdateCommand) (ChangeResult, error) {
	return m.change(ctx, ChangeUpdate, c)
}

func (m *Management) Delete(ctx context.Context, c DeleteCommand) (ChangeResult, error) {
	return m.change(ctx, ChangeDelete, UpdateCommand{Actor: c.Actor, Scope: c.Scope, PipelineID: c.PipelineID, ExpectedVersion: c.ExpectedVersion, CallerKey: c.CallerKey, Content: c.Content})
}

// Only apply discovers its version by name. Explicit updates and deletes
// always carry the caller's version through the receipt-first commit.
func (m *Management) change(ctx context.Context, kind ChangeKind, c UpdateCommand) (ChangeResult, error) {
	op := authorize.OperationName("pipeline." + kind)
	if err := m.authorize(ctx, c.Actor, op, c.Scope); err != nil {
		return ChangeResult{}, err
	}
	var parsed parsedDocument
	var err error
	if kind != ChangeDelete {
		if err := validatePipelineName(c.Name); err != nil {
			return ChangeResult{}, err
		}
		c.YAML, parsed, err = compileServerDocument(ctx, c.Scope, c.Actor, c.YAML, DefaultLimits, m.config.GitTemplates)
		if err != nil {
			return ChangeResult{}, err
		}
	}
	var current Definition
	if kind == ChangeApply {
		current, err = m.config.Reader.ByName(ctx, c.Scope, c.Name)
	} else {
		current, err = m.config.Reader.Get(ctx, c.Scope, c.PipelineID)
	}
	if err != nil {
		// A missing row is a new apply or a possible lost delete reply.
		if class, _ := fault.ClassOf(err); class != fault.NotFound || kind == ChangeUpdate {
			return ChangeResult{}, err
		}
		current = Definition{}
	} else {
		current, err = withPushProjection(current)
		if err != nil {
			return ChangeResult{}, err
		}
	}
	if kind == ChangeApply {
		c.PipelineID, c.ExpectedVersion = current.ID, current.Version
	}
	if kind == ChangeDelete {
		c.Name = current.Name
	}
	subject := string(c.PipelineID)
	if kind == ChangeApply && subject == "" {
		subject = c.Name
	}
	grant, err := authorize.RegistryRequires(op)
	if err != nil {
		return ChangeResult{}, err
	}
	reads := []authorize.AuthorityRead{
		authorize.NewRead(op, grant, authorize.CheckMembership, c.Scope, c.Actor.ID, "", 0),
		authorize.NewRead(op, grant, authorize.CheckPipelineVersion, c.Scope, c.Actor.ID, string(c.PipelineID), c.ExpectedVersion),
	}
	if !pushEqual(pushOf(current), parsed.push) {
		reads = append(reads, authorize.NewRead(op, grant, authorize.CheckPushServiceAdmin, c.Scope, c.Actor.ID, "", 0))
	}
	now := m.config.Clock.Now()
	record, audit, err := event.CommandRecords(m.config.IDs, c.Scope, c.Actor.ID, string(op), c.CallerKey, c.Content, now, nil)
	if err != nil {
		return ChangeResult{}, err
	}
	envelope, err := event.ShellEvent(m.config.IDs, event.TypeConfigChanged, c.Scope, subject, c.ExpectedVersion+1, c.Actor.ID, now)
	if err != nil {
		return ChangeResult{}, err
	}
	return m.commit(ctx, ChangeUnit{Owner: c.Scope, Kind: kind, PipelineID: c.PipelineID, Name: c.Name, YAML: slices.Clone(c.YAML),
		ExpectedVersion: c.ExpectedVersion, PushTriggers: pushProjection(parsed.push), Receipt: record, Audit: []event.Audit{audit},
		Events: []event.Envelope{envelope}, Authority: reads, PostCommit: []event.PostCommitEffect{event.PublishEffect()}})
}

func (m *Management) authorizeRead(ctx context.Context, actor authorize.Principal, op authorize.OperationName, scope tenancy.Scope) error {
	if err := m.authorize(ctx, actor, op, scope); err != nil {
		return err
	}
	grant, err := authorize.RegistryRequires(op)
	if err != nil {
		return err
	}
	return authorize.ConfirmCurrent(ctx, m.config.Authority, []authorize.AuthorityRead{authorize.NewRead(op, grant, authorize.CheckMembership, scope, actor.ID, "", 0)})
}

// Read authorizes, rechecks current membership and returns one definition.
func (m *Management) Read(ctx context.Context, command ReadCommand) (Definition, error) {
	const operation authorize.OperationName = "pipeline.read"
	if err := m.authorizeRead(ctx, command.Actor, operation, command.Scope); err != nil {
		return Definition{}, err
	}
	current, err := m.config.Reader.Get(ctx, command.Scope, command.PipelineID)
	if err != nil {
		return Definition{}, err
	}
	return withPushProjection(current)
}

// List authorizes, rechecks current membership and returns the scoped
// definitions.
func (m *Management) List(ctx context.Context, command ListCommand) ([]Definition, error) {
	const operation authorize.OperationName = "pipeline.list"
	if err := m.authorizeRead(ctx, command.Actor, operation, command.Scope); err != nil {
		return nil, err
	}
	definitions, err := m.config.Reader.List(ctx, command.Scope)
	if err != nil {
		return nil, err
	}
	for index := range definitions {
		projected, err := withPushProjection(definitions[index])
		if err != nil {
			return nil, err
		}
		definitions[index] = projected
	}
	return definitions, nil
}

// Render authorizes read access in scope, rechecks current membership, expands
// compile-time templates (`kodema/*@v1` and authorized `git://`), validates
// the resulting flat pipeline, and returns canonical YAML without persisting
// anything. Plain pipelines without `uses:` return exact input bytes.
func (m *Management) Render(ctx context.Context, command RenderCommand) ([]byte, error) {
	const operation authorize.OperationName = "pipeline.read"
	if err := m.authorizeRead(ctx, command.Actor, operation, command.Scope); err != nil {
		return nil, err
	}
	canonicalYAML, _, err := compileServerDocument(ctx, command.Scope, command.Actor, command.YAML, DefaultLimits, m.config.GitTemplates)
	if err != nil {
		return nil, err
	}
	return canonicalYAML, nil
}

func (m *Management) commit(ctx context.Context, unit ChangeUnit) (ChangeResult, error) {
	// A pipeline-version read is enforced atomically by the change port after
	// its receipt-first replay check. Confirming it here would reject a
	// lost-response retry whose committed write already advanced the version,
	// so the replay would never be reached. Current membership (and the push
	// grant) are still rechecked before the port is invoked.
	if err := authorize.ConfirmCurrent(ctx, m.config.Authority, preCommitReads(unit.Authority)); err != nil {
		return ChangeResult{}, err
	}
	// Pre-validate referenced on.push services when a ServiceReader is supplied,
	// but never let an invalid_input refusal mask a receipt-first replay: the
	// service may have been disabled or modified after this exact change
	// committed and its response was lost. A non-invalid_input read fault still
	// fails closed immediately; an invalid_input refusal is deferred until the
	// receipt-first change port observes the unit, which enforces the same check
	// and pins the services row atomically on fresh commits.
	var invalidPushService error
	if unit.Kind == ChangeApply || unit.Kind == ChangeUpdate {
		for _, trigger := range unit.PushTriggers {
			if err := m.validatePushService(ctx, unit.Owner, trigger.Service); err != nil {
				if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
					return ChangeResult{}, err
				}
				invalidPushService = err
				break
			}
		}
	}
	result, err := m.config.Changes.Change(ctx, unit)
	if err != nil {
		if invalidPushService != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return ChangeResult{}, invalidPushService
			}
		}
		return ChangeResult{}, err
	}
	return result, nil
}

// validatePushService verifies that an on.push pipeline's automatic-start
// service exists in project or tenant scope, is enabled and holds the engineer
// role required to start executions on push. Failing fast here prevents silent
// push-trigger drops at runtime.
func (m *Management) validatePushService(ctx context.Context, scope tenancy.Scope, serviceID service.ServiceID) error {
	if m.config.Services == nil {
		return nil
	}
	account, err := m.config.Services.ReadService(ctx, service.ServiceReadRequest{
		Scope:     scope,
		ServiceID: serviceID,
	})
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound && scope.ProjectScoped() {
			account, err = m.config.Services.ReadService(ctx, service.ServiceReadRequest{
				Scope:     tenancy.Scope{TenantID: scope.TenantID},
				ServiceID: serviceID,
			})
		}
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
				return fault.New(fault.InvalidInput, fmt.Sprintf("on.push service %q does not exist in scope", serviceID))
			}
			return err
		}
	}
	if account.State != service.StateEnabled {
		return fault.New(fault.InvalidInput, fmt.Sprintf("on.push service %q is disabled; enable it before binding an on.push trigger", serviceID))
	}
	if !slices.Contains(tenancy.AssignableServiceRoles(account.Roles), tenancy.RoleEngineer) {
		return fault.New(fault.InvalidInput, fmt.Sprintf("on.push service %q does not hold the %q role required to start executions on push", serviceID, tenancy.RoleEngineer))
	}
	return nil
}

// preCommitReads drops versioned reads that the change port must observe inside
// its atomic unit. Everything else is confirmed against current authority
// before the commit is attempted.
func preCommitReads(reads []authorize.AuthorityRead) []authorize.AuthorityRead {
	filtered := make([]authorize.AuthorityRead, 0, len(reads))
	for _, read := range reads {
		if read.Check == authorize.CheckPipelineVersion {
			continue
		}
		filtered = append(filtered, read)
	}
	return filtered
}

func (m *Management) authorize(ctx context.Context, actor authorize.Principal, operation authorize.OperationName, scope tenancy.Scope) error {
	if !actor.Scope.Contains(scope) {
		return fault.New(fault.Forbidden, "actor scope does not match command scope")
	}
	decision, err := m.config.Authorizer.Authorize(ctx, actor, operation, scope)
	if err != nil {
		return err
	}
	if decision != authorize.DecisionAllow {
		return fault.New(fault.Forbidden, fmt.Sprintf("principal is not authorized for %q", operation))
	}
	return nil
}

func validatePipelineName(name string) error {
	if name == "" || len(name) > id.MaxIDLength || name == "." || name == ".." {
		return fault.New(fault.InvalidInput, fmt.Sprintf("pipeline name %q is invalid", name))
	}
	for index := 0; index < len(name); index++ {
		character := name[index]
		switch {
		case character >= 'a' && character <= 'z':
		case character >= 'A' && character <= 'Z':
		case character >= '0' && character <= '9':
		case character == '-', character == '_', character == '.':
		default:
			return fault.New(fault.InvalidInput, fmt.Sprintf("pipeline name %q is invalid", name))
		}
	}
	return nil
}

func pushEqual(left, right *PushTrigger) bool {
	return left == right || left != nil && right != nil && left.Repository == right.Repository && left.Service == right.Service && slices.Equal(left.Refs, right.Refs)
}

// pushOf returns the single effective push trigger a definition carries: the
// semantic Push form when a reader populated it, otherwise the first entry of
// the persisted PushTriggers projection.
func pushOf(definition Definition) *PushTrigger {
	if definition.Push != nil {
		return definition.Push
	}
	if len(definition.PushTriggers) == 0 {
		return nil
	}
	trigger := definition.PushTriggers[0]
	return &trigger
}

// pushProjection maps one validated on.push trigger to the persisted
// projection. It copies the exact refs in declaration order so neither the
// change unit nor a read definition aliases the decoded document.
func pushProjection(push *PushTrigger) []PushTrigger {
	if push == nil {
		return nil
	}
	return clonePushTriggers([]PushTrigger{*push})
}

func clonePushTriggers(triggers []PushTrigger) []PushTrigger {
	cloned := slices.Clone(triggers)
	for i := range cloned {
		cloned[i].Refs = slices.Clone(triggers[i].Refs)
	}
	return cloned
}

// withPushProjection fills the validated on.push projection on a definition a
// reader returned. A reader may expose the semantic Push form or the persisted
// PushTriggers column; when it exposes neither, the exact admitted YAML bytes
// are decoded with the same validation admission applies so every caller sees
// one deterministic projection. The projection is always a copy; the reader's
// Push form, when present, is left untouched.
func withPushProjection(definition Definition) (Definition, error) {
	if len(definition.PushTriggers) > 0 {
		definition.PushTriggers = clonePushTriggers(definition.PushTriggers)
		return definition, nil
	}
	if definition.Push != nil {
		definition.PushTriggers = pushProjection(definition.Push)
		return definition, nil
	}
	if len(definition.YAML) == 0 {
		return definition, nil
	}
	parsed, err := decodeDocument(definition.YAML, DefaultLimits)
	if err != nil {
		return Definition{}, err
	}
	definition.PushTriggers = pushProjection(parsed.push)
	return definition, nil
}
