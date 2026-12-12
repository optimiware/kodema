package opsapp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"sync"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// ExecutionFactsReader reads the current admitted execution facts of one
// execution identity. The real implementation is the platform store adapter.
//
// Permission is the reader's validity marker: ExecNone means the execution is
// not running, its current action is not a running container action, its
// deadline has passed, or its scope does not match. Any other permission means
// the facts are current. Ownership replaces that marker with the single
// permission the registry operation requires, so the reader never has to guess
// which operation is being called.
type ExecutionFactsReader interface {
	ReadExecution(context.Context, id.ExecutionID) (authorize.AdmittedExecution, error)
}

// ExecutionPermissionSource returns the single permission one registry
// operation requires. Composition derives it from the registry; a test
// may supply a closed subset. It never widens and never reads a request field.
type ExecutionPermissionSource interface {
	Permission(authorize.OperationName) (authorize.ExecutionPermission, error)
}

// RegistryPermissions is the registry-derived permission source: each
// operation's declared execution permission, or ExecNone when the operation is
// not executable.
type RegistryPermissions struct{}

// Permission returns the operation's declared execution permission.
func (RegistryPermissions) Permission(name authorize.OperationName) (authorize.ExecutionPermission, error) {
	operation, ok := authorize.LookupOperation(name)
	if !ok {
		return authorize.ExecNone, fault.New(fault.InvalidInput, "operation is not registered")
	}
	return operation.Requires.Execution, nil
}

// Ownership is the one ownership boundary the router has: it resolves the
// scope/targets of one call and admits an execution principal's current
// authority. Both methods run on the same router invocation, so the resolver
// records the operation for the request-local context value and the authority
// port consumes it. The record is removed as soon as it is read, so no call can
// observe another call's operation.
//
// The map is keyed by the context value the router passes to both ports. A
// transport context is a per-request value (an HTTP or JSON-RPC request
// context); a non-comparable context cannot be keyed, and admission then fails
// closed instead of guessing.
type Ownership struct {
	executions  ExecutionFactsReader
	permissions ExecutionPermissionSource
	scanner     store.Scanner

	mu      sync.Mutex
	pending map[context.Context]authorize.OperationName
}

// NewOwnership builds the scope resolver and execution authority.
func NewOwnership(executions ExecutionFactsReader, permissions ExecutionPermissionSource, scanner store.Scanner) (*Ownership, error) {
	if executions == nil {
		return nil, fault.New(fault.InvalidInput, "ownership requires an execution facts reader")
	}
	if permissions == nil {
		return nil, fault.New(fault.InvalidInput, "ownership requires an execution permission source")
	}
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "ownership requires a scanner")
	}
	return &Ownership{
		executions:  executions,
		permissions: permissions,
		scanner:     scanner,
		pending:     make(map[context.Context]authorize.OperationName),
	}, nil
}

// Resolve implements the ops.ScopeResolver scope rule.
func (ownership *Ownership) Resolve(ctx context.Context, principal authorize.Principal, call ops.Call) (ops.Resolution, error) {
	operation, ok := authorize.LookupOperation(call.Operation)
	if !ok {
		return ops.Resolution{}, fault.New(fault.InvalidInput, "operation is not registered")
	}
	targets := make(map[string]string, len(call.Params))
	maps.Copy(targets, call.Params)

	// Every identity-scope field the route table names is read from the
	// REST route parameter or, for MCP, from the same canonical input field.
	// A foreign tenant or project is uniformly not_found before any handler,
	// authorization or store read can reveal that the scope exists.
	tenant := identityTarget(call, targets, "tenant")
	if tenant != "" && tenant != string(principal.Scope.TenantID) {
		return ops.Resolution{}, fault.New(fault.NotFound, "tenant is not visible")
	}
	project := identityTarget(call, targets, "project")
	if principal.Scope.ProjectScoped() && project != "" && project != string(principal.Scope.ProjectID) {
		return ops.Resolution{}, fault.New(fault.NotFound, "project is not visible")
	}
	var scope tenancy.Scope
	switch operation.Scope {
	case authorize.ScopeTenant:
		// A tenant operation is resolved inside the credential's own tenant. A
		// tenant operation may still address one project (the membership and
		// project administration routes); the handler applies it explicitly.
		scope = tenancy.Scope{TenantID: principal.Scope.TenantID}
	case authorize.ScopeProject:
		switch {
		case (call.Operation == "service.create" || call.Operation == "service.list" ||
			call.Operation == "secret.metadata.list" || call.Operation == "secret.metadata.read" ||
			call.Operation == "secret.write" || call.Operation == "secret.delete") && project == "":
			// Omitting project_id on service.create/service.list or secret.*
			// targets tenant-scoped resources. Resolving to tenant scope before
			// falling back to principal.Scope guarantees project-scoped
			// principals are denied 403 rather than silently scoped to their
			// project.
			scope = tenancy.Scope{TenantID: principal.Scope.TenantID}
		case principal.Scope.ProjectScoped():
			scope = principal.Scope
		case project != "":
			scope = tenancy.Scope{TenantID: principal.Scope.TenantID, ProjectID: id.ProjectID(project)}
		default:
			resolved, err := ownership.resolveResourceScope(ctx, principal, operation, call, targets)
			if err != nil {
				return ops.Resolution{}, err
			}
			scope = resolved
		}
	default:
		return ops.Resolution{}, fault.New(fault.InternalFailure, "operation has an unknown scope kind")
	}

	if principal.Kind == identity.KindExecution {
		ownership.bind(ctx, operation.Name)
	}
	return ops.Resolution{Scope: scope, Targets: targets}, nil
}

// Admit implements ops.ExecutionAuthority. It consumes the request-local
// operation record the resolver bound, reads the current execution facts and
// replaces the reader's validity marker with the registry permission. An
// execution principal is never admitted without a bound operation, so a
// missing record fails closed.
func (ownership *Ownership) Admit(ctx context.Context, principal authorize.Principal) (authorize.AdmittedExecution, error) {
	operation, ok := ownership.take(ctx)
	if !ok {
		return authorize.AdmittedExecution{}, fault.New(fault.Forbidden,
			"execution admission has no request-local operation")
	}
	admitted, err := ownership.executions.ReadExecution(ctx, principal.ExecutionID)
	if err != nil {
		return authorize.AdmittedExecution{}, err
	}
	if admitted.Permission == authorize.ExecNone {
		// The reader refused the current facts; AuthorizeExecution denies on
		// the marker without the adapter inventing a permission.
		return admitted, nil
	}
	permission, err := ownership.permissions.Permission(operation)
	if err != nil {
		return authorize.AdmittedExecution{}, err
	}
	admitted.Permission = permission
	return admitted, nil
}

// bind records the operation of one execution-principal request.
func (ownership *Ownership) bind(ctx context.Context, name authorize.OperationName) {
	if !keyable(ctx) {
		return
	}
	ownership.mu.Lock()
	defer ownership.mu.Unlock()
	ownership.pending[ctx] = name
}

// take removes and returns the operation bound to the request context.
func (ownership *Ownership) take(ctx context.Context) (authorize.OperationName, bool) {
	if !keyable(ctx) {
		return "", false
	}
	ownership.mu.Lock()
	defer ownership.mu.Unlock()
	name, ok := ownership.pending[ctx]
	if ok {
		delete(ownership.pending, ctx)
	}
	return name, ok
}

// keyable reports whether a context value can be used as a map key.
func keyable(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	return reflect.TypeOf(ctx).Comparable()
}

// resourceTargetSpec pairs an ID-only route parameter with the project-owned
// table that stores that resource.
type resourceTargetSpec struct {
	param string
	table string
}

// resourceTargetSpecs lists every project-owned resource family addressed by
// resource ID without a `{project}` route parameter.
var resourceTargetSpecs = [...]resourceTargetSpec{
	{param: "execution", table: "executions"},
	{param: "thread", table: "threads"},
	{param: "turn", table: "turns"},
	{param: "service", table: "services"},
	{param: "binding", table: "resource_bindings"},
}

// resolveResourceScope resolves the owning project of an ID-addressed project
// operation invoked by a tenant-wide principal (for example, a human OIDC login
// session, a tenant-admin token, or a tenant-scoped enforcing service).
// Operations that name neither a project nor a project-owned resource are still
// refused rather than widened to the tenant.
func (ownership *Ownership) resolveResourceScope(
	ctx context.Context,
	principal authorize.Principal,
	operation authorize.Operation,
	call ops.Call,
	targets map[string]string,
) (tenancy.Scope, error) {
	if call.Operation == "actor.verify" || call.Operation == "resource.report" {
		return ownership.resolveEnforcingBindingProject(ctx, principal, operation, call)
	}
	table, paramName, resourceID, hasResourceTarget := resourceRouteTarget(call, targets)
	if !hasResourceTarget {
		return tenancy.Scope{}, fault.New(fault.InvalidInput,
			"a tenant-wide principal must name the project of the operation")
	}
	if resourceID == "" {
		return tenancy.Scope{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("operation requires route parameter %q", paramName))
	}
	return ownership.resolveResourceProject(ctx, principal, table, resourceID)
}

// resolveEnforcingBindingProject resolves the owning project of an
// actor.verify or resource.report call invoked by a tenant-scoped enforcing
// service. It validates resource_id syntactically first, immediately refuses
// non-service or unauthorized principals with forbidden before touching the
// store (preventing any existence oracle), and scans only projects in the
// calling service's own tenant for a resource_bindings row matching
// (resource_id, service_id = principal.ID). Unknown, foreign or unbound
// resources all return uniform not_found.
func (ownership *Ownership) resolveEnforcingBindingProject(
	ctx context.Context,
	principal authorize.Principal,
	operation authorize.Operation,
	call ops.Call,
) (tenancy.Scope, error) {
	resourceID, ok := jsonField(call.Request.Input, "resource_id")
	if !ok || !id.Valid(resourceID) {
		return tenancy.Scope{}, fault.New(fault.InvalidInput,
			"operation requires a valid resource_id")
	}
	if principal.Kind != identity.KindService || !principal.Enabled || !operation.Requires.Allows(principal) {
		return tenancy.Scope{}, fault.New(fault.Forbidden,
			fmt.Sprintf("principal %q is not authorized for operation %q", principal.ID, call.Operation))
	}
	tenantScope := tenancy.Scope{TenantID: principal.Scope.TenantID}
	if err := tenantScope.Validate(); err != nil {
		return tenancy.Scope{}, err
	}
	var after string
	for {
		page, err := ownership.scanner.Query(ctx, tenantScope, store.ScanQuery{
			Table:   "projects",
			OrderBy: []store.Order{{Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return tenancy.Scope{}, err
		}
		for _, row := range page.Rows {
			projectID, err := scanRowString(row, "id")
			if err != nil {
				return tenancy.Scope{}, err
			}
			projectScope := tenancy.Scope{
				TenantID:  tenantScope.TenantID,
				ProjectID: id.ProjectID(projectID),
			}
			bindingPage, err := ownership.scanner.Query(ctx, projectScope, store.ScanQuery{
				Table: "resource_bindings",
				Equals: map[string]any{
					"resource_id": resourceID,
					"service_id":  string(principal.ID),
				},
				OrderBy: []store.Order{{Column: "id"}},
				Limit:   1,
			})
			if err != nil {
				return tenancy.Scope{}, err
			}
			if len(bindingPage.Rows) > 0 {
				return projectScope, nil
			}
		}
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	return tenancy.Scope{}, fault.New(fault.NotFound, "resource is not visible")
}

// resourceRouteTarget reports whether call addresses one of the ID-only
// project-owned resource families and extracts its resource ID from the REST
// route parameter or canonical MCP input field.
func resourceRouteTarget(call ops.Call, targets map[string]string) (table, paramName, resourceID string, ok bool) {
	codec, exists := codecs[call.Operation]
	if !exists {
		return "", "", "", false
	}
	for _, spec := range resourceTargetSpecs {
		for _, param := range codec.RouteParams {
			if param.Name != spec.param {
				continue
			}
			return spec.table, spec.param, identityTarget(call, targets, spec.param), true
		}
	}
	return "", "", "", false
}

// resolveResourceProject looks up the project in principal.Scope.TenantID that
// owns (table, resourceID).
//
// A tenant-wide principal with tenant-wide roles (such as a tenant admin) has
// visibility across every project in its tenant. A tenant-scoped human without
// tenant-wide roles (such as an OIDC login session) only has visibility into
// projects where it currently holds a project membership row. Scanning only
// visible projects ensures a resource in another project or another tenant is
// uniformly not_found and never reveals project or resource existence; a
// zero-membership OIDC user is refused as unauthenticated.
func (ownership *Ownership) resolveResourceProject(
	ctx context.Context,
	principal authorize.Principal,
	table, resourceID string,
) (tenancy.Scope, error) {
	tenantScope := tenancy.Scope{TenantID: principal.Scope.TenantID}
	if err := tenantScope.Validate(); err != nil {
		return tenancy.Scope{}, err
	}
	tenantWideAccess := len(principal.Roles) > 0
	if table == "services" && tenantWideAccess {
		found, err := resourceExistsInScope(ctx, ownership.scanner, tenantScope, table, resourceID)
		if err != nil {
			return tenancy.Scope{}, err
		}
		if found {
			return tenantScope, nil
		}
	}
	hasAnyProjectMembership := false

	var after string
	for {
		page, err := ownership.scanner.Query(ctx, tenantScope, store.ScanQuery{
			Table:   "projects",
			OrderBy: []store.Order{{Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return tenancy.Scope{}, err
		}
		for _, row := range page.Rows {
			projectID, err := scanRowString(row, "id")
			if err != nil {
				return tenancy.Scope{}, err
			}
			projectScope := tenancy.Scope{
				TenantID:  tenantScope.TenantID,
				ProjectID: id.ProjectID(projectID),
			}
			if !tenantWideAccess {
				roles, found, err := scanPrincipalMembershipRoles(ctx, ownership.scanner, projectScope, principal.ID)
				if err != nil {
					return tenancy.Scope{}, err
				}
				if !found || len(roles) == 0 {
					continue
				}
				hasAnyProjectMembership = true
			}
			found, err := resourceExistsInScope(ctx, ownership.scanner, projectScope, table, resourceID)
			if err != nil {
				return tenancy.Scope{}, err
			}
			if found {
				return projectScope, nil
			}
		}
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	if !tenantWideAccess && !hasAnyProjectMembership {
		return tenancy.Scope{}, fault.New(fault.Unauthenticated, "presented credential is invalid")
	}
	return tenancy.Scope{}, fault.New(fault.NotFound, "resource is not visible")
}

// resourceExistsInScope reports whether a row with id=resourceID exists in
// table inside the exact scope (project scope, or tenant scope for nullable
// project tables such as services).
func resourceExistsInScope(
	ctx context.Context,
	scanner store.Scanner,
	scope tenancy.Scope,
	table, resourceID string,
) (bool, error) {
	page, err := scanner.Query(ctx, scope, store.ScanQuery{
		Table:   table,
		Equals:  map[string]any{"id": resourceID},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return false, err
	}
	return len(page.Rows) > 0, nil
}

// identityTarget returns one identity-scope value the operation's route
// table names: the REST route parameter when the edge supplied it, otherwise the
// canonical MCP input field. It never invents a field name; an operation whose
// route table does not name the identity returns "".
func identityTarget(call ops.Call, targets map[string]string, name string) string {
	if value := targets[name]; value != "" {
		return value
	}
	return routeFieldFromInput(call, name)
}

// routeFieldFromInput reads one route-derived field a MCP caller supplied in the
// request input. The field name comes from the operation's RouteParams
// table, so the REST route and the MCP input always name the same identity.
func routeFieldFromInput(call ops.Call, name string) string {
	codec, ok := codecs[call.Operation]
	if !ok {
		return ""
	}
	var field string
	for _, param := range codec.RouteParams {
		if param.Name == name {
			field = param.Field
			break
		}
	}
	if field == "" {
		return ""
	}
	value, ok := jsonField(call.Request.Input, field)
	if !ok {
		return ""
	}
	return value
}

// jsonField reads one dotted JSON field path from a raw JSON object.
func jsonField(raw json.RawMessage, path string) (string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}
	var current any
	if err := json.Unmarshal(trimmed, &current); err != nil {
		return "", false
	}
	segments := splitPath(path)
	for index, segment := range segments {
		object, ok := current.(map[string]any)
		if !ok {
			return "", false
		}
		current, ok = object[segment]
		if !ok {
			return "", false
		}
		if index == len(segments)-1 {
			value, ok := current.(string)
			return value, ok
		}
	}
	return "", false
}

// splitPath splits a dotted JSON field path.
func splitPath(path string) []string {
	var segments []string
	start := 0
	for index := 0; index <= len(path); index++ {
		if index == len(path) || path[index] == '.' {
			if index > start {
				segments = append(segments, path[start:index])
			}
			start = index + 1
		}
	}
	return segments
}
