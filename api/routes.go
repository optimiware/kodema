package api

import "strings"

// Project endpoints outside the RPC table match raw, non-empty path segments.
// ID validation and visibility checks belong after authentication.
func parseProjectPath(path, suffix string) (string, bool) {
	path, ok := strings.CutPrefix(path, "/api/v1/projects/")
	if !ok {
		return "", false
	}
	project, ok := strings.CutSuffix(path, suffix)
	if !ok || project == "" || strings.ContainsAny(project, "/?#* ") {
		return "", false
	}
	return project, true
}

// routeSpec is one registry row: the operation name and its one REST binding.
// The MCP tool name is the underscore-sanitized operation name and both schema
// names are derived, so a single table keeps the REST and MCP inventories in
// parity with the Shell operation registry.
type routeSpec struct {
	operation string
	method    Method
	path      string
}

// routeSpecs is the route inventory: exactly the 66 registered operations,
// one method/path and one MCP tool each. The six product-fixed S08 endpoints
// appear verbatim.
var routeSpecs = []routeSpec{
	// Tenant, project and membership administration.
	{"tenant.create", MethodPost, "/api/v1/tenants"},
	{"tenant.rotate_key", MethodPost, "/api/v1/tenants/{tenant}/rotate-key"},
	{"project.create", MethodPost, "/api/v1/tenants/{tenant}/projects"},
	{"project.update", MethodPatch, "/api/v1/projects/{project}"},
	{"project.list", MethodGet, "/api/v1/tenants/{tenant}/projects"},
	{OperationCodingDefaultsRead, MethodGet, "/api/v1/projects/{project}/coding-defaults"},
	{OperationCodingDefaultsSet, MethodPut, "/api/v1/projects/{project}/coding-defaults"},
	{OperationCodingDefaultsClear, MethodDelete, "/api/v1/projects/{project}/coding-defaults"},
	{"membership.grant", MethodPut, "/api/v1/projects/{project}/memberships/{principal}"},
	{"membership.revoke", MethodDelete, "/api/v1/projects/{project}/memberships/{principal}"},
	{"membership.list", MethodGet, "/api/v1/projects/{project}/memberships"},
	{"principal.whoami", MethodGet, "/api/v1/whoami"},

	// Resource bindings and managed Git repositories.
	{"resource.binding.register", MethodPost, "/api/v1/projects/{project}/bindings"},
	{"resource.binding.update", MethodPatch, "/api/v1/bindings/{binding}"},
	{"resource.binding.delete", MethodDelete, "/api/v1/bindings/{binding}"},
	{"resource.binding.read", MethodGet, "/api/v1/bindings/{binding}"},
	{"resource.binding.list", MethodGet, "/api/v1/projects/{project}/bindings"},
	{"repository.create", MethodPost, "/api/v1/projects/{project}/repositories"},
	{"repository.list", MethodGet, "/api/v1/projects/{project}/repositories"},
	{"repository.grant", MethodPost, "/api/v1/projects/{project}/repositories/grant"},
	{"repository.protect", MethodPost, "/api/v1/projects/{project}/repositories/protect"},

	// Pipelines and immutable execution start.
	{"pipeline.apply", MethodPut, "/api/v1/projects/{project}/pipelines/{pipeline}"},
	{"pipeline.read", MethodGet, "/api/v1/projects/{project}/pipelines/{pipeline}"},
	{"pipeline.list", MethodGet, "/api/v1/projects/{project}/pipelines"},
	{"pipeline.update", MethodPatch, "/api/v1/projects/{project}/pipelines/{pipeline}"},
	{"pipeline.delete", MethodDelete, "/api/v1/projects/{project}/pipelines/{pipeline}"},
	{"pipeline.start", MethodPost, "/api/v1/projects/{project}/pipelines/{pipeline}/start"},

	// Secret metadata and writes.
	{"secret.metadata.read", MethodGet, "/api/v1/projects/{project}/secrets/{secret}"},
	{"secret.metadata.list", MethodGet, "/api/v1/projects/{project}/secrets"},
	{"secret.write", MethodPut, "/api/v1/projects/{project}/secrets/{secret}"},
	{"secret.delete", MethodDelete, "/api/v1/projects/{project}/secrets/{secret}"},

	// Service accounts and credential lifecycle.
	{"service.create", MethodPost, "/api/v1/projects/{project}/services"},
	{"service.list", MethodGet, "/api/v1/projects/{project}/services"},
	{"service.update", MethodPatch, "/api/v1/services/{service}"},
	{"service.enable", MethodPost, "/api/v1/services/{service}/enable"},
	{"service.disable", MethodPost, "/api/v1/services/{service}/disable"},
	{"service.credential.issue", MethodPost, "/api/v1/services/{service}/credentials"},
	{"service.credential.rotate", MethodPost, "/api/v1/services/{service}/credentials/rotate"},
	{"service.credential.revoke", MethodDelete, "/api/v1/services/{service}/credentials"},

	// Tasks and conversation handoffs.
	{"thread.create", MethodPost, "/api/v1/projects/{project}/threads"},
	{"thread.read", MethodGet, "/api/v1/threads/{thread}"},
	{"thread.list", MethodGet, "/api/v1/projects/{project}/threads"},
	{"thread.edit", MethodPatch, "/api/v1/threads/{thread}"},
	{"thread.comment", MethodPost, "/api/v1/threads/{thread}/comments"},
	{"thread.select_pipeline", MethodPut, "/api/v1/threads/{thread}/pipeline"},
	{"thread.start", MethodPost, "/api/v1/threads/{thread}/start"},
	{"thread.restart", MethodPost, "/api/v1/threads/{thread}/restart"},
	{OperationAdoptRevision, MethodPost, "/api/v1/threads/{thread}/adopt-revision"},
	{OperationResetRevision, MethodPost, "/api/v1/threads/{thread}/reset-revision"},
	{"thread.create_and_start", MethodPost, "/api/v1/projects/{project}/threads/create-and-start"},
	{"thread.ask", MethodPost, "/api/v1/threads/{thread}/ask"},
	{"thread.reply", MethodPost, "/api/v1/threads/{thread}/reply"},
	{"thread.cancel", MethodPost, "/api/v1/threads/{thread}/cancel"},
	{"thread.complete", MethodPost, "/api/v1/threads/{thread}/complete"},
	{"thread.history", MethodGet, "/api/v1/threads/{thread}/history"},
	{"thread.inbox", MethodGet, "/api/v1/projects/{project}/inbox"},

	// Disposable read-only agent turns rooted in threads.
	{"turn.list", MethodGet, "/api/v1/threads/{thread}/turns"},
	{"turn.read", MethodGet, "/api/v1/turns/{turn}"},
	{"turn.claim", MethodPost, "/api/v1/turns/{turn}/claim"},
	{"turn.heartbeat", MethodPost, "/api/v1/turns/{turn}/heartbeat"},
	{"turn.complete", MethodPost, "/api/v1/turns/{turn}/complete"},
	{"turn.fail", MethodPost, "/api/v1/turns/{turn}/fail"},
	{"turn.cancel", MethodPost, "/api/v1/turns/{turn}/cancel"},
	{"turn.control", MethodPost, "/api/v1/turns/{turn}/control"},

	// Executions, outputs, request resolution and retained logs.
	{"execution.inspect", MethodGet, "/api/v1/executions/{execution}"},
	{"execution.list", MethodGet, "/api/v1/projects/{project}/executions"},
	{"execution.cancel", MethodPost, "/api/v1/executions/{execution}/cancel"},
	{"execution.action.outputs", MethodPut, "/api/v1/executions/{execution}/actions/{action}/outputs"},
	{"execution.request.resolve", MethodPost, "/api/v1/executions/{execution}/actions/{action}/resolve"},
	{"execution.logs.read", MethodGet, "/api/v1/executions/{execution}/logs"},

	// Verification and verified resource reports.
	{"actor.verify", MethodPost, "/api/v1/verify"},
	{"resource.report", MethodPost, "/api/v1/reports"},

	// Custom events and authorized reads/subscriptions.
	{"event.publish", MethodPost, "/api/v1/projects/{project}/events"},
	{"event.read", MethodGet, "/api/v1/projects/{project}/events"},
	{"event.subscribe", MethodPost, "/api/v1/projects/{project}/events/subscribe"},

	// Optional model/tool surfaces.
	{"model.invoke", MethodPost, "/api/v1/projects/{project}/models/{model}/invoke"},
	{"tool.invoke", MethodPost, "/api/v1/projects/{project}/tools/{tool}/invoke"},

	// Project-scoped, content-addressed immutable KV store.
	{"kv.put", MethodPost, "/api/v1/projects/{project}/kv"},
	{"kv.get", MethodGet, "/api/v1/projects/{project}/kv/{key}"},
}

// alternateRouteSpecs is the additive second REST binding of an operation. An
// alternate is a second binding, never a second operation: it keeps the
// operation name, MCP tool and schema names, and api.Routes() stays exactly the
// 66 canonical operations.
var alternateRouteSpecs = []routeSpec{
	// pipeline.start accepts inline YAML on a thread-free executions route; the
	// canonical stored-pipeline route is unchanged.
	{"pipeline.start", MethodPost, "/api/v1/projects/{project}/executions"},
	// project.create and project.list default tenant_id from the authenticated
	// caller when invoked without a tenant path segment.
	{"project.create", MethodPost, "/api/v1/projects"},
	{"project.list", MethodGet, "/api/v1/projects"},
	// membership.grant, membership.revoke and membership.list omit the project
	// path segment when administering or listing tenant-wide memberships.
	{"membership.grant", MethodPut, "/api/v1/memberships/{principal}"},
	{"membership.revoke", MethodDelete, "/api/v1/memberships/{principal}"},
	{"membership.list", MethodGet, "/api/v1/memberships"},
	// service.create and service.list omit the project path segment when
	// creating or listing tenant-scoped service accounts.
	{"service.create", MethodPost, "/api/v1/services"},
	{"service.list", MethodGet, "/api/v1/services"},
	// secret.* omit the project path segment when managing tenant-wide secrets.
	{"secret.metadata.list", MethodGet, "/api/v1/secrets"},
	{"secret.metadata.read", MethodGet, "/api/v1/secrets/{secret}"},
	{"secret.write", MethodPut, "/api/v1/secrets/{secret}"},
	{"secret.delete", MethodDelete, "/api/v1/secrets/{secret}"},
}

// routes is the derived immutable canonical route table.
var routes = buildRoutes(routeSpecs)

// alternateRoutes is the derived immutable alternate binding table.
var alternateRoutes = buildRoutes(alternateRouteSpecs)

// allRoutes is the canonical table followed by the alternate bindings. Matching
// searches both; LookupRoute and Routes expose only the canonical table.
var allRoutes = func() []Route {
	out := make([]Route, 0, len(routes)+len(alternateRoutes))
	out = append(out, routes...)
	out = append(out, alternateRoutes...)
	return out
}()

// routesByOperation indexes the canonical table by operation name.
var routesByOperation = func() map[string]Route {
	byOperation := make(map[string]Route, len(routes))
	for _, route := range routes {
		byOperation[route.Operation] = route
	}
	return byOperation
}()

// mcpToolOperations maps both the advertised underscore MCP tool name and the
// canonical dotted operation name back to the canonical operation name.
var mcpToolOperations = func() map[string]string {
	byName := make(map[string]string, len(routes)*2)
	for _, route := range routes {
		byName[route.Operation] = route.Operation
		byName[route.MCPTool] = route.Operation
	}
	return byName
}()

// buildRoutes derives each route's MCP tool and schema names from its
// operation name.
func buildRoutes(specs []routeSpec) []Route {
	out := make([]Route, len(specs))
	for index, spec := range specs {
		out[index] = Route{
			Operation:    spec.operation,
			Method:       spec.method,
			Path:         spec.path,
			MCPTool:      strings.ReplaceAll(spec.operation, ".", "_"),
			InputSchema:  spec.operation + ".input.v1",
			ResultSchema: spec.operation + ".result.v1",
		}
	}
	return out
}

// MCPToolOperationName resolves either an advertised underscore MCP tool name
// (such as "thread_create_and_start") or a canonical dotted operation name (such
// as "thread.create_and_start") to the canonical operation name. Unknown and
// empty names report false.
func MCPToolOperationName(name string) (string, bool) {
	operation, ok := mcpToolOperations[name]
	return operation, ok
}

// Routes returns every canonical route in declaration order. Alternate
// bindings are exposed separately by AlternateRoutes.
func Routes() []Route {
	return append([]Route(nil), routes...)
}

// AlternateRoutes returns the additive second REST bindings. The slice is a
// copy; callers cannot mutate the table.
func AlternateRoutes() []Route {
	return append([]Route(nil), alternateRoutes...)
}

// LookupRoute returns the canonical route for an operation name. Unknown and
// empty names are refused; a resource operation is never a public route.
func LookupRoute(operation string) (Route, bool) {
	route, ok := routesByOperation[operation]
	return route, ok
}

// Match resolves one concrete method/path to its declared route and extracts
// the path parameters. Both the canonical table and the alternate bindings are
// searched. A trailing slash, a query or fragment, a glob, an invalid method or
// an unknown path refuses. The most literal matching route wins so a literal
// segment is never captured as another route's parameter.
func Match(method Method, path string) (Route, map[string]string, bool) {
	if !method.Valid() || !validMatchPath(path) {
		return Route{}, nil, false
	}
	segments := splitPath(path)
	var best Route
	bestParams := map[string]string(nil)
	bestLiteral := -1
	for _, route := range allRoutes {
		if route.Method != method {
			continue
		}
		params, literal, ok := matchPath(route.Path, segments)
		if !ok {
			continue
		}
		if literal > bestLiteral {
			best = route
			bestParams = params
			bestLiteral = literal
		}
	}
	if bestLiteral < 0 {
		return Route{}, nil, false
	}
	return best, bestParams, true
}

// validMatchPath checks the concrete request path syntax.
func validMatchPath(path string) bool {
	if path == "" || !strings.HasPrefix(path, "/") {
		return false
	}
	if strings.HasSuffix(path, "/") {
		return false
	}
	if strings.ContainsAny(path, "?#* ") {
		return false
	}
	for _, segment := range splitPath(path) {
		if segment == "" {
			return false
		}
	}
	return true
}

// splitPath splits an absolute path into non-empty segments.
func splitPath(path string) []string {
	return strings.Split(strings.TrimPrefix(path, "/"), "/")
}

// matchPath matches one route template against concrete segments. It returns the
// captured parameters and the number of literal segments matched.
func matchPath(template string, segments []string) (map[string]string, int, bool) {
	templateSegments := splitPath(template)
	if len(templateSegments) != len(segments) {
		return nil, 0, false
	}
	params := make(map[string]string)
	literal := 0
	for index, templateSegment := range templateSegments {
		value := segments[index]
		if value == "" {
			return nil, 0, false
		}
		if strings.HasPrefix(templateSegment, "{") && strings.HasSuffix(templateSegment, "}") {
			params[strings.TrimSuffix(strings.TrimPrefix(templateSegment, "{"), "}")] = value
			continue
		}
		if templateSegment != value {
			return nil, 0, false
		}
		literal++
	}
	return params, literal, true
}
