package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

// OpenAPIPath is the unauthenticated public OpenAPI 3.1 discovery route. It
// sits outside the operation registry alongside DiscoveryPath and
// OAuthProtectedResourcePath and carries no credential.
const OpenAPIPath = "/api/v1/openapi.json"

// OpenAPIVersion is the OpenAPI specification version emitted by OpenAPIJSON.
const OpenAPIVersion = "3.1.0"

// OpenAPIJSON generates the deterministic OpenAPI 3.1.0 JSON document for the
// complete public Kodema HTTP API: every canonical and alternate operation in
// Routes/AlternateRoutes plus the non-registry public endpoints (discovery,
// OpenAPI discovery, project SSE stream, pipeline template render, and task
// thread room publish/stream).
//
// The document is constructed purely from the declared Go API types and tables
// using only the standard library; map keys are emitted in deterministic sorted
// order with HTML escaping disabled.
func OpenAPIJSON() ([]byte, error) {
	doc, err := buildOpenAPIDocument()
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(doc); err != nil {
		return nil, fmt.Errorf("encode openapi document: %w", err)
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// buildOpenAPIDocument constructs the complete OpenAPI 3.1.0 object tree.
func buildOpenAPIDocument() (map[string]any, error) {
	projector := newComponentSchemaProjector()
	registerErrorSchemas(projector)
	// Standalone payloads for events, managed updates and pending operations.
	// Routes are derived only from the implemented operation registry.
	for _, value := range []any{CodingDefaultsRequest{}, CodingDefaultsSetRequest{}, CodingDefaultsResult{}, RevisionRepairRequest{}, RevisionRepairResult{}, AppliedWorkUpdate{}} {
		projector.projectType(reflect.TypeOf(value))
	}

	paths := make(map[string]map[string]any)
	seenOperationIDs := make(map[string]bool)

	addOperation := func(path string, method Method, operation map[string]any) error {
		methodKey := strings.ToLower(string(method))
		opID, _ := operation["operationId"].(string)
		if opID == "" {
			return fmt.Errorf("openapi operation %s %s has empty operationId", method, path)
		}
		if seenOperationIDs[opID] {
			return fmt.Errorf("duplicate openapi operationId %q", opID)
		}
		seenOperationIDs[opID] = true

		pathItem := paths[path]
		if pathItem == nil {
			pathItem = make(map[string]any)
			paths[path] = pathItem
		}
		if _, exists := pathItem[methodKey]; exists {
			return fmt.Errorf("duplicate openapi path binding %s %s", method, path)
		}
		pathItem[methodKey] = operation
		return nil
	}

	// Canonical registry routes.
	for _, route := range routes {
		op, err := buildRegistryOperation(projector, route, route.Operation, false)
		if err != nil {
			return nil, err
		}
		if err := addOperation(route.Path, route.Method, op); err != nil {
			return nil, err
		}
	}

	// Alternate REST bindings for registry operations.
	altCounts := make(map[string]int, len(alternateRoutes))
	for _, route := range alternateRoutes {
		altCounts[route.Operation]++
		opID := route.Operation + ".alternate"
		if altCounts[route.Operation] > 1 {
			opID = fmt.Sprintf("%s.alternate.%d", route.Operation, altCounts[route.Operation])
		}
		op, err := buildRegistryOperation(projector, route, opID, true)
		if err != nil {
			return nil, err
		}
		if err := addOperation(route.Path, route.Method, op); err != nil {
			return nil, err
		}
	}

	// Non-registry public HTTP endpoints.
	for _, extra := range extraOpenAPIEndpoints(projector) {
		if err := addOperation(extra.path, extra.method, extra.operation()); err != nil {
			return nil, err
		}
	}

	componentsSchemas := make(map[string]any, len(projector.components))
	for name, schema := range projector.components {
		componentsSchemas[name] = schema
	}

	return map[string]any{
		"openapi": OpenAPIVersion,
		"info": map[string]any{
			"title":       "Kodema API",
			"version":     Version,
			"description": "Single-source-of-truth OpenAPI 3.1.0 contract generated from the public Go api package.",
		},
		"security": []any{
			map[string]any{"bearerAuth": []any{}},
		},
		"paths": paths,
		"components": map[string]any{
			"securitySchemes": map[string]any{
				"bearerAuth": map[string]any{
					"type":         "http",
					"scheme":       "bearer",
					"bearerFormat": "JWT",
					"description":  "Bearer token supplied in the Authorization header. Never pass credentials in URL query parameters.",
				},
			},
			"responses": errorResponseComponents(),
			"schemas":   componentsSchemas,
		},
	}, nil
}

// registerErrorSchemas registers the stable public ErrorCode enum and Error
// object schemas under #/components/schemas/.
func registerErrorSchemas(projector *schemaProjector) {
	projector.components["ErrorCode"] = map[string]any{
		"type":        "string",
		"description": "Stable public Kodema error code.",
		"enum":        ErrorCodes(),
	}
	errorSchema := projector.projectStruct(reflect.TypeOf(Error{}))
	if props, ok := errorSchema["properties"].(map[string]any); ok {
		props["code"] = map[string]any{"$ref": "#/components/schemas/ErrorCode"}
	}
	projector.components["Error"] = errorSchema
}

// buildRegistryOperation builds one OpenAPI Operation Object for a canonical or
// alternate route in the operation registry.
func buildRegistryOperation(projector *schemaProjector, route Route, operationID string, alternate bool) (map[string]any, error) {
	spec, ok := operationCodecSpecs[route.Operation]
	if !ok {
		return nil, fmt.Errorf("missing operation codec spec for %q", route.Operation)
	}
	codec, ok := operationCodecFor(route.Operation)
	if !ok {
		return nil, fmt.Errorf("missing operation codec for %q", route.Operation)
	}

	inputRef := projector.projectType(spec.inputType)
	resultRef := projector.projectType(spec.resultType)

	// Attach exclusive-selection constraints (e.g. pipeline.start, kv.put) as
	// mutually exclusive object branches so OpenAPI 3.1 and code generators
	// emit a strict union rather than an untyped intersection.
	if branches, ok := inputSelectionBranches[route.Operation]; ok {
		if inputName := indirectSchemaType(spec.inputType).Name(); inputName != "" {
			if inputSchema, exists := projector.components[inputName]; exists {
				if _, hasOneOf := inputSchema["oneOf"]; !hasOneOf {
					projector.components[inputName] = buildExclusiveOneOfObjectSchema(inputSchema, branches)
				}
			}
		}
	}

	params := buildRoutePathParameters(route)
	requestBody := buildRegistryRequestBody(route, codec, spec.inputType, inputRef)
	responses := buildRegistryResponses(route.Operation, resultRef)

	summary := route.Operation
	if alternate {
		summary = route.Operation + " (alternate binding)"
	}

	op := map[string]any{
		"operationId":        operationID,
		"summary":            summary,
		"tags":               []string{operationTag(route.Operation)},
		"x-kodema-operation": route.Operation,
		"x-kodema-mcp-tool":  route.MCPTool,
		"requestBody":        requestBody,
		"responses":          responses,
	}
	if alternate {
		op["x-kodema-alternate"] = true
	}
	if len(params) > 0 {
		op["parameters"] = params
	}
	return op, nil
}

// buildRoutePathParameters converts every `{name}` segment of a route template
// into an OpenAPI path parameter object.
func buildRoutePathParameters(route Route) []any {
	names := routeParamNames(route.Path)
	if len(names) == 0 {
		return nil
	}
	params := make([]any, 0, len(names))
	for _, name := range names {
		field := canonicalRouteField(route.Operation, name)
		description := fmt.Sprintf("Route parameter %q.", name)
		if field != "" {
			description = fmt.Sprintf("Route parameter bound to input field %q.", field)
		}
		params = append(params, openAPIPathParam(name, description, routePathParamSchema(name)))
	}
	return params
}

// routePathParamSchema returns the string bounds for one declared path segment.
func routePathParamSchema(name string) map[string]any {
	switch name {
	case "key":
		return map[string]any{
			"type":      "string",
			"minLength": KVKeyLength,
			"maxLength": KVKeyLength,
			"pattern":   "^kv:sha256:[0-9a-f]{64}$",
		}
	case "tool":
		return map[string]any{
			"type":      "string",
			"minLength": 1,
			"maxLength": MaxSubjectValueBytes,
		}
	case "model":
		return map[string]any{
			"type":      "string",
			"minLength": 1,
		}
	default:
		return map[string]any{
			"type":      "string",
			"minLength": 1,
			"maxLength": maxIDLength,
		}
	}
}

// buildRegistryRequestBody builds the shared api.Request JSON envelope for one
// registry route. Every REST method accepts the JSON envelope; GET routes with
// no required non-route input fields may omit the body (httpapi defaults an
// empty GET body to `{}`).
func buildRegistryRequestBody(route Route, codec OperationCodec, inputType reflect.Type, inputRef map[string]any) map[string]any {
	idempotencySchema := map[string]any{
		"type":      "string",
		"maxLength": MaxIdempotencyKeyBytes,
	}
	if codec.RequiresIdempotencyKey {
		idempotencySchema["minLength"] = 1
		idempotencySchema["pattern"] = "^[A-Za-z0-9._:-]+$"
	}

	envelope := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties": map[string]any{
			"input":            inputRef,
			"expected_version": expectedVersionSchema(route.Operation),
			"idempotency_key":  idempotencySchema,
		},
	}

	bodyRequired := route.Method != MethodGet || hasRequiredNonRouteInputField(inputType, route)
	var envelopeRequired []string
	if bodyRequired {
		envelopeRequired = append(envelopeRequired, "input")
	}
	if codec.RequiresExpectedVersion {
		envelopeRequired = append(envelopeRequired, "expected_version")
	}
	if codec.RequiresIdempotencyKey {
		envelopeRequired = append(envelopeRequired, "idempotency_key")
	}
	if len(envelopeRequired) > 0 {
		sort.Strings(envelopeRequired)
		envelope["required"] = envelopeRequired
	}

	return map[string]any{
		"required": bodyRequired,
		"content": map[string]any{
			MediaType: map[string]any{
				"schema": envelope,
			},
		},
	}
}

// hasRequiredNonRouteInputField reports whether inputType declares at least one
// required (non-omitempty) JSON field that is not supplied by route's path
// parameters.
func hasRequiredNonRouteInputField(inputType reflect.Type, route Route) bool {
	inputType = indirectSchemaType(inputType)
	if inputType == nil || inputType.Kind() != reflect.Struct {
		return false
	}
	routeFields := make(map[string]bool)
	for _, name := range routeParamNames(route.Path) {
		field := canonicalRouteField(route.Operation, name)
		if topLevel, _, _ := strings.Cut(field, "."); topLevel != "" {
			routeFields[topLevel] = true
		}
	}
	for index := 0; index < inputType.NumField(); index++ {
		field := inputType.Field(index)
		if !field.IsExported() {
			continue
		}
		wireName, omitempty, ok := schemaJSONName(field)
		if !ok || omitempty {
			continue
		}
		if !routeFields[wireName] {
			return true
		}
	}
	return false
}

// buildRegistryResponses builds the 200 Result envelope response plus every
// error status in the injective api/http.go table.
func buildRegistryResponses(operation string, resultRef map[string]any) map[string]any {
	responses := allPublicErrorResponses()
	responses[strconv.Itoa(HTTPStatusSuccess)] = map[string]any{
		"description": fmt.Sprintf("Successful %s operation result envelope.", operation),
		"content": map[string]any{
			MediaType: map[string]any{
				"schema": map[string]any{
					"type":                 "object",
					"additionalProperties": false,
					"properties": map[string]any{
						"operation": map[string]any{
							"type":  "string",
							"const": operation,
						},
						"body": resultRef,
						"replayed": map[string]any{
							"type": "boolean",
						},
					},
					"required": []string{"body", "operation"},
				},
			},
		},
	}
	return responses
}

// buildExclusiveOneOfObjectSchema rewrites a projected struct object schema
// into mutually exclusive oneOf object branches (one per exclusive field in
// branches), excluding peer exclusive fields from each branch.
func buildExclusiveOneOfObjectSchema(base map[string]any, branches []string) map[string]any {
	baseProps, _ := base["properties"].(map[string]any)
	var baseRequired []string
	if rawReq, ok := base["required"].([]string); ok {
		baseRequired = rawReq
	}
	exclusive := make(map[string]bool, len(branches))
	for _, field := range branches {
		exclusive[field] = true
	}

	oneOf := make([]any, 0, len(branches))
	for _, selected := range branches {
		branchProps := make(map[string]any, len(baseProps))
		for propName, propSchema := range baseProps {
			if exclusive[propName] && propName != selected {
				continue
			}
			if selected == "pipeline_id" && propName == "work_attempt" {
				continue // Only inline sandbox executions can name a parent.
			}
			branchProps[propName] = propSchema
		}
		req := append([]string(nil), baseRequired...)
		found := false
		for _, r := range req {
			if r == selected {
				found = true
				break
			}
		}
		if !found {
			req = append(req, selected)
		}
		sort.Strings(req)
		oneOf = append(oneOf, map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties":           branchProps,
			"required":             req,
		})
	}
	return map[string]any{
		"oneOf": oneOf,
	}
}

// allPublicErrorResponses returns the full map of error status responses from
// the injective httpStatuses table in api/http.go as $ref pointers to
// #/components/responses/<Name>.
func allPublicErrorResponses() map[string]any {
	responses := make(map[string]any, len(httpStatuses)+1)
	for _, entry := range httpStatuses {
		responses[strconv.Itoa(entry.status)] = openAPIErrorResponseRef(entry.code)
	}
	return responses
}

// errorResponseComponents builds the reusable #/components/responses map for
// every public error code in api/http.go.
func errorResponseComponents() map[string]any {
	components := make(map[string]any, len(httpStatuses))
	for _, entry := range httpStatuses {
		components[openAPIErrorResponseName(entry.code)] = openAPIErrorResponse(entry.code)
	}
	return components
}

// openAPIErrorResponseName converts a snake_case public error code into its
// reusable OpenAPI components.responses key (e.g. "invalid_input" -> "InvalidInputError").
func openAPIErrorResponseName(code string) string {
	var b strings.Builder
	for _, part := range strings.Split(code, "_") {
		if part == "" {
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]))
		b.WriteString(part[1:])
	}
	b.WriteString("Error")
	return b.String()
}

// openAPIErrorResponseRef returns a $ref to the reusable error response under
// #/components/responses/.
func openAPIErrorResponseRef(code string) map[string]any {
	return map[string]any{
		"$ref": "#/components/responses/" + openAPIErrorResponseName(code),
	}
}

// openAPIErrorResponse constructs one error response referencing #/components/schemas/Error.
func openAPIErrorResponse(code string) map[string]any {
	return map[string]any{
		"description":         fmt.Sprintf("Error response (%s).", code),
		"x-kodema-error-code": code,
		"content": map[string]any{
			MediaType: map[string]any{
				"schema": map[string]any{"$ref": "#/components/schemas/Error"},
			},
		},
	}
}

// openAPIExtraEndpoint describes one public HTTP endpoint outside the
// 66-operation registry (discovery, OpenAPI discovery, SSE streams, and
// direct REST helpers such as pipeline template rendering).
type openAPIExtraEndpoint struct {
	path            string
	method          Method
	operationID     string
	summary         string
	description     string
	tag             string
	unauthenticated bool
	parameters      []any
	requestBody     map[string]any
	responses       map[string]any
}

func (e openAPIExtraEndpoint) operation() map[string]any {
	op := map[string]any{
		"operationId": e.operationID,
		"summary":     e.summary,
		"tags":        []string{e.tag},
		"responses":   e.responses,
	}
	if e.description != "" {
		op["description"] = e.description
	}
	if e.unauthenticated {
		op["security"] = []any{}
	}
	if len(e.parameters) > 0 {
		op["parameters"] = e.parameters
	}
	if e.requestBody != nil {
		op["requestBody"] = e.requestBody
	}
	return op
}

// extraOpenAPIEndpoints declares every public HTTP endpoint outside the
// operation registry.
func extraOpenAPIEndpoints(projector *schemaProjector) []openAPIExtraEndpoint {
	discoveryRef := projector.projectType(reflect.TypeOf(DiscoveryDocument{}))
	protectedResourceRef := projector.projectType(reflect.TypeOf(OAuthProtectedResourceMetadata{}))
	streamEventRef := projector.projectType(reflect.TypeOf(StreamEvent{}))
	pipelineRenderReqRef := projector.projectType(reflect.TypeOf(PipelineRenderRequest{}))
	pipelineRenderResRef := projector.projectType(reflect.TypeOf(PipelineRenderResult{}))
	threadPublishReqRef := projector.projectType(reflect.TypeOf(ThreadPublishRequest{}))
	threadPublishResRef := projector.projectType(reflect.TypeOf(ThreadPublishResult{}))
	threadFrameRef := projector.projectType(reflect.TypeOf(ThreadFrame{}))
	threadLiveFrameRef := projector.projectType(reflect.TypeOf(ThreadLiveFrame{}))
	threadCaughtUpRef := projector.projectType(reflect.TypeOf(ThreadCaughtUpEvent{}))
	threadSettledRef := projector.projectType(reflect.TypeOf(ThreadSettledEvent{}))
	threadLiveOverflowRef := projector.projectType(reflect.TypeOf(ThreadLiveOverflowEvent{}))

	allThreadKinds := append(append([]string(nil), threadKinds[:]...), threadLiveKinds[:]...)
	setComponentPropEnum(projector, "ThreadFrame", "kind", append([]string(nil), threadKinds[:]...))
	setComponentPropEnum(projector, "ThreadLiveFrame", "kind", append([]string(nil), threadLiveKinds[:]...))
	setComponentPropEnum(projector, "ThreadPublishRequest", "kind", allThreadKinds)

	renderErrors := allPublicErrorResponses()
	renderErrors["405"] = openAPIErrorResponseRef(CodeInvalidInput)

	return []openAPIExtraEndpoint{
		{
			path:            DiscoveryPath,
			method:          MethodGet,
			operationID:     "discovery.configuration",
			summary:         "Fetch public OAuth/OIDC client discovery configuration",
			description:     "Unauthenticated public client configuration read by kodema login. Carries no secrets or key material.",
			tag:             "discovery",
			unauthenticated: true,
			responses: map[string]any{
				"200": map[string]any{
					"description": "Public discovery document.",
					"headers": map[string]any{
						"Cache-Control": map[string]any{
							"description": "Public cache policy.",
							"schema":      map[string]any{"type": "string"},
						},
						"X-Content-Type-Options": map[string]any{
							"description": "Always nosniff.",
							"schema":      map[string]any{"type": "string"},
						},
					},
					"content": map[string]any{
						MediaType: map[string]any{"schema": discoveryRef},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"404": openAPIErrorResponseRef(CodeNotFound),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"503": openAPIErrorResponseRef(CodeDependencyUnavailable),
			},
		},
		{
			path:            OAuthProtectedResourcePath,
			method:          MethodGet,
			operationID:     "discovery.oauth_protected_resource",
			summary:         "Fetch RFC 9728 OAuth 2.0 Protected Resource Metadata",
			description:     "Unauthenticated RFC 9728 protected-resource metadata document advertising authorization servers and bearer token methods.",
			tag:             "discovery",
			unauthenticated: true,
			responses: map[string]any{
				"200": map[string]any{
					"description": "RFC 9728 OAuth 2.0 Protected Resource Metadata document.",
					"headers": map[string]any{
						"Cache-Control": map[string]any{
							"description": "Public cache policy.",
							"schema":      map[string]any{"type": "string"},
						},
						"X-Content-Type-Options": map[string]any{
							"description": "Always nosniff.",
							"schema":      map[string]any{"type": "string"},
						},
					},
					"content": map[string]any{
						MediaType: map[string]any{"schema": protectedResourceRef},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"404": openAPIErrorResponseRef(CodeNotFound),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"503": openAPIErrorResponseRef(CodeDependencyUnavailable),
			},
		},
		{
			path:            OpenAPIPath,
			method:          MethodGet,
			operationID:     "discovery.openapi",
			summary:         "Fetch OpenAPI 3.1.0 contract document",
			description:     "Unauthenticated read-only OpenAPI 3.1.0 specification generated from the canonical Go API types.",
			tag:             "discovery",
			unauthenticated: true,
			responses: map[string]any{
				"200": map[string]any{
					"description": "OpenAPI 3.1.0 specification document in JSON format.",
					"headers": map[string]any{
						"Cache-Control": map[string]any{
							"description": "Public cache policy (public, max-age=300).",
							"schema":      map[string]any{"type": "string"},
						},
						"X-Content-Type-Options": map[string]any{
							"description": "Always nosniff.",
							"schema":      map[string]any{"type": "string"},
						},
					},
					"content": map[string]any{
						MediaType: map[string]any{
							"schema": map[string]any{"type": "object"},
						},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"500": openAPIErrorResponseRef(CodeInternalFailure),
			},
		},
		{
			path:        "/api/v1/projects/{project}/events/stream",
			method:      MethodGet,
			operationID: "event.stream",
			summary:     "Stream committed project events over Server-Sent Events",
			description: "Authorized live Server-Sent Events stream backed by event.subscribe and event.read. Supply Bearer authentication in the Authorization header only.",
			tag:         "event",
			parameters: []any{
				openAPIPathParam("project", "Target project identifier.", routePathParamSchema("project")),
				openAPIQueryParam("since", "Opaque event cursor to resume strictly after.", map[string]any{
					"type":      "string",
					"maxLength": MaxCursorBytes,
				}),
				openAPIQueryParam("after", "Alias for since; if both are supplied they must agree.", map[string]any{
					"type":      "string",
					"maxLength": MaxCursorBytes,
				}),
				map[string]any{
					"name":        "type",
					"in":          "query",
					"required":    false,
					"style":       "form",
					"explode":     true,
					"description": "Repeatable canonical lifecycle event type filter.",
					"schema": map[string]any{
						"type": "array",
						"items": map[string]any{
							"type": "string",
							"enum": EventTypes(),
						},
					},
				},
				openAPIHeaderParam("Last-Event-ID", "Standard EventSource reconnect cursor; takes precedence over since and after.", map[string]any{
					"type":      "string",
					"maxLength": MaxCursorBytes,
				}),
			},
			responses: map[string]any{
				"200": map[string]any{
					"description": "Server-Sent Events stream emitting StreamEvent JSON payloads in data frames.",
					"headers": map[string]any{
						"X-Kodema-Event-Cursor": map[string]any{
							"description": "Initial opaque event cursor for resuming the stream.",
							"required":    true,
							"schema": map[string]any{
								"type":      "string",
								"maxLength": MaxCursorBytes,
							},
						},
					},
					"content": map[string]any{
						EventStreamMediaType: map[string]any{
							"schema": streamEventRef,
						},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"401": openAPIErrorResponseRef(CodeUnauthenticated),
				"403": openAPIErrorResponseRef(CodeForbidden),
				"404": openAPIErrorResponseRef(CodeNotFound),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"500": openAPIErrorResponseRef(CodeInternalFailure),
				"503": openAPIErrorResponseRef(CodeDependencyUnavailable),
			},
		},
		{
			path:        "/api/v1/projects/{project}/pipelines/render",
			method:      MethodPost,
			operationID: "pipeline.render",
			summary:     "Render compile-time pipeline templates",
			description: "Authorized server-side compile-time template expansion returning canonical flat Kodema YAML. Persists nothing and starts no execution.",
			tag:         "pipeline",
			parameters: []any{
				openAPIPathParam("project", "Target project identifier.", routePathParamSchema("project")),
			},
			requestBody: map[string]any{
				"required": true,
				"content": map[string]any{
					MediaType: map[string]any{
						"schema": pipelineRenderReqRef,
					},
				},
			},
			responses: func() map[string]any {
				renderErrors["200"] = map[string]any{
					"description": "Rendered canonical flat Kodema pipeline YAML.",
					"content": map[string]any{
						MediaType: map[string]any{
							"schema": pipelineRenderResRef,
						},
					},
				}
				return renderErrors
			}(),
		},
		{
			path:        "/api/v1/projects/{project}/threads/{thread}/frames",
			method:      MethodPost,
			operationID: "thread.frames.publish",
			summary:     "Publish a durable frame or ephemeral live pulse to a thread room",
			description: "Authorized thread publish endpoint. Posts a flat durable ThreadPublishRequest frame by default, or an ephemeral delta/presence live pulse when ephemeral=true. Author and timestamp are derived server-side.",
			tag:         "thread",
			parameters: []any{
				openAPIPathParam("project", "Target project identifier.", routePathParamSchema("project")),
				openAPIPathParam("thread", "Target thread identifier.", routePathParamSchema("thread")),
				openAPIQueryParam("ephemeral", "When true, publishes an ephemeral live frame (delta or presence) over Core NATS without JetStream persistence.", map[string]any{
					"type": "boolean",
				}),
			},
			requestBody: map[string]any{
				"required": true,
				"content": map[string]any{
					MediaType: map[string]any{
						"schema": threadPublishReqRef,
					},
				},
			},
			responses: map[string]any{
				"200": map[string]any{
					"description": "Committed frame acknowledgement (id, seq, ts) or ephemeral publish timestamp (ts).",
					"content": map[string]any{
						MediaType: map[string]any{
							"schema": threadPublishResRef,
						},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"401": openAPIErrorResponseRef(CodeUnauthenticated),
				"403": openAPIErrorResponseRef(CodeForbidden),
				"404": openAPIErrorResponseRef(CodeNotFound),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"409": openAPIErrorResponseRef(CodeVersionConflict),
				"500": openAPIErrorResponseRef(CodeInternalFailure),
				"503": openAPIErrorResponseRef(CodeDependencyUnavailable),
			},
		},
		{
			path:        "/api/v1/projects/{project}/threads/{thread}/stream",
			method:      MethodGet,
			operationID: "thread.frames.stream",
			summary:     "Stream durable frames and live pulses for a thread room over SSE",
			description: "Authorized Server-Sent Events stream for a thread room. Emits frame, caught_up, live, live_overflow, and terminal settled events. Supply Bearer authentication in the Authorization header only.",
			tag:         "thread",
			parameters: []any{
				openAPIPathParam("project", "Target project identifier.", routePathParamSchema("project")),
				openAPIPathParam("thread", "Target thread identifier.", routePathParamSchema("thread")),
				openAPIQueryParam("after_seq", "Resume strictly after this durable thread sequence number.", map[string]any{
					"type":    "integer",
					"minimum": 0,
				}),
				openAPIQueryParam("live", "When true, also stream ephemeral live delta and presence frames.", map[string]any{
					"type": "boolean",
				}),
				openAPIHeaderParam("Last-Event-ID", "Standard EventSource reconnect sequence number; takes precedence over after_seq.", map[string]any{
					"type": "string",
				}),
			},
			responses: map[string]any{
				"200": map[string]any{
					"description": "Server-Sent Events stream emitting frame, caught_up, live, live_overflow, and settled payloads.",
					"content": map[string]any{
						EventStreamMediaType: map[string]any{
							"schema": map[string]any{
								"oneOf": []any{
									threadFrameRef,
									threadLiveFrameRef,
									threadCaughtUpRef,
									threadSettledRef,
									threadLiveOverflowRef,
								},
							},
						},
					},
				},
				"400": openAPIErrorResponseRef(CodeInvalidInput),
				"401": openAPIErrorResponseRef(CodeUnauthenticated),
				"403": openAPIErrorResponseRef(CodeForbidden),
				"404": openAPIErrorResponseRef(CodeNotFound),
				"405": openAPIErrorResponseRef(CodeInvalidInput),
				"500": openAPIErrorResponseRef(CodeInternalFailure),
				"503": openAPIErrorResponseRef(CodeDependencyUnavailable),
			},
		},
	}
}

func setComponentPropEnum(projector *schemaProjector, schemaName, propName string, values []string) {
	schema, ok := projector.components[schemaName]
	if !ok {
		return
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		return
	}
	prop, ok := props[propName].(map[string]any)
	if !ok {
		return
	}
	prop["enum"] = values
}

func openAPIPathParam(name, description string, schema map[string]any) map[string]any {
	return map[string]any{
		"name":        name,
		"in":          "path",
		"required":    true,
		"description": description,
		"schema":      schema,
	}
}

func openAPIQueryParam(name, description string, schema map[string]any) map[string]any {
	return map[string]any{
		"name":        name,
		"in":          "query",
		"required":    false,
		"description": description,
		"schema":      schema,
	}
}

func openAPIHeaderParam(name, description string, schema map[string]any) map[string]any {
	return map[string]any{
		"name":        name,
		"in":          "header",
		"required":    false,
		"description": description,
		"schema":      schema,
	}
}

// operationTag returns the primary domain tag for one dotted operation name.
func operationTag(operation string) string {
	tag, _, _ := strings.Cut(operation, ".")
	if tag == "" {
		return "api"
	}
	return tag
}
