package api

import (
	"bytes"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func decodeOpenAPIDoc(t *testing.T) (map[string]any, []byte) {
	t.Helper()
	raw, err := OpenAPIJSON()
	if err != nil {
		t.Fatalf("OpenAPIJSON: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("OpenAPIJSON returned invalid JSON: %v", err)
	}
	return doc, raw
}

func TestOpenAPIJSONIsDeterministic(t *testing.T) {
	first, err := OpenAPIJSON()
	if err != nil {
		t.Fatalf("first OpenAPIJSON: %v", err)
	}
	for range 5 {
		again, err := OpenAPIJSON()
		if err != nil {
			t.Fatalf("repeat OpenAPIJSON: %v", err)
		}
		if !bytes.Equal(first, again) {
			t.Fatal("OpenAPIJSON is not deterministic across calls")
		}
	}
}

func TestOpenAPIPathDoesNotCollideWithRegistry(t *testing.T) {
	if _, _, ok := Match(MethodGet, OpenAPIPath); ok {
		t.Fatalf("OpenAPIPath %q unexpectedly matched a registry route", OpenAPIPath)
	}
}

func TestOpenAPIStructureAndSecurity(t *testing.T) {
	doc, _ := decodeOpenAPIDoc(t)

	if got := doc["openapi"]; got != "3.1.0" {
		t.Fatalf("openapi = %v; want 3.1.0", got)
	}
	info, ok := doc["info"].(map[string]any)
	if !ok {
		t.Fatalf("info missing or wrong type: %T", doc["info"])
	}
	if info["title"] == "" || info["version"] != Version {
		t.Fatalf("info = %#v; want title and version=%q", info, Version)
	}

	components, ok := doc["components"].(map[string]any)
	if !ok {
		t.Fatalf("components missing: %T", doc["components"])
	}
	schemes, ok := components["securitySchemes"].(map[string]any)
	if !ok {
		t.Fatalf("components.securitySchemes missing: %T", components["securitySchemes"])
	}
	bearer, ok := schemes["bearerAuth"].(map[string]any)
	if !ok {
		t.Fatalf("bearerAuth missing: %#v", schemes)
	}
	if bearer["type"] != "http" || bearer["scheme"] != "bearer" || bearer["bearerFormat"] != "JWT" {
		t.Fatalf("bearerAuth = %#v; want http/bearer/JWT", bearer)
	}

	topSecurity, ok := doc["security"].([]any)
	if !ok || len(topSecurity) != 1 {
		t.Fatalf("top-level security = %#v; want single bearerAuth requirement", doc["security"])
	}
	firstSec, ok := topSecurity[0].(map[string]any)
	if !ok {
		t.Fatalf("security[0] = %T", topSecurity[0])
	}
	if _, ok := firstSec["bearerAuth"]; !ok {
		t.Fatalf("top-level security does not reference bearerAuth: %#v", firstSec)
	}
}

func TestOpenAPICoversAllRoutesAndEnvelopes(t *testing.T) {
	doc, _ := decodeOpenAPIDoc(t)
	paths := doc["paths"].(map[string]any)
	componentResponses := doc["components"].(map[string]any)["responses"].(map[string]any)

	codecs := make(map[string]OperationCodec)
	for _, codec := range OperationCodecs() {
		codecs[codec.Operation] = codec
	}

	seenOpIDs := make(map[string]bool)
	checkRoute := func(route Route, alternate bool) {
		t.Helper()
		pathItem, ok := paths[route.Path].(map[string]any)
		if !ok {
			t.Fatalf("missing path %q for %s", route.Path, route.Operation)
		}
		methodKey := strings.ToLower(string(route.Method))
		op, ok := pathItem[methodKey].(map[string]any)
		if !ok {
			t.Fatalf("missing %s on path %q for %s", route.Method, route.Path, route.Operation)
		}

		opID, ok := op["operationId"].(string)
		if !ok || opID == "" {
			t.Fatalf("%s %s missing operationId", route.Method, route.Path)
		}
		if seenOpIDs[opID] {
			t.Fatalf("duplicate operationId %q", opID)
		}
		seenOpIDs[opID] = true

		if got := op["x-kodema-operation"]; got != route.Operation {
			t.Fatalf("%s %s x-kodema-operation = %v; want %q", route.Method, route.Path, got, route.Operation)
		}
		if alternate {
			if opID == route.Operation {
				t.Fatalf("alternate route %s %s reuses canonical operationId %q", route.Method, route.Path, opID)
			}
			if op["x-kodema-alternate"] != true {
				t.Fatalf("alternate route %s %s missing x-kodema-alternate=true", route.Method, route.Path)
			}
		} else if opID != route.Operation {
			t.Fatalf("canonical route %s %s operationId = %q; want %q", route.Method, route.Path, opID, route.Operation)
		}

		// Verify path parameters match template segments.
		wantParams := routeParamNames(route.Path)
		rawParams, _ := op["parameters"].([]any)
		if len(rawParams) != len(wantParams) {
			t.Fatalf("%s %s has %d path params; want %d (%v)", route.Method, route.Path, len(rawParams), len(wantParams), wantParams)
		}
		for i, wantName := range wantParams {
			param := rawParams[i].(map[string]any)
			if param["name"] != wantName || param["in"] != "path" || param["required"] != true {
				t.Fatalf("%s %s param[%d] = %#v; want required path param %q", route.Method, route.Path, i, param, wantName)
			}
		}

		// Verify request envelope.
		codec := codecs[route.Operation]
		reqBody := op["requestBody"].(map[string]any)
		content := reqBody["content"].(map[string]any)
		media := content[MediaType].(map[string]any)
		envelope := media["schema"].(map[string]any)
		props := envelope["properties"].(map[string]any)
		for _, field := range []string{"input", "expected_version", "idempotency_key"} {
			if _, ok := props[field]; !ok {
				t.Fatalf("%s missing envelope property %q", opID, field)
			}
		}
		inputProp := props["input"].(map[string]any)
		if ref, _ := inputProp["$ref"].(string); !strings.HasPrefix(ref, "#/components/schemas/") {
			t.Fatalf("%s input property is not a component $ref: %#v", opID, inputProp)
		}

		var gotReq []string
		if rawReq, ok := envelope["required"].([]any); ok {
			for _, item := range rawReq {
				gotReq = append(gotReq, item.(string))
			}
		}
		sort.Strings(gotReq)

		wantBodyRequired := route.Method != MethodGet || route.Operation == "execution.logs.read"
		if reqBody["required"] != wantBodyRequired {
			t.Fatalf("%s requestBody.required = %v; want %v", opID, reqBody["required"], wantBodyRequired)
		}
		var wantReq []string
		if wantBodyRequired {
			wantReq = append(wantReq, "input")
		}
		if codec.RequiresExpectedVersion {
			wantReq = append(wantReq, "expected_version")
		}
		if codec.RequiresIdempotencyKey {
			wantReq = append(wantReq, "idempotency_key")
		}
		sort.Strings(wantReq)
		if strings.Join(gotReq, ",") != strings.Join(wantReq, ",") {
			t.Fatalf("%s envelope required = %v; want %v", opID, gotReq, wantReq)
		}

		// Verify 200 Result envelope.
		responses := op["responses"].(map[string]any)
		okResp := responses["200"].(map[string]any)
		okSchema := okResp["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
		okProps := okSchema["properties"].(map[string]any)
		if okProps["operation"].(map[string]any)["const"] != route.Operation {
			t.Fatalf("%s 200 operation const = %#v; want %q", opID, okProps["operation"], route.Operation)
		}
		bodyProp := okProps["body"].(map[string]any)
		if ref, _ := bodyProp["$ref"].(string); !strings.HasPrefix(ref, "#/components/schemas/") {
			t.Fatalf("%s 200 body is not a component $ref: %#v", opID, bodyProp)
		}
		if okProps["replayed"].(map[string]any)["type"] != "boolean" {
			t.Fatalf("%s 200 replayed = %#v; want boolean", opID, okProps["replayed"])
		}

		// Verify every injective status code in api/http.go is declared via
		// #/components/responses/<Name>.
		for _, entry := range httpStatuses {
			statusKey := strconv.Itoa(entry.status)
			rawResp, ok := responses[statusKey].(map[string]any)
			if !ok {
				t.Fatalf("%s missing error response %s (%s)", opID, statusKey, entry.code)
			}
			ref, ok := rawResp["$ref"].(string)
			wantRef := "#/components/responses/" + openAPIErrorResponseName(entry.code)
			if !ok || ref != wantRef {
				t.Fatalf("%s status %s = %#v; want $ref %q", opID, statusKey, rawResp, wantRef)
			}
			errResp, ok := componentResponses[openAPIErrorResponseName(entry.code)].(map[string]any)
			if !ok {
				t.Fatalf("%s status %s missing components.responses.%s", opID, statusKey, openAPIErrorResponseName(entry.code))
			}
			if errResp["x-kodema-error-code"] != entry.code {
				t.Fatalf("%s status %s x-kodema-error-code = %v; want %q", opID, statusKey, errResp["x-kodema-error-code"], entry.code)
			}
			errSchema := errResp["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
			if errSchema["$ref"] != "#/components/schemas/Error" {
				t.Fatalf("%s status %s schema = %#v; want #/components/schemas/Error", opID, statusKey, errSchema)
			}
		}
	}

	for _, route := range Routes() {
		checkRoute(route, false)
	}
	for _, route := range AlternateRoutes() {
		checkRoute(route, true)
	}
}

func TestOpenAPIAllRefsResolveAndErrorCodesComplete(t *testing.T) {
	doc, _ := decodeOpenAPIDoc(t)
	components := doc["components"].(map[string]any)
	schemas := components["schemas"].(map[string]any)
	componentResponses := components["responses"].(map[string]any)

	var refs []string
	var walk func(any)
	walk = func(node any) {
		switch typed := node.(type) {
		case map[string]any:
			if ref, ok := typed["$ref"].(string); ok {
				refs = append(refs, ref)
			}
			for _, value := range typed {
				walk(value)
			}
		case []any:
			for _, value := range typed {
				walk(value)
			}
		}
	}
	walk(doc)

	if len(refs) == 0 {
		t.Fatal("document contains no $ref entries")
	}
	for _, ref := range refs {
		switch {
		case strings.HasPrefix(ref, "#/components/schemas/"):
			name := strings.TrimPrefix(ref, "#/components/schemas/")
			if name == "" || schemas[name] == nil {
				t.Fatalf("dangling $ref %q: not declared in components.schemas", ref)
			}
		case strings.HasPrefix(ref, "#/components/responses/"):
			name := strings.TrimPrefix(ref, "#/components/responses/")
			if name == "" || componentResponses[name] == nil {
				t.Fatalf("dangling $ref %q: not declared in components.responses", ref)
			}
		default:
			t.Fatalf("unexpected $ref target %q; want #/components/schemas/<Name> or #/components/responses/<Name>", ref)
		}
	}

	errorCodeSchema := schemas["ErrorCode"].(map[string]any)
	rawEnum := errorCodeSchema["enum"].([]any)
	gotCodes := make([]string, len(rawEnum))
	for i, v := range rawEnum {
		gotCodes[i] = v.(string)
	}
	wantCodes := ErrorCodes()
	if strings.Join(gotCodes, ",") != strings.Join(wantCodes, ",") {
		t.Fatalf("ErrorCode enum = %v; want %v", gotCodes, wantCodes)
	}

	// Verify OpenAPI 3.1 nullable content on ChatMessage and mutually exclusive
	// object oneOf branches on PipelineStartRequest and KVPutRequest.
	chatMsg := schemas["ChatMessage"].(map[string]any)
	contentType := chatMsg["properties"].(map[string]any)["content"].(map[string]any)["type"].([]any)
	if len(contentType) != 2 || contentType[0] != "string" || contentType[1] != "null" {
		t.Fatalf("ChatMessage.content type = %#v; want [string, null]", contentType)
	}
	for name, expectedBranches := range map[string][]string{
		"PipelineStartRequest": {"pipeline_id", "yaml"},
		"KVPutRequest":         {"text", "data_base64"},
	} {
		schema := schemas[name].(map[string]any)
		oneOf, ok := schema["oneOf"].([]any)
		if !ok || len(oneOf) != len(expectedBranches) {
			t.Fatalf("%s oneOf = %#v; want %d exclusive branches", name, schema["oneOf"], len(expectedBranches))
		}
		for i, wantField := range expectedBranches {
			branch := oneOf[i].(map[string]any)
			if branch["type"] != "object" || branch["additionalProperties"] != false {
				t.Fatalf("%s oneOf[%d] = %#v; want strict object branch", name, i, branch)
			}
			props := branch["properties"].(map[string]any)
			if _, ok := props[wantField]; !ok {
				t.Fatalf("%s oneOf[%d] missing branch property %q", name, i, wantField)
			}
			peer := expectedBranches[1-i]
			if _, hasPeer := props[peer]; hasPeer {
				t.Fatalf("%s oneOf[%d] unexpectedly includes mutually exclusive peer %q", name, i, peer)
			}
		}
	}
}

func TestOpenAPIExtraEndpoints(t *testing.T) {
	doc, _ := decodeOpenAPIDoc(t)
	paths := doc["paths"].(map[string]any)

	// 1. /.well-known/kodema-configuration (unauthenticated)
	discOp := paths[DiscoveryPath].(map[string]any)["get"].(map[string]any)
	if sec, ok := discOp["security"].([]any); !ok || len(sec) != 0 {
		t.Fatalf("discovery endpoint security = %#v; want []", discOp["security"])
	}
	discSchema := discOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if discSchema["$ref"] != "#/components/schemas/DiscoveryDocument" {
		t.Fatalf("discovery 200 schema = %#v; want DiscoveryDocument", discSchema)
	}

	// 1b. /.well-known/oauth-protected-resource (unauthenticated)
	prOp := paths[OAuthProtectedResourcePath].(map[string]any)["get"].(map[string]any)
	if sec, ok := prOp["security"].([]any); !ok || len(sec) != 0 {
		t.Fatalf("oauth protected resource endpoint security = %#v; want []", prOp["security"])
	}
	prSchema := prOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if prSchema["$ref"] != "#/components/schemas/OAuthProtectedResourceMetadata" {
		t.Fatalf("oauth protected resource 200 schema = %#v; want OAuthProtectedResourceMetadata", prSchema)
	}

	// 2. /api/v1/openapi.json (unauthenticated)
	oaOp := paths[OpenAPIPath].(map[string]any)["get"].(map[string]any)
	if sec, ok := oaOp["security"].([]any); !ok || len(sec) != 0 {
		t.Fatalf("openapi endpoint security = %#v; want []", oaOp["security"])
	}

	// 3. GET /api/v1/projects/{project}/events/stream
	streamOp := paths["/api/v1/projects/{project}/events/stream"].(map[string]any)["get"].(map[string]any)
	if _, hasSecurityOverride := streamOp["security"]; hasSecurityOverride {
		t.Fatalf("event stream should inherit bearerAuth security, got override %#v", streamOp["security"])
	}
	paramNames := make(map[string]string)
	for _, raw := range streamOp["parameters"].([]any) {
		p := raw.(map[string]any)
		paramNames[p["name"].(string)] = p["in"].(string)
	}
	for wantName, wantIn := range map[string]string{
		"project":       "path",
		"since":         "query",
		"after":         "query",
		"type":          "query",
		"Last-Event-ID": "header",
	} {
		if paramNames[wantName] != wantIn {
			t.Fatalf("event stream param %q in = %q; want %q", wantName, paramNames[wantName], wantIn)
		}
	}
	stream200 := streamOp["responses"].(map[string]any)["200"].(map[string]any)
	if _, ok := stream200["headers"].(map[string]any)["X-Kodema-Event-Cursor"]; !ok {
		t.Fatal("event stream 200 missing X-Kodema-Event-Cursor header")
	}
	sseSchema := stream200["content"].(map[string]any)[EventStreamMediaType].(map[string]any)["schema"].(map[string]any)
	if sseSchema["$ref"] != "#/components/schemas/StreamEvent" {
		t.Fatalf("event stream 200 schema = %#v; want StreamEvent", sseSchema)
	}

	// 4. POST /api/v1/projects/{project}/pipelines/render
	renderOp := paths["/api/v1/projects/{project}/pipelines/render"].(map[string]any)["post"].(map[string]any)
	renderReqSchema := renderOp["requestBody"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if renderReqSchema["$ref"] != "#/components/schemas/PipelineRenderRequest" {
		t.Fatalf("pipeline render request schema = %#v; want PipelineRenderRequest", renderReqSchema)
	}
	renderResSchema := renderOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if renderResSchema["$ref"] != "#/components/schemas/PipelineRenderResult" {
		t.Fatalf("pipeline render 200 schema = %#v; want PipelineRenderResult", renderResSchema)
	}

	// 5. POST /api/v1/projects/{project}/threads/{thread}/frames
	threadPubOp := paths["/api/v1/projects/{project}/threads/{thread}/frames"].(map[string]any)["post"].(map[string]any)
	threadPubReqSchema := threadPubOp["requestBody"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if threadPubReqSchema["$ref"] != "#/components/schemas/ThreadPublishRequest" {
		t.Fatalf("thread publish request schema = %#v; want ThreadPublishRequest", threadPubReqSchema)
	}
	threadPubResSchema := threadPubOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)[MediaType].(map[string]any)["schema"].(map[string]any)
	if threadPubResSchema["$ref"] != "#/components/schemas/ThreadPublishResult" {
		t.Fatalf("thread publish 200 schema = %#v; want ThreadPublishResult", threadPubResSchema)
	}

	// 6. GET /api/v1/projects/{project}/threads/{thread}/stream
	threadStreamOp := paths["/api/v1/projects/{project}/threads/{thread}/stream"].(map[string]any)["get"].(map[string]any)
	threadStreamParams := make(map[string]string)
	for _, raw := range threadStreamOp["parameters"].([]any) {
		p := raw.(map[string]any)
		threadStreamParams[p["name"].(string)] = p["in"].(string)
	}
	for wantName, wantIn := range map[string]string{
		"project":       "path",
		"thread":        "path",
		"after_seq":     "query",
		"live":          "query",
		"Last-Event-ID": "header",
	} {
		if threadStreamParams[wantName] != wantIn {
			t.Fatalf("thread stream param %q in = %q; want %q", wantName, threadStreamParams[wantName], wantIn)
		}
	}
	threadSSE := threadStreamOp["responses"].(map[string]any)["200"].(map[string]any)["content"].(map[string]any)[EventStreamMediaType].(map[string]any)["schema"].(map[string]any)
	if oneOf, ok := threadSSE["oneOf"].([]any); !ok || len(oneOf) != 5 {
		t.Fatalf("thread stream 200 oneOf = %#v; want 5 event schemas", threadSSE["oneOf"])
	}
}
