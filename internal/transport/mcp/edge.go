// Package mcp is the thin MCP JSON-RPC 2.0 edge over the single operation
// router.
//
// It supports the initialize handshake (with embedded Kodema instructions),
// ping, tools/list, tools/call, resources/list, resources/templates/list,
// resources/read, prompts/list, and prompts/get. Every other method refuses
// with the stable invalid_input mapping. When Principals is configured,
// initialize, tools/list, resources/*, and prompts/* authenticate the presented
// credential before returning server metadata, tool schemas, or embedded
// documentation, while never dispatching an operation; tools/call names one
// registry operation and passes either the canonical api.Request envelope or
// flat top-level arguments to the router with the presented credential.
//
// A success result is an MCP CallToolResult carrying the JSON api.Result.
// Domain, authorization and operational refusals from tools/call return an MCP
// CallToolResult with isError=true carrying the stable api.Error in text
// content and structuredContent. Protocol errors, unauthenticated refusals and
// internal failures return JSON-RPC errors with the declared api.MCPErrorCode
// mapping plus the api.Error body in data. A private fault cause and the
// presented credential are never rendered.
package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/docs"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// Router is the single operation boundary both public edges call.
type Router interface {
	Invoke(context.Context, ops.Invocation) (api.Result, error)
}

// Config is the MCP edge construction input. Both the router and the server
// identity are required. Principals is optional for isolated unit tests and
// wired by the server composition so initialize and tools/list require an
// authenticated credential.
type Config struct {
	Router     Router
	Principals authorize.CurrentPrincipal
	ServerInfo api.MCPImplementation
}

// Edge is the MCP transport. It holds no per-request state and is safe for
// concurrent use.
type Edge struct {
	router     Router
	principals authorize.CurrentPrincipal
	serverInfo api.MCPImplementation
}

// NewEdge builds the MCP edge over the shared router. A nil router, an invalid
// server identity and an unusable tool catalog are refused.
func NewEdge(config Config) (*Edge, error) {
	if config.Router == nil {
		return nil, fault.New(fault.InvalidInput, "MCP edge router is nil")
	}
	if err := config.ServerInfo.Validate(); err != nil {
		return nil, err
	}
	if toolCatalogErr != nil {
		return nil, toolCatalogErr
	}
	return &Edge{
		router:     config.Router,
		principals: config.Principals,
		serverInfo: config.ServerInfo,
	}, nil
}

// Handle decodes one bounded MCP message and returns the encoded JSON-RPC
// response, or nil for a valid JSON-RPC notification. A tools/call message uses
// the operation-aware decoder: a hard api.MaxKVRequestBytes (24 MiB) cap before
// decoding and then the named operation's api.MaxEnvelopeBytes bound (24 MiB
// for kv.put, 2 MiB for the three YAML-carrying operations, and 1 MiB
// otherwise). Every other method keeps the declared 1 MiB bound.
func (edge *Edge) Handle(ctx context.Context, credential string, body []byte) []byte {
	if len(body) > api.MaxKVRequestBytes {
		return encodeError(nil, api.CodeInvalidInput, "MCP request exceeds the maximum allowed size")
	}

	// Peek at the method and ID: the operation-aware tools/call decoder
	// validates the ID but returns only the normalized parameters.
	var envelope struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
	}
	_ = json.Unmarshal(body, &envelope)
	if envelope.Method == api.MCPMethodToolsCall {
		params, err := api.DecodeMCPToolsCall(body)
		if err != nil {
			return encodeError(requestID(body), api.CodeInvalidInput, messageOf(err))
		}
		return edge.handleToolsCall(ctx, credential, envelope.ID, params)
	}

	request, err := api.DecodeMCPRequest(body)
	if err != nil {
		return encodeError(requestID(body), api.CodeInvalidInput, messageOf(err))
	}
	if request.IsNotification() {
		return nil
	}
	if request.Method == api.MCPMethodPing {
		return encodeResult(request.ID, json.RawMessage(`{}`))
	}

	// All remaining methods are metadata or documentation requests.
	if refusal := edge.authenticate(ctx, credential, request.ID); refusal != nil {
		return refusal
	}

	switch request.Method {
	case api.MCPMethodInitialize:
		return edge.handleInitialize(request)
	case api.MCPMethodToolsList:
		// NewEdge checked the immutable catalog; marshaling it needs no copy.
		return encodeValue(request.ID, api.MCPToolsListResult{Tools: toolCatalog})
	case api.MCPMethodResourcesList, api.MCPMethodResourcesTemplatesList, api.MCPMethodPromptsList:
		return handleDocList(request)
	case api.MCPMethodResourcesRead:
		return handleResourcesRead(request)
	case api.MCPMethodPromptsGet:
		return handlePromptsGet(request)
	default:
		return encodeError(request.ID, api.CodeInvalidInput,
			fmt.Sprintf("unsupported MCP method %q", request.Method))
	}
}

// authenticate verifies the presented credential against the optional
// principal resolver, returning a sanitized JSON-RPC refusal when
// authentication fails and nil when the caller is authenticated (or no
// resolver is configured). Unassigned principals are permitted so any
// authenticated human or service can complete MCP discovery.
func (edge *Edge) authenticate(ctx context.Context, credential string, id json.RawMessage) []byte {
	if edge.principals == nil {
		return nil
	}
	principal, err := edge.principals.Resolve(authorize.WithUnassignedPrincipal(ctx), credential)
	if err != nil {
		return encodeFault(id, err)
	}
	if err := principal.Validate(); err != nil {
		return encodeFault(id, err)
	}
	if !principal.Enabled {
		return encodeError(id, api.CodeUnauthenticated, "presented credential is invalid")
	}
	return nil
}

// handleInitialize echoes the negotiated protocol version and server identity.
func (edge *Edge) handleInitialize(request api.MCPRequest) []byte {
	var params api.MCPInitializeParams
	if err := json.Unmarshal(request.Params, &params); err != nil {
		return encodeError(request.ID, api.CodeInvalidInput, "initialize params are invalid")
	}
	version, err := api.NegotiateMCPProtocolVersion(params.ProtocolVersion)
	if err != nil {
		return encodeError(request.ID, api.CodeInvalidInput, messageOf(err))
	}
	return encodeValue(request.ID, api.MCPInitializeResult{
		ProtocolVersion: version,
		Capabilities:    json.RawMessage(`{"tools":{},"resources":{},"prompts":{}}`),
		ServerInfo:      edge.serverInfo,
		Instructions:    docs.MCPInstructions(),
	})
}

// handleDocList serves each embedded documentation catalog as a single page.
func handleDocList(request api.MCPRequest) []byte {
	cursor, err := decodeOptionalCursor(request.Params)
	if err != nil {
		return encodeError(request.ID, api.CodeInvalidInput, request.Method+" params are invalid")
	}
	if cursor != "" {
		return encodeError(request.ID, api.CodeInvalidInput, fmt.Sprintf("unknown %s cursor %q", request.Method, cursor))
	}
	switch request.Method {
	case api.MCPMethodResourcesList:
		return encodeValue(request.ID, api.MCPResourcesListResult{Resources: ResourceCatalog()})
	case api.MCPMethodResourcesTemplatesList:
		return encodeValue(request.ID, api.MCPResourcesTemplatesListResult{ResourceTemplates: []api.MCPResourceTemplate{}})
	default:
		return encodeValue(request.ID, api.MCPPromptsListResult{Prompts: PromptCatalog()})
	}
}

// handleResourcesRead returns one embedded Kodema documentation resource by URI.
func handleResourcesRead(request api.MCPRequest) []byte {
	var params api.MCPResourcesReadParams
	if err := json.Unmarshal(request.Params, &params); err != nil {
		return encodeError(request.ID, api.CodeInvalidInput, "resources/read params are invalid")
	}
	result, ok := readDocResource(params.URI)
	if !ok {
		return encodeErrorNumber(request.ID, api.MCPCodeResourceNotFound, api.CodeNotFound, fmt.Sprintf("unknown MCP resource %q", params.URI))
	}
	return encodeValue(request.ID, result)
}

// handlePromptsGet renders one embedded Kodema documentation prompt.
func handlePromptsGet(request api.MCPRequest) []byte {
	var params api.MCPPromptsGetParams
	if err := json.Unmarshal(request.Params, &params); err != nil {
		return encodeError(request.ID, api.CodeInvalidInput, "prompts/get params are invalid")
	}
	result, errCode, errMsg := getDocPrompt(params.Name, params.Arguments)
	if errCode != "" {
		return encodeError(request.ID, errCode, errMsg)
	}
	return encodeValue(request.ID, result)
}

// handleToolsCall routes one named operation through the shared router with the
// presented credential and either the canonical api.Request envelope or flat
// top-level operation fields as arguments. The id is the already-validated
// JSON-RPC id; the arguments object is decoded with the named operation's own
// api.MaxEnvelopeBytes bound.
func (edge *Edge) handleToolsCall(ctx context.Context, credential string, id json.RawMessage, params api.MCPToolsCallParams) []byte {
	operation := params.Name // DecodeMCPToolsCall already canonicalized the name.
	decoded, err := api.DecodeMCPOperationArguments(operation, params.Arguments)
	if err != nil {
		return encodeError(id, api.CodeInvalidInput, messageOf(err))
	}

	result, err := edge.router.Invoke(ctx, ops.Invocation{
		Operation:  authorize.OperationName(operation),
		Credential: credential,
		Request:    decoded,
	})
	if err != nil {
		return encodeToolFault(id, err)
	}
	if result.Operation != operation {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	rawResult, err := json.Marshal(result)
	if err != nil {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	if len(rawResult) > api.MaxOperationResponseBytes(operation) {
		return encodeError(id, api.CodeInternalFailure,
			"MCP result exceeds the maximum allowed size")
	}
	encoded, err := api.EncodeMCPResult(result)
	if err != nil {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	return encodeResult(id, encoded)
}

func encodeValue(id json.RawMessage, value any) []byte {
	encoded, err := json.Marshal(value)
	if err != nil {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	return encodeResult(id, encoded)
}

// encodeResult renders one successful JSON-RPC response.
func encodeResult(id json.RawMessage, result json.RawMessage) []byte {
	response := api.MCPResponse{JSONRPC: api.MCPJSONRPC, ID: id, Result: result}
	encoded, err := json.Marshal(response)
	if err != nil {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	return encoded
}

// encodeError renders one public refusal. The MCP code is the declared mapping
// of the public code and the data body carries the stable api.Error.
func encodeError(id json.RawMessage, code string, message string) []byte {
	number, ok := api.MCPErrorCode(code)
	if !ok {
		code = api.CodeInternalFailure
		message = "internal failure"
		number, _ = api.MCPErrorCode(code)
	}
	return encodeErrorNumber(id, number, code, message)
}

func encodeErrorNumber(id json.RawMessage, number int, code string, message string) []byte {
	if message == "" {
		message = code
	}
	data, err := api.EncodeMCPErrorData(api.Error{Code: code, Message: message})
	if err != nil {
		code = api.CodeInternalFailure
		message = "internal failure"
		data, _ = api.EncodeMCPErrorData(api.Error{Code: code, Message: message})
		number, _ = api.MCPErrorCode(code)
	}
	response := api.MCPResponse{
		JSONRPC: api.MCPJSONRPC,
		ID:      id,
		Error:   &api.MCPError{Code: number, Message: message, Data: data},
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return []byte(`{"jsonrpc":"2.0","error":{"code":-32603,"message":"internal failure"}}`)
	}
	return encoded
}

// encodeFault maps a typed router fault to its public code and message. An
// unexpected error becomes a generic internal failure that never renders its
// cause.
func encodeFault(id json.RawMessage, err error) []byte {
	public := ops.PublicFault(err)
	return encodeError(id, public.Code, public.Message)
}

// encodeToolFault maps a typed router refusal from tools/call: domain,
// authorization and operational refusals render as an MCP CallToolResult with
// isError=true carrying the sanitized public api.Error, while unauthenticated
// and internal/unexpected failures remain JSON-RPC errors.
func encodeToolFault(id json.RawMessage, err error) []byte {
	public := ops.PublicFault(err)
	if !api.IsMCPToolErrorCode(public.Code) {
		return encodeError(id, public.Code, public.Message)
	}
	encoded, encodeErr := api.EncodeMCPToolError(public)
	if encodeErr != nil {
		return encodeError(id, api.CodeInternalFailure, "internal failure")
	}
	return encodeResult(id, encoded)
}

// requestID recovers the request id for a response to a message that failed
// strict validation. An unparseable message has no recoverable id and gets none;
// a parseable message with a missing or invalid id gets a safe numeric id so the
// response stays a valid JSON-RPC response.
func requestID(body []byte) json.RawMessage {
	var envelope struct {
		ID json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil
	}
	trimmed := strings.TrimSpace(string(envelope.ID))
	if trimmed == "" || trimmed == "null" {
		return json.RawMessage("0")
	}
	var value any
	if err := json.Unmarshal([]byte(trimmed), &value); err != nil {
		return json.RawMessage("0")
	}
	switch value.(type) {
	case string, float64:
		return json.RawMessage(trimmed)
	default:
		return json.RawMessage("0")
	}
}

// messageOf returns the public message of a decode refusal without rendering any
// private cause or echoing the request body.
func messageOf(err error) string {
	if typed, ok := errors.AsType[*fault.Error](err); ok {
		if typed.Message() != "" {
			return typed.Message()
		}
	} else if public, ok := errors.AsType[*api.Error](err); ok && public != nil && public.Message != "" {
		return public.Message
	}
	return "invalid MCP request"
}
