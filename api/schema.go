package api

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"time"
)

// OperationInputSchema returns the field-level MCP tools/list inputSchema of one
// registered operation. The schema is the shared request envelope
// (input/expected_version/idempotency_key) whose input member is projected from
// the same table entry the REST edge decodes with. Unknown operations, empty
// names and resource operations are refused with invalid_input.
func OperationInputSchema(operation string) (json.RawMessage, error) {
	if resolved, ok := MCPToolOperationName(operation); ok {
		operation = resolved
	}
	spec, ok := operationCodecSpecs[operation]
	if !ok {
		return nil, invalid("unknown operation %q", operation)
	}
	route, ok := LookupRoute(operation)
	if !ok {
		return nil, invalid("unknown operation %q", operation)
	}
	codec, ok := operationCodecFor(operation)
	if !ok {
		return nil, invalid("unknown operation %q", operation)
	}
	input := schemaForType(spec.inputType, make(map[reflect.Type]bool))
	addRequiredInputFields(input, codec.MCPRouteParams)
	if branches, ok := inputSelectionBranches[operation]; ok {
		oneOf := make([]any, 0, len(branches))
		for _, required := range branches {
			oneOf = append(oneOf, map[string]any{"required": []string{required}})
		}
		input["oneOf"] = oneOf
	}
	envelopeRequired := []string{"input"}
	if codec.RequiresIdempotencyKey {
		envelopeRequired = append(envelopeRequired, "idempotency_key")
	}
	if codec.RequiresExpectedVersion {
		envelopeRequired = append(envelopeRequired, "expected_version")
	}
	sort.Strings(envelopeRequired)
	envelope := map[string]any{
		"type":                 "object",
		"title":                route.InputSchema,
		"additionalProperties": false,
		"properties": map[string]any{
			"input":            input,
			"expected_version": map[string]any{"type": "integer", "minimum": 1},
			"idempotency_key":  map[string]any{"type": "string", "maxLength": MaxIdempotencyKeyBytes},
		},
		"required": envelopeRequired,
	}
	return json.Marshal(envelope)
}

// addRequiredInputFields merges the operation's required route-derived input
// fields (for example project_id or service_id) into the projected input
// schema's required list so the published JSON Schema matches runtime
// validation.
func addRequiredInputFields(input map[string]any, params []RouteParam) {
	if len(params) == 0 {
		return
	}
	seen := make(map[string]bool)
	var required []string
	if existing, ok := input["required"].([]string); ok {
		for _, name := range existing {
			if !seen[name] {
				seen[name] = true
				required = append(required, name)
			}
		}
	}
	for _, param := range params {
		topLevel, _, _ := strings.Cut(param.Field, ".")
		if topLevel == "" || seen[topLevel] {
			continue
		}
		seen[topLevel] = true
		required = append(required, topLevel)
	}
	if len(required) > 0 {
		sort.Strings(required)
		input["required"] = required
	}
}

// inputSelectionBranches advertises the exclusive input selections of an
// operation whose request requires exactly one of two members.
var inputSelectionBranches = map[string][]string{
	"pipeline.start": {"pipeline_id", "yaml"},
	"kv.put":         {"text", "data_base64"},
}

// schemaProjector projects Go types into JSON Schema objects. When components
// is non-nil, named structs are registered once under components[name] and
// referenced via {"$ref": "#/components/schemas/" + name}; when components is
// nil, every type is expanded inline for MCP tools/list schemas.
type schemaProjector struct {
	components map[string]map[string]any
	visiting   map[reflect.Type]bool
}

var (
	schemaTimeType       = reflect.TypeOf(time.Time{})
	schemaRawMessageType = reflect.TypeOf(json.RawMessage(nil))
)

// newComponentSchemaProjector builds a projector that emits reusable
// #/components/schemas/<TypeName> references for named struct types.
func newComponentSchemaProjector() *schemaProjector {
	return &schemaProjector{
		components: make(map[string]map[string]any),
		visiting:   make(map[reflect.Type]bool),
	}
}

// schemaForType projects one Go type into a JSON Schema object. Nested declared
// structs become strict objects; typed maps (for example map[string]string
// task and resource binding metadata, inputs, and outputs) advertise their
// value schema via additionalProperties; raw JSON remains an opaque object.
func schemaForType(typ reflect.Type, seen map[reflect.Type]bool) map[string]any {
	if seen == nil {
		seen = make(map[reflect.Type]bool)
	}
	return (&schemaProjector{visiting: seen}).projectType(typ)
}

// projectType projects one Go type, returning a $ref when component mode is
// active and typ is a named struct.
func (p *schemaProjector) projectType(typ reflect.Type) map[string]any {
	if typ == nil {
		return map[string]any{"type": "object"}
	}
	typ = indirectSchemaType(typ)
	if typ == nil {
		return map[string]any{"type": "object"}
	}
	if typ == schemaTimeType {
		return map[string]any{"type": "string", "format": "date-time"}
	}
	if typ == schemaRawMessageType {
		return map[string]any{"type": "object"}
	}
	if typ.Kind() == reflect.Slice && typ.Elem().Kind() == reflect.Uint8 {
		return map[string]any{"type": "string", "format": "byte"}
	}
	if typ.Kind() == reflect.Struct && p.components != nil && typ.Name() != "" {
		return p.refStruct(typ)
	}
	if p.visiting[typ] {
		return map[string]any{"type": "object"}
	}
	switch typ.Kind() {
	case reflect.Struct:
		p.visiting[typ] = true
		defer delete(p.visiting, typ)
		return p.projectStruct(typ)
	case reflect.Slice:
		return map[string]any{"type": "array", "items": p.projectType(typ.Elem())}
	case reflect.Map:
		if typ.Elem().Kind() == reflect.Interface {
			return map[string]any{"type": "object"}
		}
		return map[string]any{
			"type":                 "object",
			"additionalProperties": p.projectType(typ.Elem()),
		}
	case reflect.String:
		return map[string]any{"type": "string"}
	case reflect.Bool:
		return map[string]any{"type": "boolean"}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return map[string]any{"type": "integer"}
	case reflect.Float32, reflect.Float64:
		return map[string]any{"type": "number"}
	default:
		return map[string]any{"type": "object"}
	}
}

// refStruct registers a named struct in components and returns a $ref to it.
func (p *schemaProjector) refStruct(typ reflect.Type) map[string]any {
	name := typ.Name()
	if _, exists := p.components[name]; !exists {
		// Reserve the entry before recursing so self-referential structs emit a
		// valid $ref instead of recursing indefinitely.
		p.components[name] = nil
		p.components[name] = p.projectStruct(typ)
	}
	return map[string]any{"$ref": "#/components/schemas/" + name}
}

// projectStruct builds the strict object schema of a struct type.
func (p *schemaProjector) projectStruct(typ reflect.Type) map[string]any {
	properties := make(map[string]any)
	required := make([]string, 0, typ.NumField())
	for index := 0; index < typ.NumField(); index++ {
		field := typ.Field(index)
		if !field.IsExported() {
			continue
		}
		name, omitempty, ok := schemaJSONName(field)
		if !ok {
			continue
		}
		properties[name] = p.projectField(field)
		if !omitempty {
			required = append(required, name)
		}
	}
	schema := map[string]any{
		"type":                 "object",
		"additionalProperties": false,
		"properties":           properties,
	}
	if len(required) > 0 {
		sort.Strings(required)
		schema["required"] = required
	}
	return schema
}

// projectField projects one struct field and applies its bound tag.
func (p *schemaProjector) projectField(field reflect.StructField) map[string]any {
	schema := p.projectType(field.Type)
	applyFieldSchemaTag(schema, field.Tag.Get("schema"))
	return schema
}

// applyFieldSchemaTag attaches declared field-level bounds from the `schema`
// struct tag.
func applyFieldSchemaTag(schema map[string]any, tag string) {
	switch tag {
	case "id":
		schema["minLength"] = 1
		schema["maxLength"] = maxIDLength
	case "yaml":
		schema["minLength"] = 1
		schema["maxLength"] = MaxInlineYAMLEncodedBytes
	case "secret":
		schema["minLength"] = 1
		schema["maxLength"] = MaxEventDataBytes
	case "token":
		schema["minLength"] = 1
		schema["maxLength"] = MaxCredentialBytes
	case "ttl", "version":
		schema["minimum"] = 1
	case "nullable":
		// The model subset's assistant content is the only nullable string.
		schema["type"] = []string{"string", "null"}
	case "messages":
		schema["maxItems"] = MaxModelMessages
	case "tools":
		schema["maxItems"] = MaxToolDeclarations
		schema["x-maxBytes"] = MaxToolSchemasBytes
	case "tool_calls":
		schema["maxItems"] = MaxToolCallsPerMessage
	case "tool_parameters":
		schema["x-maxBytes"] = MaxToolParametersBytes
	case "tool_arguments":
		schema["maxLength"] = MaxToolArgumentsBytes
	case "tool_name":
		schema["minLength"] = 1
		schema["maxLength"] = MaxToolNameBytes
		schema["pattern"] = "^[A-Za-z0-9_-]+$"
	case "kv_key":
		schema["minLength"] = KVKeyLength
		schema["maxLength"] = KVKeyLength
		schema["pattern"] = "^kv:sha256:[0-9a-f]{64}$"
	}
}

// indirectSchemaType strips pointer indirection.
func indirectSchemaType(typ reflect.Type) reflect.Type {
	for typ != nil && typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	return typ
}

// schemaJSONName returns the wire name of a struct field and whether it is
// optional (omitempty) or excluded ("-").
func schemaJSONName(field reflect.StructField) (name string, omitempty bool, ok bool) {
	tag, present := field.Tag.Lookup("json")
	if !present {
		return field.Name, false, true
	}
	parts := strings.Split(tag, ",")
	if parts[0] == "-" {
		return "", false, false
	}
	name = parts[0]
	if name == "" {
		name = field.Name
	}
	for _, option := range parts[1:] {
		if option == "omitempty" {
			omitempty = true
		}
	}
	return name, omitempty, true
}
