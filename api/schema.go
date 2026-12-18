package api

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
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
			"expected_version": expectedVersionSchema(operation),
			"idempotency_key":  map[string]any{"type": "string", "maxLength": MaxIdempotencyKeyBytes},
		},
		"required": envelopeRequired,
	}
	if codec.RequiresIdempotencyKey {
		envelope["properties"].(map[string]any)["idempotency_key"] = map[string]any{
			"type": "string", "minLength": 1, "maxLength": MaxIdempotencyKeyBytes, "pattern": "^[A-Za-z0-9._:-]+$",
		}
	}
	return json.Marshal(envelope)
}

func expectedVersionSchema(operation string) map[string]any {
	switch operation {
	case "thread.create_and_start":
		// Historical Go envelopes include an explicit null here.
		return map[string]any{"type": "null"}
	case "thread.start", "thread.restart", "thread.ask", "thread.reply", OperationCodingDefaultsSet, OperationCodingDefaultsClear, OperationAdoptRevision, OperationResetRevision:
		return map[string]any{"type": "integer", "minimum": 1, "maximum": MaxSafeRevision}
	default:
		return map[string]any{"type": "integer", "minimum": 1}
	}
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
	for _, field := range reflect.VisibleFields(typ) {
		if !field.IsExported() || field.Anonymous {
			continue
		}
		name, omitempty, ok := schemaJSONName(field)
		if !ok {
			continue
		}
		properties[name] = p.projectField(field)
		if !omitempty && !(len(field.Index) > 1 && typ.Field(field.Index[0]).Type.Kind() == reflect.Pointer) {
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
	switch typ {
	case reflect.TypeFor[PipelineStartRequest]():
		schema["dependentRequired"] = map[string]any{"work_attempt": []string{"yaml"}}
	case reflect.TypeFor[ThreadCreateAndStartRequest]():
		schema["description"] = runRolloutDescription
		properties["intent"] = map[string]any{"type": "string", "const": IntentBuild}
		schema["if"] = map[string]any{"not": map[string]any{"required": []string{"intent"}}}
		schema["then"] = map[string]any{"required": []string{"pipeline_id"}}
	case reflect.TypeFor[ThreadStartRequest](), reflect.TypeFor[ThreadRestartRequest]():
		schema["description"] = runRolloutDescription
		schema["if"] = map[string]any{"required": []string{"intent"}, "properties": map[string]any{"intent": map[string]any{"enum": []string{IntentStage, IntentDelivery}}}}
		schema["then"] = map[string]any{"required": []string{"pipeline_id"}}
	case reflect.TypeFor[TurnCompleteRequest]():
		schema["dependentRequired"] = map[string]any{"expected_plan_revision": []string{"plan_ref"}}
	case reflect.TypeFor[InboxItem]():
		// Older noncoding reviews carry free-form explanations.
		properties["stale_reason"].(map[string]any)["description"] = "Coding reviews: " + strings.Join(staleReasons, ", ") + ". Legacy reviews may carry free-form text."
	case reflect.TypeFor[ExecutionWorkOrder]():
		return workOrderSchema(properties, p.projectStruct(reflect.TypeFor[CodingPin]()))
	case reflect.TypeFor[CodingPin](), reflect.TypeFor[RevisionRepairResult]():
		applyPinRules(schema)
	case reflect.TypeFor[ThreadReadResult](), reflect.TypeFor[TurnPinnedContext]():
		// A legacy partial row can contain a work ref or plan. Any new
		// coding-only field requires the entire pin, even without base_commit.
		markers := threadPinFields
		if typ == reflect.TypeFor[TurnPinnedContext]() {
			markers = turnPinFields
		}
		present := make([]any, 0, len(markers))
		for _, name := range markers {
			present = append(present, map[string]any{"required": []string{name}})
		}
		pin := p.projectStruct(reflect.TypeFor[CodingPin]())
		delete(pin, "additionalProperties") // the enclosing DTO owns its other members
		schema["if"] = map[string]any{"anyOf": present}
		schema["then"] = pin
	}
	return schema
}

const runRolloutDescription = "Continuity fields are reserved during rollout. Servers without governed admission return unsupported_capability; never retry by dropping intent or guards."

// applyPinRules describes the discriminators shared by every flat pin.
// An unborn ref is required at zero and also possible after a rotation at
// positive revision. JSON Schema cannot compare SHA values; CodingPin.Validate
// additionally checks the derived checkout and repository object format.
func applyPinRules(schema map[string]any) {
	actorKinds := func(kinds ...string) map[string]any {
		return map[string]any{"properties": map[string]any{"kind": map[string]any{"enum": kinds}}}
	}
	schema["if"] = map[string]any{"properties": map[string]any{"work_revision": map[string]any{"const": 0}}}
	schema["then"] = map[string]any{"properties": map[string]any{
		"work_ref_unborn": map[string]any{"const": true},
		"work_commit":     false, "work_origin": false, "work_actor": false, "work_at": false,
		"work_execution_id": false, "work_action_name": false, "summary_ref": false,
	}}
	schema["else"] = map[string]any{
		"required": []string{"work_commit", "work_origin", "work_actor", "work_at"},
		"if":       map[string]any{"properties": map[string]any{"work_origin": map[string]any{"const": "producer"}}},
		"then": map[string]any{
			"required":   []string{"work_execution_id", "work_action_name"},
			"properties": map[string]any{"work_actor": actorKinds("service", "execution")},
		},
		"else": map[string]any{"properties": map[string]any{
			"work_actor":        actorKinds("human"),
			"work_execution_id": false, "work_action_name": false, "summary_ref": false,
		}},
	}
}

// Work orders are a discriminated union. A v2 order cannot silently match
// the legacy branch if its binding, revision or other required fields vanish.
func workOrderSchema(properties, pin map[string]any) map[string]any {
	legacy := maps.Clone(properties)
	for _, key := range workOrderV2Fields {
		delete(legacy, key)
	}
	legacy["version"] = map[string]any{"type": "integer", "const": 1}
	properties["version"] = map[string]any{"type": "integer", "const": 2}
	maps.Copy(properties, pin["properties"].(map[string]any))
	properties["title"] = map[string]any{"type": "string", "minLength": 1, "x-maxBytes": MaxSubjectValueBytes}
	properties["description"] = map[string]any{"type": "string", "x-maxBytes": ThreadMaxBodyBytes}
	properties["instruction"] = map[string]any{"type": "string", "x-maxBytes": ThreadMaxBodyBytes}
	properties["handoff_answer"] = map[string]any{"type": "string", "x-maxBytes": ThreadMaxBodyBytes}
	properties["references"] = map[string]any{"type": "array", "maxItems": ThreadMaxRefs, "items": map[string]any{"type": "string", "minLength": 1, "x-maxBytes": ThreadMaxRefBytes}}
	metadata := maps.Clone(properties["metadata"].(map[string]any))
	metadata["x-maxBytes"] = MaxThreadMetadataBytes
	properties["metadata"] = metadata
	required := append(slices.Clone(pin["required"].([]string)), "version", "thread_id", "title", "description", "metadata", "intent")
	sort.Strings(required)
	pin["properties"] = properties
	pin["required"] = required
	pin["x-maxBytes"] = MaxWorkOrderBytes
	return map[string]any{"oneOf": []any{
		map[string]any{"type": "object", "additionalProperties": false, "properties": legacy,
			"dependentRequired": map[string]any{"version": []string{"thread_id"}, "thread_id": []string{"version"}, "parent_id": []string{"version"}}},
		pin,
	}}
}

// projectField projects one struct field and applies its bound tag.
func (p *schemaProjector) projectField(field reflect.StructField) map[string]any {
	if field.Tag.Get("schema") == "legacy_claim" {
		return p.projectType(reflect.TypeFor[TurnClaimContext]())
	}
	schema := p.projectType(field.Type)
	if field.Type == reflect.TypeFor[*WorkAttempt]() {
		schema["description"] = "Reserved during rollout; requires managed work verification and sandbox linkage."
	}
	applyFieldSchemaTag(schema, field.Tag.Get("schema"))
	return schema
}

// applyFieldSchemaTag attaches declared field-level bounds from the `schema`
// struct tag.
func applyFieldSchemaTag(schema map[string]any, tag string) {
	switch tag {
	case "coding_version", "revision":
		schema["minimum"] = 0
		if tag == "coding_version" {
			schema["minimum"] = 1
		}
		schema["maximum"] = MaxSafeRevision
	case "oid", "tip":
		const oid = `(?!(?:0{40}|0{64})$)(?:[0-9a-f]{40}|[0-9a-f]{64})`
		schema["pattern"] = "^" + oid + "$"
		if tag == "tip" {
			schema["pattern"] = "^(?:" + oid + ")?$"
		}
	case "key":
		schema["pattern"] = "^[a-z][a-z0-9_-]{0,63}$"
	case "action":
		schema["maxLength"] = 64
		schema["pattern"] = "^[a-z][a-z0-9]*(?:-[a-z0-9]+)*$"
	case "target_ref", "work_ref":
		schema["maxLength"] = len("refs/heads/") + maxIDLength
		// Mirror ValidBranchName, including every segment's .lock suffix.
		const branch = `(?!.*(?:\.\.|//|/\.|\.lock(?:/|$)|[/.]$))[A-Za-z0-9_][A-Za-z0-9_./-]*$`
		schema["pattern"] = `^refs/heads/(?!HEAD$|(?:internal|work)(?:/|$))` + branch
		if tag == "work_ref" {
			schema["pattern"] = `^refs/heads/(?=work/)` + branch
		}
	case "repository":
		schema["maxLength"] = maxIDLength
		schema["pattern"] = "^(?!admin(?:/|$))[a-z0-9_.-]+(?:/[a-z0-9_.-]+)*$"
	case "intent":
		schema["enum"] = []string{IntentBuild, IntentStage, IntentDelivery}
	case "instruction":
		schema["x-maxBytes"] = ThreadMaxBodyBytes
		schema["pattern"] = `\S`
	case "reason", "note":
		schema["x-maxBytes"] = MaxNoteBytes
		if tag == "reason" {
			schema["pattern"] = `\S`
		}
	case "field":
		schema["x-maxBytes"] = 128
	case "run_refs":
		schema["maxItems"] = ThreadMaxRefs
		schema["items"] = map[string]any{"type": "string", "pattern": "^kv:(?://(?:kv:)?)?sha256:[0-9a-f]{64}$", "maxLength": ThreadMaxRefBytes}
	case "report_refs":
		schema["maxItems"] = 1
		applyFieldSchemaTag(schema["items"].(map[string]any), "kv_key")
	case "feedback":
		schema["maxItems"] = 8
	case "history":
		schema["maxItems"] = 32
	case "actor_kind":
		schema["enum"] = principalKinds
	case "origin":
		schema["enum"] = []string{"producer", "adoption"}
	case "check_kind":
		schema["enum"] = []string{"check", "review", "delivery"}
	case "check_status":
		schema["enum"] = []string{"pending", "passed", "failed", "missing"}
	case "change_kind":
		schema["enum"] = []string{"bound", "published", "adopted", "reset"}
	case "revise":
		schema["const"] = "revise"
	case "stale_reason":
		schema["enum"] = staleReasons
	case "continuity_reason":
		schema["enum"] = slices.Sorted(maps.Keys(continuityReasonCodes))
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
		if option == "omitempty" || option == "omitzero" {
			omitempty = true
		}
	}
	return name, omitempty, true
}
