// Package pipeline declares pipeline definitions and immutable admission
// snapshots.
//
// A pipeline is the API-posted definition: a stable id, a project-unique name,
// exact YAML bytes and an optimistic version. Admission freezes one snapshot
// whose YAML hash is the SHA-256 of the exact admitted bytes, never a
// canonicalized YAML hash; later definition edits cannot mutate it. This
// package declares the values and the pure bounds that registry digest pinning
// and YAML decoding share.
package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// PipelineID identifies one API-posted pipeline definition.
type PipelineID string

// ParsePipelineID validates and converts a pipeline identity.
func ParsePipelineID(value string) (PipelineID, error) {
	if !id.Valid(value) {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("invalid pipeline id %q", value))
	}
	return PipelineID(value), nil
}

// InputKind is the declared type of one admission input.
type InputKind string

const (
	// InputString accepts any UTF-8 string value.
	InputString InputKind = "string"
	// InputNumber accepts a finite decimal number literal.
	InputNumber InputKind = "number"
	// InputBoolean accepts a true/false literal.
	InputBoolean InputKind = "boolean"
)

var inputKinds = [...]InputKind{InputString, InputNumber, InputBoolean}

// Valid reports whether the kind is one of the declared kinds.
func (kind InputKind) Valid() bool {
	for _, candidate := range inputKinds {
		if kind == candidate {
			return true
		}
	}
	return false
}

// InputSpec is one declared pipeline input. Key must be a valid input key;
// Required inputs without a Default must be supplied at admission. When Default
// is non-nil and the caller omits Key, admission populates the default value.
// When Required is false and Default is nil, omitting Key leaves it absent from
// admitted inputs and omits any subject field referencing it cleanly. From
// reserves a string key exclusively for the trusted coding admission path.
type InputSpec struct {
	Key      id.InputKey `json:"key"`
	Kind     InputKind   `json:"kind"`
	Required bool        `json:"required"`
	Default  *string     `json:"default,omitempty"`
	From     string      `json:"from,omitempty"`
}

// ValidateInputs enforces the declared input set, required values, default
// types and typed literals. Extra undeclared values, missing required values
// without a default, and values that do not parse as their declared kind are
// refused with invalid_input.
func ValidateInputs(specs []InputSpec, values map[id.InputKey]string) error {
	declared := make(map[id.InputKey]InputSpec, len(specs))
	for _, spec := range specs {
		if spec.From != "" {
			return invalidInputf("input %q requires a resolved coding context", spec.Key)
		}
		if _, err := id.ParseInputKey(string(spec.Key)); err != nil {
			return fault.Wrap(fault.InvalidInput, "declared input key is invalid", err)
		}
		if !spec.Kind.Valid() {
			return fault.New(fault.InvalidInput, fmt.Sprintf("declared input %q has unknown kind %q", spec.Key, spec.Kind))
		}
		if _, duplicate := declared[spec.Key]; duplicate {
			return fault.New(fault.InvalidInput, fmt.Sprintf("declared input %q is duplicated", spec.Key))
		}
		if spec.Default != nil {
			if err := validateInputValue(spec, *spec.Default); err != nil {
				return fault.Wrap(fault.InvalidInput, fmt.Sprintf("declared input %q has invalid default", spec.Key), err)
			}
		}
		declared[spec.Key] = spec
	}
	for key, value := range values {
		spec, ok := declared[key]
		if !ok {
			return fault.New(fault.InvalidInput, fmt.Sprintf("input %q is not declared", key))
		}
		if err := validateInputValue(spec, value); err != nil {
			return err
		}
	}
	for _, spec := range specs {
		if !spec.Required || spec.Default != nil {
			continue
		}
		if _, present := values[spec.Key]; !present {
			return fault.New(fault.InvalidInput, fmt.Sprintf("required input %q is missing", spec.Key))
		}
	}
	return nil
}

// ResolveInputs validates caller-supplied inputs against specs and returns a
// fresh map containing the caller values merged with declared defaults for any
// omitted inputs that declare a Default. Omitted optional inputs with no
// Default remain absent from the returned map. Caller values are never mutated.
func ResolveInputs(specs []InputSpec, values map[id.InputKey]string) (map[id.InputKey]string, error) {
	if err := ValidateInputs(specs, values); err != nil {
		return nil, err
	}
	var resolved map[id.InputKey]string
	if len(values) > 0 {
		resolved = cloneInputs(values)
	}
	for _, spec := range specs {
		if spec.Default == nil {
			continue
		}
		if _, present := resolved[spec.Key]; present {
			continue
		}
		if resolved == nil {
			resolved = make(map[id.InputKey]string)
		}
		resolved[spec.Key] = *spec.Default
	}
	return resolved, nil
}

func validateInputValue(spec InputSpec, value string) error {
	switch spec.Kind {
	case InputString:
		return nil
	case InputNumber:
		number, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(number) || math.IsInf(number, 0) {
			return fault.New(fault.InvalidInput, fmt.Sprintf("input %q is not a finite number", spec.Key))
		}
		return nil
	case InputBoolean:
		if _, err := strconv.ParseBool(value); err != nil {
			return fault.New(fault.InvalidInput, fmt.Sprintf("input %q is not a boolean", spec.Key))
		}
		return nil
	default:
		return fault.New(fault.InvalidInput, fmt.Sprintf("input %q has unknown kind %q", spec.Key, spec.Kind))
	}
}

// Limits bounds one admitted YAML document. Alias expansion is not supported,
// so MaxAliases is zero: any alias is refused.
type Limits struct {
	MaxYAMLBytes int `json:"max_yaml_bytes"`
	MaxDepth     int `json:"max_depth"`
	MaxAliases   int `json:"max_aliases"`
}

// DefaultLimits is the declared admission bound set: 1 MiB of YAML, 64 levels
// of nesting and no alias expansion.
var DefaultLimits = Limits{
	MaxYAMLBytes: 1 << 20,
	MaxDepth:     64,
	MaxAliases:   0,
}

// CheckYAMLBytes refuses a document larger than the bound.
func (limits Limits) CheckYAMLBytes(size int) error {
	if size > limits.MaxYAMLBytes {
		return fault.New(fault.InvalidInput, fmt.Sprintf("yaml is %d bytes; at most %d are allowed", size, limits.MaxYAMLBytes))
	}
	return nil
}

// CheckDepth refuses a document nested deeper than the bound.
func (limits Limits) CheckDepth(depth int) error {
	if depth > limits.MaxDepth {
		return fault.New(fault.InvalidInput, fmt.Sprintf("yaml depth is %d; at most %d is allowed", depth, limits.MaxDepth))
	}
	return nil
}

// CheckAliases refuses more aliases than the bound. The default bound is zero.
func (limits Limits) CheckAliases(count int) error {
	if count > limits.MaxAliases {
		return fault.New(fault.InvalidInput, fmt.Sprintf("yaml uses %d aliases; at most %d are allowed", count, limits.MaxAliases))
	}
	return nil
}

// PinnedImage is one image reference resolved to an immutable digest before
// admission. A mutable tag never reaches the snapshot.
type PinnedImage struct {
	Reference string `json:"reference"`
	Digest    string `json:"digest"`
}

// PushTrigger is the optional push definition of an API-posted pipeline. Refs
// match either an exact anchored ref or a trailing-slash ref prefix under
// `refs/`; there are no globs, regexes or input mappings.
type PushTrigger struct {
	Repository resource.ResourceID `json:"repository"`
	Service    service.ServiceID   `json:"service"`
	Refs       []string            `json:"refs"`
}

// WorkOrder is the immutable, bounded work specification snapshotted onto new
// thread-rooted executions so workloads and non-container request harnesses
// receive explicit instructions and pinned pointers without consulting the live
// chat room or dumping room history.
type WorkOrder = api.ExecutionWorkOrder

// CloneWorkOrder detaches the nested pin, feedback and run pointers for each
// consumer of the admitted order. Presence of an empty v2 collection matters.
func CloneWorkOrder(order *WorkOrder) *WorkOrder {
	if order == nil {
		return nil
	}
	out := *order
	out.Metadata = maps.Clone(order.Metadata)
	out.References = slices.Clone(order.References)
	out.Feedback = slices.Clone(order.Feedback)
	for i := range out.Feedback {
		out.Feedback[i].References = slices.Clone(order.Feedback[i].References)
	}
	if order.CodingRevision != nil {
		revision := *order.CodingRevision
		if revision.WorkActor != nil {
			actor := *revision.WorkActor
			revision.WorkActor = &actor
		}
		if revision.WorkAt != nil {
			at := *revision.WorkAt
			revision.WorkAt = &at
		}
		out.CodingRevision = &revision
	}
	return &out
}

// SnapshotInput is the admission input for one immutable snapshot. Env carries
// the admitted environment defaults from the definition's `env` mapping; they
// are copied into the snapshot so later definition edits cannot change them.
type SnapshotInput struct {
	YAML            []byte
	Inputs          map[id.InputKey]string
	Env             []definition.EnvVar
	Budget          *definition.Budget
	Images          []PinnedImage
	SecretNames     []id.SecretName
	Requirements    []string
	ThreadID        id.ThreadID
	ParentID        id.ThreadID
	Title           string
	Description     string
	Conversation    []byte
	References      []string
	Metadata        map[string]string
	CompletesThread *bool
	SettlesThread   *bool
	WritesWorkRef   *bool
	WorkOrder       *WorkOrder

	InputBindings       map[id.InputKey]string
	ExplicitInstruction string
}

// Snapshot is the immutable admitted definition. It owns copies of every input
// so a caller cannot mutate admitted data after admission, and its YAML hash is
// the SHA-256 of the exact admitted bytes. Env is the admitted environment
// default set. Conversation is the admitted task conversation bytes and is
// absent (nil) for a thread-free execution; an admitted empty conversation is
// present and empty, which Conversation/HasConversation preserve and the JSON
// form keeps distinct (null versus an empty string). Title and Description
// record the admitted task title and description for task-associated runs.
// CompletesThread records whether execution success completes the owning task
// (defaulting to true when nil/omitted).
type Snapshot struct {
	YAMLSHA256      [32]byte               `json:"yaml_sha256"`
	Inputs          map[id.InputKey]string `json:"inputs,omitempty"`
	Env             []definition.EnvVar    `json:"env,omitempty"`
	Budget          *definition.Budget     `json:"budget,omitempty"`
	Images          []PinnedImage          `json:"images,omitempty"`
	SecretNames     []id.SecretName        `json:"secret_names,omitempty"`
	Requirements    []string               `json:"requirements,omitempty"`
	ThreadID        id.ThreadID            `json:"thread_id,omitempty"`
	ParentID        id.ThreadID            `json:"parent_id,omitempty"`
	Title           string                 `json:"title,omitempty"`
	Description     string                 `json:"description,omitempty"`
	Conversation    []byte                 `json:"conversation"`
	References      []string               `json:"references,omitempty"`
	Metadata        map[string]string      `json:"metadata,omitempty"`
	CompletesThread *bool                  `json:"completes_thread,omitempty"`
	SettlesThread   *bool                  `json:"settles_thread,omitempty"`
	WritesWorkRef   *bool                  `json:"writes_work_ref,omitempty"`
	WorkOrder       *WorkOrder             `json:"work_order,omitempty"`

	// Continuations rebind even the absent optional keys, and keep explicit
	// author intent separate from the WorkOrder's effective instruction.
	InputBindings       map[id.InputKey]string `json:"input_bindings,omitempty"`
	ExplicitInstruction string                 `json:"explicit_instruction,omitempty"`

	yaml []byte
}

// NewSnapshot validates and copies one admission snapshot. Empty YAML is
// refused: a pipeline always has exact admitted bytes.
func NewSnapshot(input SnapshotInput) (Snapshot, error) {
	if len(input.YAML) == 0 {
		return Snapshot{}, fault.New(fault.InvalidInput, "admitted yaml is empty")
	}
	if err := DefaultLimits.CheckYAMLBytes(len(input.YAML)); err != nil {
		return Snapshot{}, err
	}
	for _, image := range input.Images {
		if image.Reference == "" || image.Digest == "" {
			return Snapshot{}, fault.New(fault.InvalidInput, "pinned image requires a reference and a digest")
		}
	}
	for _, name := range input.SecretNames {
		if _, err := id.ParseSecretName(string(name)); err != nil {
			return Snapshot{}, fault.Wrap(fault.InvalidInput, "snapshot secret name is invalid", err)
		}
	}
	for _, requirement := range input.Requirements {
		if requirement == "" {
			return Snapshot{}, fault.New(fault.InvalidInput, "snapshot runtime requirement is empty")
		}
	}
	if err := definition.ValidateBudget(input.Budget); err != nil {
		return Snapshot{}, err
	}
	var budget *definition.Budget
	if input.Budget != nil {
		copied := *input.Budget
		budget = &copied
	}
	if err := input.validateBindings(); err != nil {
		return Snapshot{}, err
	}
	yaml := append([]byte(nil), input.YAML...)
	effective := Snapshot{CompletesThread: input.CompletesThread, SettlesThread: input.SettlesThread}.CompletesThreadOnSuccess()
	return Snapshot{
		YAMLSHA256:      sha256.Sum256(yaml),
		Inputs:          cloneInputs(input.Inputs),
		Env:             cloneEnv(input.Env),
		Budget:          budget,
		Images:          append([]PinnedImage(nil), input.Images...),
		SecretNames:     append([]id.SecretName(nil), input.SecretNames...),
		Requirements:    append([]string(nil), input.Requirements...),
		ThreadID:        input.ThreadID,
		ParentID:        input.ParentID,
		Title:           input.Title,
		Description:     input.Description,
		Conversation:    cloneBytes(input.Conversation),
		References:      append([]string(nil), input.References...),
		Metadata:        cloneMetadata(input.Metadata),
		CompletesThread: &effective,
		WritesWorkRef:   cloneOptionalBool(input.WritesWorkRef),
		WorkOrder:       CloneWorkOrder(input.WorkOrder),
		yaml:            yaml,

		InputBindings:       maps.Clone(input.InputBindings),
		ExplicitInstruction: input.ExplicitInstruction,
	}, nil
}

// OrdinaryInputs returns a detached continuation input set, including resolved
// defaults and explicit empty strings, without resubmitting trusted values.
func (snapshot Snapshot) OrdinaryInputs() map[id.InputKey]string {
	ordinary := cloneInputs(snapshot.Inputs)
	for key := range snapshot.InputBindings {
		delete(ordinary, key)
	}
	return ordinary
}

// CompletesThreadOnSuccess reports whether this execution completing with
// succeeded state completes its owning open thread. Historical snapshots
// sometimes stored both the resolved value and the original YAML alias.
func (snapshot Snapshot) CompletesThreadOnSuccess() bool {
	if snapshot.CompletesThread != nil {
		return *snapshot.CompletesThread
	}
	return snapshot.SettlesThread == nil || *snapshot.SettlesThread
}

// WritesWorkRefEnabled reports whether this execution is treated as a writer
// for its thread's work ref. Conservative default: omitted/nil returns true so
// any execution not explicitly declared read-only is serialized as a writer.
func (snapshot Snapshot) WritesWorkRefEnabled() bool {
	if snapshot.WritesWorkRef == nil {
		return true
	}
	return *snapshot.WritesWorkRef
}

func cloneOptionalBool(value *bool) *bool {
	if value == nil {
		return nil
	}
	copied := *value
	return &copied
}

// YAMLBytes returns a copy of the exact admitted YAML bytes.
func (snapshot Snapshot) YAMLBytes() []byte {
	return append([]byte(nil), snapshot.yaml...)
}

// ConversationBytes returns a copy of the admitted task conversation. It is nil
// when the execution is thread-free and non-nil (possibly empty) when a
// conversation was admitted.
func (snapshot Snapshot) ConversationBytes() []byte {
	return cloneBytes(snapshot.Conversation)
}

// HasConversation reports whether a task conversation was admitted. An admitted
// empty conversation is present; a thread-free execution is absent. The
// distinction is durable: the snapshot keeps it in memory and in its JSON form.
func (snapshot Snapshot) HasConversation() bool {
	return snapshot.Conversation != nil
}

// HashHex returns the lowercase hex SHA-256 of the exact admitted YAML bytes.
func (snapshot Snapshot) HashHex() string {
	return hex.EncodeToString(snapshot.YAMLSHA256[:])
}

// cloneBytes copies exact bytes and preserves nil versus empty: an empty but
// non-nil input stays empty and non-nil, because an admitted empty conversation
// is different from an absent one.
func cloneBytes(value []byte) []byte {
	if value == nil {
		return nil
	}
	out := make([]byte, len(value))
	copy(out, value)
	return out
}

func cloneEnv(values []definition.EnvVar) []definition.EnvVar {
	if values == nil {
		return nil
	}
	out := make([]definition.EnvVar, len(values))
	copy(out, values)
	return out
}

func cloneInputs(values map[id.InputKey]string) map[id.InputKey]string {
	if values == nil {
		return nil
	}
	out := make(map[id.InputKey]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func cloneMetadata(values map[string]string) map[string]string {
	if values == nil {
		return nil
	}
	out := make(map[string]string, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

// Pipeline is one API-posted definition at its current version.
type Pipeline struct {
	ID         PipelineID    `json:"id"`
	Scope      tenancy.Scope `json:"scope"`
	Name       string        `json:"name"`
	YAML       []byte        `json:"-"`
	YAMLSHA256 [32]byte      `json:"yaml_sha256"`
	Version    uint64        `json:"version"`
	Push       *PushTrigger  `json:"push,omitempty"`
}
