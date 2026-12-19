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
	"strings"
	"unicode/utf8"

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
	_, _, err := resolveInputs(specs, values, nil)
	return err
}

// ResolveInputs validates caller-supplied inputs against specs and returns a
// fresh map containing the caller values merged with declared defaults for any
// omitted inputs that declare a Default. Omitted optional inputs with no
// Default remain absent from the returned map. Caller values are never mutated.
func ResolveInputs(specs []InputSpec, values map[id.InputKey]string) (map[id.InputKey]string, error) {
	resolved, _, err := resolveInputs(specs, values, nil)
	return resolved, err
}

func validateInputValue(spec InputSpec, value string) error {
	if !utf8.ValidString(value) || strings.ContainsRune(value, 0) || len(value) > api.MaxRequestBytes {
		return invalidInputf("invalid input %q", spec.Key)
	}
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

type WorkOrder = api.WorkOrderDocument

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
	out.CodingRevision = order.CodingRevision.Clone()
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
	WritesWorkRef   *bool                  `json:"writes_work_ref,omitempty"`
	WorkOrder       *WorkOrder             `json:"work_order,omitempty"`

	// Continuations rebind even the absent optional keys, and keep explicit
	// author intent separate from the WorkOrder's effective instruction.
	InputBindings       map[id.InputKey]string `json:"input_bindings,omitempty"`
	ExplicitInstruction string                 `json:"explicit_instruction,omitempty"`

	yaml   []byte
	coding bool // retain admission kind even if a mutable projection is cleared
}

// validate is shared by construction and both persistence boundaries.
func (s Snapshot) validate() error {
	if len(s.yaml) == 0 {
		return invalidInputf("admitted yaml is empty")
	}
	if err := DefaultLimits.CheckYAMLBytes(len(s.yaml)); err != nil {
		return err
	}
	if err := definition.ValidateBudget(s.Budget); err != nil {
		return err
	}
	for _, requirement := range s.Requirements {
		if requirement == "" {
			return invalidInputf("snapshot runtime requirement is empty")
		}
	}
	if err := s.validateRuntime(); err != nil {
		return err
	}
	return s.validateOrder()
}

func (s Snapshot) validateRuntime() error {
	for _, image := range s.Images {
		if image.Reference == "" || image.Digest == "" {
			return invalidInputf("pinned image requires a reference and a digest")
		}
	}
	for _, name := range s.SecretNames {
		if _, err := id.ParseSecretName(string(name)); err != nil {
			return invalidInputWrap("snapshot secret name is invalid", err)
		}
	}
	return nil
}

// NewSnapshot takes ownership of a detached copy of the admission.
func NewSnapshot(input SnapshotInput) (Snapshot, error) {
	yaml := slices.Clone(input.YAML)
	snapshot := Snapshot{
		YAMLSHA256:      sha256.Sum256(yaml),
		Inputs:          maps.Clone(input.Inputs),
		Env:             slices.Clone(input.Env),
		Budget:          clonePointer(input.Budget),
		Images:          append([]PinnedImage(nil), input.Images...),
		SecretNames:     append([]id.SecretName(nil), input.SecretNames...),
		Requirements:    append([]string(nil), input.Requirements...),
		ThreadID:        input.ThreadID,
		ParentID:        input.ParentID,
		Title:           input.Title,
		Description:     input.Description,
		Conversation:    slices.Clone(input.Conversation),
		References:      append([]string(nil), input.References...),
		Metadata:        maps.Clone(input.Metadata),
		CompletesThread: clonePointer(input.CompletesThread),
		WritesWorkRef:   clonePointer(input.WritesWorkRef),
		WorkOrder:       CloneWorkOrder(input.WorkOrder),
		yaml:            yaml,
		coding:          input.WorkOrder.IsCoding(),

		InputBindings:       maps.Clone(input.InputBindings),
		ExplicitInstruction: input.ExplicitInstruction,
	}
	if err := snapshot.validate(); err != nil {
		return Snapshot{}, err
	}
	if snapshot.CompletesThread == nil {
		snapshot.CompletesThread = new(true)
	}
	return snapshot, nil
}

// Restore attaches the exact YAML to a freshly decoded snapshot. Verify the
// recorded digest and original declarations before applying historical defaults.
func (s Snapshot) Restore(yaml []byte, actions []AdmittedAction) (Snapshot, error) {
	if s.yaml != nil {
		return Snapshot{}, invalidInputf("cannot replace an admitted definition")
	}
	s.yaml = slices.Clone(yaml)
	s.coding = s.WorkOrder.IsCoding()
	if err := s.ValidateRevisions(actions); err != nil {
		return Snapshot{}, err
	}
	if s.CompletesThread == nil {
		s.CompletesThread = new(true)
	}
	return s, nil
}

// OrdinaryInputs returns a detached continuation input set, including resolved
// defaults and explicit empty strings, without resubmitting trusted values.
func (snapshot Snapshot) OrdinaryInputs() map[id.InputKey]string {
	ordinary := maps.Clone(snapshot.Inputs)
	for key := range snapshot.InputBindings {
		delete(ordinary, key)
	}
	return ordinary
}

// CompletesThreadOnSuccess reports whether this execution completing with
// succeeded state completes its owning open thread.
func (snapshot Snapshot) CompletesThreadOnSuccess() bool {
	return snapshot.CompletesThread == nil || *snapshot.CompletesThread
}

// WritesWorkRefEnabled reports whether this execution is treated as a writer
// for its thread's work ref. Conservative default: omitted/nil returns true so
// any execution not explicitly declared read-only is serialized as a writer.
func (snapshot Snapshot) WritesWorkRefEnabled() bool {
	return snapshot.WritesWorkRef == nil || *snapshot.WritesWorkRef
}

func clonePointer[T any](value *T) *T {
	if value == nil {
		return nil
	}
	return new(*value)
}

// YAMLBytes returns a copy of the exact admitted YAML bytes.
func (snapshot Snapshot) YAMLBytes() []byte {
	return slices.Clone(snapshot.yaml)
}

// ConversationBytes returns a copy of the admitted task conversation. It is nil
// when the execution is thread-free and non-nil (possibly empty) when a
// conversation was admitted.
func (snapshot Snapshot) ConversationBytes() []byte {
	return slices.Clone(snapshot.Conversation)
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
