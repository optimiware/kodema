package pipeline

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// ResolvedCodingContext is supplied by the trusted admission owner after
// selection, authorization and observation. ExpectedBase is the current
// target tip only when requested, independent of the original BaseCommit.
type ResolvedCodingContext struct {
	Intent       string
	Pin          api.CodingPin
	ExpectedBase string
	Feedback     []api.RevisionFeedback
}

// These names may not redirect trusted context. They never create bindings.
func reservedSource(key string) string {
	switch key {
	case "resource_id", "resource":
		return "thread.repository_resource_id"
	case "repo_path":
		return "thread.repository"
	}
	if api.ValidThreadSource("thread." + key) {
		return "thread." + key
	}
	return ""
}

// BindingError carries the public field and reason for the admission owner.
// The wrapping fault supplies invalid_input without disclosing the value.
type BindingError struct {
	Reason string
	Field  id.InputKey
}

func (e *BindingError) Error() string {
	return fmt.Sprintf("%s: %s", e.Reason, e.Field)
}

// NormalizeReferences canonicalizes KV pointers after fingerprinting the
// submitted spelling. Opaque question pointers remain inert.
func NormalizeReferences(refs []string) []string {
	out := slices.Clone(refs)
	for i, ref := range out {
		if key, _, ok := api.ParseKVRef(ref); ok && ref == strings.TrimSpace(ref) {
			out[i] = key
		}
	}
	return out
}

// workOrder freezes one brief. A bound order takes its entire revision from
// the authorized observation, never a mixture of topic and coding fields.
func (thread ThreadContext) workOrder(metadata map[string]string) (*WorkOrder, error) {
	if thread.ThreadID == "" {
		return nil, nil
	}
	var pin *api.CodingPin
	if thread.Coding != nil {
		pin = &thread.Coding.Pin
		for key := range metadata {
			if reservedSource(key) != "" {
				return nil, invalidInputf("metadata field %q shadows coding context", key)
			}
		}
		if metadata == nil {
			metadata = map[string]string{}
		}
	}
	order := api.NewWorkOrderDocument(string(thread.ThreadID), string(thread.ParentID), pin)
	if coding := thread.Coding; coding != nil {
		order.Intent, order.ExpectedBase, order.Feedback = coding.Intent, coding.ExpectedBase, coding.Feedback
	} else {
		// Source context from a trigger is descriptive, never a binding.
		order.RepositoryResourceID, order.WorkRef, order.WorkCommit = thread.RepositoryResourceID, thread.WorkRef, thread.WorkCommit
		order.PlanRef, order.PlanRevision = thread.PlanRef, thread.PlanRevision
	}
	order.Title, order.Description, order.Metadata = thread.Title, thread.Description, metadata
	order.References, order.HandoffAnswer = NormalizeReferences(thread.References), thread.HandoffAnswer
	order.Instruction = effectiveInstruction(order.Intent, thread.Instruction, thread.HandoffAnswer, thread.Description)
	if thread.RetryBrief != nil && pin == nil {
		order.Instruction = *thread.RetryBrief
	}
	return &order, nil
}

func effectiveInstruction(intent, explicit, answer, description string) string {
	if intent == "" || intent == api.IntentBuild {
		return cmp.Or(explicit, answer, description)
	}
	return cmp.Or(explicit, answer)
}

// resolveInputs resolves each declaration exactly once. Ordinary and bound
// keys share the same namespace. Only absence (not an empty caller string)
// permits a default, and even an absent bound value keeps its provenance.
func resolveInputs(specs []InputSpec, caller map[id.InputKey]string, order *WorkOrder) (map[id.InputKey]string, map[id.InputKey]string, error) {
	declared := make(map[id.InputKey]bool, len(specs))
	var values, bindings map[id.InputKey]string
	for _, spec := range specs {
		key := spec.Key
		if _, err := id.ParseInputKey(string(key)); err != nil || !spec.Kind.Valid() || declared[key] {
			return nil, nil, invalidInputf("invalid or duplicate input declaration %q", key)
		}
		declared[key] = true
		value, present := caller[key]
		if spec.From != "" {
			if present {
				return nil, nil, fault.Wrap(fault.InvalidInput, fmt.Sprintf("bound input %q cannot be supplied", key),
					&BindingError{Reason: "invalid_field", Field: key})
			}
			resolved, known := order.Binding(spec.From)
			if !known || spec.Kind != InputString || spec.Default != nil {
				return nil, nil, invalidInputf("invalid thread binding for %q", key)
			}
			if bindings == nil {
				bindings = make(map[id.InputKey]string)
			}
			bindings[key] = spec.From
			value, present = resolved, resolved != ""
		} else if spec.Default != nil {
			if !present {
				value, present = *spec.Default, true
			} else if err := validateInputValue(spec, *spec.Default); err != nil {
				return nil, nil, invalidInputWrap(fmt.Sprintf("declared input %q has invalid default", key), err)
			}
		}
		if !present {
			if !spec.Required && spec.From != "thread.expected_base" {
				continue
			}
			if spec.From != "" {
				return nil, nil, fault.Wrap(fault.InvalidInput, fmt.Sprintf("required input %q (%s) is missing", key, spec.From),
					&BindingError{Reason: "missing_input", Field: key})
			}
			return nil, nil, invalidInputf("required input %q is missing", key)
		}
		if err := validateInputValue(spec, value); err != nil {
			return nil, nil, err
		}
		if values == nil {
			values = make(map[id.InputKey]string)
		}
		values[key] = value
	}
	for key := range caller {
		if !declared[key] {
			return nil, nil, invalidInputf("input %q is not declared", key)
		}
	}
	return values, bindings, nil
}

func validateSubjects(actions []definition.Action, values map[id.InputKey]string) error {
	for _, action := range actions {
		if action.Request == nil {
			continue
		}
		if action.Request.Assignment == "" {
			return invalidInputf("action %q request assignment is empty", action.Name)
		}
		if action.Request.Subject.Len() == 0 {
			return invalidInputf("action %q request has no subject", action.Name)
		}
		remaining := false
		for name, field := range action.Request.Subject.Fields() {
			value := field.Literal
			if field.Kind == definition.SubjectReference && field.Reference.Input {
				var present bool
				value, present = values[id.InputKey(field.Reference.Key)]
				if !present && field.Reference.Optional {
					continue
				}
			}
			remaining = true
			if len(value) > api.MaxSubjectValueBytes {
				return invalidInputf("action %q subject field %q exceeds the value limit", action.Name, name)
			}
		}
		if !remaining {
			return invalidInputf("action %q request subject has no remaining fields after omitting absent optional inputs", action.Name)
		}
	}
	return nil
}

// validateOrder owns the relationship between an immutable order and its
// snapshot. It does not infer any declarations from input names or YAML.
func (input Snapshot) validateOrder() error {
	w := input.WorkOrder
	if input.coding != w.IsCoding() {
		return invalidInputf("work order version differs from admission")
	}
	if w != nil {
		if err := w.Validate(); err != nil {
			return invalidInputWrap("invalid admitted work order", err)
		}
		if _, err := w.ForThread(string(input.ThreadID), string(input.ParentID)); err != nil {
			return invalidInputWrap("invalid work order owner", err)
		}
	}
	if text := input.ExplicitInstruction; text != "" && (w == nil || text != w.Instruction ||
		!utf8.ValidString(text) || strings.ContainsRune(text, 0) || strings.TrimSpace(text) == "" || len(text) > api.ThreadMaxBodyBytes) {
		return invalidInputf("invalid explicit instruction in work order")
	}
	if w.IsCoding() && (input.CompletesThread == nil || input.WritesWorkRef == nil ||
		w.Title != input.Title || w.Description != input.Description || !maps.Equal(w.Metadata, input.Metadata) ||
		!slices.Equal(w.References, input.References) || input.Conversation == nil ||
		effectiveInstruction(w.Intent, input.ExplicitInstruction, w.HandoffAnswer, w.Description) != w.Instruction) {
		return invalidInputf("coding work order differs from its thread snapshot")
	}
	observed := false
	for key, source := range input.InputBindings {
		expected, ok := w.Binding(source)
		if _, err := id.ParseInputKey(string(key)); err != nil || !ok {
			return invalidInputf("invalid admitted binding for %q", key)
		}
		value, present := input.Inputs[key]
		if value != expected || present != (expected != "") {
			return invalidInputf("bound input %q differs from work order", key)
		}
		observed = observed || source == "thread.expected_base"
	}
	if observed != (w != nil && w.ExpectedBase != "") {
		return invalidInputf("target observation differs from admitted bindings")
	}
	return nil
}
