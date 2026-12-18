package pipeline

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strconv"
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

// One scalar grammar for authoring, binding and snapshot verification. Empty
// means absent; zero and false have nonempty representations.
var threadSources = map[string]func(*WorkOrder) string{
	"thread.repository":             func(w *WorkOrder) string { return w.Repository },
	"thread.repository_resource_id": func(w *WorkOrder) string { return w.RepositoryResourceID },
	"thread.target_ref":             func(w *WorkOrder) string { return w.TargetRef },
	"thread.work_ref":               func(w *WorkOrder) string { return w.WorkRef },
	"thread.base_commit":            func(w *WorkOrder) string { return w.BaseCommit },
	"thread.checkout_commit":        func(w *WorkOrder) string { return w.CheckoutCommit },
	"thread.work_commit":            func(w *WorkOrder) string { return w.WorkCommit },
	"thread.expected_base":          func(w *WorkOrder) string { return w.ExpectedBase },
	"thread.work_revision":          func(w *WorkOrder) string { return strconv.FormatUint(w.WorkRevision, 10) },
	"thread.plan_revision":          func(w *WorkOrder) string { return strconv.FormatUint(w.PlanRevision, 10) },
	"thread.work_ref_unborn":        func(w *WorkOrder) string { return strconv.FormatBool(w.WorkRefUnborn) },
	"thread.instruction":            func(w *WorkOrder) string { return w.Instruction },
	"thread.plan_ref":               func(w *WorkOrder) string { return w.PlanRef },
	"thread.summary_ref":            func(w *WorkOrder) string { return w.SummaryRef },
}

// These names may not redirect trusted context. They never create bindings.
func reservedSource(key string) string {
	switch key {
	case "resource_id", "resource":
		return "thread.repository_resource_id"
	case "repo_path":
		return "thread.repository"
	}
	if _, ok := threadSources["thread."+key]; ok {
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

func (thread ThreadContext) codingOrder(metadata map[string]string) (*WorkOrder, error) {
	coding := thread.Coding
	pin := coding.Pin
	if metadata == nil {
		metadata = map[string]string{}
	}
	for key := range metadata {
		if reservedSource(key) != "" {
			return nil, invalidInputf("metadata field %q shadows coding context", key)
		}
	}
	refs := slices.Clone(thread.References)
	for i, ref := range refs {
		if key, _, ok := api.ParseKVRef(ref); ok && ref == strings.TrimSpace(ref) {
			refs[i] = key
		}
	}
	return &WorkOrder{
		Version: 2, ThreadID: string(thread.ThreadID), ParentID: string(thread.ParentID),
		Title: thread.Title, Description: thread.Description, Metadata: metadata,
		Intent: coding.Intent, Instruction: effectiveInstruction(coding.Intent, thread.Instruction, thread.HandoffAnswer, thread.Description), HandoffAnswer: thread.HandoffAnswer,
		References: refs, Feedback: coding.Feedback, ExpectedBase: coding.ExpectedBase,
		CodingRevision: &pin.CodingRevision, RepositoryResourceID: pin.RepositoryResourceID,
		Repository: pin.Repository, WorkRef: pin.WorkRef, WorkCommit: pin.WorkCommit,
		PlanRef: pin.PlanRef, PlanRevision: pin.PlanRevision, SummaryRef: pin.SummaryRef,
	}, nil
}

func effectiveInstruction(intent, explicit, answer, description string) string {
	if intent == api.IntentBuild {
		return cmp.Or(explicit, answer, description)
	}
	return cmp.Or(explicit, answer)
}

func (doc parsedDocument) bindInputs(order *WorkOrder, caller map[id.InputKey]string) (map[id.InputKey]string, map[id.InputKey]string, error) {
	ordinary := make([]InputSpec, 0, len(doc.inputs))
	bindings := make(map[id.InputKey]string)
	for _, spec := range doc.inputs {
		if spec.From == "" {
			ordinary = append(ordinary, spec)
			continue
		}
		if _, supplied := caller[spec.Key]; supplied {
			return nil, nil, fault.Wrap(fault.InvalidInput, fmt.Sprintf("bound input %q cannot be supplied", spec.Key),
				&BindingError{Reason: "invalid_field", Field: spec.Key})
		}
		bindings[spec.Key] = spec.From
	}
	values, err := ResolveInputs(ordinary, caller)
	if err != nil {
		return nil, nil, err
	}
	for key, value := range values {
		if !utf8.ValidString(value) || strings.ContainsRune(value, 0) || len(value) > api.MaxRequestBytes {
			return nil, nil, invalidInputf("invalid coding input %q", key)
		}
	}
	for _, spec := range doc.inputs {
		if spec.From == "" {
			continue
		}
		value := threadSources[spec.From](order)
		if value == "" {
			if spec.Required || spec.From == "thread.expected_base" {
				return nil, nil, fault.Wrap(fault.InvalidInput, fmt.Sprintf("required input %q (%s) is missing", spec.Key, spec.From),
					&BindingError{Reason: "missing_input", Field: spec.Key})
			}
			continue
		}
		if values == nil {
			values = make(map[id.InputKey]string)
		}
		values[spec.Key] = value
	}
	if !doc.policy.NeedsExpectedBase && order.ExpectedBase != "" {
		return nil, nil, invalidInputf("unexpected target observation without thread.expected_base")
	}
	// Name a missing candidate at its declared input before checking the
	// stage/delivery WorkOrder, which also requires a published candidate.
	if err := order.Validate(); err != nil {
		return nil, nil, invalidInputWrap("invalid coding work order", err)
	}
	for _, action := range doc.pipeline.Actions {
		if action.Request == nil {
			continue
		}
		for name, field := range action.Request.Subject.Fields() {
			value := field.Literal
			if field.Kind == definition.SubjectReference && field.Reference.Input {
				value = values[id.InputKey(field.Reference.Key)]
			}
			if len(value) > api.MaxSubjectValueBytes {
				return nil, nil, invalidInputf("action %q subject field %q exceeds the value limit", action.Name, name)
			}
		}
	}
	return values, bindings, nil
}

func (input Snapshot) validateBindings() error {
	w := input.WorkOrder
	if w != nil {
		if err := w.Validate(); err != nil {
			return invalidInputWrap("invalid admitted work order", err)
		}
	}
	if w == nil || w.Version != 2 {
		if len(input.InputBindings) != 0 {
			return invalidInputf("input bindings require a v2 work order")
		}
		if text := input.ExplicitInstruction; text != "" && (w == nil || text != w.Instruction ||
			!utf8.ValidString(text) || strings.ContainsRune(text, 0) || strings.TrimSpace(text) == "" || len(text) > api.ThreadMaxBodyBytes) {
			return invalidInputf("invalid explicit instruction in legacy work order")
		}
		if w != nil && w.Version == 1 && (w.ThreadID != string(input.ThreadID) || w.ParentID != string(input.ParentID)) {
			return invalidInputf("legacy work order identity differs from thread snapshot")
		}
		return nil
	}
	if input.CompletesThread == nil || input.WritesWorkRef == nil || input.SettlesThread != nil {
		return invalidInputf("coding admission requires explicit effective policies")
	}
	if w.ThreadID != string(input.ThreadID) || w.ParentID != string(input.ParentID) ||
		w.Title != input.Title || w.Description != input.Description || !maps.Equal(w.Metadata, input.Metadata) ||
		!slices.Equal(w.References, input.References) || input.Conversation == nil ||
		effectiveInstruction(w.Intent, input.ExplicitInstruction, w.HandoffAnswer, w.Description) != w.Instruction {
		return invalidInputf("coding work order differs from its thread snapshot")
	}
	observed := false
	for key, source := range input.InputBindings {
		read, ok := threadSources[source]
		if _, err := id.ParseInputKey(string(key)); err != nil || !ok {
			return invalidInputf("invalid admitted binding for %q", key)
		}
		value, present := input.Inputs[key]
		if expected := read(w); value != expected || present != (expected != "") {
			return invalidInputf("bound input %q differs from work order", key)
		}
		observed = observed || source == "thread.expected_base"
	}
	if observed != (w.ExpectedBase != "") {
		return invalidInputf("target observation differs from admitted bindings")
	}
	return nil
}
