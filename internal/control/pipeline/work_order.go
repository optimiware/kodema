package pipeline

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/id"
)

// WorkOrder owns the admission and workload codecs. Historical orders were
// stored unversioned and mounted as v1, with opaque values that can exceed the
// public inspection limits. Only coding orders share the strict public codec.
type WorkOrder api.ExecutionWorkOrder

func (w WorkOrder) cloneRevision() *api.CodingRevision {
	if w.CodingRevision == nil {
		return nil
	}
	revision := *w.CodingRevision
	if revision.WorkActor != nil {
		actor := *revision.WorkActor
		revision.WorkActor = &actor
	}
	if revision.WorkAt != nil {
		at := *revision.WorkAt
		revision.WorkAt = &at
	}
	return &revision
}

// Pin returns a detached admission pin. Legacy repository and work fields
// never identify a coding binding.
func (w WorkOrder) Pin() *api.CodingPin {
	if w.Version != 2 {
		return nil
	}
	w.CodingRevision = w.cloneRevision()
	return api.ExecutionWorkOrder(w).Pin()
}

// Validate checks the stored identity and schema for this version. Only
// coding admissions require a complete pin and the v2 payload bounds.
func (w WorkOrder) Validate() error {
	if w.Version == 0 || w.Version == 1 {
		if w.CodingRevision != nil || w.Intent != "" || w.Repository != "" || w.SummaryRef != "" ||
			w.ExpectedBase != "" || w.Feedback != nil {
			return invalidInputf("legacy work order contains coding fields")
		}
		if w.Version == 0 && (w.ThreadID != "" || w.ParentID != "") ||
			w.Version == 1 && (!id.Valid(w.ThreadID) || w.ParentID != "" && !id.Valid(w.ParentID)) {
			return invalidInputf("invalid legacy work order identity")
		}
		return nil
	}
	if err := api.ExecutionWorkOrder(w).Validate(); err != nil {
		return err
	}
	return w.validateThreadPin()
}

// Public pins are portable. An admission additionally belongs to one
// thread's generated ref or a server-rotated recovery ref (TC-04).
func (w WorkOrder) validateThreadPin() error {
	if w.CodingRevision == nil {
		return invalidInputf("missing coding revision")
	}
	pin := coding.Pin{
		RepositoryResourceID: w.RepositoryResourceID, RepositoryBindingVersion: w.RepositoryBindingVersion,
		Repository: w.Repository, TargetRef: w.TargetRef, BaseCommit: w.BaseCommit,
		WorkRef: w.WorkRef, WorkRefUnborn: w.WorkRefUnborn, WorkRevision: w.WorkRevision,
		WorkCommit: w.WorkCommit, WorkOrigin: w.WorkOrigin, WorkAt: w.WorkAt,
		WorkActor: (*coding.Actor)(w.WorkActor), WorkExecutionID: w.WorkExecutionID, WorkActionName: w.WorkActionName,
		PlanRef: w.PlanRef, PlanRevision: w.PlanRevision, SummaryRef: w.SummaryRef,
	}
	if !pin.ValidFor(w.ThreadID) {
		return invalidInputf("invalid coding pin for work order thread")
	}
	return nil
}

// legacyWire deliberately has no public JSON methods.
type legacyWire WorkOrder

func (w WorkOrder) MarshalJSON() ([]byte, error) {
	if w.Version == 2 {
		if err := w.validateThreadPin(); err != nil {
			return nil, err
		}
		return api.ExecutionWorkOrder(w).MarshalJSON()
	}
	if err := w.Validate(); err != nil {
		return nil, err
	}
	if len(w.References) == 0 {
		w.References = nil // v1 omitted empty lists
	}
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(legacyWire(w)); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func (w *WorkOrder) UnmarshalJSON(data []byte) error {
	var fields map[string]json.RawMessage
	if err := jsonv2.Unmarshal(data, &fields); err != nil || fields == nil {
		return invalidInputf("invalid work order")
	}
	if version, present := fields["version"]; present && string(version) != "1" {
		// Includes explicit null/zero and future versions: never downgrade.
		var order api.ExecutionWorkOrder
		if err := order.UnmarshalJSON(data); err != nil {
			return err
		}
		if err := WorkOrder(order).validateThreadPin(); err != nil {
			return err
		}
		*w = WorkOrder(order)
		return nil
	}
	// Check presence before decoding: even false, null or an empty string in
	// a coding-only field must not pass as a historical order.
	for key := range fields {
		switch key {
		case "version", "thread_id", "parent_id", "title", "description", "metadata",
			"repository_resource_id", "work_ref", "work_commit", "plan_ref", "plan_revision",
			"instruction", "handoff_answer", "references":
		default:
			return invalidInputf("unexpected legacy work order field %q", key)
		}
	}
	var legacy legacyWire
	if err := jsonv2.Unmarshal(data, &legacy); err != nil {
		return err
	}
	if err := WorkOrder(legacy).Validate(); err != nil {
		return err
	}
	*w = WorkOrder(legacy)
	return nil
}
