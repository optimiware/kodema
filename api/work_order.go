package api

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"regexp"
	"strings"
)

const MaxWorkOrderBytes = 256 << 10

// WorkOrderDocument is the immutable workload file and snapshot value.
// Historical unbound documents can exceed the public inspection bounds.
// Both surfaces share a single version discriminator and coding codec.
type WorkOrderDocument ExecutionWorkOrder

// NewWorkOrderDocument chooses the file format from the trusted observation.
// Unbound pipeline data never creates a coding revision.
func NewWorkOrderDocument(threadID, parentID string, pin *CodingPin) WorkOrderDocument {
	w := WorkOrderDocument{Version: 1, ThreadID: threadID, ParentID: parentID}
	if pin != nil {
		w.Version, w.CodingRevision = 2, pin.CodingRevision.Clone()
		w.Repository, w.RepositoryResourceID = pin.Repository, pin.RepositoryResourceID
		w.WorkRef, w.WorkCommit = pin.WorkRef, pin.WorkCommit
		w.PlanRef, w.PlanRevision, w.SummaryRef = pin.PlanRef, pin.PlanRevision, pin.SummaryRef
	}
	return w
}

// ForThread restores the identity omitted by historical snapshots. An
// explicit identity must match its owner, including the optional parent.
func (w WorkOrderDocument) ForThread(threadID, parentID string) (WorkOrderDocument, error) {
	if w.Version == 0 && w.ThreadID == "" && w.ParentID == "" {
		w.Version, w.ThreadID, w.ParentID = 1, threadID, parentID
	}
	if w.ThreadID != threadID || w.ParentID != parentID {
		return WorkOrderDocument{}, invalid("work order identity differs from thread")
	}
	return w, nil
}

// Inspection keeps the API v1 unversioned projection for generic work.
func (w *WorkOrderDocument) Inspection() *ExecutionWorkOrder {
	if w == nil {
		return nil
	}
	view := ExecutionWorkOrder(*w)
	if view.Version == 1 {
		view.Version, view.ThreadID, view.ParentID = 0, "", ""
	}
	return &view
}

func (w *WorkOrderDocument) IsCoding() bool { return w != nil && w.Version == 2 }

func (w ExecutionWorkOrder) validateUnbound() error {
	if w.Version != 0 && w.Version != 1 {
		return invalid("unsupported work order version")
	}
	if w.CodingRevision != nil || w.Intent != "" || w.Repository != "" || w.SummaryRef != "" || w.ExpectedBase != "" || w.Feedback != nil {
		return invalid("unbound work order contains coding fields")
	}
	if w.Version == 0 && (w.ThreadID != "" || w.ParentID != "") || w.Version == 1 && (!validID(w.ThreadID) || w.ParentID != "" && !validID(w.ParentID)) {
		return invalid("invalid unbound work order identity")
	}
	return nil
}

func (w WorkOrderDocument) Pin() *CodingPin {
	if w.Version != 2 {
		return nil
	}
	w.CodingRevision = w.CodingRevision.Clone()
	return ExecutionWorkOrder(w).Pin()
}

func (w WorkOrderDocument) Validate() error {
	if w.Version == 2 {
		return ExecutionWorkOrder(w).Validate()
	}
	return ExecutionWorkOrder(w).validateUnbound()
}

func (w WorkOrderDocument) MarshalJSON() ([]byte, error) {
	if w.Version == 2 {
		return ExecutionWorkOrder(w).encodeV2()
	}
	if err := w.Validate(); err != nil {
		return nil, err
	}
	if len(w.References) == 0 {
		w.References = nil // v1 omitted empty lists
	}
	type wire WorkOrderDocument
	return compactJSON(wire(w))
}

func (w *WorkOrderDocument) UnmarshalJSON(data []byte) error {
	var order ExecutionWorkOrder
	if err := order.decode(data); err != nil {
		return err
	}
	doc := WorkOrderDocument(order)
	if err := doc.Validate(); err != nil {
		return err
	}
	*w = doc
	return nil
}

func (w *ExecutionWorkOrder) UnmarshalJSON(data []byte) error {
	var order ExecutionWorkOrder
	if err := order.decode(data); err != nil {
		return err
	}
	if err := order.Validate(); err != nil {
		return err
	}
	*w = order
	return nil
}

func (w *ExecutionWorkOrder) decode(data []byte) error {
	type wire ExecutionWorkOrder
	var fields map[string]json.RawMessage
	if err := jsonv2.Unmarshal(data, &fields); err != nil || fields == nil {
		return invalid("invalid work order")
	}
	var version int
	if raw, present := fields["version"]; present {
		if err := json.Unmarshal(raw, &version); err != nil || version != 1 && version != 2 {
			return invalid("unsupported work order version")
		}
	}
	var order wire
	if version == 2 {
		if err := decodeContinuity(data, &order, "description", "metadata", "plan_revision", "work_revision", "work_ref_unborn"); err != nil {
			return err
		}
	} else {
		for _, field := range workOrderV2Fields {
			if _, present := fields[field]; present {
				return invalid("legacy work order contains coding fields")
			}
		}
		if err := jsonv2.Unmarshal(data, &order, jsonv2.RejectUnknownMembers(true)); err != nil {
			return invalid("invalid legacy work order")
		}
	}
	*w = ExecutionWorkOrder(order)
	return nil
}

// MarshalJSON also provides the compact v2 workload-file representation.
// Required empty values are explicit even when the legacy encoder would
// omit them. Refuse invalid or oversized v2 files before returning bytes.
func (w ExecutionWorkOrder) MarshalJSON() ([]byte, error) {
	type wire ExecutionWorkOrder
	if w.Version == 2 {
		return w.encodeV2()
	}
	if err := w.Validate(); err != nil {
		return nil, err
	}
	return compactJSON(wire(w))
}

func (w ExecutionWorkOrder) encodeV2() ([]byte, error) {
	if err := w.validateV2(); err != nil {
		return nil, err
	}
	type wire ExecutionWorkOrder
	raw, err := compactJSON(struct {
		wire
		Description  string            `json:"description"`
		Metadata     map[string]string `json:"metadata"`
		PlanRevision uint64            `json:"plan_revision"`
	}{wire(w), w.Description, w.Metadata, w.PlanRevision})
	if err != nil || len(raw) > MaxWorkOrderBytes {
		return nil, invalid("work order cannot be encoded within 256 KiB")
	}
	return raw, nil
}

func (w ExecutionWorkOrder) validateV2() error {
	pin := w.Pin()
	if !pin.ValidFor(w.ThreadID) || w.ParentID != "" && !validID(w.ParentID) {
		return invalid("missing binding or invalid work order identity")
	}
	switch w.Intent {
	case IntentBuild:
		if strings.TrimSpace(w.Instruction) == "" && strings.TrimSpace(w.Description) == "" {
			return invalid("missing build instruction")
		}
	case IntentStage, IntentDelivery:
		if w.WorkCommit == "" {
			return invalid("missing admitted candidate")
		}
	default:
		return invalid("missing or unknown work order intent")
	}
	if w.ExpectedBase != "" && (!validOID(w.ExpectedBase) || len(w.ExpectedBase) != len(w.BaseCommit)) {
		return invalid("invalid target observation")
	}
	if w.Title == "" || len(w.Title) > MaxSubjectValueBytes || !validThreadText(w.Title) ||
		validateThreadBody(w.Description) != nil || validateThreadBody(w.Instruction) != nil ||
		validateThreadBody(w.HandoffAnswer) != nil || w.Instruction != "" && strings.TrimSpace(w.Instruction) == "" {
		return invalid("invalid work order text")
	}
	for key, value := range w.Metadata {
		if !validThreadText(key) || !validThreadText(value) {
			return invalid("invalid work order metadata")
		}
	}
	if raw, err := compactJSON(w.Metadata); err != nil || w.Metadata == nil || len(raw) > MaxThreadMetadataBytes {
		return invalid("work order metadata missing or too large")
	}
	if err := validateWorkReferences(w.References, w.HandoffAnswer != ""); err != nil {
		return err
	}
	if len(w.Feedback) > 8 {
		return invalid("too many feedback entries")
	}
	for i, feedback := range w.Feedback {
		if err := feedback.Validate(); err != nil {
			return err
		}
		if feedback.WorkCommit != w.WorkCommit || feedback.WorkRevision != w.WorkRevision ||
			i > 0 && !w.Feedback[i-1].before(feedback) {
			return invalid("feedback does not match the admitted revision or order")
		}
		for _, previous := range w.Feedback[:i] {
			if feedback.ExecutionID == previous.ExecutionID && feedback.ActionName == previous.ActionName {
				return invalid("duplicate feedback action")
			}
		}
	}
	return nil
}

// ValidateHandoffReferences checks the combined, KV-normalized run and
// question pointers before an ask can interrupt a coding execution.
func ValidateHandoffReferences(refs []string) error {
	return validateWorkReferences(refs, true)
}

func validateWorkReferences(refs []string, handoff bool) error {
	if err := validateThreadRefs(refs); err != nil {
		return err
	}
	for _, ref := range refs {
		if !ValidKVKey(ref) && (!handoff || !validHandoffRef(ref)) {
			return invalid("invalid work order reference")
		}
	}
	return nil
}

// Credential markers can occur inside a header, URL path or opaque pointer.
// Do not echo a rejected reference in a public error.
var handoffCredential = regexp.MustCompile(`(?:kodex|kodsvc|kodturn)\.|(?:^|[^a-z0-9])(?:(?:bearer|basic)\s+|(?:authorization|(?:access[_-]?|refresh[_-]?|claim[_-]?)?token|(?:api|access|secret|private)[_-]?key|password|secret)\s*[:=])`)
var localHandoffPath = regexp.MustCompile(`(?:^|[\s=])/|:/[^/]|(?:^|[\s=:])(?:[a-z]:/|(?:~|\.\.?)(?:/|$)|(?:file|session|worktree):)`)

// Only a bound question can contribute an opaque restoration reference.
// It is inert data, never an instruction to fetch a URL or restore a session.
func validHandoffRef(ref string) bool {
	s := strings.ToLower(strings.TrimSpace(ref))
	if s == "" || strings.HasPrefix(s, "kv:") || strings.ContainsAny(ref, "\\\r\n") ||
		handoffCredential.MatchString(s) || localHandoffPath.MatchString(s) {
		return false
	}
	if _, rest, url := strings.Cut(s, "://"); url {
		authority, _, _ := strings.Cut(rest, "/")
		return authority != "" && !strings.ContainsAny(authority, "@ \t") && !strings.ContainsAny(rest, "?#")
	}
	return true
}
