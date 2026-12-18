package api

import "strings"

// Reserved operation names. Route owners register these together with
// authorization and handlers. All mutations require an idempotency key.
const (
	OperationCodingDefaultsRead  = "project.coding_defaults.read"
	OperationCodingDefaultsSet   = "project.coding_defaults.set"
	OperationCodingDefaultsClear = "project.coding_defaults.clear"
	OperationAdoptRevision       = "thread.adopt_revision"
	OperationResetRevision       = "thread.reset_revision"
)

// CodingDefaults is replaced as a unit. It selects fresh Builds only.
type CodingDefaults struct {
	DefaultCodingPipelineID     string `json:"default_coding_pipeline_id" schema:"id"`
	DefaultRepositoryResourceID string `json:"default_repository_resource_id,omitempty" schema:"id"`
	DefaultTargetRef            string `json:"default_target_ref,omitempty" schema:"target_ref"`
	DefaultAgentServiceID       string `json:"default_agent_service_id,omitempty" schema:"id"`
}

func (d *CodingDefaults) UnmarshalJSON(data []byte) error {
	type wire CodingDefaults
	return decodeContinuity(data, (*wire)(d))
}

func (d CodingDefaults) Validate() error {
	if !validID(d.DefaultCodingPipelineID) ||
		d.DefaultRepositoryResourceID != "" && !validRepositoryID(d.DefaultRepositoryResourceID) ||
		d.DefaultTargetRef != "" && !validTargetRef(d.DefaultTargetRef) ||
		d.DefaultAgentServiceID != "" && !validID(d.DefaultAgentServiceID) {
		return invalid("invalid coding defaults")
	}
	return nil
}

// CodingDefaultsRequest is shared by read and clear. Clear and set CAS the
// dedicated coding_defaults_version in the envelope, independent of rename.
type CodingDefaultsRequest struct {
	ProjectID string `json:"project_id,omitempty" schema:"id"`
}

func (r *CodingDefaultsRequest) UnmarshalJSON(data []byte) error {
	type wire CodingDefaultsRequest
	return decodeContinuity(data, (*wire)(r))
}

func (r CodingDefaultsRequest) Validate() error {
	if r.ProjectID != "" && !validID(r.ProjectID) {
		return invalid("invalid project_id")
	}
	return nil
}

type CodingDefaultsSetRequest struct {
	ProjectID      string         `json:"project_id,omitempty" schema:"id"`
	CodingDefaults CodingDefaults `json:"coding_defaults"`
}

func (r *CodingDefaultsSetRequest) UnmarshalJSON(data []byte) error {
	type wire CodingDefaultsSetRequest
	return decodeContinuity(data, (*wire)(r))
}

func (r CodingDefaultsSetRequest) Validate() error {
	if err := (CodingDefaultsRequest{ProjectID: r.ProjectID}).Validate(); err != nil {
		return err
	}
	return r.CodingDefaults.Validate()
}

type CodingDefaultsResult struct {
	ProjectID             string          `json:"project_id" schema:"id"`
	CodingDefaultsVersion uint64          `json:"coding_defaults_version" schema:"coding_version"`
	CodingDefaults        *CodingDefaults `json:"coding_defaults,omitempty"`
}

func (r *CodingDefaultsResult) UnmarshalJSON(data []byte) error {
	type wire CodingDefaultsResult
	return decodeContinuity(data, (*wire)(r))
}

func (r CodingDefaultsResult) Validate() error {
	if !validID(r.ProjectID) || !validVersion(r.CodingDefaultsVersion) {
		return invalid("invalid coding defaults identity or version")
	}
	if r.CodingDefaults != nil {
		return r.CodingDefaults.Validate()
	}
	return nil
}

// RevisionRepairRequest compares the recorded candidate and a separate
// authorized observation. The envelope still compares lifecycle_version.
// Only reset can accept a confirmed deletion. Never infer the old Git lease
// from the candidate: after reset the work ref can be unborn at revision > 0.
type RevisionRepairRequest struct {
	ThreadID                 string `json:"thread_id,omitempty" schema:"id"`
	RepositoryResourceID     string `json:"repository_resource_id" schema:"id"`
	RepositoryBindingVersion uint64 `json:"repository_binding_version" schema:"coding_version"`
	WorkRef                  string `json:"work_ref" schema:"work_ref"`
	ExpectedWorkRevision     uint64 `json:"expected_work_revision" schema:"revision"`
	ExpectedWorkCommit       string `json:"expected_work_commit" schema:"tip"`
	ObservedWorkCommit       string `json:"observed_work_commit" schema:"tip"`
	Reason                   string `json:"reason" schema:"reason"`
}

func (r *RevisionRepairRequest) UnmarshalJSON(data []byte) error {
	type wire RevisionRepairRequest
	return decodeContinuity(data, (*wire)(r), "expected_work_revision", "expected_work_commit", "observed_work_commit")
}

func (r RevisionRepairRequest) Validate() error {
	if r.ThreadID != "" && !validID(r.ThreadID) || !validRepositoryID(r.RepositoryResourceID) ||
		!validVersion(r.RepositoryBindingVersion) || !validWorkRef(r.WorkRef) ||
		!validRecordedPair(r.ExpectedWorkRevision, r.ExpectedWorkCommit) || !validTip(r.ObservedWorkCommit) ||
		r.ExpectedWorkCommit != "" && r.ObservedWorkCommit != "" && len(r.ExpectedWorkCommit) != len(r.ObservedWorkCommit) ||
		!validThreadText(r.Reason) || strings.TrimSpace(r.Reason) == "" || len(r.Reason) > MaxNoteBytes {
		return invalid("invalid revision repair")
	}
	return nil
}

func (r RevisionRepairRequest) ValidateFor(operation string) error {
	if operation != OperationResetRevision && (operation != OperationAdoptRevision || r.ObservedWorkCommit == "") {
		return invalid("invalid repair operation or absent adoption tip")
	}
	return r.Validate()
}

type RevisionRepairResult struct {
	ThreadID         string `json:"thread_id" schema:"id"`
	LifecycleVersion uint64 `json:"lifecycle_version" schema:"coding_version"`
	CodingPin
}

func (r *RevisionRepairResult) UnmarshalJSON(data []byte) error {
	type pin CodingPin
	var wire struct {
		ThreadID         string `json:"thread_id"`
		LifecycleVersion uint64 `json:"lifecycle_version"`
		pin
	}
	if err := decodeContinuity(data, &wire, "work_revision", "plan_revision", "work_ref_unborn"); err != nil {
		return err
	}
	*r = RevisionRepairResult{wire.ThreadID, wire.LifecycleVersion, CodingPin(wire.pin)}
	return nil
}

func (r RevisionRepairResult) Validate() error {
	if !validID(r.ThreadID) || !validVersion(r.LifecycleVersion) {
		return invalid("invalid repair result")
	}
	return r.CodingPin.Validate()
}

// ContinuityErrorDetails may only be sent after authorizing visibility.
// Pointer tips distinguish confirmed absence from no disclosed observation.
type ContinuityErrorDetails struct {
	Reason             string  `json:"reason" schema:"continuity_reason"`
	Field              string  `json:"field,omitempty" schema:"field"`
	WriterExecutionID  string  `json:"writer_execution_id,omitempty" schema:"id"`
	WorkRef            string  `json:"work_ref,omitempty" schema:"work_ref"`
	WorkRevision       *uint64 `json:"work_revision,omitempty" schema:"revision"`
	RecordedWorkCommit *string `json:"recorded_work_commit,omitempty" schema:"tip"`
	ObservedWorkCommit *string `json:"observed_work_commit,omitempty" schema:"tip"`
	CurrentRefCommit   string  `json:"current_ref_commit,omitempty" schema:"oid"`
}

var continuityReasonCodes = map[string]string{
	"invalid_field": CodeInvalidInput, "missing_input": CodeInvalidInput,
	"ambiguous_repository": CodeInvalidInput, "missing_defaults": CodeInvalidInput, "ineligible_pipeline": CodeInvalidInput,
	"stale_candidate": CodeVersionConflict, "lifecycle_changed": CodeVersionConflict, "writer_active": CodeVersionConflict,
	"selection_changed": CodeVersionConflict, "binding_changed": CodeVersionConflict, "target_moved": CodeVersionConflict,
	"stale_observation": CodeVersionConflict, "superseded": CodeVersionConflict,
	"work_ref_mismatch": CodeRevisionDrift,
}

func (d *ContinuityErrorDetails) UnmarshalJSON(data []byte) error {
	type wire ContinuityErrorDetails
	return decodeContinuity(data, (*wire)(d))
}

func (d ContinuityErrorDetails) validate(code string) error {
	if continuityReasonCodes[d.Reason] != code || !validThreadText(d.Field) || len(d.Field) > 128 ||
		d.WriterExecutionID != "" && !validID(d.WriterExecutionID) || d.WorkRef != "" && !validWorkRef(d.WorkRef) ||
		d.CurrentRefCommit != "" && !validOID(d.CurrentRefCommit) ||
		d.ObservedWorkCommit != nil && !validTip(*d.ObservedWorkCommit) ||
		(d.WorkRevision == nil) != (d.RecordedWorkCommit == nil) ||
		d.WorkRevision != nil && !validRecordedPair(*d.WorkRevision, *d.RecordedWorkCommit) {
		return invalid("invalid continuity error details")
	}
	if d.Reason == "writer_active" && d.WriterExecutionID == "" ||
		d.Reason == "stale_candidate" && d.WorkRevision == nil ||
		code == CodeRevisionDrift && (d.WorkRevision == nil || d.WorkRef == "" || d.ObservedWorkCommit == nil) {
		return invalid("incomplete continuity error details")
	}
	return nil
}
