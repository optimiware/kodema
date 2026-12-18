package api

// VerifyRequest is the service-plus-actor verification input. The forwarded
// actor credential is the only credential field.
type VerifyRequest struct {
	WorkAttempt     *WorkAttempt `json:"work_attempt,omitempty"`
	ActorCredential string       `json:"actor_credential"`
	ResourceID      string       `json:"resource_id"`
	Operation       string       `json:"operation"`
	Subject         Subject      `json:"subject"`
	Approval        string       `json:"approval,omitempty"`
	DecisionID      string       `json:"decision_id,omitempty"`
}

// Validate checks the bounded credential, resource, resource operation, typed
// subject, optional role approval and optional cross-execution decision ID.
func (request VerifyRequest) Validate() error {
	if request.ActorCredential == "" {
		return invalid("actor_credential is empty")
	}
	if len(request.ActorCredential) > MaxCredentialBytes {
		return invalid("actor_credential is %d bytes; at most %d are allowed", len(request.ActorCredential), MaxCredentialBytes)
	}
	if !validID(request.ResourceID) {
		return invalid("resource_id is invalid")
	}
	if !ResourceOperation(request.Operation).Valid() {
		return invalid("operation %q is not a resource operation", request.Operation)
	}
	if request.Operation == string(ResourceOperationGitRead) {
		// A repository read is repository-level: verification carries no
		// subject and requests no role approval.
		if len(request.Subject.Fields) != 0 {
			return invalid("git.read verification requires an empty subject")
		}
		if request.Approval != "" {
			return invalid("git.read verification does not accept an approval")
		}
		if request.DecisionID != "" {
			return invalid("git.read verification does not accept a decision_id")
		}
	}
	if err := request.Subject.Validate(); err != nil {
		return err
	}
	if request.WorkAttempt != nil {
		if err := request.validateWorkAttempt(); err != nil {
			return err
		}
	}
	if !validApproval(request.Approval) {
		return invalid("approval %q must be role/<role>", request.Approval)
	}
	if request.DecisionID != "" {
		if !validID(request.DecisionID) {
			return invalid("decision_id is invalid")
		}
		if request.Approval == "" {
			return invalid("decision_id requires an approval")
		}
	}
	return nil
}

// DecodeVerifyRequest decodes one bounded verification input.
func DecodeVerifyRequest(data []byte) (VerifyRequest, error) {
	if len(data) > MaxRequestBytes {
		return VerifyRequest{}, invalid("verify request is %d bytes; at most %d are allowed", len(data), MaxRequestBytes)
	}
	var request VerifyRequest
	if err := decodeStrict(data, &request); err != nil {
		return VerifyRequest{}, err
	}
	if err := request.Validate(); err != nil {
		return VerifyRequest{}, err
	}
	return request, nil
}

// VerifiedPrincipal is the authenticated actor of one verification attempt.
// ProjectScoped is true only when Kind is "service" and the verified service
// principal is enabled and explicitly scoped to the exact tenant and project
// owning the verified resource binding (never true for tenant-scoped services,
// humans, or executions).
type VerifiedPrincipal struct {
	ID            string `json:"id"`
	Kind          string `json:"kind"`
	ProjectScoped bool   `json:"project_scoped,omitempty"`
}

// principalKinds is the verified-principal vocabulary.
var principalKinds = []string{"human", "service", "execution"}

// validPrincipalKind reports whether kind is a declared principal kind.
func validPrincipalKind(kind string) bool {
	for _, candidate := range principalKinds {
		if candidate == kind {
			return true
		}
	}
	return false
}

// VerifyResponse is the verification fact response. It never echoes the
// forwarded credential.
type VerifyResponse struct {
	WorkPush         *VerifiedWorkPush `json:"work_push,omitempty"`
	MatchedRequestID string            `json:"matched_request_id,omitempty"`
	Principal        VerifiedPrincipal `json:"principal"`
	Roles            []string          `json:"roles,omitempty"`
	Approval         bool              `json:"approval,omitempty"`
	VerificationID   string            `json:"verification_id"`
}

// Validate checks the verified principal, current roles and verification ID.
func (response VerifyResponse) Validate() error {
	if response.MatchedRequestID != "" && (!response.Approval || !validID(response.MatchedRequestID)) {
		return invalid("invalid matched request")
	}
	if !validID(response.Principal.ID) {
		return invalid("verified principal id is invalid")
	}
	if !validPrincipalKind(response.Principal.Kind) {
		return invalid("verified principal kind %q is unknown", response.Principal.Kind)
	}
	if response.Principal.ProjectScoped && response.Principal.Kind != "service" {
		return invalid("project_scoped is only valid for service principals")
	}
	for _, role := range response.Roles {
		if !validHumanRole(role) {
			return invalid("verified role %q is unknown", role)
		}
	}
	if !validID(response.VerificationID) {
		return invalid("verification_id is invalid")
	}
	if response.WorkPush != nil {
		if response.Principal.Kind == "human" || response.Principal.Kind == "service" && !response.Principal.ProjectScoped {
			return invalid("invalid managed push principal")
		}
		return response.WorkPush.Validate()
	}
	return nil
}

// GitUpdateEvidence describes the review of a protected ref. The report's
// subject and verification_id always describe the actual effect instead.
type GitUpdateEvidence struct {
	ReviewedBase           string `json:"reviewed_base"`
	ReviewedCandidate      string `json:"reviewed_candidate"`
	ApprovalVerificationID string `json:"approval_verification_id"`
	ApprovalRole           string `json:"approval_role"`
	DecisionID             string `json:"decision_id,omitempty"`
	MatchedRequestID       string `json:"matched_request_id,omitempty"`
	PolicyRevision         string `json:"policy_revision"`
	Mode                   string `json:"mode"`
	Equivalent             bool   `json:"equivalent"`
	TestEvidence           string `json:"test_evidence"`
	// References are bound to the reviewed and actual candidates respectively.
	// TestEvidence describes the applied candidate only.
	ReviewedCheckID string `json:"reviewed_check_id,omitempty"`
	AppliedCheckID  string `json:"applied_check_id,omitempty"`
}

func (e GitUpdateEvidence) Validate() error {
	if !validID(e.ApprovalVerificationID) || !validHumanRole(e.ApprovalRole) || e.PolicyRevision == "" || len(e.PolicyRevision) > 128 ||
		e.ReviewedCandidate == "" || len(e.ReviewedCandidate) > 128 || len(e.ReviewedBase) > 128 ||
		e.Mode != "exact" && e.Mode != "disjoint" || e.Equivalent != (e.Mode == "disjoint") {
		return invalid("invalid protected Git update evidence")
	}
	if e.ReviewedCheckID != "" && !validID(e.ReviewedCheckID) || e.AppliedCheckID != "" && !validID(e.AppliedCheckID) ||
		e.AppliedCheckID == "" && e.TestEvidence != "absent" || e.AppliedCheckID != "" && e.TestEvidence != "passed" ||
		e.Mode == "disjoint" && e.AppliedCheckID != "" && e.AppliedCheckID == e.ReviewedCheckID {
		return invalid("invalid candidate check evidence")
	}
	// A protected intent must be reportable before the ref can move. The
	// reporter requires either a cross-execution decision or a local request.
	if (e.DecisionID == "") == (e.MatchedRequestID == "") ||
		e.DecisionID != "" && !validID(e.DecisionID) || e.MatchedRequestID != "" && !validID(e.MatchedRequestID) {
		return invalid("invalid approval linkage")
	}
	return nil
}

// ReportRequest is the verified resource report input. Actor and execution
// causation come from the verification record, never from this body, so the
// schema has no principal, approval or credential field.
type ReportRequest struct {
	GitEvidence    *GitUpdateEvidence `json:"git_evidence,omitempty"`
	ResourceID     string             `json:"resource_id"`
	SourceEventID  string             `json:"source_event_id"`
	EventType      string             `json:"event_type"`
	Operation      string             `json:"operation"`
	VerificationID string             `json:"verification_id"`
	Subject        Subject            `json:"subject"`
}

// Validate checks the resource, source event, declared report type, resource
// operation, verification and typed subject.
func (request ReportRequest) Validate() error {
	if request.GitEvidence != nil {
		if request.Operation != string(ResourceOperationGitRefUpdate) || request.EventType != "git.ref.updated" {
			return invalid("Git evidence requires a ref update")
		}
		if err := request.GitEvidence.Validate(); err != nil {
			return err
		}
	}
	if !validID(request.ResourceID) {
		return invalid("resource_id is invalid")
	}
	if !validID(request.SourceEventID) {
		return invalid("source_event_id is invalid")
	}
	if !validReportType(request.EventType) {
		return invalid("event_type %q is not a reportable type", request.EventType)
	}
	if !ResourceOperation(request.Operation).Valid() {
		return invalid("operation %q is not a resource operation", request.Operation)
	}
	if request.Operation == string(ResourceOperationGitRead) {
		// A repository read check is verification-only: it asserts no effect,
		// so it can never stand behind a verified resource report.
		return invalid("git.read is not a reportable operation")
	}
	if !validID(request.VerificationID) {
		return invalid("verification_id is invalid")
	}
	return request.Subject.Validate()
}

// DecodeReportRequest decodes one bounded verified-report input.
func DecodeReportRequest(data []byte) (ReportRequest, error) {
	if len(data) > MaxRequestBytes {
		return ReportRequest{}, invalid("report request is %d bytes; at most %d are allowed", len(data), MaxRequestBytes)
	}
	var request ReportRequest
	if err := decodeStrict(data, &request); err != nil {
		return ReportRequest{}, err
	}
	if err := request.Validate(); err != nil {
		return ReportRequest{}, err
	}
	return request, nil
}

// ReportResponse is the committed report result.
type ReportResponse struct {
	VerificationID string `json:"verification_id"`
	EventID        string `json:"event_id"`
	Replayed       bool   `json:"replayed,omitempty"`
}

// Validate checks the verification and accepted event identity.
func (response ReportResponse) Validate() error {
	if !validID(response.VerificationID) {
		return invalid("verification_id is invalid")
	}
	if !validID(response.EventID) {
		return invalid("event_id is invalid")
	}
	return nil
}
