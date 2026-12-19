package api

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
)

// WorkAttempt locates the parent producer before output staging. Possession
// of this locator is neither authority nor evidence that Git applied a push.
type WorkAttempt struct {
	ExecutionID           string `json:"execution_id" schema:"id"`
	ActionID              string `json:"action_id" schema:"id"`
	ExpectedActionVersion uint64 `json:"expected_action_version" schema:"coding_version"`
}

func (a WorkAttempt) Validate() error {
	if !validID(a.ExecutionID) || !validID(a.ActionID) || !validVersion(a.ExpectedActionVersion) {
		return invalid("invalid work attempt")
	}
	return nil
}

// VerifiedWorkPush is the admitted lease, including confirmed absence.
type VerifiedWorkPush struct {
	WorkAttempt              WorkAttempt `json:"work_attempt"`
	RepositoryBindingVersion uint64      `json:"repository_binding_version" schema:"coding_version"`
	WorkRevision             uint64      `json:"work_revision" schema:"revision"`
	OldTip                   string      `json:"old_tip" schema:"tip"`
	CheckoutCommit           string      `json:"checkout_commit" schema:"oid"`
}

// ExpectedTip is the old value for a managed write. After a ref rotation,
// the checkout still has a commit but the new ref must not exist.
func (p CodingPin) ExpectedTip() string {
	if p.WorkRefUnborn {
		return ""
	}
	return p.WorkCommit
}

func (p CodingPin) WorkLease(attempt WorkAttempt) VerifiedWorkPush {
	return VerifiedWorkPush{
		WorkAttempt: attempt, RepositoryBindingVersion: p.RepositoryBindingVersion,
		WorkRevision: p.WorkRevision, OldTip: p.ExpectedTip(), CheckoutCommit: p.CheckoutCommit,
	}
}

func (p *VerifiedWorkPush) UnmarshalJSON(data []byte) error {
	type wire VerifiedWorkPush
	return decodeContinuity(data, (*wire)(p), "work_revision", "old_tip")
}

func (p VerifiedWorkPush) Validate() error {
	if !validVersion(p.RepositoryBindingVersion) || p.WorkRevision > MaxSafeRevision ||
		!validOID(p.CheckoutCommit) || p.OldTip != "" && (p.WorkRevision == 0 || p.OldTip != p.CheckoutCommit) {
		return invalid("invalid verified work lease")
	}
	return p.WorkAttempt.Validate()
}

// AppliedWorkUpdate joins a verification and accepted report. Actor is the
// actual pusher (possibly a sandbox child), distinct from the parent locator.
// Reporters cannot set either value or choose event causation.
type AppliedWorkUpdate struct {
	WorkAttempt              WorkAttempt `json:"work_attempt"`
	Actor                    Actor       `json:"actor"`
	RepositoryResourceID     string      `json:"repository_resource_id" schema:"id"`
	RepositoryBindingVersion uint64      `json:"repository_binding_version" schema:"coding_version"`
	WorkRef                  string      `json:"work_ref" schema:"work_ref"`
	WorkRevision             uint64      `json:"work_revision" schema:"revision"`
	OldTip                   string      `json:"old_tip" schema:"tip"`
	Candidate                string      `json:"candidate" schema:"oid"`
	VerificationID           string      `json:"verification_id" schema:"id"`
	SourceEventID            string      `json:"source_event_id" schema:"id"`
	EventID                  string      `json:"event_id" schema:"id"`
}

func (u *AppliedWorkUpdate) UnmarshalJSON(data []byte) error {
	type wire AppliedWorkUpdate
	return decodeContinuity(data, (*wire)(u), "work_revision", "old_tip")
}

func (u AppliedWorkUpdate) Validate() error {
	if !u.Actor.valid() || u.Actor.Kind == "human" || !validRepositoryID(u.RepositoryResourceID) ||
		!validVersion(u.RepositoryBindingVersion) || !validWorkRef(u.WorkRef) || u.WorkRevision > MaxSafeRevision ||
		!validTip(u.OldTip) || !validOID(u.Candidate) || u.OldTip == u.Candidate ||
		u.OldTip != "" && (u.WorkRevision == 0 || len(u.OldTip) != len(u.Candidate)) ||
		!validID(u.VerificationID) || !validID(u.SourceEventID) || !validID(u.EventID) {
		return invalid("invalid applied update")
	}
	return u.WorkAttempt.Validate()
}

func (r *PipelineStartRequest) UnmarshalJSON(data []byte) error {
	type wire PipelineStartRequest
	return decodeAttemptRequest(data, (*wire)(r))
}

func (r *VerifyRequest) UnmarshalJSON(data []byte) error {
	type wire VerifyRequest
	if err := decodeAttemptRequest(data, (*wire)(r)); err != nil {
		return err
	}
	if r.WorkAttempt != nil {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return invalid("invalid verification")
		}
		if _, err := decodeStrictSubject(fields["subject"]); err != nil {
			return err
		}
	}
	return nil
}

func decodeAttemptRequest[T any](data []byte, dst *T) error {
	// Legacy git.read may have subject.fields=null. Apply non-nullable
	// continuity rules to managed writes only, including work_attempt:null.
	var probe struct {
		WorkAttempt json.RawMessage `json:"work_attempt"`
	}
	if err := jsonv2.Unmarshal(data, &probe, jsonv2.MatchCaseInsensitiveNames(true)); err != nil {
		return invalid("invalid request")
	}
	if probe.WorkAttempt != nil {
		return decodeContinuity(data, dst)
	}
	// The v1 decoder also accepts historic CRLF-padded inline base64.
	var decoded T
	if err := decodeStrict(data, &decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func (r VerifyRequest) validateWorkAttempt() error {
	fields := make(map[string]string)
	for _, f := range r.Subject.Fields {
		if f.Kind != "string" {
			return invalid("work update subject requires strings")
		}
		fields[f.Name] = f.Value
	}
	old, present := fields["expected_base"]
	candidate := fields["candidate"]
	if r.Operation != string(ResourceOperationGitRefUpdate) || !validRepositoryID(r.ResourceID) ||
		len(fields) != 5 || fields["operation"] != r.Operation || fields["resource"] != r.ResourceID ||
		!validWorkRef(fields["ref"]) || !present || !validTip(old) || !validOID(candidate) ||
		old != "" && (old == candidate || len(old) != len(candidate)) {
		return invalid("invalid managed work update subject")
	}
	return r.WorkAttempt.Validate()
}
