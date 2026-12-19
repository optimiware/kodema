package api

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"regexp"
	"slices"
	"strings"
	"time"
)

// Actor describes attribution, never a credential or grant.
type Actor struct {
	Kind string `json:"kind" schema:"actor_kind"`
	ID   string `json:"id" schema:"id"`
}

func (a Actor) valid() bool { return validPrincipalKind(a.Kind) && validID(a.ID) }

func validRecordedPair(revision uint64, commit string) bool {
	return revision <= MaxSafeRevision && (revision == 0 && commit == "" || revision > 0 && validOID(commit))
}

func validUTC(at time.Time) bool {
	_, offset := at.Zone()
	return !at.IsZero() && offset == 0
}

// CodingRevision groups the new, unambiguously coding-only fields. The
// legacy DTOs already carry different subsets of the other pin members; a
// nil embedded revision preserves their source and wire compatibility.
type CodingRevision struct {
	RepositoryBindingVersion uint64     `json:"repository_binding_version" schema:"coding_version"`
	TargetRef                string     `json:"target_ref" schema:"target_ref"`
	BaseCommit               string     `json:"base_commit" schema:"oid"`
	WorkRevision             uint64     `json:"work_revision" schema:"revision"`
	CheckoutCommit           string     `json:"checkout_commit" schema:"oid"`
	WorkRefUnborn            bool       `json:"work_ref_unborn"`
	WorkOrigin               string     `json:"work_origin,omitempty" schema:"origin"`
	WorkActor                *Actor     `json:"work_actor,omitempty"`
	WorkAt                   *time.Time `json:"work_at,omitempty"`
	WorkExecutionID          string     `json:"work_execution_id,omitempty" schema:"id"`
	WorkActionName           string     `json:"work_action_name,omitempty" schema:"action"`
}

func (r *CodingRevision) Clone() *CodingRevision {
	if r == nil {
		return nil
	}
	out := *r
	if r.WorkActor != nil {
		out.WorkActor = new(*r.WorkActor)
	}
	if r.WorkAt != nil {
		out.WorkAt = new(*r.WorkAt)
	}
	return &out
}

var recoveryRef = regexp.MustCompile(`^refs/heads/work/recovery\.[0-9a-f]{32}$`)

// ValidFor checks both the portable fields and the thread-specific work ref.
// Only a recovery ref may be unborn after a publication.
func (p *CodingPin) ValidFor(threadID string) bool {
	return p != nil && validID(threadID) && p.Validate() == nil &&
		(recoveryRef.MatchString(p.WorkRef) || p.WorkRef == "refs/heads/work/"+threadID && (p.WorkRevision == 0 || !p.WorkRefUnborn))
}

// Presence, not the Go zero value, distinguishes a coding projection from
// legacy data. Share these markers with the schema generator and file codec.
var revisionFields = []string{
	"repository_binding_version", "target_ref", "base_commit", "work_revision", "checkout_commit",
	"work_ref_unborn", "work_origin", "work_actor", "work_at", "work_execution_id", "work_action_name",
}

var (
	threadPinFields   = slices.Concat(revisionFields, []string{"repository", "work_commit", "checks", "revisions"})
	turnPinFields     = slices.Concat(revisionFields, []string{"summary_ref"})
	workOrderV2Fields = slices.Concat(revisionFields, []string{"intent", "repository", "summary_ref", "expected_base", "feedback"})
)

// CodingPin is the full flat binding. RepositoryResourceID identifies the
// policy resource; Repository is the resolved, tenant-relative clone path.
type CodingPin struct {
	CodingRevision
	RepositoryResourceID string `json:"repository_resource_id" schema:"id"`
	Repository           string `json:"repository" schema:"repository"`
	WorkRef              string `json:"work_ref" schema:"work_ref"`
	WorkCommit           string `json:"work_commit,omitempty" schema:"oid"`
	PlanRevision         uint64 `json:"plan_revision" schema:"revision"`
	PlanRef              string `json:"plan_ref,omitempty" schema:"kv_key"`
	SummaryRef           string `json:"summary_ref,omitempty" schema:"kv_key"`
}

func (p *CodingPin) UnmarshalJSON(data []byte) error {
	type wire CodingPin
	return decodeContinuity(data, (*wire)(p), "work_revision", "plan_revision", "work_ref_unborn")
}

func (p CodingPin) Validate() error {
	if !validRepositoryID(p.RepositoryResourceID) || !validVersion(p.RepositoryBindingVersion) ||
		!ValidRepositoryName(p.Repository) || p.Repository == "admin" || strings.HasPrefix(p.Repository, "admin/") ||
		strings.Contains(p.Repository, ".git/") || !validTargetRef(p.TargetRef) || !validWorkRef(p.WorkRef) {
		return invalid("invalid coding repository or ref")
	}
	if !validOID(p.BaseCommit) || !validRecordedPair(p.WorkRevision, p.WorkCommit) ||
		p.PlanRevision > MaxSafeRevision || p.PlanRef != "" && !ValidKVKey(p.PlanRef) ||
		p.SummaryRef != "" && !ValidKVKey(p.SummaryRef) {
		return invalid("invalid coding commit, revision or KV pointer")
	}
	if p.WorkRevision == 0 {
		if !p.WorkRefUnborn || p.CheckoutCommit != p.BaseCommit || p.WorkOrigin != "" || p.WorkActor != nil ||
			p.WorkAt != nil || p.WorkExecutionID != "" || p.WorkActionName != "" || p.SummaryRef != "" {
			return invalid("invalid initial coding pin")
		}
		return nil
	}
	// A reset retains the published SHA but rotates to a new, unborn ref.
	if p.CheckoutCommit != p.WorkCommit || len(p.BaseCommit) != len(p.WorkCommit) ||
		p.WorkActor == nil || !p.WorkActor.valid() || p.WorkAt == nil || !validUTC(*p.WorkAt) {
		return invalid("invalid published coding pin")
	}
	switch p.WorkOrigin {
	case "producer":
		if !validID(p.WorkExecutionID) || !validActionName(p.WorkActionName) ||
			p.WorkActor.Kind == "human" || p.WorkActor.Kind == "execution" && p.WorkActor.ID != p.WorkExecutionID {
			return invalid("invalid producer provenance")
		}
	case "adoption":
		if p.WorkActor.Kind != "human" || p.WorkExecutionID != "" || p.WorkActionName != "" || p.SummaryRef != "" {
			return invalid("invalid adoption provenance")
		}
	default:
		return invalid("missing or unknown work origin")
	}
	return nil
}

// compactJSON matches the workload file encoding: deterministic map order,
// literal HTML characters, no indentation and no trailing LF.
func compactJSON(value any) ([]byte, error) {
	var b bytes.Buffer
	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// Preserve the historic omission of plan_revision=0 only on unbound reads.
func (r ThreadReadResult) MarshalJSON() ([]byte, error) {
	type wire ThreadReadResult
	if r.CodingRevision == nil {
		return compactJSON(wire(r))
	}
	return compactJSON(struct {
		wire
		PlanRevision uint64 `json:"plan_revision"`
	}{wire(r), r.PlanRevision})
}

func (r *ThreadReadResult) UnmarshalJSON(data []byte) error {
	type wire ThreadReadResult
	return decodePinView(data, (*wire)(r), threadPinFields)
}

func (p TurnPinnedContext) MarshalJSON() ([]byte, error) {
	type wire TurnPinnedContext
	if p.CodingRevision == nil {
		return compactJSON(wire(p))
	}
	return compactJSON(struct {
		wire
		PlanRevision uint64 `json:"plan_revision"`
	}{wire(p), p.PlanRevision})
}

func (p *TurnPinnedContext) UnmarshalJSON(data []byte) error {
	type wire TurnPinnedContext
	return decodePinView(data, (*wire)(p), turnPinFields)
}

func decodePinView[T any](data []byte, dst *T, markers []string) error {
	var probe map[string]json.RawMessage
	if err := jsonv2.Unmarshal(data, &probe); err != nil || probe == nil {
		return invalid("invalid pin")
	}
	if _, bound := probe["base_commit"]; bound {
		return decodeContinuity(data, dst, "work_revision", "work_ref_unborn", "plan_revision")
	}
	for _, field := range markers {
		if _, present := probe[field]; present {
			return invalid("coding pin requires base_commit")
		}
	}
	var decoded T
	if err := jsonv2.Unmarshal(data, &decoded, jsonv2.RejectUnknownMembers(true)); err != nil {
		return invalid("invalid legacy pin")
	}
	*dst = decoded
	return nil
}

func (r ThreadReadResult) Pin() *CodingPin {
	if r.CodingRevision == nil {
		return nil
	}
	return &CodingPin{*r.CodingRevision, r.RepositoryResourceID, r.Repository, r.WorkRef, r.WorkCommit, r.PlanRevision, r.PlanRef, r.SummaryRef}
}

func (p TurnPinnedContext) Pin() *CodingPin {
	if p.CodingRevision == nil {
		return nil
	}
	return &CodingPin{*p.CodingRevision, p.RepositoryResourceID, p.Repository, p.WorkRef, p.WorkCommit, p.PlanRevision, p.PlanRef, p.SummaryRef}
}

func (w ExecutionWorkOrder) Pin() *CodingPin {
	if w.CodingRevision == nil {
		return nil
	}
	return &CodingPin{*w.CodingRevision, w.RepositoryResourceID, w.Repository, w.WorkRef, w.WorkCommit, w.PlanRevision, w.PlanRef, w.SummaryRef}
}
