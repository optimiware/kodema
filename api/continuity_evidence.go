package api

import (
	"slices"
	"strconv"
	"strings"
	"time"
)

// RevisionMapping and RevisionCheck are immutable declarations, not inferred
// from output names, action names or command text.
type RevisionMapping struct {
	Commit  string `json:"commit" schema:"key"`
	Summary string `json:"summary,omitempty" schema:"key"`
}

type RevisionCheck struct {
	From string `json:"from"`
}

var staleReasons = []string{"stale_candidate", "target_moved", "superseded", "unavailable"}

func (a ExecutionAction) validateContinuity() error {
	if a.Stale != nil || a.StaleReason != "" || a.CurrentRefCommit != "" {
		if a.Kind != "request" || a.Stale == nil ||
			a.StaleReason != "" && (!*a.Stale || !slices.Contains(staleReasons, a.StaleReason)) ||
			a.CurrentRefCommit != "" && (a.StaleReason != "target_moved" || !validOID(a.CurrentRefCommit)) {
			return invalid("invalid review staleness")
		}
	}
	if a.PublishesRevision == nil && a.ChecksRevision == nil {
		return nil
	}
	if !validActionName(a.Name) || a.Kind != "container" && !strings.HasPrefix(a.Assignment, "service/") {
		return invalid("invalid revision action")
	}
	if m := a.PublishesRevision; m != nil {
		if a.ChecksRevision != nil || !validKey(m.Commit) || m.Summary != "" && (!validKey(m.Summary) || m.Commit == m.Summary) {
			return invalid("invalid publication mapping")
		}
	}
	if c := a.ChecksRevision; c != nil {
		// "inputs" is also a legal action name: inputs.outputs.result
		// denotes an output, while inputs.result denotes an input.
		if name, key, output := strings.Cut(c.From, ".outputs."); output {
			if !validActionName(name) || name == a.Name || !validKey(key) {
				return invalid("invalid check source")
			}
		} else if key, input := strings.CutPrefix(c.From, "inputs."); !input || !validKey(key) {
			return invalid("invalid check input")
		}
	}
	return nil
}

// One scalar grammar for authoring, binding and snapshot verification. Empty
// means absent; zero and false have nonempty representations.
var threadSources = map[string]func(*WorkOrderDocument) string{
	"thread.repository":             func(w *WorkOrderDocument) string { return w.Repository },
	"thread.repository_resource_id": func(w *WorkOrderDocument) string { return w.RepositoryResourceID },
	"thread.target_ref":             func(w *WorkOrderDocument) string { return w.TargetRef },
	"thread.work_ref":               func(w *WorkOrderDocument) string { return w.WorkRef },
	"thread.base_commit":            func(w *WorkOrderDocument) string { return w.BaseCommit },
	"thread.checkout_commit":        func(w *WorkOrderDocument) string { return w.CheckoutCommit },
	"thread.work_commit":            func(w *WorkOrderDocument) string { return w.WorkCommit },
	"thread.expected_base":          func(w *WorkOrderDocument) string { return w.ExpectedBase },
	"thread.work_revision":          func(w *WorkOrderDocument) string { return strconv.FormatUint(w.WorkRevision, 10) },
	"thread.plan_revision":          func(w *WorkOrderDocument) string { return strconv.FormatUint(w.PlanRevision, 10) },
	"thread.work_ref_unborn":        func(w *WorkOrderDocument) string { return strconv.FormatBool(w.WorkRefUnborn) },
	"thread.instruction":            func(w *WorkOrderDocument) string { return w.Instruction },
	"thread.plan_ref":               func(w *WorkOrderDocument) string { return w.PlanRef },
	"thread.summary_ref":            func(w *WorkOrderDocument) string { return w.SummaryRef },
}

// ValidThreadSource is the closed authoring vocabulary for bound inputs.
func ValidThreadSource(source string) bool {
	return threadSources[source] != nil
}

// Binding returns the scalar value and whether this is a known source.
// An absent optional field is distinct from an unsupported source.
func (w *WorkOrderDocument) Binding(source string) (string, bool) {
	read := threadSources[source]
	if read == nil || w == nil || w.Version != 2 || w.CodingRevision == nil {
		return "", false
	}
	return read(w), true
}

func (r ExecutionInspectResult) validateBindings() error {
	order := (*WorkOrderDocument)(r.WorkOrder)
	candidateBound := false
	for key, source := range r.InputBindings {
		expected, known := order.Binding(source)
		if !validKey(key) || !known {
			return invalid("invalid bound input")
		}
		// Optional empty sources omit the input altogether. Numeric zero
		// and false have nonempty canonical string representations.
		value, present := r.Inputs[key]
		if present != (expected != "") || value != expected {
			return invalid("bound input differs from the admitted work order")
		}
		if source == "thread.work_commit" {
			candidateBound = true
		}
	}
	producerSource := ""
	names, ids := map[string]bool{}, map[string]bool{}
	for i, action := range r.Actions {
		if order != nil && order.Version == 2 {
			if action.Index != i || names[action.Name] || ids[action.ActionID] {
				return invalid("ambiguous coding action identity or order")
			}
			names[action.Name], ids[action.ActionID] = true, true
		}
		if mapping := action.PublishesRevision; mapping != nil {
			if producerSource != "" || r.WritesWorkRef != nil && !*r.WritesWorkRef {
				return invalid("duplicate or read-only producer")
			}
			producerSource = action.Name + ".outputs." + mapping.Commit
		}
		if check := action.ChecksRevision; check != nil {
			if producerSource != "" && check.From == producerSource {
				continue
			}
			key, input := strings.CutPrefix(check.From, "inputs.")
			if !input || r.InputBindings[key] != "thread.work_commit" || r.WorkOrder == nil || r.WorkOrder.Intent == IntentBuild {
				return invalid("check is not bound to the admitted candidate or an earlier producer")
			}
		}
	}
	if r.WorkOrder == nil || r.WorkOrder.Version != 2 {
		if producerSource != "" || len(r.InputBindings) != 0 {
			return invalid("coding mappings require a v2 work order")
		}
		return nil
	}
	if (r.WorkOrder.Intent == IntentBuild) != (producerSource != "") ||
		r.WorkOrder.Intent != IntentBuild && !candidateBound ||
		r.WorkOrder.Intent == IntentDelivery && r.WritesWorkRef != nil && !*r.WritesWorkRef ||
		r.CompletesThread != nil && *r.CompletesThread != (r.WorkOrder.Intent == IntentDelivery) {
		return invalid("execution policy conflicts with admitted intent")
	}
	return nil
}

// RevisionFeedback contains only bounded decisions on the admitted subject.
type RevisionFeedback struct {
	WorkCommit   string    `json:"work_commit" schema:"oid"`
	WorkRevision uint64    `json:"work_revision" schema:"coding_version"`
	Author       Actor     `json:"author"`
	ExecutionID  string    `json:"execution_id" schema:"id"`
	ActionName   string    `json:"action_name" schema:"action"`
	At           time.Time `json:"at"`
	Decision     string    `json:"decision" schema:"revise"`
	Note         string    `json:"note,omitempty" schema:"note"`
	References   []string  `json:"references,omitzero" schema:"report_refs"`
}

func (f RevisionFeedback) Validate() error {
	if !validOID(f.WorkCommit) || !validVersion(f.WorkRevision) || !f.Author.valid() || !validID(f.ExecutionID) ||
		!validActionName(f.ActionName) || !validUTC(f.At) || f.Decision != "revise" ||
		!validThreadText(f.Note) || len(f.Note) > MaxNoteBytes || len(f.References) > 1 ||
		len(f.References) == 1 && !ValidKVKey(f.References[0]) {
		return invalid("invalid revision feedback")
	}
	return nil
}

func (f RevisionFeedback) before(other RevisionFeedback) bool {
	if !f.At.Equal(other.At) {
		return f.At.Before(other.At)
	}
	if f.ExecutionID != other.ExecutionID {
		return f.ExecutionID < other.ExecutionID
	}
	return f.ActionName < other.ActionName
}

// CandidateCheck is advisory. Reviewed and actually applied candidates may
// differ after an authorized equivalent rebase; neither field grants approval.
type CandidateCheck struct {
	Kind                 string    `json:"kind" schema:"check_kind"`
	Status               string    `json:"status" schema:"check_status"`
	Current              bool      `json:"current"`
	RepositoryResourceID string    `json:"repository_resource_id" schema:"id"`
	WorkCommit           string    `json:"work_commit" schema:"oid"`
	WorkRevision         uint64    `json:"work_revision" schema:"coding_version"`
	ExecutionID          string    `json:"execution_id" schema:"id"`
	ActionName           string    `json:"action_name" schema:"action"`
	At                   time.Time `json:"at"`
	TargetRef            string    `json:"target_ref,omitempty" schema:"target_ref"`
	ExpectedBase         string    `json:"expected_base,omitempty" schema:"oid"`
	ReviewedCandidate    string    `json:"reviewed_candidate,omitempty" schema:"oid"`
	AppliedCandidate     string    `json:"applied_candidate,omitempty" schema:"oid"`
	DecisionID           string    `json:"decision_id,omitempty" schema:"id"`
	StaleReason          string    `json:"stale_reason,omitempty" schema:"stale_reason"`
}

func (c *CandidateCheck) UnmarshalJSON(data []byte) error {
	type wire CandidateCheck
	return decodeContinuity(data, (*wire)(c), "current")
}

func (c CandidateCheck) Validate() error {
	if !slices.Contains([]string{"check", "review", "delivery"}, c.Kind) ||
		!slices.Contains([]string{"pending", "passed", "failed", "missing"}, c.Status) ||
		!validRepositoryID(c.RepositoryResourceID) || !validOID(c.WorkCommit) || !validVersion(c.WorkRevision) ||
		!validID(c.ExecutionID) || !validActionName(c.ActionName) || !validUTC(c.At) ||
		c.TargetRef != "" && !validTargetRef(c.TargetRef) || c.DecisionID != "" && !validID(c.DecisionID) ||
		c.StaleReason != "" && (c.Current || !slices.Contains(staleReasons, c.StaleReason)) {
		return invalid("invalid candidate check")
	}
	for _, oid := range []string{c.ExpectedBase, c.ReviewedCandidate, c.AppliedCandidate} {
		if oid != "" && (!validOID(oid) || len(oid) != len(c.WorkCommit)) {
			return invalid("invalid candidate check subject")
		}
	}
	return nil
}

// RevisionChange is the event data and committed history projection. Repair
// observations include the empty tip on deletion. Audit additionally keeps
// the operator's reason and attempt linkage, never the forwarded credential.
type RevisionChange struct {
	Kind                 string    `json:"kind" schema:"change_kind"`
	ThreadID             string    `json:"thread_id" schema:"id"`
	Actor                Actor     `json:"actor"`
	At                   time.Time `json:"at"`
	LifecycleVersion     uint64    `json:"lifecycle_version" schema:"coding_version"`
	PreviousWorkRevision uint64    `json:"previous_work_revision" schema:"revision"`
	PreviousWorkCommit   string    `json:"previous_work_commit" schema:"tip"`
	PreviousWorkRef      string    `json:"previous_work_ref,omitempty" schema:"work_ref"`
	ObservedWorkCommit   *string   `json:"observed_work_commit,omitempty" schema:"tip"`
	VerificationID       string    `json:"verification_id,omitempty" schema:"id"`
	SourceEventID        string    `json:"source_event_id,omitempty" schema:"id"`
	Pin                  CodingPin `json:"pin"`
}

func (r *RevisionChange) UnmarshalJSON(data []byte) error {
	type wire RevisionChange
	return decodeContinuity(data, (*wire)(r), "previous_work_revision", "previous_work_commit")
}

func (r RevisionChange) Validate() error {
	if err := r.Pin.Validate(); err != nil {
		return err
	}
	if !validID(r.ThreadID) || !r.Actor.valid() || !validUTC(r.At) || !validVersion(r.LifecycleVersion) ||
		!validRecordedPair(r.PreviousWorkRevision, r.PreviousWorkCommit) ||
		r.PreviousWorkRef != "" && !validWorkRef(r.PreviousWorkRef) ||
		r.Kind != "published" && (r.VerificationID != "" || r.SourceEventID != "") ||
		(r.Kind == "adopted" || r.Kind == "reset") != (r.ObservedWorkCommit != nil) ||
		r.ObservedWorkCommit != nil && (!validTip(*r.ObservedWorkCommit) || r.Actor.Kind != "human") {
		return invalid("invalid revision change")
	}
	switch r.Kind {
	case "bound":
		if r.PreviousWorkRevision == 0 && r.Pin.WorkRevision == 0 {
			return nil
		}
	case "reset":
		if r.Pin.WorkRefUnborn && r.PreviousWorkRef != r.Pin.WorkRef && r.Pin.WorkRevision == r.PreviousWorkRevision && r.Pin.WorkCommit == r.PreviousWorkCommit {
			return nil
		}
	case "published", "adopted":
		if r.Pin.WorkRevision != r.PreviousWorkRevision+1 || r.Pin.WorkRefUnborn || *r.Pin.WorkActor != r.Actor {
			return invalid("inconsistent revision provenance")
		}
		if r.Kind == "published" && r.Pin.WorkOrigin == "producer" && validID(r.VerificationID) && validID(r.SourceEventID) ||
			r.Kind == "adopted" && r.Pin.WorkOrigin == "adoption" && *r.ObservedWorkCommit == r.Pin.WorkCommit {
			return nil
		}
	}
	return invalid("invalid revision transition")
}

func (r ThreadReadResult) validateContinuity() error {
	pin := r.Pin()
	if pin == nil {
		if r.Repository != "" || r.WorkCommit != "" || len(r.Checks)+len(r.Revisions) != 0 {
			return invalid("unbound coding projection")
		}
		return nil
	}
	if err := pin.Validate(); err != nil {
		return err
	}
	if len(r.Checks) > 32 || len(r.Revisions) > 32 {
		return invalid("coding history exceeds 32 entries")
	}
	for _, check := range r.Checks {
		if err := check.Validate(); err != nil {
			return err
		}
		if check.RepositoryResourceID != pin.RepositoryResourceID || check.Current && (check.WorkRevision != pin.WorkRevision || check.WorkCommit != pin.WorkCommit) {
			return invalid("candidate check belongs to another subject")
		}
	}
	for _, change := range r.Revisions {
		if change.ThreadID != r.ThreadID || change.Pin.RepositoryResourceID != pin.RepositoryResourceID {
			return invalid("revision belongs to another binding")
		}
		if err := change.Validate(); err != nil {
			return err
		}
	}
	return nil
}
