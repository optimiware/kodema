package turn

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// submissionPin is evaluated once for the whole frame. Legacy repository
// hints never supply a coding field, including on an unborn work ref.
func submissionPin(meta ThreadMeta, hints map[string]string) (PinnedContext, error) {
	p := meta.PinnedContext
	if p.BaseCommit == "" {
		p.Repository = strings.TrimSpace(hints["repository"])
		if p.WorkRef == "" {
			p.WorkRef = strings.TrimSpace(hints["base_ref"])
		}
		p.SummaryRef = "" // legacy summaries are not revision-scoped
		return p, nil
	}
	if !p.ValidFor(string(meta.ID)) || PinView(p).Pin().Validate() != nil {
		return PinnedContext{}, fault.New(fault.InternalFailure, "invalid coding thread pin")
	}
	for key, value := range hints {
		var want string
		switch key {
		case "repository", "repo", "repo_path":
			want = p.Repository
		case "repository_resource_id", "resource_id", "resource":
			want = p.RepositoryResourceID
		case "target_ref", "base_ref":
			want = p.TargetRef
		case "work_ref":
			want = p.WorkRef
		case "repository_binding_id", "repository_binding_sha256", "repository_binding_version",
			"base_commit", "checkout_commit", "work_commit", "work_revision", "work_ref_unborn",
			"work_origin", "work_actor", "work_at", "work_execution_id", "work_action_name",
			"plan_ref", "plan_revision", "summary_ref", "pinned_context":
			return PinnedContext{}, fault.New(fault.InvalidInput, "coding turn context is server-owned")
		default:
			continue
		}
		if value != want {
			return PinnedContext{}, fault.New(fault.InvalidInput, "frame metadata conflicts with coding thread")
		}
	}
	// The commit unit retains the original observation separately. The turn
	// itself carries no authority to address a binding row.
	p.RepositoryBindingID, p.RepositoryBindingSHA256 = "", [32]byte{}
	return p, nil
}

// PinView is the single projection for stored and public turn snapshots.
// An allocated CodingRevision preserves the required zeros and false bit.
func PinView(p PinnedContext) api.TurnPinnedContext {
	v := api.TurnPinnedContext{
		RepositoryResourceID: p.RepositoryResourceID, Repository: p.Repository,
		WorkRef: p.WorkRef, WorkCommit: p.WorkCommit,
		PlanRef: p.PlanRef, PlanRevision: p.PlanRevision,
	}
	if p.BaseCommit != "" {
		v.SummaryRef = p.SummaryRef
		v.CodingRevision = &api.CodingRevision{
			RepositoryBindingVersion: p.RepositoryBindingVersion, TargetRef: p.TargetRef, BaseCommit: p.BaseCommit,
			WorkRevision: p.WorkRevision, CheckoutCommit: p.CheckoutCommit(), WorkRefUnborn: p.WorkRefUnborn,
			WorkOrigin: p.WorkOrigin, WorkExecutionID: p.WorkExecutionID, WorkActionName: p.WorkActionName,
		}
		if p.WorkActor != nil {
			v.WorkActor = new(api.Actor(*p.WorkActor))
		}
		if p.WorkAt != nil {
			v.WorkAt = new(p.WorkAt.UTC())
		}
	}
	return v
}

// A valid legacy pin can be just {}. Keep an independent, versioned checksum
// in the opaque coding turn ID so even replacement with a valid legacy object
// cannot enable claim patches. This also keeps pre-Build turns readable without
// consulting a mutable thread. The checksum is not a binding or a grant.
const codingTurnPrefix = "ct1-"

func pinChecksum(raw jsontext.Value) (string, error) {
	if err := raw.Canonicalize(); err != nil {
		return "", fault.Wrap(fault.InternalFailure, "invalid coding turn snapshot", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16]), nil
}

func newTurnID(eventID id.EventID, pin PinnedContext) (TurnID, error) {
	if pin.BaseCommit == "" {
		return TurnID("turn-" + string(eventID)), nil
	}
	raw, err := json.Marshal(PinView(pin))
	if err != nil {
		return "", fault.Wrap(fault.InternalFailure, "cannot encode coding turn snapshot", err)
	}
	checksum, err := pinChecksum(raw)
	if err != nil {
		return "", err
	}
	return ParseTurnID(codingTurnPrefix + string(eventID) + "-" + checksum)
}

// DecodePin accepts only a complete snapshot for this turn or a legacy pin.
// In particular, public JSON never reconstructs private binding identity.
func DecodePin(turnID TurnID, threadID id.ThreadID, raw []byte) (PinnedContext, error) {
	invalid := fault.New(fault.InternalFailure, "invalid persisted turn pin")
	var v api.TurnPinnedContext
	if err := json.Unmarshal(raw, &v); err != nil {
		return PinnedContext{}, invalid
	}
	p := PinnedContext{
		RepositoryResourceID: v.RepositoryResourceID, Repository: v.Repository,
		WorkRef: v.WorkRef, WorkCommit: v.WorkCommit, PlanRef: v.PlanRef, PlanRevision: v.PlanRevision,
	}
	if !strings.HasPrefix(string(turnID), codingTurnPrefix) {
		if v.CodingRevision != nil {
			return PinnedContext{}, invalid
		}
		// The public legacy projection permits opaque strings. On disk,
		// never collapse a null member into an absent field or retain NUL.
		dec := jsontext.NewDecoder(bytes.NewReader(raw))
		for {
			tok, err := dec.ReadToken()
			if err == io.EOF {
				break
			}
			if err != nil || tok.Kind() == 'n' || tok.Kind() == '"' && strings.ContainsRune(tok.String(), 0) {
				return PinnedContext{}, invalid
			}
		}
		return p, nil
	}
	if v.CodingRevision == nil || v.Pin().Validate() != nil {
		return PinnedContext{}, invalid
	}
	checksum, err := pinChecksum(jsontext.Value(raw).Clone())
	if err != nil || !strings.HasSuffix(string(turnID), "-"+checksum) {
		return PinnedContext{}, invalid
	}
	p.RepositoryBindingVersion, p.TargetRef, p.BaseCommit = v.RepositoryBindingVersion, v.TargetRef, v.BaseCommit
	p.WorkRevision, p.WorkRefUnborn, p.SummaryRef = v.WorkRevision, v.WorkRefUnborn, v.SummaryRef
	p.WorkOrigin, p.WorkAt, p.WorkActor = v.WorkOrigin, v.WorkAt, (*coding.Actor)(v.WorkActor)
	p.WorkExecutionID, p.WorkActionName = v.WorkExecutionID, v.WorkActionName
	if !p.ValidFor(string(threadID)) {
		return PinnedContext{}, invalid
	}
	return p, nil
}

// CanSelectPlan never refreshes a worker's comparison to a newer observation.
// The store must additionally guard the relational binding and plan at commit.
func (t Turn) CanSelectPlan(expected uint64, current PinnedContext) bool {
	p := t.PinnedContext
	if expected != p.PlanRevision || expected != current.PlanRevision || expected >= coding.MaxRevision {
		return false
	}
	if p.BaseCommit == "" {
		return current.BaseCommit == ""
	}
	return p.RepositoryResourceID == current.RepositoryResourceID &&
		p.RepositoryBindingVersion == current.RepositoryBindingVersion && p.Repository == current.Repository &&
		p.TargetRef == current.TargetRef && p.BaseCommit == current.BaseCommit &&
		p.WorkRef == current.WorkRef && p.WorkRefUnborn == current.WorkRefUnborn &&
		p.WorkRevision == current.WorkRevision && p.WorkCommit == current.WorkCommit &&
		p.PlanRef == current.PlanRef && p.SummaryRef == current.SummaryRef
}
