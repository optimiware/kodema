package harness

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

// Child admission advances only the execution version. Never refresh the
// action version, admission or assignment underneath an in-flight provider.
func sameCodingRequest(before, after api.ExecutionInspectResult, action api.ExecutionAction) bool {
	current, ok := servicekit.CurrentAction(after, action.ActionID)
	return ok && before.ExecutionID == after.ExecutionID && before.ThreadID == after.ThreadID &&
		after.State == "running" && after.CurrentAction == action.Index &&
		reflect.DeepEqual(current, action) && reflect.DeepEqual(before.WorkOrder, after.WorkOrder)
}

// The inbox is a wake-up, not the source of the checkout or the assignment.
func codingSubject(exec api.ExecutionInspectResult, action api.ExecutionAction, item api.InboxItem) (Subject, error) {
	w := exec.WorkOrder
	if w.Validate() != nil || w.ThreadID != exec.ThreadID || action.Subject == nil ||
		(item.Subject != nil && !slices.Equal(item.Subject.Fields, action.Subject.Fields)) {
		return Subject{}, errors.New("coding request does not match inspected assignment or work order")
	}
	fields := slices.Clone(action.Subject.Fields)
	if !slices.ContainsFunc(fields, func(f api.SubjectField) bool { return f.Name == FieldRepository }) {
		fields = append(fields, api.SubjectField{Name: FieldRepository, Kind: "string", Value: w.Repository})
	}
	s, err := ParseSubject(&api.Subject{Fields: fields})
	if err != nil {
		return Subject{}, err
	}
	if s.Mode.MutatesCode() != (action.PublishesRevision != nil) || action.PublishesRevision != nil && (w.Intent != api.IntentBuild || exec.WritesWorkRef == nil || !*exec.WritesWorkRef) {
		return Subject{}, errors.New("coding mode does not match declared producer")
	}
	sha, err := effectiveCheckout(exec, action, s)
	if err != nil {
		return Subject{}, err
	}
	expected := map[string]string{
		"resource": w.RepositoryResourceID, "resource_id": w.RepositoryResourceID, "repository_resource_id": w.RepositoryResourceID,
		"repository": w.Repository, "repo_path": w.Repository, "repo": w.Repository,
		"repository_binding_version": strconv.FormatUint(w.RepositoryBindingVersion, 10),
		"target_ref":                 w.TargetRef, "base_commit": w.BaseCommit, "expected_base": w.ExpectedBase,
		"work_ref": w.WorkRef, "branch": w.WorkRef, "work_revision": strconv.FormatUint(w.WorkRevision, 10),
		"work_ref_unborn": strconv.FormatBool(w.WorkRefUnborn), "work_commit": w.WorkCommit,
		"checkout_commit": w.CheckoutCommit, "base_ref": sha, "candidate": sha,
		"plan_ref": w.PlanRef, "summary_ref": w.SummaryRef, "plan_revision": strconv.FormatUint(w.PlanRevision, 10), "instruction": w.Instruction,
	}
	for _, f := range fields {
		if want, ok := expected[f.Name]; ok && (f.Kind != "string" || f.Value != want) {
			return Subject{}, fmt.Errorf("coding subject %s contradicts admission", f.Name)
		}
	}
	if s.PlanKey != "" && s.PlanKey != w.PlanRef {
		return Subject{}, errors.New("plan key contradicts admission")
	}
	s.PlanKey = w.PlanRef
	s.BaseRef = sha
	s.Session = SessionFresh
	return s, nil
}

func effectiveCheckout(exec api.ExecutionInspectResult, action api.ExecutionAction, s Subject) (string, error) {
	w := exec.WorkOrder
	source := ""
	if action.ChecksRevision != nil {
		source = action.ChecksRevision.From
	}
	if key, ok := strings.CutPrefix(source, "inputs."); ok && exec.InputBindings[key] == "thread.work_commit" && w.WorkCommit != "" && exec.Inputs[key] == w.WorkCommit {
		return w.WorkCommit, nil
	}
	for _, prior := range exec.Actions {
		if prior.ActionID == action.ActionID {
			break
		}
		m := prior.PublishesRevision
		if m == nil {
			continue
		}
		sha := prior.Outputs[m.Commit]
		if prior.State != "succeeded" || !isValidCommitSHA(sha) || len(sha) != len(w.CheckoutCommit) {
			return "", errors.New("missing succeeded producer candidate")
		}
		if source == prior.Name+".outputs."+m.Commit || source == "" && s.Extra["candidate"] == sha {
			return sha, nil
		}
		if s.Mode == ModeAIReview {
			return "", errors.New("review must select the succeeded producer candidate")
		}
	}
	if source != "" {
		return "", errors.New("unverified revision check source")
	}
	return w.CheckoutCommit, nil
}

// A binding ID isn't a resource ID. Look up the scoped path/version and
// registered origins, refusing a remap rather than following it.
func (a *Adapter) codingOrigins(ctx context.Context, p *api.CodingPin) ([]string, error) {
	if p == nil || p.Validate() != nil {
		return nil, errors.New("invalid coding pin")
	}
	req := api.ResourceBindingListRequest{ProjectID: string(a.project)}
	for {
		raw, err := servicekit.InvokePublicOperation(ctx, a.handler, "resource.binding.list", req, nil, "")
		if err != nil {
			return nil, fmt.Errorf("read coding binding: %w", err)
		}
		page, ok := raw.(api.ResourceBindingListResult)
		if !ok {
			return nil, errors.New("invalid binding list")
		}
		for _, b := range page.Bindings {
			if b.ResourceID == p.RepositoryResourceID && b.Version == p.RepositoryBindingVersion && b.Metadata["repository"] == p.Repository && len(b.TrustedOrigins) > 0 {
				// The installed gateway serves Git at /git on the registered
				// origin. Standalone Git serves the repository at the root.
				var bases []string
				for _, origin := range b.TrustedOrigins {
					base := strings.TrimRight(origin, "/")
					if _, err := validateRemoteBaseURL(base); err != nil {
						continue
					}
					bases = append(bases, base, base+"/git")
				}
				if len(bases) > 0 {
					return bases, nil
				}
			}
		}
		if page.NextCursor == "" {
			return nil, errors.New("admitted repository binding unavailable")
		}
		req.Page = &api.Page{Cursor: page.NextCursor}
	}
}

func (a *Adapter) pinnedManager(origins []string, repo string) (*GitWorktreeManager, error) {
	m, ok := a.worktrees.(*GitWorktreeManager)
	if ok && m != nil {
		for _, origin := range origins {
			if origin == m.remoteBaseURL || origin == m.repositoryURL(repo) {
				return m, nil
			}
		}
	}
	return nil, fmt.Errorf("%w: trusted pinned Git checkout unavailable", ErrNonTransientTurn)
}

// Reserve separate slots for a selected plan and a published summary, even
// when produced concurrently. The remainder covers attribution and references.
const maxCodingDocumentBytes = maxPromptBlobBytes / 4

func boundedCodingText(text string, limit int) string {
	return truncateUTF8WithEllipsis(strings.ToValidUTF8(text, "�"), limit, "\n… [truncated]\n")
}

func (a *Adapter) referenceText(ctx context.Context, ref string) (string, error) {
	if ref == "" {
		return "", nil
	}
	key, _, ok := api.ParseKVRef(ref)
	if !ok {
		return "", errors.New("invalid context pointer")
	}
	obj, err := a.kvGet(ctx, key)
	if err != nil {
		return "", fmt.Errorf("required context %s unavailable: %w", key, err)
	}
	if obj.ProjectID != string(a.project) || obj.Key != key || obj.SizeBytes != int64(len(obj.Data)) ||
		fmt.Sprintf("%s%x", api.KVKeyPrefix, sha256.Sum256(obj.Data)) != key || !utf8.Valid(obj.Data) {
		return "", errors.New("invalid or mismatched required context")
	}
	return boundedCodingText(RedactSecrets(string(obj.Data)), maxPromptBlobBytes), nil
}

func (a *Adapter) codingContext(ctx context.Context, p *api.CodingPin, refs []string, feedback []api.RevisionFeedback) (string, error) {
	var b strings.Builder
	// Verify the full object before excerpting. Older or externally written
	// documents can exceed our generation budget and must remain replaceable.
	add := func(label, ref string, limit int) error {
		if ref == "" {
			return nil
		}
		text, err := a.referenceText(ctx, ref)
		if err != nil {
			return err
		}
		fmt.Fprintf(&b, "\n### %s (%s)\n%s\n", label, ref, boundedCodingText(text, limit))
		if b.Len() > maxPromptBlobBytes {
			return errors.New("combined coding context too large")
		}
		return nil
	}
	if err := add("Selected plan", p.PlanRef, maxCodingDocumentBytes); err != nil {
		return "", err
	}
	if err := add("Published summary", p.SummaryRef, maxCodingDocumentBytes); err != nil {
		return "", err
	}
	// Budget the remaining bytes after all labels and feedback notes, so a
	// large early attachment cannot hide a later report or its attribution.
	count := 0
	for _, ref := range refs {
		if strings.HasPrefix(ref, "kv:") {
			count++
		}
	}
	feedbackHeaders := make([]string, len(feedback))
	remaining := maxPromptBlobBytes - b.Len()
	for i, f := range feedback {
		feedbackHeaders[i] = fmt.Sprintf("\n### %s by %s/%s on %s revision %d (%s/%s at %s)\n%s\n", f.Decision, f.Author.Kind, f.Author.ID, f.WorkCommit, f.WorkRevision, f.ExecutionID, f.ActionName, f.At, f.Note)
		remaining -= len(feedbackHeaders[i])
		count += len(f.References)
	}
	// Admitted references are canonical keys; reserve the longer label.
	limit := remaining/max(1, count) - len("\n### Review report ()\n\n") - api.KVKeyLength
	if limit <= 0 {
		return "", errors.New("combined coding context too large")
	}
	for _, ref := range refs {
		if strings.HasPrefix(ref, "kv:") {
			if err := add("Reference", ref, limit); err != nil {
				return "", err
			}
		}
	}
	for i, f := range feedback {
		b.WriteString(feedbackHeaders[i])
		for _, ref := range f.References {
			if err := add("Review report", ref, limit); err != nil {
				return "", err
			}
		}
	}
	if b.Len() > maxPromptBlobBytes {
		return "", errors.New("combined coding context too large")
	}
	return b.String(), nil
}
