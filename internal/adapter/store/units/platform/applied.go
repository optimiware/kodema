package platform

import (
	"context"
	"encoding/json"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/fault"
)

var _ verify.AppliedWorkReader = (*EvidenceReader)(nil)

func (r *EvidenceReader) ReadAppliedWorkUpdate(ctx context.Context, q verify.AppliedWorkQuery) (api.AppliedWorkUpdate, bool, error) {
	return r.applied(ctx, q, 0, false)
}

func (r *EvidenceReader) RecoverStagedWorkUpdate(ctx context.Context, q verify.AppliedWorkQuery, stagedVersion uint64) (api.AppliedWorkUpdate, bool, error) {
	if q.Lease.WorkAttempt.ExpectedActionVersion != 0 || stagedVersion < 2 {
		return api.AppliedWorkUpdate{}, false, fault.New(fault.InvalidInput, "expected a staged action and unknown original version")
	}
	q.Lease.WorkAttempt.ExpectedActionVersion = stagedVersion
	return r.applied(ctx, q, stagedVersion, false)
}

func (r *EvidenceReader) HasAppliedWorkUpdate(ctx context.Context, q verify.AppliedWorkQuery, staged uint64) (bool, error) {
	if q.Candidate != "" || staged != 0 && (staged < 2 || q.Lease.WorkAttempt.ExpectedActionVersion != 0) {
		return false, fault.New(fault.InvalidInput, "invalid reservation proof query")
	}
	if staged != 0 {
		q.Lease.WorkAttempt.ExpectedActionVersion = staged
	}
	_, found, err := r.applied(ctx, q, staged, true)
	return found, err
}

func (r *EvidenceReader) applied(ctx context.Context, q verify.AppliedWorkQuery, staged uint64, anyCandidate bool) (api.AppliedWorkUpdate, bool, error) {
	var zero, found api.AppliedWorkUpdate
	if !q.Scope.ProjectScoped() || q.Scope.Validate() != nil || q.Lease.Validate() != nil ||
		!coding.ValidResourceID(q.ResourceID) || q.WorkRef == "" || !anyCandidate && (!coding.ValidOID(q.Candidate) ||
		q.Candidate == q.Lease.CheckoutCommit || len(q.Candidate) != len(q.Lease.CheckoutCommit)) {
		return zero, false, fault.New(fault.InvalidInput, "invalid work proof query")
	}
	query := store.ScanQuery{Table: verificationsTable, Equals: map[string]any{
		"work_parent_id": q.Lease.WorkAttempt.ExecutionID, "resource_id": q.ResourceID,
	}, OrderBy: []store.Order{{Column: "id"}}, Limit: store.MaxQueryLimit}
	for {
		page, err := r.scanner.Query(ctx, q.Scope, query)
		if err != nil {
			return zero, false, err
		}
		for _, row := range page.Rows {
			if row.Values["work_event_id"] == nil && row.Values["work_source_id"] == nil {
				continue
			}
			var p api.VerifiedWorkPush
			var subject verify.Subject
			raw, _ := row.Values["work_push"].([]byte)
			body, _ := row.Values["subject"].([]byte)
			if json.Unmarshal(raw, &p) != nil || p.Validate() != nil || json.Unmarshal(body, &subject) != nil ||
				row.Values["result"] != string(verify.ResultApproved) || row.Values["operation"] != "git.ref.update" ||
				row.Values["work_parent_id"] != p.WorkAttempt.ExecutionID || row.Values["tenant_id"] != string(q.Scope.TenantID) ||
				row.Values["project_id"] != string(q.Scope.ProjectID) {
				return zero, false, fault.New(fault.InternalFailure, "incomplete work verification")
			}
			expected := q.Lease
			if staged != 0 && p.WorkAttempt.ExpectedActionVersion < staged {
				expected.WorkAttempt.ExpectedActionVersion = p.WorkAttempt.ExpectedActionVersion
			}
			if staged != 0 && p.WorkAttempt.ExpectedActionVersion >= staged || p != expected {
				continue
			}
			fields := map[string]string{}
			for _, field := range subject.Fields {
				if field.Kind == verify.KindString {
					fields[field.Name] = field.Value
				}
			}
			old, ok := fields["expected_base"]
			if len(fields) != 5 || !ok || old != p.OldTip || fields["operation"] != "git.ref.update" ||
				fields["resource"] != q.ResourceID || fields["ref"] != q.WorkRef || !anyCandidate && fields["candidate"] != q.Candidate {
				continue
			}
			if anyCandidate {
				return zero, true, nil
			}
			source, _ := row.Values["work_source_id"].(string)
			event, _ := row.Values["work_event_id"].(string)
			verification, _ := row.Values["id"].(string)
			var actor api.Actor
			actor.Kind, _ = row.Values["actor_kind"].(string)
			actor.ID, _ = row.Values["actor_id"].(string)
			if actor.Kind == "execution" {
				actor.ID, _ = row.Values["execution_id"].(string)
			}
			u := api.AppliedWorkUpdate{WorkAttempt: p.WorkAttempt, Actor: actor, RepositoryResourceID: q.ResourceID,
				RepositoryBindingVersion: p.RepositoryBindingVersion, WorkRef: q.WorkRef, WorkRevision: p.WorkRevision,
				OldTip: p.OldTip, Candidate: q.Candidate, VerificationID: verification, SourceEventID: source, EventID: event}
			if u.Validate() != nil || found.EventID != "" {
				return zero, false, fault.New(fault.InternalFailure, "invalid or ambiguous work evidence")
			}
			found = u
		}
		if !page.HasMore {
			return found, found.EventID != "", nil
		}
		query.After = page.Next
	}
}

// AppliedWorkLock pins the immutable verification plus its one-time report
// linkage in the same scoped transaction as action success and publication.
func AppliedWorkLock(u api.AppliedWorkUpdate) (store.Lock, error) {
	if u.Validate() != nil {
		return store.Lock{}, fault.New(fault.InvalidInput, "invalid work evidence")
	}
	return store.Lock{Table: verificationsTable, IDs: []string{u.VerificationID}, Expect: map[string]any{
		"work_parent_id": u.WorkAttempt.ExecutionID, "work_event_id": u.EventID, "work_source_id": u.SourceEventID,
	}}, nil
}
