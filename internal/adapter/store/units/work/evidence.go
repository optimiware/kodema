package work

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/optimiware/kodema/api"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func evidenceOrder(at time.Time, exec, action string, other time.Time, otherExec, otherAction string) int {
	return cmp.Or(at.Compare(other), cmp.Compare(exec, otherExec), cmp.Compare(action, otherAction))
}

func (e *evidencePage) addCheck(c api.CandidateCheck) {
	e.Checks = append(e.Checks, c)
	slices.SortFunc(e.Checks, func(a, b api.CandidateCheck) int {
		return evidenceOrder(b.At, b.ExecutionID, b.ActionName, a.At, a.ExecutionID, a.ActionName)
	})
	e.Checks = e.Checks[:min(len(e.Checks), 32)]
}

type evidencePage struct{ thread.Evidence }

func (e *evidencePage) addFeedback(f api.RevisionFeedback) {
	e.Feedback = append(e.Feedback, f)
	slices.SortFunc(e.Feedback, func(a, b api.RevisionFeedback) int {
		return evidenceOrder(a.At, a.ExecutionID, a.ActionName, b.At, b.ExecutionID, b.ActionName)
	})
	e.Feedback = e.Feedback[max(0, len(e.Feedback)-8):]
}

func (adapter *Task) Evidence(ctx context.Context, t thread.Thread, feedbackOnly bool) (thread.Evidence, error) {
	var page evidencePage
	source := executionstore.New(adapter.executor, adapter.scanner)
	row := store.Row{Values: store.WorkExpectation(t.Pin)}
	row.Values["state"] = string(t.State)
	var head request.RefHead
	if !feedbackOnly {
		reader, err := readers.NewRefHeadReader(adapter.scanner)
		if err != nil {
			return thread.Evidence{}, err
		}
		head, err = reader.LatestRefHead(ctx, t.Scope, t.RepositoryResourceID, t.TargetRef)
		if err != nil {
			return thread.Evidence{}, err
		}
		if err := adapter.revisions(ctx, t, &page); err != nil {
			return thread.Evidence{}, err
		}
	}
	reviews := map[string]api.CandidateCheck{}
	seen := map[id.ExecutionID]bool{}
	for _, exec := range t.ExecutionHistory {
		if seen[exec] {
			continue
		}
		seen[exec] = true
		run, err := adapter.executor.Read(ctx, t.Scope, "executions", string(exec))
		if err != nil {
			return thread.Evidence{}, err
		}
		if run.Values["thread_id"] != string(t.ID) {
			return thread.Evidence{}, fault.New(fault.InternalFailure, "foreign execution in thread history")
		}
		facts, err := source.RevisionFacts(ctx, t.Scope, run)
		if err != nil {
			return thread.Evidence{}, err
		}
		for _, f := range facts {
			c := f.Check
			if c.RepositoryResourceID != t.RepositoryResourceID {
				continue
			}
			if feedbackOnly {
				if f.Feedback != nil && c.WorkRevision == t.WorkRevision && c.WorkCommit == t.WorkCommit {
					page.addFeedback(*f.Feedback)
				}
				continue
			}
			c.StaleReason = f.StaleReason(row)
			c.Current = c.StaleReason == ""
			if c.Kind == "review" {
				if c.Status == "passed" {
					reviews[string(f.ActionID)] = c
					if c.DecisionID != "" {
						reviews[c.DecisionID] = c
					}
				}
				if stale, _, _ := request.EvaluateGitRefStaleness(request.GitRefUpdateSubject{ExpectedBase: c.ExpectedBase}, head); stale && c.Current {
					c.Current = false
					c.StaleReason = "target_moved"
				}
			}
			page.addCheck(c)
		}
	}
	if len(reviews) > 0 {
		if err := adapter.deliveries(ctx, t, reviews, &page); err != nil {
			return thread.Evidence{}, err
		}
	}
	return page.Evidence, nil
}

func (adapter *Task) revisions(ctx context.Context, t thread.Thread, page *evidencePage) error {
	q := store.ScanQuery{Table: "events", Equals: map[string]any{"subject_id": string(t.ID), "source_kind": string(event.SystemSource.Kind)},
		OrderBy: []store.Order{{Column: "publish_sequence", Desc: true}}, Limit: store.MaxQueryLimit}
	for {
		batch, err := adapter.scanner.Query(ctx, t.Scope, q)
		if err != nil {
			return err
		}
		for _, row := range batch.Rows {
			switch event.Type(textValue(row, "type")) {
			case event.TypeThreadWorkspaceBound, event.TypeThreadRevisionPublished, event.TypeThreadRevisionAdopted, event.TypeThreadRevisionReset:
				var c api.RevisionChange
				if json.Unmarshal(bytesValue(row, "data"), &c) != nil || c.Validate() != nil || c.ThreadID != string(t.ID) || c.Pin.RepositoryResourceID != t.RepositoryResourceID {
					return fault.New(fault.InternalFailure, "invalid revision history")
				}
				if c.LifecycleVersion <= t.LifecycleVersion && c.Pin.WorkRevision <= t.WorkRevision {
					page.Revisions = append(page.Revisions, c)
					if len(page.Revisions) == 32 {
						return nil
					}
				}
			}
		}
		if !batch.HasMore {
			return nil
		}
		q.After = batch.Next
	}
}

// Only the enforcing service's verified report can name an applied pair.
// A disjoint rebase never changes the SHA attached to a check or review.
func (adapter *Task) deliveries(ctx context.Context, t thread.Thread, reviews map[string]api.CandidateCheck, page *evidencePage) error {
	q := store.ScanQuery{Table: "events", Equals: map[string]any{"subject_id": t.RepositoryResourceID, "source_kind": string(event.SourceService),
		"type": string(event.TypeVerifiedReport), "report_type": "git.ref.updated"}, OrderBy: []store.Order{{Column: "publish_sequence", Desc: true}}, Limit: store.MaxQueryLimit}
	for {
		batch, err := adapter.scanner.Query(ctx, t.Scope, q)
		if err != nil {
			return err
		}
		for _, row := range batch.Rows {
			var payload struct {
				Resource, Operation, Ref, Candidate string
				Effect                              string                `json:"effect_verification_id"`
				Result                              string                `json:"observed_result"`
				Review                              api.GitUpdateEvidence `json:"git_evidence"`
			}
			if json.Unmarshal(bytesValue(row, "data"), &payload) != nil || payload.Resource != t.RepositoryResourceID || payload.Operation != "git.ref.update" ||
				payload.Ref != t.TargetRef || payload.Effect == "" || payload.Effect != textValue(row, "causation_id") || payload.Result != "applied" || payload.Review.Validate() != nil {
				continue
			}
			r := payload.Review
			c, ok := reviews[cmp.Or(r.DecisionID, r.MatchedRequestID)]
			if !ok || c.ReviewedCandidate != r.ReviewedCandidate || c.ExpectedBase != r.ReviewedBase || payload.Candidate == "" ||
				r.Mode == "exact" && payload.Candidate != r.ReviewedCandidate {
				continue
			}
			c.Kind, c.AppliedCandidate, c.At = "delivery", payload.Candidate, timeValue(row, "at").UTC()
			if c.Validate() == nil {
				page.addCheck(c)
			}
		}
		if !batch.HasMore {
			return nil
		}
		q.After = batch.Next
	}
}

func (adapter *Task) deliveryGuard(ctx context.Context, u thread.ProgressUnit, row store.Row, expect map[string]any) error {
	if row.Values["base_commit"] == nil {
		return nil
	}
	run, err := adapter.executor.Read(ctx, u.Owner, "executions", string(u.ExecutionID))
	if err != nil {
		return err
	}
	doc, err := snapshotdoc.Decode(bytesValue(run, "snapshot"))
	if err != nil {
		return err
	}
	guard := doc.DeliveryExpectation(string(u.ThreadID))
	if guard == nil || run.Values["thread_id"] != string(u.ThreadID) {
		return fault.New(fault.VersionConflict, "execution is not an eligible delivery")
	}
	maps.Copy(expect, guard)
	return nil
}
