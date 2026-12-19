package executionstore

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// RevisionFacts ties each action to its own immutable source. The current
// thread is used only to classify freshness, never to fill in a source.
type RevisionFacts struct {
	Check    api.CandidateCheck
	Feedback *api.RevisionFeedback
	ActionID id.ActionID
	Pin      api.CodingPin
}

// Explain a rejected pass only after the receipt-first compare. Never
// substitute this later observation for the immutable admission guard.
func (s *Store) reviewConflict(ctx context.Context, scope tenancy.Scope, execution store.Row, lock *store.Lock, cause error) error {
	if class, _ := fault.ClassOf(cause); class != fault.VersionConflict {
		return cause
	}
	tid, _ := execution.Values["thread_id"].(string)
	row, err := s.executor.Read(ctx, scope, tableTasks, tid)
	if err != nil {
		return cause
	}
	rev, ok := row.Values["work_revision"].(int64)
	if !ok || rev < 0 {
		return cause
	}
	sha, _ := row.Values["work_commit"].(string)
	if lock != nil && lock.Expect["work_commit"] == sha && lock.Expect["work_revision"] == rev {
		if lock.Expect["work_ref"] != row.Values["work_ref"] || lock.Expect["work_ref_unborn"] != row.Values["work_ref_unborn"] {
			return &api.Error{Code: api.CodeVersionConflict, Message: "Review was superseded.", Details: &api.ContinuityErrorDetails{Reason: "superseded"}}
		}
		return cause
	}
	version := uint64(rev)
	return &api.Error{Code: api.CodeVersionConflict, Message: "Candidate changed.", Details: &api.ContinuityErrorDetails{Reason: "stale_candidate", WorkRevision: &version, RecordedWorkCommit: &sha}}
}

func (s *Store) ReviewStaleness(ctx context.Context, scope tenancy.Scope, row store.Row) (map[id.ActionID]RevisionFacts, error) {
	facts, err := s.RevisionFacts(ctx, scope, row)
	if err != nil {
		return nil, err
	}
	return s.staleness(ctx, scope, row, facts)
}

func (s *Store) staleness(ctx context.Context, scope tenancy.Scope, row store.Row, facts []RevisionFacts) (map[id.ActionID]RevisionFacts, error) {
	var reasons map[id.ActionID]RevisionFacts
	var current store.Row
	for _, f := range facts {
		if f.Check.Kind != "review" {
			continue
		}
		if reasons == nil {
			tid, _ := row.Values["thread_id"].(string)
			var err error
			current, err = s.executor.Read(ctx, scope, tableTasks, tid)
			if err != nil {
				return nil, err
			}
			reasons = make(map[id.ActionID]RevisionFacts)
		}
		f.Check.StaleReason = f.StaleReason(current)
		reasons[f.ActionID] = f
	}
	return reasons, nil
}

func (f RevisionFacts) StaleReason(row store.Row) string {
	if f.Check.Status == "missing" || f.Pin.WorkCommit == "" {
		return "unavailable"
	}
	if row.Values["work_commit"] != f.Pin.WorkCommit || row.Values["work_revision"] != int64(f.Pin.WorkRevision) {
		return "stale_candidate"
	}
	for k, v := range snapshotdoc.PinExpectation(f.Pin) {
		if row.Values[k] != v {
			return "superseded"
		}
	}
	if row.Values["state"] == "cancelled" {
		return "superseded"
	}
	return ""
}

func (s *Store) RevisionFacts(ctx context.Context, scope tenancy.Scope, row store.Row) ([]RevisionFacts, error) {
	src := scopedSource{executor: s.executor, scanner: s.scanner, scope: scope}
	e, doc, _, err := aggregateFromRowWithAdmitted(ctx, src, row)
	if err != nil {
		return nil, err
	}
	w := doc.Snapshot.WorkOrder
	if w == nil || w.Version != 2 {
		return nil, nil
	}
	ids, err := s.approvalDecisionIDs(ctx, scope, e)
	if err != nil {
		return nil, err
	}
	created, err := rowTime(row.Values, "created_at")
	if err != nil {
		return nil, err
	}
	return s.projectFacts(ctx, scope, e, doc, ids, created)
}

func (s *Store) projectFacts(ctx context.Context, scope tenancy.Scope, e engine.Execution, doc snapshotdoc.Admitted, ids map[id.ActionID]id.DecisionID, created time.Time) ([]RevisionFacts, error) {
	w := doc.Snapshot.WorkOrder
	var result []RevisionFacts
	var produced *api.CodingPin
	var source string
	for _, a := range e.Actions {
		d := doc.Actions[a.Index]
		if a.ID != snapshotdoc.DeriveActionID(e.ID, a.Index) || d.Name != a.Name || d.Kind != a.Kind {
			return nil, fault.New(fault.InternalFailure, "action identity differs from coding admission")
		}
		if m := d.PublishesRevision; m != nil {
			source = string(a.Name) + ".outputs." + m.Commit
			var err error
			produced, err = snapshotdoc.Produced(ctx, s.scanner, scope, w, e.ID, a, m.Commit)
			if err != nil {
				return nil, err
			}
		}
		if check := d.ChecksRevision; check != nil {
			var pin *api.CodingPin
			if key, input := strings.CutPrefix(check.From, "inputs."); input && doc.Snapshot.InputBindings[id.InputKey(key)] == "thread.work_commit" && doc.Snapshot.Inputs[id.InputKey(key)] == w.WorkCommit {
				pin = w.Pin()
			} else if check.From == source {
				pin = produced
			}
			if pin != nil {
				result = append(result, newFact("check", *pin, e.ID, a, created))
			}
		}
		if a.Request == nil || a.Request.Subject == nil || d.PublishesRevision != nil {
			continue
		}
		if a.Request.Subject.Fields()["operation"].Literal != "git.ref.update" {
			continue
		}
		target, ok := request.ExtractGitRefUpdateSubject(a.Request.Subject)
		pin := snapshotdoc.ReviewPin(w, d, target, source, produced)
		f := RevisionFacts{ActionID: a.ID, Check: api.CandidateCheck{Kind: "review", Status: "missing"}}
		if ok && pin != nil {
			f = newFact("review", *pin, e.ID, a, created)
			f.Check.ReviewedCandidate = target.Candidate
			f.Check.ExpectedBase = target.ExpectedBase
			f.Check.DecisionID = string(ids[a.ID])
			if ans := a.Request.Answer; ans != nil && ans.Decision == engine.DecisionRevise && a.State == engine.ActionFailed {
				kind := "human"
				if strings.HasPrefix(d.Request.Assignment, "service/") {
					kind = "service"
				}
				note := api.RevisionFeedback{WorkCommit: pin.WorkCommit, WorkRevision: pin.WorkRevision, Author: api.Actor{Kind: kind, ID: string(ans.Actor)},
					ExecutionID: string(e.ID), ActionName: string(a.Name), At: ans.At.UTC(), Decision: "revise", Note: ans.Note}
				if key, _, valid := api.ParseKVRef(ans.Outputs["report_key"]); valid && slices.Contains(d.Request.Outputs, "report_key") {
					note.References = []string{key}
				}
				if err := note.Validate(); err != nil {
					return nil, err
				}
				f.Feedback = &note
			}
		}
		result = append(result, f)
	}
	return result, nil
}

func newFact(kind string, p api.CodingPin, exec id.ExecutionID, a engine.Action, created time.Time) RevisionFacts {
	at := a.ActivatedAt
	if at.IsZero() {
		at = created
	}
	status := "missing"
	switch a.State {
	case engine.ActionPending, engine.ActionRunning:
		status = "pending"
	case engine.ActionFailed:
		status = "failed"
	case engine.ActionSucceeded:
		status = "passed"
	}
	if a.Request != nil {
		if ans := a.Request.Answer; ans != nil {
			at = ans.At
		}
		if status == "passed" && (a.Request.Answer == nil || a.Request.Answer.Decision != engine.DecisionPass) {
			status = "missing"
		}
	}
	return RevisionFacts{Pin: p, ActionID: a.ID, Check: api.CandidateCheck{Kind: kind, Status: status, RepositoryResourceID: p.RepositoryResourceID,
		WorkCommit: p.WorkCommit, WorkRevision: p.WorkRevision, ExecutionID: string(exec), ActionName: string(a.Name), At: at.UTC(), TargetRef: p.TargetRef}}
}
