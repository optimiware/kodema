package work

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/id"
)

func TestEvidenceBoundsAndTieBreaks(t *testing.T) {
	var page evidencePage
	// Equal timestamps are common for multiple actions and in recovery.
	for i := 0; i < 40; i++ {
		exec := fmt.Sprintf("run-%02d", i*13%40)
		page.addFeedback(api.RevisionFeedback{At: testNow, ExecutionID: exec})
		page.addCheck(api.CandidateCheck{At: testNow, ExecutionID: exec})
	}
	if len(page.Checks) != 32 || len(page.Feedback) != 8 {
		t.Fatal("incorrect evidence window")
	}
	for i, c := range page.Checks {
		if c.ExecutionID != fmt.Sprintf("run-%02d", 39-i) {
			t.Fatal("checks out of order")
		}
	}
	for i, f := range page.Feedback {
		if f.ExecutionID != fmt.Sprintf("run-%02d", 32+i) {
			t.Fatal("feedback out of order")
		}
	}
}

func TestDeliveryKeepsReviewedAndAppliedCandidatesDistinct(t *testing.T) {
	f := newFixture(t)
	scope := testScope()
	reviewed, applied := strings.Repeat("1", 40), strings.Repeat("2", 40)
	base := strings.Repeat("a", 40)
	task := thread.Thread{ID: testTask, Scope: scope, Pin: coding.Pin{RepositoryResourceID: "repo", TargetRef: "refs/heads/main"}}
	review := api.CandidateCheck{Kind: "review", Status: "passed", Current: true, RepositoryResourceID: "repo", WorkCommit: reviewed, WorkRevision: 1,
		ExecutionID: "review-run", ActionName: "review", At: testNow, TargetRef: task.TargetRef, ExpectedBase: base, ReviewedCandidate: reviewed}
	for _, key := range []string{"review", "foreign", "wrong-base", "wrong-mode", "wrong-link"} {
		proof := api.GitUpdateEvidence{ApprovalVerificationID: "verification-review", ApprovalRole: "reviewer", MatchedRequestID: "action-review",
			ReviewedCandidate: reviewed, ReviewedBase: base, Mode: "disjoint", Equivalent: true, PolicyRevision: "policy", TestEvidence: "absent"}
		effect := "effect-" + key
		switch key {
		case "foreign":
			proof.MatchedRequestID = "another-review"
		case "wrong-base":
			proof.ReviewedBase = applied
		case "wrong-mode":
			proof.Mode = "exact"
			proof.Equivalent = false
		case "wrong-link":
			effect = "unrelated"
		}
		data, err := json.Marshal(map[string]any{"operation": "git.ref.update", "resource": "repo", "ref": task.TargetRef,
			"expected_base": strings.Repeat("b", 40), "candidate": applied, "observed_result": "applied", "effect_verification_id": effect, "git_evidence": proof})
		if err != nil {
			t.Fatal(err)
		}
		env, err := event.NewEnvelope(id.EventID("report-"+key), event.Source{Kind: event.SourceService, PrincipalID: "git"}, scope, testNow,
			event.EnvelopeInput{Type: event.TypeVerifiedReport, ReportType: "git.ref.updated", SubjectID: "repo", SubjectVersion: 1, CausationID: "effect-" + key, Data: data})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.store.Execute(t.Context(), scope, store.Unit{Events: []event.Envelope{env}}); err != nil {
			t.Fatal(err)
		}
	}
	var page evidencePage
	if err := f.thread.deliveries(t.Context(), task, map[string]api.CandidateCheck{"action-review": review}, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Checks) != 1 {
		t.Fatalf("delivery linkage: %+v", page.Checks)
	}
	got := page.Checks[0]
	if got.Kind != "delivery" || got.AppliedCandidate != applied || got.ReviewedCandidate != reviewed || got.WorkCommit != reviewed || got.ExpectedBase != base {
		t.Fatalf("relabeled review: %+v", got)
	}
}
