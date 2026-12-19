package thread

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

type gitReadFunc func(observation.Request, func(observation.GitObservation) (observation.Outcome, error)) error

func (f gitReadFunc) WithObservation(_ context.Context, q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	return f(q, decide)
}

func TestGitWorkspaceRotatedLeaseAndObservationOutcome(t *testing.T) {
	at := time.Now().UTC()
	c1 := strings.Repeat("1", 40)
	f := store.CodingFence{ThreadID: "t1", Pin: coding.Pin{
		RepositoryResourceID: "git", Repository: "shop/cart", RepositoryBindingVersion: 2,
		BaseCommit: strings.Repeat("a", 40), TargetRef: "refs/heads/main",
		WorkRef: "refs/heads/work/recovery." + strings.Repeat("b", 32), WorkRefUnborn: true,
		WorkRevision: 1, WorkCommit: c1, WorkOrigin: coding.Adoption,
		WorkActor: &coding.Actor{Kind: "human", ID: "alice"}, WorkAt: &at,
	}}
	req := workspacePlan{Operation: "thread.restart", Actor: identity.Principal{ID: "alice"},
		Thread: Thread{ID: "t1", Pin: f.Pin}, Bound: &f,
		Intent: api.IntentBuild}
	req.Policy = pipeline.CodingPolicy{WritesWorkRef: true}
	var tip string
	var outcome observation.Outcome
	reader := gitReadFunc(func(q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
		if !q.FenceReceives || q.ObserveTarget || q.Source != observation.Authenticated || q.Actor.ID != "alice" || q.First != nil {
			t.Fatalf("incorrect continuation authority or lease: %+v", q)
		}
		var err error
		outcome = observation.Uncertain
		outcome, err = decide(observation.GitObservation{Fence: f, WorkTip: tip, Authority: []store.Lock{{Table: "memberships"}}})
		return err
	})
	tip = c1
	_, err := observeWorkspace(t.Context(), req, reader, func(observation.GitObservation) (int, observation.Outcome, error) {
		t.Fatal("adopted a populated recovery ref")
		return 0, observation.Committed, nil
	})
	drift, ok := errors.AsType[*api.Error](err)
	if !ok || drift.Validate() != nil || drift.Code != api.CodeRevisionDrift || *drift.Details.WorkRevision != 1 || outcome != observation.RolledBack {
		t.Fatalf("expected confirmed drift at positive revision: %v", err)
	}
	tip = ""
	for decision, want := range map[observation.Outcome]observation.Outcome{
		observation.Committed: observation.Committed, observation.RolledBack: observation.RolledBack,
		observation.Uncertain: observation.Uncertain, 99: observation.Uncertain,
	} {
		_, _ = observeWorkspace(t.Context(), req, reader, func(w observation.GitObservation) (int, observation.Outcome, error) {
			if w.Fence.Pin.CheckoutCommit() != c1 {
				t.Fatal("recovery forgot the published checkout")
			}
			return 0, decision, nil
		})
		if outcome != want {
			t.Fatalf("decision %v: got %v, want %v", decision, outcome, want)
		}
	}
	defer func() {
		if recover() == nil || outcome != observation.Uncertain {
			t.Fatal("panic must preserve the hold")
		}
	}()
	_, _ = observeWorkspace(t.Context(), req, reader, func(observation.GitObservation) (int, observation.Outcome, error) { panic("lost commit") })
}

func TestReplyDoesNotForwardGitRefusals(t *testing.T) {
	req := workspacePlan{Operation: "thread.reply", Actor: identity.Principal{ID: "alice"},
		Bound: &store.CodingFence{}}
	for _, class := range []fault.Class{fault.NotFound, fault.Forbidden, fault.VersionConflict, fault.DependencyUnavailable} {
		reader := gitReadFunc(func(q observation.Request, _ func(observation.GitObservation) (observation.Outcome, error)) error {
			if q.Source != observation.BoundContinuation || q.Actor.ID != "alice" {
				t.Fatal("reply did not observe as the initiator")
			}
			return fault.New(class, "private repository information")
		})
		_, err := observeWorkspace[int](t.Context(), req, reader, nil)
		if got, _ := fault.ClassOf(err); got != fault.Forbidden || strings.Contains(err.Error(), "private") {
			t.Fatalf("disclosed Git refusal: %v", err)
		}
	}
}

func TestWorkspaceDecisionRequiresOneCommit(t *testing.T) {
	var late func(observation.GitObservation) (observation.Outcome, error)
	calls := 0
	commit := func(observation.GitObservation) (int, observation.Outcome, error) {
		calls++
		return 1, observation.Committed, nil
	}
	skip := gitReadFunc(func(_ observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
		late = decide
		return nil
	})
	if _, err := observation.Decide(t.Context(), skip, observation.Request{}, commit); err == nil {
		t.Fatal("accepted an observer that never called the decision")
	}
	if outcome, err := late(observation.GitObservation{}); outcome != observation.Uncertain || err == nil || calls != 0 {
		t.Fatal("allowed a commit after the observer left")
	}
	double := gitReadFunc(func(_ observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
		if outcome, err := decide(observation.GitObservation{}); err != nil || outcome != observation.Committed {
			t.Fatalf("first decision: %d %v", outcome, err)
		}
		if outcome, err := decide(observation.GitObservation{}); err == nil || outcome != observation.Uncertain {
			t.Fatal("accepted a repeated decision")
		}
		return nil
	})
	if got, err := observation.Decide(t.Context(), double, observation.Request{}, commit); err != nil || got != 1 || calls != 1 {
		t.Fatalf("commit count=%d; result=%d, %v", calls, got, err)
	}
	for _, failure := range []error{
		context.DeadlineExceeded, errors.New("connection lost"), fault.New(fault.DependencyUnavailable, "commit failed"),
		fault.Wrap(fault.DeadlineExpired, "database operation was canceled", context.DeadlineExceeded),
		fault.Wrap(fault.DeadlineExpired, "database operation was canceled", context.Canceled),
		fault.New(fault.DeadlineExpired, "database statement was canceled"),
	} {
		swallow := gitReadFunc(func(_ observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
			if outcome, err := decide(observation.GitObservation{}); outcome != observation.Uncertain || err == nil {
				t.Fatal("observer may release the hold on an ambiguous commit")
			}
			return nil
		})
		_, err := observation.Decide(t.Context(), swallow, observation.Request{}, func(observation.GitObservation) (int, observation.Outcome, error) {
			return 0, observation.AfterCommit(failure), failure
		})
		if !errors.Is(err, failure) {
			t.Fatalf("observer swallowed %v: %v", failure, err)
		}
	}
}
