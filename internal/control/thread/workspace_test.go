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
	req := WorkspaceRequest{Operation: "thread.restart", Actor: identity.Principal{ID: "alice"},
		Thread: Thread{ID: "t1", Pin: f.Pin}, Bound: &f,
		Intent: api.IntentBuild, Policy: pipeline.CodingPolicy{WritesWorkRef: true}}
	var tip string
	var outcome observation.Outcome
	resolver := GitWorkspace{Reader: gitReadFunc(func(q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
		if !q.FenceReceives || q.ObserveTarget || q.Source != observation.Authenticated || q.Actor.ID != "alice" || q.First != nil {
			t.Fatalf("incorrect continuation authority or lease: %+v", q)
		}
		var err error
		outcome = observation.Uncertain
		outcome, err = decide(observation.GitObservation{Fence: f, WorkTip: tip, Authority: []store.Lock{{Table: "memberships"}}})
		return err
	})}
	tip = c1
	err := resolver.WithWorkspace(t.Context(), req, func(Workspace) (WorkspaceOutcome, error) {
		t.Fatal("adopted a populated recovery ref")
		return WorkspaceCommitted, nil
	})
	drift, ok := errors.AsType[*api.Error](err)
	if !ok || drift.Validate() != nil || drift.Code != api.CodeRevisionDrift || *drift.Details.WorkRevision != 1 || outcome != observation.RolledBack {
		t.Fatalf("expected confirmed drift at positive revision: %v", err)
	}
	tip = ""
	for decision, want := range map[WorkspaceOutcome]observation.Outcome{
		WorkspaceCommitted: observation.Committed, WorkspaceRolledBack: observation.RolledBack,
		WorkspaceUncertain: observation.Uncertain, 99: observation.Uncertain,
	} {
		_ = resolver.WithWorkspace(t.Context(), req, func(w Workspace) (WorkspaceOutcome, error) {
			if w.Fence.Pin.CheckoutCommit() != c1 {
				t.Fatal("recovery forgot the published checkout")
			}
			return decision, nil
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
	_ = resolver.WithWorkspace(t.Context(), req, func(Workspace) (WorkspaceOutcome, error) { panic("lost commit") })
}

func TestReplyDoesNotForwardGitRefusals(t *testing.T) {
	req := WorkspaceRequest{Operation: "thread.reply", Actor: identity.Principal{ID: "alice"},
		Respondent: &identity.Principal{ID: "ruth"}, Bound: &store.CodingFence{}}
	for _, class := range []fault.Class{fault.NotFound, fault.Forbidden, fault.VersionConflict, fault.DependencyUnavailable} {
		resolver := GitWorkspace{Reader: gitReadFunc(func(q observation.Request, _ func(observation.GitObservation) (observation.Outcome, error)) error {
			if q.Source != observation.BoundContinuation || q.Actor.ID != "alice" {
				t.Fatal("reply did not observe as the initiator")
			}
			return fault.New(class, "private repository information")
		})}
		err := resolver.WithWorkspace(t.Context(), req, nil)
		if got, _ := fault.ClassOf(err); got != fault.Forbidden || strings.Contains(err.Error(), "private") {
			t.Fatalf("disclosed Git refusal: %v", err)
		}
	}
}

type observationFunc func(func(Workspace) (WorkspaceOutcome, error)) error

func (f observationFunc) WithWorkspace(_ context.Context, _ WorkspaceRequest, decide func(Workspace) (WorkspaceOutcome, error)) error {
	return f(decide)
}

func TestWorkspaceDecisionRequiresOneCommit(t *testing.T) {
	var late func(Workspace) (WorkspaceOutcome, error)
	calls := 0
	commit := func(Workspace) (int, WorkspaceOutcome, error) {
		calls++
		return 1, WorkspaceCommitted, nil
	}
	skip := observationFunc(func(decide func(Workspace) (WorkspaceOutcome, error)) error {
		late = decide
		return nil
	})
	if _, err := decideWorkspace(t.Context(), skip, WorkspaceRequest{}, commit); err == nil {
		t.Fatal("accepted an observer that never called the decision")
	}
	if outcome, err := late(Workspace{}); outcome != WorkspaceUncertain || err == nil || calls != 0 {
		t.Fatal("allowed a commit after the observer left")
	}
	double := observationFunc(func(decide func(Workspace) (WorkspaceOutcome, error)) error {
		if outcome, err := decide(Workspace{}); err != nil || outcome != WorkspaceCommitted {
			t.Fatalf("first decision: %d %v", outcome, err)
		}
		if outcome, err := decide(Workspace{}); err == nil || outcome != WorkspaceUncertain {
			t.Fatal("accepted a repeated decision")
		}
		return nil
	})
	if got, err := decideWorkspace(t.Context(), double, WorkspaceRequest{}, commit); err != nil || got != 1 || calls != 1 {
		t.Fatalf("commit count=%d; result=%d, %v", calls, got, err)
	}
	for _, failure := range []error{
		context.DeadlineExceeded, errors.New("connection lost"), fault.New(fault.DependencyUnavailable, "commit failed"),
		fault.Wrap(fault.DeadlineExpired, "database operation was canceled", context.DeadlineExceeded),
		fault.Wrap(fault.DeadlineExpired, "database operation was canceled", context.Canceled),
		fault.New(fault.DeadlineExpired, "database statement was canceled"),
	} {
		swallow := observationFunc(func(decide func(Workspace) (WorkspaceOutcome, error)) error {
			if outcome, err := decide(Workspace{}); outcome != WorkspaceUncertain || err == nil {
				t.Fatal("observer may release the hold on an ambiguous commit")
			}
			return nil
		})
		_, err := decideWorkspace(t.Context(), swallow, WorkspaceRequest{}, func(Workspace) (int, WorkspaceOutcome, error) {
			return 0, commitOutcome(failure), failure
		})
		if !errors.Is(err, failure) {
			t.Fatalf("observer swallowed %v: %v", failure, err)
		}
	}
}
