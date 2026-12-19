package thread

import (
	"context"
	"errors"
	"testing"

	"github.com/optimiware/kodema/internal/fault"
)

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
