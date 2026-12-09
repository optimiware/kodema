package flow_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/flow"
)

func TestActivateRequestOmitsAbsentOptionalSubjectFields(t *testing.T) {
	subject := definition.NewSubject(map[string]definition.SubjectValue{
		"operation":   {Kind: definition.SubjectLiteral, Literal: "git.ref.update"},
		"resource":    {Kind: definition.SubjectReference, Reference: definition.Reference{Input: true, Key: "repository"}},
		"work_branch": {Kind: definition.SubjectReference, Reference: definition.Reference{Input: true, Key: "work_branch", Optional: true}},
	})
	exec := newExecution(requestAction("act-0", "review", 0, time.Hour, subject))
	exec.Snapshot = definition.NewSnapshot(definition.SnapshotInput{
		Inputs: map[string]string{"repository": "git-shop-web"},
	})

	next, commit, err := flow.Reduce(exec, flow.ActivateFact{
		ExecutionID: exec.ID,
		ActionID:    "act-0",
		At:          baseTime,
	})
	if err != nil {
		t.Fatalf("Reduce(ActivateFact) error = %v", err)
	}
	if commit == nil || commit.Subject == nil {
		t.Fatalf("expected commit with resolved subject, got %+v", commit)
	}
	if next.Actions[0].State != engine.ActionRunning {
		t.Fatalf("action state = %q; want running", next.Actions[0].State)
	}
	want := map[string]definition.SubjectValue{
		"operation": {Kind: definition.SubjectLiteral, Literal: "git.ref.update"},
		"resource":  {Kind: definition.SubjectLiteral, Literal: "git-shop-web"},
	}
	if got := commit.Subject.Fields(); !reflect.DeepEqual(got, want) {
		t.Fatalf("resolved subject = %#v; want %#v", got, want)
	}
}

func TestActivateRequestFailsClosedWhenAllOptionalSubjectFieldsOmitted(t *testing.T) {
	subject := definition.NewSubject(map[string]definition.SubjectValue{
		"work_branch": {Kind: definition.SubjectReference, Reference: definition.Reference{Input: true, Key: "work_branch", Optional: true}},
	})
	exec := newExecution(requestAction("act-0", "review", 0, time.Hour, subject))
	exec.Snapshot = definition.NewSnapshot(definition.SnapshotInput{
		Inputs: map[string]string{},
	})

	next, commit, err := flow.Reduce(exec, flow.ActivateFact{
		ExecutionID: exec.ID,
		ActionID:    "act-0",
		At:          baseTime,
	})
	if err != nil {
		t.Fatalf("Reduce(ActivateFact) unexpected error = %v", err)
	}
	if commit == nil {
		t.Fatal("expected activation failure commit, got nil")
	}
	if commit.Subject != nil {
		t.Fatalf("commit unexpectedly exposed an empty subject: %+v", commit.Subject)
	}
	if next.State != engine.ExecutionFailed || next.Actions[0].State != engine.ActionFailed {
		t.Fatalf("states = (%s, %s); want (failed, failed)", next.State, next.Actions[0].State)
	}
	if commit.Failure == nil || commit.Failure.Kind != engine.FailurePreparation || commit.Failure.Reason != "subject_resolution" {
		t.Fatalf("failure = %+v; want preparation/subject_resolution", commit.Failure)
	}
}
