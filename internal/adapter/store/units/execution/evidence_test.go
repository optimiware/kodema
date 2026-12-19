package executionstore

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/engine"
)

func TestVerifierRequiresDeclarationAndImmutableSource(t *testing.T) {
	s, _ := newStore(t)
	doc := seededAdmission(t, "verify")
	order := doc.Snapshot.WorkOrder
	e := engine.Execution{ID: "check-run", Actions: []engine.Action{{
		ID: snapshotdoc.DeriveActionID("check-run", 0), Kind: doc.Actions[0].Kind, Name: doc.Actions[0].Name,
		Outputs: engine.Outputs{"candidate": strings.Repeat("2", 40)},
	}}}
	read := func() []RevisionFacts {
		t.Helper()
		facts, err := s.projectFacts(t.Context(), projectScope(), e, doc, nil, testNow)
		if err != nil {
			t.Fatal(err)
		}
		return facts
	}
	for state, status := range map[engine.ActionState]string{
		engine.ActionPending: "pending", engine.ActionRunning: "pending", engine.ActionSucceeded: "passed",
		engine.ActionFailed: "failed", engine.ActionCancelled: "missing",
	} {
		e.Actions[0].State = state
		facts := read()
		if len(facts) != 1 || facts[0].Check.Status != status || facts[0].Check.WorkCommit != order.WorkCommit {
			t.Fatalf("%s evidence: %+v", state, facts)
		}
	}
	e.Actions[0].State = engine.ActionSucceeded
	fact := read()[0]
	row := store.Row{Values: snapshotdoc.PinExpectation(*order.Pin())}
	row.Values["work_ref"] = "refs/heads/work/recovery." + strings.Repeat("a", 32)
	if fact.StaleReason(row) != "superseded" {
		t.Fatal("rotation kept old evidence current")
	}
	row.Values["work_revision"] = int64(order.WorkRevision + 1)
	if fact.StaleReason(row) != "stale_candidate" {
		t.Fatal("adoption of the same SHA inherited success")
	}
	doc.Snapshot.Inputs["candidate"] = strings.Repeat("2", 40)
	if len(read()) != 0 {
		t.Fatal("substituted input produced evidence")
	}
	doc.Snapshot.Inputs["candidate"] = order.WorkCommit
	doc.Actions[0].ChecksRevision = nil
	if len(read()) != 0 {
		t.Fatal("action name or output inferred a check")
	}
}

func TestProducerOutputWithoutPublicationIsNotEvidence(t *testing.T) {
	s, _ := newStore(t)
	doc := seededAdmission(t, "service")
	e := engine.Execution{ID: "build"}
	for i, d := range doc.Actions {
		e.Actions = append(e.Actions, engine.Action{ID: snapshotdoc.DeriveActionID(e.ID, i), Index: i, Name: d.Name, Kind: d.Kind, State: engine.ActionSucceeded})
	}
	e.Actions[0].Outputs = engine.Outputs{"candidate": strings.Repeat("1", 40)}
	if facts, err := s.projectFacts(t.Context(), projectScope(), e, doc, nil, testNow); err != nil || len(facts) != 0 {
		t.Fatalf("unpublished output: %+v %v", facts, err)
	}
}
