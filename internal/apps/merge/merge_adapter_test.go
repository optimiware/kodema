package merge_test

// The merge-coordinator service adapter.
//
// A merge-coordinator assignment is a request action whose immutable typed
// subject names the exact repository/ref/base/candidate and whose declared
// outputs name the observations the answer must carry. The adapter revalidates
// the current request, performs the serialized effect through the consumer-owned
// merge runner, maps only observed values onto the declared outputs, resolves the
// request as the service principal and settles the durable assignment after the
// request is resolved.
//
// Every refusal below must leave the effect boundary untouched: a foreign
// assignment, a human role, a cancelled or stale request and an expired deadline
// are decided before the runner is called.

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/apps/merge"
	"github.com/optimiware/kodema/internal/id"
)

var testMergeService = id.PrincipalID("merge-svc")

// mergeTestKey is the repository/ref of the valid merge assignment below.
func mergeTestKey() merge.MergeKey {
	return merge.MergeKey{Repository: "shop/web", Ref: "refs/heads/work/merge-1"}
}

// mergeSubjectFields returns the exact typed subject of one merge assignment.
func mergeSubjectFields(repository, ref, base, candidate string) []api.SubjectField {
	return []api.SubjectField{
		{Name: merge.MergeFieldRepository, Kind: "string", Value: repository},
		{Name: merge.MergeFieldRef, Kind: "string", Value: ref},
		{Name: merge.MergeFieldBase, Kind: "string", Value: base},
		{Name: merge.MergeFieldCandidate, Kind: "string", Value: candidate},
	}
}

// mergeSubject wraps subject fields as the served immutable subject.
func mergeSubject(fields []api.SubjectField) *api.Subject {
	return &api.Subject{Fields: fields}
}

// validMergeInboxItem is one running merge request assigned to the test service.
func validMergeInboxItem() api.InboxItem {
	return api.InboxItem{
		Kind:        "request",
		ExecutionID: "exec-1",
		ActionID:    "action-1",
		Assignment:  "service/" + string(testMergeService),
		Subject:     mergeSubject(mergeSubjectFields("shop/web", "refs/heads/work/merge-1", "base-1111111", "candidate-2222222")),
		Outputs:     []string{merge.MergeOutputBase, merge.MergeOutputCandidate, merge.MergeOutputResult},
		Version:     1,
		At:          testNow.Add(time.Hour),
	}
}

// mergeInspect is the served current-execution observation of one request.
func mergeInspect(executionID, actionID string, actionVersion uint64, state, decision string) api.ExecutionInspectResult {
	action := api.ExecutionAction{
		ActionID: actionID,
		Index:    0,
		Name:     "merge",
		Kind:     "request",
		State:    state,
		Version:  actionVersion,
	}
	if decision != "" {
		action.Decision = decision
		action.Actor = string(testMergeService)
		answered := testNow.Add(time.Second)
		action.AnsweredAt = &answered
	}
	return api.ExecutionInspectResult{
		ExecutionID:   executionID,
		PipelineID:    "pipeline-1",
		State:         "running",
		Version:       1,
		CurrentAction: 0,
		Actions:       []api.ExecutionAction{action},
		Cleanup:       api.ExecutionCleanup{State: "none"},
	}
}

// mergeAdapterConfig is the merge-coordinator adapter configuration.
func mergeAdapterConfig(handler api.Handler, events servicekit.EventSource, clock servicekit.Clock, runner merge.MergeRunner) merge.AdapterConfig {
	return merge.AdapterConfig{
		ServiceID: testMergeService,
		TenantID:  testTenant,
		ProjectID: testProject,
		Handler:   handler,
		Events:    events,
		Clock:     clock,
		Merges:    runner,
	}
}

// newMergeTestAdapter builds the adapter under test.
func newMergeTestAdapter(t *testing.T, handler api.Handler, events servicekit.EventSource, clock servicekit.Clock, runner merge.MergeRunner) *merge.Adapter {
	t.Helper()
	adapter, err := merge.NewAdapter(mergeAdapterConfig(handler, events, clock, runner))
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}
	return adapter
}

// mergeTestFixture wires the fake public boundary, the durable store and the
// scripted merge effects.
type mergeTestFixture struct {
	handler     *fakeHandler
	store       *fakeCoordinationStore
	effects     *fakeMergeEffects
	clock       *fakeClock
	coordinator *merge.Coordinator
	adapter     *merge.Adapter
}

func newMergeTestFixture(t *testing.T, inbox func(api.ThreadInboxRequest) (api.ThreadInboxResult, error), inspect func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error)) *mergeTestFixture {
	t.Helper()
	log := &callLog{}
	handler := &fakeHandler{log: log}
	handler.inboxFunc = inbox
	if inspect == nil {
		item := validMergeInboxItem()
		inspect = func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
			return mergeInspect(item.ExecutionID, item.ActionID, item.Version, "running", ""), nil
		}
	}
	handler.inspectFunc = inspect
	store := newFakeCoordinationStore(log)
	effects := &fakeMergeEffects{log: log}
	effects.executeFunc = func(operation merge.MergeOperation) (merge.MergeObservation, error) {
		return appliedObservation(operation, "refs/heads/work/merge-1 merged into candidate-2222222"), nil
	}
	clock := &fakeClock{now: testNow}
	coordinator := newCoordinator(t, store, effects, clock, "merge-worker-1")
	adapter := newMergeTestAdapter(t, handler, &fakeEventSource{}, clock, coordinator)
	return &mergeTestFixture{handler: handler, store: store, effects: effects, clock: clock, coordinator: coordinator, adapter: adapter}
}

func singleMergeItem(item api.InboxItem) func(api.ThreadInboxRequest) (api.ThreadInboxResult, error) {
	return func(api.ThreadInboxRequest) (api.ThreadInboxResult, error) {
		return api.ThreadInboxResult{Items: []api.InboxItem{item}}, nil
	}
}

func TestMergeAdapterAnswersObservedResult(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)

	if err := fixture.adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if fixture.effects.executeCount() != 1 {
		t.Fatalf("execute calls = %d; want the single serialized effect", fixture.effects.executeCount())
	}
	operations := fixture.effects.executedOperations()
	want := merge.MergeOperation{
		Key:         merge.MergeKey{Repository: "shop/web", Ref: "refs/heads/work/merge-1"},
		OperationID: "op-1",
		Base:        "base-1111111",
		Candidate:   "candidate-2222222",
	}
	if len(operations) != 1 || operations[0] != want {
		t.Fatalf("executed operations = %+v; want %+v", operations, want)
	}

	resolves := fixture.handler.resolvesSnapshot()
	if len(resolves) != 1 {
		t.Fatalf("resolve submissions = %d; want exactly one answer", len(resolves))
	}
	resolved := resolves[0]
	if resolved.input.Decision != servicekit.DecisionPass {
		t.Fatalf("decision = %q; want pass", resolved.input.Decision)
	}
	wantOutputs := map[string]string{
		merge.MergeOutputBase:      "base-1111111",
		merge.MergeOutputCandidate: "candidate-2222222",
		merge.MergeOutputResult:    "refs/heads/work/merge-1 merged into candidate-2222222",
	}
	if !reflect.DeepEqual(resolved.input.Outputs, wantOutputs) {
		t.Fatalf("resolved outputs = %v; want exactly the observed declared values %v", resolved.input.Outputs, wantOutputs)
	}
	if resolved.request.ExpectedVersion == nil || *resolved.request.ExpectedVersion != 1 {
		t.Fatalf("resolve envelope version = %v; want the observed execution version 1", resolved.request.ExpectedVersion)
	}

	record, ok := fixture.store.record(t, testTenant, mergeTestKey())
	if !ok {
		t.Fatal("the merge assignment has no durable record")
	}
	if record.State != merge.EffectApplied || !record.Released {
		t.Fatalf("record = %+v; want a released applied assignment after the resolution", record)
	}
	if record.Request.Assignment.ExecutionID != "exec-1" || record.Request.Assignment.ActionID != "action-1" {
		t.Fatalf("record assignment = %+v; want the exact execution/action identity", record.Request.Assignment)
	}
}

func TestMergeAdapterRefusesMissingDependency(t *testing.T) {
	handler := &fakeHandler{log: &callLog{}}
	clock := &fakeClock{now: testNow}
	if _, err := merge.NewAdapter(mergeAdapterConfig(handler, &fakeEventSource{}, clock, nil)); err == nil {
		t.Fatal("NewAdapter accepted a merge coordinator with no merge dependency")
	}

	// Configured success is the positive control: the same config with a
	// runner is accepted.
	coordinator := newCoordinator(t, newFakeCoordinationStore(&callLog{}), &fakeMergeEffects{log: &callLog{}}, clock, "merge-worker-1")
	if _, err := merge.NewAdapter(mergeAdapterConfig(handler, &fakeEventSource{}, clock, coordinator)); err != nil {
		t.Fatalf("NewAdapter refused a complete merge configuration: %v", err)
	}
}

// TestMergeAdapterRefusesMalformedMapping proves a malformed typed subject is
// refused before any effect and any answer.
func TestMergeAdapterRefusesMalformedMapping(t *testing.T) {
	valid := mergeSubjectFields("shop/web", "refs/heads/work/merge-1", "base-1111111", "candidate-2222222")
	cases := map[string]*api.Subject{
		"missing repository": mergeSubject(valid[1:]),
		"missing candidate":  mergeSubject(valid[:3]),
		"extra field": mergeSubject(append(append([]api.SubjectField(nil), valid...),
			api.SubjectField{Name: "approval", Kind: "string", Value: "role/reviewer"})),
		"wrong kind": mergeSubject([]api.SubjectField{
			{Name: merge.MergeFieldRepository, Kind: "string", Value: "shop/web"},
			{Name: merge.MergeFieldRef, Kind: "number", Value: "1"},
			{Name: merge.MergeFieldBase, Kind: "string", Value: "base-1111111"},
			{Name: merge.MergeFieldCandidate, Kind: "string", Value: "candidate-2222222"},
		}),
		"empty value": mergeSubject([]api.SubjectField{
			{Name: merge.MergeFieldRepository, Kind: "string", Value: "shop/web"},
			{Name: merge.MergeFieldRef, Kind: "string", Value: "refs/heads/work/merge-1"},
			{Name: merge.MergeFieldBase, Kind: "string", Value: ""},
			{Name: merge.MergeFieldCandidate, Kind: "string", Value: "candidate-2222222"},
		}),
		"invalid repository": mergeSubject(mergeSubjectFields("../escape", "refs/heads/work/merge-1", "base-1111111", "candidate-2222222")),
		"invalid ref":        mergeSubject(mergeSubjectFields("shop/web", "heads/main", "base-1111111", "candidate-2222222")),
	}
	for name, subject := range cases {
		t.Run(name, func(t *testing.T) {
			item := validMergeInboxItem()
			item.Subject = subject
			fixture := newMergeTestFixture(t, singleMergeItem(item), nil)
			if err := fixture.adapter.RunOnce(context.Background()); err == nil {
				t.Fatal("RunOnce reported success for a malformed merge subject")
			}
			if fixture.effects.executeCount() != 0 {
				t.Fatalf("execute calls = %d; a malformed subject caused an effect", fixture.effects.executeCount())
			}
			if fixture.handler.resolveCount() != 0 {
				t.Fatalf("resolve submissions = %d; a malformed subject answered a request", fixture.handler.resolveCount())
			}
		})
	}
}

// TestMergeAdapterRefusesMalformedDeclaredOutputs proves an unknown, duplicate
// or absent declared output set is refused before any effect.
func TestMergeAdapterRefusesMalformedDeclaredOutputs(t *testing.T) {
	cases := map[string][]string{
		"no declared output":  nil,
		"unknown output":      {merge.MergeOutputBase, "approval"},
		"duplicate output":    {merge.MergeOutputBase, merge.MergeOutputBase},
		"protected-ref name":  {"refs/heads/main"},
		"empty output name":   {""},
		"undeclared-response": {merge.MergeOutputCandidate, "reviewer"},
	}
	for name, outputs := range cases {
		t.Run(name, func(t *testing.T) {
			item := validMergeInboxItem()
			item.Outputs = outputs
			fixture := newMergeTestFixture(t, singleMergeItem(item), nil)
			if err := fixture.adapter.RunOnce(context.Background()); err == nil {
				t.Fatal("RunOnce reported success for a malformed output declaration")
			}
			if fixture.effects.executeCount() != 0 {
				t.Fatalf("execute calls = %d; a malformed output declaration caused an effect", fixture.effects.executeCount())
			}
			if fixture.handler.resolveCount() != 0 {
				t.Fatalf("resolve submissions = %d; a malformed declaration answered a request", fixture.handler.resolveCount())
			}
		})
	}
}

// TestMergeAdapterZeroEffectForForeignHumanCancelledStaleAndExpired covers every
// request the adapter must not act on.
func TestMergeAdapterZeroEffectForForeignHumanCancelledStaleAndExpired(t *testing.T) {
	cases := map[string]struct {
		mutate  func(*api.InboxItem)
		inspect func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error)
		wantErr bool
	}{
		"foreign service": {
			mutate: func(item *api.InboxItem) { item.Assignment = "service/other-merge-svc" },
		},
		"human role": {
			mutate: func(item *api.InboxItem) { item.Assignment = "role/reviewer" },
		},
		"expired deadline": {
			mutate: func(item *api.InboxItem) { item.At = testNow.Add(-time.Second) },
		},
		"cancelled action": {
			inspect: func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
				return mergeInspect("exec-1", "action-1", 1, "cancelled", ""), nil
			},
		},
		"settled action": {
			inspect: func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
				return mergeInspect("exec-1", "action-1", 1, "succeeded", "pass"), nil
			},
		},
		"stale action version": {
			mutate: func(item *api.InboxItem) { item.Version = 2 },
			inspect: func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
				return mergeInspect("exec-1", "action-1", 1, "running", ""), nil
			},
			wantErr: true,
		},
		"moved execution": {
			inspect: func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
				return mergeInspect("exec-other", "action-1", 1, "running", ""), nil
			},
		},
		"foreign action": {
			inspect: func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
				return mergeInspect("exec-1", "action-other", 1, "running", ""), nil
			},
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			item := validMergeInboxItem()
			if testCase.mutate != nil {
				testCase.mutate(&item)
			}
			fixture := newMergeTestFixture(t, singleMergeItem(item), testCase.inspect)
			err := fixture.adapter.RunOnce(context.Background())
			if testCase.wantErr && !errors.Is(err, servicekit.ErrStaleVersion) {
				t.Fatalf("RunOnce error = %v; want ErrStaleVersion for the stale request", err)
			}
			if !testCase.wantErr && err != nil {
				t.Fatalf("RunOnce error = %v; want a clean skip", err)
			}
			if fixture.effects.executeCount() != 0 {
				t.Fatalf("execute calls = %d; the request must cause zero effects", fixture.effects.executeCount())
			}
			if fixture.handler.resolveCount() != 0 {
				t.Fatalf("resolve submissions = %d; the request must not be answered", fixture.handler.resolveCount())
			}
			if creates := fixture.store.createCount(); creates != 0 {
				t.Fatalf("claim creations = %d; the request reached the merge store", creates)
			}
		})
	}
}

// TestMergeAdapterSettlesOnlyAfterResolution proves the durable assignment is
// still held when the outgoing resolve is in flight; it is released only after
// the answer committed.
func TestMergeAdapterSettlesOnlyAfterResolution(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)
	heldWhileResolving := false
	fixture.handler.resolveFunc = func(api.ExecutionRequestResolveRequest, api.Request, int) error {
		record, ok := fixture.store.record(t, testTenant, mergeTestKey())
		heldWhileResolving = ok && record.State == merge.EffectApplied && !record.Released
		return nil
	}
	if err := fixture.adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if !heldWhileResolving {
		t.Fatal("the assignment was released before the request resolution")
	}
	record, ok := fixture.store.record(t, testTenant, mergeTestKey())
	if !ok || !record.Released {
		t.Fatalf("record = %+v; want released after the resolution", record)
	}
}

// TestMergeAdapterLostResolveResponseConverges proves an answer whose response
// was lost settles from durable state: a restarted adapter with an empty inbox
// inspects the assignment's current action, sees the committed decision and
// settles without repeating the effect or the answer.
func TestMergeAdapterLostResolveResponseConverges(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)
	fixture.handler.resolveFunc = func(api.ExecutionRequestResolveRequest, api.Request, int) error {
		return errors.New("transport lost the committed resolve response")
	}
	if err := fixture.adapter.RunOnce(context.Background()); err == nil {
		t.Fatal("RunOnce reported success although the resolve response was lost")
	}
	if fixture.effects.executeCount() != 1 {
		t.Fatalf("execute calls = %d; want the single committed effect", fixture.effects.executeCount())
	}
	held, _ := fixture.store.record(t, testTenant, mergeTestKey())
	if held.Released {
		t.Fatal("the assignment was released without a confirmed resolution")
	}

	// The answer did commit server-side; the request leaves the inbox. A fresh
	// adapter process over the same durable store converges from the pending
	// assignment.
	settledInspect := func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
		return mergeInspect("exec-1", "action-1", 2, "succeeded", "pass"), nil
	}
	restartedHandler := &fakeHandler{log: &callLog{}}
	restartedHandler.inboxFunc = func(api.ThreadInboxRequest) (api.ThreadInboxResult, error) {
		return api.ThreadInboxResult{}, nil
	}
	restartedHandler.inspectFunc = settledInspect
	restarted := newMergeTestAdapter(t, restartedHandler, &fakeEventSource{}, fixture.clock, fixture.coordinator)
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("restarted RunOnce: %v", err)
	}
	if fixture.effects.executeCount() != 1 {
		t.Fatalf("execute calls after restart = %d; want no repeated effect", fixture.effects.executeCount())
	}
	if restartedHandler.resolveCount() != 0 {
		t.Fatalf("restarted resolve submissions = %d; the committed answer must not be replaced", restartedHandler.resolveCount())
	}
	released, _ := fixture.store.record(t, testTenant, mergeTestKey())
	if !released.Released || released.State != merge.EffectApplied {
		t.Fatalf("record after restart = %+v; want the settled assignment released", released)
	}
}

// TestMergeAdapterKeepsPendingAssignmentWhileRequestRuns proves reconciliation
// never settles an assignment whose current action is still running.
func TestMergeAdapterKeepsPendingAssignmentWhileRequestRuns(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)
	if err := fixture.adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	// Simulate a resolve whose response was lost before the request settled:
	// put the record back into the held state by clearing only the release.
	record, _ := fixture.store.record(t, testTenant, mergeTestKey())
	held := record
	held.Released = false
	if err := fixture.store.Transition(context.Background(), testTenant, record, held); err != nil {
		t.Fatalf("reinstate held record: %v", err)
	}

	runningHandler := &fakeHandler{log: &callLog{}}
	runningHandler.inboxFunc = func(api.ThreadInboxRequest) (api.ThreadInboxResult, error) {
		return api.ThreadInboxResult{}, nil
	}
	runningHandler.inspectFunc = func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
		return mergeInspect("exec-1", "action-1", 1, "running", ""), nil
	}
	restarted := newMergeTestAdapter(t, runningHandler, &fakeEventSource{}, fixture.clock, fixture.coordinator)
	if err := restarted.RunOnce(context.Background()); err != nil {
		t.Fatalf("restarted RunOnce: %v", err)
	}
	stillHeld, _ := fixture.store.record(t, testTenant, mergeTestKey())
	if stillHeld.Released {
		t.Fatal("a running request's assignment was released")
	}
	if runningHandler.resolveCount() != 0 {
		t.Fatal("the restarted adapter answered a request from the inbox it never scanned")
	}
}

// TestMergeAdapterUncertainEffectIsNotAnswered proves an unknown outcome never
// becomes a service answer.
func TestMergeAdapterUncertainEffectIsNotAnswered(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)
	fixture.effects.executeFunc = func(operation merge.MergeOperation) (merge.MergeObservation, error) {
		return merge.MergeObservation{State: merge.EffectUncertain, Base: operation.Base}, errors.New("connection reset during the merge effect")
	}
	if err := fixture.adapter.RunOnce(context.Background()); !errors.Is(err, merge.ErrUncertain) {
		t.Fatalf("RunOnce error = %v; want ErrUncertain", err)
	}
	if fixture.handler.resolveCount() != 0 {
		t.Fatalf("resolve submissions = %d; an uncertain effect was answered", fixture.handler.resolveCount())
	}
	record, _ := fixture.store.record(t, testTenant, mergeTestKey())
	if record.Released {
		t.Fatal("an uncertain effect was released")
	}
}

// TestMergeAdapterFailSettlementUnblocksSubsequentMerge proves that a confirmed
// not_started refusal (conflict, base moved, or pre-receive rejection) resolves
// the request with decision "fail" + a sanitized diagnostic note and settles
// (repo, ref) immediately so the next queued merge in the same scan succeeds
// without waiting for request expiry.
func TestMergeAdapterFailSettlementUnblocksSubsequentMerge(t *testing.T) {
	cases := map[string]error{
		"rebase conflict": fmt.Errorf("%w: conflict in app.go (Authorization: Basic dXNlcjpwYXNz)", merge.ErrMergeConflict),
		"base moved":      fmt.Errorf("%w: refs/heads/work/merge-1 diverged from https://kodema:secret@git.example.test/shop/web", merge.ErrMergeBaseMoved),
		"pre-receive":     fmt.Errorf("%w: remote: kodema git: update rejected: overlapping paths kodsvc.svc1.leakedtoken", merge.ErrMergeRejected),
	}

	for name, refusal := range cases {
		t.Run(name, func(t *testing.T) {
			first := validMergeInboxItem()
			first.ExecutionID = "exec-1"
			first.ActionID = "action-1"
			second := validMergeInboxItem()
			second.ExecutionID = "exec-2"
			second.ActionID = "action-2"
			second.Subject = mergeSubject(mergeSubjectFields("shop/web", "refs/heads/work/merge-1", "base-1111111", "candidate-3333333"))

			fixture := newMergeTestFixture(t,
				func(api.ThreadInboxRequest) (api.ThreadInboxResult, error) {
					return api.ThreadInboxResult{Items: []api.InboxItem{first, second}}, nil
				},
				func(req api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
					if req.ExecutionID == second.ExecutionID {
						return mergeInspect(second.ExecutionID, second.ActionID, second.Version, "running", ""), nil
					}
					return mergeInspect(first.ExecutionID, first.ActionID, first.Version, "running", ""), nil
				},
			)
			fixture.effects.executeFunc = func(op merge.MergeOperation) (merge.MergeObservation, error) {
				if op.Candidate == "candidate-2222222" {
					return merge.MergeObservation{State: merge.EffectNotStarted}, refusal
				}
				return appliedObservation(op, "merged-candidate-3333333"), nil
			}

			if err := fixture.adapter.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			resolves := fixture.handler.resolvesSnapshot()
			if len(resolves) != 2 {
				t.Fatalf("resolve submissions = %d; want 2 (fail first, pass second)", len(resolves))
			}
			if resolves[0].input.ExecutionID != "exec-1" || resolves[0].input.Decision != servicekit.DecisionFail {
				t.Fatalf("first resolve = %+v; want exec-1 decision=fail", resolves[0].input)
			}
			if len(resolves[0].input.Outputs) != 0 {
				t.Fatalf("first resolve outputs = %v; want none on fail", resolves[0].input.Outputs)
			}
			if resolves[0].input.Note == "" {
				t.Fatal("first resolve missing diagnostic note")
			}
			for _, secret := range []string{"dXNlcjpwYXNz", "secret@", "kodsvc.svc1.leakedtoken"} {
				if strings.Contains(resolves[0].input.Note, secret) {
					t.Fatalf("fail note leaked secret %q: %q", secret, resolves[0].input.Note)
				}
			}
			if resolves[1].input.ExecutionID != "exec-2" || resolves[1].input.Decision != servicekit.DecisionPass {
				t.Fatalf("second resolve = %+v; want exec-2 decision=pass", resolves[1].input)
			}
			if resolves[1].input.Outputs[merge.MergeOutputResult] != "merged-candidate-3333333" {
				t.Fatalf("second resolve outputs = %v; want merged-candidate-3333333", resolves[1].input.Outputs)
			}
			record, ok := fixture.store.record(t, testTenant, mergeTestKey())
			if !ok || !record.Released || record.State != merge.EffectApplied || record.Request.Assignment.ExecutionID != "exec-2" {
				t.Fatalf("final record = %+v; want released applied exec-2", record)
			}
		})
	}
}

// TestMergeAdapterFailResolveTransientErrorDoesNotPrematurelySettleAndRetries
// proves that if resolving a confirmed not_started refusal as `fail` encounters
// a transient transport error, the assignment remains held (not prematurely
// settled), and a subsequent scan retries with the identical idempotency key
// and settles once the fail resolution succeeds.
func TestMergeAdapterFailResolveTransientErrorDoesNotPrematurelySettleAndRetries(t *testing.T) {
	fixture := newMergeTestFixture(t, singleMergeItem(validMergeInboxItem()), nil)
	fixture.effects.executeFunc = func(merge.MergeOperation) (merge.MergeObservation, error) {
		return merge.MergeObservation{State: merge.EffectNotStarted}, fmt.Errorf("%w: conflict in app.go", merge.ErrMergeConflict)
	}
	transientErr := errors.New("temporary 503 while resolving fail")
	fixture.handler.resolveFunc = func(api.ExecutionRequestResolveRequest, api.Request, int) error {
		return transientErr
	}

	if err := fixture.adapter.RunOnce(context.Background()); !errors.Is(err, transientErr) {
		t.Fatalf("first RunOnce error = %v; want %v", err, transientErr)
	}
	held, ok := fixture.store.record(t, testTenant, mergeTestKey())
	if !ok || held.Released || held.State != merge.EffectNotStarted {
		t.Fatalf("record after transient fail-resolve error = %+v; want unreleased not_started record", held)
	}

	// Next scan succeeds in resolving `fail` with the exact same idempotency key
	// and immediately releases the claim.
	fixture.handler.resolveFunc = nil
	if err := fixture.adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("second RunOnce: %v", err)
	}
	resolves := fixture.handler.resolvesSnapshot()
	if len(resolves) != 2 {
		t.Fatalf("resolve submissions = %d; want 2 (initial attempt + retry)", len(resolves))
	}
	if resolves[0].input.Decision != servicekit.DecisionFail || resolves[1].input.Decision != servicekit.DecisionFail {
		t.Fatalf("decisions = %q, %q; want fail, fail", resolves[0].input.Decision, resolves[1].input.Decision)
	}
	if resolves[0].request.IdempotencyKey != resolves[1].request.IdempotencyKey {
		t.Fatalf("retry idempotency key = %q; want stable %q", resolves[1].request.IdempotencyKey, resolves[0].request.IdempotencyKey)
	}
	released, ok := fixture.store.record(t, testTenant, mergeTestKey())
	if !ok || !released.Released || released.State != merge.EffectNotStarted {
		t.Fatalf("record after retry = %+v; want released not_started record", released)
	}
}

func TestMergeAdapterRefusesNonWriterExecution(t *testing.T) {
	item := validMergeInboxItem()
	falseVal := false
	fixture := newMergeTestFixture(t, singleMergeItem(item), func(api.ExecutionInspectRequest) (api.ExecutionInspectResult, error) {
		insp := mergeInspect(item.ExecutionID, item.ActionID, item.Version, "running", "")
		insp.WritesWorkRef = &falseVal
		return insp, nil
	})
	var mergeExecuted bool
	fixture.effects.executeFunc = func(merge.MergeOperation) (merge.MergeObservation, error) {
		mergeExecuted = true
		return merge.MergeObservation{State: merge.EffectApplied}, nil
	}

	if err := fixture.adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if mergeExecuted {
		t.Fatal("merge effects ran for an execution admitted with writes_work_ref=false")
	}
	resolves := fixture.handler.resolvesSnapshot()
	if len(resolves) != 1 || resolves[0].input.Decision != servicekit.DecisionFail {
		t.Fatalf("resolves = %+v; want single fail resolution", resolves)
	}
	if !strings.Contains(resolves[0].input.Note, "writes_work_ref=false") {
		t.Fatalf("fail note = %q; want writes_work_ref=false diagnostic", resolves[0].input.Note)
	}
}
