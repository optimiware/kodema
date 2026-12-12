package opsapp_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type racingRegistry struct {
	calls            atomic.Int32
	started, release chan struct{}
}

func (r *racingRegistry) Resolve(ctx context.Context, req pipeline.ResolveRequest) (pipeline.ResolvedImage, error) {
	switch r.calls.Add(1) {
	case 1:
		close(r.started)
		select {
		case <-ctx.Done():
		case <-r.release:
		}
	case 2:
		return imageResolver{}.Resolve(ctx, req)
	}
	return pipeline.ResolvedImage{}, fault.New(fault.DependencyUnavailable, "registry offline")
}

func TestConcurrentCreateAndStartRecoversWinnerOnPreparationFailure(t *testing.T) {
	registry := &racingRegistry{started: make(chan struct{}), release: make(chan struct{})}
	h := newHarnessWithRegistry(t, registry)
	p := applyNamedPipeline(t, h, "race", "actions:\n  - name: build\n    image: registry.example.com/tool:latest\n    commands: [build]\n")
	body := jsonBody(t, map[string]any{"title": "race", "pipeline_id": p})
	submit := func() (api.Result, error) {
		return invokeKey(t, h, testToken, "thread.create_and_start", "race", body, nil, map[string]string{"project": testProject})
	}
	done := make(chan error, 1)
	var first api.Result
	go func() { var err error; first, err = submit(); done <- err }()
	select {
	case <-registry.started:
	case err := <-done:
		t.Fatalf("expected registry preparation: %v", err)
	}
	winner, err := submit()
	close(registry.release)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || string(first.Body) != string(winner.Body) {
		t.Fatalf("preparation lost race: %v %s", err, first.Body)
	}
	if replay, err := submit(); err != nil || string(replay.Body) != string(winner.Body) || registry.calls.Load() != 2 {
		t.Fatalf("offline replay: %v %s calls=%d", err, replay.Body, registry.calls.Load())
	}
	scope := h.principals.principals[testToken].Scope
	if _, err := h.store.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{{Table: "memberships", ID: "membership-engineer", Delete: true, ExpectVersion: 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := submit(); err == nil {
		t.Fatal("revoked member recovered admission")
	} else if class, _ := fault.ClassOf(err); class != fault.Forbidden {
		t.Fatal(err)
	}
}

func TestParallelAdmissionCannotRedirectHandoff(t *testing.T) {
	h := newHarness(t)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	bob := identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1}
	h.principals.principals["bob-token"] = bob
	h.seedMembership(t, scope, "membership-bob", bob.ID, 1, tenancy.RoleEngineer)
	yaml := "settles_thread: false\n" + stageOneYAML
	writer := applyNamedPipeline(t, h, "implement", yaml)
	reader := applyNamedPipeline(t, h, "inspect", "writes_work_ref: false\n"+stageOneYAML)
	raw, err := h.invoke(t, testToken, "thread.create_and_start", jsonBody(t, map[string]any{
		"title": "Implement", "pipeline_id": writer, "inputs": map[string]string{"repository": "shop/web"}, "completes_thread": true,
	}), map[string]string{"project": testProject})
	if err != nil {
		t.Fatal(err)
	}
	var first api.ThreadCreateAndStartResult
	decodeResult(t, raw, &first)
	params := map[string]string{"thread": first.ThreadID}
	if _, err := h.invokeVersion(t, "bob-token", "thread.select_pipeline", jsonBody(t, map[string]any{"pipeline_id": reader}), first.LifecycleVersion, params); err == nil {
		t.Fatal("active selection was replaced")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatal(err)
	}
	raw, err = h.invokeVersion(t, "bob-token", "thread.start", jsonBody(t, map[string]any{
		"pipeline_id": reader, "inputs": map[string]string{"repository": "shop/docs"},
	}), first.LifecycleVersion, params)
	if err != nil {
		t.Fatal(err)
	}
	var parallel api.ThreadStartResult
	decodeResult(t, raw, &parallel)
	read := func() thread.Thread {
		cur, err := h.tasks.Get(t.Context(), scope, id.ThreadID(first.ThreadID))
		if err != nil {
			t.Fatal(err)
		}
		return cur
	}
	if cur := read(); string(cur.SelectedPipeline) != writer || cur.Initiator == bob.ID || cur.Inputs["repository"] != "shop/web" || string(cur.CurrentExecution) != first.ExecutionID || len(cur.ExecutionHistory) != 2 {
		t.Fatalf("mixed ownership: %+v", cur)
	}
	raw, err = h.invokeVersion(t, testToken, "thread.ask", `{"question":"Branch?","assignment":"role/engineer"}`, parallel.LifecycleVersion, params)
	if err != nil {
		t.Fatal(err)
	}
	var ask api.ThreadAskResult
	decodeResult(t, raw, &ask)
	reply := func() (api.Result, error) {
		return invokeKey(t, h, "bob-token", "thread.reply", "answer", jsonBody(t, map[string]any{
			"question_id": ask.QuestionID, "expected_question_version": ask.QuestionVersion, "answer": "main",
		}), &ask.LifecycleVersion, params)
	}
	apply := func(key, doc string) {
		_, err := invokeKey(t, h, testToken, "pipeline.apply", key, jsonBody(t, map[string]any{"name": "implement", "yaml": []byte(doc)}), nil, map[string]string{"project": testProject, "pipeline": "implement"})
		if err != nil {
			t.Fatal(err)
		}
	}
	apply("replace", stageTwoReviewYAML)
	if _, err := reply(); err == nil {
		t.Fatal("admitted changed pipeline")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatal(err)
	}
	if cur := read(); cur.Question == nil || cur.State != thread.StateWaiting || len(cur.ExecutionHistory) != 2 {
		t.Fatal("answer committed on conflict")
	}
	apply("restore", yaml)
	raw, err = reply()
	if err != nil {
		t.Fatal(err)
	}
	var answered api.ThreadReplyResult
	decodeResult(t, raw, &answered)
	_, admitted, err := h.execs.LoadWithAdmitted(t.Context(), scope, id.ExecutionID(answered.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	if string(admitted.PipelineID) != writer || admitted.StartedBy == bob.ID || !admitted.Snapshot.CompletesThreadOnSuccess() || !admitted.Snapshot.WritesWorkRefEnabled() || admitted.Snapshot.Inputs["repository"] != "shop/web" {
		t.Fatalf("wrong continuation: %+v", admitted)
	}
	apply("edit-again", stageTwoReviewYAML)
	replayed, err := reply()
	if err != nil || string(replayed.Body) != string(raw.Body) || len(read().ExecutionHistory) != 3 {
		t.Fatalf("lost reply response replay: %s, %v", replayed.Body, err)
	}
}

func TestThreadStartReplayUsesOriginalCallerSelection(t *testing.T) {
	h := newHarness(t)
	p := applyNamedPipeline(t, h, "stage", stageOneYAML)
	raw, err := h.invoke(t, testToken, "thread.create", `{"title":"work"}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatal(err)
	}
	var created api.ThreadCreateResult
	decodeResult(t, raw, &created)
	body := map[string]any{"pipeline_id": p, "inputs": map[string]string{"repository": "web"}}
	start, err := invokeKey(t, h, testToken, "thread.start", "lost", jsonBody(t, body), &created.LifecycleVersion, map[string]string{"thread": created.ThreadID})
	if err != nil {
		t.Fatal(err)
	}
	_, err = invokeKey(t, h, testToken, "pipeline.apply", "change", jsonBody(t, map[string]any{"name": "stage", "yaml": []byte(stageTwoReviewYAML)}), nil, map[string]string{"project": testProject, "pipeline": "stage"})
	if err != nil {
		t.Fatal(err)
	}
	body["thread_id"] = created.ThreadID
	retry := func() (api.Result, error) {
		return invokeKey(t, h, testToken, "thread.start", "lost", jsonBody(t, body), &created.LifecycleVersion, nil)
	}
	replay, err := retry()
	if err != nil || string(start.Body) != string(replay.Body) {
		t.Fatalf("retry: %s, %v", replay.Body, err)
	}
	body["inputs"] = map[string]string{"repository": "docs"}
	if _, err := retry(); err == nil {
		t.Fatal("changed request replayed")
	} else if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
		t.Fatal(err)
	}
}
