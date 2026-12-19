package opsapp_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/storetest"
	storeexecution "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/mcp"
	"github.com/optimiware/kodema/internal/transport/ops"
)

func invokeMCP(t *testing.T, h *harness, token string, in api.Invocation) (api.Result, error) {
	t.Helper()
	edge, err := mcp.NewEdge(mcp.Config{Router: h.router, Principals: h.principals, ServerInfo: api.MCPImplementation{Name: "kodema", Version: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	body := jsonBody(t, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{"name": in.Operation, "arguments": in.Request}})
	response := edge.Handle(t.Context(), token, []byte(body))
	var envelope api.MCPResponse
	if err := json.Unmarshal(response, &envelope); err != nil || envelope.Error != nil {
		t.Fatalf("MCP %s: %s (%v)", in.Operation, response, err)
	}
	if failure, ok, err := api.DecodeMCPToolError(envelope.Result); err != nil {
		t.Fatal(err)
	} else if ok {
		return api.Result{}, &failure
	}
	return api.DecodeMCPResult(envelope.Result)
}

func runInvocation(t *testing.T, op, key string, version uint64, input any) api.Invocation {
	t.Helper()
	req := api.Request{Input: []byte(jsonBody(t, input)), IdempotencyKey: key}
	if version != 0 {
		req.ExpectedVersion = &version
	}
	return api.Invocation{Operation: op, Request: req}
}

func seedBuild(t *testing.T, h *harness) string {
	t.Helper()
	if _, err := h.invoke(t, "token-admin", "project.create", `{"project_id":"project-a","name":"Cart"}`, nil); err != nil {
		t.Fatal(err)
	}
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	setupGitRepoAndReport(t, h, scope, testToken, "git", "git-token", "git-cart", "shop/cart", "main")
	for name, role := range map[string]tenancy.Role{"bob": tenancy.RoleEngineer, "ruth": tenancy.RoleReviewer, "operator": tenancy.RoleOperator} {
		h.principals.principals[name] = identity.Principal{ID: id.PrincipalID(name), Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{role}, Enabled: true, Version: 1}.WithVerifiedExpiry(fixedNow.Add(time.Hour))
		h.seedMembership(t, scope, "member-"+name, id.PrincipalID(name), 1, role)
	}
	container := applyCodingFixture(t, h, "container")
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, jsonBody(t, api.CodingDefaultsSetRequest{CodingDefaults: api.CodingDefaults{
		DefaultCodingPipelineID: container, DefaultRepositoryResourceID: "git-cart",
	}}), 1, map[string]string{"project": testProject}); err != nil {
		t.Fatal(err)
	}
	return container
}

func TestFirstBindingConflictsAcrossRESTAndMCP(t *testing.T) {
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40), Tip: strings.Repeat("1", 40)}
	h := newHarnessWithWorkspace(t, imageResolver{}, &thread.CodingAdmission{Workspace: ws})
	seedBuild(t, h)
	client, closeClient := newRESTClient(t, h.router, testToken)
	defer closeClient()
	created, err := client.Invoke(t.Context(), runInvocation(t, "thread.create", "empty", 0,
		map[string]any{"project_id": testProject, "title": "Cart"}))
	if err != nil {
		t.Fatal(err)
	}
	var plain api.ThreadCreateResult
	decodeResult(t, created, &plain)
	cmd := func(version uint64, options map[string]any) api.Invocation {
		options["thread_id"], options["intent"], options["instruction"] = plain.ThreadID, "build", "Start"
		return runInvocation(t, "thread.start", "first", version, options)
	}
	for _, tc := range []struct {
		version uint64
		fields  map[string]any
		reason  string
	}{
		{2, map[string]any{}, "lifecycle_changed"},
		{1, map[string]any{"expected_work_revision": 1}, "stale_candidate"},
		{1, map[string]any{"expected_work_commit": ws.Tip}, "stale_candidate"},
		{1, map[string]any{"expected_work_commit": "", "expected_work_revision": 0}, "work_ref_mismatch"},
	} {
		in := cmd(tc.version, tc.fields)
		_, restErr := client.Invoke(t.Context(), in)
		_, mcpErr := invokeMCP(t, h, testToken, in)
		for _, err := range []error{restErr, mcpErr} {
			e, ok := errors.AsType[*api.Error](err)
			if !ok || e.Validate() != nil || e.Details == nil || e.Details.Reason != tc.reason {
				t.Fatalf("expected %s: %v", tc.reason, err)
			}
			if tc.reason == "work_ref_mismatch" && (e.Code != api.CodeRevisionDrift ||
				e.Details.WorkRef != "refs/heads/work/"+plain.ThreadID || *e.Details.RecordedWorkCommit != "" ||
				*e.Details.ObservedWorkCommit != ws.Tip || *e.Details.WorkRevision != 0) {
				t.Fatalf("wrong first lease: %+v", e.Details)
			}
		}
	}
	if len(ws.Requests) != 2 || h.executionRowCount(t) != 0 {
		t.Fatal("guard refusal reached Git or admitted a writer")
	}
	ws.Tip = ""
	if _, err := invokeMCP(t, h, testToken, cmd(1, map[string]any{})); err != nil || h.executionRowCount(t) != 1 {
		t.Fatalf("refusal consumed command: %v", err)
	}
}

type countedCodingReader struct {
	selection.Reader
	definitions, projects int
}

func (c *countedCodingReader) ReadCodingDefinition(ctx context.Context, scope tenancy.Scope, k pipeline.PipelineID) (pipeline.Definition, error) {
	c.definitions++
	return c.Reader.ReadCodingDefinition(ctx, scope, k)
}
func (c *countedCodingReader) ReadProject(ctx context.Context, scope tenancy.Scope) (tenancy.Project, error) {
	c.projects++
	return c.Reader.ReadProject(ctx, scope)
}

type changingStarter struct {
	selection.Reader
	before func(authorize.Principal)
}

func (r changingStarter) CodingAuthority(ctx context.Context, actor authorize.Principal, reads []authorize.AuthorityRead) ([]store.Lock, error) {
	r.before(actor)
	return r.Reader.CodingAuthority(ctx, actor, reads)
}

func TestBuildCannotMixScriptAndSelectionGrants(t *testing.T) {
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	cfg := &thread.CodingAdmission{Workspace: ws}
	h := newHarnessWithWorkspace(t, imageResolver{}, cfg)
	seedBuild(t, h)
	bob := h.principals.principals["bob"]
	setRoles := func(version uint64, roles string) {
		t.Helper()
		_, err := h.store.Execute(t.Context(), bob.Scope, store.Unit{Writes: []store.Write{{
			Table: "memberships", ID: "member-bob", ExpectVersion: version, Values: map[string]any{"roles": []byte(roles)},
		}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	// The current scoped read sees an additional grant. It disappears
	// before selection, while the ordinary start grant remains valid.
	setRoles(1, `["engineer","reviewer"]`)
	checked := false
	cfg.Reader = changingStarter{Reader: h.adapter, before: func(actor authorize.Principal) {
		if !slices.Contains(actor.Roles, tenancy.RoleReviewer) || actor.VerifiedExpiry() != bob.VerifiedExpiry() {
			t.Fatal("selection failed to combine scoped roles with original authentication")
		}
		checked = true
		setRoles(2, `["engineer"]`)
	}}
	cmd := runInvocation(t, "thread.create_and_start", "grants", 0, map[string]any{
		"project_id": testProject, "title": "Cart", "intent": "build", "instruction": "Repair.",
	})
	_, err := invokeMCP(t, h, "bob", cmd)
	if refusal, ok := errors.AsType[*api.Error](err); !ok || refusal.Code != api.CodeForbidden ||
		!checked || len(ws.Requests) != 0 || h.executionRowCount(t) != 0 {
		t.Fatalf("combined grants across observations: %v", err)
	}
	cfg.Reader = h.adapter
	if _, err := invokeMCP(t, h, "bob", cmd); err != nil || h.executionRowCount(t) != 1 {
		t.Fatalf("retry with coherent grants: %v", err)
	}
}

func TestBuildRESTAndMCPAttributionHandoffAndReceipt(t *testing.T) {
	ctx := t.Context()
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	config := &thread.CodingAdmission{Workspace: ws}
	h := newHarnessWithWorkspace(t, imageResolver{}, config)
	a := seedBuild(t, h)
	count := &countedCodingReader{Reader: h.adapter}
	config.Reader = count
	alice, closeAlice := newRESTClient(t, h.router, testToken)
	defer closeAlice()
	bob, closeBob := newRESTClient(t, h.router, "bob")
	defer closeBob()
	ruth, closeRuth := newRESTClient(t, h.router, "ruth")
	defer closeRuth()
	create := runInvocation(t, "thread.create_and_start", "first", 0, map[string]any{"project_id": testProject, "title": "Cart", "description": "old fallback",
		"intent": "build", "instruction": "Alice only", "inputs": map[string]string{"suite": "alice"}, "expected_work_commit": "", "expected_work_revision": 0})
	raw, err := alice.Invoke(ctx, create)
	if err != nil {
		t.Fatal(err)
	}
	var first api.ThreadCreateAndStartResult
	decodeResult(t, raw, &first)
	if replay, err := invokeMCP(t, h, testToken, create); err != nil || string(replay.Body) != string(raw.Body) || len(ws.Requests) != 1 {
		t.Fatalf("create replay: %v %s", err, replay.Body)
	}
	start := func() map[string]any {
		return map[string]any{"thread_id": first.ThreadID, "intent": "build", "instruction": "  修正 ✓\r\n"}
	}
	submit := func(input map[string]any) api.Invocation {
		return runInvocation(t, "thread.start", "bob-start", 2, input)
	}
	if _, err = bob.Invoke(ctx, submit(start())); err == nil || len(ws.Requests) != 1 {
		t.Fatalf("implicit writer replacement: %v", err)
	}
	completeSingleContainerExecution(t, h, scope, id.ExecutionID(first.ExecutionID), 1)
	b0 := ws.Target
	ws.Target = strings.Repeat("b", 40)
	comment := runInvocation(t, "thread.comment", "discuss", 1, map[string]any{"thread_id": first.ThreadID, "body": "@agent use a different pipeline"})
	if _, err := bob.Invoke(ctx, comment); err != nil {
		t.Fatal(err)
	}
	started, err := invokeMCP(t, h, "bob", submit(start()))
	if err != nil {
		t.Fatal(err)
	}
	var second api.ThreadStartResult
	decodeResult(t, started, &second)
	if len(ws.Requests) != 2 || ws.Requests[1].Actor.VerifiedExpiry().IsZero() || count.definitions != 3 || count.projects != 3 {
		t.Fatalf("expected one selection per fresh Build: %d observations, %+v", len(ws.Requests), count)
	}
	if _, err := ruth.Invoke(ctx, runInvocation(t, "thread.reply", "invent", 3, map[string]any{
		"thread_id": first.ThreadID, "question_id": "missing", "expected_question_version": 1, "answer": "start now",
	})); err == nil || len(ws.Requests) != 2 {
		t.Fatalf("reply without assignment reached live observation: %v", err)
	}
	inspect, err := bob.Invoke(ctx, runInvocation(t, "execution.inspect", "", 0, map[string]any{"execution_id": second.ExecutionID}))
	if err != nil {
		t.Fatal(err)
	}
	var info api.ExecutionInspectResult
	decodeResult(t, inspect, &info)
	if info.StartedBy != "bob" || info.WorkOrder.Instruction != start()["instruction"] || info.Inputs["suite"] != "unit" || info.InputBindings["task"] != "thread.instruction" ||
		info.WorkOrder.CheckoutCommit != b0 || info.WorkOrder.ExpectedBase != ws.Target || info.Inputs["checkout"] != b0 || info.Inputs["target_tip"] != ws.Target {
		t.Fatalf("wrong inspect: %+v", info)
	}
	get := func() thread.Thread {
		current, err := h.tasks.Get(ctx, scope, id.ThreadID(first.ThreadID))
		if err != nil {
			t.Fatal(err)
		}
		return current
	}
	if cur := get(); cur.Initiator != "bob" || string(cur.SelectedPipeline) != a || len(cur.ExecutionHistory) != 2 || len(cur.Inputs) != 1 {
		t.Fatalf("mixed selection %+v", cur)
	}
	read, err := bob.Invoke(ctx, runInvocation(t, "thread.read", "", 0, api.ThreadReadRequest{ThreadID: first.ThreadID}))
	if err != nil {
		t.Fatal(err)
	}
	var projected api.ThreadReadResult
	decodeResult(t, read, &projected)
	if projected.Initiator != "bob" || projected.Pin() == nil || !projected.WorkRefUnborn || projected.CheckoutCommit != info.WorkOrder.CheckoutCommit {
		t.Fatalf("thread and inspection disagree: %+v", projected)
	}
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsClear, `{}`, 2, map[string]string{"project": testProject}); err != nil {
		t.Fatal(err)
	}
	ws.Offline = true
	if replay, err := bob.Invoke(ctx, submit(start())); err != nil || string(replay.Body) != string(started.Body) {
		t.Fatalf("lost response %v %s", err, replay.Body)
	}
	for k, v := range map[string]any{"expected_work_commit": "", "expected_work_revision": 0, "references": []string{}, "inputs": map[string]string{}, "completes_thread": false, "pipeline_id": a, "instruction": "修正 ✓\n"} {
		changed := start()
		changed[k] = v
		_, err := invokeMCP(t, h, "bob", submit(changed))
		var refusal *api.Error
		if !errors.As(err, &refusal) || refusal.Code != api.CodeChangedIdempotencyContent {
			t.Fatalf("%s disappeared from receipt: %v", k, err)
		}
	}
	if len(ws.Requests) != 2 || count.definitions != 3 || count.projects != 3 {
		t.Fatal("replay touched mutable dependencies")
	}
	ws.Offline = false
	refs := []string{"kv://sha256:" + strings.Repeat("b", 64), "commit:abc"}
	ask := func(refs []string) api.Invocation {
		return runInvocation(t, "thread.ask", "question", 3, map[string]any{
			"thread_id": first.ThreadID, "assignment": "role/reviewer", "question": "Which API?", "references": refs})
	}
	for _, bad := range []string{"file:///work", "session:local", "worktree:/tmp", "/tmp/local", "kv:invalid", "Bearer secret", "kodsvc.x", "x\x00", strings.Repeat("x", 513)} {
		if _, err := bob.Invoke(ctx, ask([]string{bad})); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	if len(ws.Requests) != 2 {
		t.Fatal("invalid handoff reached observation")
	}
	ws.Pending = true
	if _, err := bob.Invoke(ctx, ask(refs)); err == nil {
		t.Fatal("interrupted an unresolved receive")
	}
	ws.Pending = false
	ws.Tip = strings.Repeat("c", 40)
	_, err = invokeMCP(t, h, "bob", ask(refs))
	var refusal *api.Error
	if !errors.As(err, &refusal) || refusal.Code != api.CodeRevisionDrift || refusal.Details == nil || refusal.Details.Reason != "work_ref_mismatch" {
		t.Fatalf("drift: %v", err)
	}
	if _, err := bob.Invoke(ctx, ask(refs)); !errors.As(err, &refusal) || refusal.Code != api.CodeRevisionDrift || refusal.Details == nil ||
		refusal.Details.ObservedWorkCommit == nil || *refusal.Details.ObservedWorkCommit != ws.Tip {
		t.Fatalf("REST lost drift details: %v", err)
	}
	if cur := get(); cur.Question != nil || string(cur.WriterExecutionID) != second.ExecutionID || cur.LifecycleVersion != 3 {
		t.Fatalf("refused ask cancelled work: %+v", cur)
	}
	ws.Tip = ""
	question, err := bob.Invoke(ctx, ask(refs))
	if err != nil {
		t.Fatal(err)
	}
	var asked api.ThreadAskResult
	decodeResult(t, question, &asked)
	reply := runInvocation(t, "thread.reply", "reply", 4, map[string]any{"thread_id": first.ThreadID, "question_id": asked.QuestionID, "expected_question_version": 1, "answer": "Use the public API.\n"})
	membership := func(v uint64, role string) {
		_, err := h.store.Execute(ctx, scope, store.Unit{Writes: []store.Write{{Table: "memberships", ID: "member-bob", ExpectVersion: v, Values: map[string]any{"roles": []byte(`["` + role + `"]`)}}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	membership(1, "operator")
	if _, err := bob.Invoke(ctx, submit(start())); err == nil {
		t.Fatal("demoted starter recovered an unconditional Build receipt")
	}
	if _, err := ruth.Invoke(ctx, reply); err == nil || get().Question == nil {
		t.Fatal("reply gained Bob's former grant")
	}
	membership(2, "engineer")
	// The assigned reviewer has no independent Git observation. An
	// unpublished push is visible only to the authorized starter.
	ws.Tip = strings.Repeat("e", 40)
	callsBefore := len(ws.Requests)
	_, restErr := ruth.Invoke(ctx, reply)
	_, mcpErr := invokeMCP(t, h, "ruth", reply)
	for _, err := range []error{restErr, mcpErr} {
		e, ok := errors.AsType[*api.Error](err)
		if !ok || e.Code != api.CodeForbidden || e.Details != nil || e.Message != "continuation denied" {
			t.Fatalf("reply disclosed initiator observation: %v", err)
		}
	}
	if cur := get(); cur.State != thread.StateWaiting || cur.Question == nil || cur.LifecycleVersion != 4 ||
		h.executionRowCount(t) != 2 || len(ws.Requests) != callsBefore+2 {
		t.Fatal("refused reply changed the handoff or resolved Git twice")
	}
	ws.Tip = ""
	ws.Target = strings.Repeat("d", 40)
	answered, err := invokeMCP(t, h, "ruth", reply)
	if err != nil {
		t.Fatal(err)
	}
	var res api.ThreadReplyResult
	decodeResult(t, answered, &res)
	_, admitted, err := h.execs.LoadWithAdmitted(ctx, scope, id.ExecutionID(res.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	order := admitted.Snapshot.WorkOrder
	if admitted.StartedBy != "bob" || order.Instruction != info.WorkOrder.Instruction || order.HandoffAnswer != "Use the public API.\n" ||
		order.ExpectedBase != ws.Target || order.BaseCommit == ws.Target || !slices.Equal(order.References, []string{"kv:sha256:" + strings.Repeat("b", 64), "commit:abc"}) {
		t.Fatalf("reply: %+v", admitted)
	}
	ws.Offline = true
	calls := len(ws.Requests)
	if replay, err := ruth.Invoke(ctx, reply); err != nil || string(replay.Body) != string(answered.Body) || len(ws.Requests) != calls || count.projects != 3 {
		t.Fatalf("reply replay: %s %v", replay.Body, err)
	}
}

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

func TestNoncodingInstructionHandoffUsesLegacyPipelineOnly(t *testing.T) {
	h := newHarness(t)
	p := applyNamedPipeline(t, h, "legacy", stageOneYAML)
	original := " Exact UTF-8 修正.\n"
	ref := "kv:sha256:" + strings.Repeat("d", 64)
	in := map[string]any{"project_id": testProject, "title": "Legacy", "pipeline_id": p,
		"inputs": map[string]string{"repository": "shop/cart"}, "instruction": original,
		"references": []string{"kv://" + strings.TrimPrefix(ref, "kv:")}}
	created, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.create_and_start", "legacy", 0, in))
	if err != nil {
		t.Fatal(err)
	}
	var first api.ThreadCreateAndStartResult
	decodeResult(t, created, &first)
	in["references"] = []string{ref}
	if _, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.create_and_start", "legacy", 0, in)); err == nil {
		t.Fatal("receipt was fingerprinted after normalization")
	}
	params := map[string]string{"thread": first.ThreadID}
	q, err := h.invokeVersion(t, testToken, "thread.ask", `{"assignment":"role/engineer","question":"Advice?","references":["git:abc"]}`, 2, params)
	if err != nil {
		t.Fatal(err)
	}
	var question api.ThreadAskResult
	decodeResult(t, q, &question)
	raw, err := h.invokeVersion(t, testToken, "thread.reply", jsonBody(t, map[string]any{"question_id": question.QuestionID,
		"expected_question_version": question.QuestionVersion, "answer": "Okay."}), 3, params)
	if err != nil {
		t.Fatal(err)
	}
	var reply api.ThreadReplyResult
	decodeResult(t, raw, &reply)
	_, run, err := h.execs.LoadWithAdmitted(t.Context(), tenancy.Scope{TenantID: testTenant, ProjectID: testProject}, id.ExecutionID(reply.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	order := run.Snapshot.WorkOrder
	if order.Pin() != nil || order.Instruction != original || order.HandoffAnswer != "Okay." || !slices.Equal(order.References, []string{ref, "git:abc"}) ||
		len(run.Snapshot.Inputs) != 1 || run.Snapshot.Inputs["repository"] != "shop/cart" {
		t.Fatalf("wrong legacy continuation: %+v", run)
	}
}

type holdThreadCommit struct {
	store.Executor
	entered       atomic.Bool
	ready, resume chan struct{}
}

func (s *holdThreadCommit) Execute(ctx context.Context, scope tenancy.Scope, u store.Unit) (store.UnitResult, error) {
	if u.Receipt != nil && u.Receipt.Key.Operation == "thread.create_and_start" && s.entered.CompareAndSwap(false, true) {
		close(s.ready)
		select {
		case <-s.resume:
		case <-ctx.Done():
			return store.UnitResult{}, ctx.Err()
		}
	}
	return s.Executor.Execute(ctx, scope, u)
}

func TestBuildTransactionWinnerRechecksVisibility(t *testing.T) {
	for _, change := range []string{"allowed", "revoked", "replaced-by-service"} {
		t.Run(change, func(t *testing.T) {
			revoke := change != "allowed"
			hold := &holdThreadCommit{ready: make(chan struct{}), resume: make(chan struct{})}
			ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
			h := newHarnessWithTaskStore(t, imageResolver{}, &thread.CodingAdmission{Workspace: ws}, func(inner store.Executor) store.Executor {
				hold.Executor = inner
				return hold
			})
			seedBuild(t, h)
			req := runInvocation(t, "thread.create_and_start", "race", 0, map[string]any{"project_id": testProject, "intent": "build", "title": "Cart", "instruction": "修正"})
			rest, closeREST := newRESTClient(t, h.router, "bob")
			defer closeREST()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type outcome struct {
				result api.Result
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := rest.Invoke(ctx, req)
				done <- outcome{result, err}
			}()
			select {
			case <-hold.ready:
			case early := <-done:
				t.Fatalf("REST never reached the store: %v", early.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			winner, err := invokeMCP(t, h, "bob", req)
			if err != nil {
				t.Fatal(err)
			}
			if revoke {
				if _, err := h.store.Execute(ctx, tenancy.Scope{TenantID: testTenant, ProjectID: testProject}, store.Unit{Writes: []store.Write{
					{Table: "memberships", ID: "member-bob", Delete: true, ExpectVersion: 1},
				}}); err != nil {
					t.Fatal(err)
				}
			}
			if change == "replaced-by-service" {
				if _, err := h.invokeKey(t, testToken, "service.create", `{"service_id":"bob","roles":["engineer"]}`, "replacement", map[string]string{"project": testProject}); err != nil {
					t.Fatal(err)
				}
			}
			close(hold.resume)
			loser := <-done
			if revoke {
				var denied *api.Error
				if !errors.As(loser.err, &denied) || denied.Code != api.CodeForbidden || len(loser.result.Body) != 0 {
					t.Fatalf("revoked caller recovered result %s %v", loser.result.Body, loser.err)
				}
			} else if loser.err != nil || string(loser.result.Body) != string(winner.Body) {
				t.Fatalf("lost commit race: %s %v", loser.result.Body, loser.err)
			}
			if h.executionRowCount(t) != 1 || !slices.Equal(ws.Outcomes, []observation.Outcome{observation.Committed, observation.Committed}) {
				t.Fatalf("receipt race repeated work or lost decision: %v", ws.Outcomes)
			}
		})
	}
}

func TestAdminWithOperatorGrantCanStartBuild(t *testing.T) {
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	h := newHarnessWithWorkspace(t, imageResolver{}, &thread.CodingAdmission{Workspace: ws})
	seedBuild(t, h)
	bob := h.principals.principals["bob"]
	bob.Roles = []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleOperator}
	h.principals.principals["bob"] = bob
	if _, err := h.store.Execute(t.Context(), bob.Scope, store.Unit{Writes: []store.Write{{
		Table: "memberships", ID: "member-bob", ExpectVersion: 1, Values: map[string]any{"roles": []byte(`["admin","operator"]`)},
	}}}); err != nil {
		t.Fatal(err)
	}
	raw, err := h.invoke(t, "bob", "thread.create", `{"title":"Cart"}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatal(err)
	}
	var created api.ThreadCreateResult
	decodeResult(t, raw, &created)
	if _, err := h.invokeVersion(t, "bob", "thread.start", `{"intent":"build","instruction":"Fix."}`, created.LifecycleVersion, map[string]string{"thread": created.ThreadID}); err != nil {
		t.Fatal(err)
	}
}

func TestCodingRestartAndConditionalRetry(t *testing.T) {
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	cfg := &thread.CodingAdmission{Workspace: ws}
	h := newHarnessWithWorkspace(t, imageResolver{}, cfg)
	container := seedBuild(t, h)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	ref := "kv:sha256:" + strings.Repeat("e", 64)
	input := map[string]any{"project_id": testProject, "title": "Cart", "description": "fallback", "intent": "build", "references": []string{ref, ref}, "inputs": map[string]string{"suite": ""}}
	raw, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.create_and_start", "create", 0, input))
	if err != nil {
		t.Fatal(err)
	}
	var first api.ThreadCreateAndStartResult
	decodeResult(t, raw, &first)
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsClear, `{}`, 2, map[string]string{"project": testProject}); err != nil {
		t.Fatal(err)
	}
	params := map[string]string{"thread": first.ThreadID}
	version := first.LifecycleVersion
	restart := func(body string) (api.Result, error) {
		return invokeKey(t, h, "bob", "thread.restart", "restart", body, &version, params)
	}
	cfg.Workspace = nil
	if _, err := restart(`{}`); err == nil {
		t.Fatal("unwired restart bypassed the coding gate")
	}
	cfg.Workspace = ws
	for _, bad := range []string{`{"inputs":{}}`, `{"completes_thread":false}`, `{"pipeline_id":"` + container + `"}`, `{"expected_work_revision":1}`, `{"expected_work_commit":"` + strings.Repeat("a", 40) + `"}`} {
		if _, err := restart(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
	if len(ws.Requests) != 1 {
		t.Fatal("bad selection or stale caller reached observation")
	}
	ws.Tip = strings.Repeat("a", 40)
	if _, err := restart(`{}`); ops.PublicFault(err).Code != api.CodeRevisionDrift {
		t.Fatalf("drift: %v", err)
	}
	ws.Tip = ""
	body := `{"instruction":"Repair only.\n","reason":"supersede stale worker","expected_work_revision":0,"expected_work_commit":""}`
	raw, err = restart(body)
	if err != nil {
		t.Fatal(err)
	}
	var second api.ThreadRestartResult
	decodeResult(t, raw, &second)
	if second.SupersededExecution != first.ExecutionID || ws.Requests[len(ws.Requests)-1].First != nil {
		t.Fatal("restart did not use the interrupted writer")
	}
	_, admitted, err := h.execs.LoadWithAdmitted(t.Context(), scope, id.ExecutionID(second.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	order := admitted.Snapshot.WorkOrder
	if order.Instruction != "Repair only.\n" || admitted.StartedBy != "bob" || !slices.Equal(order.References, []string{ref, ref}) || order.Intent != "build" {
		t.Fatalf("replacement lost original selection: %+v", admitted)
	}
	if v, present := admitted.Snapshot.Inputs["suite"]; !present || v != "" {
		t.Fatal("lost ordinary empty input")
	}
	ws.Offline = true
	if replay, err := restart(body); err != nil || string(replay.Body) != string(raw.Body) {
		t.Fatalf("restart replay %s %v", replay.Body, err)
	}
	if _, err := restart(strings.Replace(body, "supersede", "replace", 1)); ops.PublicFault(err).Code != api.CodeChangedIdempotencyContent {
		t.Fatalf("changed reason: %v", err)
	}
	ws.Offline = false
	eng := storeexecution.NewEngine(h.store.Controller())
	waiting, err := eng.Load(t.Context(), id.ExecutionID(second.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	_, activation, err := flow.Reduce(waiting, flow.ActivateFact{ExecutionID: waiting.ID, ActionID: waiting.Actions[0].ID, At: fixedNow})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = eng.Commit(t.Context(), *activation); ops.PublicFault(err).Code != api.CodeVersionConflict {
		t.Fatalf("early dispatch: %v", err)
	}
	cancelled, err := eng.Load(t.Context(), id.ExecutionID(first.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Commit(t.Context(), flow.Commit{ExecutionID: cancelled.ID, ExpectedExecutionVersion: cancelled.Version,
		NextExecutionState: engine.ExecutionCancelled, Output: flow.OutputChange{Action: flow.OutputNone},
		CleanupUpdate: &flow.CleanupUpdate{State: engine.CleanupComplete, WorkspaceID: cancelled.WorkspaceID, Attempts: 1}, At: fixedNow}); err != nil {
		t.Fatal(err)
	}
	completeSingleContainerExecution(t, h, scope, id.ExecutionID(second.ExecutionID), 1)
	version = second.LifecycleVersion
	retry := func(body string) (api.Result, error) {
		return invokeKey(t, h, "operator", "thread.start", "retry", body, &version, params)
	}
	for _, bad := range []string{`{"intent":"build"}`, `{"instruction":"take over"}`, `{"references":[]}`, `{"pipeline_id":"` + container + `"}`, `{"inputs":{}}`, `{"completes_thread":false}`} {
		if _, err := retry(bad); ops.PublicFault(err).Code != api.CodeForbidden {
			t.Fatalf("operator %s: %v", bad, err)
		}
	}
	cfg.Workspace = nil
	_, err = retry(`{}`)
	requireRolloutRefusal(t, err)
	cfg.Workspace = ws
	raw, err = retry(`{"expected_work_revision":0}`)
	if err != nil {
		t.Fatal(err)
	}
	var third api.ThreadStartResult
	decodeResult(t, raw, &third)
	_, retried, err := h.execs.LoadWithAdmitted(t.Context(), scope, id.ExecutionID(third.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	if retried.StartedBy != "operator" || retried.PipelineID != admitted.PipelineID || retried.Snapshot.YAMLSHA256 != admitted.Snapshot.YAMLSHA256 ||
		retried.Snapshot.WorkOrder.Instruction != order.Instruction || !slices.Equal(retried.Snapshot.WorkOrder.References, order.References) ||
		retried.Snapshot.CompletesThreadOnSuccess() || ws.Requests[len(ws.Requests)-1].First != nil {
		t.Fatalf("operator changed the failed selection: %+v", retried)
	}
	ws.Offline = true
	if replay, err := retry(`{"expected_work_revision":0}`); err != nil || string(replay.Body) != string(raw.Body) {
		t.Fatalf("conditional replay: %v", err)
	}
}

func TestInterruptedFallbackSurvivesEdit(t *testing.T) {
	ctx := t.Context()
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	h := newHarnessWithWorkspace(t, imageResolver{}, &thread.CodingAdmission{Workspace: ws})
	seedBuild(t, h)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	create := func(key string, input map[string]any) api.ThreadCreateAndStartResult {
		t.Helper()
		input["project_id"], input["title"] = testProject, "Original"
		raw, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.create_and_start", key, 0, input))
		if err != nil {
			t.Fatal(err)
		}
		var result api.ThreadCreateAndStartResult
		decodeResult(t, raw, &result)
		return result
	}
	edit := func(key, threadID string) {
		t.Helper()
		if _, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.edit", key, 1, map[string]any{
			"thread_id": threadID, "title": "Edited", "description": "This is a different task.",
		})); err != nil {
			t.Fatal(err)
		}
	}
	legacy := applyNamedPipeline(t, h, "legacy", stageOneYAML)
	empty := create("empty", map[string]any{"pipeline_id": legacy, "inputs": map[string]string{"repository": "shop/cart"}})
	completeSingleContainerExecution(t, h, scope, id.ExecutionID(empty.ExecutionID), 1)
	edit("empty", empty.ThreadID)
	raw, err := invokeMCP(t, h, "operator", runInvocation(t, "thread.start", "empty", empty.LifecycleVersion, map[string]any{"thread_id": empty.ThreadID}))
	if err != nil {
		t.Fatal(err)
	}
	var retry api.ThreadStartResult
	decodeResult(t, raw, &retry)
	_, retried, err := h.execs.LoadWithAdmitted(ctx, scope, id.ExecutionID(retry.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	if retried.StartedBy != "operator" || retried.StartedByKind != identity.KindHuman || retried.Snapshot.WorkOrder.Instruction != "" ||
		retried.Snapshot.ExplicitInstruction != "" || retried.Snapshot.Inputs["repository"] != "shop/cart" {
		t.Fatalf("operator received a new instruction: %+v", retried)
	}
	const brief = "Original brief.\n"
	build := create("fallback", map[string]any{"intent": "build", "description": brief, "inputs": map[string]string{"suite": "extended"}})
	edit("fallback", build.ThreadID)
	ws.Target = strings.Repeat("b", 40)
	raw, err = invokeMCP(t, h, "bob", runInvocation(t, "thread.restart", "fallback", build.LifecycleVersion, map[string]any{
		"thread_id": build.ThreadID, "reason": "Lost connection",
	}))
	if err != nil {
		t.Fatal(err)
	}
	var replacement api.ThreadRestartResult
	decodeResult(t, raw, &replacement)
	_, restarted, err := h.execs.LoadWithAdmitted(ctx, scope, id.ExecutionID(replacement.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	snap := restarted.Snapshot
	if restarted.StartedBy != "bob" || restarted.StartedByKind != identity.KindHuman || snap.WorkOrder.Instruction != brief ||
		snap.ExplicitInstruction != "" || snap.Inputs["task"] != brief || snap.Inputs["target_tip"] != ws.Target ||
		snap.OrdinaryInputs()["suite"] != "extended" || len(snap.OrdinaryInputs()) != 1 {
		t.Fatalf("restart changed fallback or resubmitted trusted inputs: %+v", restarted)
	}
	raw, err = invokeMCP(t, h, testToken, runInvocation(t, "thread.ask", "fallback", replacement.LifecycleVersion, map[string]any{
		"thread_id": build.ThreadID, "question": "Which API?", "assignment": "role/reviewer",
	}))
	if err != nil {
		t.Fatal(err)
	}
	var asked api.ThreadAskResult
	decodeResult(t, raw, &asked)
	const answer = "Use public API."
	raw, err = invokeMCP(t, h, "ruth", runInvocation(t, "thread.reply", "fallback", asked.LifecycleVersion, map[string]any{
		"thread_id": build.ThreadID, "question_id": asked.QuestionID, "expected_question_version": 1, "answer": answer,
	}))
	if err != nil {
		t.Fatal(err)
	}
	var result api.ThreadReplyResult
	decodeResult(t, raw, &result)
	_, continued, err := h.execs.LoadWithAdmitted(ctx, scope, id.ExecutionID(result.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	if continued.StartedBy != "bob" || continued.Snapshot.ExplicitInstruction != "" || continued.Snapshot.WorkOrder.HandoffAnswer != answer ||
		continued.Snapshot.WorkOrder.Instruction != answer || continued.Snapshot.Inputs["task"] != answer {
		t.Fatalf("restart promoted fallback to explicit text: %+v", continued)
	}
}

func TestServiceBuildHandoffPreservesFallbackAndRefusesChangedSelection(t *testing.T) {
	ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
	h := newHarnessWithWorkspace(t, imageResolver{}, &thread.CodingAdmission{Workspace: ws})
	seedBuild(t, h)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	project := map[string]string{"project": testProject}
	if _, err := h.invokeKey(t, testToken, "service.create", `{"service_id":"agent-a","roles":[],"capabilities":["agent"]}`, "agent", project); err != nil {
		t.Fatal(err)
	}
	agent := applyCodingFixture(t, h, "service")
	ref := "kv:sha256:" + strings.Repeat("1", 64)
	refs := slices.Repeat([]string{ref}, 15)
	created, err := invokeMCP(t, h, testToken, runInvocation(t, "thread.create_and_start", "agent", 0, map[string]any{
		"project_id": testProject, "title": "Cart", "description": "Default instruction.", "pipeline_id": agent,
		"intent": "build", "agent_service_id": "agent-a", "references": refs,
	}))
	if err != nil {
		t.Fatal(err)
	}
	var first api.ThreadCreateAndStartResult
	decodeResult(t, created, &first)
	params := map[string]string{"thread": first.ThreadID}
	ask := func(extra []string) (api.Result, error) {
		return invokeKeyVersion(t, h, "bob", "thread.ask", jsonBody(t, map[string]any{
			"question": "Which API?", "assignment": "role/reviewer", "references": extra,
		}), "ask", first.LifecycleVersion, params)
	}
	if _, err := ask([]string{ref, ref}); ops.PublicFault(err).Code != api.CodeInvalidInput || len(ws.Requests) != 1 {
		t.Fatalf("combined overflow interrupted writer: %v", err)
	}
	raw, err := ask([]string{ref})
	if err != nil {
		t.Fatal(err)
	}
	var question api.ThreadAskResult
	decodeResult(t, raw, &question)
	cur := func() thread.Thread {
		current, err := h.tasks.Get(t.Context(), scope, id.ThreadID(first.ThreadID))
		if err != nil {
			t.Fatal(err)
		}
		return current
	}
	if selection := cur().Question.Selection; selection.Instruction != "" || selection.AgentServiceID != "agent-a" || selection.Initiator != testEngineer {
		t.Fatalf("stored fallback as explicit or changed principal: %+v", selection)
	}
	answer := " Keep this line.\n"
	reply := func(text string) (api.Result, error) {
		return invokeKeyVersion(t, h, "ruth", "thread.reply", jsonBody(t, map[string]any{
			"question_id": question.QuestionID, "expected_question_version": 1, "answer": text,
		}), "reply", question.LifecycleVersion, params)
	}
	for _, bad := range []string{"nul\x00", strings.Repeat("é", api.ThreadMaxBodyBytes/2+1)} {
		if _, err := reply(bad); ops.PublicFault(err).Code != api.CodeInvalidInput {
			t.Fatalf("answer accepted: %v", err)
		}
	}
	def, err := h.adapter.ReadCodingDefinition(t.Context(), scope, pipeline.PipelineID(agent))
	if err != nil {
		t.Fatal(err)
	}
	replace := func(key string, yaml []byte) {
		if _, err := invokeKey(t, h, testToken, "pipeline.apply", key, jsonBody(t, map[string]any{"name": "service", "yaml": yaml}), nil,
			map[string]string{"project": testProject, "pipeline": "service"}); err != nil {
			t.Fatal(err)
		}
	}
	replace("change", append(slices.Clone(def.YAML), []byte("\n# changed\n")...))
	if _, err := reply(answer); ops.PublicFault(err).Code != api.CodeVersionConflict || cur().State != thread.StateWaiting {
		t.Fatalf("changed definition: %v", err)
	}
	replace("restore", def.YAML)
	if _, err := h.invokeVersion(t, testToken, "service.disable", `{}`, 1, map[string]string{"service": "agent-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := reply(answer); ops.PublicFault(err).Code != api.CodeForbidden || cur().State != thread.StateWaiting {
		t.Fatalf("disabled producer: %v", err)
	}
	if _, err := h.invokeVersion(t, testToken, "service.enable", `{}`, 2, map[string]string{"service": "agent-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{{
		Table: "threads", ID: first.ThreadID, Expect: map[string]any{"plan_revision": int64(0)}, Values: map[string]any{"plan_revision": int64(1), "plan_ref": ref},
	}}}); err != nil {
		t.Fatal(err)
	}
	answered, err := reply(answer)
	if err != nil {
		t.Fatal(err)
	}
	var receipt api.ThreadReplyResult
	decodeResult(t, answered, &receipt)
	_, next, err := h.execs.LoadWithAdmitted(t.Context(), scope, id.ExecutionID(receipt.ExecutionID))
	if err != nil {
		t.Fatal(err)
	}
	order := next.Snapshot.WorkOrder
	if order.Instruction != answer || next.Snapshot.ExplicitInstruction != "" || order.HandoffAnswer != answer || len(order.References) != 16 ||
		order.PlanRevision != 1 || order.PlanRef != ref || string(next.PipelineID) != agent || next.StartedBy != testEngineer {
		t.Fatalf("reply lost answer or changed producer: %+v", next)
	}
}
