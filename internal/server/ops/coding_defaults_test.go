package opsapp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	tenancyadmin "github.com/optimiware/kodema/internal/control/tenancy/admin"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/mcp"
	"github.com/optimiware/kodema/internal/transport/ops"
)

func defaultsHarness(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t)
	if _, err := h.invoke(t, "token-admin", "project.create", `{"project_id":"project-a","name":"Cart"}`, nil); err != nil {
		t.Fatal(err)
	}
	return h
}

func applyCodingFixture(t *testing.T, h *harness, name string) string {
	t.Helper()
	raw, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/" + name + ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	return applyNamedPipeline(t, h, name, string(raw))
}

func TestCodingDefaultsServiceProducer(t *testing.T) {
	h := defaultsHarness(t)
	ctx := t.Context()
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	project := map[string]string{"project": testProject}
	setupGitRepoAndReport(t, h, scope, testToken, "git", "git-token", "git-cart", "shop/cart", "main")
	for _, svc := range []string{"agent-a", "agent-b", "other-agent"} {
		credential, params := testToken, project
		if svc == "other-agent" {
			credential, params = "token-engineer-b", map[string]string{"project": "project-b"}
		}
		if _, err := h.invokeKey(t, credential, "service.create", jsonBody(t, map[string]any{
			"service_id": svc, "roles": []string{}, "capabilities": []string{"agent"},
		}), "create-"+svc, params); err != nil {
			t.Fatal(err)
		}
	}
	service := applyCodingFixture(t, h, "service")
	container := applyCodingFixture(t, h, "container")
	foreign := applyNamedPipeline(t, h, "foreign", `settles_thread: false
actions:
  - name: implement
    request: service/other-agent
    subject: {mode: implement}
    outputs: [candidate]
    publishes_revision: {commit: candidate}
`)
	actor := h.principals.principals[testToken]
	resolver := selection.Resolver{Reader: h.adapter}
	set := func(pipelineID, agent, key string, version uint64) (api.Result, error) {
		t.Helper()
		body := jsonBody(t, api.CodingDefaultsSetRequest{CodingDefaults: api.CodingDefaults{
			DefaultCodingPipelineID: pipelineID, DefaultAgentServiceID: agent, DefaultRepositoryResourceID: "git-cart",
		}})
		return invokeKeyVersion(t, h, testToken, api.OperationCodingDefaultsSet, body, key, version, project)
	}
	for _, bad := range []string{applyNamedPipeline(t, h, "legacy", stageOneYAML), applyCodingFixture(t, h, "delivery"), applyCodingFixture(t, h, "verify")} {
		if _, err := set(bad, "", "configure", 1); err == nil || ops.PublicFault(err).Code != api.CodeInvalidInput {
			t.Fatalf("ineligible default %s: %v", bad, err)
		}
	}
	if _, err := set(foreign, "", "configure", 1); ops.PublicFault(err).Code != api.CodeNotFound {
		t.Fatalf("foreign producer: %v", err)
	}
	if _, err := set(service, "agent-b", "configure", 1); ops.PublicFault(err).Code != api.CodeInvalidInput {
		t.Fatalf("mismatched assertion: %v", err)
	}
	configured, err := set(service, "agent-a", "configure", 1)
	if err != nil {
		t.Fatal(err)
	}
	override, err := resolver.Resolve(ctx, actor, scope, selection.Request{PipelineID: container, Inputs: map[id.InputKey]string{"suite": "integration"}})
	if err != nil || override.Policy.ProducerServiceID != "" || override.Inputs["suite"] != "integration" {
		t.Fatalf("one-shot container: %+v, %v", override, err)
	}
	selected, err := resolver.Resolve(ctx, actor, scope, selection.Request{})
	if err != nil || string(selected.Definition.ID) != service || selected.Policy.ProducerServiceID != "agent-a" ||
		selected.AgentVersion != 1 || selected.TargetRef != "refs/heads/main" || len(selected.Inputs) != 0 {
		t.Fatalf("ordinary service selection: %+v, %v", selected, err)
	}
	_, err = h.invoke(t, testToken, "thread.create_and_start", `{"title":"not yet","intent":"build","instruction":"Fix the cart."}`, project)
	requireRolloutRefusal(t, err)
	if _, err := h.invokeVersion(t, testToken, "service.disable", `{}`, 1, map[string]string{"service": "agent-a"}); err != nil {
		t.Fatal(err)
	}
	if _, err := set(service, "", "disabled", 2); ops.PublicFault(err).Code != api.CodeInvalidInput {
		t.Fatalf("disabled fixed producer: %v", err)
	}
	if _, err := resolver.Resolve(ctx, actor, scope, selection.Request{}); err == nil {
		t.Fatal("selected disabled producer")
	}
	retry, err := set(service, "agent-a", "configure", 1)
	if err != nil || !bytes.Equal(configured.Body, retry.Body) {
		t.Fatalf("lost response retry after disable: %s, %v", retry.Body, err)
	}
}

func TestCodingDefaultsRESTAndMCP(t *testing.T) {
	ctx := t.Context()
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	h := defaultsHarness(t)
	setupGitRepoAndReport(t, h, scope, testToken, "git", "git-token", "git-cart", "shop/cart", "main")
	// Match the installed profile: OIDC identity with current membership
	// from the store, plus a member with no tenant-wide grant.
	h.seedMembership(t, scope, "member-local", "member", 1, tenancy.RoleEngineer)
	expiry := fixedNow.Add(time.Hour)
	source, err := token.NewResolver(token.ResolverConfig{
		Lookup: noopLookup{}, Credentials: noopCredAuth{}, Principals: h.adapter, Clock: fixedClock{},
		OIDC: mapOIDCVerifier{tokens: map[string]identity.Principal{
			"jwt-local":  identity.Principal{ID: testEngineer, Kind: identity.KindHuman, Scope: scope, Enabled: true}.WithVerifiedExpiry(expiry),
			"jwt-tenant": identity.Principal{ID: testAdmin, Kind: identity.KindHuman, Scope: tenancy.Scope{TenantID: testTenant}, Enabled: true}.WithVerifiedExpiry(expiry),
			"jwt-member": identity.Principal{ID: "member", Kind: identity.KindHuman, Scope: tenancy.Scope{TenantID: testTenant}, Enabled: true}.WithVerifiedExpiry(expiry),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	router, err := ops.NewRouter(ops.Config{Principals: source, Scopes: h.ownership, Executions: h.ownership, Bindings: h.bindingsTable})
	if err != nil {
		t.Fatal(err)
	}
	rest, closeREST := newRESTClient(t, router, "jwt-local")
	defer closeREST()
	edge, err := mcp.NewEdge(mcp.Config{Router: router, Principals: source, ServerInfo: api.MCPImplementation{Name: "kodema", Version: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	call := func(credential, op string, req api.Request) (api.Result, error) {
		t.Helper()
		raw := jsonBody(t, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
			"params": map[string]any{"name": op, "arguments": req}})
		response := edge.Handle(ctx, credential, []byte(raw))
		var envelope api.MCPResponse
		if err := json.Unmarshal(response, &envelope); err != nil || envelope.Error != nil {
			t.Fatalf("%s: %s (%v)", op, response, err)
		}
		return api.DecodeMCPResult(envelope.Result)
	}
	read := api.Invocation{Operation: api.OperationCodingDefaultsRead, Request: api.Request{Input: json.RawMessage(`{"project_id":"project-a"}`)}}
	initial, err := rest.Invoke(ctx, read)
	if err != nil {
		t.Fatal(err)
	}
	var first api.CodingDefaultsResult
	decodeResult(t, initial, &first)
	if first.CodingDefaultsVersion != 1 || first.CodingDefaults != nil {
		t.Fatalf("initial defaults: %+v", first)
	}
	raw, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/container.yaml")
	if err != nil {
		t.Fatal(err)
	}
	applied, err := rest.Invoke(ctx, api.Invocation{Operation: "pipeline.apply", Request: api.Request{
		IdempotencyKey: "apply-container", Input: json.RawMessage(jsonBody(t, api.PipelineApplyRequest{ProjectID: testProject, Name: "container", YAML: raw})),
	}})
	if err != nil {
		t.Fatal(err)
	}
	var container api.PipelineApplyResult
	decodeResult(t, applied, &container)
	set := api.Invocation{Operation: api.OperationCodingDefaultsSet, Request: api.Request{
		ExpectedVersion: new(uint64(1)), IdempotencyKey: "defaults",
		Input: json.RawMessage(jsonBody(t, api.CodingDefaultsSetRequest{ProjectID: testProject,
			CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: container.PipelineID, DefaultTargetRef: "refs/heads/main"}})),
	}}
	if _, err := call("jwt-member", set.Operation, set.Request); err == nil {
		t.Fatal("member changed project configuration")
	}
	configured, err := rest.Invoke(ctx, set)
	if err != nil {
		t.Fatal(err)
	}
	var config api.CodingDefaultsResult
	decodeResult(t, configured, &config)
	if config.CodingDefaultsVersion != 2 || config.CodingDefaults == nil || config.CodingDefaults.DefaultTargetRef != "refs/heads/main" {
		t.Fatalf("configured: %+v", config)
	}
	selected, err := (selection.Resolver{Reader: h.adapter}).Resolve(ctx, h.principals.principals[testToken], scope, selection.Request{})
	if err != nil || string(selected.Definition.ID) != container.PipelineID || !bytes.Equal(selected.Definition.YAML, raw) ||
		!selected.Policy.NeedsExpectedBase || selected.Policy.ProducerServiceID != "" || selected.Repository != "shop/cart" {
		t.Fatalf("container selection: %+v, %v", selected, err)
	}
	if _, err := rest.Invoke(ctx, api.Invocation{Operation: "project.update", Request: api.Request{
		IdempotencyKey: "bad-rename", ExpectedVersion: new(uint64(1)), Input: json.RawMessage(`{"project_id":"project-a","name":"Unauthorized"}`),
	}}); err == nil {
		t.Fatal("project-scoped admin gained tenant rename")
	}
	if _, err := h.invokeVersion(t, "token-admin", "project.update", `{"name":"Renamed"}`, 1, map[string]string{"project": testProject}); err != nil {
		t.Fatal(err)
	}
	for _, principal := range []string{"jwt-tenant", "jwt-member"} {
		listed, err := call(principal, "project.list", api.Request{Input: json.RawMessage(`{}`)})
		if err != nil {
			t.Fatal(err)
		}
		var list api.ProjectListResult
		decodeResult(t, listed, &list)
		if len(list.Projects) != 1 || list.Projects[0].Name != "Renamed" || list.Projects[0].Version != 2 ||
			list.Projects[0].CodingDefaultsVersion != 2 || !reflect.DeepEqual(list.Projects[0].CodingDefaults, config.CodingDefaults) {
			t.Fatalf("%s listing: %+v", principal, list)
		}
	}
	if _, err := rest.Invoke(ctx, api.Invocation{Operation: "pipeline.delete", Request: api.Request{
		IdempotencyKey: "delete", ExpectedVersion: new(uint64(1)),
		Input: json.RawMessage(jsonBody(t, api.PipelineDeleteRequest{ProjectID: testProject, PipelineID: container.PipelineID})),
	}}); err != nil {
		t.Fatal(err)
	}
	clear := api.Request{Input: read.Request.Input, ExpectedVersion: new(uint64(2)), IdempotencyKey: "clear"}
	cleared, err := call("jwt-local", "project_coding_defaults_clear", clear)
	if err != nil {
		t.Fatal(err)
	}
	current, err := rest.Invoke(ctx, read)
	if err != nil || !bytes.Equal(current.Body, cleared.Body) || bytes.Contains(current.Body, []byte(`"coding_defaults"`)) {
		t.Fatalf("clear followed by read: %s / %s (%v)", current.Body, cleared.Body, err)
	}
	replayed, err := call("jwt-local", "project_coding_defaults_set", set.Request)
	if err != nil || !bytes.Equal(replayed.Body, configured.Body) {
		t.Fatalf("MCP replay after pipeline deletion: %s, err %v", replayed.Body, err)
	}
	if retry, err := rest.Invoke(ctx, api.Invocation{Operation: api.OperationCodingDefaultsClear, Request: clear}); err != nil || !bytes.Equal(retry.Body, cleared.Body) {
		t.Fatalf("REST replay: %s, err %v", retry.Body, err)
	}
	changed := set
	changed.Request.ExpectedVersion = new(uint64(3))
	if _, err := rest.Invoke(ctx, changed); err == nil {
		t.Fatal("changed content replayed or revalidated deleted dependency")
	}
	var facts int
	for _, e := range h.store.Events(scope) {
		switch e.Envelope.Type {
		case event.TypeCodingDefaultsSet, event.TypeCodingDefaultsCleared:
			facts++
			var result api.CodingDefaultsResult
			if json.Unmarshal(e.Envelope.Data, &result) != nil || result.CodingDefaultsVersion != uint64(facts+1) ||
				result.CodingDefaultsVersion != e.Envelope.SubjectVersion || result.ProjectID != testProject ||
				e.Envelope.Source.PrincipalID != testEngineer || (result.CodingDefaults != nil) != (facts == 1) {
				t.Fatalf("defaults event %+v", e.Envelope)
			}
		}
	}
	if facts != 2 {
		t.Fatalf("got %d defaults facts", facts)
	}
	if _, err := h.store.Execute(ctx, scope, store.Unit{Writes: []store.Write{{
		Table: "memberships", ID: "membership-engineer", ExpectVersion: 1, Values: map[string]any{"roles": []byte(`["viewer"]`)},
	}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := rest.Invoke(ctx, set); err == nil {
		t.Fatal("revoked admin replayed a write")
	}
}

type raceDefaultsCommit struct {
	tenancyadmin.ProjectStore
	before func()
}

func (s *raceDefaultsCommit) CommitCodingDefaults(ctx context.Context, unit tenancyadmin.CodingDefaultsUnit) (store.UnitResult, error) {
	if s.before != nil {
		before := s.before
		s.before = nil
		before()
	}
	return s.ProjectStore.CommitCodingDefaults(ctx, unit)
}

func beforeDefaultsCommit(t *testing.T, h *harness, before func()) {
	t.Helper()
	admin, err := tenancyadmin.NewService(tenancyadmin.Config{
		Clock: fixedClock{}, IDs: h.ids, TenantCreate: h.adapter, TenantKeyRotation: h.adapter,
		ProjectCreate: h.adapter, ProjectUpdate: &raceDefaultsCommit{ProjectStore: h.adapter, before: before}, MembershipGrant: h.adapter,
		MembershipRevoke: h.adapter, MembershipQuery: h.adapter,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.tenancy = admin
	h.buildRouter(t)
}

func TestCodingDefaultsConcurrentRESTAndMCPReplay(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		name := "authorized"
		if revoke {
			name = "revoked"
		}
		t.Run(name, func(t *testing.T) {
			h := defaultsHarness(t)
			container := applyCodingFixture(t, h, "container")
			ready, resume := make(chan struct{}), make(chan struct{})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			beforeDefaultsCommit(t, h, func() {
				close(ready)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			})
			rest, closeREST := newRESTClient(t, h.router, testToken)
			defer closeREST()
			defer cancel()
			edge, err := mcp.NewEdge(mcp.Config{Router: h.router, Principals: h.principals,
				ServerInfo: api.MCPImplementation{Name: "kodema", Version: "test"}})
			if err != nil {
				t.Fatal(err)
			}
			req := api.Request{ExpectedVersion: new(uint64(1)), IdempotencyKey: "racing-set",
				Input: json.RawMessage(jsonBody(t, api.CodingDefaultsSetRequest{ProjectID: testProject,
					CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: container}}))}
			type outcome struct {
				result api.Result
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				r, err := rest.Invoke(ctx, api.Invocation{Operation: api.OperationCodingDefaultsSet, Request: req})
				done <- outcome{r, err}
			}()
			select {
			case <-ready: // REST missed CMD-01 and prepared the write.
			case early := <-done:
				t.Fatalf("REST did not reach commit: %v", early.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			raw := jsonBody(t, map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call",
				"params": map[string]any{"name": "project_coding_defaults_set", "arguments": req}})
			response := edge.Handle(ctx, testToken, []byte(raw))
			var msg api.MCPResponse
			if err := json.Unmarshal(response, &msg); err != nil || msg.Error != nil {
				t.Fatalf("MCP: %s (%v)", response, err)
			}
			winner, err := api.DecodeMCPResult(msg.Result)
			if err != nil {
				t.Fatal(err)
			}
			// The winner's dependency is gone. Reauthorize only result
			// visibility, even if the original selection no longer works.
			scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
			writes := []store.Write{{Table: "pipelines", ID: container, Delete: true, ExpectVersion: 1}}
			if revoke {
				writes = append(writes, store.Write{Table: "memberships", ID: "membership-engineer", Delete: true, ExpectVersion: 1})
			}
			if _, err := h.store.Execute(ctx, scope, store.Unit{Writes: writes}); err != nil {
				t.Fatal(err)
			}
			close(resume)
			loser := <-done
			if revoke {
				if class, _ := fault.ClassOf(loser.err); class != fault.Forbidden || len(loser.result.Body) != 0 {
					t.Fatalf("revoked replay: %s, %v", loser.result.Body, loser.err)
				}
			} else if loser.err != nil || !bytes.Equal(loser.result.Body, winner.Body) {
				t.Fatalf("authorized replay: %s, %v", loser.result.Body, loser.err)
			}
		})
	}
}

func TestCodingDefaultsRetryAfterObservationChange(t *testing.T) {
	params := map[string]string{"project": testProject}
	h := defaultsHarness(t)
	container := applyCodingFixture(t, h, "container")
	body := jsonBody(t, api.CodingDefaultsSetRequest{CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: container}})
	beforeDefaultsCommit(t, h, func() {
		_, err := h.invokeVersion(t, testToken, "pipeline.update", jsonBody(t, map[string]any{
			"name": "edited", "yaml": []byte(stageOneYAML),
		}), 1, map[string]string{"project": testProject, "pipeline": container})
		if err != nil {
			t.Fatal(err)
		}
	})
	_, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, params)
	if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("pipeline changed between observation and CAS: %v", err)
	}
	_, err = h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, params)
	if e := ops.PublicFault(err); e.Details == nil || e.Details.Reason != "ineligible_pipeline" {
		t.Fatalf("accepted changed legacy definition: %v", err)
	}
	raw, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/container.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := invokeKeyVersion(t, h, testToken, "pipeline.update",
		jsonBody(t, map[string]any{"name": "container", "yaml": raw}), "restore", 2,
		map[string]string{"project": testProject, "pipeline": container}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, params); err != nil {
		t.Fatalf("retry after conflict: %v", err)
	}
	_, err = h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 2, params)
	if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
		t.Fatalf("expected_version excluded from fingerprint: %v", err)
	}
}

func TestCodingDefaultsDoNotChangeWaitingSelectionOrSnapshot(t *testing.T) {
	h := defaultsHarness(t)
	container := applyCodingFixture(t, h, "container")
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	project := map[string]string{"project": testProject}
	legacy := applyNamedPipeline(t, h, "legacy", stageOneYAML)
	raw, err := h.invoke(t, testToken, "thread.create_and_start", jsonBody(t, map[string]any{
		"title": "legacy", "pipeline_id": legacy, "inputs": map[string]string{"repository": "shop/web"},
	}), project)
	if err != nil {
		t.Fatal(err)
	}
	var run api.ThreadCreateAndStartResult
	decodeResult(t, raw, &run)
	params := map[string]string{"thread": run.ThreadID}
	raw, err = h.invokeVersion(t, testToken, "thread.ask", `{"question":"Branch?","assignment":"role/engineer"}`, run.LifecycleVersion, params)
	if err != nil {
		t.Fatal(err)
	}
	var ask api.ThreadAskResult
	decodeResult(t, raw, &ask)
	read := func(table string) []store.Row {
		t.Helper()
		page, err := h.store.Query(t.Context(), scope, store.ScanQuery{Table: table, Limit: 10})
		if err != nil || len(page.Rows) != 1 {
			t.Fatalf("read %s: %d, %v", table, len(page.Rows), err)
		}
		return page.Rows
	}
	before := map[string][]store.Row{}
	for _, table := range []string{"threads", "thread_handoffs", "executions"} {
		before[table] = read(table)
	}
	body := jsonBody(t, api.CodingDefaultsSetRequest{CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: container}})
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, project); err != nil {
		t.Fatal(err)
	}
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsClear, `{}`, 2, project); err != nil {
		t.Fatal(err)
	}
	for table, original := range before {
		if !reflect.DeepEqual(read(table), original) {
			t.Fatalf("configuration altered %s", table)
		}
	}
	if _, err := h.invokeVersion(t, testToken, "thread.reply", jsonBody(t, map[string]any{
		"question_id": ask.QuestionID, "expected_question_version": ask.QuestionVersion, "answer": "main",
	}), ask.LifecycleVersion, params); err != nil {
		t.Fatal(err)
	}
}

func TestCodingDefaultsProjectBoundary(t *testing.T) {
	h := defaultsHarness(t)
	params := map[string]string{"project": testProject}
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	if _, err := h.invoke(t, testToken, "service.create", `{"service_id":"roleless","roles":[]}`, params); err != nil {
		t.Fatal(err)
	}
	h.principals.principals["svc"] = identity.Principal{Kind: identity.KindService, ID: "roleless", Scope: scope, Enabled: true}
	h.principals.principals["viewer"] = identity.Principal{Kind: identity.KindHuman, ID: "viewer", Scope: scope, Enabled: true, Roles: []tenancy.Role{tenancy.RoleViewer}}
	h.seedMembership(t, scope, "member-viewer", "viewer", 1, tenancy.RoleViewer)
	for _, token := range []string{"svc", "viewer"} {
		if _, err := h.invoke(t, token, api.OperationCodingDefaultsRead, `{}`, params); err != nil {
			t.Fatalf("%s read: %v", token, err)
		}
		assertForbiddenVersion(t, h, token, api.OperationCodingDefaultsSet, `{"coding_defaults":{"default_coding_pipeline_id":"container"}}`, 1, params)
		assertForbiddenVersion(t, h, token, api.OperationCodingDefaultsClear, `{}`, 1, params)
	}
	for _, operation := range []string{api.OperationCodingDefaultsRead, api.OperationCodingDefaultsSet, api.OperationCodingDefaultsClear} {
		_, err := h.invokeVersion(t, "token-engineer-b", operation, `{}`, 1, params)
		if class, _ := fault.ClassOf(err); class != fault.NotFound || ops.PublicFault(err).Details != nil {
			t.Fatalf("foreign project %s: %v", operation, err)
		}
	}
	if _, err := h.invokeVersion(t, testToken, "service.disable", `{}`, 1, map[string]string{"service": "roleless"}); err != nil {
		t.Fatal(err)
	}
	assertForbidden(t, h, "svc", api.OperationCodingDefaultsRead, `{}`, params)
}
