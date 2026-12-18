package opsapp_test

import (
	"bytes"
	"crypto/sha256"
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
	"github.com/optimiware/kodema/internal/transport/mcp"
	"github.com/optimiware/kodema/internal/transport/ops"
)

func defaultsHarness(t *testing.T, inspect selection.Inspector) *harness {
	t.Helper()
	h := newHarness(t)
	var err error
	h.tenancy, err = tenancyadmin.NewService(tenancyadmin.Config{
		Clock: fixedClock{}, IDs: h.ids, TenantCreate: h.adapter, TenantKeyRotation: h.adapter,
		ProjectCreate: h.adapter, ProjectUpdate: h.adapter, MembershipGrant: h.adapter,
		MembershipRevoke: h.adapter, MembershipQuery: h.adapter, InspectCoding: inspect,
	})
	if err != nil {
		t.Fatal(err)
	}
	h.buildRouter(t)
	if _, err := h.invoke(t, "token-admin", "project.create", `{"project_id":"project-a","name":"Cart"}`, nil); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/container.yaml")
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(raw)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	if _, err := h.store.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{{
		Table: "pipelines", ID: "container", Insert: true, Values: map[string]any{
			"name": "container", "yaml": raw, "yaml_sha256": hash[:], "version": 1, "created_at": fixedNow,
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	return h
}

func TestCodingDefaultsRESTAndMCP(t *testing.T) {
	ctx := t.Context()
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	inspections := 0
	h := defaultsHarness(t, func(raw []byte) (selection.Policy, error) {
		inspections++
		return selection.Policy{Coding: true, BuildEligible: true, WritesWorkRef: true, ProducerAction: "implement"}, nil
	})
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
	set := api.Invocation{Operation: api.OperationCodingDefaultsSet, Request: api.Request{
		ExpectedVersion: new(uint64(1)), IdempotencyKey: "defaults",
		Input: json.RawMessage(`{"project_id":"project-a","coding_defaults":{"default_coding_pipeline_id":"container","default_target_ref":"refs/heads/main"}}`),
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
	if _, err := h.store.Execute(ctx, scope, store.Unit{Writes: []store.Write{{
		Table: "pipelines", ID: "container", Delete: true, ExpectVersion: 1,
	}}}); err != nil {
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
	if err != nil || !bytes.Equal(replayed.Body, configured.Body) || inspections != 1 {
		t.Fatalf("MCP replay: %s, inspections %d, err %v", replayed.Body, inspections, err)
	}
	if retry, err := rest.Invoke(ctx, api.Invocation{Operation: api.OperationCodingDefaultsClear, Request: clear}); err != nil || !bytes.Equal(retry.Body, cleared.Body) {
		t.Fatalf("REST replay: %s, err %v", retry.Body, err)
	}
	changed := set
	changed.Request.ExpectedVersion = new(uint64(3))
	if _, err := rest.Invoke(ctx, changed); err == nil || inspections != 1 {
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

func TestCodingDefaultsFailClosedAndRetryAfterObservationChange(t *testing.T) {
	params := map[string]string{"project": testProject}
	body := `{"coding_defaults":{"default_coding_pipeline_id":"container"}}`
	h := defaultsHarness(t, nil)
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, params); err == nil {
		t.Fatal("accepted defaults without a compiler")
	}
	var changed bool
	h = defaultsHarness(t, func(raw []byte) (selection.Policy, error) {
		if !changed {
			changed = true
			_, err := h.store.Execute(t.Context(), tenancy.Scope{TenantID: testTenant, ProjectID: testProject}, store.Unit{Writes: []store.Write{{
				Table: "pipelines", ID: "container", ExpectVersion: 1, Values: map[string]any{"name": "edited"},
			}}})
			if err != nil {
				t.Fatal(err)
			}
		}
		return selection.Policy{Coding: true, BuildEligible: true, WritesWorkRef: true, ProducerAction: "implement"}, nil
	})
	_, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, body, 1, params)
	if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("pipeline changed between observation and CAS: %v", err)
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
	h := defaultsHarness(t, func(_ []byte) (selection.Policy, error) {
		return selection.Policy{Coding: true, BuildEligible: true, WritesWorkRef: true, ProducerAction: "implement"}, nil
	})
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
	if _, err := h.invokeVersion(t, testToken, api.OperationCodingDefaultsSet, `{"coding_defaults":{"default_coding_pipeline_id":"container"}}`, 1, project); err != nil {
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
	h := defaultsHarness(t, nil)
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
