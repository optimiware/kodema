package opsapp_test

import (
	"context"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// membershipRows returns the committed membership rows of one principal in one
// scope. A tenant scope sees only tenant-wide rows (project_id IS NULL), so a
// project-addressed grant that leaked into tenant scope is observable here.
func membershipRows(t *testing.T, h *harness, scope tenancy.Scope, principal string) []store.Row {
	t.Helper()
	page, err := h.store.Query(context.Background(), scope, store.ScanQuery{
		Table:  "memberships",
		Equals: map[string]any{"principal_id": principal},
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("query memberships in %+v: %v", scope, err)
	}
	return page.Rows
}

// listMembershipPrincipals returns the principal ids of one membership.list
// page addressed by the project route.
func listMembershipPrincipals(t *testing.T, h *harness, project string) map[string]bool {
	t.Helper()
	listed, err := h.invoke(t, "token-admin", "membership.list", `{}`, map[string]string{"project": project})
	if err != nil {
		t.Fatalf("membership.list %s: %v", project, err)
	}
	var result api.MembershipListResult
	decodeResult(t, listed, &result)
	principals := make(map[string]bool, len(result.Memberships))
	for _, membership := range result.Memberships {
		principals[membership.PrincipalID] = true
	}
	return principals
}

// TestMembershipScopeUsesRouteProject pins that membership.grant/revoke/list
// address the project named by the route (or project_id for MCP), never the
// tenant-only scope the registry assigns to the operation family. A tenant-wide
// admin granting into project-b must create a project-b row, and a project-scoped
// principal may never address another project.
func TestMembershipScopeUsesRouteProject(t *testing.T) {
	h := newHarness(t)

	granted, err := h.invoke(t, "token-admin", "membership.grant", `{"roles":["engineer"]}`, map[string]string{
		"project":   "project-b",
		"principal": "engineer-2",
	})
	if err != nil {
		t.Fatalf("membership.grant project-b: %v", err)
	}
	var grant api.MembershipGrantResult
	decodeResult(t, granted, &grant)
	if grant.Version != 1 {
		t.Fatalf("membership.grant version = %d; want 1", grant.Version)
	}

	rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant, ProjectID: "project-b"}, "engineer-2")
	if len(rows) != 1 {
		t.Fatalf("project-b membership rows = %d; want 1", len(rows))
	}
	if got, _ := rows[0].Values["project_id"].(string); got != "project-b" {
		t.Fatalf("stored membership project_id = %q; want project-b", got)
	}
	if rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant}, "engineer-2"); len(rows) != 0 {
		t.Fatalf("grant leaked into tenant-wide scope: %+v", rows)
	}

	projectB := listMembershipPrincipals(t, h, "project-b")
	if !projectB["engineer-2"] || !projectB["engineer-b"] {
		t.Fatalf("project-b memberships = %+v; want engineer-2 and engineer-b", projectB)
	}
	projectA := listMembershipPrincipals(t, h, testProject)
	if projectA["engineer-2"] {
		t.Fatalf("project-a memberships leaked engineer-2: %+v", projectA)
	}

	// A second project-b grant lets the revoke prove it removes only its own row.
	if _, err := h.invokeKey(t, "token-admin", "membership.grant", `{"roles":["viewer"]}`, "grant-engineer-3", map[string]string{
		"project":   "project-b",
		"principal": "engineer-3",
	}); err != nil {
		t.Fatalf("membership.grant engineer-3: %v", err)
	}
	revoked, err := h.invokeVersion(t, "token-admin", "membership.revoke", `{}`, 1, map[string]string{
		"project":   "project-b",
		"principal": "engineer-2",
	})
	if err != nil {
		t.Fatalf("membership.revoke project-b: %v", err)
	}
	var revocation api.MembershipRevokeResult
	decodeResult(t, revoked, &revocation)
	if revocation.Version != 2 {
		t.Fatalf("membership.revoke version = %d; want 2", revocation.Version)
	}
	if rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant, ProjectID: "project-b"}, "engineer-2"); len(rows) != 0 {
		t.Fatalf("revoked membership row remains: %+v", rows)
	}
	if rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant, ProjectID: "project-b"}, "engineer-3"); len(rows) != 1 {
		t.Fatalf("revoke removed another principal's row: %+v", rows)
	}
	if rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant}, "engineer-2"); len(rows) != 0 {
		t.Fatalf("revoke left a tenant-wide row: %+v", rows)
	}

	// A project-scoped principal naming another project is uniformly not_found:
	// no lookup may reveal that the foreign project exists.
	for _, operation := range []string{"membership.grant", "membership.revoke", "membership.list"} {
		input := `{}`
		if operation == "membership.grant" {
			input = `{"roles":["engineer"]}`
		}
		_, err := h.invokeVersion(t, testToken, operation, input, 1, map[string]string{
			"project":   "project-b",
			"principal": "engineer-2",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("%s naming a foreign project = %v; want not_found", operation, err)
		}
	}

	// Membership administration is tenant-scoped in the registry, so a
	// project-scoped principal cannot hold the grant at all. The invariant that
	// matters is that it never widens into a tenant-wide row.
	_, err = h.invoke(t, testToken, "membership.grant", `{"roles":["engineer"]}`, map[string]string{
		"project":   testProject,
		"principal": "engineer-2",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("project-scoped membership.grant = %v; want forbidden", err)
	}
	if rows := membershipRows(t, h, tenancy.Scope{TenantID: testTenant}, "engineer-2"); len(rows) != 0 {
		t.Fatalf("project-scoped grant widened to tenant scope: %+v", rows)
	}
}

// TestEventPublishUsesResolvedProjectScope pins that a tenant-wide publisher
// naming a project publishes the observation in that project's scope instead of
// silently widening it to a tenant-wide event.
func TestEventPublishUsesResolvedProjectScope(t *testing.T) {
	h := newHarness(t)

	if _, err := h.invokeKey(t, "token-admin", "event.publish", jsonBody(t, map[string]any{
		"type":       "observation.custom",
		"subject_id": "subject-project-b",
	}), "publish-project-b", map[string]string{"project": "project-b"}); err != nil {
		t.Fatalf("event.publish project-b: %v", err)
	}

	projectEvents := h.store.Events(tenancy.Scope{TenantID: testTenant, ProjectID: "project-b"})
	if len(projectEvents) != 1 {
		t.Fatalf("project-b events = %d; want 1", len(projectEvents))
	}
	if got := projectEvents[0].Envelope.Scope; got != (tenancy.Scope{TenantID: testTenant, ProjectID: "project-b"}) {
		t.Fatalf("event scope = %+v; want project-b", got)
	}
	if events := h.store.Events(tenancy.Scope{TenantID: testTenant}); len(events) != 0 {
		t.Fatalf("event leaked into tenant-wide scope: %+v", events)
	}
}

// TestMembershipListAndResourceBindingReadConfirmCurrentAuthority pins that
// membership.list and resource.binding.read re-check current store-backed
// authority so a caller whose membership has been revoked cannot keep reading
// with a stale principal snapshot.
func TestMembershipListAndResourceBindingReadConfirmCurrentAuthority(t *testing.T) {
	h := newHarness(t)
	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	h.seedResource(t, projectScope, "resource-auth-1", 1)

	if _, err := h.invoke(t, testToken, "resource.binding.register", jsonBody(t, map[string]any{
		"binding_id":        "binding-auth-1",
		"resource_id":       "resource-auth-1",
		"enforcing_service": "service-1",
		"trusted_origins":   []string{"https://example.test"},
		"operations":        []string{"git.ref.update"},
		"reportable_events": []string{"git.ref.updated"},
	}), map[string]string{"project": testProject}); err != nil {
		t.Fatalf("resource.binding.register: %v", err)
	}

	// Revoke testEngineer's project membership in the store while testToken
	// still resolves to the stale principal snapshot.
	if _, err := h.invokeVersion(t, "token-admin", "membership.revoke", `{}`, 1, map[string]string{
		"project":   testProject,
		"principal": testEngineer,
	}); err != nil {
		t.Fatalf("revoke engineer membership: %v", err)
	}
	if _, err := h.invoke(t, testToken, "resource.binding.read", `{}`, map[string]string{"binding": "binding-auth-1"}); err == nil {
		t.Fatal("resource.binding.read succeeded after membership revocation")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("resource.binding.read after revocation = %v; want forbidden", err)
	}

	// Delete the tenant-admin's membership row while token-admin still resolves
	// to the stale principal snapshot.
	tenantScope := tenancy.Scope{TenantID: testTenant}
	adminRows := membershipRows(t, h, tenantScope, testAdmin)
	if len(adminRows) != 1 {
		t.Fatalf("admin tenant membership rows = %d; want 1", len(adminRows))
	}
	adminRowID, _ := adminRows[0].Values["id"].(string)
	if _, err := h.store.Execute(context.Background(), tenantScope, store.Unit{
		Writes: []store.Write{{Table: "memberships", ID: adminRowID, Delete: true, ExpectVersion: 1}},
	}); err != nil {
		t.Fatalf("delete admin membership: %v", err)
	}
	if _, err := h.invoke(t, "token-admin", "membership.list", `{}`, map[string]string{"project": testProject}); err == nil {
		t.Fatal("membership.list succeeded after tenant-admin membership deletion")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("membership.list after revocation = %v; want forbidden", err)
	}
}

// TestTenantScopedMembershipsAndAllHumanList verifies tenant-wide
// membership.grant/list/revoke (omitting project_id) and that all tenant-wide
// human roles can list memberships while only admins can grant or revoke.
func TestTenantScopedMembershipsAndAllHumanList(t *testing.T) {
	h := newHarness(t)
	tenantScope := tenancy.Scope{TenantID: testTenant}

	// Tenant-wide admin grants a tenant-wide engineer membership (no project).
	granted, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"roles":["engineer"]}`, "tenant-grant-alice",
		map[string]string{"principal": "alice-eng"})
	if err != nil {
		t.Fatalf("tenant membership.grant: %v", err)
	}
	var grantRes api.MembershipGrantResult
	decodeResult(t, granted, &grantRes)
	if grantRes.Version != 1 {
		t.Fatalf("grant version = %d; want 1", grantRes.Version)
	}
	if rows := membershipRows(t, h, tenantScope, "alice-eng"); len(rows) != 1 {
		t.Fatalf("tenant membership rows = %d; want 1", len(rows))
	}

	// Register tenant-wide engineer, reviewer, operator, viewer and verify all can call membership.list.
	for _, tc := range []struct {
		tok  string
		id   id.PrincipalID
		role tenancy.Role
	}{
		{"tok-t-eng", "alice-eng", tenancy.RoleEngineer},
		{"tok-t-rev", "bob-rev", tenancy.RoleReviewer},
		{"tok-t-op", "carol-op", tenancy.RoleOperator},
		{"tok-t-view", "dave-view", tenancy.RoleViewer},
	} {
		if tc.id != "alice-eng" {
			h.seedMembership(t, tenantScope, "m-t-"+string(tc.id), tc.id, 1, tc.role)
		}
		h.principals.principals[tc.tok] = identity.Principal{
			ID: tc.id, Kind: identity.KindHuman, Scope: tenantScope,
			Roles: []tenancy.Role{tc.role}, Enabled: true, Version: 1,
		}
		listed, err := h.invoke(t, tc.tok, "membership.list", `{}`, nil)
		if err != nil {
			t.Fatalf("%s tenant membership.list: %v", tc.role, err)
		}
		var listRes api.MembershipListResult
		decodeResult(t, listed, &listRes)
		foundAlice := false
		for _, m := range listRes.Memberships {
			if m.PrincipalID == "alice-eng" {
				foundAlice = true
				break
			}
		}
		if !foundAlice {
			t.Fatalf("%s tenant membership.list did not include alice-eng: %+v", tc.role, listRes.Memberships)
		}
		// Non-admin roles remain forbidden on membership.grant.
		if _, err := h.invokeKey(t, tc.tok, "membership.grant", `{"roles":["viewer"]}`, "deny-grant-"+string(tc.id), map[string]string{"principal": "other-user"}); err == nil {
			t.Fatalf("%s unexpectedly succeeded on membership.grant", tc.role)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("%s membership.grant = %v; want forbidden", tc.role, err)
		}
	}

	// Project-scoped principals (even holding all roles including admin in
	// their project) cannot list, grant, or revoke tenant-wide memberships.
	for _, tc := range []struct {
		op    string
		input string
		route map[string]string
	}{
		{"membership.list", `{}`, nil},
		{"membership.grant", `{"roles":["viewer"]}`, map[string]string{"principal": "proj-scope-target"}},
		{"membership.revoke", `{}`, map[string]string{"principal": "alice-eng"}},
	} {
		if _, err := h.invokeVersion(t, testToken, tc.op, tc.input, 1, tc.route); err == nil {
			t.Fatalf("project-scoped principal unexpectedly succeeded on tenant %s", tc.op)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("project-scoped principal tenant %s = %v; want forbidden", tc.op, err)
		}
	}
	if rows := membershipRows(t, h, tenantScope, "proj-scope-target"); len(rows) != 0 {
		t.Fatalf("project-scoped grant leaked tenant row: %+v", rows)
	}

	// Tenant-wide admin revokes alice-eng's tenant membership (no project).
	revoked, err := h.invokeVersion(t, "token-admin", "membership.revoke", `{}`, 1, map[string]string{"principal": "alice-eng"})
	if err != nil {
		t.Fatalf("tenant membership.revoke: %v", err)
	}
	var revRes api.MembershipRevokeResult
	decodeResult(t, revoked, &revRes)
	if revRes.Version != 2 {
		t.Fatalf("revoke version = %d; want 2", revRes.Version)
	}
	if rows := membershipRows(t, h, tenantScope, "alice-eng"); len(rows) != 0 {
		t.Fatalf("revoked tenant membership still exists: %+v", rows)
	}
}
