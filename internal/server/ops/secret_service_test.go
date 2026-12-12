package opsapp_test

import (
	"bytes"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// TestSecretFamily drives the real secret manager: write, metadata read (both
// by declared secret name and by row SecretID) and delete. The written value
// never appears in any result.
func TestSecretFamily(t *testing.T) {
	h := newHarness(t)

	written, err := h.invoke(t, testToken, "secret.write", `{"value":"s3cr3t-value"}`, map[string]string{
		"project": testProject,
		"secret":  "DB_PASSWORD",
	})
	if err != nil {
		t.Fatalf("secret.write: %v", err)
	}
	var write api.SecretWriteResult
	decodeResult(t, written, &write)
	if write.SecretID == "" || write.Name != "DB_PASSWORD" || write.Version != 1 {
		t.Fatalf("write result = %+v", write)
	}
	if string(written.Body) == "" || bytes.Contains(written.Body, []byte("s3cr3t-value")) {
		t.Fatalf("secret.write result leaks the value: %s", written.Body)
	}

	byName, err := h.invoke(t, testToken, "secret.metadata.read", `{}`, map[string]string{
		"project": testProject,
		"secret":  "DB_PASSWORD",
	})
	if err != nil {
		t.Fatalf("secret.metadata.read by name: %v", err)
	}
	var readByName api.SecretMetadataReadResult
	decodeResult(t, byName, &readByName)
	if readByName.SecretID != write.SecretID || readByName.Name != "DB_PASSWORD" || readByName.Version != 1 {
		t.Fatalf("metadata by name result = %+v", readByName)
	}
	if bytes.Contains(byName.Body, []byte("s3cr3t-value")) {
		t.Fatalf("secret.metadata.read by name result leaks the value: %s", byName.Body)
	}

	metadata, err := h.invoke(t, testToken, "secret.metadata.read", `{}`, map[string]string{
		"project": testProject,
		"secret":  write.SecretID,
	})
	if err != nil {
		t.Fatalf("secret.metadata.read: %v", err)
	}
	var read api.SecretMetadataReadResult
	decodeResult(t, metadata, &read)
	if read != readByName {
		t.Fatalf("metadata by id = %+v; want %+v", read, readByName)
	}
	if bytes.Contains(metadata.Body, []byte("s3cr3t-value")) {
		t.Fatalf("secret.metadata.read result leaks the value: %s", metadata.Body)
	}

	if _, err := h.invoke(t, testToken, "secret.metadata.read", `{}`, map[string]string{
		"project": testProject,
		"secret":  id.SecretTokenName,
	}); err == nil {
		t.Fatal("secret.metadata.read accepted KODEMA_TOKEN")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("KODEMA_TOKEN metadata read class = %v (%v); want invalid_input", class, err)
	}

	deleted, err := h.invokeVersion(t, testToken, "secret.delete", `{}`, 1, map[string]string{
		"project": testProject,
		"secret":  "DB_PASSWORD",
	})
	if err != nil {
		t.Fatalf("secret.delete: %v", err)
	}
	var deletion api.SecretDeleteResult
	decodeResult(t, deleted, &deletion)
	if deletion.Version != 2 {
		t.Fatalf("delete version = %d; want 2", deletion.Version)
	}
}

// TestSecretMetadataReadConfirmsCurrentMembership proves secret.metadata.read
// confirms current CheckMembership authority at read time rather than trusting
// a stale principal snapshot.
func TestSecretMetadataReadConfirmsCurrentMembership(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invoke(t, testToken, "secret.write", `{"value":"s3cr3t-value"}`, map[string]string{
		"project": testProject,
		"secret":  "DB_PASSWORD",
	}); err != nil {
		t.Fatalf("secret.write: %v", err)
	}

	h.principals.principals["token-revoked-viewer"] = identity.Principal{
		ID:      "viewer-revoked",
		Kind:    identity.KindHuman,
		Scope:   tenancy.Scope{TenantID: testTenant, ProjectID: testProject},
		Roles:   []tenancy.Role{tenancy.RoleViewer},
		Enabled: true,
		Version: 1,
	}
	h.buildRouter(t)

	_, err := h.invoke(t, "token-revoked-viewer", "secret.metadata.read", `{}`, map[string]string{
		"project": testProject,
		"secret":  "DB_PASSWORD",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("revoked viewer secret.metadata.read = %v; want forbidden", err)
	}
}

// TestServiceCredentialFamily drives the real service administration and
// credential lifecycle services. Only issue and rotate carry a token.
func TestServiceCredentialFamily(t *testing.T) {
	h := newHarness(t)
	// The tenant derivation key must exist before a credential can be derived.
	if _, err := h.invoke(t, "token-admin", "tenant.create", `{"tenant_id":"tenant-a","name":"Tenant A"}`, nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}

	created, err := h.invoke(t, testToken, "service.create", `{"service_id":"service-1","roles":["engineer"]}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("service.create: %v", err)
	}
	var service api.ServiceCreateResult
	decodeResult(t, created, &service)
	if service.ServiceID != "service-1" || service.Version != 1 {
		t.Fatalf("service.create result = %+v", service)
	}

	updated, err := h.invokeVersion(t, testToken, "service.update", `{"roles":["viewer"]}`, 1, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.update: %v", err)
	}
	var update api.ServiceUpdateResult
	decodeResult(t, updated, &update)
	if update.Version != 2 {
		t.Fatalf("service.update version = %d; want 2", update.Version)
	}

	disabled, err := h.invokeVersion(t, testToken, "service.disable", `{}`, 2, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.disable: %v", err)
	}
	var disabledResult api.ServiceDisableResult
	decodeResult(t, disabled, &disabledResult)
	if disabledResult.State != "disabled" || disabledResult.Version != 3 {
		t.Fatalf("service.disable result = %+v", disabledResult)
	}

	enabled, err := h.invokeVersion(t, testToken, "service.enable", `{}`, 3, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.enable: %v", err)
	}
	var enabledResult api.ServiceEnableResult
	decodeResult(t, enabled, &enabledResult)
	if enabledResult.State != "enabled" || enabledResult.Version != 4 {
		t.Fatalf("service.enable result = %+v", enabledResult)
	}

	issued, err := h.invokeVersion(t, testToken, "service.credential.issue", `{"ttl_seconds":3600}`, 4, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.credential.issue: %v", err)
	}
	var issue api.ServiceCredentialIssueResult
	decodeResult(t, issued, &issue)
	if issue.State != "current" || issue.Version != 5 || issue.Token == nil || *issue.Token == "" {
		t.Fatalf("issue result = %+v", issue)
	}

	rotated, err := h.invokeVersion(t, testToken, "service.credential.rotate", `{"ttl_seconds":3600}`, 5, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.credential.rotate: %v", err)
	}
	var rotation api.ServiceCredentialRotateResult
	decodeResult(t, rotated, &rotation)
	if rotation.Version != 6 || rotation.Token == nil || *rotation.Token == "" {
		t.Fatalf("rotate result = %+v", rotation)
	}

	revoked, err := h.invokeVersion(t, testToken, "service.credential.revoke", `{}`, 6, map[string]string{"service": "service-1"})
	if err != nil {
		t.Fatalf("service.credential.revoke: %v", err)
	}
	var revocation api.ServiceCredentialRevokeResult
	decodeResult(t, revoked, &revocation)
	if revocation.Version != 7 || revocation.Invalidated == nil {
		t.Fatalf("revoke result = %+v", revocation)
	}
	if bytes.Contains(revoked.Body, []byte("\"token\"")) {
		t.Fatalf("credential revoke result carries a token: %s", revoked.Body)
	}
}

// TestTenantScopedServiceCredentialLifecycle exercises creating, listing,
// updating, disabling, enabling, and issuing/rotating/revoking credentials on
// a tenant-scoped service account (project_id IS NULL) via both REST
// (/api/v1/services) and MCP, while confirming project-scoped admins remain
// denied and project-scoped service.list stays isolated from tenant-scoped
// services.
func TestTenantScopedServiceCredentialLifecycle(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create", `{"tenant_id":"tenant-a","name":"Tenant A"}`, "tsvc-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	// Seed a project-scoped service so we can verify tenant vs project list isolation.
	if _, err := h.invokeKey(t, testToken, "service.create", `{"service_id":"proj-svc","roles":["engineer"]}`, "tsvc-proj-svc", map[string]string{"project": testProject}); err != nil {
		t.Fatalf("project service.create: %v", err)
	}

	// Project-scoped admin attempting tenant-wide service.create or service.list
	// (no project param / no project_id) is denied 403 forbidden.
	if _, err := h.invokeKey(t, testToken, "service.create", `{"service_id":"git","roles":["viewer"]}`, "tsvc-proj-denied", nil); err == nil {
		t.Fatal("project-scoped admin created a tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("project-scoped admin tenant service.create = %v; want forbidden", err)
	}
	if _, err := h.invoke(t, testToken, "service.list", `{}`, nil); err == nil {
		t.Fatal("project-scoped admin listed tenant-scoped services")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("project-scoped admin tenant service.list = %v; want forbidden", err)
	}

	// Tenant-wide admin creates tenant-scoped service/git (no project).
	created, err := h.invokeKey(t, "token-admin", "service.create", `{"service_id":"git","roles":["viewer"]}`, "tsvc-create-git", nil)
	if err != nil {
		t.Fatalf("tenant-scoped service.create: %v", err)
	}
	var createRes api.ServiceCreateResult
	decodeResult(t, created, &createRes)
	if createRes.ServiceID != "git" || createRes.Version != 1 {
		t.Fatalf("service.create result = %+v; want (git, v1)", createRes)
	}

	// Tenant-wide service.list returns only tenant-scoped services; project-scoped
	// service.list returns only project-scoped services.
	tenantListed, err := h.invoke(t, "token-admin", "service.list", `{}`, nil)
	if err != nil {
		t.Fatalf("tenant-scoped service.list: %v", err)
	}
	var tenantListRes api.ServiceListResult
	decodeResult(t, tenantListed, &tenantListRes)
	if len(tenantListRes.Services) != 1 || tenantListRes.Services[0].ServiceID != "git" {
		t.Fatalf("tenant service.list = %+v; want only [git]", tenantListRes.Services)
	}
	projListed, err := h.invoke(t, testToken, "service.list", `{}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("project-scoped service.list: %v", err)
	}
	var projListRes api.ServiceListResult
	decodeResult(t, projListed, &projListRes)
	for _, svc := range projListRes.Services {
		if svc.ServiceID == "git" {
			t.Fatalf("project service.list leaked tenant-scoped service git: %+v", projListRes.Services)
		}
	}

	// Project-scoped admin cannot update or issue credentials for the tenant-scoped service.
	if _, err := h.invokeVersion(t, testToken, "service.update", `{"roles":["engineer"]}`, 1, map[string]string{"service": "git"}); err == nil {
		t.Fatal("project-scoped admin updated tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("project-scoped admin service.update on tenant service = %v; want not_found", err)
	}
	if _, err := h.invokeVersion(t, testToken, "service.credential.issue", `{"ttl_seconds":3600}`, 1, map[string]string{"service": "git"}); err == nil {
		t.Fatal("project-scoped admin issued credential for tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("project-scoped admin service.credential.issue on tenant service = %v; want not_found", err)
	}

	// Tenant-wide admin drives full update -> disable -> enable -> issue -> rotate -> revoke lifecycle.
	updated, err := h.invokeVersion(t, "token-admin", "service.update", `{"roles":["viewer","operator"]}`, 1, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.update: %v", err)
	}
	var updRes api.ServiceUpdateResult
	decodeResult(t, updated, &updRes)
	if updRes.Version != 2 {
		t.Fatalf("service.update version = %d; want 2", updRes.Version)
	}

	disabled, err := h.invokeVersion(t, "token-admin", "service.disable", `{}`, 2, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.disable: %v", err)
	}
	var disRes api.ServiceDisableResult
	decodeResult(t, disabled, &disRes)
	if disRes.State != "disabled" || disRes.Version != 3 {
		t.Fatalf("service.disable = %+v", disRes)
	}

	enabled, err := h.invokeVersion(t, "token-admin", "service.enable", `{}`, 3, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.enable: %v", err)
	}
	var enRes api.ServiceEnableResult
	decodeResult(t, enabled, &enRes)
	if enRes.State != "enabled" || enRes.Version != 4 {
		t.Fatalf("service.enable = %+v", enRes)
	}

	issued, err := h.invokeVersion(t, "token-admin", "service.credential.issue", `{"ttl_seconds":3600}`, 4, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.credential.issue: %v", err)
	}
	var issRes api.ServiceCredentialIssueResult
	decodeResult(t, issued, &issRes)
	if issRes.State != "current" || issRes.Version != 5 || issRes.Token == nil || *issRes.Token == "" {
		t.Fatalf("service.credential.issue = %+v", issRes)
	}

	rotated, err := h.invokeVersion(t, "token-admin", "service.credential.rotate", `{"ttl_seconds":3600}`, 5, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.credential.rotate: %v", err)
	}
	var rotRes api.ServiceCredentialRotateResult
	decodeResult(t, rotated, &rotRes)
	if rotRes.Version != 6 || rotRes.Token == nil || *rotRes.Token == "" {
		t.Fatalf("service.credential.rotate = %+v", rotRes)
	}

	revoked, err := h.invokeVersion(t, "token-admin", "service.credential.revoke", `{}`, 6, map[string]string{"service": "git"})
	if err != nil {
		t.Fatalf("tenant service.credential.revoke: %v", err)
	}
	var revRes api.ServiceCredentialRevokeResult
	decodeResult(t, revoked, &revRes)
	if revRes.Version != 7 || revRes.Invalidated == nil {
		t.Fatalf("service.credential.revoke = %+v", revRes)
	}
}

// TestEngineerProjectServiceSelfServeAndTenantIsolation verifies that
// RoleEngineer can create project-scoped services and issue their initial
// credentials, while remaining strictly barred from creating or issuing
// credentials for tenant-scoped services, granting RoleAdmin, or invoking
// admin-only service lifecycle operations.
func TestEngineerProjectServiceSelfServeAndTenantIsolation(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create", `{"tenant_id":"tenant-a","name":"Tenant A"}`, "eng-svc-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create", `{"project_id":"`+testProject+`","name":"Project A"}`, "eng-svc-project", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	// Seed a tenant-scoped enforcing service owned by admin.
	if _, err := h.invokeKey(t, "token-admin", "service.create", `{"service_id":"tenant-git","roles":["viewer"]}`, "eng-svc-git", nil); err != nil {
		t.Fatalf("admin tenant service.create: %v", err)
	}

	tenantScope := tenancy.Scope{TenantID: testTenant}
	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}

	// Register a tenant-wide engineer and a project-scoped engineer with real committed memberships.
	h.principals.principals["token-tenant-eng"] = identity.Principal{
		ID: "tenant-eng", Kind: identity.KindHuman, Scope: tenantScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, tenantScope, "m-tenant-eng", "tenant-eng", 1, tenancy.RoleEngineer)

	h.principals.principals["token-proj-eng"] = identity.Principal{
		ID: "proj-eng", Kind: identity.KindHuman, Scope: projectScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, projectScope, "m-proj-eng", "proj-eng", 1, tenancy.RoleEngineer)

	// 1. Project-scoped engineer creates a project-scoped service and issues its initial token.
	created, err := h.invokeKey(t, "token-proj-eng", "service.create", `{"service_id":"eng-agent","roles":["engineer"]}`, "eng-create-agent", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("project engineer service.create: %v", err)
	}
	var createRes api.ServiceCreateResult
	decodeResult(t, created, &createRes)
	if createRes.ServiceID != "eng-agent" || createRes.Version != 1 {
		t.Fatalf("service.create = %+v", createRes)
	}
	issued, err := h.invokeVersion(t, "token-proj-eng", "service.credential.issue", `{"ttl_seconds":3600}`, 1, map[string]string{"service": "eng-agent"})
	if err != nil {
		t.Fatalf("project engineer service.credential.issue: %v", err)
	}
	var issRes api.ServiceCredentialIssueResult
	decodeResult(t, issued, &issRes)
	if issRes.Token == nil || *issRes.Token == "" || issRes.Version != 2 {
		t.Fatalf("service.credential.issue = %+v", issRes)
	}

	// 2. Tenant-wide engineer can also create and issue for a project-scoped service.
	created2, err := h.invokeKey(t, "token-tenant-eng", "service.create", `{"service_id":"eng-agent-2","roles":[]}`, "eng-create-agent-2", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("tenant engineer project service.create: %v", err)
	}
	var createRes2 api.ServiceCreateResult
	decodeResult(t, created2, &createRes2)
	if _, err := h.invokeVersion(t, "token-tenant-eng", "service.credential.issue", `{"ttl_seconds":3600}`, createRes2.Version, map[string]string{"service": "eng-agent-2"}); err != nil {
		t.Fatalf("tenant engineer project service.credential.issue: %v", err)
	}

	// 3. Tenant-wide engineer MUST be refused tenant-scoped service.create and
	// tenant-scoped service.credential.issue (403 forbidden).
	if _, err := h.invokeKey(t, "token-tenant-eng", "service.create", `{"service_id":"rogue-tenant-svc","roles":["viewer"]}`, "eng-tenant-create-deny", nil); err == nil {
		t.Fatal("tenant engineer created a tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("tenant engineer tenant service.create = %v; want forbidden", err)
	}
	if _, err := h.invokeVersion(t, "token-tenant-eng", "service.credential.issue", `{"ttl_seconds":3600}`, 1, map[string]string{"service": "tenant-git"}); err == nil {
		t.Fatal("tenant engineer issued credential for tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("tenant engineer tenant service.credential.issue = %v; want forbidden", err)
	}

	// 4. Project-scoped engineer MUST be refused tenant-scoped service.create (403)
	// and cannot reach tenant-scoped service for credential issuance (404).
	if _, err := h.invokeKey(t, "token-proj-eng", "service.create", `{"service_id":"rogue-proj-tenant-svc","roles":["viewer"]}`, "proj-eng-tenant-create-deny", nil); err == nil {
		t.Fatal("project engineer created a tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("project engineer tenant service.create = %v; want forbidden", err)
	}
	if _, err := h.invokeVersion(t, "token-proj-eng", "service.credential.issue", `{"ttl_seconds":3600}`, 1, map[string]string{"service": "tenant-git"}); err == nil {
		t.Fatal("project engineer issued credential for tenant-scoped service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("project engineer tenant service.credential.issue = %v; want not_found", err)
	}

	// 5. Engineer cannot grant RoleAdmin to a service (400 invalid_input).
	if _, err := h.invokeKey(t, "token-proj-eng", "service.create", `{"service_id":"rogue-admin-svc","roles":["admin"]}`, "eng-admin-role-deny", map[string]string{"project": testProject}); err == nil {
		t.Fatal("engineer created a service with admin role")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("engineer service.create roles=[admin] = %v; want invalid_input", err)
	}

	// 6. Engineer cannot call admin-only service lifecycle mutations.
	for _, tc := range []struct {
		op    string
		input string
	}{
		{"service.update", `{"roles":["viewer"]}`},
		{"service.disable", `{}`},
		{"service.enable", `{}`},
		{"service.credential.rotate", `{"ttl_seconds":3600}`},
		{"service.credential.revoke", `{}`},
	} {
		if _, err := h.invokeVersion(t, "token-proj-eng", tc.op, tc.input, 2, map[string]string{"service": "eng-agent"}); err == nil {
			t.Fatalf("engineer unexpectedly succeeded on %s", tc.op)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("engineer %s = %v; want forbidden", tc.op, err)
		}
	}

	// 7. A service account itself cannot create services or issue credentials.
	h.principals.principals["token-svc-eng"] = identity.Principal{
		ID: "eng-agent", Kind: identity.KindService, Scope: projectScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 2,
	}
	if _, err := h.invokeKey(t, "token-svc-eng", "service.create", `{"service_id":"svc-spawns-svc","roles":[]}`, "svc-create-deny", map[string]string{"project": testProject}); err == nil {
		t.Fatal("service created another service")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("service service.create = %v; want forbidden", err)
	}
	if _, err := h.invokeVersion(t, "token-svc-eng", "service.credential.issue", `{"ttl_seconds":3600}`, 1, map[string]string{"service": "eng-agent-2"}); err == nil {
		t.Fatal("service issued a credential")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("service service.credential.issue = %v; want forbidden", err)
	}
}

func TestTenantScopedSecretsCRUDAndRBAC(t *testing.T) {
	h := newHarness(t)
	tenantScope := tenancy.Scope{TenantID: testTenant}
	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}

	// Grant a tenant engineer (non-admin) to prove tenant-wide secret writes require tenant RoleAdmin.
	h.seedMembership(t, tenantScope, "m-tsec-eng", "human-tenant-eng", 1, tenancy.RoleEngineer)
	h.principals.principals["token-tenant-eng"] = identity.Principal{
		ID: "human-tenant-eng", Kind: identity.KindHuman, Scope: tenantScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, projectScope, "m-psec-eng", "human-proj-eng", 1, tenancy.RoleEngineer)
	h.principals.principals["token-proj-eng"] = identity.Principal{
		ID: "human-proj-eng", Kind: identity.KindHuman, Scope: projectScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}

	// 1. Project engineer and tenant engineer are refused on tenant-wide secret.write.
	for _, tok := range []string{"token-proj-eng", "token-tenant-eng"} {
		if _, err := h.invokeKey(t, tok, "secret.write", `{"value":"denied-val"}`, "k-deny-"+tok, map[string]string{"secret": "OPENCODE_API_KEY"}); err == nil {
			t.Fatalf("%s unexpectedly wrote tenant-wide secret", tok)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("%s tenant secret.write err = %v; want forbidden", tok, err)
		}
	}

	// 2. Tenant admin writes, reads metadata, lists, and deletes a tenant-wide secret.
	writtenRaw, err := h.invokeKey(t, "token-admin", "secret.write", `{"value":"tenant-shared-key"}`, "k-tenant-sec-1", map[string]string{"secret": "OPENCODE_API_KEY"})
	if err != nil {
		t.Fatalf("tenant admin secret.write: %v", err)
	}
	var written api.SecretWriteResult
	decodeResult(t, writtenRaw, &written)
	if written.Name != "OPENCODE_API_KEY" || written.Version != 1 {
		t.Fatalf("written = %+v; want OPENCODE_API_KEY v1", written)
	}

	listRaw, err := h.invoke(t, "token-admin", "secret.metadata.list", `{}`, nil)
	if err != nil {
		t.Fatalf("tenant admin secret.metadata.list: %v", err)
	}
	var listed api.SecretMetadataListResult
	decodeResult(t, listRaw, &listed)
	if len(listed.Secrets) != 1 || listed.Secrets[0].Name != "OPENCODE_API_KEY" {
		t.Fatalf("tenant secret list = %+v; want [OPENCODE_API_KEY]", listed.Secrets)
	}

	// 3. Project-scoped secret list does NOT leak tenant-wide secret rows as project rows.
	projListRaw, err := h.invoke(t, testToken, "secret.metadata.list", `{}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("project secret.metadata.list: %v", err)
	}
	var projListed api.SecretMetadataListResult
	decodeResult(t, projListRaw, &projListed)
	if len(projListed.Secrets) != 0 {
		t.Fatalf("project secret list = %+v; want empty", projListed.Secrets)
	}

	// 4. Tenant engineer cannot delete the tenant-wide secret; tenant admin can.
	if _, err := h.invokeVersion(t, "token-tenant-eng", "secret.delete", `{}`, 1, map[string]string{"secret": "OPENCODE_API_KEY"}); err == nil {
		t.Fatal("tenant engineer unexpectedly deleted tenant-wide secret")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("tenant engineer secret.delete err = %v; want forbidden", err)
	}
	if _, err := h.invokeVersion(t, "token-admin", "secret.delete", `{}`, 1, map[string]string{"secret": "OPENCODE_API_KEY"}); err != nil {
		t.Fatalf("tenant admin secret.delete: %v", err)
	}
}
