package opsapp_test

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// TestActorVerifySetsProjectScopedOnlyForOwningProjectEnabledServices proves
// that actor.verify marks Principal.ProjectScoped = true ONLY for an enabled
// service explicitly scoped to the exact tenant and project owning the
// resource binding — never for tenant-scoped services, humans, executions,
// disabled services, or services from other projects or tenants.
func TestActorVerifySetsProjectScopedOnlyForOwningProjectEnabledServices(t *testing.T) {
	h := newHarness(t)
	setUpVerifyBinding(t, h)

	projScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	otherProjScope := tenancy.Scope{TenantID: testTenant, ProjectID: "project-other"}
	otherTenantScope := tenancy.Scope{TenantID: "tenant-other", ProjectID: testProject}
	tenantScope := tenancy.Scope{TenantID: testTenant}

	// Create real service accounts in the store so CheckPrincipalEnabled
	// confirms live service state on commit.
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"project_id":"`+testProject+`","service_id":"svc-proj-enabled","roles":[]}`, "svc-proj-create", nil); err != nil {
		t.Fatalf("service.create(proj): %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "service.create",
		`{"service_id":"svc-tenant-wide","roles":[]}`, "svc-tenant-create", nil); err != nil {
		t.Fatalf("service.create(tenant): %v", err)
	}

	h.verifierPrincipals.principals["tok-proj-svc"] = identity.Principal{
		ID:      "svc-proj-enabled",
		Kind:    identity.KindService,
		Scope:   projScope,
		Enabled: true,
		Version: 1,
	}
	h.verifierPrincipals.principals["tok-tenant-svc"] = identity.Principal{
		ID:      "svc-tenant-wide",
		Kind:    identity.KindService,
		Scope:   tenantScope,
		Enabled: true,
		Version: 1,
	}
	h.verifierPrincipals.principals["tok-disabled-svc"] = identity.Principal{
		ID:      "svc-proj-disabled",
		Kind:    identity.KindService,
		Scope:   projScope,
		Enabled: false,
		Version: 1,
	}
	h.verifierPrincipals.principals["tok-other-proj-svc"] = identity.Principal{
		ID:      "svc-other-proj",
		Kind:    identity.KindService,
		Scope:   otherProjScope,
		Enabled: true,
		Version: 1,
	}
	h.verifierPrincipals.principals["tok-other-tenant-svc"] = identity.Principal{
		ID:      "svc-other-tenant",
		Kind:    identity.KindService,
		Scope:   otherTenantScope,
		Enabled: true,
		Version: 1,
	}

	// 1. Enabled service in owning project -> ProjectScoped == true.
	res, err := h.invoke(t, "token-service", "actor.verify", verifyRequest(t, "tok-proj-svc"), nil)
	if err != nil {
		t.Fatalf("actor.verify(proj-svc): %v", err)
	}
	var got api.VerifyResponse
	decodeResult(t, res, &got)
	if got.Principal.Kind != "service" || got.Principal.ID != "svc-proj-enabled" || !got.Principal.ProjectScoped {
		t.Fatalf("proj-svc VerifyResponse = %+v; want kind=service id=svc-proj-enabled project_scoped=true", got)
	}

	// 2. Enabled tenant-scoped service -> verified, but ProjectScoped == false!
	res, err = h.invoke(t, "token-service", "actor.verify", verifyRequest(t, "tok-tenant-svc"), nil)
	if err != nil {
		t.Fatalf("actor.verify(tenant-svc): %v", err)
	}
	var tenantGot api.VerifyResponse
	decodeResult(t, res, &tenantGot)
	if tenantGot.Principal.Kind != "service" || tenantGot.Principal.ID != "svc-tenant-wide" || tenantGot.Principal.ProjectScoped {
		t.Fatalf("tenant-svc VerifyResponse = %+v; want project_scoped=false", tenantGot)
	}

	// 3. Human actor -> ProjectScoped == false.
	res, err = h.invoke(t, "token-service", "actor.verify", verifyRequest(t, "actor-engineer"), nil)
	if err != nil {
		t.Fatalf("actor.verify(human): %v", err)
	}
	var humanGot api.VerifyResponse
	decodeResult(t, res, &humanGot)
	if humanGot.Principal.Kind != "human" || humanGot.Principal.ProjectScoped {
		t.Fatalf("human VerifyResponse = %+v; want kind=human project_scoped=false", humanGot)
	}

	// 4. Disabled, other-project, and other-tenant services -> Forbidden.
	for _, tc := range []struct {
		name  string
		token string
	}{
		{"disabled service", "tok-disabled-svc"},
		{"other-project service", "tok-other-proj-svc"},
		{"other-tenant service", "tok-other-tenant-svc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := h.invoke(t, "token-service", "actor.verify", verifyRequest(t, tc.token), nil); err == nil {
				t.Fatalf("%s unexpectedly succeeded", tc.name)
			} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
				t.Fatalf("%s err = %v; want fault.Forbidden", tc.name, err)
			}
		})
	}
}

// TestRepositoryCreatePresetsAndDeclarativePolicyOps exercises repository.create
// (--open, --empty), repository.grant, and repository.protect authorization and
// strict tenant/project ownership isolation.
func TestRepositoryCreatePresetsAndDeclarativePolicyOps(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      "git",
		trustedOrigins: []string{"https://git.example.test"},
		publicGitURL:   "https://git.example.test/git",
		initialCommit:  strings.Repeat("a", 40),
		policyCommit:   strings.Repeat("b", 40),
	}
	h := newHarnessWithProvisioner(t, provisioner)

	// Setup tenant + two projects (proj-a and proj-b).
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "ten-a", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	for _, p := range []string{"proj-a", "proj-b"} {
		if _, err := h.invokeKey(t, "token-admin", "project.create",
			`{"project_id":"`+p+`","name":"Project `+p+`"}`, "create-"+p, nil); err != nil {
			t.Fatalf("project.create %s: %v", p, err)
		}
	}

	// Add an engineer, a service account in proj-a, and a project-scoped admin in proj-b.
	h.principals.principals["token-eng-a"] = identity.Principal{
		ID:      "usr-eng-a",
		Kind:    identity.KindHuman,
		Scope:   tenancy.Scope{TenantID: testTenant, ProjectID: "proj-a"},
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}
	h.principals.principals["token-svc-a"] = identity.Principal{
		ID:      "svc-ci-a",
		Kind:    identity.KindService,
		Scope:   tenancy.Scope{TenantID: testTenant, ProjectID: "proj-a"},
		Roles:   []tenancy.Role{tenancy.RoleEngineer, tenancy.RoleOperator},
		Enabled: true,
		Version: 1,
	}
	h.principals.principals["token-admin-b"] = identity.Principal{
		ID:      "usr-admin-b",
		Kind:    identity.KindHuman,
		Scope:   tenancy.Scope{TenantID: testTenant, ProjectID: "proj-b"},
		Roles:   []tenancy.Role{tenancy.RoleAdmin},
		Enabled: true,
		Version: 1,
	}
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"project_id":"proj-b","principal_id":"usr-admin-b","roles":["admin"]}`, "grant-admin-b", nil); err != nil {
		t.Fatalf("membership.grant usr-admin-b: %v", err)
	}

	// 1. repository.create with policy: "open" and init: false forwards both.
	createRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"proj-a","name":"proto/app","policy":"open","init":false}`, "create-proto", nil)
	if err != nil {
		t.Fatalf("repository.create(open, init=false): %v", err)
	}
	var created api.RepositoryCreateResult
	decodeResult(t, createRaw, &created)
	if created.Policy != "open" || created.Name != "proto/app" {
		t.Fatalf("created = %+v; want policy=open name=proto/app", created)
	}
	if len(provisioner.calls) != 1 || provisioner.calls[0].Policy != "open" || provisioner.calls[0].Init == nil || *provisioner.calls[0].Init {
		t.Fatalf("provisioner call = %+v; want policy=open init=false", provisioner.calls)
	}

	// Unknown policy is rejected with InvalidInput.
	if _, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"proj-a","name":"proto/bad","policy":"freeform"}`, "create-bad", nil); err == nil {
		t.Fatal("expected error for unknown policy")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("unknown policy err = %v; want InvalidInput", err)
	}

	// 2. Non-admin humans and services are FORBIDDEN on repository.grant and repository.protect.
	for _, tok := range []string{"token-eng-a", "token-svc-a"} {
		if _, err := h.invoke(t, tok, "repository.grant",
			`{"project_id":"proj-a","repository":"proto/app","service_id":"svc-ci-a","refs":"refs/heads/main","permission":"RW+"}`, nil); err == nil {
			t.Fatalf("%s allowed repository.grant", tok)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("%s repository.grant err = %v; want Forbidden", tok, err)
		}
		if _, err := h.invoke(t, tok, "repository.protect",
			`{"project_id":"proj-a","repository":"proto/app"}`, nil); err == nil {
			t.Fatalf("%s allowed repository.protect", tok)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("%s repository.protect err = %v; want Forbidden", tok, err)
		}
	}

	// 3. Cross-project isolation: admin of proj-b CANNOT grant/protect proj-a's repository!
	if _, err := h.invoke(t, "token-admin-b", "repository.grant",
		`{"project_id":"proj-b","repository":"proto/app","service_id":"evil-svc","refs":"refs/heads/main","permission":"RW+"}`, nil); err == nil {
		t.Fatal("proj-b admin allowed to grant on proj-a repo")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("cross-project grant err = %v; want NotFound", err)
	}
	if _, err := h.invoke(t, "token-admin-b", "repository.protect",
		`{"project_id":"proj-b","repository":"proto/app"}`, nil); err == nil {
		t.Fatal("proj-b admin allowed to protect proj-a repo")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("cross-project protect err = %v; want NotFound", err)
	}
	if len(provisioner.grantCalls) != 0 || len(provisioner.protectCalls) != 0 {
		t.Fatalf("cross-project calls leaked to provisioner: grant=%d protect=%d", len(provisioner.grantCalls), len(provisioner.protectCalls))
	}

	// 4. Admin of owning project proj-a succeeds on grant and protect, passing owning ResourceID!
	grantRaw, err := h.invoke(t, "token-admin", "repository.grant",
		`{"project_id":"proj-a","repository":"proto/app","service_id":"ci-bot","refs":"refs/heads/work/","permission":"RW+"}`, nil)
	if err != nil {
		t.Fatalf("repository.grant: %v", err)
	}
	var granted api.RepositoryGrantResult
	decodeResult(t, grantRaw, &granted)
	if granted.Repository != "proto/app" || granted.Principal != "ci-bot" || granted.Refs != "refs/heads/work/" || granted.Permission != "RW+" || !granted.Changed {
		t.Fatalf("granted = %+v", granted)
	}
	if len(provisioner.grantCalls) != 1 || provisioner.grantCalls[0].ResourceID != "git-proto-app" {
		t.Fatalf("grantCalls = %+v; want ResourceID=git-proto-app", provisioner.grantCalls)
	}

	// Grant by role maps to @<role>.
	roleGrantRaw, err := h.invoke(t, "token-admin", "repository.grant",
		`{"project_id":"proj-a","repository":"proto/app","role":"service","refs":"refs/heads/work/","permission":"RW+"}`, nil)
	if err != nil {
		t.Fatalf("repository.grant(role=service): %v", err)
	}
	var roleGranted api.RepositoryGrantResult
	decodeResult(t, roleGrantRaw, &roleGranted)
	if roleGranted.Principal != "@service" {
		t.Fatalf("roleGranted.Principal = %q; want @service", roleGranted.Principal)
	}

	// Protect defaults branch to main and reviewer to reviewer.
	protectRaw, err := h.invoke(t, "token-admin", "repository.protect",
		`{"project_id":"proj-a","repository":"proto/app"}`, nil)
	if err != nil {
		t.Fatalf("repository.protect: %v", err)
	}
	var protected api.RepositoryProtectResult
	decodeResult(t, protectRaw, &protected)
	if protected.Repository != "proto/app" || protected.Branch != "main" || protected.Reviewer != "reviewer" || protected.ApproveRebase != "disjoint" || !protected.Changed {
		t.Fatalf("protected = %+v", protected)
	}
	if len(provisioner.protectCalls) != 1 || provisioner.protectCalls[0].ResourceID != "git-proto-app" {
		t.Fatalf("protectCalls = %+v; want ResourceID=git-proto-app", provisioner.protectCalls)
	}

	// 5. Unconfigured companion fails closed with DependencyUnavailable.
	unconfigured := newHarness(t)
	if _, err := unconfigured.invoke(t, "token-admin", "repository.grant",
		`{"project_id":"`+testProject+`","repository":"proto/app","service_id":"ci-bot","refs":"refs/heads/work/","permission":"RW+"}`, nil); err == nil {
		t.Fatal("unconfigured grant succeeded")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
		t.Fatalf("unconfigured grant err = %v; want DependencyUnavailable", err)
	}
	if _, err := unconfigured.invoke(t, "token-admin", "repository.protect",
		`{"project_id":"`+testProject+`","repository":"proto/app"}`, nil); err == nil {
		t.Fatal("unconfigured protect succeeded")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
		t.Fatalf("unconfigured protect err = %v; want DependencyUnavailable", err)
	}
}
