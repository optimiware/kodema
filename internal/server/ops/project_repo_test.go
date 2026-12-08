package opsapp_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	opsapp "github.com/optimiware/kodema/internal/server/ops"
	"github.com/optimiware/kodema/internal/transport/ops"
)

type fakeRepositoryProvisioner struct {
	serviceID      string
	trustedOrigins []string
	publicGitURL   string
	calls          []opsapp.RepositoryProvisionRequest
	grantCalls     []opsapp.RepositoryGrantRequest
	protectCalls   []opsapp.RepositoryProtectRequest
	created        map[string]bool
	failErr        error
	omitCloneURL   bool
	initialCommit  string
	policyCommit   string
}

func (f *fakeRepositoryProvisioner) DefaultServiceID(tenantID id.TenantID) string {
	return strings.ReplaceAll(f.serviceID, "{tenant}", string(tenantID))
}

func (f *fakeRepositoryProvisioner) DefaultTrustedOrigins(tenantID id.TenantID) []string {
	if len(f.trustedOrigins) == 0 {
		return nil
	}
	out := make([]string, 0, len(f.trustedOrigins))
	for _, origin := range f.trustedOrigins {
		out = append(out, strings.ReplaceAll(origin, "{tenant}", string(tenantID)))
	}
	return out
}

func (f *fakeRepositoryProvisioner) CloneURL(tenantID id.TenantID, repository string) string {
	if f.publicGitURL == "" {
		return ""
	}
	return strings.ReplaceAll(f.publicGitURL, "{tenant}", string(tenantID)) + "/" + repository + ".git"
}

func (f *fakeRepositoryProvisioner) ProvisionRepository(_ context.Context, req opsapp.RepositoryProvisionRequest) (opsapp.RepositoryProvisionResult, error) {
	f.calls = append(f.calls, req)
	if f.failErr != nil {
		return opsapp.RepositoryProvisionResult{}, f.failErr
	}
	if f.created == nil {
		f.created = make(map[string]bool)
	}
	wasCreated := !f.created[req.Repository]
	f.created[req.Repository] = true
	cloneURL := ""
	if !f.omitCloneURL {
		cloneURL = f.CloneURL(req.TenantID, req.Repository)
	}
	return opsapp.RepositoryProvisionResult{
		Repository:    req.Repository,
		DefaultBranch: req.DefaultBranch,
		Policy:        req.Policy,
		InitialCommit: f.initialCommit,
		CloneURL:      cloneURL,
		Created:       wasCreated,
	}, nil
}

func (f *fakeRepositoryProvisioner) GrantRepository(_ context.Context, req opsapp.RepositoryGrantRequest) (opsapp.RepositoryGrantResult, error) {
	f.grantCalls = append(f.grantCalls, req)
	if f.failErr != nil {
		return opsapp.RepositoryGrantResult{}, f.failErr
	}
	return opsapp.RepositoryGrantResult{
		Repository:   req.Repository,
		Principal:    req.Principal,
		Refs:         req.Refs,
		Permission:   req.Permission,
		Changed:      true,
		PolicyCommit: f.policyCommit,
	}, nil
}

func (f *fakeRepositoryProvisioner) ProtectRepository(_ context.Context, req opsapp.RepositoryProtectRequest) (opsapp.RepositoryProtectResult, error) {
	f.protectCalls = append(f.protectCalls, req)
	if f.failErr != nil {
		return opsapp.RepositoryProtectResult{}, f.failErr
	}
	return opsapp.RepositoryProtectResult{
		Repository:    req.Repository,
		Branch:        req.Branch,
		Reviewer:      req.Reviewer,
		ApproveRebase: api.DefaultRepositoryApproveRebaseMode,
		Changed:       true,
		PolicyCommit:  f.policyCommit,
	}, nil
}

func newHarnessWithProvisioner(t *testing.T, provisioner opsapp.RepositoryProvisioner) *harness {
	t.Helper()
	h := newHarness(t)
	h.deps.Repositories = provisioner
	bindings, err := opsapp.Bindings(h.deps)
	if err != nil {
		t.Fatalf("opsapp.Bindings: %v", err)
	}
	router, err := ops.NewRouter(ops.Config{
		Principals: h.principals,
		Scopes:     h.ownership,
		Executions: h.ownership,
		Bindings:   bindings,
	})
	if err != nil {
		t.Fatalf("ops.NewRouter: %v", err)
	}
	h.bindingsTable = bindings
	h.router = router
	return h
}

// TestProjectCreateInitialMembershipsAndDefaultTenant verifies project.create
// initializes creator membership, supports copy_members_from and creator_roles,
// defaults tenant_id when omitted (REST /api/v1/projects & MCP), and preserves
// strict admin-only authorization and tenant isolation.
func TestProjectCreateInitialMembershipsAndDefaultTenant(t *testing.T) {
	h := newHarness(t)

	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "t-create", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}

	// 1. Create project without tenant_id (MCP / alternate REST path): creator
	// automatically receives default project roles so they are not locked out.
	raw, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-auto","name":"Auto Project"}`, "p-auto", nil)
	if err != nil {
		t.Fatalf("project.create without tenant_id: %v", err)
	}
	var created api.ProjectCreateResult
	decodeResult(t, raw, &created)
	if created.ProjectID != "proj-auto" || created.Version != 1 {
		t.Fatalf("created = %+v; want proj-auto v1", created)
	}

	listedRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-auto"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-auto: %v", err)
	}
	var listed api.MembershipListResult
	decodeResult(t, listedRaw, &listed)
	if len(listed.Memberships) != 1 || listed.Memberships[0].PrincipalID != testAdmin {
		t.Fatalf("proj-auto memberships = %+v; want creator %s", listed.Memberships, testAdmin)
	}
	wantDefaultRoles := []string{"admin", "engineer", "reviewer", "operator", "viewer"}
	if !reflect.DeepEqual(listed.Memberships[0].Roles, wantDefaultRoles) {
		t.Fatalf("creator roles = %v; want %v", listed.Memberships[0].Roles, wantDefaultRoles)
	}

	// Idempotent retry replays cleanly without failing on existing membership.
	replayedRaw, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-auto","name":"Auto Project"}`, "p-auto", nil)
	if err != nil {
		t.Fatalf("project.create replay: %v", err)
	}
	var replayed api.ProjectCreateResult
	decodeResult(t, replayedRaw, &replayed)
	if replayed != created {
		t.Fatalf("replayed = %+v; want %+v", replayed, created)
	}

	// 2. Grant an engineer into proj-auto, then create proj-copy with
	// copy_members_from="proj-auto" and verify both members are copied.
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"project_id":"proj-auto","principal_id":"engineer-9","roles":["engineer","reviewer"]}`, "grant-e9", nil); err != nil {
		t.Fatalf("membership.grant engineer-9: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-copy","name":"Copied","copy_members_from":"proj-auto"}`, "p-copy", nil); err != nil {
		t.Fatalf("project.create copy_members_from: %v", err)
	}
	copiedRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-copy"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-copy: %v", err)
	}
	var copied api.MembershipListResult
	decodeResult(t, copiedRaw, &copied)
	byPrincipal := make(map[string][]string, len(copied.Memberships))
	for _, m := range copied.Memberships {
		byPrincipal[m.PrincipalID] = m.Roles
	}
	if !reflect.DeepEqual(byPrincipal["engineer-9"], []string{"engineer", "reviewer"}) {
		t.Fatalf("copied engineer-9 roles = %v; want [engineer reviewer]", byPrincipal["engineer-9"])
	}
	if !reflect.DeepEqual(byPrincipal[testAdmin], wantDefaultRoles) {
		t.Fatalf("copied admin roles = %v; want %v", byPrincipal[testAdmin], wantDefaultRoles)
	}

	// 3. Explicit creator_roles overrides creator's initial roles; empty slice
	// opts out of auto-granting the creator.
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-custom","name":"Custom","creator_roles":["admin","engineer"]}`, "p-custom", nil); err != nil {
		t.Fatalf("project.create custom creator_roles: %v", err)
	}
	customRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-custom"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-custom: %v", err)
	}
	var custom api.MembershipListResult
	decodeResult(t, customRaw, &custom)
	if len(custom.Memberships) != 1 || !reflect.DeepEqual(custom.Memberships[0].Roles, []string{"admin", "engineer"}) {
		t.Fatalf("proj-custom memberships = %+v; want [admin engineer]", custom.Memberships)
	}

	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-empty","name":"Empty","creator_roles":[]}`, "p-empty", nil); err != nil {
		t.Fatalf("project.create empty creator_roles: %v", err)
	}
	emptyRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-empty"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-empty: %v", err)
	}
	var empty api.MembershipListResult
	decodeResult(t, emptyRaw, &empty)
	if len(empty.Memberships) != 0 {
		t.Fatalf("proj-empty memberships = %+v; want empty", empty.Memberships)
	}

	// 4. Nonexistent copy_members_from fails with not_found BEFORE creating project.
	_, err = h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-missing-src","name":"Missing","copy_members_from":"does-not-exist"}`, "p-missing", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("missing copy_members_from err = %v; want not_found", err)
	}
	if _, exists := h.store.Snapshot(tenancy.Scope{TenantID: testTenant}, "projects", "proj-missing-src"); exists {
		t.Fatal("project.create created project despite missing copy_members_from")
	}

	// 5. Security: non-admin / project-scoped caller cannot create project or
	// escalate roles.
	_, err = h.invokeKey(t, testToken, "project.create",
		`{"project_id":"proj-escalate","name":"Escalate","creator_roles":["admin"]}`, "p-esc", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("non-admin project.create err = %v; want forbidden", err)
	}

	// 6. project.list without tenant_id defaults to caller's authenticated tenant.
	projListRaw, err := h.invoke(t, "token-admin", "project.list", `{}`, nil)
	if err != nil {
		t.Fatalf("project.list without tenant_id: %v", err)
	}
	var projList api.ProjectListResult
	decodeResult(t, projListRaw, &projList)
	if len(projList.Projects) < 4 {
		t.Fatalf("project.list returned %d projects; want at least 4: %+v", len(projList.Projects), projList.Projects)
	}

	// Foreign tenant_id is still uniformly not_found.
	_, err = h.invoke(t, "token-admin", "project.list", `{"tenant_id":"tenant-other"}`, nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("foreign tenant project.list err = %v; want not_found", err)
	}
}

// TestRepositoryCreateAndListHandlers verifies repository.create and
// repository.list coordination between resource bindings and the Git companion
// port, including defaults, idempotent replay, auth boundaries, and fail-closed
// behavior when unconfigured.
func TestRepositoryCreateAndListHandlers(t *testing.T) {
	// 1. Unconfigured Git companion fails closed without registering a binding.
	unconfigured := newHarness(t)
	_, err := unconfigured.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"demo"}`, "repo-unconf", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
		t.Fatalf("unconfigured repository.create err = %v; want dependency_unavailable", err)
	}

	// 2. Configured Git companion coordinates binding + HTTP provisioning.
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      testService,
		trustedOrigins: []string{"https://127.0.0.1:8443", "https://host.containers.internal:8443"},
		publicGitURL:   "https://127.0.0.1:8443/git",
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "repo-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "repo-proj", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"project_id":"`+testProject+`","service_id":"`+testService+`","roles":["viewer"]}`, "repo-svc", nil); err != nil {
		t.Fatalf("service.create: %v", err)
	}

	// Non-admin engineer is refused repository.create.
	h.principals.principals["token-engineer-only"] = identity.Principal{
		ID:      "engineer-only",
		Kind:    identity.KindHuman,
		Scope:   tenancy.Scope{TenantID: testTenant, ProjectID: testProject},
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}
	_, err = h.invokeKey(t, "token-engineer-only", "repository.create",
		`{"project_id":"`+testProject+`","name":"denied"}`, "repo-denied", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("engineer repository.create err = %v; want forbidden", err)
	}
	if len(provisioner.calls) != 0 {
		t.Fatalf("provisioner called %d times on forbidden request; want 0", len(provisioner.calls))
	}

	// Admin creates repository with instance-derived defaults.
	createRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"shop/web"}`, "repo-create-1", nil)
	if err != nil {
		t.Fatalf("repository.create: %v", err)
	}
	var created api.RepositoryCreateResult
	decodeResult(t, createRaw, &created)
	if created.Name != "shop/web" ||
		created.ResourceID != "git-shop-web" ||
		created.BindingID != "git-shop-web" ||
		created.EnforcingService != testService ||
		created.DefaultBranch != "main" ||
		created.CloneURL != "https://127.0.0.1:8443/git/shop/web.git" ||
		created.Version != 1 ||
		!created.Created {
		t.Fatalf("unexpected repository.create result: %+v", created)
	}
	if !reflect.DeepEqual(created.TrustedOrigins, provisioner.trustedOrigins) {
		t.Fatalf("trusted_origins = %v; want %v", created.TrustedOrigins, provisioner.trustedOrigins)
	}
	if len(provisioner.calls) != 1 || provisioner.calls[0].ResourceID != "git-shop-web" || provisioner.calls[0].DefaultBranch != "main" {
		t.Fatalf("provisioner calls = %+v", provisioner.calls)
	}

	// Verify the underlying resource binding has git operations & reportable events.
	bindingRaw, err := h.invoke(t, testToken, "resource.binding.read",
		`{"binding_id":"git-shop-web"}`, map[string]string{"binding": "git-shop-web"})
	if err != nil {
		t.Fatalf("resource.binding.read: %v", err)
	}
	var binding api.ResourceBindingReadResult
	decodeResult(t, bindingRaw, &binding)
	if !reflect.DeepEqual(binding.Operations, []string{"git.read", "git.ref.update"}) {
		t.Fatalf("binding operations = %v", binding.Operations)
	}
	if !reflect.DeepEqual(binding.ReportableEvents, []string{"git.ref.updated"}) {
		t.Fatalf("binding reportable_events = %v", binding.ReportableEvents)
	}

	// Idempotent retry with same key converges without failing.
	retryRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"shop/web"}`, "repo-create-1", nil)
	if err != nil {
		t.Fatalf("repository.create retry: %v", err)
	}
	var retried api.RepositoryCreateResult
	decodeResult(t, retryRaw, &retried)
	if retried.Version != 1 || retried.Created {
		t.Fatalf("retried = %+v; want version=1 created=false", retried)
	}

	// Create a second repo with custom branch and explicit resource_id.
	customRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"infra","default_branch":"trunk","resource_id":"repo-infra"}`, "repo-create-2", nil)
	if err != nil {
		t.Fatalf("repository.create custom: %v", err)
	}
	var customRepo api.RepositoryCreateResult
	decodeResult(t, customRaw, &customRepo)
	if customRepo.DefaultBranch != "trunk" || customRepo.ResourceID != "repo-infra" || customRepo.BindingID != "repo-infra" {
		t.Fatalf("custom repo = %+v", customRepo)
	}

	// Register a non-git binding to verify repository.list filters to Git repos only.
	if _, err := h.invokeKey(t, "token-admin", "resource.binding.register",
		`{"binding_id":"webhook-1","resource_id":"wh-1","enforcing_service":"`+testService+`","trusted_origins":[],"operations":[],"reportable_events":[],"metadata":{"kind":"webhook"}}`,
		"reg-wh", map[string]string{"project": testProject}); err != nil {
		t.Fatalf("resource.binding.register webhook: %v", err)
	}

	// repository.list (callable by any project member, e.g. engineer) lists only Git repos.
	listRaw, err := h.invoke(t, testToken, "repository.list", `{"project_id":"`+testProject+`"}`, nil)
	if err != nil {
		t.Fatalf("repository.list: %v", err)
	}
	var listRes api.RepositoryListResult
	decodeResult(t, listRaw, &listRes)
	if len(listRes.Repositories) != 2 {
		b, _ := json.Marshal(listRes)
		t.Fatalf("repository.list = %s; want 2 repositories", b)
	}
	if listRes.Repositories[0].Name != "shop/web" || listRes.Repositories[0].CloneURL != "https://127.0.0.1:8443/git/shop/web.git" {
		t.Fatalf("repo[0] = %+v", listRes.Repositories[0])
	}
	if listRes.Repositories[1].Name != "infra" || listRes.Repositories[1].DefaultBranch != "trunk" {
		t.Fatalf("repo[1] = %+v", listRes.Repositories[1])
	}
}

// TestProjectCreateEmptyCreatorRolesGoClientAndIdempotencyConflict verifies
// that a Go client marshaling CreatorRoles: &[]string{} serializes
// "creator_roles":[], creates a project with zero memberships, and retrying the
// same idempotency key with CreatorRoles: nil fails with idempotency_conflict
// instead of colliding receipts and granting default roles.
func TestProjectCreateEmptyCreatorRolesGoClientAndIdempotencyConflict(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "t-create-empty", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}

	emptyRoles := []string{}
	emptyPayload, err := json.Marshal(api.ProjectCreateRequest{
		ProjectID:    "proj-go-empty",
		Name:         "Go Empty",
		CreatorRoles: &emptyRoles,
	})
	if err != nil {
		t.Fatalf("marshal empty CreatorRoles request: %v", err)
	}
	if string(emptyPayload) != `{"project_id":"proj-go-empty","name":"Go Empty","creator_roles":[]}` {
		t.Fatalf("empty CreatorRoles JSON = %s; want explicit creator_roles:[]", emptyPayload)
	}

	if _, err := h.invokeKey(t, "token-admin", "project.create", string(emptyPayload), "p-go-empty", nil); err != nil {
		t.Fatalf("project.create with &[]string{}: %v", err)
	}
	listedRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-go-empty"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-go-empty: %v", err)
	}
	var listed api.MembershipListResult
	decodeResult(t, listedRaw, &listed)
	if len(listed.Memberships) != 0 {
		t.Fatalf("proj-go-empty memberships = %+v; want 0", listed.Memberships)
	}

	nilPayload, err := json.Marshal(api.ProjectCreateRequest{
		ProjectID:    "proj-go-empty",
		Name:         "Go Empty",
		CreatorRoles: nil,
	})
	if err != nil {
		t.Fatalf("marshal nil CreatorRoles request: %v", err)
	}
	if string(nilPayload) != `{"project_id":"proj-go-empty","name":"Go Empty"}` {
		t.Fatalf("nil CreatorRoles JSON = %s; want omitted creator_roles", nilPayload)
	}

	_, err = h.invokeKey(t, "token-admin", "project.create", string(nilPayload), "p-go-empty", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.ChangedIdempotencyContent {
		t.Fatalf("retry same key with CreatorRoles:nil err = %v; want idempotency_conflict", err)
	}

	listedRaw, err = h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-go-empty"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-go-empty after conflict: %v", err)
	}
	listed = api.MembershipListResult{}
	decodeResult(t, listedRaw, &listed)
	if len(listed.Memberships) != 0 {
		t.Fatalf("proj-go-empty memberships after conflict = %+v; want 0", listed.Memberships)
	}
}

// TestProjectCreateCopyMembersFromRefusesRevokedAdminBeforeProbingSource proves
// a revoked tenant-admin calling project.create with copy_members_from receives
// forbidden regardless of whether the source project exists.
func TestProjectCreateCopyMembersFromRefusesRevokedAdminBeforeProbingSource(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "t-create-revoked", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-existing","name":"Existing"}`, "p-existing", nil); err != nil {
		t.Fatalf("project.create proj-existing: %v", err)
	}

	// Token still asserts tenant admin role, but principal has no active
	// tenant membership in the store (revoked).
	h.principals.principals["token-revoked-admin"] = identity.Principal{
		ID:      "admin-revoked",
		Kind:    identity.KindHuman,
		Scope:   tenancy.Scope{TenantID: testTenant},
		Roles:   []tenancy.Role{tenancy.RoleAdmin},
		Enabled: true,
		Version: 1,
	}

	for _, tc := range []struct {
		name   string
		source string
		key    string
	}{
		{name: "existing source project", source: "proj-existing", key: "revoked-existing"},
		{name: "nonexistent source project", source: "proj-does-not-exist", key: "revoked-missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := h.invokeKey(t, "token-revoked-admin", "project.create",
				`{"project_id":"proj-probed","name":"Probed","copy_members_from":"`+tc.source+`"}`, tc.key, nil)
			if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
				t.Fatalf("revoked admin copy_members_from=%q err = %v; want forbidden", tc.source, err)
			}
		})
	}
}

// TestProjectCreateCopyMembersFromReplayIgnoresSourceDrift verifies that
// replaying project.create with copy_members_from after source project
// memberships change neither fails with idempotency_conflict nor leaks newly
// added source members into the already-created project.
func TestProjectCreateCopyMembersFromReplayIgnoresSourceDrift(t *testing.T) {
	h := newHarness(t)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "t-create-drift", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"proj-src","name":"Source"}`, "p-src", nil); err != nil {
		t.Fatalf("project.create proj-src: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"project_id":"proj-src","principal_id":"engineer-9","roles":["engineer","reviewer"]}`, "grant-e9-v1", nil); err != nil {
		t.Fatalf("membership.grant engineer-9: %v", err)
	}

	createBody := `{"project_id":"proj-dst","name":"Dest","copy_members_from":"proj-src"}`
	firstRaw, err := h.invokeKey(t, "token-admin", "project.create", createBody, "p-copy-drift", nil)
	if err != nil {
		t.Fatalf("project.create proj-dst: %v", err)
	}
	var first api.ProjectCreateResult
	decodeResult(t, firstRaw, &first)

	// Also create a project with copy_members_from and explicit empty creator_roles.
	emptyCopyBody := `{"project_id":"proj-dst-empty","name":"Dest Empty","copy_members_from":"proj-src","creator_roles":[]}`
	if _, err := h.invokeKey(t, "token-admin", "project.create", emptyCopyBody, "p-copy-empty-drift", nil); err != nil {
		t.Fatalf("project.create proj-dst-empty: %v", err)
	}

	// Mutate proj-src memberships after proj-dst creation: update engineer-9's
	// roles and add a brand-new member viewer-new.
	if _, err := h.invokeVersion(t, "token-admin", "membership.grant",
		`{"project_id":"proj-src","principal_id":"engineer-9","roles":["engineer","reviewer","operator"]}`,
		1, nil); err != nil {
		t.Fatalf("membership.grant engineer-9 v2: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"project_id":"proj-src","principal_id":"viewer-new","roles":["viewer"]}`, "grant-viewer-new", nil); err != nil {
		t.Fatalf("membership.grant viewer-new: %v", err)
	}

	// Replay both project.create requests with their original idempotency keys.
	replayRaw, err := h.invokeKey(t, "token-admin", "project.create", createBody, "p-copy-drift", nil)
	if err != nil {
		t.Fatalf("project.create replay after source drift: %v", err)
	}
	var replayed api.ProjectCreateResult
	decodeResult(t, replayRaw, &replayed)
	if replayed != first {
		t.Fatalf("replayed = %+v; want %+v", replayed, first)
	}

	dstRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-dst"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-dst: %v", err)
	}
	var dstList api.MembershipListResult
	decodeResult(t, dstRaw, &dstList)
	byPrincipal := make(map[string][]string, len(dstList.Memberships))
	for _, m := range dstList.Memberships {
		byPrincipal[m.PrincipalID] = m.Roles
	}
	if len(byPrincipal) != 2 {
		t.Fatalf("proj-dst memberships = %+v; want exactly admin and engineer-9 (no leaked viewer-new)", byPrincipal)
	}
	if !reflect.DeepEqual(byPrincipal["engineer-9"], []string{"engineer", "reviewer"}) {
		t.Fatalf("proj-dst engineer-9 roles = %v; want original [engineer reviewer]", byPrincipal["engineer-9"])
	}
	if _, leaked := byPrincipal["viewer-new"]; leaked {
		t.Fatalf("viewer-new was leaked into proj-dst on replay: %+v", byPrincipal)
	}

	if _, err := h.invokeKey(t, "token-admin", "project.create", emptyCopyBody, "p-copy-empty-drift", nil); err != nil {
		t.Fatalf("project.create empty creator_roles replay after source drift: %v", err)
	}
	dstEmptyRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"proj-dst-empty"}`, nil)
	if err != nil {
		t.Fatalf("membership.list proj-dst-empty: %v", err)
	}
	var dstEmptyList api.MembershipListResult
	decodeResult(t, dstEmptyRaw, &dstEmptyList)
	for _, m := range dstEmptyList.Memberships {
		if m.PrincipalID == "viewer-new" {
			t.Fatalf("viewer-new leaked into proj-dst-empty on replay: %+v", dstEmptyList.Memberships)
		}
	}
}

// TestRepositoryCreateRejectsDotGitSuffixWithoutOrphanBinding verifies that
// repository.create rejects names ending in ".git" (including "admin.git" and
// "shop/web.git") at API validation before committing any binding or calling
// the Git companion.
func TestRepositoryCreateRejectsDotGitSuffixWithoutOrphanBinding(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      testService,
		trustedOrigins: []string{"https://127.0.0.1:8443"},
		publicGitURL:   "https://127.0.0.1:8443/git",
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "dg-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "dg-proj", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"project_id":"`+testProject+`","service_id":"`+testService+`","roles":["viewer"]}`, "dg-svc", nil); err != nil {
		t.Fatalf("service.create: %v", err)
	}

	for _, name := range []string{"admin.git", "shop/web.git"} {
		_, err := h.invokeKey(t, "token-admin", "repository.create",
			`{"project_id":"`+testProject+`","name":"`+name+`"}`, "dg-"+name, nil)
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("repository.create name=%q err = %v; want invalid_input", name, err)
		}
	}
	if len(provisioner.calls) != 0 {
		t.Fatalf("provisioner called %d times for .git names; want 0", len(provisioner.calls))
	}
	listRaw, err := h.invoke(t, testToken, "repository.list", `{"project_id":"`+testProject+`"}`, nil)
	if err != nil {
		t.Fatalf("repository.list: %v", err)
	}
	var listRes api.RepositoryListResult
	decodeResult(t, listRaw, &listRes)
	if len(listRes.Repositories) != 0 {
		t.Fatalf("repository.list = %+v; want 0 orphaned bindings", listRes.Repositories)
	}
}

// TestRepositoryCreateCompensatesBindingOnPermanentProvisionFailureAndRetriesTransient
// proves permanent Git companion errors (e.g. 409 version_conflict) roll back
// the freshly created v1 binding so repository.list is not polluted, while
// transient DependencyUnavailable errors preserve idempotent retry convergence.
func TestRepositoryCreateCompensatesBindingOnPermanentProvisionFailureAndRetriesTransient(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      testService,
		trustedOrigins: []string{"https://127.0.0.1:8443"},
		publicGitURL:   "https://127.0.0.1:8443/git",
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "comp-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "comp-proj", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"project_id":"`+testProject+`","service_id":"`+testService+`","roles":["viewer"]}`, "comp-svc", nil); err != nil {
		t.Fatalf("service.create: %v", err)
	}

	// 1. Permanent 409 conflict rolls back the freshly registered v1 binding.
	provisioner.failErr = fault.New(fault.VersionConflict, "resource already bound to another repository")
	_, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"conflict/repo"}`, "repo-perm-fail", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
		t.Fatalf("permanent conflict err = %v; want version_conflict", err)
	}

	listRaw, err := h.invoke(t, testToken, "repository.list", `{"project_id":"`+testProject+`"}`, nil)
	if err != nil {
		t.Fatalf("repository.list after permanent failure: %v", err)
	}
	var listRes api.RepositoryListResult
	decodeResult(t, listRaw, &listRes)
	if len(listRes.Repositories) != 0 {
		t.Fatalf("repository.list = %+v; want 0 bindings after permanent provision failure", listRes.Repositories)
	}
	_, err = h.invoke(t, testToken, "resource.binding.read",
		`{"binding_id":"git-conflict-repo"}`, map[string]string{"binding": "git-conflict-repo"})
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("resource.binding.read after compensation err = %v; want not_found", err)
	}

	// 2. Transient dependency_unavailable preserves binding for idempotent retry.
	provisioner.failErr = fault.New(fault.DependencyUnavailable, "git companion temporarily unreachable")
	_, err = h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"retry/repo"}`, "repo-transient-1", nil)
	if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
		t.Fatalf("transient failure err = %v; want dependency_unavailable", err)
	}

	provisioner.failErr = nil
	retryRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"retry/repo"}`, "repo-transient-1", nil)
	if err != nil {
		t.Fatalf("retry after transient failure: %v", err)
	}
	var converged api.RepositoryCreateResult
	decodeResult(t, retryRaw, &converged)
	if converged.Name != "retry/repo" || converged.Version != 1 || !converged.Created {
		t.Fatalf("converged = %+v; want retry/repo v1 created=true", converged)
	}
}

// TestRepositoryCreateAndListPassTenantIDToProvisionerTemplates verifies that
// repository.create and repository.list pass call.Scope.TenantID to
// DefaultServiceID, DefaultTrustedOrigins, and CloneURL (including when
// ProvisionRepository returns an empty CloneURL fallback).
func TestRepositoryCreateAndListPassTenantIDToProvisionerTemplates(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      "kodema-git-{tenant}",
		trustedOrigins: []string{"https://kodema-git-{tenant}.kodema-system.svc.cluster.local:8443"},
		publicGitURL:   "https://kodema-git-{tenant}.kodema-system.svc.cluster.local:8443",
		omitCloneURL:   true,
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "mt-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "mt-proj", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	wantServiceID := "kodema-git-" + testTenant
	if _, err := h.invokeKey(t, testToken, "service.create",
		`{"project_id":"`+testProject+`","service_id":"`+wantServiceID+`","roles":["viewer"]}`, "mt-svc", nil); err != nil {
		t.Fatalf("service.create: %v", err)
	}

	createRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"core/app"}`, "mt-repo-create", nil)
	if err != nil {
		t.Fatalf("repository.create: %v", err)
	}
	var created api.RepositoryCreateResult
	decodeResult(t, createRaw, &created)
	wantOrigin := "https://kodema-git-" + testTenant + ".kodema-system.svc.cluster.local:8443"
	wantCloneURL := wantOrigin + "/core/app.git"
	if created.EnforcingService != wantServiceID {
		t.Fatalf("created.EnforcingService = %q; want %q", created.EnforcingService, wantServiceID)
	}
	if !reflect.DeepEqual(created.TrustedOrigins, []string{wantOrigin}) {
		t.Fatalf("created.TrustedOrigins = %v; want [%s]", created.TrustedOrigins, wantOrigin)
	}
	if created.CloneURL != wantCloneURL {
		t.Fatalf("created.CloneURL = %q; want %q", created.CloneURL, wantCloneURL)
	}

	listRaw, err := h.invoke(t, testToken, "repository.list", `{"project_id":"`+testProject+`"}`, nil)
	if err != nil {
		t.Fatalf("repository.list: %v", err)
	}
	var listed api.RepositoryListResult
	decodeResult(t, listRaw, &listed)
	if len(listed.Repositories) != 1 {
		t.Fatalf("repository.list count = %d; want 1", len(listed.Repositories))
	}
	repo := listed.Repositories[0]
	if repo.EnforcingService != wantServiceID || repo.CloneURL != wantCloneURL || !reflect.DeepEqual(repo.TrustedOrigins, []string{wantOrigin}) {
		t.Fatalf("listed repo = %+v; want service=%q clone_url=%q origins=[%q]", repo, wantServiceID, wantCloneURL, wantOrigin)
	}
}

// TestEngineerSelfServeProjectAndRepositoryCreate verifies that a tenant-wide
// RoleEngineer can create projects and project repositories using server
// defaults without privilege escalation, while non-engineers and admin-only
// override fields remain forbidden.
func TestEngineerSelfServeProjectAndRepositoryCreate(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      testService,
		trustedOrigins: []string{"https://127.0.0.1:8443"},
		publicGitURL:   "https://127.0.0.1:8443/git",
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "eng-self-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "eng-self-proj-a", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}

	tenantScope := tenancy.Scope{TenantID: testTenant}
	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}

	// Seed a tenant-wide engineer, a project-scoped engineer, and a reviewer.
	h.principals.principals["token-tenant-eng"] = identity.Principal{
		ID: "tenant-eng", Kind: identity.KindHuman, Scope: tenantScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, tenantScope, "m-eng-self-tenant", "tenant-eng", 1, tenancy.RoleEngineer)

	h.principals.principals["token-proj-eng"] = identity.Principal{
		ID: "proj-eng", Kind: identity.KindHuman, Scope: projectScope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, projectScope, "m-eng-self-proj", "proj-eng", 1, tenancy.RoleEngineer)

	h.principals.principals["token-reviewer"] = identity.Principal{
		ID: "rev-user", Kind: identity.KindHuman, Scope: projectScope,
		Roles: []tenancy.Role{tenancy.RoleReviewer}, Enabled: true, Version: 1,
	}
	h.seedMembership(t, projectScope, "m-eng-self-rev", "rev-user", 1, tenancy.RoleReviewer)

	// 1. Tenant-wide engineer creates a new project cleanly without privilege escalation.
	projRaw, err := h.invokeKey(t, "token-tenant-eng", "project.create",
		`{"project_id":"eng-app","name":"Engineer App"}`, "eng-create-proj", nil)
	if err != nil {
		t.Fatalf("tenant engineer project.create: %v", err)
	}
	var projRes api.ProjectCreateResult
	decodeResult(t, projRaw, &projRes)
	if projRes.ProjectID != "eng-app" || projRes.Version != 1 {
		t.Fatalf("project.create result = %+v", projRes)
	}
	// No admin/reviewer project membership row was escalated onto the engineer.
	listedRaw, err := h.invoke(t, "token-admin", "membership.list", `{"project_id":"eng-app"}`, nil)
	if err != nil {
		t.Fatalf("membership.list eng-app: %v", err)
	}
	var members api.MembershipListResult
	decodeResult(t, listedRaw, &members)
	if len(members.Memberships) != 0 {
		t.Fatalf("engineer project.create unexpectedly created project memberships: %+v", members.Memberships)
	}

	// 2. Tenant-wide engineer cannot use admin-only membership options on project.create.
	for _, tc := range []struct {
		key  string
		body string
	}{
		{"eng-esc-creator-roles", `{"project_id":"eng-esc-1","name":"Esc 1","creator_roles":["admin","reviewer"]}`},
		{"eng-esc-copy-members", `{"project_id":"eng-esc-2","name":"Esc 2","copy_members_from":"` + testProject + `"}`},
	} {
		if _, err := h.invokeKey(t, "token-tenant-eng", "project.create", tc.body, tc.key, nil); err == nil {
			t.Fatalf("engineer project.create (%s) unexpectedly succeeded", tc.key)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("engineer project.create escalation (%s) err = %v; want forbidden", tc.key, err)
		}
	}

	// 3. Project-scoped engineer cannot call project.create (tenant-scoped).
	if _, err := h.invokeKey(t, "token-proj-eng", "project.create",
		`{"project_id":"proj-eng-nope","name":"Nope"}`, "proj-eng-create-proj", nil); err == nil {
		t.Fatal("project-scoped engineer created a project")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("project-scoped engineer project.create err = %v; want forbidden", err)
	}

	// 4. Project-scoped engineer creates governed repositories using server
	// defaults (including with init: false).
	repoRaw, err := h.invokeKey(t, "token-proj-eng", "repository.create",
		`{"project_id":"`+testProject+`","name":"eng/service"}`, "eng-create-repo", nil)
	if err != nil {
		t.Fatalf("project engineer repository.create: %v", err)
	}
	var repoRes api.RepositoryCreateResult
	decodeResult(t, repoRaw, &repoRes)
	if repoRes.Name != "eng/service" || repoRes.EnforcingService != testService || repoRes.Policy != api.RepositoryPolicyGoverned || !repoRes.Created {
		t.Fatalf("engineer repository.create = %+v", repoRes)
	}

	emptyRepoRaw, err := h.invokeKey(t, "token-proj-eng", "repository.create",
		`{"project_id":"`+testProject+`","name":"eng/empty","init":false}`, "eng-create-repo-empty", nil)
	if err != nil {
		t.Fatalf("project engineer repository.create(init=false): %v", err)
	}
	var emptyRepoRes api.RepositoryCreateResult
	decodeResult(t, emptyRepoRaw, &emptyRepoRes)
	if emptyRepoRes.Name != "eng/empty" || emptyRepoRes.Policy != api.RepositoryPolicyGoverned || !emptyRepoRes.Created {
		t.Fatalf("engineer repository.create(init=false) = %+v", emptyRepoRes)
	}
	if lastCall := provisioner.calls[len(provisioner.calls)-1]; lastCall.Init == nil || *lastCall.Init {
		t.Fatalf("engineer repository.create(init=false) provisioner call = %+v; want init=false", lastCall)
	}

	// 5. Engineer cannot override enforcing_service, trusted_origins, or use
	// the open policy preset on repository.create.
	callsBeforeDenied := len(provisioner.calls)
	for _, tc := range []struct {
		key  string
		body string
	}{
		{"eng-repo-svc", `{"project_id":"` + testProject + `","name":"eng/bad1","enforcing_service":"rogue-svc"}`},
		{"eng-repo-orig", `{"project_id":"` + testProject + `","name":"eng/bad2","trusted_origins":["https://evil.example"]}`},
		{"eng-repo-open", `{"project_id":"` + testProject + `","name":"eng/bad3","policy":"open"}`},
	} {
		if _, err := h.invokeKey(t, "token-proj-eng", "repository.create", tc.body, tc.key, nil); err == nil {
			t.Fatalf("engineer repository.create (%s) unexpectedly succeeded", tc.key)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("engineer repository.create (%s) err = %v; want forbidden", tc.key, err)
		}
	}
	if len(provisioner.calls) != callsBeforeDenied {
		t.Fatalf("provisioner called %d extra times on forbidden engineer repository.create; want 0", len(provisioner.calls)-callsBeforeDenied)
	}

	// 5b. Admin CAN create a repository with policy: "open".
	openRepoRaw, err := h.invokeKey(t, "token-admin", "repository.create",
		`{"project_id":"`+testProject+`","name":"proto/open-app","policy":"open"}`, "admin-create-repo-open", nil)
	if err != nil {
		t.Fatalf("admin repository.create(policy=open): %v", err)
	}
	var openRepoRes api.RepositoryCreateResult
	decodeResult(t, openRepoRaw, &openRepoRes)
	if openRepoRes.Name != "proto/open-app" || openRepoRes.Policy != api.RepositoryPolicyOpen || !openRepoRes.Created {
		t.Fatalf("admin repository.create(policy=open) = %+v", openRepoRes)
	}

	// 6. Reviewer is still refused repository.create.
	if _, err := h.invokeKey(t, "token-reviewer", "repository.create",
		`{"project_id":"`+testProject+`","name":"rev/denied"}`, "rev-create-repo", nil); err == nil {
		t.Fatal("reviewer created a repository")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("reviewer repository.create err = %v; want forbidden", err)
	}
}

// TestAdminOverrideCommitBoundaryDemotion verifies that when a caller's cached
// principal still claims [admin, engineer] after concurrent demotion to
// [engineer] in the store, commit-boundary authority checks still reject
// admin-only overrides on repository.create (enforcing_service, trusted_origins)
// and admin-only options on project.create (copy_members_from, creator_roles)
// atomically without leaving a committed binding or empty project behind.
func TestAdminOverrideCommitBoundaryDemotion(t *testing.T) {
	provisioner := &fakeRepositoryProvisioner{
		serviceID:      testService,
		trustedOrigins: []string{"https://127.0.0.1:8443"},
		publicGitURL:   "https://127.0.0.1:8443/git",
	}
	h := newHarnessWithProvisioner(t, provisioner)
	if _, err := h.invokeKey(t, "token-admin", "tenant.create",
		`{"tenant_id":"`+testTenant+`","name":"Tenant A"}`, "demote-tenant", nil); err != nil {
		t.Fatalf("tenant.create: %v", err)
	}
	if _, err := h.invokeKey(t, "token-admin", "project.create",
		`{"project_id":"`+testProject+`","name":"Project A"}`, "demote-proj-a", nil); err != nil {
		t.Fatalf("project.create: %v", err)
	}

	tenantScope := tenancy.Scope{TenantID: testTenant}
	projectScope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}

	// Grant [admin, engineer] at project scope, cache that principal on the token,
	// then demote the committed membership row to [engineer] before invoking.
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"roles":["admin","engineer"]}`, "grant-demote-proj",
		map[string]string{"project": testProject, "principal": "demoted-proj"}); err != nil {
		t.Fatalf("grant demoted-proj: %v", err)
	}
	h.principals.principals["token-demoted-proj"] = identity.Principal{
		ID:      "demoted-proj",
		Kind:    identity.KindHuman,
		Scope:   projectScope,
		Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}
	if _, err := h.invokeVersion(t, "token-admin", "membership.grant",
		`{"roles":["engineer"]}`, 1,
		map[string]string{"project": testProject, "principal": "demoted-proj"}); err != nil {
		t.Fatalf("demote demoted-proj: %v", err)
	}

	for _, tc := range []struct {
		key  string
		body string
	}{
		{"demote-repo-svc", `{"project_id":"` + testProject + `","name":"demote/bad-svc","enforcing_service":"rogue-svc"}`},
		{"demote-repo-orig", `{"project_id":"` + testProject + `","name":"demote/bad-orig","trusted_origins":["https://evil.example"]}`},
		{"demote-repo-open", `{"project_id":"` + testProject + `","name":"demote/bad-open","policy":"open"}`},
	} {
		if _, err := h.invokeKey(t, "token-demoted-proj", "repository.create", tc.body, tc.key, nil); err == nil {
			t.Fatalf("demoted principal repository.create (%s) unexpectedly succeeded", tc.key)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("demoted principal repository.create (%s) err = %v; want forbidden", tc.key, err)
		}
	}
	if len(provisioner.calls) != 0 {
		t.Fatalf("provisioner calls after rejected demoted repository.create = %d; want 0", len(provisioner.calls))
	}
	listReposRaw, err := h.invoke(t, "token-admin", "repository.list", `{}`, map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("repository.list: %v", err)
	}
	var listRepos api.RepositoryListResult
	decodeResult(t, listReposRaw, &listRepos)
	if len(listRepos.Repositories) != 0 {
		t.Fatalf("rejected repository.create committed bindings: %+v", listRepos.Repositories)
	}

	// Plain repository.create (using server defaults) still succeeds for the demoted engineer.
	if _, err := h.invokeKey(t, "token-demoted-proj", "repository.create",
		`{"project_id":"`+testProject+`","name":"demote/default-ok"}`, "demote-repo-ok", nil); err != nil {
		t.Fatalf("demoted engineer default repository.create: %v", err)
	}

	// Same concurrent demotion check for project.create with admin-only options.
	if _, err := h.invokeKey(t, "token-admin", "membership.grant",
		`{"roles":["admin","engineer"]}`, "grant-demote-tenant",
		map[string]string{"principal": "demoted-tenant"}); err != nil {
		t.Fatalf("grant demoted-tenant: %v", err)
	}
	h.principals.principals["token-demoted-tenant"] = identity.Principal{
		ID:      "demoted-tenant",
		Kind:    identity.KindHuman,
		Scope:   tenantScope,
		Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}
	if _, err := h.invokeVersion(t, "token-admin", "membership.grant",
		`{"roles":["engineer"]}`, 1,
		map[string]string{"principal": "demoted-tenant"}); err != nil {
		t.Fatalf("demote demoted-tenant: %v", err)
	}

	for _, tc := range []struct {
		key       string
		projectID string
		body      string
	}{
		{"demote-proj-copy", "demote-copy-proj", `{"project_id":"demote-copy-proj","name":"Copy","copy_members_from":"` + testProject + `"}`},
		{"demote-proj-roles", "demote-roles-proj", `{"project_id":"demote-roles-proj","name":"Roles","creator_roles":["admin"]}`},
	} {
		if _, err := h.invokeKey(t, "token-demoted-tenant", "project.create", tc.body, tc.key, nil); err == nil {
			t.Fatalf("demoted principal project.create (%s) unexpectedly succeeded", tc.key)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("demoted principal project.create (%s) err = %v; want forbidden", tc.key, err)
		}
	}

	// Confirm neither rejected project.create committed an empty project.
	listProjRaw, err := h.invoke(t, "token-admin", "project.list", `{}`, nil)
	if err != nil {
		t.Fatalf("project.list: %v", err)
	}
	var listProj api.ProjectListResult
	decodeResult(t, listProjRaw, &listProj)
	for _, p := range listProj.Projects {
		if p.ProjectID == "demote-copy-proj" || p.ProjectID == "demote-roles-proj" {
			t.Fatalf("rejected project.create committed empty project %q", p.ProjectID)
		}
	}
}
