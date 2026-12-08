package git_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	git "github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/fault"
)

func projectServiceScript(principalID string) verificationScript {
	return verificationScript{
		principal:      api.VerifiedPrincipal{ID: principalID, Kind: "service", ProjectScoped: true},
		verificationID: testVerificationID,
	}
}

func tenantServiceScript(principalID string) verificationScript {
	return verificationScript{
		principal:      api.VerifiedPrincipal{ID: principalID, Kind: "service", ProjectScoped: false},
		verificationID: testVerificationID,
	}
}

// TestServicePrincipalClassParsingAndValidation verifies `@service` parsing,
// validation, and strict exclusion from `repo admin` and approval roles.
func TestServicePrincipalClassParsingAndValidation(t *testing.T) {
	if !git.PrincipalRef("@service").Valid() {
		t.Fatal("@service reported invalid")
	}

	parsed, err := git.ParseConfig([]byte(`
repo admin
    RW = @admin

repo shop/web
    option resource = git-shop-web
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @execution
    option approve.refs/heads/main = reviewer
    option approve-rebase.refs/heads/main = disjoint
`))
	if err != nil {
		t.Fatalf("ParseConfig with @service: %v", err)
	}
	web, ok := parsed.Policy("shop/web")
	if !ok {
		t.Fatal("missing shop/web policy")
	}

	// Positive: same-project enabled service matches @service on refs/heads/work/.
	projSvc := git.Identity{ServiceID: "opencode-proj", ProjectScoped: true}
	if dec, err := web.Authorize(git.AccessRequest{
		Identity: projSvc,
		Ref:      "refs/heads/work/task-1",
		Update:   git.UpdateRewind,
	}); err != nil || dec != git.DecisionAllow {
		t.Fatalf("project-scoped service on work/: dec=%v err=%v; want allow", dec, err)
	}

	// Negative: project-scoped service NEVER gains push access to refs/heads/main.
	if dec, err := web.Authorize(git.AccessRequest{
		Identity: projSvc,
		Ref:      "refs/heads/main",
		Update:   git.UpdateFastForward,
	}); err != nil || dec != git.DecisionDeny {
		t.Fatalf("project-scoped service on main: dec=%v err=%v; want deny", dec, err)
	}

	// Negative: tenant-scoped service (ProjectScoped: false) NEVER matches @service.
	tenantSvc := git.Identity{ServiceID: "tenant-bot", ProjectScoped: false}
	if dec, err := web.Authorize(git.AccessRequest{
		Identity: tenantSvc,
		Ref:      "refs/heads/work/task-1",
		Update:   git.UpdateCreate,
	}); err != nil || dec != git.DecisionDeny {
		t.Fatalf("tenant-scoped service on work/: dec=%v err=%v; want deny", dec, err)
	}

	// Negative: human and execution identities do NOT match @service.
	onlyService := mustConfig(t, "repo shop/svc\n    RW+ refs/heads/work/ = @service\n")
	svcPolicy, _ := onlyService.Policy("shop/svc")
	for _, id := range []git.Identity{
		humanIdentity("admin"),
		humanIdentity("engineer"),
		executionIdentity(),
		tenantSvc,
	} {
		if dec, err := svcPolicy.Authorize(git.AccessRequest{
			Identity: id,
			Ref:      "refs/heads/work/a",
			Update:   git.UpdateCreate,
		}); err != nil || dec != git.DecisionDeny {
			t.Fatalf("non-project-service %+v matched @service: dec=%v err=%v", id, dec, err)
		}
	}

	// Negative: explicit service IDs still work for tenant-scoped services.
	explicitConf := mustConfig(t, "repo shop/explicit\n    RW+ refs/heads/work/ = tenant-bot\n")
	explicitPolicy, _ := explicitConf.Policy("shop/explicit")
	if dec, err := explicitPolicy.Authorize(git.AccessRequest{
		Identity: tenantSvc,
		Ref:      "refs/heads/work/a",
		Update:   git.UpdateCreate,
	}); err != nil || dec != git.DecisionAllow {
		t.Fatalf("explicit tenant-bot match: dec=%v err=%v; want allow", dec, err)
	}

	// Negative: ParseConfig refuses @service in repo admin and option approve.* = service.
	for _, tc := range []struct {
		name string
		conf string
	}{
		{"admin repo write", "repo admin\n    RW = @admin @service\n"},
		{"admin repo read", "repo admin\n    RW = @admin\n    R = @service\n"},
		{"admin subrepo", "repo admin/nested\n    R = @service\n"},
		{"approval role service", "repo shop/web\n    RW refs/heads/main = @execution\n    option approve.refs/heads/main = service\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := git.ParseConfig([]byte(tc.conf)); err == nil {
				t.Fatalf("ParseConfig accepted forbidden config:\n%s", tc.conf)
			}
		})
	}

	// Defense-in-depth: even a directly constructed RepositoryPolicy named
	// "admin" NEVER matches @service for Authorize or AuthorizeRead.
	rawAdmin := git.RepositoryPolicy{
		Name: "admin",
		Rules: []git.Rule{
			{Permission: git.PermissionForce, Principals: []git.PrincipalRef{"@service"}},
		},
	}
	if dec, err := rawAdmin.Authorize(git.AccessRequest{
		Identity: projSvc,
		Ref:      "refs/heads/main",
		Update:   git.UpdateFastForward,
	}); err != nil || dec != git.DecisionDeny {
		t.Fatalf("admin RepositoryPolicy.Authorize matched @service: dec=%v err=%v", dec, err)
	}
	if dec, err := rawAdmin.AuthorizeRead(git.ReadRequest{Identity: projSvc}); err != nil || dec != git.DecisionDeny {
		t.Fatalf("admin RepositoryPolicy.AuthorizeRead matched @service: dec=%v err=%v", dec, err)
	}

	// Identity.Validate refuses ProjectScoped on human and execution identities.
	for _, bad := range []git.Identity{
		{Roles: []string{"engineer"}, ProjectScoped: true},
		{Execution: true, ProjectScoped: true},
		{ProjectScoped: true},
	} {
		if err := bad.Validate(); err == nil {
			t.Errorf("Identity.Validate accepted invalid %+v", bad)
		}
	}
}

// TestServicePrincipalClassHookAndUpdate exercises @service end-to-end through
// Service.Update and Hook.RunPreReceive for positive and negative cases:
// same-project enabled service, tenant-scoped service, other-project service,
// other-tenant service, disabled service, admin repo, and work/ vs main.
func TestServicePrincipalClassHookAndUpdate(t *testing.T) {
	conf := `
repo admin
    RW = @admin

repo shop/web
    option resource = res-web
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @execution
    option approve.refs/heads/main = reviewer
    option approve-rebase.refs/heads/main = disjoint
`
	f := newFixtureWithConfig(t, conf)
	ctx := context.Background()

	// 1. Same-project enabled service pushes to refs/heads/work/task-1 -> ALLOWED.
	f.verifier.script("tok-proj-svc", projectServiceScript("opencode-web"))
	res, err := f.service.Update(ctx, git.UpdateRequest{
		ResourceID:      testResourceID,
		Repository:      "shop/web",
		Ref:             "refs/heads/work/task-1",
		ExpectedBase:    "",
		Candidate:       "commit-svc-1",
		ActorCredential: "tok-proj-svc",
		SourceEventID:   "evt-svc-work-1",
	})
	if err != nil {
		t.Fatalf("same-project service push to work/: %v", err)
	}
	if res.Entry.State != git.JournalReported {
		t.Fatalf("entry state = %q; want reported", res.Entry.State)
	}

	// 2. Same-project enabled service pushes to refs/heads/main -> DENIED (ErrPolicyDenied).
	_, err = f.service.Update(ctx, git.UpdateRequest{
		ResourceID:      testResourceID,
		Repository:      "shop/web",
		Ref:             "refs/heads/main",
		ExpectedBase:    "",
		Candidate:       "commit-svc-main",
		ActorCredential: "tok-proj-svc",
		SourceEventID:   "evt-svc-main-1",
	})
	if !errors.Is(err, git.ErrPolicyDenied) {
		t.Fatalf("same-project service push to main err = %v; want ErrPolicyDenied", err)
	}

	// 3. Tenant-scoped service (ProjectScoped: false) pushes to refs/heads/work/ -> DENIED.
	f.verifier.script("tok-tenant-svc", tenantServiceScript("tenant-wide-bot"))
	_, err = f.service.Update(ctx, git.UpdateRequest{
		ResourceID:      testResourceID,
		Repository:      "shop/web",
		Ref:             "refs/heads/work/task-2",
		ExpectedBase:    "",
		Candidate:       "commit-tenant-1",
		ActorCredential: "tok-tenant-svc",
		SourceEventID:   "evt-tenant-work-1",
	})
	if !errors.Is(err, git.ErrPolicyDenied) {
		t.Fatalf("tenant-scoped service push to work/ err = %v; want ErrPolicyDenied", err)
	}

	// 4. Other-project, other-tenant, and disabled services are rejected by actor.verify.
	for _, tc := range []struct {
		name  string
		token string
		msg   string
	}{
		{"other-project service", "tok-other-proj", "actor is outside the verification scope"},
		{"other-tenant service", "tok-other-tenant", "actor is outside the verification scope"},
		{"disabled service", "tok-disabled-svc", "actor is currently disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.verifier.script(tc.token, verificationScript{
				verifyErr: fault.New(fault.Forbidden, tc.msg),
			})
			_, err := f.service.Update(ctx, git.UpdateRequest{
				ResourceID:      testResourceID,
				Repository:      "shop/web",
				Ref:             "refs/heads/work/denied",
				ExpectedBase:    "",
				Candidate:       "commit-denied",
				ActorCredential: tc.token,
				SourceEventID:   "evt-" + strings.ReplaceAll(tc.name, " ", "-"),
			})
			if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
				t.Fatalf("%s err = %v; want fault.Forbidden", tc.name, err)
			}
		})
	}

	// 5. Same-project service attempting pre-receive hook on work/ vs main vs admin.
	hookActorSrc := newFakeActorHandles()
	handleProj, err := hookActorSrc.IssueActor(ctx, "tok-proj-svc")
	if err != nil {
		t.Fatalf("IssueActor(proj): %v", err)
	}
	handleTenant, err := hookActorSrc.IssueActor(ctx, "tok-tenant-svc")
	if err != nil {
		t.Fatalf("IssueActor(tenant): %v", err)
	}
	runPreReceive := func(repo, resID, handle, sourceEvent, line string) git.HookResult {
		env := map[string]string{
			git.EnvActorRef:    handle,
			git.EnvRepository:  repo,
			git.EnvResourceID:  resID,
			git.EnvSourceEvent: sourceEvent,
		}
		hook, err := git.NewHook(git.HookConfig{
			Service:     f.service,
			Actors:      hookActorSrc,
			Environment: func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		})
		if err != nil {
			t.Fatalf("NewHook: %v", err)
		}
		res, _ := hook.RunPreReceive(ctx, strings.NewReader(line+"\n"))
		return res
	}

	zeroOID := strings.Repeat("0", 40)
	candOID := strings.Repeat("a", 40)

	if res := runPreReceive("shop/web", testResourceID, handleProj, "push-proj-work",
		zeroOID+" "+candOID+" refs/heads/work/hook-1"); !res.Accepted() {
		t.Fatalf("hook rejected project-scoped service on work/: %+v", res)
	}
	if res := runPreReceive("shop/web", testResourceID, handleProj, "push-proj-main",
		zeroOID+" "+candOID+" refs/heads/main"); res.Accepted() {
		t.Fatalf("hook accepted project-scoped service on main: %+v", res)
	}
	if res := runPreReceive("shop/web", testResourceID, handleTenant, "push-tenant-work",
		zeroOID+" "+candOID+" refs/heads/work/hook-2"); res.Accepted() {
		t.Fatalf("hook accepted tenant-scoped service on work/: %+v", res)
	}
	if res := runPreReceive("admin", "git-admin", handleProj, "push-proj-admin",
		zeroOID+" "+candOID+" refs/heads/main"); res.Accepted() {
		t.Fatalf("hook accepted project-scoped service on admin: %+v", res)
	}
}

// TestServicePrincipalClassSmartHTTP exercises SmartHTTP admission for @service
// across upload-pack and receive-pack for positive and negative cases.
func TestServicePrincipalClassSmartHTTP(t *testing.T) {
	conf := `
repo admin
    RW = @admin

repo shop/web
    option resource = res-web
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @execution
    option approve.refs/heads/main = reviewer
    option approve-rebase.refs/heads/main = disjoint
`
	f := newFixtureWithConfig(t, conf)
	verifier := f.verifier
	verifier.script("tok-proj-svc", projectServiceScript("opencode-web"))
	verifier.script("tok-tenant-svc", tenantServiceScript("tenant-wide-bot"))
	verifier.script("tok-other-proj", verificationScript{verifyErr: fault.New(fault.Forbidden, "actor is outside the verification scope")})
	verifier.script("tok-other-tenant", verificationScript{verifyErr: fault.New(fault.Forbidden, "actor is outside the verification scope")})
	verifier.script("tok-disabled-svc", verificationScript{verifyErr: fault.New(fault.Forbidden, "actor is currently disabled")})

	readVerifier, err := git.NewReadVerifier(verifier, func(repo string) (string, error) {
		switch repo {
		case "shop/web":
			return testResourceID, nil
		case "admin":
			return "git-admin", nil
		default:
			return "", git.UnregisteredRepositoryError(repo)
		}
	})
	if err != nil {
		t.Fatalf("NewReadVerifier: %v", err)
	}
	backend := newFakeBackend()
	handler, err := git.NewSmartHTTP(git.SmartHTTPConfig{
		Service:      f.service,
		Backend:      backend,
		Actors:       readVerifier,
		ActorHandles: newFakeActorHandles(),
		ResourceID: func(repo string) (string, error) {
			if repo == "shop/web" {
				return testResourceID, nil
			}
			if repo == "admin" {
				return "git-admin", nil
			}
			return "", git.UnregisteredRepositoryError(repo)
		},
		SourceEvent: func() (string, error) { return "src-1", nil },
	})
	if err != nil {
		t.Fatalf("NewSmartHTTP: %v", err)
	}

	doRefAdv := func(repo, service, token string) int {
		req := httptest.NewRequest(http.MethodGet, "/"+repo+".git/info/refs?service="+service, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}

	// Same-project enabled service: allowed upload-pack AND receive-pack on shop/web.
	if code := doRefAdv("shop/web", "git-upload-pack", "tok-proj-svc"); code != http.StatusOK {
		t.Fatalf("proj-svc upload-pack status = %d; want 200", code)
	}
	if code := doRefAdv("shop/web", "git-receive-pack", "tok-proj-svc"); code != http.StatusOK {
		t.Fatalf("proj-svc receive-pack status = %d; want 200", code)
	}

	// Tenant-scoped service: may read (@all -> 200), may NOT write (@service does not match -> 403).
	if code := doRefAdv("shop/web", "git-upload-pack", "tok-tenant-svc"); code != http.StatusOK {
		t.Fatalf("tenant-svc upload-pack status = %d; want 200", code)
	}
	if code := doRefAdv("shop/web", "git-receive-pack", "tok-tenant-svc"); code != http.StatusForbidden {
		t.Fatalf("tenant-svc receive-pack status = %d; want 403", code)
	}

	// Other-project, other-tenant, and disabled services: 403 Forbidden on both read and write.
	for _, token := range []string{"tok-other-proj", "tok-other-tenant", "tok-disabled-svc"} {
		if code := doRefAdv("shop/web", "git-upload-pack", token); code != http.StatusForbidden {
			t.Fatalf("%s upload-pack status = %d; want 403", token, code)
		}
		if code := doRefAdv("shop/web", "git-receive-pack", token); code != http.StatusForbidden {
			t.Fatalf("%s receive-pack status = %d; want 403", token, code)
		}
	}

	// Admin repo: same-project service is hidden (404) on both upload-pack and receive-pack.
	if code := doRefAdv("admin", "git-upload-pack", "tok-proj-svc"); code != http.StatusNotFound {
		t.Fatalf("proj-svc admin upload-pack status = %d; want 404", code)
	}
	if code := doRefAdv("admin", "git-receive-pack", "tok-proj-svc"); code != http.StatusNotFound {
		t.Fatalf("proj-svc admin receive-pack status = %d; want 404", code)
	}
}
