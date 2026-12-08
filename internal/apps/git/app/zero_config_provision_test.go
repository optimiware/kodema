package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/apps/git/app/native"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func runLocalGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s failed: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// TestProvisionRepositoryInitialCommitAndWorktreeReady proves that default
// repository provisioning seeds an initial empty root commit on default_branch
// so git clone and git worktree add work immediately, while Init: false skips
// seeding and re-provisioning never mutates existing commits or refs.
func TestProvisionRepositoryInitialCommitAndWorktreeReady(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	storageRoot := filepath.Join(root, "repos")
	journalDir := filepath.Join(root, "journal")
	hookBin := filepath.Join(root, "kodema-hook")
	if err := os.WriteFile(hookBin, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write hook binary: %v", err)
	}
	tenant := id.TenantID("tenant-init")
	if _, err := gitapp.ProvisionTenant(ctx, gitapp.ProvisionConfig{
		TenantID:         tenant,
		StorageRoot:      storageRoot,
		JournalDirectory: journalDir,
		HookBinary:       hookBin,
	}); err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}

	// 1. Default Init (nil -> true): seeds an empty root commit on refs/heads/main.
	seeded, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{
		TenantID:    tenant,
		StorageRoot: storageRoot,
		Repository:  "shop/seeded",
		ResourceID:  "git-shop-seeded",
		HookBinary:  hookBin,
	})
	if err != nil {
		t.Fatalf("ProvisionRepository(seeded): %v", err)
	}
	if !seeded.Created || seeded.InitialCommit == "" {
		t.Fatalf("seeded = %+v; want Created=true and non-empty InitialCommit", seeded)
	}
	if seeded.Policy != api.RepositoryPolicyGoverned {
		t.Fatalf("seeded.Policy = %q; want governed", seeded.Policy)
	}
	refOID := runLocalGit(t, seeded.RepositoryPath, "--git-dir="+seeded.RepositoryPath, "rev-parse", "refs/heads/main")
	if refOID != seeded.InitialCommit {
		t.Fatalf("refs/heads/main = %q; want %q", refOID, seeded.InitialCommit)
	}

	// Immediately clone and run git worktree add without any bootstrap push!
	cloneDir := filepath.Join(root, "clone-seeded")
	runLocalGit(t, root, "clone", seeded.RepositoryPath, cloneDir)
	if head := runLocalGit(t, cloneDir, "rev-parse", "HEAD"); head != seeded.InitialCommit {
		t.Fatalf("cloned HEAD = %q; want %q", head, seeded.InitialCommit)
	}
	wtDir := filepath.Join(root, "wt-task-1")
	runLocalGit(t, cloneDir, "worktree", "add", "-b", "work/task-1", wtDir, "HEAD")
	if wtHead := runLocalGit(t, wtDir, "rev-parse", "HEAD"); wtHead != seeded.InitialCommit {
		t.Fatalf("worktree HEAD = %q; want %q", wtHead, seeded.InitialCommit)
	}

	// Re-provisioning an existing repo with commits leaves commits/refs untouched.
	again, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{
		TenantID:    tenant,
		StorageRoot: storageRoot,
		Repository:  "shop/seeded",
		ResourceID:  "git-shop-seeded",
		HookBinary:  hookBin,
	})
	if err != nil {
		t.Fatalf("ProvisionRepository(re-run): %v", err)
	}
	if again.Created {
		t.Fatal("re-run Created = true; want false")
	}
	if afterOID := runLocalGit(t, seeded.RepositoryPath, "--git-dir="+seeded.RepositoryPath, "rev-parse", "refs/heads/main"); afterOID != seeded.InitialCommit {
		t.Fatalf("re-run changed refs/heads/main from %q to %q", seeded.InitialCommit, afterOID)
	}

	// 2. Opt out via Init: false (--empty): repository is unborn (no refs/heads/main).
	initFalse := false
	emptyRepo, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{
		TenantID:    tenant,
		StorageRoot: storageRoot,
		Repository:  "shop/empty",
		ResourceID:  "git-shop-empty",
		Init:        &initFalse,
		HookBinary:  hookBin,
	})
	if err != nil {
		t.Fatalf("ProvisionRepository(empty): %v", err)
	}
	if !emptyRepo.Created || emptyRepo.InitialCommit != "" {
		t.Fatalf("emptyRepo = %+v; want Created=true and empty InitialCommit", emptyRepo)
	}
	checkUnborn := exec.Command("git", "--git-dir="+emptyRepo.RepositoryPath, "rev-parse", "--verify", "--quiet", "refs/heads/main")
	if err := checkUnborn.Run(); err == nil {
		t.Fatal("Init: false repository unexpectedly has refs/heads/main")
	}

	// 3. Open preset: generates open policy without approval options.
	openRepo, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{
		TenantID:    tenant,
		StorageRoot: storageRoot,
		Repository:  "shop/proto",
		ResourceID:  "git-shop-proto",
		Policy:      api.RepositoryPolicyOpen,
		HookBinary:  hookBin,
	})
	if err != nil {
		t.Fatalf("ProvisionRepository(open): %v", err)
	}
	if openRepo.Policy != api.RepositoryPolicyOpen {
		t.Fatalf("openRepo.Policy = %q; want open", openRepo.Policy)
	}
	adminPath := filepath.Join(storageRoot, string(tenant), native.AdminRepository)
	confText := runLocalGit(t, adminPath, "--git-dir="+adminPath, "cat-file", "blob", "refs/heads/main:conf/git.conf")
	parsed, err := git.ParseConfig([]byte(confText))
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	protoPolicy, ok := parsed.Policy("shop/proto")
	if !ok {
		t.Fatal("missing shop/proto policy")
	}
	if _, guarded := protoPolicy.ApprovalFor("refs/heads/main"); guarded {
		t.Fatal("open preset must not set option approve on refs/heads/main")
	}
	if dec, _ := protoPolicy.Authorize(git.AccessRequest{
		Identity: git.Identity{Roles: []string{"engineer"}},
		Ref:      "refs/heads/main",
		Update:   git.UpdateFastForward,
	}); dec != git.DecisionAllow {
		t.Fatalf("open preset engineer main fast-forward = %v; want allow", dec)
	}
	if dec, _ := protoPolicy.Authorize(git.AccessRequest{
		Identity: git.Identity{ServiceID: "svc-1", ProjectScoped: true},
		Ref:      "refs/heads/main",
		Update:   git.UpdateFastForward,
	}); dec != git.DecisionDeny {
		t.Fatalf("open preset @service main fast-forward = %v; want deny", dec)
	}

	// 4. Invalid policy returns InvalidInput.
	if _, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{
		TenantID:    tenant,
		StorageRoot: storageRoot,
		Repository:  "shop/bad",
		ResourceID:  "git-shop-bad",
		Policy:      "wildcard",
		HookBinary:  hookBin,
	}); err == nil {
		t.Fatal("expected error for unknown policy preset")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("unknown policy err = %v; want InvalidInput", err)
	}
}

// TestGitServeHTTPGrantAndProtectEndpoints exercises POST /_kodema/repositories,
// /_kodema/repositories/grant, and /_kodema/repositories/protect including auth
// checks (services and engineers refused), open->protected upgrade, and
// concurrent updates preserving all stanzas cleanly.
func TestGitServeHTTPGrantAndProtectEndpoints(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-policy-http")
	root := t.TempDir()
	storageRoot := filepath.Join(root, "repos")
	journalDir := filepath.Join(root, "journal")
	tokenFile := filepath.Join(root, "provision-token")
	const provisionSecret = "policy-provision-secret"
	if err := os.WriteFile(tokenFile, []byte(provisionSecret+"\n"), 0o600); err != nil {
		t.Fatalf("write provision token: %v", err)
	}
	hookBinary := filepath.Join(root, "kodema-hook")
	if err := os.WriteFile(hookBinary, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write hook binary: %v", err)
	}
	if _, err := gitapp.ProvisionTenant(ctx, gitapp.ProvisionConfig{
		TenantID:         tenantID,
		StorageRoot:      storageRoot,
		JournalDirectory: journalDir,
		HookBinary:       hookBinary,
	}); err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}

	registry, err := actors.NewRegistry(actors.Config{TenantID: tenantID})
	if err != nil {
		t.Fatalf("actors.NewRegistry: %v", err)
	}
	defer func() { _ = registry.Close() }()

	server, err := gitapp.New(gitapp.Config{
		TenantID:           tenantID,
		StorageRoot:        storageRoot,
		JournalDirectory:   journalDir,
		HookBinary:         hookBinary,
		ProvisionTokenFile: tokenFile,
		ResourceIDs:        map[string]string{"admin": "git-admin"},
		Verify:             noopVerifyClient{},
		Actors: provisionTestReadVerifier{identities: map[string]git.Identity{
			"admin-tok":    {Roles: []string{"admin"}},
			"engineer-tok": {Roles: []string{"engineer"}},
			"svc-tok":      {ServiceID: "svc-ci", ProjectScoped: true},
		}},
		ActorHandles: registry,
		HookActors:   registry,
	})
	if err != nil {
		t.Fatalf("gitapp.New: %v", err)
	}
	httpServer := httptest.NewServer(server.Handler())
	defer httpServer.Close()

	post := func(path, token, body string) (*http.Response, []byte) {
		req, err := http.NewRequest(http.MethodPost, httpServer.URL+path, bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Content-Type", api.MediaType)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do(%s): %v", path, err)
		}
		defer func() { _ = resp.Body.Close() }()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		return resp, buf.Bytes()
	}

	// Provision two repos: proto/app (--open) and shop/web (governed).
	resp, raw := post(git.ProvisionHTTPPath, provisionSecret,
		`{"repository":"proto/app","resource_id":"git-proto-app","policy":"open"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("provision proto/app status=%d body=%s", resp.StatusCode, raw)
	}
	var provResp git.ProvisionHTTPResponse
	if err := json.Unmarshal(raw, &provResp); err != nil {
		t.Fatalf("decode provision: %v", err)
	}
	if provResp.Policy != "open" || provResp.InitialCommit == "" {
		t.Fatalf("provResp = %+v; want policy=open and non-empty initial_commit", provResp)
	}

	resp, raw = post(git.ProvisionHTTPPath, provisionSecret,
		`{"repository":"shop/web","resource_id":"git-shop-web"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("provision shop/web status=%d body=%s", resp.StatusCode, raw)
	}

	// Non-admin and service tokens are refused on grant and protect (403).
	for _, path := range []string{git.GrantHTTPPath, git.ProtectHTTPPath} {
		for _, badTok := range []string{"engineer-tok", "svc-tok"} {
			r, _ := post(path, badTok, `{"repository":"proto/app","principal":"ci-bot","refs":"refs/heads/work/","permission":"RW+"}`)
			if r.StatusCode != http.StatusForbidden {
				t.Fatalf("%s with %s status=%d; want 403", path, badTok, r.StatusCode)
			}
		}
		r, _ := post(path, "", `{}`)
		if r.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s unauthenticated status=%d; want 401", path, r.StatusCode)
		}
	}

	// Resource mismatch is refused with 409 Conflict.
	r, raw := post(git.GrantHTTPPath, provisionSecret,
		`{"repository":"proto/app","resource_id":"git-wrong","principal":"ci-bot","refs":"refs/heads/work/","permission":"RW+"}`)
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("grant with wrong resource_id status=%d body=%s; want 409", r.StatusCode, raw)
	}
	var conflictErr api.Error
	if err := json.Unmarshal(raw, &conflictErr); err != nil {
		t.Fatalf("decode 409 error: %v", err)
	}
	if conflictErr.Code != api.CodeVersionConflict || conflictErr.Message != "repository is bound to a different resource_id" {
		t.Fatalf("409 error = %+v; want code=%q message=%q", conflictErr, api.CodeVersionConflict, "repository is bound to a different resource_id")
	}

	// Malformed refs (including rule separator '=', control chars, Unicode whitespace,
	// Git revision metacharacters, and .lock) fail fast with 400 invalid_input.
	for _, badRef := range []string{
		"refs/heads/a=b",
		"refs/heads/a\u00a0b",
		"refs/heads/a~1",
		"refs/heads/a^2",
		"refs/heads/a:b",
		"refs/heads/a@{0}",
		"refs/heads/main.lock",
	} {
		payload, err := json.Marshal(git.GrantHTTPRequest{
			Repository: "proto/app",
			ResourceID: "git-proto-app",
			Principal:  "ci-bot",
			Refs:       badRef,
			Permission: "RW+",
		})
		if err != nil {
			t.Fatalf("marshal badRef %q: %v", badRef, err)
		}
		badResp, badBody := post(git.GrantHTTPPath, provisionSecret, string(payload))
		if badResp.StatusCode != http.StatusBadRequest {
			t.Fatalf("grant with invalid ref %q status=%d body=%s; want 400", badRef, badResp.StatusCode, badBody)
		}
		var apiErr api.Error
		if err := json.Unmarshal(badBody, &apiErr); err != nil {
			t.Fatalf("decode 400 error for %q: %v", badRef, err)
		}
		if apiErr.Code != api.CodeInvalidInput {
			t.Fatalf("grant with invalid ref %q code=%q; want %q", badRef, apiErr.Code, api.CodeInvalidInput)
		}
	}

	// Concurrent grant on shop/web and protect on proto/app must both succeed cleanly!
	var wg sync.WaitGroup
	errs := make(chan string, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		r, body := post(git.GrantHTTPPath, provisionSecret,
			`{"repository":"shop/web","resource_id":"git-shop-web","principal":"release-bot","refs":"refs/heads/releases/","permission":"RW"}`)
		if r.StatusCode != http.StatusOK {
			errs <- "grant failed: " + string(body)
		}
	}()
	go func() {
		defer wg.Done()
		r, body := post(git.ProtectHTTPPath, "admin-tok",
			`{"repository":"proto/app","resource_id":"git-proto-app","branch":"main","reviewer":"reviewer"}`)
		if r.StatusCode != http.StatusOK {
			errs <- "protect failed: " + string(body)
		}
	}()
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatal(msg)
	}

	// Verify admin/conf/git.conf contains BOTH updates cleanly and parses!
	adminPath := filepath.Join(storageRoot, string(tenantID), native.AdminRepository)
	confText := runLocalGit(t, adminPath, "--git-dir="+adminPath, "cat-file", "blob", "refs/heads/main:conf/git.conf")
	parsed, err := git.ParseConfig([]byte(confText))
	if err != nil {
		t.Fatalf("ParseConfig after concurrent mutations: %v\n%s", err, confText)
	}

	// Check shop/web grant took effect.
	webPol, ok := parsed.Policy("shop/web")
	if !ok {
		t.Fatal("missing shop/web after concurrent edits")
	}
	if dec, _ := webPol.Authorize(git.AccessRequest{
		Identity: git.Identity{ServiceID: "release-bot"},
		Ref:      "refs/heads/releases/v1",
		Update:   git.UpdateCreate,
	}); dec != git.DecisionAllow {
		t.Fatalf("release-bot on shop/web releases/ = %v; want allow\n%s", dec, confText)
	}

	// Check proto/app was upgraded from --open to governed.
	protoPol, ok := parsed.Policy("proto/app")
	if !ok {
		t.Fatal("missing proto/app after concurrent edits")
	}
	if role, guarded := protoPol.ApprovalFor("refs/heads/main"); !guarded || role != "reviewer" {
		t.Fatalf("proto/app ApprovalFor(main) = %q, %v; want reviewer, true\n%s", role, guarded, confText)
	}
	if mode, hasRebase := protoPol.ApproveRebaseFor("refs/heads/main"); !hasRebase || mode != git.ApproveRebaseDisjoint {
		t.Fatalf("proto/app ApproveRebaseFor(main) = %q, %v; want disjoint, true\n%s", mode, hasRebase, confText)
	}
	if dec, _ := protoPol.Authorize(git.AccessRequest{
		Identity: git.Identity{Roles: []string{"engineer"}},
		Ref:      "refs/heads/main",
		Update:   git.UpdateFastForward,
	}); dec != git.DecisionDeny {
		t.Fatalf("protected proto/app engineer main push = %v; want deny\n%s", dec, confText)
	}
}
