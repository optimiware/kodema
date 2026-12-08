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
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/id"
)

func seedLocalCommitInBareRepo(t *testing.T, bareDir, branch string) string {
	t.Helper()
	workDir := filepath.Join(t.TempDir(), "work")
	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=/dev/null",
			"GIT_AUTHOR_NAME=Kodema Test",
			"GIT_AUTHOR_EMAIL=test@kodema.local",
			"GIT_COMMITTER_NAME=Kodema Test",
			"GIT_COMMITTER_EMAIL=test@kodema.local",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("mkdir workDir: %v", err)
	}
	runGit(workDir, "init", "-b", branch)
	if err := os.WriteFile(filepath.Join(workDir, "README.md"), []byte("seeded\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit(workDir, "add", "README.md")
	runGit(workDir, "commit", "-m", "initial commit")
	sha := runGit(workDir, "rev-parse", "HEAD")
	// Push directly with hooks bypassed by updating the bare repo via git fetch
	// (simulating a locally seeded root commit or adopted bare repo that never
	// emitted a git.ref.updated event).
	runGit(bareDir, "fetch", workDir, "refs/heads/"+branch+":refs/heads/"+branch)
	return sha
}

func TestGitServeHTTPRefHead(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-refhead")
	root := t.TempDir()
	storageRoot := filepath.Join(root, "repos")
	journalDir := filepath.Join(root, "journal")
	tokenFile := filepath.Join(root, "provision-token")
	const provisionSecret = "super-secret-refhead-token-456"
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

	// Deliberately omit static ResourceIDs for "admin" to verify that
	// repository=="admin" && resource_id=="git-admin" works cleanly while
	// non-matching resource_ids for "admin" are rejected with 403.
	server, err := gitapp.New(gitapp.Config{
		TenantID:           tenantID,
		StorageRoot:        storageRoot,
		JournalDirectory:   journalDir,
		HookBinary:         hookBinary,
		ProvisionTokenFile: tokenFile,
		Verify:             noopVerifyClient{},
		Actors: provisionTestReadVerifier{identities: map[string]git.Identity{
			"human-admin": {Roles: []string{"admin"}},
		}},
		ActorHandles: registry,
		HookActors:   registry,
	})
	if err != nil {
		t.Fatalf("gitapp.New: %v", err)
	}
	defer func() { _ = server.Close() }()

	httpServer := httptest.NewServer(server.Handler())
	defer httpServer.Close()

	postJSON := func(path, token, body string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, httpServer.URL+path, bytes.NewBufferString(body))
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", api.MediaType)
		resp, err := httpServer.Client().Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		return resp
	}

	// Provision shop/web with authoritative resource_id git-shop-web in conf/git.conf (init=false so main starts unborn).
	resp := postJSON(git.ProvisionHTTPPath, provisionSecret, `{"repository":"shop/web","resource_id":"git-shop-web","default_branch":"main","init":false}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("provision shop/web status = %d; want 200", resp.StatusCode)
	}

	// 1. Missing or invalid provision token (including human admin token) -> 401.
	for _, token := range []string{"", "wrong-token", "human-admin"} {
		resp = postJSON(git.RefHeadHTTPPath, token, `{"repository":"shop/web","resource_id":"git-shop-web","ref":"refs/heads/main"}`)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("token %q status = %d; want 401", token, resp.StatusCode)
		}
	}

	// 2. Non-POST -> 405.
	getReq, _ := http.NewRequest(http.MethodGet, httpServer.URL+git.RefHeadHTTPPath, nil)
	getReq.Header.Set("Authorization", "Bearer "+provisionSecret)
	resp, err = httpServer.Client().Do(getReq)
	if err != nil {
		t.Fatalf("GET ref-head: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d; want 405", resp.StatusCode)
	}

	// 3. Invalid refs and keep-ref namespace -> 400.
	for _, badBody := range []string{
		`{"repository":"shop/web","resource_id":"git-shop-web","ref":"main"}`,
		`{"repository":"shop/web","resource_id":"git-shop-web","ref":"refs/heads/a..b"}`,
		`{"repository":"shop/web","resource_id":"git-shop-web","ref":"refs/kodema/keep/abc"}`,
		`{"repository":"shop/web","resource_id":"git-shop-web","ref":"--all"}`,
		`{"repository":"shop/web","resource_id":"git-shop-web","ref":"refs/heads/main","unknown":true}`,
	} {
		resp = postJSON(git.RefHeadHTTPPath, provisionSecret, badBody)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("bad body %s status = %d; want 400", badBody, resp.StatusCode)
		}
	}

	// 4. Unborn ref on newly provisioned repo -> 404 with found: false.
	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"shop/web","resource_id":"git-shop-web","ref":"refs/heads/main"}`)
	var unborn git.RefHeadHTTPResponse
	if err := json.NewDecoder(resp.Body).Decode(&unborn); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode unborn: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound || unborn.Found || unborn.Commit != "" || unborn.Code != api.CodeNotFound {
		t.Fatalf("unborn response = status %d %+v; want 404 found=false", resp.StatusCode, unborn)
	}

	// 5. Seed a local commit directly into shop/web bare repo (no git.ref.updated event) -> 200 with exact SHA.
	bareDir := filepath.Join(storageRoot, string(tenantID), "shop", "web")
	seededSHA := seedLocalCommitInBareRepo(t, bareDir, "main")

	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"shop/web.git","resource_id":"git-shop-web","ref":"refs/heads/main"}`)
	var found git.RefHeadHTTPResponse
	if err := json.NewDecoder(resp.Body).Decode(&found); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode found: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !found.Found || found.Commit != seededSHA || found.Repository != "shop/web" {
		t.Fatalf("found response = status %d %+v; want 200 commit=%s", resp.StatusCode, found, seededSHA)
	}

	// 6. CRITICAL cross-project spoofing defense: mismatched resource_id vs conf/git.conf -> 403 Forbidden.
	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"shop/web","resource_id":"git-project-b-spoof","ref":"refs/heads/main"}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("mismatched resource_id status = %d; want 403", resp.StatusCode)
	}

	// 7. Unregistered repository -> 404 NotFound.
	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"unregistered/repo","resource_id":"git-unregistered","ref":"refs/heads/main"}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unregistered repo status = %d; want 404", resp.StatusCode)
	}

	// 8. Admin repository works with resource_id == "git-admin" and resolves its live commit SHA.
	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"admin","resource_id":"git-admin","ref":"refs/heads/main"}`)
	var adminFound git.RefHeadHTTPResponse
	if err := json.NewDecoder(resp.Body).Decode(&adminFound); err != nil {
		_ = resp.Body.Close()
		t.Fatalf("decode adminFound: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !adminFound.Found || len(adminFound.Commit) != 40 {
		t.Fatalf("admin response = status %d %+v; want 200 with 40-char commit SHA", resp.StatusCode, adminFound)
	}

	// 9. Admin repository with wrong resource_id -> 403 Forbidden.
	resp = postJSON(git.RefHeadHTTPPath, provisionSecret, `{"repository":"admin","resource_id":"git-not-admin","ref":"refs/heads/main"}`)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("admin wrong resource_id status = %d; want 403", resp.StatusCode)
	}
}
