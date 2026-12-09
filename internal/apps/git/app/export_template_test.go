package app_test

import (
	"bytes"
	"context"
	"encoding/base64"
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

func TestGitServeExportTemplateEndToEnd(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-templates")
	root := t.TempDir()
	storageRoot := filepath.Join(root, "repos")
	journalDir := filepath.Join(root, "journal")
	tokenFile := filepath.Join(root, "provision-token")
	const provisionSecret = "export-template-token-abc"
	if err := os.WriteFile(tokenFile, []byte(provisionSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hookBinary := filepath.Join(root, "kodema-hook")
	if err := os.WriteFile(hookBinary, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}

	if _, err := gitapp.ProvisionTenant(ctx, gitapp.ProvisionConfig{
		TenantID:         tenantID,
		StorageRoot:      storageRoot,
		JournalDirectory: journalDir,
		HookBinary:       hookBinary,
	}); err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}

	adminBare := filepath.Join(storageRoot, string(tenantID), "admin")
	{
		workDir := t.TempDir()
		runGitCmd(t, workDir, "clone", adminBare, ".")
		writeTestFile(t, workDir, "conf/git.conf", `
repo admin
    option resource = git-admin
    RW+ = @admin

repo platform/templates
    option resource = git-platform-templates
    R = @engineer svc-ci
    - = @viewer

repo platform/bad-templates
    option resource = git-bad-templates
    R = @all
`, 0o644)
		runGitCmd(t, workDir, "add", "conf/git.conf")
		runGitCmd(t, workDir, "commit", "-m", "configure template repos")
		runGitCmd(t, workDir, "push", "origin", "HEAD:refs/heads/main")
	}

	initBareRepo := func(repo string) string {
		bare := filepath.Join(storageRoot, string(tenantID), filepath.FromSlash(repo))
		if err := os.MkdirAll(filepath.Dir(bare), 0o755); err != nil {
			t.Fatal(err)
		}
		runGitCmd(t, root, "init", "--bare", bare)
		return bare
	}

	const sampleYAML = "kind: template\naction:\n  image: registry.example.com/go:1\n  commands:\n    - go test ./...\n"
	exact64KiB := "kind: template\n# " + strings.Repeat("a", int(git.MaxExportTemplateBytes)-len("kind: template\n# "))
	if int64(len(exact64KiB)) != git.MaxExportTemplateBytes {
		t.Fatalf("exact64KiB len = %d; want %d", len(exact64KiB), git.MaxExportTemplateBytes)
	}

	tplBare := initBareRepo("platform/templates")
	mainSHA := commitTreeToBare(t, tplBare, "main", func(dir string) {
		writeTestFile(t, dir, "ci/verify.yaml", sampleYAML, 0o644)
		writeTestFile(t, dir, "ci/exec.yml", sampleYAML, 0o755)
		writeTestFile(t, dir, "ci/exact64k.yaml", exact64KiB, 0o644)
		writeTestFile(t, dir, "ci/readme.txt", "not yaml\n", 0o644)
	})
	// Annotated tag v1 -> mainSHA, lightweight tag v1-light -> mainSHA, and
	// ambiguous ref "both" existing as both branch and tag.
	runGitCmd(t, tplBare, "tag", "-a", "v1", "-m", "release v1", mainSHA)
	runGitCmd(t, tplBare, "tag", "v1-light", mainSHA)
	runGitCmd(t, tplBare, "update-ref", "refs/heads/both", mainSHA)
	runGitCmd(t, tplBare, "tag", "both", mainSHA)
	// Malicious branch refs/heads/refs/tags/v2 must never hijack refs/tags/v2.
	runGitCmd(t, tplBare, "update-ref", "refs/heads/refs/tags/v2", mainSHA)

	badBare := initBareRepo("platform/bad-templates")
	commitTreeToBare(t, badBare, "symlink", func(dir string) {
		if err := os.Symlink("/etc/passwd", filepath.Join(dir, "link.yaml")); err != nil {
			t.Fatal(err)
		}
	})
	commitTreeToBare(t, badBare, "oversize", func(dir string) {
		writeTestFile(t, dir, "huge.yaml", strings.Repeat("x", int(git.MaxExportTemplateBytes)+1), 0o644)
	})
	commitTreeToBare(t, badBare, "dir-as-yaml", func(dir string) {
		writeTestFile(t, dir, "dir.yaml/nested.yaml", sampleYAML, 0o644)
	})
	// Gitlink (160000 commit) named sub.yaml via mktree plumbing.
	{
		treeCmd := exec.Command("git", "-C", badBare, "mktree")
		treeCmd.Stdin = strings.NewReader("160000 commit " + mainSHA + "\tsub.yaml\n")
		treeOut, err := treeCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("mktree gitlink: %v\n%s", err, treeOut)
		}
		commitCmd := exec.Command("git", "-C", badBare, "commit-tree", strings.TrimSpace(string(treeOut)), "-m", "gitlink")
		commitCmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=T", "GIT_AUTHOR_EMAIL=t@e", "GIT_COMMITTER_NAME=T", "GIT_COMMITTER_EMAIL=t@e")
		commitOut, err := commitCmd.CombinedOutput()
		if err != nil {
			t.Fatalf("commit-tree gitlink: %v\n%s", err, commitOut)
		}
		runGitCmd(t, badBare, "update-ref", "refs/heads/gitlink", strings.TrimSpace(string(commitOut)))
	}

	registry, err := actors.NewRegistry(actors.Config{TenantID: tenantID})
	if err != nil {
		t.Fatal(err)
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
		Actors:             provisionTestReadVerifier{},
		ActorHandles:       registry,
		HookActors:         registry,
	})
	if err != nil {
		t.Fatalf("gitapp.New: %v", err)
	}
	defer func() { _ = server.Close() }()

	callExport := func(token string, body git.ExportTemplateHTTPRequest) (*httptest.ResponseRecorder, git.ExportTemplateHTTPResponse, api.Error) {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, git.ExportTemplateHTTPPath, bytes.NewReader(raw))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		var okResp git.ExportTemplateHTTPResponse
		var errResp api.Error
		if rec.Code == http.StatusOK {
			if err := json.Unmarshal(rec.Body.Bytes(), &okResp); err != nil {
				t.Fatalf("decode 200 response: %v (%s)", err, rec.Body.String())
			}
		} else {
			_ = json.Unmarshal(rec.Body.Bytes(), &errResp)
		}
		return rec, okResp, errResp
	}

	eng := &git.Identity{Roles: []string{"engineer"}}
	viewer := &git.Identity{Roles: []string{"viewer"}}
	svcOK := &git.Identity{ServiceID: "svc-ci"}
	svcDenied := &git.Identity{ServiceID: "svc-other"}

	// 1. Auth & HTTP method/query enforcement.
	if rec, _, _ := callExport("", git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d; want 401", rec.Code)
	}
	if rec, _, _ := callExport("wrong-token", git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d; want 401", rec.Code)
	}
	{
		req := httptest.NewRequest(http.MethodGet, git.ExportTemplateHTTPPath, nil)
		req.Header.Set("Authorization", "Bearer "+provisionSecret)
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET status = %d; want 405", rec.Code)
		}
	}

	// 2. Tenant, admin, and read (R) policy enforcement.
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{TenantID: "other-tenant", Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "admin", Ref: "main", Path: "conf/git.yaml", Actor: eng}); rec.Code != http.StatusForbidden {
		t.Fatalf("admin repo status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml"}); rec.Code != http.StatusForbidden {
		t.Fatalf("missing actor status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml", Actor: viewer}); rec.Code != http.StatusForbidden {
		t.Fatalf("denied viewer status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/verify.yaml", Actor: svcDenied}); rec.Code != http.StatusForbidden {
		t.Fatalf("denied service status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/unknown", Ref: "main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown repo status = %d; want 404", rec.Code)
	}

	// 3. Successful resolution across branch, annotated tag, lightweight tag, full refs, and 40-hex SHA.
	for _, tc := range []struct {
		name  string
		ref   string
		path  string
		actor *git.Identity
		want  string
	}{
		{"branch short", "main", "ci/verify.yaml", eng, sampleYAML},
		{"annotated tag short", "v1", "ci/verify.yaml", svcOK, sampleYAML},
		{"lightweight tag short", "v1-light", "ci/exec.yml", eng, sampleYAML},
		{"full branch ref", "refs/heads/main", "ci/verify.yaml", eng, sampleYAML},
		{"full tag ref", "refs/tags/v1", "ci/verify.yaml", eng, sampleYAML},
		{"exact 40-hex SHA", mainSHA, "ci/verify.yaml", eng, sampleYAML},
		{"exact 64KiB boundary", "main", "ci/exact64k.yaml", eng, exact64KiB},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, resp, errResp := callExport(provisionSecret, git.ExportTemplateHTTPRequest{
				TenantID:   string(tenantID),
				Repository: "platform/templates",
				Ref:        tc.ref,
				Path:       tc.path,
				Actor:      tc.actor,
			})
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d (%+v); want 200", rec.Code, errResp)
			}
			if resp.Commit != mainSHA {
				t.Fatalf("commit = %q; want %q", resp.Commit, mainSHA)
			}
			decoded, err := base64.StdEncoding.DecodeString(resp.ContentBase64)
			if err != nil {
				t.Fatalf("base64 decode: %v", err)
			}
			if string(decoded) != tc.want || resp.Size != int64(len(tc.want)) {
				t.Fatalf("decoded len=%d size=%d; want len=%d", len(decoded), resp.Size, len(tc.want))
			}
		})
	}

	// 4. Ambiguous short ref and non-DWIM full tag check.
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "both", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("ambiguous short ref status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "refs/tags/v2", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusNotFound {
		t.Fatalf("DWIM hijack refs/tags/v2 status = %d; want 404", rec.Code)
	}

	// 5. Security refusals: symlink, gitlink, tree/directory, oversize (>64KiB), non-yaml, .git segment, missing file.
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/bad-templates", Ref: "symlink", Path: "link.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("symlink status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/bad-templates", Ref: "gitlink", Path: "sub.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("gitlink status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/bad-templates", Ref: "oversize", Path: "huge.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("oversize (>64KiB) status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/bad-templates", Ref: "dir-as-yaml", Path: "dir.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("directory named dir.yaml status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/readme.txt", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("non-yaml status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: ".git/config.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf(".git segment status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/missing.yaml", Actor: eng}); rec.Code != http.StatusNotFound {
		t.Fatalf("missing file status = %d; want 404", rec.Code)
	}

	// 6. Additional boundary refusals: admin variants, path traversal, flag-like ref, NUL byte, query string.
	for _, repo := range []string{"admin/sub", "Admin", "admin.git", "admin.git/sub"} {
		if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: repo, Ref: "main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusForbidden {
			t.Fatalf("repo %q status = %d; want 403", repo, rec.Code)
		}
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "../escape.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("path traversal status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "-main", Path: "ci/verify.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("flag-like ref status = %d; want 400", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportTemplateHTTPRequest{Repository: "platform/templates", Ref: "main", Path: "ci/bad\x00.yaml", Actor: eng}); rec.Code != http.StatusBadRequest {
		t.Fatalf("NUL byte path status = %d; want 400", rec.Code)
	}
	qReq := httptest.NewRequest(http.MethodPost, git.ExportTemplateHTTPPath+"?x=1", bytes.NewReader([]byte(`{}`)))
	qReq.Header.Set("Authorization", "Bearer "+provisionSecret)
	qRec := httptest.NewRecorder()
	server.Handler().ServeHTTP(qRec, qReq)
	if qRec.Code != http.StatusBadRequest {
		t.Fatalf("query string status = %d; want 400", qRec.Code)
	}
}
