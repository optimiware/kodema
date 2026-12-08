package app_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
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

func runGitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Kodema Test",
		"GIT_AUTHOR_EMAIL=test@kodema.local",
		"GIT_COMMITTER_NAME=Kodema Test",
		"GIT_COMMITTER_EMAIL=test@kodema.local",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

func commitTreeToBare(t *testing.T, barePath, branch string, setup func(workDir string)) string {
	t.Helper()
	workDir := t.TempDir()
	runGitCmd(t, workDir, "init", "-b", branch)
	setup(workDir)
	runGitCmd(t, workDir, "add", "-A")
	runGitCmd(t, workDir, "commit", "-m", "test commit")
	sha := runGitCmd(t, workDir, "rev-parse", "HEAD")
	runGitCmd(t, workDir, "push", barePath, "HEAD:refs/heads/"+branch)
	return sha
}

func writeTestFile(t *testing.T, root, rel, content string, mode os.FileMode) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), mode); err != nil {
		t.Fatal(err)
	}
}

func TestGitServeExportScriptsEndToEnd(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-scripts")
	root := t.TempDir()
	storageRoot := filepath.Join(root, "repos")
	journalDir := filepath.Join(root, "journal")
	tokenFile := filepath.Join(root, "provision-token")
	const provisionSecret = "export-scripts-token-xyz"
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

	// Commit tenant policy allowing @engineer and svc-ci to read test repos,
	// while denying @viewer on restricted/tools.
	adminBare := filepath.Join(storageRoot, string(tenantID), "admin")
	commitAdminPolicy := func(conf string) {
		workDir := t.TempDir()
		runGitCmd(t, workDir, "clone", adminBare, ".")
		writeTestFile(t, workDir, "conf/git.conf", conf, 0o644)
		runGitCmd(t, workDir, "add", "conf/git.conf")
		runGitCmd(t, workDir, "commit", "-m", "configure script repos")
		runGitCmd(t, workDir, "push", "origin", "HEAD:refs/heads/main")
	}
	commitAdminPolicy(`
repo admin
    option resource = git-admin
    RW+ = @admin

repo platform/bin-repo
    option resource = git-bin-repo
    R = @engineer svc-ci
    - = @viewer

repo platform/scripts-repo
    option resource = git-scripts-repo
    R = @all

repo platform/kodema-bin-repo
    option resource = git-kodema-bin-repo
    R = @all

repo platform/root-exec-repo
    option resource = git-root-exec-repo
    R = @all

repo platform/bad-repo
    option resource = git-bad-repo
    R = @all
`)

	initBareRepo := func(repo string) string {
		bare := filepath.Join(storageRoot, string(tenantID), filepath.FromSlash(repo))
		if err := os.MkdirAll(filepath.Dir(bare), 0o755); err != nil {
			t.Fatal(err)
		}
		runGitCmd(t, root, "init", "--bare", bare)
		return bare
	}

	// 1. bin/ priority over scripts/, with nested subdir, non-exec helper,
	// non-UTF-8 binary payload, annotated tag, and DWIM hijack branch.
	binaryData := []byte{0x7f, 'E', 'L', 'F', 0x00, 0xff, 0xfe, 0x80, '\n'}
	binBare := initBareRepo("platform/bin-repo")
	binSHA := commitTreeToBare(t, binBare, "main", func(dir string) {
		writeTestFile(t, dir, "bin/deploy", "#!/bin/sh\necho deploy\n", 0o755)
		writeTestFile(t, dir, "bin/lib/common.sh", "LIB=1\n", 0o644)
		writeTestFile(t, dir, "bin/lib/blob.dat", string(binaryData), 0o644)
		writeTestFile(t, dir, "scripts/ignored", "#!/bin/sh\necho ignored\n", 0o755)
		writeTestFile(t, dir, "custom/tool", "#!/bin/sh\necho custom\n", 0o755)
	})
	// Create an annotated tag refs/tags/v1.0 pointing at binSHA and a malicious
	// branch refs/heads/refs/tags/v2.0 to verify exact ref lookup (no DWIM).
	runGitCmd(t, binBare, "tag", "-a", "v1.0", "-m", "release v1.0", binSHA)
	annotatedTagOID := runGitCmd(t, binBare, "show-ref", "--verify", "--hash", "refs/tags/v1.0")
	binTreeOID := runGitCmd(t, binBare, "rev-parse", binSHA+"^{tree}")
	binBlobOID := runGitCmd(t, binBare, "rev-parse", binSHA+":bin/deploy")
	runGitCmd(t, binBare, "update-ref", "refs/heads/refs/tags/v2.0", binSHA)

	// 2. scripts/ discovery when bin/ absent.
	scriptsBare := initBareRepo("platform/scripts-repo")
	scriptsSHA := commitTreeToBare(t, scriptsBare, "main", func(dir string) {
		writeTestFile(t, dir, "scripts/lint", "#!/bin/sh\necho lint\n", 0o755)
		writeTestFile(t, dir, ".kodema/bin/ignored", "#!/bin/sh\necho ignored\n", 0o755)
	})

	// 3. .kodema/bin/ discovery when bin/ and scripts/ absent.
	kodemaBinBare := initBareRepo("platform/kodema-bin-repo")
	kodemaBinSHA := commitTreeToBare(t, kodemaBinBare, "main", func(dir string) {
		writeTestFile(t, dir, ".kodema/bin/check", "#!/bin/sh\necho check\n", 0o755)
	})

	// 4. Executable regular root files fallback (ignores dotfiles and non-exec files).
	rootExecBare := initBareRepo("platform/root-exec-repo")
	rootExecSHA := commitTreeToBare(t, rootExecBare, "main", func(dir string) {
		writeTestFile(t, dir, "run-me", "#!/bin/sh\necho root\n", 0o755)
		writeTestFile(t, dir, ".hidden-exec", "#!/bin/sh\necho hidden\n", 0o755)
		writeTestFile(t, dir, "README.md", "docs\n", 0o644)
	})

	// 5. Security/bounds bad branches in platform/bad-repo.
	badBare := initBareRepo("platform/bad-repo")
	commitTreeToBare(t, badBare, "symlink", func(dir string) {
		writeTestFile(t, dir, "bin/good", "#!/bin/sh\necho ok\n", 0o755)
		if err := os.Symlink("/etc/passwd", filepath.Join(dir, "bin", "evil")); err != nil {
			t.Fatal(err)
		}
	})
	commitTreeToBare(t, badBare, "kodema-name", func(dir string) {
		writeTestFile(t, dir, "bin/kodema", "#!/bin/sh\necho shadow\n", 0o755)
	})
	commitTreeToBare(t, badBare, "too-many", func(dir string) {
		for i := range 65 {
			writeTestFile(t, dir, fmt.Sprintf("bin/s-%03d", i), "#!/bin/sh\n", 0o755)
		}
	})
	commitTreeToBare(t, badBare, "too-big", func(dir string) {
		writeTestFile(t, dir, "bin/huge", strings.Repeat("a", 512*1024+1), 0o755)
	})
	// Gitlink (160000 commit) via mktree plumbing in bare repo.
	gitlinkBlob := runGitCmd(t, badBare, "hash-object", "-w", "--stdin")
	_ = gitlinkBlob
	subTreeCmd := exec.Command("git", "-C", badBare, "mktree")
	subTreeCmd.Stdin = strings.NewReader("160000 commit " + binSHA + "\tsubmod\n")
	subTreeOut, err := subTreeCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mktree gitlink: %v\n%s", err, subTreeOut)
	}
	rootTreeCmd := exec.Command("git", "-C", badBare, "mktree")
	rootTreeCmd.Stdin = strings.NewReader("040000 tree " + strings.TrimSpace(string(subTreeOut)) + "\tbin\n")
	rootTreeOut, err := rootTreeCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mktree root: %v\n%s", err, rootTreeOut)
	}
	gitlinkCommitCmd := exec.Command("git", "-C", badBare, "commit-tree", strings.TrimSpace(string(rootTreeOut)), "-m", "gitlink")
	gitlinkCommitCmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=T", "GIT_AUTHOR_EMAIL=t@e", "GIT_COMMITTER_NAME=T", "GIT_COMMITTER_EMAIL=t@e")
	gitlinkCommitOut, err := gitlinkCommitCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("commit-tree gitlink: %v\n%s", err, gitlinkCommitOut)
	}
	runGitCmd(t, badBare, "update-ref", "refs/heads/gitlink", strings.TrimSpace(string(gitlinkCommitOut)))

	// Dot-git segment inside bin/.git/evil via mktree plumbing.
	blobCmd := exec.Command("git", "-C", badBare, "hash-object", "-w", "--stdin")
	blobCmd.Stdin = strings.NewReader("evil\n")
	blobOut, err := blobCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("hash-object: %v\n%s", err, blobOut)
	}
	dotGitTreeCmd := exec.Command("git", "-C", badBare, "mktree")
	dotGitTreeCmd.Stdin = strings.NewReader("100644 blob " + strings.TrimSpace(string(blobOut)) + "\tconfig\n")
	dotGitTreeOut, err := dotGitTreeCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mktree .git: %v\n%s", err, dotGitTreeOut)
	}
	binDotGitCmd := exec.Command("git", "-C", badBare, "mktree")
	binDotGitCmd.Stdin = strings.NewReader("040000 tree " + strings.TrimSpace(string(dotGitTreeOut)) + "\t.git\n")
	binDotGitOut, err := binDotGitCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mktree bin/.git: %v\n%s", err, binDotGitOut)
	}
	rootDotGitCmd := exec.Command("git", "-C", badBare, "mktree")
	rootDotGitCmd.Stdin = strings.NewReader("040000 tree " + strings.TrimSpace(string(binDotGitOut)) + "\tbin\n")
	rootDotGitOut, err := rootDotGitCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("mktree root .git: %v\n%s", err, rootDotGitOut)
	}
	dotGitCommitCmd := exec.Command("git", "-C", badBare, "commit-tree", strings.TrimSpace(string(rootDotGitOut)), "-m", "dotgit")
	dotGitCommitCmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=T", "GIT_AUTHOR_EMAIL=t@e", "GIT_COMMITTER_NAME=T", "GIT_COMMITTER_EMAIL=t@e")
	dotGitCommitOut, err := dotGitCommitCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("commit-tree dotgit: %v\n%s", err, dotGitCommitOut)
	}
	runGitCmd(t, badBare, "update-ref", "refs/heads/dotgit", strings.TrimSpace(string(dotGitCommitOut)))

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

	callExport := func(token string, body git.ExportScriptsHTTPRequest) (*httptest.ResponseRecorder, git.ExportScriptsHTTPResponse, api.Error) {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, git.ExportScriptsHTTPPath, bytes.NewReader(raw))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		server.Handler().ServeHTTP(rec, req)
		var okResp git.ExportScriptsHTTPResponse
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

	// Auth & tenant/admin enforcement.
	if rec, _, _ := callExport("", git.ExportScriptsHTTPRequest{Repository: "platform/bin-repo", ResolveOnly: true, Actor: eng}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d; want 401", rec.Code)
	}
	if rec, _, _ := callExport("wrong-token", git.ExportScriptsHTTPRequest{Repository: "platform/bin-repo", ResolveOnly: true, Actor: eng}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token status = %d; want 401", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{TenantID: "other-tenant", Repository: "platform/bin-repo", ResolveOnly: true, Actor: eng}); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{Repository: "admin", ResolveOnly: true, Actor: eng}); rec.Code != http.StatusForbidden {
		t.Fatalf("admin repo status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{Repository: "platform/bin-repo", ResolveOnly: true, Actor: viewer}); rec.Code != http.StatusForbidden {
		t.Fatalf("unauthorized viewer status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{Repository: "platform/bin-repo", ResolveOnly: true, Actor: svcDenied}); rec.Code != http.StatusForbidden {
		t.Fatalf("unauthorized service status = %d; want 403", rec.Code)
	}
	if rec, _, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{Repository: "platform/missing", ResolveOnly: true, Actor: eng}); rec.Code != http.StatusNotFound {
		t.Fatalf("missing repo status = %d; want 404", rec.Code)
	}

	// Authorized bin/ resolve_only=true returns metadata without data_base64.
	rec, resp, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{
		TenantID:    string(tenantID),
		Repository:  "platform/bin-repo",
		Ref:         "refs/heads/main",
		ResolveOnly: true,
		Actor:       svcOK,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("bin-repo resolve_only status = %d (%s); want 200", rec.Code, rec.Body.String())
	}
	if resp.Commit != binSHA || resp.ResolvedPath != "bin" || len(resp.Files) != 3 {
		t.Fatalf("bin-repo resolve_only = %+v; want commit=%s path=bin 3 files", resp, binSHA)
	}
	for _, f := range resp.Files {
		if f.DataBase64 != "" {
			t.Fatalf("resolve_only unexpectedly returned body for %q", f.Path)
		}
	}

	// Full export by pinned commit (activation path, no actor needed when commit pinned).
	rec, resp, _ = callExport(provisionSecret, git.ExportScriptsHTTPRequest{
		TenantID:   string(tenantID),
		Repository: "platform/bin-repo",
		Commit:     binSHA,
		Path:       "bin",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("bin-repo full export status = %d (%s); want 200", rec.Code, rec.Body.String())
	}
	gotFiles := make(map[string]git.ExportedScriptFile)
	for _, f := range resp.Files {
		gotFiles[f.Path] = f
	}
	deployData, err := base64.StdEncoding.DecodeString(gotFiles["deploy"].DataBase64)
	if err != nil || string(deployData) != "#!/bin/sh\necho deploy\n" || !gotFiles["deploy"].Executable {
		t.Fatalf("deploy file = %+v (data=%q, err=%v)", gotFiles["deploy"], deployData, err)
	}
	libData, err := base64.StdEncoding.DecodeString(gotFiles["lib/common.sh"].DataBase64)
	if err != nil || string(libData) != "LIB=1\n" || gotFiles["lib/common.sh"].Executable {
		t.Fatalf("lib/common.sh = %+v (data=%q, err=%v)", gotFiles["lib/common.sh"], libData, err)
	}
	gotBinary, err := base64.StdEncoding.DecodeString(gotFiles["lib/blob.dat"].DataBase64)
	if err != nil || !bytes.Equal(gotBinary, binaryData) || gotFiles["lib/blob.dat"].Executable {
		t.Fatalf("lib/blob.dat = %+v (data=%x, err=%v)", gotFiles["lib/blob.dat"], gotBinary, err)
	}

	// Annotated tag peels to the underlying commit SHA.
	rec, resp, _ = callExport(provisionSecret, git.ExportScriptsHTTPRequest{
		Repository:  "platform/bin-repo",
		Ref:         "refs/tags/v1.0",
		ResolveOnly: true,
		Actor:       eng,
	})
	if rec.Code != http.StatusOK || resp.Commit != binSHA {
		t.Fatalf("annotated tag refs/tags/v1.0 = (%d, %+v); want 200 commit=%s", rec.Code, resp, binSHA)
	}

	// Missing refs/tags/v2.0 must NOT resolve via DWIM to refs/heads/refs/tags/v2.0.
	rec, _, _ = callExport(provisionSecret, git.ExportScriptsHTTPRequest{
		Repository:  "platform/bin-repo",
		Ref:         "refs/tags/v2.0",
		ResolveOnly: true,
		Actor:       eng,
	})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("DWIM hijack refs/tags/v2.0 status = %d (%s); want 404", rec.Code, rec.Body.String())
	}

	// Non-commit 40-hex OIDs (tree, blob, and annotated tag object SHA) rejected with 404.
	for _, tc := range []struct {
		name string
		oid  string
	}{
		{"tree", binTreeOID},
		{"blob", binBlobOID},
		{"annotated-tag-object", annotatedTagOID},
	} {
		rec, _, _ = callExport(provisionSecret, git.ExportScriptsHTTPRequest{
			Repository:  "platform/bin-repo",
			Commit:      tc.oid,
			ResolveOnly: true,
			Actor:       eng,
		})
		if rec.Code != http.StatusNotFound {
			t.Fatalf("non-commit OID %s (%s) status = %d (%s); want 404", tc.name, tc.oid, rec.Code, rec.Body.String())
		}
	}

	// Explicit path override selects custom/ instead of bin/.
	rec, resp, _ = callExport(provisionSecret, git.ExportScriptsHTTPRequest{
		Repository:  "platform/bin-repo",
		Ref:         "refs/heads/main",
		Path:        "custom",
		ResolveOnly: true,
		Actor:       eng,
	})
	if rec.Code != http.StatusOK || resp.ResolvedPath != "custom" || len(resp.Files) != 1 || resp.Files[0].Path != "tool" {
		t.Fatalf("explicit path custom = (%d, %+v)", rec.Code, resp)
	}

	// Discovery: scripts/, .kodema/bin/, root executables.
	for _, tc := range []struct {
		repo     string
		wantSHA  string
		wantPath string
		wantFile string
	}{
		{"platform/scripts-repo", scriptsSHA, "scripts", "lint"},
		{"platform/kodema-bin-repo", kodemaBinSHA, ".kodema/bin", "check"},
		{"platform/root-exec-repo", rootExecSHA, "", "run-me"},
	} {
		rec, resp, _ := callExport(provisionSecret, git.ExportScriptsHTTPRequest{
			Repository:  tc.repo,
			ResolveOnly: true,
			Actor:       eng,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("%s status = %d (%s); want 200", tc.repo, rec.Code, rec.Body.String())
		}
		if resp.Commit != tc.wantSHA || resp.ResolvedPath != tc.wantPath || len(resp.Files) != 1 || resp.Files[0].Path != tc.wantFile {
			t.Fatalf("%s = %+v; want sha=%s path=%q file=%q", tc.repo, resp, tc.wantSHA, tc.wantPath, tc.wantFile)
		}
	}

	// Reject symlinks, gitlinks, .git segments, kodema filename, >64 files, >512 KiB.
	for _, branch := range []string{"symlink", "gitlink", "dotgit", "kodema-name", "too-many", "too-big"} {
		rec, _, apiErr := callExport(provisionSecret, git.ExportScriptsHTTPRequest{
			Repository:  "platform/bad-repo",
			Ref:         "refs/heads/" + branch,
			ResolveOnly: true,
			Actor:       eng,
		})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad branch %q status = %d (err=%+v); want 400 invalid_input", branch, rec.Code, apiErr)
		}
	}
}
