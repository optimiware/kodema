package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
)

type projectBindings struct{ repo api.GitRepository }

func (p projectBindings) Invoke(_ context.Context, i api.Invocation) (api.Result, error) {
	var q api.ResourceBindingListRequest
	if i.Operation != "resource.binding.list" || json.Unmarshal(i.Request.Input, &q) != nil || q.ProjectID != p.repo.ProjectID {
		return api.Result{}, fmt.Errorf("unexpected binding request")
	}
	body, err := json.Marshal(api.ResourceBindingListResult{Bindings: []api.ResourceBindingView{{
		BindingID: p.repo.BindingID, EnforcingService: p.repo.ServiceID, ResourceID: p.repo.ResourceID,
		Version: p.repo.RepositoryBindingVersion, Metadata: map[string]string{"repository": p.repo.Repository},
		TrustedOrigins: []string{}, Operations: []string{"git.read", "git.ref.update"}, ReportableEvents: []string{"git.ref.updated"},
	}}})
	return api.Result{Operation: i.Operation, Body: body}, err
}

func TestCodingGitLiveRetentionAndColdFetch(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) { testCodingGit(t, format) })
	}
}

func testCodingGit(t *testing.T, format string) {
	layout := newProvisionLayout(t)
	mustProvisionTenant(t, layout.config())
	repo := api.GitRepository{TenantID: string(provisionTenantID), ProjectID: "shop", BindingID: "binding",
		RepositoryBindingVersion: 3, ServiceID: "git", Repository: "shop/cart", ResourceID: "git-cart"}
	workerCred := filepath.Join(layout.root, "worker")
	if err := os.WriteFile(workerCred, []byte("kodsvc.git.test"), 0600); err != nil {
		t.Fatal(err)
	}
	// Feed a real committed admin policy and real native object store. Only
	// the public Control replies use fixtures.
	admin := t.TempDir()
	mustHTTPGit(t, admin, "", "clone", "--quiet", layout.repositoryPath(), ".")
	updatePolicy := func(read string) {
		t.Helper()
		conf := adminInitialPolicy + "\nrepo shop/cart\n    option resource = git-cart\n    R = " + read + "\n    RW+ refs/heads/work/ = @execution\n"
		if err := os.WriteFile(filepath.Join(admin, "conf", "git.conf"), []byte(conf), 0600); err != nil {
			t.Fatal(err)
		}
		mustHTTPGit(t, admin, "", "-c", "user.name=Admin", "-c", "user.email=a@example.test", "commit", "-am", "policy")
		mustHTTPGit(t, layout.repositoryPath(), "", "fetch", admin, "HEAD:refs/heads/main")
	}
	updatePolicy("@execution @engineer @service")
	registry, err := actors.NewRegistry(actors.Config{TenantID: provisionTenantID})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	verify := newHTTPShellVerifier()
	actor, err := git.NewReadVerifier(verify, func(string) (string, error) { return repo.ResourceID, nil })
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{TenantID: provisionTenantID, StorageRoot: layout.storageRoot, JournalDirectory: layout.journalDirectory,
		Verify: verify, Actors: actor, HookActors: registry, ActorHandles: registry, CredentialFile: workerCred,
		ProvisionToken: func() (string, error) { return "provision", nil }, Transport: projectBindings{repo}}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	post := func(path string, q any, want int) []byte {
		t.Helper()
		body, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		r.Header.Set("Authorization", "Bearer provision")
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("POST %s: got %d, want %d: %s", path, w.Code, want, w.Body.String())
		}
		return w.Body.Bytes()
	}
	var n int
	nonce := func() string { n++; return fmt.Sprintf("%032x", n) }
	q := api.GitObservationRequest{GitRepository: repo, Actor: api.Actor{Kind: "human", ID: "alice"}, Roles: []string{"engineer"},
		Ref: "refs/heads/work/t1", TargetRef: "refs/heads/main", GuardID: nonce()}
	observe := func() api.GitObservationResult {
		t.Helper()
		q.GuardID = nonce()
		raw := post(git.RefHeadHTTPPath, q, 200)
		r, err := api.DecodeGitObservationResult(raw, q)
		if err != nil {
			t.Fatalf("invalid observation: %s (%v)", raw, err)
		}
		return r
	}
	finish := func() {
		t.Helper()
		post(git.KeepRefsHTTPPath, api.GitKeepRequest{GitRepository: repo, Operation: api.GitFinishObservation, GuardID: q.GuardID}, 200)
	}
	begin := func() api.GitKeepRequest {
		t.Helper()
		scan := api.GitKeepRequest{GitRepository: repo, Operation: api.GitBeginScan, GuardID: nonce()}
		post(git.KeepRefsHTTPPath, scan, 200)
		scan.Operation = api.GitApplyScan
		return scan
	}
	post(git.RefHeadHTTPPath, q, 404) // not yet provisioned
	bare := filepath.Join(layout.tenantDirectory(), repo.Repository)
	mustHTTPGit(t, layout.root, "", "init", "--bare", "-b", "main", "--object-format="+format, bare)
	local := func(args ...string) string {
		t.Helper()
		return mustHTTPGit(t, bare, "", append([]string{"-c", "user.name=Alice", "-c", "user.email=a@example.test"}, args...)...)
	}
	local("config", "receive.advertiseAtomic", "true")
	local("config", "http.receivepack", "true")
	post(git.RefHeadHTTPPath, q, 404) // target missing, not an absent work tip
	tree := local("mktree")
	b0 := local("commit-tree", tree, "-m", "B0")
	b1 := local("commit-tree", tree, "-p", b0, "-m", "B1")
	c1 := local("commit-tree", tree, "-p", b0, "-m", "C1")
	divergent := local("commit-tree", tree, "-m", "unrelated")
	local("update-ref", q.TargetRef, b0)
	old := begin()
	if r := observe(); r.Found || r.TargetCommit != b0 {
		t.Fatalf("first bind: %+v", r)
	}
	post(git.KeepRefsHTTPPath, api.GitKeepRequest{GitRepository: repo, Operation: api.GitBeginScan, GuardID: nonce()}, 503)
	finish()
	old.Commits = &[]string{}
	post(git.KeepRefsHTTPPath, old, 409) // scan predates a completed callback
	local("update-ref", q.TargetRef, b1)
	local("update-ref", q.Ref, c1)
	q.BaseCommit, q.CheckoutCommit, q.RequireDescendant = b0, b0, true
	if r := observe(); r.Commit != c1 || r.TargetCommit != b1 || !r.Descendant {
		t.Fatalf("descendant: %+v", r)
	}
	finish()
	q.CheckoutCommit = c1
	post(git.RefHeadHTTPPath, q, 409) // equality is not strict descent
	local("update-ref", q.Ref, divergent)
	post(git.RefHeadHTTPPath, q, 409)
	q.RequireDescendant, q.CheckoutCommit = false, c1
	if r := observe(); r.Commit != divergent || r.CheckoutCommit != c1 {
		t.Fatal("divergent branch redirected checkout")
	}
	finish()
	local("update-ref", "-d", q.Ref)
	if r := observe(); r.Found || r.CheckoutCommit != c1 {
		t.Fatal("deleted work ref replaced a published pin")
	}
	finish()
	q.CheckoutCommit = tree
	post(git.RefHeadHTTPPath, q, 503)
	q.CheckoutCommit = c1
	q.Actor, q.Roles = api.Actor{Kind: "service", ID: "agent-a"}, []string{}
	observe()
	finish()
	q.Actor, q.Roles = api.Actor{Kind: "human", ID: "alice"}, []string{"engineer"}
	local("symbolic-ref", q.Ref, q.TargetRef)
	post(git.RefHeadHTTPPath, q, 503)
	local("symbolic-ref", "--delete", q.Ref)
	for _, change := range []func(*api.GitObservationRequest){
		func(r *api.GitObservationRequest) { r.ServiceID = "foreign" },
		func(r *api.GitObservationRequest) { r.BindingID = "foreign" },
		func(r *api.GitObservationRequest) { r.RepositoryBindingVersion++ },
		func(r *api.GitObservationRequest) { r.ResourceID = "other" },
		func(r *api.GitObservationRequest) { r.TenantID = "other" },
		func(r *api.GitObservationRequest) { r.Repository = "shop/other" },
		func(r *api.GitObservationRequest) { r.Roles = []string{"viewer"} },
	} {
		bad := q
		change(&bad)
		post(git.RefHeadHTTPPath, bad, 403)
	}
	updatePolicy("@execution")
	post(git.RefHeadHTTPPath, q, 403) // same actor, freshly revoked policy
	updatePolicy("@execution @engineer")
	// Fence before receive authorization. The marker survives a worker
	// restart, cannot be released by another project, and never expires.
	q.FenceReceives = true
	end := s.beginReceivePack(repo.Repository)
	post(git.RefHeadHTTPPath, q, 503)
	end()
	observe()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	foreign := repo
	foreign.ProjectID = "other"
	post(git.KeepRefsHTTPPath, api.GitKeepRequest{GitRepository: foreign, Operation: api.GitFinishObservation, GuardID: q.GuardID}, 200)
	if s.beginReceivePack(repo.Repository) != nil {
		t.Fatal("restart lost pending decision")
	}
	receive := httptest.NewRequest(http.MethodGet, "/shop/cart/info/refs?service=git-receive-pack", nil)
	receive.SetBasicAuth("kodema", "exec-1-token")
	blocked := httptest.NewRecorder()
	s.Handler().ServeHTTP(blocked, receive)
	if blocked.Code != http.StatusServiceUnavailable || len(verify.records) != 0 {
		t.Fatal("a receive entered authorization under the pending fence")
	}
	finish()
	if release := s.beginReceivePack(repo.Repository); release == nil {
		t.Fatal("receive still fenced")
	} else {
		release()
	}
	scan := begin()
	post(git.KeepRefsHTTPPath, scan, 400) // omitted commits must never mean release all
	scan.Commits = &[]string{b0, c1}
	post(git.KeepRefsHTTPPath, scan, 200)
	local("reflog", "expire", "--expire=now", "--all")
	local("gc", "--prune=now")
	httpServer := httptest.NewServer(s.Handler())
	defer httpServer.Close()
	url := httpServer.URL + "/" + repo.Repository
	cold := t.TempDir()
	mustHTTPGit(t, cold, "", "init", "--object-format="+format)
	refs := mustHTTPGit(t, cold, "exec-1-token", "ls-remote", url)
	if strings.Contains(refs, "refs/kodema") || strings.Contains(refs, c1) {
		t.Fatalf("leaked hidden refs: %s", refs)
	}
	for _, token := range []string{"foreign", "admin-token", "provision"} {
		if _, err := runHTTPGit(t, cold, token, "fetch", url, c1); err == nil {
			t.Fatalf("unauthorized fetch by %s", token)
		}
	}
	mustHTTPGit(t, cold, "exec-1-token", "fetch", "--no-tags", url, c1)
	if got := mustHTTPGit(t, cold, "", "rev-parse", "FETCH_HEAD"); got != c1 {
		t.Fatalf("restored %s, want %s", got, c1)
	}
	scan = begin()
	scan.Commits = &[]string{}
	post(git.KeepRefsHTTPPath, scan, 200)
	local("gc", "--prune=now")
	if _, err := runHTTPGit(t, bare, "", "cat-file", "-e", c1); err == nil {
		t.Fatal("unreferenced object still retained")
	}
	post(git.RefHeadHTTPPath, q, 503)
	entry := recoveryEntry("pending")
	entry.Repository, entry.Ref, entry.State = q.Repository, q.Ref, git.JournalUncertain
	seedJournalEntry(t, layout.journalDirectory, entry)
	q.CheckoutCommit = b0
	post(git.RefHeadHTTPPath, q, 503)
}
