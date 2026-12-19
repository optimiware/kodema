package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/apps/git/app/native"
	"github.com/optimiware/kodema/internal/fault"
)

type projectBindings struct{ repo api.GitRepository }

type policyReadRace struct {
	git.CommandExecutor
	afterRead func()
}

func (e *policyReadRace) Run(ctx context.Context, c git.Command) (git.CommandResult, error) {
	result, err := e.CommandExecutor.Run(ctx, c)
	if f := e.afterRead; f != nil && strings.HasSuffix(strings.Join(c.Args, " "), ":"+native.CommittedPolicyFile) {
		e.afterRead = nil
		f()
	}
	return result, err
}

type probeExecutor struct {
	git.CommandExecutor
	calls    int
	truncate bool
}

func (e *probeExecutor) Run(ctx context.Context, c git.Command) (git.CommandResult, error) {
	e.calls++
	res, err := e.CommandExecutor.Run(ctx, c)
	if e.truncate && strings.Contains(strings.Join(c.Args, " "), "cat-file") && len(res.Stdout) != 0 {
		res.Stdout = res.Stdout[:len(res.Stdout)-1]
	}
	return res, err
}

func TestLegacyProtectionBatchesObjectDiscovery(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			root := t.TempDir()
			storage, err := git.NewLocalStorage(root)
			if err != nil {
				t.Fatal(err)
			}
			executor, err := NewExecutor(ExecutorConfig{})
			if err != nil {
				t.Fatal(err)
			}
			native := &probeExecutor{CommandExecutor: executor}
			keeper, err := git.NewKeepRefStore(storage, native)
			if err != nil {
				t.Fatal(err)
			}
			bare := filepath.Join(root, "north", "archive")
			mustHTTPGit(t, root, "", "init", "--bare", "--object-format="+format, bare)
			local := func(args ...string) string {
				t.Helper()
				return mustHTTPGit(t, bare, "", append([]string{"-c", "user.name=Fixture", "-c", "user.email=a@example.test"}, args...)...)
			}
			tree := local("mktree")
			first := local("commit-tree", tree, "-m", "first")
			last := local("commit-tree", tree, "-m", "last")
			objects := make([]string, git.MaxKeepRefs)
			for i := range objects {
				objects[i] = fmt.Sprintf("%0*x", len(first), i+1)
			}
			objects[0], objects[len(objects)-1] = first, last
			if err := keeper.ProtectEvidence(t.Context(), "north", "archive", []string{}, objects); err != nil {
				t.Fatal(err)
			}
			if native.calls > 4 || local("rev-parse", git.KeepRefPrefix+first) != first || local("rev-parse", git.KeepRefPrefix+last) != last {
				t.Fatalf("incomplete or unbounded sweep: %d commands", native.calls)
			}
			// Never interpret a truncated response as permission to prune.
			native.truncate = true
			if err := keeper.KeepEvidence(t.Context(), "north", "archive", []string{}, objects[1:3]); err == nil ||
				local("rev-parse", git.KeepRefPrefix+last) != last {
				t.Fatal("uncertain object discovery allowed a destructive sweep")
			}
		})
	}
}

// Let the worker lose contact after starting a real compare-and-delete.
// stdin is held until a second worker attempts to reacquire the same pin.
type orphanDelete struct {
	git.CommandExecutor
	bare, oid string
	child     *exec.Cmd
	input     io.WriteCloser
}

func (d *orphanDelete) Run(ctx context.Context, c git.Command) (git.CommandResult, error) {
	n := len(c.Args)
	if n < 3 || c.Args[n-3] != "-d" || c.Args[n-1] != d.oid {
		return d.CommandExecutor.Run(ctx, c)
	}
	d.child = exec.CommandContext(ctx, "git", "--git-dir", d.bare, "update-ref", "--no-deref", "--stdin")
	d.child.Env = MinimalEnvironment()
	var err error
	d.input, err = d.child.StdinPipe()
	if err != nil {
		return git.CommandResult{}, err
	}
	if err := d.child.Start(); err != nil {
		return git.CommandResult{}, err
	}
	return git.CommandResult{}, io.ErrUnexpectedEOF
}

type blockedKeepExecutor struct {
	git.CommandExecutor
	entered, resume chan struct{}
}

func (e blockedKeepExecutor) Run(ctx context.Context, c git.Command) (git.CommandResult, error) {
	select {
	case e.entered <- struct{}{}:
	case <-e.resume:
	case <-ctx.Done():
		return git.CommandResult{}, ctx.Err()
	}
	select {
	case <-e.resume:
	case <-ctx.Done():
		return git.CommandResult{}, ctx.Err()
	}
	return e.CommandExecutor.Run(ctx, c)
}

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
	executor, err := NewExecutor(ExecutorConfig{Env: provisionGitEnvironment(nil)})
	if err != nil {
		t.Fatal(err)
	}
	race := &policyReadRace{CommandExecutor: executor}
	cfg := Config{TenantID: provisionTenantID, StorageRoot: layout.storageRoot, JournalDirectory: layout.journalDirectory, Executor: race,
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
	encoded, _ := json.Marshal(q)
	for _, empty := range []string{"base_commit", "checkout_commit"} {
		bad := json.RawMessage(strings.TrimSuffix(string(encoded), "}") + `,"` + empty + `":""}`)
		post(git.RefHeadHTTPPath, bad, 400)
	}
	q.FenceReceives = true
	for _, collision := range []string{"refs/heads/work", q.Ref + "/nested"} {
		local("update-ref", collision, b0)
		post(git.RefHeadHTTPPath, q, 409)
		local("pack-refs", "--all")
		post(git.RefHeadHTTPPath, q, 409)
		local("update-ref", "-d", collision)
	}
	local("symbolic-ref", q.Ref+"/dangling", "refs/heads/missing")
	post(git.RefHeadHTTPPath, q, 503)
	if local("symbolic-ref", q.Ref+"/dangling") != "refs/heads/missing" {
		t.Fatal("probe changed symbolic child")
	}
	local("symbolic-ref", "--delete", q.Ref+"/dangling")
	observe()
	finish()
	if _, err := runHTTPGit(t, bare, "", "show-ref", "--verify", q.Ref); err == nil {
		t.Fatal("prepare published an unborn branch")
	}
	q.FenceReceives = false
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
	q.FenceReceives = true
	q.BaseCommit, q.CheckoutCommit, q.RequireDescendant = b0, b0, true
	if r := observe(); r.Commit != c1 || r.TargetCommit != b1 || !r.Descendant {
		t.Fatalf("descendant: %+v", r)
	}
	finish()
	q.FenceReceives = false
	q.CheckoutCommit = c1
	post(git.RefHeadHTTPPath, q, 409) // equality is not strict descent
	local("update-ref", q.Ref, divergent)
	post(git.RefHeadHTTPPath, q, 409)
	q.RequireDescendant, q.CheckoutCommit = false, c1
	if r := observe(); r.Commit != divergent || r.CheckoutCommit != c1 {
		t.Fatal("divergent branch redirected checkout")
	}
	finish()
	ordinary := q
	q.Repair, q.FenceReceives, q.TargetRef = true, true, ""
	q.RecoveryRef = "refs/heads/work/recovery." + strings.Repeat("f", 32)
	post(git.RefHeadHTTPPath, q, 403) // read alone cannot repair
	updatePolicy("@execution @engineer @service\n    RW refs/heads/work/t1 = @engineer")
	post(git.RefHeadHTTPPath, q, 403) // the fresh ref needs its own grant
	updatePolicy("@execution @engineer @service\n    RW refs/heads/work/ = @engineer")
	// The first read returns an allow, but a revoking admin receive commits
	// before fence acquisition. The mandatory second policy read must deny.
	race.afterRead = func() {
		end := s.beginReceivePack(native.AdminRepository)
		if end == nil {
			t.Fatal("admin receive refused before repair")
		}
		updatePolicy("@execution @engineer @service")
		end(true)
	}
	post(git.RefHeadHTTPPath, q, 403)
	if race.afterRead != nil || native.PolicyFenced(layout.tenantDirectory()) {
		t.Fatal("revocation race did not run or leaked policy fence")
	}
	updatePolicy("@execution @engineer @service\n    RW refs/heads/work/ = @engineer")
	endPolicy := s.beginReceivePack(native.AdminRepository)
	if endPolicy == nil {
		t.Fatal("policy gate remained blocked")
	}
	post(git.RefHeadHTTPPath, q, 503)
	endPolicy(true)
	for _, bad := range []string{q.Ref, "refs/heads/work/t2", q.RecoveryRef + "f", "refs/heads/work/recovery." + strings.Repeat("A", 32)} {
		wrong := q
		wrong.RecoveryRef = bad
		post(git.RefHeadHTTPPath, wrong, 400)
	}
	for _, collision := range []string{q.RecoveryRef, q.RecoveryRef + "/nested"} {
		local("update-ref", collision, c1)
		post(git.RefHeadHTTPPath, q, 409)
		local("update-ref", "-d", collision)
	}
	if r := observe(); r.Commit != divergent || !r.Repair || r.RecoveryRef != q.RecoveryRef || s.beginReceivePack(repo.Repository) != nil {
		t.Fatal("repair did not fence both refs")
	}
	// A successful observation is not a completed SQL decision. Neither
	// admin pushes nor local policy edits may slip through, even on restart.
	checkFenced := func() {
		t.Helper()
		if s.beginReceivePack(native.AdminRepository) != nil {
			t.Fatal("admin receive bypassed repair")
		}
		_, err := s.grantRepositoryHTTP(t.Context(), git.GrantHTTPRequest{Repository: repo.Repository, ResourceID: repo.ResourceID, Principal: "@viewer", Permission: "R"})
		if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
			t.Fatalf("policy grant not fenced: %v", err)
		}
		_, err = s.protectRepositoryHTTP(t.Context(), git.ProtectHTTPRequest{Repository: repo.Repository, ResourceID: repo.ResourceID, Reviewer: "reviewer", Branch: "main"})
		if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
			t.Fatalf("policy protection not fenced: %v", err)
		}
		_, err = ProvisionRepository(t.Context(), RepositoryProvisionConfig{TenantID: provisionTenantID, StorageRoot: layout.storageRoot, Repository: "shop/new", ResourceID: "git-new"})
		if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
			t.Fatalf("local provision not fenced: %v", err)
		}
	}
	checkFenced()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	checkFenced()
	finish()
	if native.PolicyFenced(layout.tenantDirectory()) {
		t.Fatal("finish left policy fenced")
	}
	local("update-ref", q.RecoveryRef, c1)
	q.FenceReceives, q.AuthorizeOnly, q.BaseCommit, q.CheckoutCommit = false, true, "", ""
	// A symbolic work ref would fail observation. Authorization still
	// succeeds and never installs a guard or keeps its unrelated target.
	local("symbolic-ref", q.Ref, ordinary.TargetRef)
	keeps := local("for-each-ref", "--format=%(refname)", git.KeepRefPrefix)
	var access api.GitRepairAccessResult
	if err := json.Unmarshal(post(git.RefHeadHTTPPath, q, 200), &access); err != nil || !access.Authorized {
		t.Fatalf("policy-only replay: %v", err)
	}
	if busy, err := s.hasGuard(repo.Repository, false); busy || err != nil || native.PolicyFenced(layout.tenantDirectory()) {
		t.Fatal("replay installed a guard")
	}
	if local("for-each-ref", "--format=%(refname)", git.KeepRefPrefix) != keeps {
		t.Fatal("replay changed retained objects")
	}
	local("symbolic-ref", "--delete", q.Ref)
	local("update-ref", q.Ref, divergent)
	local("update-ref", "-d", q.RecoveryRef)
	updatePolicy("@execution @engineer @service")
	post(git.RefHeadHTTPPath, q, 403) // revoked write blocks replay
	q = ordinary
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
	stale := begin()
	preserved := begin()
	stale.Commits = &[]string{}
	post(git.KeepRefsHTTPPath, stale, 409)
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
	for _, credential := range []string{"invalid", "admin-token"} {
		r := httptest.NewRequest(http.MethodPost, "/shop/cart/git-receive-pack", strings.NewReader("bad"))
		r.Header.Set("Content-Type", "application/x-git-receive-pack-request")
		r.SetBasicAuth("kodema", credential)
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != 401 && w.Code != 403 && w.Code != 404 {
			t.Fatalf("unauthorized receive: %d", w.Code)
		}
	}
	// Neither a denied observation, an unauthorized POST nor stale ticket
	// A may consume ticket B. Static mappings must also obey the apply lock.
	preserved.Commits = &[]string{b0, c1}
	preserved.Attempts = []string{strings.Repeat("f", len(c1))}
	original := s.executor
	blockedApply := blockedKeepExecutor{original, make(chan struct{}), make(chan struct{})}
	s.executor = blockedApply
	applied := make(chan error, 1)
	go func() { applied <- s.KeepGit(t.Context(), preserved) }()
	select {
	case <-blockedApply.entered:
	case err := <-applied:
		t.Fatalf("sweep lost newer ticket: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("apply did not reach Git")
	}
	if s.beginReceivePack(repo.Repository) != nil {
		t.Error("receive entered during apply")
	}
	close(blockedApply.resume)
	if err := <-applied; err != nil {
		t.Fatal(err)
	}
	s.executor = original
	// Fence before native effect authorization. The marker survives a worker
	// restart, cannot be released by another project, and never expires.
	q.FenceReceives = true
	end := s.beginReceivePack(repo.Repository)
	post(git.RefHeadHTTPPath, q, 503)
	end(true)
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
	before := len(verify.records)
	receive := httptest.NewRequest(http.MethodPost, "/shop/cart/git-receive-pack", strings.NewReader("pack"))
	receive.Header.Set("Content-Type", "application/x-git-receive-pack-request")
	receive.SetBasicAuth("kodema", "exec-1-token")
	blocked := httptest.NewRecorder()
	s.Handler().ServeHTTP(blocked, receive)
	if blocked.Code != http.StatusServiceUnavailable || len(verify.records) != before+1 {
		t.Fatalf("receive should authenticate but not enter native Git: %d", blocked.Code)
	}
	finish()
	if release := s.beginReceivePack(repo.Repository); release == nil {
		t.Fatal("receive still fenced")
	} else {
		release(true)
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
	httpServer.Close()
	crashed := &orphanDelete{CommandExecutor: s.executor, bare: bare, oid: c1}
	s.executor = crashed
	scan = begin()
	scan.Commits = &[]string{b0}
	if err := s.KeepGit(t.Context(), scan); !errors.Is(err, git.ErrUncertain) || crashed.child == nil {
		t.Fatalf("lost delete: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	q.FenceReceives = false
	post(git.RefHeadHTTPPath, q, 503)
	q.FenceReceives = true
	post(git.RefHeadHTTPPath, q, 503)
	post(git.KeepRefsHTTPPath, api.GitKeepRequest{GitRepository: repo, Operation: api.GitBeginScan, GuardID: nonce()}, 503)
	post(git.KeepRefsHTTPPath, scan, 503)
	if s.beginReceivePack(q.Repository) != nil {
		t.Fatal("receive entered during orphaned delete")
	}
	if _, err := fmt.Fprintf(crashed.input, "delete %s%s %s\n", git.KeepRefPrefix, c1, c1); err != nil {
		t.Fatal(err)
	}
	_ = crashed.input.Close()
	if err := crashed.child.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, err := runHTTPGit(t, bare, "", "show-ref", "--verify", git.KeepRefPrefix+c1); err == nil {
		t.Fatal("late delete did not run")
	}
	if err := os.Remove(filepath.Join(s.guardDir(q.Repository), "prune")); err != nil {
		t.Fatal(err)
	}
	observe()
	finish()
	if local("rev-parse", git.KeepRefPrefix+c1) != c1 {
		t.Fatal("failed to reacquire after confirmed stop")
	}
	scan = begin()
	scan.Commits = &[]string{}
	post(git.KeepRefsHTTPPath, scan, 200)
	local("gc", "--prune=now")
	if _, err := runHTTPGit(t, bare, "", "cat-file", "-e", c1); err == nil {
		t.Fatal("unreferenced object still retained")
	}
	post(git.RefHeadHTTPPath, q, 503)
	// A real native child is alive at restart, paused on stdin before
	// committing the validated write. It can still change the old tip.
	q.CheckoutCommit = b0
	inflight := recoveryEntry("orphaned-child")
	inflight.Repository, inflight.Ref, inflight.State = repo.Repository, q.Ref, git.JournalIntended
	inflight.ExpectedBase, inflight.Candidate = b0, b1
	local("update-ref", q.Ref, b0)
	end = s.beginReceivePack(repo.Repository)
	if end == nil {
		t.Fatal("receive refused")
	}
	seedJournalEntry(t, layout.journalDirectory, inflight)
	child := exec.CommandContext(t.Context(), "git", "--git-dir", bare, "update-ref", "--stdin")
	child.Env = MinimalEnvironment()
	input, err := child.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = input.Close() }()
	end(false)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Verify = &recoveryVerifier{}
	s, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecoverPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state := loadJournalEntry(t, layout.journalDirectory, inflight.SourceEventID).State; state != git.JournalIntended {
		t.Fatalf("old tip became %s before child stopped", state)
	}
	if _, err := s.Service().Recover(t.Context(), inflight.SourceEventID); err == nil {
		t.Fatal("direct recovery refused a live receive")
	}
	post(git.RefHeadHTTPPath, q, 503)
	post(git.KeepRefsHTTPPath, api.GitKeepRequest{GitRepository: repo, Operation: api.GitBeginScan, GuardID: nonce()}, 503)
	if _, err := fmt.Fprintf(input, "update %s %s %s\n", q.Ref, b1, b0); err != nil {
		t.Fatal(err)
	}
	_ = input.Close()
	if err := child.Wait(); err != nil {
		t.Fatal(err)
	}
	if local("rev-parse", q.Ref) != b1 {
		t.Fatal("late child did not apply")
	}
	// Explicit reconciliation only after positive stop evidence.
	markers, err := filepath.Glob(filepath.Join(s.guardDir(q.Repository), "receive-*"))
	if err != nil || len(markers) != 1 {
		t.Fatalf("markers %v %v", markers, err)
	}
	if err := os.Remove(markers[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.RecoverPending(t.Context()); err != nil {
		t.Fatal(err)
	}
	if state := loadJournalEntry(t, layout.journalDirectory, inflight.SourceEventID).State; state != git.JournalReported {
		t.Fatalf("late receive became %s", state)
	}
	t.Run("stopped-managed-receive", func(t *testing.T) {
		// Native CAS succeeds but the worker dies before recording post.
		next := local("commit-tree", tree, "-p", b1, "-m", "unproven")
		intent := recoveryEntry("missing-post")
		intent.Managed, intent.ManagedTenant, intent.State = true, repo.TenantID, git.JournalIntended
		intent.Repository, intent.ResourceID, intent.Ref = repo.Repository, repo.ResourceID, q.Ref
		intent.ExpectedBase, intent.Candidate = b1, next
		seedJournalEntry(t, layout.journalDirectory, intent)
		end := s.beginReceivePack(q.Repository)
		if end == nil {
			t.Fatal("cannot begin receive")
		}
		local("update-ref", q.Ref, next, b1)
		end(false)
		cmd := ReconcileManagedConfig{TenantID: provisionTenantID, StorageRoot: layout.storageRoot, JournalDirectory: layout.journalDirectory,
			Repository: q.Repository, Ref: q.Ref, SourceEventID: intent.SourceEventID, VerificationID: intent.VerificationID, ObservedCommit: next, ConfirmedStopped: true}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := ReconcileManagedReceive(t.Context(), cmd); err == nil {
			t.Fatal("ignored orphaned native child")
		}
		markers, err := filepath.Glob(filepath.Join(s.guardDir(q.Repository), "receive-*"))
		if err != nil || len(markers) != 1 {
			t.Fatal(markers, err)
		}
		// Positive stop evidence, as for the late native child above.
		if err := os.Remove(markers[0]); err != nil {
			t.Fatal(err)
		}
		offlineVerifier := &recoveryVerifier{}
		cfg.Verify = offlineVerifier
		s, err = New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.RecoverPending(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := ReconcileManagedReceive(t.Context(), cmd); err == nil {
			t.Fatal("live worker allowed maintenance")
		}
		post(git.RefHeadHTTPPath, q, 503)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		local("update-ref", q.Ref, b1, next)
		if err := ReconcileManagedReceive(t.Context(), cmd); err == nil {
			t.Fatal("moved tip accepted")
		}
		local("update-ref", q.Ref, next, b1)
		wrong := cmd
		wrong.Repository = "shop/other"
		if err := ReconcileManagedReceive(t.Context(), wrong); err == nil {
			t.Fatal("wrong repository accepted")
		}
		for range 2 {
			if err := ReconcileManagedReceive(t.Context(), cmd); err != nil {
				t.Fatal(err)
			}
		}
		s, err = New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.RecoverPending(t.Context()); err != nil {
			t.Fatal(err)
		}
		closed := loadJournalEntry(t, layout.journalDirectory, intent.SourceEventID)
		if closed.State != git.JournalUnproven || closed.Reportable() || offlineVerifier.calls() != 0 {
			t.Fatalf("unexpected proof: %+v", closed)
		}
		if got := observe(); !q.FenceReceives || got.Commit != next {
			t.Fatalf("repair observation: %+v", got)
		}
		finish()
	})
	entry := recoveryEntry("pending")
	entry.Repository, entry.Ref, entry.State = q.Repository, q.Ref, git.JournalUncertain
	seedJournalEntry(t, layout.journalDirectory, entry)
	q.CheckoutCommit = b0
	post(git.RefHeadHTTPPath, q, 503)
}

type slowReceiveBody struct {
	*io.PipeReader
	entered chan struct{}
}

func (s *slowReceiveBody) Read(p []byte) (int, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	return s.PipeReader.Read(p)
}

func TestAuthorizedReceiveBodyCancellationReleasesGate(t *testing.T) {
	for _, mode := range []string{"cancel", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			cfg := committedPolicyConfig(t, "commit-one", "repo repo\n    RW = @engineer\n")
			cfg.Actors = &fakeActors{identity: git.Identity{Roles: []string{"engineer"}}}
			cfg.Backend = nil
			cfg.Timeout = 500 * time.Millisecond
			s, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			pr, pw := io.Pipe()
			defer func() { _ = pw.Close() }()
			body := &slowReceiveBody{pr, make(chan struct{}, 1)}
			r := httptest.NewRequestWithContext(ctx, http.MethodPost, "/repo/git-receive-pack", body)
			r.Header.Set("Content-Type", "application/x-git-receive-pack-request")
			r.SetBasicAuth("kodema", "credential-1")
			done := make(chan struct{})
			go func() { defer close(done); s.Handler().ServeHTTP(httptest.NewRecorder(), r) }()
			select {
			case <-body.entered:
			case <-done:
				t.Fatal("never read body")
			case <-time.After(3 * time.Second):
				t.Fatal("body not entered")
			}
			if mode == "cancel" {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("stuck body held gate")
			}
			if s.hasActiveReceivePack("repo") {
				t.Fatal("body failure left active or durable marker")
			}
		})
	}
}
