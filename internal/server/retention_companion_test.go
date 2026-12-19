package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/drivers/retention"
)

// Only the public Control replies and SQL inventory are fixtures. Exercise
// the actual loop, provision-token route, serving worker and bare Git storage.
type legacyCompanionFixture struct {
	repo        api.GitRepository
	unmapped    []string
	noBindings  bool
	required    bool
	wrongWorker atomic.Bool
}

func (f *legacyCompanionFixture) Invoke(_ context.Context, call api.Invocation) (api.Result, error) {
	var value any
	switch call.Operation {
	case "principal.whoami":
		worker := f.repo.ServiceID
		if f.wrongWorker.Load() {
			worker = "other"
		}
		value = api.PrincipalWhoamiResult{TenantID: f.repo.TenantID, PrincipalID: worker, Kind: "service", Roles: []string{}}
	case "resource.binding.list":
		value = api.ResourceBindingListResult{Bindings: []api.ResourceBindingView{{
			BindingID: f.repo.BindingID, ResourceID: f.repo.ResourceID, EnforcingService: f.repo.ServiceID,
			Version: f.repo.RepositoryBindingVersion, Metadata: map[string]string{"repository": f.repo.Repository},
			TrustedOrigins: []string{}, Operations: []string{"git.read"}, ReportableEvents: []string{},
		}}}
	default:
		return api.Result{}, fmt.Errorf("unexpected public call %q", call.Operation)
	}
	body, err := json.Marshal(value)
	return api.Result{Operation: call.Operation, Body: body}, err
}

func (f *legacyCompanionFixture) GitRepositories(context.Context, installation.RetentionScope) ([]api.GitRepository, error) {
	if f.noBindings {
		return nil, nil
	}
	return []api.GitRepository{f.repo}, nil
}

func (f *legacyCompanionFixture) RetainedGit(_ context.Context, scope installation.RetentionScope, repos []api.GitRepository, _ time.Time) (*retention.GitProject, error) {
	result := &retention.GitProject{Scope: scope, Repositories: map[api.GitRepository]retention.GitPins{}, Unmapped: f.unmapped, UnmappedApproval: f.required}
	for _, r := range repos {
		result.Repositories[r] = retention.GitPins{Required: []string{}, Attempts: []string{f.unmapped[0]}}
	}
	return result, nil
}

func TestHTTPCompanionProtectsUnmappedObjectsAdditively(t *testing.T) {
	ctx := t.Context()
	root, journal := t.TempDir(), t.TempDir()
	f := &legacyCompanionFixture{repo: api.GitRepository{
		TenantID: "north", ProjectID: "shop", ServiceID: "git", BindingID: "binding", RepositoryBindingVersion: 2,
		ResourceID: "git-cart", Repository: "shop/cart",
	}}
	if _, err := gitapp.ProvisionTenant(ctx, gitapp.ProvisionConfig{TenantID: "north", StorageRoot: root, JournalDirectory: journal}); err != nil {
		t.Fatal(err)
	}
	provision := func(name, resource string) string {
		t.Helper()
		res, err := gitapp.ProvisionRepository(ctx, gitapp.RepositoryProvisionConfig{TenantID: "north", StorageRoot: root, Repository: name, ResourceID: resource})
		if err != nil {
			t.Fatal(err)
		}
		return res.RepositoryPath
	}
	current := provision(f.repo.Repository, f.repo.ResourceID)
	const legacyPath = ".provision-admin-archive/.archive"
	pathless := provision(legacyPath, "git-old")
	run := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "git", append([]string{"-c", "user.name=Fixture", "-c", "user.email=fixture@example.test"}, args...)...)
		cmd.Dir = dir
		cmd.Env = gitapp.MinimalEnvironment()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	makePin := func(dir, label string) string {
		return run(dir, "commit-tree", run(dir, "rev-parse", "HEAD^{tree}"), "-m", label)
	}
	a, b := makePin(current, "edited binding"), makePin(pathless, "no current metadata")
	foreign := filepath.Join(root, "south", "shop", "cart")
	run(root, "clone", "--bare", "--local", current, foreign)
	if run(foreign, "cat-file", "-t", a) != "commit" {
		t.Fatal("foreign object missing from fixture")
	}
	prior := makePin(current, "already protected")
	run(current, "update-ref", git.KeepRefPrefix+prior, prior)
	f.unmapped = []string{a, b, a, strings.Repeat("f", 40)}
	tokenFile, credFile := filepath.Join(t.TempDir(), "provision"), filepath.Join(t.TempDir(), "worker")
	for path, token := range map[string]string{tokenFile: "provision-token", credFile: "kodsvc.git.test"} {
		if err := os.WriteFile(path, []byte(token), 0600); err != nil {
			t.Fatal(err)
		}
	}
	registry, err := actors.NewRegistry(actors.Config{TenantID: "north"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	verify, err := gitapp.NewVerificationClient(f)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := git.NewReadVerifier(verify, func(string) (string, error) { return "", fmt.Errorf("unexpected smart read") })
	if err != nil {
		t.Fatal(err)
	}
	worker, err := gitapp.New(gitapp.Config{TenantID: "north", StorageRoot: root, JournalDirectory: journal, CredentialFile: credFile,
		ProvisionTokenFile: tokenFile, Transport: f, Actors: actor, ActorHandles: registry, HookActors: registry})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = worker.Close() }()
	var scoped, legacy atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		q, err := api.DecodeGitKeepRequest(raw)
		if err != nil || r.URL.Path != git.KeepRefsHTTPPath || r.Header.Get("Authorization") != "Bearer provision-token" || q.TenantID != "north" || q.ServiceID != "git" {
			t.Error("unexpected companion request")
			w.WriteHeader(400)
			return
		}
		switch q.Operation {
		case api.GitApplyScan:
			scoped.Add(1)
			if !q.AddOnly || len(q.Attempts) != 3 || !slices.Contains(q.Attempts, a) || !slices.Contains(q.Attempts, b) {
				t.Error("missing bounded additive union")
			}
		case api.GitProtectLegacy:
			legacy.Add(1)
			if !q.AddOnly || q.Repository != "" || q.Commits != nil {
				t.Error("pathless pass selected a repository or allowed pruning")
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		reply := httptest.NewRecorder()
		worker.Handler().ServeHTTP(reply, r)
		if bytes.Contains(reply.Body.Bytes(), []byte(a)) || bytes.Contains(reply.Body.Bytes(), []byte(b)) || strings.Contains(reply.Body.String(), legacyPath) {
			t.Error("worker disclosed object or repository discovery")
		}
		w.WriteHeader(reply.Code)
		_, _ = w.Write(reply.Body.Bytes())
	}))
	defer httpServer.Close()
	p, err := newHTTPRepositoryProvisioner(Config{GitCompanion: &GitCompanionConfig{AdminURL: httpServer.URL, TokenFile: tokenFile, Tenants: []string{"north"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Close(ctx) }()
	loop := retentionLoop{commits: f, keepRefs: p}
	scopes := []installation.RetentionScope{{TenantID: "north", ProjectID: "shop"}}
	if err := loop.reconcileKeepRefs(ctx, scopes, time.Now()); err != nil {
		t.Fatal(err)
	}
	if scoped.Load() != 1 || legacy.Load() != 1 {
		t.Fatal("missing scoped or pathless protection")
	}
	if run(current, "rev-parse", git.KeepRefPrefix+a) != a || run(pathless, "rev-parse", git.KeepRefPrefix+b) != b ||
		run(current, "rev-parse", git.KeepRefPrefix+prior) != prior || run(foreign, "for-each-ref", git.KeepRefPrefix) != "" {
		t.Fatal("lost protection, pruned old keep or crossed tenant")
	}
	// No binding remains; a missing keep must still be recreated without
	// guessing the path. A foreign or revoked worker cannot do this.
	run(pathless, "update-ref", "-d", git.KeepRefPrefix+b, b)
	f.noBindings = true
	f.wrongWorker.Store(true)
	if err := loop.reconcileKeepRefs(ctx, scopes, time.Now()); err == nil || run(pathless, "for-each-ref", git.KeepRefPrefix) != "" {
		t.Fatal("wrong worker authorized")
	}
	f.wrongWorker.Store(false)
	if err := loop.reconcileKeepRefs(ctx, scopes, time.Now()); err != nil {
		t.Fatal(err)
	}
	if scoped.Load() != 1 || legacy.Load() != 3 || run(pathless, "rev-parse", git.KeepRefPrefix+b) != b {
		t.Fatal("pathless evidence was lost")
	}
	if err := p.ProtectLegacy(ctx, "south", []string{a}); err == nil || legacy.Load() != 3 {
		t.Fatal("foreign tenant reached worker")
	}
	if err := p.ProtectLegacy(ctx, "north", make([]string, api.MaxGitKeepRefs+1)); err == nil || legacy.Load() != 3 {
		t.Fatal("oversized pass reached worker")
	}
	// A required orphan still raises a reconciliation warning after the
	// best-effort addition. No deletion or evidence loss is allowed.
	run(pathless, "update-ref", "-d", git.KeepRefPrefix+b, b)
	f.required = true
	if err := loop.reconcileKeepRefs(ctx, scopes, time.Now()); err == nil || legacy.Load() != 4 || run(pathless, "rev-parse", git.KeepRefPrefix+b) != b {
		t.Fatal("unresolved approval failed to protect existing bytes or report uncertainty")
	}
}
