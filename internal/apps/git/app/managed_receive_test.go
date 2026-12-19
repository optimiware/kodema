package app

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/fault"
)

// The service boundary returns its admitted lease independently of the
// proposed old OID. Real receive-pack, quarantine and both hooks run below.
type managedVerifier struct {
	*httpShellVerifier
	lease   api.VerifiedWorkPush
	token   string
	outage  bool
	delayed api.ReportRequest
}

func (v *managedVerifier) WorkRepository(context.Context, string) (api.CodingPin, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	var published string
	if v.lease.WorkRevision > 0 {
		published = v.lease.CheckoutCommit
	}
	return api.CodingPin{Repository: "shop/web", RepositoryResourceID: "res-shop", WorkRef: "refs/heads/work/t1",
		WorkCommit: published,
		CodingRevision: api.CodingRevision{RepositoryBindingVersion: v.lease.RepositoryBindingVersion, WorkRevision: v.lease.WorkRevision,
			WorkRefUnborn: v.lease.OldTip == "", CheckoutCommit: v.lease.CheckoutCommit}}, nil
}

func TestWorkRepositoryReadsParentOrder(t *testing.T) {
	data, err := os.ReadFile("../../../../docs/specs/fixtures/thread-continuity/work-order.json")
	if err != nil {
		t.Fatal(err)
	}
	var order api.ExecutionWorkOrder
	if err := json.Unmarshal(data, &order); err != nil {
		t.Fatal(err)
	}
	view := api.ExecutionInspectResult{ExecutionID: "parent", ThreadID: order.ThreadID, WorkOrder: &order, State: "running", Version: 2,
		Cleanup: api.ExecutionCleanup{State: "none"}, Actions: []api.ExecutionAction{{ActionID: "a", Name: "build", Kind: "container", State: "running",
			Version: 2, PublishesRevision: &api.RevisionMapping{Commit: "candidate"}}}}
	body, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	transport := &fakeTransport{result: api.Result{Operation: "execution.inspect", Body: body}}
	client, err := NewVerificationClient(transport)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := client.WorkRepository(t.Context(), "parent")
	if err != nil || pin.Repository != "shop/cart" || pin.RepositoryResourceID != "git-cart" {
		t.Fatalf("pin: %+v %v", pin, err)
	}
	if _, err := client.WorkRepository(t.Context(), "someone-else"); err == nil {
		t.Fatal("accepted another producer's pin")
	}
}

func (v *managedVerifier) Report(ctx context.Context, req api.ReportRequest) (api.ReportResponse, error) {
	v.mu.Lock()
	if v.outage {
		v.delayed = req
		v.mu.Unlock()
		return api.ReportResponse{}, fault.New(fault.DependencyUnavailable, "report offline")
	}
	v.mu.Unlock()
	return v.httpShellVerifier.Report(ctx, req)
}

func (v *managedVerifier) VerifyWorkPath(ctx context.Context, req api.VerifyRequest, path string) (api.VerifyResponse, error) {
	if path != "admin" || req.ResourceID != "res-admin" || len(req.Subject.Fields) != 5 {
		return api.VerifyResponse{}, git.ErrResourceMismatch
	}
	return v.httpShellVerifier.Verify(ctx, req)
}

func (v *managedVerifier) Verify(ctx context.Context, req api.VerifyRequest) (api.VerifyResponse, error) {
	if req.ResourceID == "res-admin" && req.Operation == "git.read" {
		return v.httpShellVerifier.Verify(ctx, req)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.nextID++
	p := api.VerifiedPrincipal{ID: req.ActorCredential, Kind: "execution"}
	if p.ID == "agent" {
		p.Kind = "service"
		p.ProjectScoped = true
	}
	resp := api.VerifyResponse{Principal: p, VerificationID: fmt.Sprintf("v%d", v.nextID)}
	if req.Operation == "git.read" {
		return resp, nil
	}
	if req.WorkAttempt == nil || *req.WorkAttempt != v.lease.WorkAttempt || req.ActorCredential != v.token ||
		req.ResourceID != "res-shop" || httpSubjectMap(req.Subject)["ref"] != "refs/heads/work/t1" {
		return api.VerifyResponse{}, fault.New(fault.Forbidden, "unassigned")
	}
	lease := v.lease
	resp.WorkPush = &lease
	v.records[resp.VerificationID] = httpVerifyRecord{req.ResourceID, req.Operation, req.Subject}
	return resp, nil
}

func TestManagedNativeReceive(t *testing.T) {
	bin := buildRealKodemaHookBinary(t)
	layout := newProvisionLayout(t)
	tenant := layout.config()
	tenant.HookBinary = bin
	mustProvisionTenant(t, tenant)
	cfg := repositoryProvisionConfig(layout, "shop/web")
	cfg.ResourceID, cfg.HookBinary, cfg.Init = "res-shop", bin, new(true)
	repo := mustProvisionRepository(t, cfg)
	other := repositoryProvisionConfig(layout, "shop/other")
	other.ResourceID, other.HookBinary, other.Init = "res-other", bin, new(true)
	mustProvisionRepository(t, other)
	dir, err := os.MkdirTemp("", "k-work-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	v := &managedVerifier{httpShellVerifier: newHTTPShellVerifier()}
	read, err := git.NewReadVerifier(v, func(s string) (string, error) { return "", git.UnregisteredRepositoryError(s) })
	if err != nil {
		t.Fatal(err)
	}
	reg, err := actors.NewRegistry(actors.Config{TenantID: provisionTenantID})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.Close() })
	s, err := New(Config{TenantID: provisionTenantID, StorageRoot: layout.storageRoot, JournalDirectory: layout.journalDirectory,
		ResourceIDs: map[string]string{"admin": "res-admin"}, HookBinary: bin, HookSocketDirectory: dir, Verify: v, Actors: read, ActorHandles: reg, HookActors: reg})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.StartHooks(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	http := httptest.NewServer(s.Handler())
	t.Cleanup(http.Close)
	work := t.TempDir()
	mustHTTPGit(t, "", "container", "clone", "-q", http.URL+"/shop/web", work)
	cmd := func(args ...string) string { return mustHTTPGit(t, work, "", args...) }
	cmd("config", "user.name", "Producer")
	cmd("config", "user.email", "p@example.invalid")
	base := cmd("rev-parse", "HEAD")
	ref := "refs/heads/work/t1"
	commit := func(message string) string {
		cmd("commit", "-q", "--allow-empty", "-m", message)
		return cmd("rev-parse", "HEAD")
	}
	c1, c2, c3 := commit("one"), commit("two"), commit("three")
	cmd("checkout", "--detach", base)
	side := commit("side")
	set := func(token, checkout, old string, revision uint64) {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.token = token
		v.lease = api.VerifiedWorkPush{WorkAttempt: api.WorkAttempt{ExecutionID: "parent", ActionID: "a", ExpectedActionVersion: 2},
			CheckoutCommit: checkout, OldTip: old, WorkRevision: revision, RepositoryBindingVersion: 1}
	}
	push := func(token, old, next string) error {
		out, err := runHTTPGit(t, work, token, "push", "-o", "kodema.work=parent:a:2", "--force-with-lease="+ref+":"+old, "origin", next+":"+ref)
		if err != nil {
			return fmt.Errorf("%w: %s", err, out)
		}
		return nil
	}
	race := func(token, old, next string, want int) {
		t.Helper()
		results := make(chan error, 2)
		for range 2 {
			go func() { results <- push(token, old, next) }()
		}
		a, b := <-results, <-results
		if a != nil && b != nil {
			t.Fatalf("both failed: %v / %v", a, b)
		}
		if tip := mustHTTPGit(t, repo.RepositoryPath, "", "rev-parse", ref); tip != next {
			t.Fatalf("tip %s", tip)
		}
		v.mu.Lock()
		defer v.mu.Unlock()
		if len(v.reports) != want || httpSubjectMap(v.reports[want-1].Subject)["candidate"] != next {
			t.Fatalf("reports: %+v", v.reports)
		}
	}
	set("container", base, "", 0)
	if err := push("container", "", base); err == nil {
		t.Fatal("accepted unborn no-op")
	}
	if err := push("other", "", c1); err == nil {
		t.Fatal("unassigned actor")
	}
	if _, err := runHTTPGit(t, work, "container", "push", "-o", "kodema.work=parent:a:2", http.URL+"/shop/other", c1+":"+ref); err == nil {
		t.Fatal("accepted another repository")
	}
	for _, specs := range [][]string{{c1 + ":refs/heads/work/other"}, {c1 + ":" + ref, c1 + ":refs/heads/work/other"}} {
		args := append([]string{"push", "-o", "kodema.work=parent:a:2", "origin"}, specs...)
		if _, err := runHTTPGit(t, work, "container", args...); err == nil {
			t.Fatalf("unexpected refs accepted: %v", specs)
		}
	}
	for _, opt := range []string{"parent:a:02", "parent:other:2", "other:a:2", "parent:a:2:extra"} {
		if _, err := runHTTPGit(t, work, "container", "push", "-o", "kodema.work="+opt, "origin", c1+":"+ref); err == nil {
			t.Fatal(opt)
		}
	}
	race("container", "", c1, 1)
	set("agent", c1, c1, 1)
	if err := push("agent", c1, side); err == nil {
		t.Fatal("RW+ allowed sideways rewrite")
	}
	race("agent", c1, c2, 2)
	if err := push("agent", c2, c3); err == nil {
		t.Fatal("refreshed old tip")
	}
	mustHTTPGit(t, repo.RepositoryPath, "", "update-ref", "-d", ref)
	if err := push("agent", "", c3); err == nil {
		t.Fatal("deleted branch treated as unborn")
	}
	mustHTTPGit(t, repo.RepositoryPath, "", "update-ref", ref, c2)
	set("child", c2, c2, 2)
	v.mu.Lock()
	v.outage = true
	v.mu.Unlock()
	if err := push("child", c2, c3); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	delayed := v.delayed
	v.outage = false
	v.mu.Unlock()
	if _, ok := v.reportedFor(ref, c3); ok || delayed.VerificationID == "" {
		t.Fatal("missing bounded report failure")
	}
	if err := s.settled(t.Context(), "shop/web", ref); err == nil {
		t.Fatal("released pending receive")
	}
	for range 2 {
		if err := s.RecoverPending(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if r, ok := v.reportedFor(ref, c3); !ok || !strings.HasPrefix(r.VerificationID, "v") ||
		r.VerificationID != delayed.VerificationID || r.SourceEventID != delayed.SourceEventID {
		t.Fatalf("sandbox proof: %+v", r)
	}
	if err := s.settled(t.Context(), "shop/web", ref); err != nil {
		t.Fatal(err)
	}
	t.Run("ordinary-admin-policy", func(t *testing.T) {
		admin := t.TempDir()
		mustHTTPGit(t, "", "admin-token", "clone", "-q", http.URL+"/admin", admin)
		mustHTTPGit(t, admin, "admin-token", "push", "origin", "HEAD:"+ref)
		if _, err := runHTTPGit(t, admin, "exec-1-token", "push", "origin", "HEAD:refs/heads/work/another"); err == nil {
			t.Fatal("ordinary work ref bypassed admin policy")
		}
		if _, err := runHTTPGit(t, admin, "admin-token", "push", "-o", "kodema.work=parent:a:2", "origin", "HEAD:refs/heads/work/managed"); err == nil {
			t.Fatal("managed receive accepted on admin")
		}
	})
}
