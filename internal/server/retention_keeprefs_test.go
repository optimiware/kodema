package server

// Keep-ref composition tests. They prove the retention loop reads the retained
// commit names from the retention store, stages a whole tenant before
// reconciling, keeps refs on any read uncertainty and releases only the commits
// no retained execution names.

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/drivers/retention"
)

type keepRefsTestSweeper struct{}

func (keepRefsTestSweeper) Sweep(context.Context, []installation.RetentionScope, time.Time) (installation.RetentionSweepResult, error) {
	return installation.RetentionSweepResult{}, nil
}

type idleProjectReader struct{ incomplete bool }

func (r idleProjectReader) Query(_ context.Context, scope tenancy.Scope, q store.ScanQuery) (store.QueryPage, error) {
	if q.Table != "projects" || scope.ProjectID != "" || q.Limit > store.MaxQueryLimit {
		return store.QueryPage{}, errors.New("unexpected project query")
	}
	return store.QueryPage{Rows: []store.Row{{Table: "projects", Values: map[string]any{
		"tenant_id": string(scope.TenantID), "id": "idle",
	}}}, HasMore: r.incomplete}, nil
}

func TestRetentionDiscoversIdleProjectAndRejectsTruncatedScan(t *testing.T) {
	scopes := controllerRetentionScopes{controller: &retentionPageController{}, scanner: idleProjectReader{}, tenants: []id.TenantID{"north"}}
	got, err := scopes.scopes(t.Context())
	if err != nil || len(got) != 2 || got[1].ProjectID != "idle" {
		t.Fatalf("idle project inventory = %v, %v", got, err)
	}
	scopes.scanner = idleProjectReader{incomplete: true}
	if partial, err := scopes.scopes(t.Context()); err == nil || partial != nil {
		t.Fatalf("partial scan accepted: %v, %v", partial, err)
	}
}

type keepRefsTestCommits struct {
	mu      sync.Mutex
	byScope map[string][]string
	errs    map[string]error
	calls   []string
}

type reassignedRepository struct{ keepRefsTestCommits }

func (r *reassignedRepository) GitRepositories(_ context.Context, scope installation.RetentionScope) ([]api.GitRepository, error) {
	if scope.ProjectID == "old" {
		return nil, nil
	}
	return []api.GitRepository{{TenantID: scope.TenantID, ProjectID: scope.ProjectID, Repository: "shop/cart",
		ServiceID: "git", BindingID: "replacement", ResourceID: "git-new", RepositoryBindingVersion: 1}}, nil
}

func (r *reassignedRepository) RetainedGit(ctx context.Context, scope installation.RetentionScope, repos []api.GitRepository, now time.Time) (*retention.GitProject, error) {
	if scope.ProjectID == "old" && len(repos) == 0 {
		return nil, errors.New("historical pins without binding")
	}
	return r.keepRefsTestCommits.RetainedGit(ctx, scope, repos, now)
}

func TestRetentionDoesNotPruneReassignedPath(t *testing.T) {
	keeper := &keepRefsTestKeeper{}
	loop := retentionLoop{commits: &reassignedRepository{}, keepRefs: keeper}
	err := loop.reconcileKeepRefs(t.Context(), []installation.RetentionScope{
		{TenantID: "north", ProjectID: "new"}, {TenantID: "north", ProjectID: "old"},
	}, time.Now())
	if err == nil || keeper.calls != 0 {
		t.Fatalf("destructive reassignment: %v, applies=%d", err, keeper.calls)
	}
}

func (reader *keepRefsTestCommits) GitRepositories(_ context.Context, scope installation.RetentionScope) ([]api.GitRepository, error) {
	return []api.GitRepository{{
		TenantID: scope.TenantID, ProjectID: scope.ProjectID, Repository: scope.ProjectID,
		ServiceID: "git", ResourceID: "repo", BindingID: "binding", RepositoryBindingVersion: 1,
	}}, nil
}

func (reader *keepRefsTestCommits) RetainedGit(_ context.Context, scope installation.RetentionScope, repos []api.GitRepository, _ time.Time) (*retention.GitProject, error) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	key := scope.TenantID + "/" + scope.ProjectID
	reader.calls = append(reader.calls, key)
	if err := reader.errs[key]; err != nil {
		return nil, err
	}
	return &retention.GitProject{Scope: scope, Repositories: map[api.GitRepository]retention.GitPins{repos[0]: {Required: append([]string{}, reader.byScope[key]...)}}}, nil
}

type keepRefsTestKeeper struct {
	mu      sync.Mutex
	byScope map[string][]string
	calls   int
}

type retentionRoute func(context.Context, api.GitKeepRequest) error

func (r retentionRoute) KeepGit(ctx context.Context, q api.GitKeepRequest) error { return r(ctx, q) }

func TestMixedGitRetentionNeverFallsBackOnOutage(t *testing.T) {
	var viaWorker, viaMount []string
	outage := errors.New("offline")
	routes := tenantKeepers{
		tenants: []string{"north"},
		companion: retentionRoute(func(_ context.Context, q api.GitKeepRequest) error {
			viaWorker = append(viaWorker, q.TenantID)
			return outage
		}),
		mounted: retentionRoute(func(_ context.Context, q api.GitKeepRequest) error {
			viaMount = append(viaMount, q.TenantID)
			return nil
		}),
	}
	q := api.GitKeepRequest{GitRepository: api.GitRepository{TenantID: "north"}, Operation: api.GitBeginScan}
	if err := routes.KeepGit(t.Context(), q); !errors.Is(err, outage) {
		t.Fatal(err)
	}
	q.TenantID = "south"
	if err := routes.KeepGit(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(viaWorker, []string{"north"}) || !reflect.DeepEqual(viaMount, []string{"south"}) {
		t.Fatalf("worker=%v mount=%v", viaWorker, viaMount)
	}
}

type legacyRetentionSource struct{ keepRefsTestCommits }

func (s *legacyRetentionSource) RetainedGit(ctx context.Context, scope installation.RetentionScope, repos []api.GitRepository, now time.Time) (*retention.GitProject, error) {
	p, err := s.keepRefsTestCommits.RetainedGit(ctx, scope, repos, now)
	if scope.TenantID == "north" {
		p.Unmapped = []string{strings.Repeat("1", 40)}
	}
	return p, err
}

type legacyRetentionSink struct {
	addOnly map[string]bool
	legacy  map[string][]string
}

func (s *legacyRetentionSink) KeepGit(_ context.Context, q api.GitKeepRequest) error {
	if q.Operation == api.GitApplyScan {
		s.addOnly[q.TenantID] = q.AddOnly
	}
	return nil
}
func (s *legacyRetentionSink) ProtectLegacy(_ context.Context, tenant string, oids []string) error {
	s.legacy[tenant] = oids
	return nil
}

func TestUnmappedEvidenceDisablesPruneOnlyForItsOwnVolume(t *testing.T) {
	sink := &legacyRetentionSink{addOnly: map[string]bool{}, legacy: map[string][]string{}}
	loop := retentionLoop{commits: &legacyRetentionSource{}, keepRefs: sink}
	err := loop.reconcileKeepRefs(t.Context(), []installation.RetentionScope{
		{TenantID: "north", ProjectID: "shop"}, {TenantID: "south", ProjectID: "shop"},
	}, time.Now())
	if err != nil || !reflect.DeepEqual(sink.addOnly, map[string]bool{"north": true, "south": false}) ||
		!reflect.DeepEqual(sink.legacy, map[string][]string{"north": {strings.Repeat("1", 40)}}) {
		t.Fatalf("legacy protection scope: %+v %v", sink, err)
	}
}

func (keeper *keepRefsTestKeeper) KeepGit(_ context.Context, q api.GitKeepRequest) error {
	if q.Operation == api.GitBeginScan {
		return nil
	}
	keeper.mu.Lock()
	defer keeper.mu.Unlock()
	keeper.calls++
	if keeper.byScope == nil {
		keeper.byScope = make(map[string][]string)
	}
	keeper.byScope[q.TenantID+"/"+q.Repository] = append([]string(nil), (*q.Commits)...)
	return nil
}

// TestRetentionLoopRefusesKeepRefsWithoutRetainedCommits pins the fail-loud
// guarantee: wiring a keeper without the authoritative commit source is a
// construction refusal, never a silent no-op that leaves every ref unprotected
// or releases everything.
func TestRetentionLoopRefusesKeepRefsWithoutRetainedCommits(t *testing.T) {
	_, err := newRetentionLoop(retentionLoopConfig{
		Sweeper:  keepRefsTestSweeper{},
		Scopes:   retentionTestScopes{},
		KeepRefs: &keepRefsTestKeeper{},
		Clock:    &retentionImmediateClock{now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)},
		Interval: time.Hour,
		Logger:   retentionTestLogger(),
	})
	if !errors.Is(err, ErrKeepRefsWithoutRetainedCommits) {
		t.Fatalf("newRetentionLoop error = %v; want ErrKeepRefsWithoutRetainedCommits", err)
	}
}

// TestConfigKeepRefsWiring proves a storage root alone enables enumeration,
// while a repository list without a root is a named refusal.
func TestConfigKeepRefsWiring(t *testing.T) {
	config := validProductionConfig(t)
	config.GitStorageRoot = t.TempDir()
	if err := config.resolved().validate(); err != nil {
		t.Fatalf("validate refused a storage-root-only configuration: %v", err)
	}

	config.GitStorageRoot = ""
	config.GitRepositories = []string{"shop/web"}
	err := config.resolved().validate()
	if !errors.Is(err, ErrKeepRefsConfiguration) {
		t.Fatalf("validate error = %v; want ErrKeepRefsConfiguration", err)
	}
}

func TestRetentionLoopKeepsScopedRetainedCommits(t *testing.T) {
	clock := &retentionImmediateClock{now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}
	commits := &keepRefsTestCommits{byScope: map[string][]string{
		"tenant-1/project-1": {strings.Repeat("a", 40)},
		"tenant-1/project-2": {strings.Repeat("b", 40), strings.Repeat("a", 40), strings.Repeat("a", 40)},
		"tenant-2/project-1": {strings.Repeat("c", 40)},
	}}
	keeper := &keepRefsTestKeeper{}
	loop, err := newRetentionLoop(retentionLoopConfig{
		Sweeper: keepRefsTestSweeper{},
		Scopes: retentionTestScopes{values: []installation.RetentionScope{
			{TenantID: "tenant-1", ProjectID: "project-1"},
			{TenantID: "tenant-1", ProjectID: "project-2"},
			{TenantID: "tenant-1"},
			{TenantID: "tenant-2", ProjectID: "project-1"},
		}},
		Commits:  commits,
		KeepRefs: keeper,
		Clock:    clock,
		Interval: time.Hour,
		Logger:   retentionTestLogger(),
	})
	if err != nil {
		t.Fatalf("newRetentionLoop: %v", err)
	}
	if err := loop.sweep(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	want := map[string][]string{
		"tenant-1/project-1": {strings.Repeat("a", 40)},
		"tenant-1/project-2": {strings.Repeat("a", 40), strings.Repeat("b", 40)},
		"tenant-2/project-1": {strings.Repeat("c", 40)},
	}
	if !reflect.DeepEqual(keeper.byScope, want) {
		t.Fatalf("kept = %v; want scoped sets %v", keeper.byScope, want)
	}
	if keeper.calls != 3 {
		t.Fatalf("keeper calls = %d; want one per repository", keeper.calls)
	}

	// The tenant-wide scope is not evidence-bearing and is never queried.
	for _, call := range commits.calls {
		if strings.HasSuffix(call, "/") {
			t.Fatalf("queried the tenant-wide scope %q", call)
		}
	}

	// The next sweep with no retained evidence releases the whole tenant set.
	commits.mu.Lock()
	commits.byScope = map[string][]string{}
	commits.mu.Unlock()
	if err := loop.sweep(context.Background()); err != nil {
		t.Fatalf("release sweep: %v", err)
	}
	if !reflect.DeepEqual(keeper.byScope, map[string][]string{
		"tenant-1/project-1": nil,
		"tenant-1/project-2": nil,
		"tenant-2/project-1": nil,
	}) {
		t.Fatalf("released = %v; want empty tenant sets", keeper.byScope)
	}
}

func TestRetentionLoopKeepsRefsWhenTheSourceIsUncertain(t *testing.T) {
	clock := &retentionImmediateClock{now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}
	commits := &keepRefsTestCommits{
		byScope: map[string][]string{
			"tenant-2/project-1": {strings.Repeat("c", 40)},
		},
		errs: map[string]error{
			"tenant-1/project-1": errors.New("retention store unavailable"),
		},
	}
	keeper := &keepRefsTestKeeper{}
	loop, err := newRetentionLoop(retentionLoopConfig{
		Sweeper: keepRefsTestSweeper{},
		Scopes: retentionTestScopes{values: []installation.RetentionScope{
			{TenantID: "tenant-1", ProjectID: "project-1"},
			{TenantID: "tenant-1", ProjectID: "project-2"},
			{TenantID: "tenant-2", ProjectID: "project-1"},
		}},
		Commits:  commits,
		KeepRefs: keeper,
		Clock:    clock,
		Interval: time.Hour,
		Logger:   retentionTestLogger(),
	})
	if err != nil {
		t.Fatalf("newRetentionLoop: %v", err)
	}
	err = loop.sweep(context.Background())
	if err == nil {
		t.Fatal("sweep ignored an unavailable retention source")
	}
	if len(keeper.byScope) != 1 {
		t.Fatal("an incomplete tenant read released or replaced tenant-1 keep refs")
	}
	if got := keeper.byScope["tenant-2/project-1"]; !reflect.DeepEqual(got, []string{strings.Repeat("c", 40)}) {
		t.Fatalf("tenant-2 kept = %v; want the unaffected tenant still reconciled", got)
	}
}
