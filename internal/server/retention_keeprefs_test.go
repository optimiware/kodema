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

func (reader *keepRefsTestCommits) GitRepositories(_ context.Context, scope installation.RetentionScope) ([]api.GitRepository, error) {
	return []api.GitRepository{{
		TenantID: scope.TenantID, ProjectID: scope.ProjectID, Repository: scope.ProjectID,
		ServiceID: "git", ResourceID: "repo", BindingID: "binding", RepositoryBindingVersion: 1,
	}}, nil
}

func (reader *keepRefsTestCommits) RetainedRepositoryCommits(_ context.Context, scope api.GitRepository, _ time.Time) ([]string, error) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	key := scope.TenantID + "/" + scope.ProjectID
	reader.calls = append(reader.calls, key)
	if err := reader.errs[key]; err != nil {
		return nil, err
	}
	return append([]string{}, reader.byScope[key]...), nil
}

type keepRefsTestKeeper struct {
	mu      sync.Mutex
	byScope map[string][]string
	calls   int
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
