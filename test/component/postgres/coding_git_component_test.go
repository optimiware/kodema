//go:build component

package postgrescomponent

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	retentiondriver "github.com/optimiware/kodema/internal/server/drivers/retention"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

type observedGit struct {
	db    store.Executor
	scope tenancy.Scope
	calls int
}

func (g *observedGit) DefaultServiceID(id.TenantID) string { return "git" }
func (g *observedGit) Now() time.Time                      { return time.Now() }
func (g *observedGit) ObserveGit(ctx context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.calls++
	// A single-connection pool proves the network boundary can re-enter
	// Control, as the worker's authenticated binding read actually does.
	_, err := g.db.Read(ctx, g.scope, "resource_bindings", q.BindingID)
	result := api.GitObservationResult{GitObservationRequest: q, ObjectFormat: "sha1", Retained: true}
	if q.TargetRef != "" {
		result.TargetCommit = strings.Repeat("a", 40)
	}
	return result, err
}
func (g *observedGit) KeepGit(ctx context.Context, q api.GitKeepRequest) error {
	_, err := g.db.Read(ctx, g.scope, "resource_bindings", q.BindingID)
	return err
}

func TestCodingGitPostgreSQL(t *testing.T) {
	shard := migratedShard(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	sql := func(query string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), query, args...); err != nil {
			t.Fatalf("%s: %v%s", query, err, pgtest.CauseText(err))
		}
	}
	scope := pgtest.Scope("north", "shop")
	shard.SeedScope(ctx, "north", "shop")
	shard.SeedTask(ctx, scope, "t1", "open", 1, "")
	shard.SeedMembership(ctx, scope, "member", "alice", 1, "engineer")
	shard.SeedService(ctx, scope, "git", "enforcing", "viewer")
	shard.SeedResource(ctx, scope, "git-cart")
	shard.SeedBinding(ctx, scope, "binding", "git-cart", "git")
	sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/cart"}',version=3,
	     operations='["git.read","git.ref.update"]' WHERE id='binding'`)
	runtime := shard.Runtime(1)
	defer runtime.Close()
	pgtest.RequireNonOwnerSession(t, ctx, runtime, "kodema_runtime")
	db := storepg.New(runtime)
	g := &observedGit{db: db, scope: scope}
	principals, err := identitystore.New(identitystore.Config{Executor: db, Scanner: db, Clock: g})
	if err != nil {
		t.Fatal(err)
	}
	reader := readers.CodingGit{DB: db, Scanner: db, Live: g, Principals: principals, Now: g.Now, CleanupFailure: func(err error) { t.Error(err) }}
	binding, err := db.Read(ctx, scope, "resource_bindings", "binding")
	if err != nil {
		t.Fatal(err)
	}
	req := observation.Request{Scope: scope, ThreadID: "t1",
		Actor: identity.Principal{Scope: scope, Kind: identity.KindHuman, ID: "alice", Enabled: true},
		First: &observation.FirstBinding{Binding: binding, TargetRef: "refs/heads/main"}}
	err = reader.WithObservation(ctx, req, func(obs observation.GitObservation) error {
		var unit store.Unit
		if err := obs.Fence.Bind(&unit); err != nil {
			return err
		}
		_, err := db.Execute(ctx, scope, unit)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	retention := retentiondriver.NewRetentionStore(runtime)
	repos, err := retention.GitRepositories(ctx, installation.RetentionScope{TenantID: "north", ProjectID: "shop"})
	if err != nil || len(repos) != 1 {
		t.Fatalf("repository discovery: %v %v", repos, err)
	}
	check := func(want ...string) {
		t.Helper()
		got, err := retention.RetainedRepositoryCommits(ctx, repos[0], time.Now())
		slices.Sort(want)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("retained commits = %v, %v; want %v", got, err, want)
		}
	}
	base, published := strings.Repeat("a", 40), strings.Repeat("1", 40)
	check(base) // no execution, no event
	req.First = nil
	err = reader.WithObservation(ctx, req, func(obs observation.GitObservation) error {
		var unit store.Unit
		if err := obs.Fence.Adopt(&unit, 1, "alice", published, time.Now()); err != nil {
			return err
		}
		_, err := db.Execute(ctx, scope, unit)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	check(base, published)
	sql(`UPDATE threads SET state='settled', settled_at=now(),purged_at=now() WHERE id='t1'`)
	check()
	shard.SeedExecution(ctx, scope, "e1", "succeeded", 1, "t1", "")
	order, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/work-order.json")
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE executions SET snapshot=jsonb_build_object('snapshot',jsonb_build_object('work_order',$1::jsonb))
	     WHERE id='e1'`, string(order))
	sql(`INSERT INTO turns (id,tenant_id,project_id,thread_id,service_id,invoked_by,frame_id,admission_seq,
	     mode,session_policy,prompt,pinned_context,state,version,attempt,deadline,input_confirmed,created_at,updated_at)
	     VALUES ('turn','north','shop','t1','git','alice','f',1,'chat','fresh','inspect',
	     jsonb_build_object('repository_resource_id','git-cart','repository','shop/cart',
	     'base_commit',repeat('a',40),'work_commit',repeat('2',40)),'done',1,1,now(),true,now(),now())`)
	shard.SeedEvent(ctx, scope, "reset", "thread.revision.reset", "t1", 2)
	sql(`UPDATE events SET data=convert_to(jsonb_build_object('observed_work_commit',repeat('3',40),
	     'pin',jsonb_build_object('repository_resource_id','git-cart','repository','shop/cart',
	     'base_commit',repeat('a',40),'work_commit',repeat('4',40)))::text,'UTF8') WHERE id='reset'`)
	check(base, published, strings.Repeat("b", 40), strings.Repeat("2", 40), strings.Repeat("3", 40), strings.Repeat("4", 40))
	sql(`DELETE FROM turns WHERE id='turn'`)
	check(base, published, strings.Repeat("b", 40), strings.Repeat("3", 40), strings.Repeat("4", 40))
	shard.SeedAction(ctx, scope, "review", "e1", 0, "succeeded", 1)
	sql(`INSERT INTO approval_decisions(id,tenant_id,project_id,thread_id,execution_id,action_id,assignment,
	     operation,resource_id,subject,approver,resolved_at,expires_at,version)
	     VALUES ('decision','north','shop','t1','e1','review','role/reviewer','git.ref.update','git-cart',
	     jsonb_build_object('fields',jsonb_build_array(jsonb_build_object('name','candidate','value',repeat('5',40)),
	     jsonb_build_object('name','expected_base','value',repeat('6',40)))),'ruth',now(),now()+interval '1 day',1)`)
	check(base, published, strings.Repeat("b", 40), strings.Repeat("3", 40), strings.Repeat("4", 40), strings.Repeat("5", 40), strings.Repeat("6", 40))
	other := repos[0]
	other.ProjectID = "other"
	if _, err := retention.RetainedRepositoryCommits(ctx, other, time.Now()); err == nil {
		t.Fatal("a missing binding authorized pruning")
	}
	sql(`UPDATE resource_bindings SET origins='["https://other.example"]' WHERE id='binding'`)
	if err := reader.WithObservation(ctx, req, func(observation.GitObservation) error { t.Fatal("replaced binding reached callback"); return nil }); err == nil || g.calls != 2 {
		t.Fatalf("re-registration was observed: calls=%d err=%v", g.calls, err)
	}
	sql(`UPDATE events SET data=convert_to('not JSON','UTF8') WHERE id='reset'`)
	if _, err := retention.RetainedRepositoryCommits(ctx, repos[0], time.Now()); err == nil {
		t.Fatal("corrupt history allowed release")
	}
}
