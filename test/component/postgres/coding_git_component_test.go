//go:build component

package postgrescomponent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	retentiondriver "github.com/optimiware/kodema/internal/server/drivers/retention"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

type observedGit struct {
	db        store.Executor
	scope     tenancy.Scope
	calls     int
	during    func()
	serviceID string
}

func (g *observedGit) DefaultServiceID(id.TenantID) string {
	if g.serviceID != "" {
		return g.serviceID
	}
	return "git"
}
func (g *observedGit) Now() time.Time { return time.Now() }
func (g *observedGit) ObserveGit(ctx context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.calls++
	if g.during != nil {
		g.during()
	}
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
	shard.SeedService(ctx, tenancy.Scope{TenantID: scope.TenantID}, "git", "enforcing", "viewer")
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
	g.during = func() {
		// Same row identity and version; role values themselves must be pinned.
		sql(`UPDATE memberships SET roles='["viewer"]' WHERE id='member'`)
	}
	if err := reader.WithObservation(ctx, req, func(observation.GitObservation) (observation.Outcome, error) {
		t.Fatal("changed grant disclosed protected Git facts")
		return observation.Uncertain, nil
	}); err == nil || g.calls != 1 {
		t.Fatalf("grant change not detected: calls=%d err=%v", g.calls, err)
	}
	g.during = nil
	sql(`UPDATE memberships SET roles='["engineer"]' WHERE id='member'`)
	err = reader.WithObservation(ctx, req, func(obs observation.GitObservation) (observation.Outcome, error) {
		var unit store.Unit
		if err := obs.GuardAuthority(&unit); err != nil {
			return observation.RolledBack, err
		}
		if err := obs.Fence.Bind(&unit); err != nil {
			return observation.RolledBack, err
		}
		_, err := db.Execute(ctx, scope, unit)
		if err != nil {
			return observation.Uncertain, err
		}
		return observation.Committed, nil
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
	err = reader.WithObservation(ctx, req, func(obs observation.GitObservation) (observation.Outcome, error) {
		var unit store.Unit
		if err := obs.GuardAuthority(&unit); err != nil {
			return observation.RolledBack, err
		}
		if err := obs.Fence.Adopt(&unit, 1, "alice", published, time.Now()); err != nil {
			return observation.RolledBack, err
		}
		_, err := db.Execute(ctx, scope, unit)
		if err != nil {
			return observation.Uncertain, err
		}
		return observation.Committed, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	check(base, published)
	// Even an empty inventory for the original project must be scanned:
	// deleting its binding doesn't transfer its physical path to another.
	sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/other"}' WHERE id='binding'`)
	owner := installation.RetentionScope{TenantID: "north", ProjectID: "shop"}
	current, err := retention.GitRepositories(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.RetainedGit(ctx, owner, current, time.Now()); err == nil {
		t.Fatal("unpurged orphan accepted")
	}
	sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/cart"}' WHERE id='binding'`)
	sql(`UPDATE threads SET state='settled', settled_at=now(),purged_at=now() WHERE id='t1'`)
	check()
	shard.SeedExecution(ctx, scope, "e1", "succeeded", 1, "t1", "")
	order, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/work-order.json")
	if err != nil {
		t.Fatal(err)
	}
	var w api.ExecutionWorkOrder
	if err := json.Unmarshal(order, &w); err != nil {
		t.Fatal(err)
	}
	yaml, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/container.yaml")
	if err != nil {
		t.Fatal(err)
	}
	admitter, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: staticResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := admitter.Admit(ctx, pipeline.AdmitRequest{Scope: scope, DefaultTimeout: time.Minute,
		Definition: pipeline.Definition{ID: "container", Version: 1, YAML: yaml},
		Thread: pipeline.ThreadContext{ThreadID: "t1", Title: w.Title, Description: w.Description, Instruction: w.Instruction,
			Coding: &pipeline.ResolvedCodingContext{Intent: "build", Pin: *w.Pin(), ExpectedBase: w.ExpectedBase}}})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: admitted.Snapshot, Actions: admitted.Actions, PipelineID: admitted.PipelineID, PipelineVersion: admitted.PipelineVersion})
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE executions SET snapshot='{"version":2,"snapshot":{}}' WHERE id='e1'`)
	if _, err := retention.RetainedRepositoryCommits(ctx, repos[0], time.Now()); err == nil {
		t.Fatal("truncated v2 accepted")
	}
	sql(`UPDATE executions SET snapshot=$1::jsonb WHERE id='e1'`, doc)
	shard.SeedActionNamed(ctx, scope, "a1", "e1", "implement", 0, "running", 1)
	sql(`UPDATE actions SET staged_outputs=jsonb_build_object('result',repeat('8',40)),staged_outputs_set=true WHERE id='a1'`)
	check(base, published, w.ExpectedBase)
	sql(`UPDATE actions SET state='succeeded',staged_outputs=NULL,staged_outputs_set=false,
		outputs=jsonb_build_object('result',repeat('7',40),'candidate',repeat('9',40)) WHERE id='a1'`)
	producer := strings.Repeat("7", 40)
	check(base, published, w.ExpectedBase, producer)
	// Real legacy envelope with trigger resource identity and script path.
	legacy, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: []byte("actions: [{name: run, image: tool}]")})
	if err != nil {
		t.Fatal(err)
	}
	script, push, previous := strings.Repeat("c", 40), strings.Repeat("d", 40), strings.Repeat("e", 40)
	legacyDoc, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: legacy, Actions: []pipeline.AdmittedAction{{
		Kind: definition.ActionKindContainer, Name: "run", Timeout: time.Minute,
		Container: &definition.Container{Image: "tool", Commands: []string{"run"}, Scripts: []definition.ScriptMount{{Repository: "shop/cart", Commit: script}}}}},
		Trigger: &snapshotdoc.TriggerMetadata{EventID: "push", Repository: "git-cart", Ref: "refs/heads/main", Commit: push, PreviousCommit: previous}})
	if err != nil {
		t.Fatal(err)
	}
	shard.SeedExecution(ctx, scope, "legacy", "succeeded", 1, "", "")
	sql(`UPDATE executions SET snapshot=$1::jsonb WHERE id='legacy'`, legacyDoc)
	check(base, published, w.ExpectedBase, producer, script, push, previous)
	sql(`DELETE FROM executions WHERE id='legacy'`)
	turnPin := *w.Pin()
	turnPin.WorkCommit, turnPin.CheckoutCommit = strings.Repeat("2", 40), strings.Repeat("2", 40)
	turnRaw, err := json.Marshal(turnPin)
	if err != nil {
		t.Fatal(err)
	}
	canonical := jsontext.Value(turnRaw)
	if err := canonical.Canonicalize(); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(canonical)
	turnID := "ct1-evt-" + hex.EncodeToString(sum[:16])
	sql(`INSERT INTO turns (id,tenant_id,project_id,thread_id,service_id,invoked_by,frame_id,admission_seq,
	     mode,session_policy,prompt,pinned_context,state,version,attempt,deadline,input_confirmed,created_at,updated_at)
	     VALUES ($1,'north','shop','t1','git','alice','f',1,'chat','fresh','inspect',
	     '{}','done',1,1,now(),true,now(),now())`, turnID)
	if _, err := retention.RetainedRepositoryCommits(ctx, repos[0], time.Now()); err == nil {
		t.Fatal("truncated ct1 turn accepted")
	}
	sql(`UPDATE turns SET pinned_context=$1::jsonb WHERE id=$2`, turnRaw, turnID)
	check(base, published, w.ExpectedBase, producer, turnPin.WorkCommit)
	sql(`DELETE FROM turns WHERE id=$1`, turnID)
	shard.SeedEvent(ctx, scope, "reset", "thread.revision.reset", "t1", 2)
	reset := *w.Pin()
	reset.WorkRef, reset.WorkRefUnborn = "refs/heads/work/recovery."+strings.Repeat("a", 32), true
	observed := strings.Repeat("3", 40)
	revision, err := json.Marshal(api.RevisionChange{Kind: "reset", ThreadID: "t1", Actor: api.Actor{Kind: "human", ID: "alice"}, At: time.Now().UTC(),
		LifecycleVersion: 2, PreviousWorkRevision: 1, PreviousWorkCommit: published, PreviousWorkRef: w.WorkRef, ObservedWorkCommit: &observed, Pin: reset})
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE events SET data=$1 WHERE id='reset'`, revision)
	check(base, published, w.ExpectedBase, producer, observed)
	shard.SeedResource(ctx, scope, "git-other")
	sql(`UPDATE resource_bindings SET resource_id='git-other' WHERE id='binding'`)
	reassigned, err := retention.GitRepositories(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := retention.RetainedGit(ctx, owner, reassigned, time.Now()); err == nil {
		t.Fatal("reassigned path orphaned surviving pins")
	}
	sql(`UPDATE resource_bindings SET resource_id='git-cart' WHERE id='binding'`)
	other := repos[0]
	other.ProjectID = "other"
	if _, err := retention.RetainedRepositoryCommits(ctx, other, time.Now()); err == nil {
		t.Fatal("a missing binding authorized pruning")
	}
	sql(`UPDATE resource_bindings SET origins='["https://other.example"]' WHERE id='binding'`)
	if err := reader.WithObservation(ctx, req, func(observation.GitObservation) (observation.Outcome, error) {
		t.Fatal("replaced binding reached callback")
		return observation.Uncertain, nil
	}); err == nil || g.calls != 3 {
		t.Fatalf("re-registration was observed: calls=%d err=%v", g.calls, err)
	}
	sql(`UPDATE events SET data=convert_to('not JSON','UTF8') WHERE id='reset'`)
	if _, err := retention.RetainedRepositoryCommits(ctx, repos[0], time.Now()); err == nil {
		t.Fatal("corrupt history allowed release")
	}
}

func TestCodingGitApprovalOnlyPostgreSQL(t *testing.T) {
	ctx := t.Context()
	env := newRequestRaceEnv(t)
	env.reset(t)
	shard, scope := env.shard, env.scope
	shard.SeedService(ctx, scope, "git", "enforcing", "viewer")
	shard.SeedResource(ctx, scope, "git-cart")
	shard.SeedBinding(ctx, scope, "binding", "git-cart", "git")
	execID, actionID := seedRunningRequest(ctx, t, shard, scope)
	sql := func(q string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), q, args...); err != nil {
			t.Fatalf("SQL: %v %s", err, pgtest.CauseText(err))
		}
	}
	sql(`UPDATE resource_bindings SET operations='["git.read","git.ref.update"]',metadata='{"repository":"shop/cart"}' WHERE id='binding'`)
	candidate, base := strings.Repeat("5", 40), strings.Repeat("6", 40)
	fields := map[string]definition.SubjectValue{}
	for key, value := range map[string]string{"operation": "git.ref.update", "resource": "git-cart", "ref": "refs/heads/main", "candidate": candidate, "expected_base": base} {
		fields[key] = definition.SubjectValue{Kind: definition.SubjectLiteral, Literal: value}
	}
	subject, err := json.Marshal(definition.NewSubject(fields))
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE actions SET request_subject=$1::jsonb WHERE id=$2`, subject, string(actionID))
	sql(`UPDATE executions SET snapshot=jsonb_set(snapshot,'{actions,0,request,subject}',$1::jsonb) WHERE id=$2`, subject, string(execID))
	result, err := env.request.Resolve(ctx, resolveCommand(env.actor, scope, execID, actionID))
	if err != nil || result.DecisionID == "" {
		t.Fatalf("resolve: %+v %v", result, err)
	}
	reader := retentiondriver.NewRetentionStore(env.runtime)
	owner := installation.RetentionScope{TenantID: string(scope.TenantID), ProjectID: string(scope.ProjectID)}
	repos, err := reader.GitRepositories(ctx, owner)
	if err != nil || len(repos) != 1 {
		t.Fatalf("repos: %v %v", repos, err)
	}
	pins, err := reader.RetainedRepositoryCommits(ctx, repos[0], env.now)
	if err != nil || !slices.Equal(pins, []string{candidate, base}) {
		t.Fatalf("approval alone retained %v: %v", pins, err)
	}
	// A pre-receive verification is not proof the proposal ever left quarantine.
	sql(`INSERT INTO verifications(id,tenant_id,project_id,service_id,actor_id,binding_id,resource_id,operation,subject,result,approved,created_at)
		VALUES ('refused','tenant-1','project-1','git','principal-1','binding','git-cart','git.ref.update',
		jsonb_build_object('fields',jsonb_build_array(jsonb_build_object('name','candidate','value',repeat('f',40)))),'approved',true,$1)`, env.now)
	sets, err := reader.RetainedGit(ctx, owner, repos, env.now)
	if err != nil || !slices.Equal(sets[repos[0]].Required, pins) || !slices.Equal(sets[repos[0]].Attempts, []string{strings.Repeat("f", 40)}) {
		t.Fatalf("verification classification: %+v %v", sets, err)
	}
}
