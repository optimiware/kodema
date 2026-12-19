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
	"github.com/optimiware/kodema/internal/adapter/store/units/platform"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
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
	doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{
		Snapshot: admitted.Snapshot, Actions: admitted.Actions, PipelineID: admitted.PipelineID,
		PipelineVersion: admitted.PipelineVersion, StartedBy: "alice", StartedByKind: identity.KindHuman,
	})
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
	if err != nil || !slices.Equal(sets.Repositories[repos[0]].Required, pins) || !slices.Equal(sets.Repositories[repos[0]].Attempts, []string{strings.Repeat("f", 40)}) {
		t.Fatalf("verification classification: %+v %v", sets, err)
	}
	for _, tc := range []struct {
		field string
		want  []string
	}{
		{"candidate", []string{candidate}}, {"expected_base", []string{base}}, {"ref", nil},
	} {
		value, err := json.Marshal(definition.NewSubject(map[string]definition.SubjectValue{tc.field: fields[tc.field]}))
		if err != nil {
			t.Fatal(err)
		}
		sql(`UPDATE approval_decisions SET subject=$1::jsonb`, value)
		got, err := reader.RetainedRepositoryCommits(ctx, repos[0], env.now)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Fatalf("partial approval %s: %v %v", tc.field, got, err)
		}
	}
	// Restore both literals; the real approval keeps its resource throughout
	// reassignment and deletion, alongside the surviving rejected proposal.
	sql(`UPDATE approval_decisions SET subject=$1::jsonb`, subject)
	// A separate, non-pinning subject with NULL resource_id must not
	// interfere with the original approval or the unmapped attempt.
	shard.SeedActionNamed(ctx, scope, "display-only", string(execID), "display", 1, "succeeded", 1)
	sql(`INSERT INTO approval_decisions
		(id,tenant_id,project_id,execution_id,action_id,assignment,operation,resource_id,subject,approver,resolved_at,expires_at,version)
		SELECT 'display-decision',tenant_id,project_id,execution_id,'display-only',assignment,operation,NULL,'{}',
			approver,resolved_at,expires_at,1 FROM approval_decisions WHERE id=$1`, string(result.DecisionID))
	// A NULL resource does not imply a subject without literal pins.
	unowned := strings.Repeat("7", 40)
	value, err := json.Marshal(definition.NewSubject(map[string]definition.SubjectValue{
		"candidate": {Kind: definition.SubjectLiteral, Literal: unowned},
	}))
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE approval_decisions SET subject=$1::jsonb WHERE id='display-decision'`, value)
	sets, err = reader.RetainedGit(ctx, owner, repos, env.now)
	if err != nil || !sets.UnmappedApproval || !slices.Equal(sets.Unmapped, []string{unowned}) || !slices.Equal(sets.Repositories[repos[0]].Required, pins) {
		t.Fatalf("lost literal without a resource: %+v %v", sets, err)
	}
	sql(`UPDATE approval_decisions SET subject='{}' WHERE id='display-decision'`)
	// Without trustworthy original path + worker, even optional evidence
	// prevents destructive reconciliation on a reassigned repository.
	shard.SeedService(ctx, scope, "replacement", "replacement", "viewer")
	for _, change := range []string{
		`UPDATE resource_bindings SET service_id='replacement'`,
		`UPDATE resource_bindings SET service_id='git',metadata='{"repository":"another/path"}',version=2`,
		`UPDATE resource_bindings SET version=1,metadata='{"repository":""}'`,
		`UPDATE resource_bindings SET metadata='{"repository":"not a path"}'`,
		`UPDATE resource_bindings SET version=1,metadata='{}'`,
		`DELETE FROM resource_bindings`,
	} {
		sql(change)
		repos, err := reader.GitRepositories(ctx, owner)
		if err != nil {
			t.Fatal(err)
		}
		inventory, err := reader.RetainedGit(ctx, owner, repos, env.now)
		want := []string{strings.Repeat("f", 40)}
		if len(repos) == 0 {
			want = []string{candidate, base, strings.Repeat("f", 40)}
		}
		if err != nil || inventory.UnmappedApproval != (len(repos) == 0) || !slices.Equal(inventory.Unmapped, want) {
			t.Fatalf("lost historical evidence on %s: %+v %v", change, inventory, err)
		}
	}
}

func TestCodingGitReportOnlyPostgreSQL(t *testing.T) {
	t.Run("untouched", func(t *testing.T) { testRetainedGitReport(t, false) })
	t.Run("reassigned-before-report", func(t *testing.T) { testRetainedGitReport(t, true) })
}

func testRetainedGitReport(t *testing.T, delayed bool) {
	ctx := t.Context()
	shard, db := platformSeed(t)
	sql := func(q string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), q, args...); err != nil {
			t.Fatal(err, pgtest.CauseText(err))
		}
	}
	sql(`UPDATE resource_bindings SET operations='["git.read","git.ref.update"]',reportable_events='["git.ref.updated"]',metadata='{"repository":"shop/cart"}'`)
	records, err := platform.NewRecordAdapter(db, db)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := verify.New(verify.Config{Principals: platformPrincipals{principal: platformHuman()},
		Bindings: platformBindings{version: 1}, Evidence: platformEvidence{}, Records: records, Clock: platformClock{},
		NewID: func() (verify.VerificationID, error) { return "verification-1", nil }})
	if err != nil {
		t.Fatal(err)
	}
	candidate, base := strings.Repeat("1", 40), strings.Repeat("2", 40)
	subject := verify.Subject{Fields: []verify.SubjectField{
		{Name: "operation", Kind: "string", Value: "git.ref.update"}, {Name: "resource", Kind: "string", Value: "resource-1"},
		{Name: "ref", Kind: "string", Value: "refs/heads/main"}, {Name: "candidate", Kind: "string", Value: candidate}, {Name: "expected_base", Kind: "string", Value: base},
	}}
	record, err := verifier.Verify(ctx, verify.Attempt{Scope: platformScope(), Service: platformService(), Credential: "credential",
		ResourceID: "resource-1", Operation: resource.OperationGitRefUpdate, Subject: subject})
	if err != nil {
		t.Fatal(err)
	}
	reports, err := platform.NewReportAdapter(db, db)
	if err != nil {
		t.Fatal(err)
	}
	version := uint64(1)
	if delayed {
		sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/new"}',version=2 WHERE id='binding-1'`)
		version = 2
	}
	reporter, err := verify.NewReporter(verify.ReportConfig{Authorizer: platformAuthorizer{decision: authorize.DecisionAllow},
		Authority: platformAuthority{}, Bindings: platformBindings{version: version}, Verifications: platformVerifications{record: record},
		Reports: reports, Clock: platformClock{}, IDs: &platformIDs{}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = reporter.Report(ctx, verify.ReportCommand{Scope: platformScope(), Service: platformService(), SourceEventID: "source-event-1",
		EventType: "git.ref.updated", VerificationID: record.ID, ResourceID: "resource-1", Operation: resource.OperationGitRefUpdate, Subject: subject,
		Data: []byte(`{"candidate":"ffffffffffffffffffffffffffffffffffffffff"}`)})
	if err != nil {
		t.Fatal(err)
	}
	runtime := shard.Runtime(1)
	defer runtime.Close()
	r := retentiondriver.NewRetentionStore(runtime)
	scope := installation.RetentionScope{TenantID: "tenant-1", ProjectID: "project-1"}
	now := pgtest.FixtureTime.Add(365 * 24 * time.Hour)
	candidates, err := r.Candidates(ctx, scope, installation.RetentionEvidence, now)
	if err != nil || len(candidates) != 1 || !candidates[0].ActiveReferences {
		t.Fatalf("linked verification not retained: %+v %v", candidates, err)
	}
	if deleted, err := r.Delete(ctx, scope, installation.RetentionEvidence, candidates[0], now); err != nil || deleted {
		t.Fatalf("lost report linkage: %v %v", deleted, err)
	}
	read := func() *retentiondriver.GitProject {
		t.Helper()
		repos, err := r.GitRepositories(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.RetainedGit(ctx, scope, repos, now)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	got := read()
	if delayed {
		reportVersion, err := pgtest.ScalarInt(ctx, shard.Admin(), `SELECT subject_version FROM events WHERE type='resource.verified'`)
		if err != nil || reportVersion != 2 {
			t.Fatalf("report did not use the post-verification version: %d %v", reportVersion, err)
		}
		if !got.UnmappedReport || !slices.Equal(got.Unmapped, []string{candidate, base}) {
			t.Fatalf("delayed report followed edited path: %+v", got)
		}
		shard.SeedResource(ctx, platformScope(), "replacement")
		shard.SeedBinding(ctx, platformScope(), "binding-2", "replacement", "service-a")
		sql(`UPDATE resource_bindings SET operations='["git.read"]',metadata='{"repository":"shop/cart"}' WHERE id='binding-2'`)
		got = read()
		if len(got.Repositories) != 2 || !got.UnmappedReport || !slices.Equal(got.Unmapped, []string{candidate, base}) {
			t.Fatalf("lost delayed report after reuse: %+v", got)
		}
		for _, pins := range got.Repositories {
			if len(pins.Required)+len(pins.Attempts) != 0 {
				t.Fatalf("report transferred ownership: %+v", pins)
			}
		}
		return
	}
	if len(got.Repositories) != 1 || len(got.Unmapped) != 0 {
		t.Fatalf("unexpected report owner: %+v", got)
	}
	for _, pins := range got.Repositories {
		if !slices.Equal(pins.Required, []string{candidate, base}) || len(pins.Attempts) != 0 {
			t.Fatalf("wrong applied pair: %+v", pins)
		}
	}
	sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/new"}',version=2`)
	if got := read(); !got.UnmappedReport || !slices.Equal(got.Unmapped, []string{candidate, base}) {
		t.Fatalf("reassigned report: %+v", got)
	}
	sql(`DELETE FROM resource_bindings`)
	if got := read(); !got.UnmappedReport || !slices.Equal(got.Unmapped, []string{candidate, base}) {
		t.Fatalf("orphaned report: %+v", got)
	}
	sql(`UPDATE events SET source_principal='other' WHERE type='resource.verified'`)
	if _, err := r.RetainedGit(ctx, scope, nil, now); err == nil {
		t.Fatal("cross-service linkage accepted")
	}
}

func TestCodingGitTenantScriptsPostgreSQL(t *testing.T) {
	ctx := t.Context()
	shard := migratedShard(t)
	shard.SeedScope(ctx, "north", "shop")
	shard.SeedProject(ctx, "north", "tools")
	shard.SeedScope(ctx, "south", "tools-south")
	runtime := shard.Runtime(1)
	defer runtime.Close()
	r := retentiondriver.NewRetentionStore(runtime)
	read := func(tenant, project string) *retentiondriver.GitProject {
		t.Helper()
		scope := installation.RetentionScope{TenantID: tenant, ProjectID: project}
		repos, err := r.GitRepositories(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		result, err := r.RetainedGit(ctx, scope, repos, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	sql := func(q string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), q, args...); err != nil {
			t.Fatal(err, pgtest.CauseText(err))
		}
	}
	for _, sc := range []tenancy.Scope{pgtest.Scope("north", "tools"), pgtest.Scope("south", "tools-south")} {
		key := string(sc.ProjectID)
		shard.SeedService(ctx, sc, "git-"+key, "worker", "viewer")
		shard.SeedResource(ctx, sc, "res-"+key)
		shard.SeedBinding(ctx, sc, "binding-"+key, "res-"+key, "git-"+key)
	}
	sql(`UPDATE resource_bindings SET operations='["git.read"]',metadata='{"repository":"platform/toolkit"}'`)
	shard.SeedExecution(ctx, pgtest.Scope("north", "shop"), "e1", "succeeded", 1, "", "")
	script := strings.Repeat("d", 40)
	snapshot, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: []byte("scripts: [platform/toolkit]\nactions: [{name: run, image: tool}]")})
	if err != nil {
		t.Fatal(err)
	}
	doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: snapshot, Actions: []pipeline.AdmittedAction{{
		Kind: definition.ActionKindContainer, Name: "run", Timeout: time.Minute, Container: &definition.Container{Image: "tool",
			Commands: []string{"run"}, Scripts: []definition.ScriptMount{{Repository: "platform/toolkit", Commit: script}}}}}})
	if err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE executions SET snapshot=$1::jsonb WHERE id='e1'`, doc)
	consumer, owner, foreign := read("north", "shop"), read("north", "tools"), read("south", "tools-south")
	if err := retentiondriver.ResolveScripts("north", []*retentiondriver.GitProject{consumer, foreign}); err == nil {
		t.Fatal("cross-tenant ownership accepted")
	}
	if err := retentiondriver.ResolveScripts("north", []*retentiondriver.GitProject{consumer, owner}); err != nil {
		t.Fatal(err)
	}
	if len(consumer.Repositories) != 0 || len(owner.Repositories) != 1 || len(foreign.Repositories) != 1 {
		t.Fatal("script mount changed repository scope")
	}
	for _, pins := range owner.Repositories {
		if !slices.Equal(pins.Required, []string{script}) {
			t.Fatalf("missing script: %+v", pins)
		}
	}
	for _, pins := range foreign.Repositories {
		if len(pins.Required) != 0 {
			t.Fatal("foreign script retained")
		}
	}
}

func TestCodingGitCredentialPostgreSQL(t *testing.T) {
	ctx := t.Context()
	shard := migratedShard(t)
	scope := pgtest.Scope("north", "shop")
	shard.SeedScope(ctx, "north", "shop")
	shard.SeedTask(ctx, scope, "t1", "open", 1, "")
	shard.SeedMembership(ctx, scope, "member", "alice", 1, "engineer")
	shard.SeedService(ctx, tenancy.Scope{TenantID: "north"}, "git", "worker", "viewer")
	shard.SeedService(ctx, scope, "agent", "agent", "engineer")
	shard.SeedResource(ctx, scope, "git-cart")
	shard.SeedBinding(ctx, scope, "binding", "git-cart", "git")
	shard.SeedExecution(ctx, scope, "e1", "running", 1, "t1", "")
	shard.SeedAction(ctx, scope, "a1", "e1", 0, "running", 1)
	sql := func(q string, args ...any) {
		t.Helper()
		if _, err := pgtest.ExecSQL(ctx, shard.Admin(), q, args...); err != nil {
			t.Fatal(err, pgtest.CauseText(err))
		}
	}
	sql(`UPDATE resource_bindings SET operations='["git.read"]',metadata='{"repository":"shop/cart"}'`)
	sql(`UPDATE actions SET deadline=now()+interval '1 hour' WHERE id='a1'`)
	runtime := shard.Runtime(1)
	defer runtime.Close()
	db := storepg.New(runtime)
	live := &observedGit{db: db, scope: scope}
	principals, err := identitystore.New(identitystore.Config{Executor: db, Scanner: db, Clock: live})
	if err != nil {
		t.Fatal(err)
	}
	g := readers.CodingGit{DB: db, Scanner: db, Principals: principals, Live: live, Now: live.Now}
	binding, err := db.Read(ctx, scope, "resource_bindings", "binding")
	if err != nil {
		t.Fatal(err)
	}
	req := observation.Request{Scope: scope, ThreadID: "t1", Actor: identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Enabled: true},
		First: &observation.FirstBinding{Binding: binding, TargetRef: "refs/heads/main"}}
	if err := g.WithObservation(ctx, req, func(o observation.GitObservation) (observation.Outcome, error) {
		var u store.Unit
		if err := o.GuardAuthority(&u); err != nil {
			return observation.RolledBack, err
		}
		if err := o.Fence.Bind(&u); err != nil {
			return observation.RolledBack, err
		}
		if _, err := db.Execute(ctx, scope, u); err != nil {
			return observation.Uncertain, err
		}
		return observation.Committed, nil
	}); err != nil {
		t.Fatal(err)
	}
	sql(`UPDATE threads SET writer_execution_id='e1' WHERE id='t1'`)
	req.First = nil
	for _, tc := range []struct {
		table, key string
		actor      identity.Principal
		source     observation.Source
	}{
		{"services", "agent", identity.Principal{Scope: scope, Kind: identity.KindService, ID: "agent", Enabled: true}, observation.BoundContinuation},
		{"executions", "e1", identity.Principal{Scope: scope, Kind: identity.KindExecution, ID: "principal-1", ExecutionID: "e1", Enabled: true}, observation.ParentSettlement},
	} {
		t.Run(tc.table, func(t *testing.T) {
			q := req
			q.Actor = tc.actor
			reject := func() {
				t.Helper()
				calls := live.calls
				err := g.WithObservation(ctx, q, func(observation.GitObservation) (observation.Outcome, error) {
					t.Fatal("revoked caller got Git facts")
					return observation.Uncertain, nil
				})
				if err == nil || live.calls != calls {
					t.Fatalf("revoked caller reached Git: %v", err)
				}
			}
			update := func(values string) { sql("UPDATE "+tc.table+" SET "+values+" WHERE id=$1", tc.key) }
			update(`token_nonce=decode(repeat('01',32),'hex'),token_expires_at=now()+interval '1 hour',version=2`)
			reject() // no authenticated version
			q.Actor.Version = 1
			reject() // old credential, new version active
			q.Actor.Version = 2
			err := g.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
				var u store.Unit
				if err := o.GuardAuthority(&u); err != nil {
					t.Fatal(err)
				}
				for _, l := range u.Locks {
					if l.Table == "services" && (!l.ReferenceOnly || l.IDs[0] == "git" && l.Deadline != nil) {
						t.Fatal("changed worker lock or required worker token")
					}
				}
				update(`token_expires_at=now()-interval '1 minute'`)
				_, err := db.Execute(ctx, scope, u)
				return observation.RolledBack, err
			})
			if class, _ := fault.ClassOf(err); class != fault.DeadlineExpired {
				t.Fatalf("expiry lost at commit: %v", err)
			}
			reject()
			update(`token_expires_at=now()+interval '1 hour'`)
			live.during = func() { update(`token_nonce=NULL,token_expires_at=NULL,version=3`) }
			err = g.WithObservation(ctx, q, func(observation.GitObservation) (observation.Outcome, error) {
				t.Fatal("revoked during Git")
				return observation.Uncertain, nil
			})
			live.during = nil
			if err == nil {
				t.Fatal("missing recheck")
			}
			q.Actor.Version = 3
			reject() // credential revoked, actor still enabled
			q.Source = tc.source
			err = g.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
				var u store.Unit
				if err := o.GuardAuthority(&u); err != nil {
					t.Fatal(err)
				}
				if _, err := db.Execute(ctx, scope, u); err != nil {
					t.Fatal(err)
				}
				return observation.Committed, nil
			})
			if err != nil {
				t.Fatalf("internal observation borrowed a credential: %v", err)
			}
		})
	}
}
