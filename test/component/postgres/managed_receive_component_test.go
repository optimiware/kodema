//go:build component

package postgrescomponent

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/platform"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/execution"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

func TestManagedReceivePostgreSQL(t *testing.T) {
	for _, mode := range []string{"service", "sandbox", "container", "published", "rotated"} {
		t.Run(mode, func(t *testing.T) { managedReceive(t, mode, false) })
	}
}

func managedReceive(t *testing.T, mode string, publish bool) {
	ctx, scope := t.Context(), platformScope()
	shard, db := platformSeed(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err, pgtest.CauseText(err))
		}
	}
	sql := func(q string, args ...any) {
		t.Helper()
		_, err := pgtest.ExecSQL(ctx, shard.Admin(), q, args...)
		must(err)
	}
	shard.SeedProject(ctx, "tenant-1", "other")
	shard.SeedService(ctx, scope, "agent-a", "agent-a", "engineer")
	sql(`UPDATE services SET capabilities='["agent"]',token_nonce=decode(repeat('aa',32),'hex'),token_expires_at=now()+interval '10 minutes' WHERE id='agent-a'`)
	sql(`UPDATE resource_bindings SET operations='["git.read","git.ref.update"]',reportable_events='["git.ref.updated"]',metadata='{"repository":"shop/cart"}'`)
	base, candidate, ref := strings.Repeat("a", 40), strings.Repeat("1", 40), "refs/heads/work/t1"
	pin := api.CodingPin{RepositoryResourceID: "resource-1", Repository: "shop/cart", WorkRef: ref,
		CodingRevision: api.CodingRevision{RepositoryBindingVersion: 1, TargetRef: "refs/heads/main", BaseCommit: base, CheckoutCommit: base, WorkRefUnborn: true}}
	old := ""
	if mode == "published" || mode == "rotated" || mode == "container-restored" {
		pin.WorkRevision, pin.WorkOrigin, pin.WorkCommit = 1, "adoption", strings.Repeat("b", 40)
		pin.CheckoutCommit = pin.WorkCommit
		pin.WorkAt, pin.WorkActor = &pgtest.FixtureTime, &api.Actor{Kind: "human", ID: "alice"}
		if mode == "rotated" {
			ref = "refs/heads/work/recovery." + strings.Repeat("1", 32)
			pin.WorkRef = ref
		} else {
			old = pin.WorkCommit
			pin.WorkRefUnborn = false
		}
	}
	name := "service"
	resolved := &pipeline.ResolvedCodingContext{Intent: api.IntentBuild, Pin: pin}
	if mode == "container" || mode == "container-restored" {
		name = "container"
		resolved.ExpectedBase = base
	}
	yaml, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/" + name + ".yaml")
	must(err)
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: staticResolver{}})
	must(err)
	plan, err := admission.Admit(ctx, pipeline.AdmitRequest{Scope: scope, DefaultTimeout: time.Minute,
		Definition: pipeline.Definition{ID: "build", Version: 1, YAML: yaml},
		Thread:     pipeline.ThreadContext{ThreadID: "t1", Title: "title", Description: "implement", Metadata: []byte(`{}`), Coding: resolved}})
	must(err)
	doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{PipelineID: "build", PipelineVersion: 1, StartedBy: "alice", StartedByKind: identity.KindHuman, Snapshot: plan.Snapshot, Actions: plan.Actions})
	must(err)
	shard.SeedPipeline(ctx, scope, "build", "build", yaml, 1, "")
	shard.SeedTask(ctx, scope, "t1", "open", 1, "build")
	shard.SeedExecution(ctx, scope, "e1", "running", 1, "t1", "build")
	a := api.WorkAttempt{ExecutionID: "e1", ActionID: string(snapshotdoc.DeriveActionID("e1", 0)), ExpectedActionVersion: 2}
	shard.SeedActionNamed(ctx, scope, a.ActionID, "e1", "implement", 0, "running", 2)
	sql(`UPDATE executions SET snapshot=$1::jsonb, principal_id='producer',yaml_sha256=$2 WHERE id='e1'`, string(doc), plan.Snapshot.YAMLSHA256[:])
	sql(`UPDATE actions SET deadline=now()+interval '10 minutes'`)
	binding, err := db.Read(ctx, scope, "resource_bindings", "binding-1")
	must(err)
	f := store.CodingFence{ThreadID: "t1", Binding: binding, Pin: coding.Pin{RepositoryResourceID: "resource-1", Repository: "shop/cart", RepositoryBindingVersion: 1, TargetRef: "refs/heads/main", BaseCommit: base, WorkRef: "refs/heads/work/t1", WorkRefUnborn: true}}
	var bind store.Unit
	must(f.Bind(&bind))
	_, err = db.Execute(ctx, scope, bind)
	must(err)
	if pin.WorkRevision != 0 {
		f, err = readers.ReadCodingFence(ctx, db, scope, "t1")
		must(err)
		var adopt store.Unit
		if _, err := f.Adopt(&adopt, 1, "alice", pin.WorkCommit, pgtest.FixtureTime); err != nil {
			t.Fatal(err)
		}
		_, err = db.Execute(ctx, scope, adopt)
		must(err)
		if mode == "rotated" {
			f, err = readers.ReadCodingFence(ctx, db, scope, "t1")
			must(err)
			var reset store.Unit
			if _, err := f.Reset(&reset, 2, ref); err != nil {
				t.Fatal(err)
			}
			_, err = db.Execute(ctx, scope, reset)
			must(err)
		}
	}
	sql(`UPDATE threads SET current_execution_id='e1',writer_execution_id='e1'`)
	actor := identity.Principal{ID: "agent-a", Kind: identity.KindService, Enabled: true, Scope: scope, Version: 1}
	action := id.ActionID("")
	if mode == "container" || mode == "container-restored" {
		actor.ID, actor.Kind, actor.ExecutionID, action = "producer", identity.KindExecution, "e1", id.ActionID(a.ActionID)
		sql(`UPDATE executions SET token_nonce=decode(repeat('aa',32),'hex'),token_expires_at=now()+interval '10 minutes' WHERE id='e1'`)
	} else {
		data, err := snapshotdoc.RequestAssignment(plan.Actions[0])
		must(err)
		sql(`UPDATE actions SET kind='request',request_assignment=$1::jsonb`, string(data))
	}
	hooked := &hookedStore{Store: db}
	records, err := platform.NewRecordAdapter(hooked, db)
	must(err)
	evidence, err := platform.NewEvidenceReader(db)
	must(err)
	bindings, err := readers.NewBindingReader(db)
	must(err)
	subject := verify.Subject{Fields: []verify.SubjectField{
		{Name: "operation", Kind: "string", Value: "git.ref.update"}, {Name: "resource", Kind: "string", Value: "resource-1"},
		{Name: "ref", Kind: "string", Value: ref}, {Name: "expected_base", Kind: "string", Value: old}, {Name: "candidate", Kind: "string", Value: candidate}}}
	n := 0
	servedPath := ""
	check := func(principal identity.Principal, locator *api.WorkAttempt) (verify.Record, error) {
		v, err := verify.New(verify.Config{Principals: platformPrincipals{principal}, Bindings: bindings, Records: records, Evidence: evidence, Clock: platformClock{},
			NewID: func() (verify.VerificationID, error) { n++; return verify.VerificationID(fmt.Sprintf("v%d", n)), nil }})
		must(err)
		return v.Verify(ctx, verify.Attempt{Scope: scope, Service: platformService(), Credential: "token", ResourceID: "resource-1", Operation: "git.ref.update",
			Subject: subject, ActionID: action, WorkAttempt: locator, WorkRepository: servedPath})
	}
	if _, err := check(actor, nil); err == nil {
		t.Fatal("unbound receive")
	}
	if _, err := check(platformService(), &a); err == nil {
		t.Fatal("unrelated service")
	}
	stale := a
	stale.ExpectedActionVersion++
	if _, err := check(actor, &stale); err == nil {
		t.Fatal("stale version")
	}
	subject.Fields[2].Value = "refs/heads/work/other"
	if _, err := check(actor, &a); err == nil {
		t.Fatal("wrong work ref")
	}
	subject.Fields[2].Value = ref
	subject.Fields[3].Value = strings.Repeat("c", 40)
	if _, err := check(actor, &a); err == nil {
		t.Fatal("refreshed lease")
	}
	subject.Fields[3].Value = old
	if mode == "rotated" {
		subject.Fields[2].Value = "refs/heads/work/t1"
		if _, err := check(actor, nil); err == nil {
			t.Fatal("retired ref")
		}
		for _, project := range []string{"project-1", "other"} {
			other := pgtest.Scope("tenant-1", project)
			resourceID, serviceID, bindingID := "res-"+project, "git-"+project, "binding-"+project
			shard.SeedService(ctx, other, serviceID, serviceID, "engineer")
			shard.SeedResource(ctx, other, resourceID)
			shard.SeedBinding(ctx, other, bindingID, resourceID, serviceID)
			svc := platformService()
			svc.Scope, svc.ID = other, id.PrincipalID(serviceID)
			v, err := verify.New(verify.Config{Principals: platformPrincipals{svc}, Bindings: bindings, Records: records, Evidence: evidence, Clock: platformClock{},
				NewID: func() (verify.VerificationID, error) {
					n++
					return verify.VerificationID(fmt.Sprintf("remap%d", n)), nil
				}})
			must(err)
			subject.Fields[1].Value = resourceID
			for _, tc := range []struct {
				bound, served string
				allow         bool
			}{
				{"shop/cart", "shop/cart", false}, {"shop/other", "shop/cart", false}, {"shop/cart", "shop/other", false},
				{"shop/other", "", false}, {"shop/other", "shop/other", true},
			} {
				sql(`UPDATE resource_bindings SET metadata=jsonb_build_object('repository',$1::text),operations='["git.ref.update"]' WHERE id=$2`, tc.bound, bindingID)
				_, err := v.Verify(ctx, verify.Attempt{Scope: other, Service: svc, Credential: "test", ResourceID: resource.ResourceID(resourceID),
					Operation: "git.ref.update", Subject: subject, WorkRepository: tc.served})
				if (err == nil) != tc.allow {
					t.Fatalf("remapped %s %+v: %v", project, tc, err)
				}
			}
			subject.Fields[1].Value = "resource-1"
		}
		subject.Fields[2].Value = ref
	}
	if mode == "sandbox" {
		child, err := admission.Admit(ctx, pipeline.AdmitRequest{Scope: scope, DefaultTimeout: time.Minute, Definition: pipeline.Definition{
			YAML: []byte("actions: [{name: sandbox, image: example.com/sandbox:1, commands: [run]}]\n")}})
		must(err)
		startChild := func(key string) error {
			_, err := executionstore.New(hooked, db).Start(ctx, execution.StartUnit{Owner: scope, WorkAttempt: &a, Initiator: "agent-a", SandboxActor: actor,
				ExecutionPrincipal: id.PrincipalID("principal-" + key), NewExecutionID: id.ExecutionID(key), Snapshot: child.Snapshot, Actions: child.Actions, At: time.Now().UTC()})
			return err
		}
		credentialRaces(t, hooked, sql, actor, func() error { return startChild("denied") })
		for _, key := range []string{"c1", "c2"} {
			must(startChild(key))
			sql(`UPDATE executions SET state='running',token_nonce=decode(repeat('aa',32),'hex'),token_expires_at=now()+interval '10 minutes' WHERE id=$1`, key)
			sql(`UPDATE actions SET state='running',deadline=now()+interval '10 minutes' WHERE execution_id=$1`, key)
		}
		actor.ID, actor.Kind, actor.ExecutionID, action = "principal-c1", identity.KindExecution, "c1", snapshotdoc.DeriveActionID("c1", 0)
		if _, err := check(actor, &a); err == nil {
			t.Fatal("superseded sandbox")
		}
		actor.ID, actor.ExecutionID, action = "principal-c2", "c2", snapshotdoc.DeriveActionID("c2", 0)
	}
	credentialRaces(t, hooked, sql, actor, func() error { _, err := check(actor, &a); return err })
	record, err := check(actor, &a)
	must(err)
	if record.WorkPush.OldTip != old || record.WorkPush.CheckoutCommit != pin.CheckoutCommit || record.WorkPush.WorkRevision != pin.WorkRevision {
		t.Fatalf("wrong lease: %+v", record.WorkPush)
	}
	q := verify.AppliedWorkQuery{Scope: scope, Lease: *record.WorkPush, ResourceID: "resource-1", WorkRef: ref, Candidate: candidate}
	if _, found, err := evidence.ReadAppliedWorkUpdate(ctx, q); err != nil || found {
		t.Fatalf("verification alone: %v %v", found, err)
	}
	if !publish {
		sql(`UPDATE threads SET writer_execution_id=NULL`)
		if _, err := check(actor, &a); err == nil {
			t.Fatal("superseded parent")
		}
		sql(`UPDATE executions SET state='cancelled'`)
	}
	vr, err := readers.NewVerificationReader(db)
	must(err)
	reports, err := platform.NewReportAdapter(db, db)
	must(err)
	reporter, err := verify.NewReporter(verify.ReportConfig{Authorizer: platformAuthorizer{decision: authorize.DecisionAllow}, Authority: platformAuthority{},
		Bindings: bindings, Verifications: vr, Reports: reports, Clock: platformClock{}, IDs: &integrationIDs{}})
	must(err)
	cmd := verify.ReportCommand{Scope: scope, Service: platformService(), SourceEventID: "receive1", EventType: "git.ref.updated", VerificationID: record.ID,
		ResourceID: "resource-1", Operation: "git.ref.update", Subject: subject}
	type outcome struct {
		result verify.ReportResult
		err    error
	}
	done := make(chan outcome, 2)
	for range 2 {
		go func() { r, err := reporter.Report(ctx, cmd); done <- outcome{r, err} }()
	}
	x, y := <-done, <-done
	must(x.err)
	must(y.err)
	first, replay := x.result, y.result
	if first.Replayed == replay.Replayed || first.EventID != replay.EventID {
		t.Fatal("duplicate report")
	}
	cmd.SourceEventID = "other"
	if _, err := reporter.Report(ctx, cmd); err == nil {
		t.Fatal("second event for one receive")
	}
	event := scopedRow(t, ctx, shard.Admin(), scope, 2, `SELECT correlation_id,causation_id FROM events WHERE id=$1`, string(first.EventID))
	if event[0] != "e1" || event[1] != string(record.ID) {
		t.Fatalf("bad causation: %v", event)
	}
	proof, found, err := evidence.ReadAppliedWorkUpdate(ctx, q)
	must(err)
	if !found || proof.Actor.Kind != string(actor.Kind) || proof.WorkAttempt != a || proof.EventID != string(first.EventID) ||
		mode == "sandbox" && proof.Actor.ID != "c2" {
		t.Fatalf("missing proof: %+v", proof)
	}
	lock, err := platform.AppliedWorkLock(proof)
	must(err)
	_, err = db.Execute(ctx, scope, store.Unit{Locks: []store.Lock{lock}})
	must(err)
	wrong := q
	wrong.Scope.ProjectID = "other"
	if _, ok, err := evidence.ReadAppliedWorkUpdate(ctx, wrong); err != nil || ok {
		t.Fatalf("scope leak %t %v", ok, err)
	}
	wrong = q
	wrong.Lease.CheckoutCommit = strings.Repeat("d", 40)
	if wrong.Lease.OldTip != "" {
		wrong.Lease.OldTip = wrong.Lease.CheckoutCommit
	}
	if _, ok, err := evidence.ReadAppliedWorkUpdate(ctx, wrong); err != nil || ok {
		t.Fatalf("wrong checkout %t %v", ok, err)
	}
	q.Lease.WorkAttempt.ExpectedActionVersion = 0
	if got, ok, err := evidence.RecoverStagedWorkUpdate(ctx, q, 4); err != nil || !ok || got != proof {
		t.Fatalf("lost original attempt: %+v %v", got, err)
	}
	if publish {
		publishApplied(t, shard, db, mode, proof)
		return
	}
	if mode == "service" {
		// A deleted/replaced binding may reuse the resource ID. Only an
		// independently verified different physical path is ordinary.
		sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/replacement"}', version=2 WHERE id='binding-1'`)
		for _, path := range []string{"", "shop/cart", "shop/unbound"} {
			servedPath = path
			if _, err := check(actor, nil); err == nil {
				t.Fatalf("unproven distinct path %q", path)
			}
		}
		servedPath = "shop/replacement"
		if _, err := check(actor, nil); err != nil {
			t.Fatalf("ordinary replacement repository: %v", err)
		}
		hooked.hook = func() { sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/cart"}' WHERE id='binding-1'`) }
		if _, err := check(actor, nil); err == nil {
			t.Fatal("accepted path changed before commit")
		}
		hooked.hook = nil
	}
}

// Each independent race starts at the same authenticated version. The hook
// fires after all preparation reads and just before the SQL transaction.
func credentialRaces(t *testing.T, db *hookedStore, sql func(string, ...any), actor identity.Principal, attempt func() error) {
	t.Helper()
	table, key := "services", string(actor.ID)
	if actor.Kind == identity.KindExecution {
		table, key = "executions", string(actor.ExecutionID)
	}
	update := func(set string) { sql("UPDATE "+table+" SET "+set+" WHERE id=$1", key) }
	restore := func() {
		update(`version=1,token_nonce=decode(repeat('aa',32),'hex'),token_expires_at=now()+interval '10 minutes'`)
	}
	for _, race := range []struct {
		name, set  string
		beforeRead bool
	}{
		{"rotation before read", `version=2,token_nonce=decode(repeat('bb',32),'hex')`, true},
		{"revoked before read", `version=2,token_nonce=NULL,token_expires_at=NULL`, true},
		{"rotation before commit", `version=2,token_nonce=decode(repeat('bb',32),'hex')`, false},
		{"revoked before commit", `version=2,token_nonce=NULL,token_expires_at=NULL`, false},
		{"transaction expiry", `token_expires_at=now()-interval '1 minute'`, false},
	} {
		fired := false
		change := func() { fired = true; update(race.set) }
		if race.beforeRead {
			change()
		} else {
			db.hook = change
		}
		err := attempt()
		db.hook = nil
		restore()
		if !fired || err == nil {
			t.Fatalf("%s accepted or did not reach the intended window: %v", race.name, err)
		}
		if class, _ := fault.ClassOf(err); race.name == "transaction expiry" && class != fault.DeadlineExpired {
			t.Fatalf("expiry guard: %v", err)
		}
	}
}
