// Package continuity exercises the same scoped commit units on memory and
// real PostgreSQL. It supplies relational facts, not Git or authority proof.
package continuity

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type backend interface {
	store.Executor
	store.Scanner
}

var (
	scope   = tenancy.Scope{TenantID: "north", ProjectID: "shop"}
	sibling = tenancy.Scope{TenantID: "north", ProjectID: "other"}
	foreign = tenancy.Scope{TenantID: "south", ProjectID: "foreign"}
	at      = time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func requireClass(t *testing.T, err error, want fault.Class) {
	t.Helper()
	if got, ok := fault.ClassOf(err); !ok || got != want {
		t.Fatalf("want %s, got %v", want, err)
	}
}

func insert(table, key string, values map[string]any) store.Write {
	values["created_at"] = at
	return store.Write{Table: table, ID: key, Insert: true, Values: values}
}

func seed(t *testing.T, db backend, bindingVersion int64) {
	t.Helper()
	for _, s := range []tenancy.Scope{scope, sibling, foreign} {
		var writes []store.Write
		if s != sibling {
			writes = append(writes, insert("tenants", string(s.TenantID), map[string]any{
				"name": string(s.TenantID), "version": 1, "derivation_key": []byte(`{}`),
			}))
		}
		key := string(s.ProjectID)
		writes = append(writes,
			insert("projects", key, map[string]any{"name": key, "version": 1}),
			insert("pipelines", "pipeline-"+key, map[string]any{"name": "build", "version": 1, "yaml": []byte("build"), "yaml_sha256": make([]byte, 32)}),
			insert("services", "agent-"+key, map[string]any{"name": "agent", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": 1}),
			insert("resources", "git-"+key, map[string]any{"kind": "git", "metadata": []byte(`{}`), "version": 1}),
			insert("resource_bindings", "binding-"+key, map[string]any{
				"resource_id": "git-" + key, "service_id": "agent-" + key, "version": bindingVersion,
				"origins": []byte(`[]`), "operations": []byte(`["git.read"]`), "reportable_events": []byte(`[]`),
				"metadata": []byte(`{"repository":"shop/cart"}`),
			}))
		_, err := db.Execute(t.Context(), s, store.Unit{Writes: writes})
		must(t, err)
	}
	writes := []store.Write{insert("services", "unassigned", map[string]any{
		"name": "unassigned", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": 1,
	})}
	for _, key := range []string{"t1", "partial", "topic", "other-thread"} {
		values := map[string]any{"title": key, "initiator_id": "alice", "content_version": 1, "lifecycle_version": 1, "state": "open",
			"metadata": []byte(`{"work_commit":"spoof"}`), "inputs": []byte(`{"work_ref":"untrusted"}`)}
		switch key {
		case "partial":
			values["repository_resource_id"] = "git-shop"
		case "topic":
			values["topic_kind"], values["topic_key"] = "git.change", "topic"
		}
		writes = append(writes, insert("threads", key, values))
	}
	for _, exec := range []string{"e1", "e2", "unrelated"} {
		threadID := "t1"
		if exec == "unrelated" {
			threadID = "other-thread"
		}
		action := map[string]any{"execution_id": exec, "name": "implement", "index": 0, "state": "running",
			"version": 1, "timeout_ms": 60000, "kind": "container", "launch_state": "issued", "staged_outputs_set": false}
		if exec == "e1" {
			action["kind"] = "request"
			action["request_assignment"] = []byte(`{"kind":"service","service_id":"agent-shop"}`)
		}
		writes = append(writes,
			insert("executions", exec, map[string]any{"version": 1, "thread_id": threadID, "state": "running", "principal_id": "alice",
				"yaml_sha256": make([]byte, 32), "snapshot": []byte(`{}`)}),
			store.Write{Table: "actions", ID: "action-" + exec, Insert: true, Values: action})
	}
	_, err := db.Execute(t.Context(), scope, store.Unit{Writes: writes})
	must(t, err)
}

// Run uses a fresh database. A race executes independent transactions against
// one observation, never refreshing the losing expectation.
func Run(t *testing.T, db backend) {
	t.Helper()
	seed(t, db, 3)
	ctx := t.Context()
	execute := func(u store.Unit) error {
		_, err := db.Execute(ctx, scope, u)
		return err
	}
	read := func(table, key string) store.Row {
		t.Helper()
		row, err := db.Read(ctx, scope, table, key)
		must(t, err)
		return row
	}
	race := func(u store.Unit) {
		t.Helper()
		start, done := make(chan struct{}), make(chan error, 2)
		for range 2 {
			go func() { <-start; done <- execute(u) }()
		}
		close(start)
		first, second := <-done, <-done
		if first != nil {
			first, second = second, first
		}
		must(t, first)
		requireClass(t, second, fault.VersionConflict)
	}
	project := func() tenancy.Project {
		t.Helper()
		p, err := readers.ProjectFromRow(read("projects", "shop"))
		must(t, err)
		return p
	}
	config := func(version uint64, d *tenancy.CodingDefaults) store.Unit {
		t.Helper()
		var u store.Unit
		must(t, u.ReplaceCodingDefaults("shop", version, d))
		return u
	}
	if p := project(); p.CodingDefaultsVersion != 1 || p.CodingDefaults != nil {
		t.Fatalf("initial project %+v", p)
	}
	d := tenancy.CodingDefaults{DefaultCodingPipelineID: "pipeline-shop", DefaultAgentServiceID: "agent-shop",
		DefaultRepositoryResourceID: "git-shop", DefaultTargetRef: "refs/heads/main"}
	for _, bad := range []tenancy.CodingDefaults{
		{DefaultCodingPipelineID: "pipeline-other"},
		{DefaultCodingPipelineID: "pipeline-shop", DefaultAgentServiceID: "agent-foreign"},
		{DefaultCodingPipelineID: "pipeline-shop", DefaultRepositoryResourceID: "git-other"},
	} {
		requireClass(t, execute(config(1, &bad)), fault.VersionConflict)
	}
	race(config(1, &d))
	must(t, execute(store.Unit{Writes: []store.Write{{Table: "projects", ID: "shop", ExpectVersion: 1, Values: map[string]any{"name": "renamed"}}}}))
	if p := project(); p.Version != 2 || p.CodingDefaultsVersion != 2 || !reflect.DeepEqual(p.CodingDefaults, &d) {
		t.Fatalf("rename crossed config fence: %+v", p)
	}
	must(t, execute(config(2, &tenancy.CodingDefaults{DefaultCodingPipelineID: "pipeline-shop"})))
	if p := project(); p.CodingDefaults == nil || *p.CodingDefaults != (tenancy.CodingDefaults{DefaultCodingPipelineID: "pipeline-shop"}) {
		t.Fatalf("replacement retained optional defaults: %+v", p)
	}
	must(t, execute(store.Unit{Writes: []store.Write{{Table: "pipelines", ID: "pipeline-shop", Delete: true, ExpectVersion: 1}}}))
	must(t, execute(config(3, nil)))
	if p := project(); p.Version != 2 || p.CodingDefaultsVersion != 4 || p.CodingDefaults != nil {
		t.Fatalf("clear after deletion: %+v", p)
	}

	tasks, err := work.NewTask(db, db)
	must(t, err)
	turns, err := work.NewTurns(db, db, nil)
	must(t, err)
	get := func() thread.Thread {
		t.Helper()
		v, err := tasks.Get(ctx, scope, "t1")
		must(t, err)
		meta, err := turns.GetThreadMeta(ctx, scope, "t1")
		must(t, err)
		if !reflect.DeepEqual(meta.PinnedContext, v.Pin) {
			t.Fatalf("turn and thread pins differ: %+v vs %+v", meta.PinnedContext, v.Pin)
		}
		return v
	}
	if v := get(); v.Pin != (coding.Pin{}) || v.CheckoutCommit() != "" {
		t.Fatalf("metadata fabricated a candidate: %+v", v)
	}
	b0, c1, c2 := strings.Repeat("a", 40), strings.Repeat("1", 40), strings.Repeat("2", 40)
	f := store.CodingFence{ThreadID: "t1", Binding: read("resource_bindings", "binding-shop"),
		Pin: coding.Pin{RepositoryResourceID: "git-shop", RepositoryBindingVersion: 3, Repository: "shop/cart",
			BaseCommit: b0, TargetRef: "refs/heads/main", WorkRef: "refs/heads/work/t1", WorkRefUnborn: true}}
	for _, key := range []id.ThreadID{"partial", "topic"} {
		bad := f
		bad.ThreadID, bad.Pin.WorkRef = key, "refs/heads/work/"+string(key)
		var u store.Unit
		must(t, bad.Bind(&u))
		requireClass(t, execute(u), fault.VersionConflict)
	}
	var bind store.Unit
	must(t, f.Bind(&bind))
	race(bind)
	f, err = readers.ReadCodingFence(ctx, db, scope, "t1")
	must(t, err)
	if v := get(); v.Pin != f.Pin || v.CheckoutCommit() != b0 || v.RepositoryBindingID != "binding-shop" ||
		v.RepositoryBindingSHA256 == ([32]byte{}) {
		t.Fatalf("first binding: %+v", v)
	}
	for _, column := range []string{"base_commit", "work_ref", "summary_ref", "work_commit", "work_execution_id", "repository_binding_id", "repository_binding_sha256"} {
		requireClass(t, execute(store.Unit{Writes: []store.Write{{Table: "threads", ID: "t1",
			Expect: map[string]any{"content_version": 1}, Values: map[string]any{column: c1}}}}), fault.InvalidInput)
	}
	for _, other := range []tenancy.Scope{sibling, foreign} {
		_, err := tasks.Get(ctx, other, "t1")
		requireClass(t, err, fault.NotFound)
		_, err = db.Execute(ctx, other, bind)
		requireClass(t, err, fault.VersionConflict)
	}

	update := func(expect, values map[string]any) {
		t.Helper()
		must(t, execute(store.Unit{Writes: []store.Write{{Table: "threads", ID: "t1", Expect: expect, Values: values}}}))
	}
	writer := func(old, next any) {
		update(map[string]any{"writer_execution_id": old}, map[string]any{"writer_execution_id": next, "current_execution_id": next})
	}
	writer(nil, "e1")
	var repairWhileOwned store.Unit
	if _, err := f.Adopt(&repairWhileOwned, 1, "bob", c1, at); err != nil {
		t.Fatal(err)
	}
	requireClass(t, execute(repairWhileOwned), fault.VersionConflict)
	summary := "kv:sha256:" + strings.Repeat("c", 64)
	producer := store.RevisionProducer{ExecutionID: "e1", ActionID: "action-e1", ActionName: "implement",
		Actor: coding.Actor{Kind: "service", ID: "agent-shop"}, At: at, Commit: c1, SummaryRef: summary}
	publish := func(r store.RevisionProducer) store.Unit {
		t.Helper()
		var u store.Unit
		if _, err := f.Publish(&u, r); err != nil {
			t.Fatal(err)
		}
		u.Writes = append(u.Writes, store.Write{Table: "actions", ID: string(r.ActionID), ExpectVersion: 1,
			Values: map[string]any{"state": "succeeded"}})
		return u
	}
	bad := producer
	bad.ActionID = "action-e2"
	requireClass(t, execute(publish(bad)), fault.VersionConflict)
	bad = producer
	bad.Actor.ID = "agent-other"
	requireClass(t, execute(publish(bad)), fault.VersionConflict)
	// The service lock succeeds in this project. Only the exact assignment
	// on the producer action distinguishes the enabled but unassigned agent.
	bad.Actor.ID = "unassigned"
	unassigned := publish(bad)
	t.Run("enabled-unassigned-service", func(t *testing.T) {
		must(t, execute(store.Unit{Locks: []store.Lock{{Table: "services", IDs: []string{bad.Actor.ID},
			Expect: map[string]any{"state": "enabled"}}}}))
		requireClass(t, execute(unassigned), fault.VersionConflict)
	})
	writer("e1", "unrelated")
	wrongThread := store.RevisionProducer{ExecutionID: "unrelated", ActionID: "action-unrelated", ActionName: "implement",
		Actor: coding.Actor{Kind: "execution", ID: "unrelated"}, At: at, Commit: c1}
	requireClass(t, execute(publish(wrongThread)), fault.VersionConflict)
	requireClass(t, execute(publish(producer)), fault.VersionConflict)
	writer("unrelated", "e1")
	failed := publish(producer)
	failed.Writes[1].ExpectVersion = 99 // later action update loses after the thread update
	failed.Events = []event.Envelope{{ID: "rollback", Type: event.TypeActionTransition, Source: event.Source{Kind: event.SourceShell, PrincipalID: "alice"},
		Scope: scope, SubjectID: "action-e1", At: at, SubjectVersion: 2, Data: []byte(`{}`)}}
	requireClass(t, execute(failed), fault.VersionConflict)
	_, err = db.Read(ctx, scope, "events", "rollback")
	requireClass(t, err, fault.NotFound)
	if v := get(); v.Pin != f.Pin || read("actions", "action-e1").Values["state"] != "running" {
		t.Fatalf("failed settlement leaked a partial change: %+v", v)
	}
	race(publish(producer))
	writer("e1", nil)
	f.Pin = get().Pin
	var observed store.Unit
	must(t, f.Guard(&observed))
	var pendingRepair store.Unit
	if _, err := f.Adopt(&pendingRepair, 1, "bob", c2, at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	plan := "kv:sha256:" + strings.Repeat("f", 64)
	update(map[string]any{"content_version": 1}, map[string]any{"title": "edited", "content_version": 2})
	must(t, execute(observed))
	update(map[string]any{"plan_revision": 0}, map[string]any{"plan_revision": 1, "plan_ref": plan})
	requireClass(t, execute(observed), fault.VersionConflict)
	// A repair event must not describe the plan from before a concurrent selection.
	requireClass(t, execute(pendingRepair), fault.VersionConflict)
	f.Pin = get().Pin
	if p := f.Pin; p.WorkCommit != c1 || p.WorkRevision != 1 || p.WorkRefUnborn || p.WorkExecutionID != "e1" ||
		p.WorkActionName != "implement" || p.WorkOrigin != coding.Producer || *p.WorkActor != producer.Actor || !p.WorkAt.Equal(at) ||
		p.PlanRevision != 1 || p.PlanRef != plan || p.SummaryRef != summary || p.BaseCommit != b0 {
		t.Fatalf("lost publication or plan after writer release: %+v", p)
	}
	beforeReset := f.Pin
	// A stale plan ref cannot be paired with the current revision number.
	stalePlan := f
	stalePlan.Pin.PlanRef = "kv:sha256:" + strings.Repeat("e", 64)
	var staleGuard store.Unit
	must(t, stalePlan.Guard(&staleGuard))
	requireClass(t, execute(staleGuard), fault.VersionConflict)
	var reset store.Unit
	if _, err := f.Reset(&reset, 1, "refs/heads/work/recovery."+strings.Repeat("a", 32)); err != nil {
		t.Fatal(err)
	}
	must(t, execute(reset))
	writer(nil, "e2")
	second := store.RevisionProducer{ExecutionID: "e2", ActionID: "action-e2", ActionName: "implement",
		Actor: coding.Actor{Kind: "execution", ID: "e2"}, At: at.Add(time.Minute), Commit: c2}
	requireClass(t, execute(publish(second)), fault.VersionConflict) // stale ref, same revision and SHA
	f.Pin = get().Pin
	if p := f.Pin; p.WorkRevision != 1 || p.CheckoutCommit() != c1 || !p.WorkRefUnborn || p.SummaryRef != summary || p.WorkExecutionID != "e1" {
		t.Fatalf("reset lost published checkout: %+v", p)
	}
	must(t, execute(publish(second)))
	writer("e2", nil)
	f.Pin = get().Pin
	if p := f.Pin; p.WorkRevision != 2 || p.CheckoutCommit() != c2 || p.WorkRefUnborn || p.SummaryRef != "" ||
		p.WorkExecutionID != "e2" || *p.WorkActor != second.Actor || p.PlanRef != plan || p.BaseCommit != b0 {
		t.Fatalf("second publication: %+v", p)
	}
	var adopt store.Unit
	if _, err := f.Adopt(&adopt, 2, "bob", c1, at.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	must(t, execute(adopt))
	v := get()
	if v.WorkRevision != 3 || v.WorkCommit != c1 || v.WorkOrigin != coding.Adoption || v.WorkExecutionID != "" ||
		v.WorkActionName != "" || v.SummaryRef != "" || *v.WorkActor != (coding.Actor{Kind: "human", ID: "bob"}) || v.LifecycleVersion != 3 {
		t.Fatalf("human adoption: %+v", v)
	}
	f.Pin = v.Pin
	f.Pin.WorkRevision = beforeReset.WorkRevision // isolate ABA: every other expectation matches
	var stale store.Unit
	if _, err := f.Adopt(&stale, 3, "bob", c2, at); err != nil {
		t.Fatal(err)
	}
	requireClass(t, execute(stale), fault.VersionConflict)

	// A create-and-start must be able to compare its own insert. At zero,
	// reset still has no candidate; adoption creates the first one.
	zero := f
	zero.ThreadID = "first"
	zero.Pin = coding.Pin{RepositoryResourceID: "git-shop", RepositoryBindingVersion: 3, Repository: "shop/cart",
		BaseCommit: strings.Repeat("b", 64), TargetRef: "refs/heads/main", WorkRef: "refs/heads/work/first", WorkRefUnborn: true}
	create := store.Unit{Writes: []store.Write{insert("threads", "first", map[string]any{"title": "new", "state": "open",
		"initiator_id": "alice", "lifecycle_version": 1, "content_version": 1})}}
	must(t, zero.Bind(&create))
	must(t, execute(create))
	zero, err = readers.ReadCodingFence(ctx, db, scope, "first")
	must(t, err)
	var rotate store.Unit
	newRef := "refs/heads/work/recovery." + strings.Repeat("d", 32)
	if _, err := zero.Reset(&rotate, 1, newRef); err != nil {
		t.Fatal(err)
	}
	must(t, execute(rotate))
	zero.Pin.WorkRef = newRef
	var first store.Unit
	if _, err := zero.Adopt(&first, 2, "bob", strings.Repeat("3", 64), at); err != nil {
		t.Fatal(err)
	}
	must(t, execute(first))
	adopted, err := tasks.Get(ctx, scope, "first")
	must(t, err)
	if adopted.WorkOrigin != coding.Adoption || adopted.WorkRevision != 1 || adopted.WorkRefUnborn ||
		adopted.WorkExecutionID != "" || adopted.CheckoutCommit() != strings.Repeat("3", 64) {
		t.Fatalf("first adoption: %+v", adopted)
	}
	f.Pin = v.Pin
	var redirect store.Unit
	if _, err := f.Adopt(&redirect, 3, "bob", c2, at); err != nil {
		t.Fatal(err)
	}
	must(t, execute(store.Unit{Writes: []store.Write{{Table: "resource_bindings", ID: "binding-shop", ExpectVersion: 3,
		Values: map[string]any{"metadata": []byte(`{"repository":"new/path"}`)}}}}))
	requireClass(t, execute(redirect), fault.VersionConflict)
	if after := get(); !reflect.DeepEqual(after.Pin, v.Pin) || after.Repository != "shop/cart" || after.LifecycleVersion != 3 {
		t.Fatalf("stale or redirected pin changed stored work: %+v", after)
	}
}
