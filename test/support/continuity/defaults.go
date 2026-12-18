package continuity

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	identityunits "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	tenancyadmin "github.com/optimiware/kodema/internal/control/tenancy/admin"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type defaultsClock struct{ seq atomic.Uint64 }

func (*defaultsClock) Now() time.Time { return at }
func (c *defaultsClock) NewEventID() (id.EventID, error) {
	return id.EventID(fmt.Sprintf("defaults-event-%d", c.seq.Add(1))), nil
}
func (c *defaultsClock) NewReceiptID() (id.ReceiptID, error) {
	return id.ReceiptID(fmt.Sprintf("defaults-receipt-%d", c.seq.Add(1))), nil
}

// A typed compiler seam over the accepted fixture bytes, not a YAML parser.
func defaultsPipelines(t *testing.T) ([]store.Write, selection.Inspector) {
	t.Helper()
	projections := map[string]selection.Policy{}
	var writes []store.Write
	for _, name := range []string{"service", "container", "verify", "delivery"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "specs", "fixtures", "thread-continuity", name+".yaml"))
		must(t, err)
		hash := sha256.Sum256(raw)
		writes = append(writes, insert("pipelines", name, map[string]any{
			"name": name, "version": 1, "yaml": raw, "yaml_sha256": hash[:],
		}))
		p := selection.Policy{Coding: true, WritesWorkRef: name != "verify", CompletesThread: name == "delivery"}
		if name == "service" || name == "container" {
			p.BuildEligible, p.ProducerAction = true, "implement"
		}
		if name == "service" {
			p.ProducerServiceID = "agent-a"
		}
		projections[string(raw)] = p
	}
	return writes, func(raw []byte) (selection.Policy, error) {
		return projections[string(raw)], nil
	}
}

func requireReason(t *testing.T, err error, reason string) {
	t.Helper()
	if e, ok := err.(*api.Error); !ok || e.Details == nil || e.Details.Reason != reason || e.Validate() != nil {
		t.Fatalf("want %s, got %#v", reason, err)
	}
}

// RunDefaults exercises the same service, identity adapter and guard units on
// memory and PostgreSQL. The project-only actor matches an installed client.
func RunDefaults(t *testing.T, db backend) {
	t.Helper()
	ctx := t.Context()
	apply := func(s tenancy.Scope, writes ...store.Write) {
		t.Helper()
		_, err := db.Execute(ctx, s, store.Unit{Writes: writes})
		must(t, err)
	}
	svc := func(key string) store.Write {
		return insert("services", key, map[string]any{"name": key, "state": "enabled", "roles": []byte(`[]`),
			"capabilities": []byte(`["agent"]`), "version": 1})
	}
	apply(tenancy.Scope{TenantID: scope.TenantID}, insert("tenants", "north", map[string]any{
		"name": "North", "version": 1, "derivation_key": []byte(`{}`),
	}), svc("git"))
	repo := func(key, path string) []store.Write {
		return []store.Write{
			insert("resources", key, map[string]any{"kind": "git", "metadata": []byte(`{}`), "version": 1}),
			insert("resource_bindings", "binding-"+key, map[string]any{
				"resource_id": key, "service_id": "git", "version": 3,
				"origins": []byte(`["https://git.example"]`), "operations": []byte(`["git.read","git.ref.update"]`),
				"reportable_events": []byte(`["git.ref.updated"]`),
				"metadata":          []byte(`{"kind":"git","repository":"` + path + `","default_branch":"main"}`),
			}),
		}
	}
	for _, s := range []tenancy.Scope{scope, sibling} {
		key := string(s.ProjectID)
		apply(s, insert("projects", key, map[string]any{"name": key, "version": 1}),
			insert("memberships", "member-"+key, map[string]any{"principal_id": "admin", "version": 1, "roles": []byte(`["admin"]`)}))
	}
	apply(sibling, repo("git-private", "other/private")...)
	apply(scope, repo("git-admin", "admin")...)
	apply(scope, repo("git-cart", "shop/cart")...)
	defs, inspect := defaultsPipelines(t)
	apply(scope, defs...)
	apply(scope, svc("agent-a"), svc("agent-b"),
		insert("threads", "thread", map[string]any{"title": "Cart", "initiator_id": "alice", "content_version": 1, "lifecycle_version": 1,
			"state": "open", "metadata": []byte(`{}`), "inputs": []byte(`{"delivery_only":"do not reuse"}`)}))
	clock := &defaultsClock{}
	adapter, err := identityunits.New(identityunits.Config{Executor: db, Scanner: db, Clock: clock})
	must(t, err)
	admin, err := tenancyadmin.NewService(tenancyadmin.Config{
		Clock: clock, IDs: clock, TenantCreate: adapter, TenantKeyRotation: adapter, ProjectCreate: adapter, ProjectUpdate: adapter,
		MembershipGrant: adapter, MembershipRevoke: adapter, MembershipQuery: adapter, InspectCoding: inspect,
	})
	must(t, err)
	actor := identity.Principal{ID: "admin", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleAdmin}, Enabled: true}
	resolver := selection.Resolver{Reader: adapter, Inspect: inspect}
	resolve := func(req selection.Request) selection.Result {
		t.Helper()
		got, err := resolver.Resolve(ctx, actor, scope, req)
		must(t, err)
		return got
	}
	checkGuard := func(result selection.Result, want fault.Class) {
		t.Helper()
		var u store.Unit
		must(t, result.Guard(&u))
		_, err := db.Execute(ctx, scope, u)
		if want == "" {
			must(t, err)
		} else {
			requireClass(t, err, want)
		}
	}
	change := func(key string, version uint64, d *tenancy.CodingDefaults) (api.CodingDefaultsResult, error) {
		body, err := json.Marshal(d)
		if err != nil {
			return api.CodingDefaultsResult{}, err
		}
		return admin.ChangeCodingDefaults(ctx, tenancyadmin.CodingDefaultsCommand{Actor: actor, Scope: scope, ExpectedVersion: version,
			Next: d, CallerKey: key, Content: receipt.Content{MediaType: api.MediaType, Bytes: body}})
	}
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{})
	requireReason(t, err, "missing_defaults")
	for _, kind := range []identity.PrincipalKind{identity.KindHuman, identity.KindService} {
		_, err := resolver.Resolve(ctx, identity.Principal{Kind: kind, ID: "operator", Enabled: true,
			Scope: scope, Roles: []tenancy.Role{tenancy.RoleOperator}}, scope, selection.Request{PipelineID: "container"})
		requireClass(t, err, fault.Forbidden)
	}
	explicit := resolve(selection.Request{PipelineID: "container"})
	if explicit.Repository != "shop/cart" || explicit.RepositoryResourceID != "git-cart" || explicit.TargetRef != "refs/heads/main" {
		t.Fatalf("wrong sole Git binding or branch fallback: %+v", explicit)
	}
	d := tenancy.CodingDefaults{DefaultCodingPipelineID: "service", DefaultRepositoryResourceID: "git-cart",
		DefaultAgentServiceID: "agent-a", DefaultTargetRef: "refs/heads/stable"}
	for _, name := range []string{"verify", "delivery"} {
		_, err = change("set", 1, &tenancy.CodingDefaults{DefaultCodingPipelineID: name})
		requireReason(t, err, "ineligible_pipeline")
	}
	for _, key := range []string{"git-private", "cart"} {
		bad := d
		bad.DefaultRepositoryResourceID = key
		_, err = change("set", 1, &bad)
		requireClass(t, err, fault.NotFound)
		_, err = resolver.Resolve(ctx, actor, scope, selection.Request{PipelineID: "container", RepositoryResourceID: key})
		requireClass(t, err, fault.NotFound)
	}
	bad := d
	bad.DefaultAgentServiceID = "agent-b"
	_, err = change("set", 1, &bad)
	requireReason(t, err, "invalid_field")
	written, err := change("set", 1, &d)
	must(t, err)
	if written.CodingDefaultsVersion != 2 || written.CodingDefaults == nil || *written.CodingDefaults != api.CodingDefaults(d) {
		t.Fatalf("set returned %+v", written)
	}
	checkGuard(explicit, fault.VersionConflict)
	b := resolve(selection.Request{PipelineID: "container", Inputs: map[id.InputKey]string{"suite": "integration"}})
	if b.Policy.ProducerServiceID != "" || b.Inputs["suite"] != "integration" || b.TargetRef != d.DefaultTargetRef {
		t.Fatalf("explicit selection %+v", b)
	}
	a := resolve(selection.Request{})
	if a.Definition.ID != "service" || len(a.Inputs) != 0 || a.DefaultsVersion != 2 || a.AgentVersion != 1 || a.Binding.Values["id"] != "binding-git-cart" {
		t.Fatalf("default inherited prior inputs or selection: %+v", a)
	}
	checkGuard(a, "")
	// IDs and versions can be reused after deletion. Vary exactly one
	// authority-bearing fact, keeping the row identity and version fixed.
	replace := func(row store.Write) {
		t.Helper()
		apply(scope, store.Write{Table: row.Table, ID: row.ID, Delete: true, ExpectVersion: 1})
		apply(scope, row)
	}
	member := func(principal, roles string) store.Write {
		return insert("memberships", "member-shop", map[string]any{
			"principal_id": principal, "roles": []byte(roles), "version": 1,
		})
	}
	for _, changed := range []store.Write{member("mallory", `["admin"]`), member("admin", `["viewer"]`)} {
		replace(changed)
		checkGuard(a, fault.VersionConflict)
		replace(member("admin", `["admin"]`))
	}
	for _, field := range []string{"roles", "capabilities"} {
		producer := svc("agent-a")
		if field == "roles" {
			producer.Values[field] = []byte(`["viewer"]`)
		} else {
			producer.Values[field] = []byte(`[]`)
		}
		replace(producer)
		checkGuard(a, fault.VersionConflict)
		replace(svc("agent-a"))
	}
	serviceActor := identity.Principal{ID: "starter", Kind: identity.KindService, Scope: scope,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}
	starter := svc("starter")
	starter.Values["roles"] = []byte(`["engineer"]`)
	apply(scope, starter)
	start, err := resolver.Resolve(ctx, serviceActor, scope, selection.Request{})
	must(t, err)
	checkGuard(start, "")
	replace(svc("starter"))
	checkGuard(start, fault.VersionConflict)
	starter.Values["capabilities"] = []byte(`[]`)
	replace(starter)
	checkGuard(start, fault.VersionConflict)
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{PipelineID: "container", AgentServiceID: "agent-a"})
	requireReason(t, err, "invalid_field")
	_, err = change("stale", 1, nil)
	requireReason(t, err, "selection_changed")

	// Establish a relational binding without starting an execution. Later
	// settings cannot retarget it, even when a caller repeats the same ID.
	fence := store.CodingFence{ThreadID: "thread", Binding: a.Binding, Pin: coding.Pin{
		RepositoryResourceID: a.RepositoryResourceID, RepositoryBindingVersion: 3, Repository: a.Repository,
		TargetRef: a.TargetRef, WorkRef: "refs/heads/work/thread", WorkRefUnborn: true, BaseCommit: strings.Repeat("a", 40),
	}}
	var bind store.Unit
	must(t, fence.Bind(&bind))
	_, err = db.Execute(ctx, scope, bind)
	must(t, err)
	fence, err = readers.ReadCodingFence(ctx, db, scope, "thread")
	must(t, err)
	_, err = change("replace", 2, &tenancy.CodingDefaults{DefaultCodingPipelineID: "container"})
	must(t, err)
	checkGuard(a, fault.VersionConflict)
	sole := resolve(selection.Request{})
	apply(scope, repo("git-shop", "shop")...)
	checkGuard(sole, fault.VersionConflict)
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{})
	requireReason(t, err, "ambiguous_repository")
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{Bound: &fence, RepositoryResourceID: "git-cart"})
	requireReason(t, err, "invalid_field")
	actual := resolve(selection.Request{Bound: &fence})
	if actual.Definition.ID != "container" || actual.TargetRef != d.DefaultTargetRef || actual.Repository != "shop/cart" || actual.AgentVersion != 0 {
		t.Fatalf("rebound or sticky agent: %+v", actual)
	}
	pinned := resolve(selection.Request{Bound: &fence, PipelineID: "container"})
	if pinned.DefaultsVersion != 0 {
		t.Fatal("fully explicit bound selection consulted configuration")
	}
	_, err = change("restore", 3, &d)
	must(t, err)
	checkGuard(pinned, "")
	// A definition edit, binding edit, service disable or grant revocation
	// after observation invalidates the exact unit used by admission.
	observed := resolve(selection.Request{})
	hash := sha256.Sum256(observed.Definition.YAML)
	apply(scope, store.Write{Table: "pipelines", ID: "service", ExpectVersion: 1,
		Values: map[string]any{"yaml": observed.Definition.YAML, "yaml_sha256": hash[:]}})
	checkGuard(observed, fault.VersionConflict)
	observed = resolve(selection.Request{})
	apply(scope, store.Write{Table: "resource_bindings", ID: "binding-git-cart", ExpectVersion: 3,
		Values: map[string]any{"metadata": []byte(`{"repository":"shop/other","default_branch":"main"}`)}})
	checkGuard(observed, fault.VersionConflict)
	_, err = readers.ReadCodingFence(ctx, db, scope, "thread")
	requireClass(t, err, fault.VersionConflict)
	observed = resolve(selection.Request{})
	apply(scope, store.Write{Table: "services", ID: "agent-a", ExpectVersion: 1, Values: map[string]any{"capabilities": []byte(`[]`)}})
	checkGuard(observed, fault.VersionConflict)
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{})
	requireReason(t, err, "ineligible_pipeline")
	apply(scope, store.Write{Table: "services", ID: "agent-a", ExpectVersion: 2, Values: map[string]any{
		"capabilities": []byte(`["agent"]`), "state": "disabled",
	}})
	checkGuard(observed, fault.VersionConflict)
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{})
	requireReason(t, err, "ineligible_pipeline")
	_, err = change("disabled", 4, &d)
	requireReason(t, err, "ineligible_pipeline")
	apply(scope, store.Write{Table: "pipelines", ID: "service", ExpectVersion: 2, Delete: true})
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{})
	requireClass(t, err, fault.NotFound)
	cleared, err := change("clear", 4, nil)
	must(t, err)
	if cleared.CodingDefaults != nil || cleared.CodingDefaultsVersion != 5 {
		t.Fatalf("unexpected clear: %+v", cleared)
	}
	// Both contenders reach the write boundary on the same observed version.
	// The loser must leave neither its values nor a receipt, audit or event.
	var barrier sync.WaitGroup
	barrier.Add(2)
	racing, err := tenancyadmin.NewService(tenancyadmin.Config{
		Clock: clock, IDs: clock, TenantCreate: adapter, TenantKeyRotation: adapter, ProjectCreate: adapter, ProjectUpdate: adapter,
		MembershipGrant: adapter, MembershipRevoke: adapter, MembershipQuery: adapter,
		InspectCoding: func(raw []byte) (selection.Policy, error) {
			barrier.Done()
			barrier.Wait()
			return inspect(raw)
		},
	})
	must(t, err)
	admin = racing
	type outcome struct {
		result api.CodingDefaultsResult
		err    error
	}
	results := make(chan outcome, 2)
	for _, target := range []string{"release", "develop"} {
		go func() {
			v, err := change(target, 5, &tenancy.CodingDefaults{DefaultCodingPipelineID: "container", DefaultTargetRef: "refs/heads/" + target})
			results <- outcome{v, err}
		}()
	}
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	must(t, winner.err)
	requireClass(t, loser.err, fault.VersionConflict)
	if winner.result.CodingDefaultsVersion != 6 {
		t.Fatalf("wrong winning version: %+v", winner.result)
	}
	observed = resolve(selection.Request{PipelineID: "container", RepositoryResourceID: "git-shop", TargetRef: "refs/heads/dev"})
	apply(scope, store.Write{Table: "memberships", ID: "member-shop", ExpectVersion: 1, Values: map[string]any{"roles": []byte(`["viewer"]`)}})
	checkGuard(observed, fault.VersionConflict)
	_, err = resolver.Resolve(ctx, actor, scope, selection.Request{PipelineID: "container"})
	requireClass(t, err, fault.Forbidden)
	_, err = change("revoked", 6, nil)
	requireClass(t, err, fault.Forbidden)
	view, err := admin.ReadCodingDefaults(ctx, actor, scope)
	must(t, err)
	if !reflect.DeepEqual(view, winner.result) {
		t.Fatalf("revocation changed defaults: %+v", view)
	}
	verifyDefaultsFacts(ctx, t, db, written)
}

func verifyDefaultsFacts(ctx context.Context, t *testing.T, db backend, written api.CodingDefaultsResult) {
	t.Helper()
	for table, count := range map[string]int{"receipts": 5, "audit": 5, "events": 5, "executions": 0} {
		page, err := db.Query(ctx, scope, store.ScanQuery{Table: table, Limit: 10})
		must(t, err)
		if len(page.Rows) != count {
			t.Fatalf("%s: got %d, expected %d committed facts", table, len(page.Rows), count)
		}
	}
	lookup, err := readers.NewReceiptLookup(db)
	must(t, err)
	record, found, err := lookup.Lookup(ctx, receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID,
		PrincipalID: "admin", Operation: api.OperationCodingDefaultsSet, CallerKey: "set"})
	must(t, err)
	var got api.CodingDefaultsResult
	if !found || json.Unmarshal(record.Result, &got) != nil || !reflect.DeepEqual(got, written) {
		t.Fatalf("original result after edits: %+v", got)
	}
}
