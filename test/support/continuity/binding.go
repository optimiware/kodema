package continuity

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

// RunBindingIdentity tests replacement both before observation and in the
// observation-to-commit gap. Every replacement has the same resource, path
// and version as the original; each changes only the indicated fact.
func RunBindingIdentity(t *testing.T, db backend) {
	t.Helper()
	ctx := t.Context()
	seed(t, db, 1)
	execute := func(t *testing.T, w store.Write) {
		t.Helper()
		_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{w}})
		must(t, err)
	}
	read := func(t *testing.T, key string) store.Row {
		t.Helper()
		row, err := db.Read(ctx, scope, "resource_bindings", key)
		must(t, err)
		return row
	}
	load := func() store.CodingFence {
		t.Helper()
		f, err := readers.ReadCodingFence(ctx, db, scope, "t1")
		must(t, err)
		return f
	}
	tasks, err := work.NewTask(db, db)
	must(t, err)
	f := store.CodingFence{ThreadID: "t1", Binding: read(t, "binding-shop"),
		Pin: coding.Pin{RepositoryResourceID: "git-shop", RepositoryBindingVersion: 1, Repository: "shop/cart",
			TargetRef: "refs/heads/main", BaseCommit: strings.Repeat("a", 40), WorkRef: "refs/heads/work/t1", WorkRefUnborn: true}}
	var bind, adopt store.Unit
	must(t, f.Bind(&bind))
	_, err = db.Execute(ctx, scope, bind)
	must(t, err)
	if _, err := load().Adopt(&adopt, 1, "alice", strings.Repeat("1", 40), at); err != nil {
		t.Fatal(err)
	}
	_, err = db.Execute(ctx, scope, adopt)
	must(t, err)
	original := load()
	checkRetained := func(t *testing.T) {
		t.Helper()
		v, err := tasks.Get(ctx, scope, "t1")
		must(t, err)
		if !reflect.DeepEqual(v.Pin, original.Pin) || v.LifecycleVersion != 2 || v.WorkRevision != 1 || v.WorkCommit != strings.Repeat("1", 40) {
			t.Fatalf("replacement changed or hid recorded work: %+v", v)
		}
	}
	wire, err := json.Marshal(original.Pin)
	must(t, err)
	var public coding.Pin
	must(t, json.Unmarshal(wire, &public))
	if public.RepositoryBindingID != "" || public.RepositoryBindingSHA256 != ([32]byte{}) || strings.Contains(string(wire), "binding-shop") {
		t.Fatalf("wire exposes internal binding identity: %s", wire)
	}
	untrusted := original
	untrusted.Pin = public
	requireClass(t, untrusted.ValidateBinding(), fault.VersionConflict)
	// Re-encoding JSONB or returning a different time zone is not a change.
	equivalent := original
	equivalent.Binding = read(t, "binding-shop")
	equivalent.Binding.Values["metadata"] = []byte(`{ "repository" : "shop/cart" }`)
	equivalent.Binding.Values["created_at"] = at.In(time.FixedZone("local", 3600))
	must(t, equivalent.ValidateBinding())

	registration := func(key, service string) store.Write {
		return insert("resource_bindings", key, map[string]any{
			"resource_id": "git-shop", "service_id": service, "version": 1,
			"metadata": []byte(`{"repository":"shop/cart"}`), "origins": []byte(`[]`),
			"operations": []byte(`["git.read"]`), "reportable_events": []byte(`[]`),
		})
	}
	remove := func(t *testing.T, key string) {
		t.Helper()
		execute(t, store.Write{Table: "resource_bindings", ID: key, Delete: true, ExpectVersion: 1})
	}
	execute(t, registration("second", "unassigned"))
	sibling := original
	sibling.Binding = read(t, "second")
	requireClass(t, sibling.ValidateBinding(), fault.VersionConflict)
	requireClass(t, sibling.Guard(&store.Unit{}), fault.VersionConflict)
	if current := load(); current.Binding.Values["id"] != "binding-shop" {
		t.Fatal("another binding captured the resource")
	}
	var pending, pendingBind store.Unit
	if _, err := original.Adopt(&pending, 2, "bob", strings.Repeat("2", 40), at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	f.ThreadID, f.Pin.WorkRef = "other-thread", "refs/heads/work/other-thread"
	must(t, f.Bind(&pendingBind))
	remove(t, "binding-shop")
	_, err = readers.ReadCodingFence(ctx, db, scope, "t1")
	requireClass(t, err, fault.NotFound)
	checkRetained(t)
	remove(t, "second")
	for _, replacement := range []struct {
		column string
		value  any
	}{
		{"service_id", "unassigned"},
		{"origins", []byte(`["https://changed.example"]`)},
		{"created_at", at.Add(time.Second)},
		{"operations", []byte(`["git.ref.update"]`)},
		{"reportable_events", []byte(`["git.ref.updated"]`)},
		{"metadata", []byte(`{"repository":"shop/cart","kind":"git"}`)},
	} {
		t.Run("same-version-"+replacement.column, func(t *testing.T) {
			w := registration("binding-shop", "agent-shop")
			w.Values[replacement.column] = replacement.value
			execute(t, w)
			defer remove(t, "binding-shop")
			_, err := readers.ReadCodingFence(ctx, db, scope, "t1")
			requireClass(t, err, fault.VersionConflict)
			reselected := original
			reselected.Binding = read(t, "binding-shop")
			requireClass(t, reselected.Guard(&store.Unit{}), fault.VersionConflict)
			_, err = db.Execute(ctx, scope, pending)
			requireClass(t, err, fault.VersionConflict)
			_, err = db.Execute(ctx, scope, pendingBind)
			requireClass(t, err, fault.VersionConflict)
			checkRetained(t)
		})
	}
}
