package authrow_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

func TestExecutionGrantAndCredentialFence(t *testing.T) {
	ctx := t.Context()
	db := memory.NewWithClock(time.Now)
	scope := tenancy.Scope{TenantID: "acme", ProjectID: "cart"}
	nonce := bytes.Repeat([]byte{1}, 32)
	_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{{
		Table: "executions", ID: "run", Insert: true, Values: map[string]any{
			"principal_id": "worker", "state": "running", "version": int64(1),
			"yaml_sha256": make([]byte, 32), "snapshot": []byte(`{}`), "created_at": time.Now().UTC(),
			"token_nonce": nonce, "token_expires_at": time.Now().Add(time.Hour),
		},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	read := authorize.AuthorityRead{Scope: scope, PrincipalID: "worker", Check: authorize.CheckMembership,
		Required: authorize.Requires{Execution: authorize.ExecOwnThreadAsk}}
	if _, err := authrow.Locks(ctx, db, db, read, authrow.RegistryPermission); err != nil {
		t.Fatal(err)
	}
	if _, err := authrow.Locks(ctx, db, db, read, authrow.RefuseExecution); err == nil {
		t.Fatal("execution permission became a membership role")
	}
	read.Check = authorize.CheckPrincipalEnabled
	locks, err := authrow.Locks(ctx, db, db, read, authrow.SeparateExecutionGuards)
	if err != nil {
		t.Fatal(err)
	}
	update := func(version uint64, value []byte) {
		t.Helper()
		_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{{
			Table: "executions", ID: "run", ExpectVersion: version, Values: map[string]any{"token_nonce": value},
		}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	update(1, nonce)
	if _, err := db.Execute(ctx, scope, store.Unit{Locks: locks}); err != nil {
		t.Fatalf("routine progress invalidated the credential: %v", err)
	}
	update(2, bytes.Repeat([]byte{2}, 32))
	_, err = db.Execute(ctx, scope, store.Unit{Locks: locks})
	if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("rotation did not invalidate the observation: %v", err)
	}
}

func TestAmbiguousActorCannotAcquireGrant(t *testing.T) {
	ctx := t.Context()
	db := memory.NewWithClock(time.Now)
	scope := tenancy.Scope{TenantID: "acme", ProjectID: "cart"}
	_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{
		{Table: "memberships", ID: "human", Insert: true, Values: map[string]any{"principal_id": "shared", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": time.Now()}},
		{Table: "services", ID: "shared", Insert: true, Values: map[string]any{"name": "shared", "state": "enabled", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": time.Now()}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	read := authorize.AuthorityRead{Scope: scope, PrincipalID: "shared", Required: authorize.Requires{AnyEnabledService: true}}
	if _, _, err := authrow.GitPrincipal(ctx, db, db, scope, "shared"); err == nil {
		t.Fatal("ambiguous principal authorized for Git")
	}
	for _, check := range []authorize.AuthorityCheck{authorize.CheckMembership, authorize.CheckServiceEnabled, authorize.CheckPrincipalEnabled} {
		read.Check = check
		if _, err := authrow.Locks(ctx, db, db, read, authrow.RegistryPermission); err == nil {
			t.Fatalf("ambiguous actor passed %s", check)
		}
	}
	read.Check, read.PrincipalID, read.TargetID = authorize.CheckServiceEnabled, "admin", "shared"
	fact, locks, err := authrow.Grant(ctx, db, db, read, authrow.RegistryPermission)
	if err != nil || !fact.Allowed || fact.PrincipalID != "admin" || len(locks) != 1 || locks[0].IDs[0] != "shared" {
		t.Fatalf("target service confused with caller: %+v %+v %v", fact, locks, err)
	}
}

// A project grant can change while the tenant grant still authorizes the
// operation. Neither a matching role nor a reused version permits stale work.
func TestGrantPreservesBothObservations(t *testing.T) {
	ctx := t.Context()
	tenant := tenancy.Scope{TenantID: "acme"}
	project := tenancy.Scope{TenantID: "acme", ProjectID: "cart"}
	read := authorize.AuthorityRead{
		Check: authorize.CheckMembership, PrincipalID: "bob", Scope: project,
		Required: authorize.Requires{HumanRoles: []tenancy.Role{tenancy.RoleEngineer}},
	}
	for _, policy := range []authrow.ExecutionPolicy{authrow.RefuseExecution, authrow.RegistryPermission, authrow.SeparateExecutionGuards} {
		db := memory.NewWithClock(time.Now)
		write := func(scope tenancy.Scope, w store.Write) {
			t.Helper()
			w.Table = "memberships"
			if _, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{w}}); err != nil {
				t.Fatal(err)
			}
		}
		insert := func(scope tenancy.Scope, key, role string, version int64) {
			write(scope, store.Write{ID: key, Insert: true, Values: map[string]any{
				"principal_id": "bob", "roles": []byte(`["` + role + `"]`), "version": version, "created_at": time.Now().UTC(),
			}})
		}
		conflict := func(err error) {
			t.Helper()
			if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
				t.Fatalf("policy %d: expected version_conflict, got %v", policy, err)
			}
		}
		insert(tenant, "tenant-grant", "engineer", 3)
		read.ExpectedVersion = 3
		locks, err := authrow.Locks(ctx, db, db, read, policy)
		if err != nil {
			t.Fatal(err)
		}
		insert(project, "project-grant", "viewer", 1)
		_, err = db.Execute(ctx, project, store.Unit{Locks: locks})
		conflict(err)
		_, err = authrow.Locks(ctx, db, db, read, policy)
		conflict(err)
		read.ExpectedVersion = 1
		locks, err = authrow.Locks(ctx, db, db, read, policy)
		if err != nil {
			t.Fatal(err)
		}
		write(project, store.Write{ID: "project-grant", Delete: true, ExpectVersion: 1})
		insert(project, "project-grant", "reviewer", 1)
		_, err = db.Execute(ctx, project, store.Unit{Locks: locks})
		conflict(err)
	}
}
