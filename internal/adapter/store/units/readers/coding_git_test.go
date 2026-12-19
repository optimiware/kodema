package readers_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type liveCodingGit struct {
	service         string
	calls, finishes int
	q               api.GitObservationRequest
	err, cleanupErr error
	during          func()
}

type changingGrantScanner struct {
	store.Scanner
	change func()
}

type confirmingStore struct {
	store.Executor
	after func()
}

func (s confirmingStore) Execute(ctx context.Context, scope tenancy.Scope, u store.Unit) (store.UnitResult, error) {
	res, err := s.Executor.Execute(ctx, scope, u)
	s.after()
	return res, err
}

func (r changingGrantScanner) Query(ctx context.Context, scope tenancy.Scope, q store.ScanQuery) (store.QueryPage, error) {
	page, err := r.Scanner.Query(ctx, scope, q)
	if q.Table == "memberships" && q.Equals["principal_id"] == "bob" && scope.TenantScoped() {
		r.change()
	}
	return page, err
}

func (g *liveCodingGit) DefaultServiceID(id.TenantID) string { return g.service }
func (g *liveCodingGit) ObserveGit(_ context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.q = q
	g.calls++
	if g.during != nil {
		g.during()
	}
	return api.GitObservationResult{GitObservationRequest: q, Retained: true, ObjectFormat: "sha1",
		TargetCommit: strings.Repeat("a", 40)}, g.err
}
func (g *liveCodingGit) KeepGit(ctx context.Context, q api.GitKeepRequest) error {
	if ctx.Err() != nil || g.q.GuardID != q.GuardID || q.Operation != api.GitFinishObservation || g.q.GitRepository != q.GitRepository {
		return errors.New("incorrect guard cleanup")
	}
	g.finishes++
	return g.cleanupErr
}

func TestCodingGitChecksSelectedRowAndCurrentPrincipalBeforeLiveAccess(t *testing.T) {
	ctx := t.Context()
	db := newStore()
	scope := testScope()
	seedGitBindingWithMetadata(t, db, scope, "binding", "git-cart", "git", []string{"git.read", "git.ref.update"},
		[]string{"git.ref.updated"}, map[string]string{"repository": "shop/cart"})
	seedService(t, db, scope, "git", 1, []tenancy.Role{}, nil)
	seedService(t, db, tenancy.Scope{TenantID: scope.TenantID}, "tenant-service", 1, []tenancy.Role{}, nil)
	seedMembership(t, db, scope, "member", "bob", 1, tenancy.RoleEngineer)
	commitVerifiedGitRefUpdated(t, db, scope, "event", "git-cart", "refs/heads/main", "", strings.Repeat("b", 40), false, "")
	clock := serviceClock{}
	binding, err := db.Read(ctx, scope, "resource_bindings", "binding")
	if err != nil {
		t.Fatal(err)
	}
	req := observation.Request{Scope: scope, ThreadID: "t1",
		Actor: identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Enabled: true, Roles: []tenancy.Role{tenancy.RoleAdmin}},
		First: &observation.FirstBinding{Binding: binding, TargetRef: "refs/heads/main"}}
	live := &liveCodingGit{service: "git"}
	g := readers.CodingGit{DB: db, Scanner: db, Now: clock.Now}
	refuse := func(q observation.Request) {
		t.Helper()
		if err := g.WithObservation(ctx, q, func(observation.GitObservation) (observation.Outcome, error) {
			t.Fatal("unexpected decision")
			return observation.Uncertain, nil
		}); err == nil {
			t.Fatal("unsafe Git observation accepted")
		}
	}
	refuse(req) // even with a committed verified event
	g.Live = live
	foreign := req
	foreign.Actor.Scope = otherScope()
	refuse(foreign)
	expired := req
	expired.Actor = req.Actor.WithVerifiedExpiry(testNow)
	refuse(expired)
	missing := req
	missing.Actor.ID = "revoked"
	refuse(missing)
	wrongKind := req
	wrongKind.Actor.Kind, wrongKind.Actor.Roles = identity.KindService, nil
	refuse(wrongKind)
	tenantService := wrongKind
	tenantService.Actor.ID = "tenant-service"
	refuse(tenantService)
	live.service = "other-git"
	refuse(req)
	live.service = "git"
	tampered, _ := db.Read(ctx, scope, "resource_bindings", "binding")
	tampered.Values["origins"] = []byte(`["https://redirect.example"]`)
	replaced := req
	replaced.First = &observation.FirstBinding{Binding: tampered, TargetRef: req.First.TargetRef}
	refuse(replaced)
	if live.calls != 0 || live.finishes != 0 {
		t.Fatal("unauthorized lookup reached Git")
	}
	live.err = fault.New(fault.DependencyUnavailable, "offline")
	refuse(req)
	if live.calls != 1 || live.finishes != 1 {
		t.Fatal("lost response did not trigger scoped cleanup")
	}
	live.err, live.cleanupErr = nil, errors.New("cleanup failed")
	var cleanup error
	g.CleanupFailure = func(err error) { cleanup = err }
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	decisions := 0
	err = g.WithObservation(ctx, req, func(obs observation.GitObservation) (observation.Outcome, error) {
		decisions++
		if live.calls != 2 || live.finishes != 1 || !live.q.FenceReceives || !slices.Equal(live.q.Roles, []string{"engineer"}) || live.q.Actor.ID != "bob" ||
			obs.WorkTip != "" || obs.TargetTip != strings.Repeat("a", 40) || obs.Fence.Pin.BaseCommit != obs.TargetTip {
			t.Fatalf("unexpected observation: %+v %+v", live, obs)
		}
		cancel()
		return observation.Committed, nil
	})
	if err != nil || cleanup != live.cleanupErr || live.finishes != 2 || decisions != 1 {
		t.Fatalf("cleanup changed outcome: %v %v %+v", err, cleanup, live)
	}
	ctx = parent
	live.cleanupErr = nil
	rollback := errors.New("rolled back")
	if err := g.WithObservation(ctx, req, func(observation.GitObservation) (observation.Outcome, error) {
		return observation.RolledBack, rollback
	}); err != rollback || live.finishes != 3 {
		t.Fatalf("rollback did not release: %v", err)
	}
	err = g.WithObservation(ctx, req, func(observation.GitObservation) (observation.Outcome, error) {
		return observation.Uncertain, context.DeadlineExceeded
	})
	if class, _ := fault.ClassOf(err); class != fault.UncertainExternalEffect || live.finishes != 3 {
		t.Fatalf("lost reply released guard: %v", err)
	}
	func() {
		defer func() {
			if recover() == nil || live.finishes != 3 {
				t.Fatal("panic released guard or was swallowed")
			}
		}()
		_ = g.WithObservation(ctx, req, func(observation.GitObservation) (observation.Outcome, error) { panic("commit status unknown") })
	}()
	// Adding a previously absent grant changes the union even when it adds
	// no effective role. This must conflict before disclosing the Git facts.
	live.during = func() {
		seedMembership(t, db, tenancy.Scope{TenantID: scope.TenantID}, "wide", "bob", 1, tenancy.RoleEngineer)
	}
	refuse(req)
	live.during = nil
	if live.finishes != 4 {
		t.Fatal("grant race did not release pre-decision guard")
	}
	err = g.WithObservation(ctx, req, func(o observation.GitObservation) (observation.Outcome, error) {
		var u store.Unit
		if err := o.GuardAuthority(&u); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{{Table: "memberships", ID: "member", ExpectVersion: 1, Values: map[string]any{"roles": []byte(`["viewer"]`)}}}}); err != nil {
			t.Fatal(err)
		}
		_, err := db.Execute(ctx, scope, u)
		if err == nil {
			t.Fatal("final authority guards accepted changed grant")
		}
		return observation.RolledBack, err
	})
	if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("grant conflict: %v", err)
	}
	calls := live.calls
	// A revoked tenant role read just before the project grant would
	// otherwise be sent to Git as part of an impossible current union.
	g.Scanner = changingGrantScanner{db, func() {
		_, err := db.Execute(ctx, tenancy.Scope{TenantID: scope.TenantID}, store.Unit{Writes: []store.Write{{
			Table: "memberships", ID: "wide", ExpectVersion: 1, Values: map[string]any{"roles": []byte(`["viewer"]`)},
		}}})
		if err != nil {
			t.Fatal(err)
		}
	}}
	refuse(req)
	if live.calls != calls {
		t.Fatal("torn grant reached Git")
	}
	// A same-version enforcer rewrite during the Git call must fail the
	// second confirmation, even when the caller's grants are unchanged.
	g.Scanner = db
	live.during = func() {
		_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{
			{Table: "services", ID: "git", Delete: true, ExpectVersion: 1},
		}})
		if err != nil {
			t.Fatal(err)
		}
		seedService(t, db, scope, "git", 1, []tenancy.Role{tenancy.RoleViewer}, nil)
	}
	refuse(req)
	if live.calls != calls+1 {
		t.Fatal("enforcer race did not reach live observation")
	}
}

func TestCodingGitRechecksBeforeDisclosingRefusals(t *testing.T) {
	for _, kind := range []fault.Class{fault.NotFound, fault.VersionConflict, fault.DependencyUnavailable} {
		t.Run(string(kind), func(t *testing.T) {
			db := newStore()
			scope := testScope()
			seedGitBindingWithMetadata(t, db, scope, "binding", "git-cart", "git", []string{"git.read"}, []string{}, map[string]string{"repository": "shop/cart"})
			seedService(t, db, scope, "git", 1, []tenancy.Role{}, nil)
			seedMembership(t, db, scope, "member", "alice", 1, tenancy.RoleEngineer)
			binding, err := db.Read(t.Context(), scope, "resource_bindings", "binding")
			if err != nil {
				t.Fatal(err)
			}
			req := observation.Request{Scope: scope, ThreadID: "t1", Actor: identity.Principal{ID: "alice", Scope: scope, Kind: identity.KindHuman, Enabled: true},
				First: &observation.FirstBinding{Binding: binding, TargetRef: "refs/heads/main"}}
			now := testNow
			live := &liveCodingGit{service: "git", err: fault.New(kind, "protected Git result")}
			g := readers.CodingGit{DB: db, Scanner: db, Now: func() time.Time { return now }, Live: live}
			decide := func(observation.GitObservation) (observation.Outcome, error) {
				t.Fatal("refusal reached decision")
				return observation.Uncertain, nil
			}
			if err := g.WithObservation(t.Context(), req, decide); err != live.err {
				t.Fatalf("authorized refusal: %v", err)
			}
			req.Actor = req.Actor.WithVerifiedExpiry(now.Add(time.Second))
			confirmations := 0
			g.DB = confirmingStore{db, func() {
				confirmations++
				if confirmations == 2 {
					now = now.Add(time.Second)
				}
			}}
			if err := g.WithObservation(t.Context(), req, decide); !isClass(err, fault.Forbidden) || live.calls != 2 {
				t.Fatalf("expired during confirmation: %v", err)
			}
			g.DB = db
			req.Actor = req.Actor.WithVerifiedExpiry(time.Time{})
			live.during = func() {
				_, err := db.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{{Table: "memberships", ID: "member", ExpectVersion: 1, Delete: true}}})
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := g.WithObservation(t.Context(), req, decide); err == nil || err == live.err || strings.Contains(err.Error(), "protected Git result") || live.finishes != 3 {
				t.Fatalf("revoked actor learned worker outcome: %v", err)
			}
		})
	}
}
