package readers_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type liveCodingGit struct {
	service         string
	calls, finishes int
	q               api.GitObservationRequest
	err, cleanupErr error
}

func (g *liveCodingGit) DefaultServiceID(id.TenantID) string { return g.service }
func (g *liveCodingGit) ObserveGit(_ context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.q = q
	g.calls++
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
	principals, err := identitystore.New(identitystore.Config{Executor: db, Scanner: db, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	binding, err := db.Read(ctx, scope, "resource_bindings", "binding")
	if err != nil {
		t.Fatal(err)
	}
	req := observation.Request{Scope: scope, ThreadID: "t1",
		Actor: identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Enabled: true, Roles: []tenancy.Role{tenancy.RoleAdmin}},
		First: &observation.FirstBinding{Binding: binding, TargetRef: "refs/heads/main"}}
	live := &liveCodingGit{service: "git"}
	g := readers.CodingGit{DB: db, Scanner: db, Principals: principals, Now: clock.Now}
	refuse := func(q observation.Request) {
		t.Helper()
		if err := g.WithObservation(ctx, q, func(observation.GitObservation) error { t.Fatal("unexpected decision"); return nil }); err == nil {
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
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	decisions := 0
	err = g.WithObservation(ctx, req, func(obs observation.GitObservation) error {
		decisions++
		if live.calls != 2 || live.finishes != 1 || !live.q.FenceReceives || !slices.Equal(live.q.Roles, []string{"engineer"}) || live.q.Actor.ID != "bob" ||
			obs.WorkTip != "" || obs.TargetTip != strings.Repeat("a", 40) || obs.Fence.Pin.BaseCommit != obs.TargetTip {
			t.Fatalf("unexpected observation: %+v %+v", live, obs)
		}
		cancel()
		return nil
	})
	if err != nil || cleanup != live.cleanupErr || live.finishes != 2 || decisions != 1 {
		t.Fatalf("cleanup changed outcome: %v %v %+v", err, cleanup, live)
	}
}
