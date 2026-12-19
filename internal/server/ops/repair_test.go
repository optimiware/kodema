package opsapp_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/storetest"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type repairGit struct {
	tip          string
	fail         error
	omitGuard    bool
	observations []api.GitObservationRequest
	access       []api.GitObservationRequest
	duringAccess func()
	keeps        int
}

func (*repairGit) DefaultServiceID(id.TenantID) string                 { return "git" }
func (g *repairGit) KeepGit(context.Context, api.GitKeepRequest) error { g.keeps++; return nil }
func (g *repairGit) AuthorizeGitRepair(_ context.Context, q api.GitObservationRequest) error {
	g.access = append(g.access, q)
	if f := g.duringAccess; f != nil {
		g.duringAccess = nil
		f()
	}
	return g.fail
}
func (g *repairGit) ObserveGit(_ context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.observations = append(g.observations, q)
	if g.omitGuard {
		q.RecoveryRef = ""
	}
	return api.GitObservationResult{GitObservationRequest: q, Found: g.tip != "", Commit: g.tip, ObjectFormat: "sha1", Retained: true}, g.fail
}

type repairRace struct {
	store.Executor
	before    func()
	loseReply bool
}

func (s *repairRace) Execute(ctx context.Context, scope tenancy.Scope, u store.Unit) (store.UnitResult, error) {
	if u.Receipt == nil || u.Receipt.Key.Operation != api.OperationResetRevision {
		return s.Executor.Execute(ctx, scope, u)
	}
	if f := s.before; f != nil {
		s.before = nil
		f()
	}
	result, err := s.Executor.Execute(ctx, scope, u)
	if err == nil && s.loseReply {
		return store.UnitResult{}, errors.New("lost SQL acknowledgment")
	}
	return result, err
}

func TestRepairAtomicFencesAndAuthorizedReplay(t *testing.T) {
	for _, schedule := range []string{"offline", "missing-guard", "revoked", "writer", "repair", "lost", "recreated-binding", "unconfirmed", "waiting", "purged", "same-tip", "deleted-adopt", "stale-candidate", "stale-binding"} {
		t.Run(schedule, func(t *testing.T) {
			ws := &storetest.SeededWorkspace{Target: strings.Repeat("a", 40)}
			cfg := &thread.CodingAdmission{Workspace: ws}
			db := &repairRace{}
			h := newHarnessWithTaskStore(t, imageResolver{}, cfg, func(inner store.Executor) store.Executor { db.Executor = inner; return db })
			seedBuild(t, h)
			principals, err := identitystore.New(identitystore.Config{Executor: h.store, Scanner: h.store, Clock: fixedClock{}})
			if err != nil {
				t.Fatal(err)
			}
			g := &repairGit{tip: strings.Repeat("b", 40)}
			now := fixedNow
			cfg.RepairGit = &readers.CodingGit{DB: h.store, Scanner: h.store, Principals: principals, Live: g, Now: func() time.Time { return now }}
			cfg.Repairs = h.tasks
			scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
			call := func(op, key string, version uint64, body any) (api.Result, error) {
				return invokeMCP(t, h, "bob", runInvocation(t, op, key, version, body))
			}
			raw, err := call("thread.create_and_start", "start", 0, map[string]any{"project_id": testProject, "title": "Cart", "intent": "build", "instruction": "fix"})
			if err != nil {
				t.Fatal(err)
			}
			var first api.ThreadCreateAndStartResult
			decodeResult(t, raw, &first)
			task := id.ThreadID(first.ThreadID)
			read := func() thread.Thread {
				cur, err := h.tasks.Get(t.Context(), scope, task)
				if err != nil {
					t.Fatal(err)
				}
				return cur
			}
			if _, err := call("execution.cancel", "stop", 1, api.ExecutionCancelRequest{ExecutionID: first.ExecutionID}); err != nil {
				t.Fatal(err)
			}
			if schedule != "unconfirmed" {
				markCleanupCompleteForDecisionTest(t, h, scope, id.ExecutionID(first.ExecutionID))
			}
			write := func(w store.Write) {
				if _, err := h.store.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{w}}); err != nil {
					t.Fatal(err)
				}
			}
			if schedule == "waiting" || schedule == "purged" {
				values := map[string]any{"state": "waiting"}
				if schedule == "purged" {
					values = map[string]any{"purged_at": fixedNow}
				}
				write(store.Write{Table: "threads", ID: first.ThreadID, Expect: map[string]any{"state": "open"}, Values: values})
			}
			old := read()
			if old.WriterExecutionID != "" {
				t.Fatal("fixture still has a writer")
			}
			req := api.RevisionRepairRequest{ThreadID: first.ThreadID, RepositoryResourceID: old.RepositoryResourceID, RepositoryBindingVersion: old.RepositoryBindingVersion,
				WorkRef: old.WorkRef, ObservedWorkCommit: g.tip, Reason: "keep branch"}
			reset := func() (api.Result, error) {
				return call(api.OperationResetRevision, "repair", old.LifecycleVersion, req)
			}
			switch schedule {
			case "same-tip":
				g.tip = ""
				req.ObservedWorkCommit = ""
			case "deleted-adopt":
				req.ObservedWorkCommit = ""
				reset = func() (api.Result, error) {
					return call(api.OperationAdoptRevision, "repair", old.LifecycleVersion, req)
				}
			case "stale-candidate":
				req.ExpectedWorkCommit, req.ExpectedWorkRevision = ws.Target, 1
			case "stale-binding":
				req.RepositoryBindingVersion++
			case "offline":
				g.fail = fault.New(fault.DependencyUnavailable, "offline")
			case "missing-guard":
				g.omitGuard = true
			case "revoked":
				db.before = func() { write(store.Write{Table: "memberships", ID: "member-bob", Delete: true, ExpectVersion: 1}) }
			case "writer":
				db.before = func() {
					if _, err := call("thread.start", "competing", old.LifecycleVersion, map[string]any{"thread_id": first.ThreadID, "intent": "build", "instruction": "other"}); err != nil {
						t.Fatal(err)
					}
				}
			case "repair":
				db.before = func() {
					if _, err := call(api.OperationAdoptRevision, "other", old.LifecycleVersion, req); err != nil {
						t.Fatal(err)
					}
				}
			case "lost":
				db.loseReply = true
			}
			raw, err = reset()
			cur := read()
			if schedule == "recreated-binding" {
				if err != nil {
					t.Fatal(err)
				}
				// Same public ID, path, version and service, different
				// incarnation. The receipt must not authorize its replacement.
				binding, err := h.store.Read(t.Context(), scope, "resource_bindings", old.RepositoryBindingID)
				if err != nil {
					t.Fatal(err)
				}
				write(store.Write{Table: "resource_bindings", ID: old.RepositoryBindingID, Delete: true, ExpectVersion: old.RepositoryBindingVersion})
				for _, field := range []string{"id", "tenant_id", "project_id"} {
					delete(binding.Values, field)
				}
				binding.Values["created_at"] = fixedNow.Add(time.Minute)
				write(store.Write{Table: "resource_bindings", ID: old.RepositoryBindingID, Insert: true, Values: binding.Values})
				if result, err := reset(); err == nil || len(result.Body) > 0 || len(g.access) != 0 {
					t.Fatal("replacement binding authorized receipt")
				}
				return
			}
			if schedule == "lost" {
				if err != nil || cur.WorkRef == old.WorkRef || cur.LifecycleVersion != old.LifecycleVersion+1 {
					t.Fatalf("lost result: %v %+v", err, cur)
				}
				g.tip = strings.Repeat("c", 40)
				g.duringAccess = func() {
					// Commit an unrelated plan edit and a new writer's
					// publication while the worker checks policy.
					write(store.Write{Table: "threads", ID: first.ThreadID, Expect: map[string]any{"plan_revision": int64(0)}, Values: map[string]any{"plan_revision": int64(1), "plan_ref": "kv:sha256:" + strings.Repeat("d", 64)}})
					started, err := call("thread.start", "publish", cur.LifecycleVersion, map[string]any{"thread_id": first.ThreadID, "intent": "build", "instruction": "next"})
					if err != nil {
						t.Fatal(err)
					}
					var next api.ThreadStartResult
					decodeResult(t, started, &next)
					e, err := h.execs.Load(t.Context(), scope, id.ExecutionID(next.ExecutionID))
					if err != nil {
						t.Fatal(err)
					}
					fence, err := h.tasks.ReadCodingFence(t.Context(), scope, task)
					if err != nil {
						t.Fatal(err)
					}
					var u store.Unit
					if err := fence.Publish(&u, store.RevisionProducer{ExecutionID: e.ID, ActionID: e.Actions[0].ID, ActionName: e.Actions[0].Name, At: fixedNow,
						Actor: coding.Actor{Kind: "execution", ID: next.ExecutionID}, Commit: g.tip}); err != nil {
						t.Fatal(err)
					}
					if _, err := h.store.Execute(t.Context(), scope, u); err != nil {
						t.Fatal(err)
					}
				}
				replay, err := reset()
				if err != nil || string(raw.Body) != string(replay.Body) || len(g.observations) != 1 || len(g.access) != 2 || g.keeps != 0 || read().PlanRevision != 1 || read().WorkCommit != g.tip {
					t.Fatalf("lost replay: %v %+v", err, g.observations)
				}
				for i, q := range append(g.observations, g.access...) {
					if !q.Repair || q.RecoveryRef != cur.WorkRef || q.Ref != old.WorkRef || q.FenceReceives != (i == 0) || q.AuthorizeOnly != (i != 0) || i != 0 && (q.CheckoutCommit != "" || q.BaseCommit != "") {
						t.Fatalf("unfenced repair or repeated rotation: %+v", q)
					}
				}
				g.fail = fault.New(fault.Forbidden, "access revoked")
				if result, err := reset(); err == nil || len(result.Body) > 0 {
					t.Fatal("revoked repository replay returned a result")
				}
				g.fail = nil
				g.duringAccess = func() { now = fixedNow.Add(2 * time.Hour) }
				if result, err := reset(); err == nil || len(result.Body) > 0 || g.duringAccess != nil {
					t.Fatal("expired credential recovered a result")
				}
				now = fixedNow
				g.duringAccess = func() { write(store.Write{Table: "memberships", ID: "member-bob", Delete: true, ExpectVersion: 1}) }
				if result, err := reset(); err == nil || len(result.Body) > 0 || g.duringAccess != nil {
					t.Fatal("revoked project replay returned a result")
				}
				return
			}
			if err == nil || len(raw.Body) > 0 || cur.WorkRef != old.WorkRef || db.before != nil {
				t.Fatalf("unsafe reset: %v %+v", err, cur)
			}
			if schedule != "writer" && schedule != "repair" && (cur.LifecycleVersion != old.LifecycleVersion || cur.WorkRevision != old.WorkRevision) {
				t.Fatal("refusal advanced the thread")
			}
			var refusal *api.Error
			if !errors.As(err, &refusal) {
				t.Fatalf("untyped refusal %v", err)
			}
			switch schedule {
			case "offline", "missing-guard":
				if refusal.Code != api.CodeDependencyUnavailable {
					t.Fatalf("got %v", err)
				}
			case "deleted-adopt":
				if refusal.Code != api.CodeInvalidInput || len(g.observations) > 0 {
					t.Fatalf("accepted absent tip: %v", err)
				}
			case "same-tip", "stale-candidate", "stale-binding", "unconfirmed", "purged", "waiting":
				if refusal.Code != api.CodeVersionConflict || refusal.Details == nil {
					t.Fatalf("missing conflict details: %v", err)
				}
			}
			if schedule == "repair" && cur.WorkCommit != g.tip || schedule == "writer" && cur.WriterExecutionID == "" {
				t.Fatal("winning mutation lost")
			}
			if (schedule == "waiting" || schedule == "purged" || schedule == "unconfirmed") && len(g.observations) > 0 {
				t.Fatal("ineligible thread reached Git")
			}
		})
	}
}
