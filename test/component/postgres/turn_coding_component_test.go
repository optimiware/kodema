//go:build component

package postgrescomponent

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

type explorePG struct {
	t       *testing.T
	ctx     context.Context
	shard   *pgtest.Shard
	scope   tenancy.Scope
	db      *hookedStore
	clock   *integrationClock
	ids     *integrationIDs
	turns   *work.Turns
	svc     *turn.Service
	alice   identity.Principal
	plan    string
	summary string
}

func newExplorePG(t *testing.T) *explorePG {
	t.Helper()
	ctx, shard := t.Context(), migratedShard(t)
	scope := pgtest.Scope("north", "shop")
	shard.SeedScope(ctx, "north", "shop")
	shard.SeedProject(ctx, "north", "other")
	shard.SeedMembership(ctx, scope, "alice-m", "alice", 1, "engineer")
	shard.SeedMembership(ctx, pgtest.Scope("north", "other"), "other-m", "alice", 1, "engineer")
	for _, name := range []string{"agent-a", "agent-b", "git"} {
		shard.SeedService(ctx, scope, name, name, []string{}...)
	}
	shard.SeedResource(ctx, scope, "git-cart")
	shard.SeedBinding(ctx, scope, "binding", "git-cart", "git")
	shard.SeedPipeline(ctx, scope, "service", "service", []byte("seed"), 1, "")
	shard.SeedTask(ctx, scope, "t1", "open", 2, "service")
	shard.SeedExecution(ctx, scope, "e1", "running", 1, "t1", "service")
	shard.SeedActionNamed(ctx, scope, "a1", "e1", "implement", 0, "succeeded", 2)
	runtime := shard.Runtime(6)
	t.Cleanup(runtime.Close)
	pgtest.RequireNonOwnerSession(t, ctx, runtime, "kodema_runtime")
	e := &explorePG{
		t: t, ctx: ctx, shard: shard, scope: scope, db: &hookedStore{Store: storepg.New(runtime)},
		clock: &integrationClock{now: time.Now().UTC().Truncate(time.Microsecond)}, ids: &integrationIDs{},
		alice: identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true},
	}
	e.sql(`UPDATE services SET capabilities='["agent"]' WHERE id IN ('agent-a','agent-b')`)
	e.sql(`UPDATE resource_bindings SET metadata='{"repository":"shop/cart"}', version=3 WHERE id='binding'`)
	e.sql(`UPDATE threads SET writer_execution_id='e1',current_execution_id='e1',initiator_id='alice',
		execution_history='["e1"]',inputs='{"suite":"unit"}',metadata='{"work_commit":"spoof"}' WHERE id='t1'`)
	binding, err := e.db.Read(ctx, scope, "resource_bindings", "binding")
	e.must(err)
	f := store.CodingFence{ThreadID: "t1", Binding: binding, Pin: coding.Pin{
		RepositoryResourceID: "git-cart", RepositoryBindingVersion: 3, Repository: "shop/cart",
		TargetRef: "refs/heads/main", BaseCommit: strings.Repeat("a", 40), WorkRef: "refs/heads/work/t1", WorkRefUnborn: true,
	}}
	var u store.Unit
	e.must(f.Bind(&u))
	e.commit(u)
	e.restart()
	e.plan, e.summary = e.put(scope, "plan"), e.put(scope, "summary")
	return e
}

func (e *explorePG) must(err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatal(err)
	}
}

func (e *explorePG) sql(query string, args ...any) {
	e.t.Helper()
	_, err := pgtest.ExecSQL(e.ctx, e.shard.Admin(), query, args...)
	e.must(err)
}

func (e *explorePG) restart() {
	e.t.Helper()
	auth, err := identitystore.New(identitystore.Config{Executor: e.db, Scanner: e.db, Clock: e.clock})
	e.must(err)
	e.turns, err = work.NewTurns(e.db, e.db, nil)
	e.must(err)
	e.svc, err = turn.NewService(turn.ServiceConfig{
		Store: e.turns, Services: auth, Authority: auth, Clock: e.clock, IDs: e.ids,
	})
	e.must(err)
}

func (e *explorePG) put(scope tenancy.Scope, data string) string {
	e.t.Helper()
	s, err := kv.NewService(kv.Config{Executor: e.db, Scanner: e.db, Clock: e.clock, IDs: e.ids})
	e.must(err)
	actor := e.alice
	actor.Scope = scope
	r, err := s.Put(e.ctx, kv.PutCommand{Actor: actor, Scope: scope, Data: []byte(data)})
	e.must(err)
	return string(r.Metadata.Key)
}

func (e *explorePG) commit(u store.Unit) {
	e.t.Helper()
	_, err := e.db.Store.Execute(e.ctx, e.scope, u)
	e.must(err)
}

func (e *explorePG) fence() store.CodingFence {
	e.t.Helper()
	f, err := readers.ReadCodingFence(e.ctx, e.db, e.scope, "t1")
	e.must(err)
	return f
}

// Seed the relational effect of a successful producer, independently of the
// writer admission/settlement implementations. No Git or event lookup.
func (e *explorePG) publish() {
	e.t.Helper()
	var u store.Unit
	e.must(e.fence().Publish(&u, store.RevisionProducer{
		ExecutionID: "e1", ActionID: "a1", ActionName: "implement",
		Actor: coding.Actor{Kind: "execution", ID: "e1"}, At: e.clock.Now(),
		Commit: strings.Repeat("1", 40), SummaryRef: e.summary,
	}))
	e.commit(u)
}

func (e *explorePG) frame(name string) turn.AdmitFrameCommand {
	return turn.AdmitFrameCommand{Actor: e.alice, Scope: e.scope, ThreadID: "t1", Frame: thread.Frame{
		ID: name, TS: e.clock.Now(), Author: "human/alice", Kind: thread.KindChat, Body: "Explain the change",
		Mentions: []string{"service/agent-a", "service/agent-b"}, Meta: map[string]string{"mode": "plan"},
	}}
}

func (e *explorePG) confirm(frameID string) {
	e.t.Helper()
	d, ok, err := e.turns.GetDeliveryByFrame(e.ctx, e.scope, "t1", frameID)
	if err != nil || !ok {
		e.t.Fatalf("missing delivery %s: %v", frameID, err)
	}
	e.must(e.svc.MarkDelivered(e.ctx, d, d.AdmissionOrder))
}

func (e *explorePG) admit(name string) [2]turn.ClaimCommand {
	e.t.Helper()
	res, err := e.svc.AdmitFrame(e.ctx, e.frame(name))
	e.must(err)
	if len(res.Turns) != 2 || res.Turns[0].TurnID == "" || res.Turns[1].TurnID == "" {
		e.t.Fatalf("admission: %+v", res)
	}
	e.confirm(name)
	var claims [2]turn.ClaimCommand
	for i, outcome := range res.Turns {
		claims[i] = turn.ClaimCommand{
			Actor: identity.Principal{ID: id.PrincipalID(outcome.ServiceID), Kind: identity.KindService, Scope: e.scope, Enabled: true},
			Scope: e.scope, TurnID: turn.TurnID(outcome.TurnID), ClaimNonce: strings.Repeat("x", 32),
		}
	}
	return claims
}

func (e *explorePG) claim(cmd turn.ClaimCommand) turn.ClaimResult {
	e.t.Helper()
	r, err := e.svc.Claim(e.ctx, cmd)
	e.must(err)
	if len(r.Turn.ClaimTokenHash) != 0 || r.ClaimToken == "" {
		e.t.Fatal("missing claim token or exposed stored claim hash")
	}
	return r
}

func (e *explorePG) proposal(r turn.ClaimResult) turn.CompleteCommand {
	return turn.CompleteCommand{
		Actor: identity.Principal{ID: id.PrincipalID(r.Turn.ServiceID), Kind: identity.KindService, Scope: e.scope, Enabled: true},
		Scope: e.scope, TurnID: r.Turn.ID, Attempt: r.Turn.Attempt, ClaimToken: r.ClaimToken,
		Body: "proposal", PlanRef: api.NormalizeKVURI(e.plan), ExpectedPlanRevision: new(r.Turn.PinnedContext.PlanRevision),
	}
}

func (e *explorePG) complete(cmd turn.CompleteCommand, revision uint64) {
	e.t.Helper()
	done, err := e.svc.Complete(e.ctx, cmd)
	e.must(err)
	if done.State != turn.StateDone || done.Result == nil || done.Result.PlanSelected == nil ||
		*done.Result.PlanSelected != (revision != 0) || done.Result.PlanRevision != revision || done.Result.PlanRef != e.plan {
		e.t.Fatalf("incorrect selection at revision %d: %+v", revision, done.Result)
	}
	e.confirm(done.ReplyFrameID)
}

func (e *explorePG) checkWriter(planRevision uint64) {
	e.t.Helper()
	row, err := e.db.Read(e.ctx, e.scope, "threads", "t1")
	e.must(err)
	v := row.Values
	if v["lifecycle_version"] != int64(2) || v["state"] != "open" || v["pipeline_id"] != "service" ||
		v["initiator_id"] != "alice" || v["current_execution_id"] != "e1" || v["writer_execution_id"] != "e1" ||
		string(v["execution_history"].([]byte)) != `["e1"]` || string(v["inputs"].([]byte)) != `{"suite": "unit"}` ||
		v["work_revision"] != int64(1) || v["work_commit"] != strings.Repeat("1", 40) ||
		v["plan_revision"] != int64(planRevision) || planRevision != 0 && v["plan_ref"] != e.plan {
		e.t.Fatalf("unexpected thread after Explore: %+v", v)
	}
	page, err := e.db.Query(e.ctx, e.scope, store.ScanQuery{Table: "executions", Limit: 2})
	e.must(err)
	if len(page.Rows) != 1 || page.Rows[0].Values["state"] != "running" {
		e.t.Fatal("Explore changed execution history or writer state")
	}
}

func TestTurnCodingPinsPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	claims := e.admit("zero")
	a := e.claim(claims[0])
	p := a.Turn.PinnedContext
	if p.WorkRevision != 0 || p.WorkCommit != "" || p.CheckoutCommit() != strings.Repeat("a", 40) ||
		!p.WorkRefUnborn || p.WorkAt != nil || p.Repository != "shop/cart" || p.RepositoryBindingID != "" {
		t.Fatalf("initial pin: %+v", p)
	}
	for _, cmd := range claims { // including a lost-response retry
		cmd.PinnedContext = &turn.PinnedContext{WorkCommit: strings.Repeat("2", 40)}
		if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.InvalidInput) {
			t.Fatalf("patch on %s: %v", cmd.TurnID, err)
		}
	}
	// A concurrent producer wins between the second agent's read and
	// claim transaction. The room acknowledgement of another B0 frame lags.
	delayed, err := e.svc.AdmitFrame(e.ctx, e.frame("delayed"))
	e.must(err)
	e.db.hook = sync.OnceFunc(e.publish)
	b := e.claim(claims[1])
	e.db.hook = nil
	e.restart()
	e.confirm("delayed")
	replay, err := e.svc.AdmitFrame(e.ctx, e.frame("zero"))
	if err != nil || !replay.Replayed || replay.Turns[0].TurnID != string(a.Turn.ID) {
		t.Fatalf("replay after publication: %+v / %v", replay, err)
	}
	if retry := e.claim(claims[0]); retry.ClaimToken != a.ClaimToken || retry.Turn.PinnedContext != p || b.Turn.PinnedContext != p {
		t.Fatal("publication rebound an already admitted turn")
	}
	// Advance the persisted leases to expiry, not just the replica clock.
	e.sql(`UPDATE turns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id IN ($1,$2)`, string(a.Turn.ID), string(b.Turn.ID))
	e.clock.now = time.Now().UTC().Truncate(time.Microsecond)
	reclaim := e.claim(claims[0])
	if reclaim.Turn.PinnedContext != p || reclaim.Turn.Attempt != 2 {
		t.Fatal("lease recovery changed the pin")
	}
	if _, err := e.svc.Complete(e.ctx, e.proposal(a)); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("superseded proof: %v", err)
	}
	e.complete(e.proposal(reclaim), 0)
	b = e.claim(claims[1])
	_, err = e.svc.Fail(e.ctx, turn.FailCommand{Actor: claims[1].Actor, Scope: e.scope, TurnID: b.Turn.ID,
		Attempt: b.Turn.Attempt, ClaimToken: b.ClaimToken, Retryable: true, Code: "retry"})
	e.must(err)
	if r := e.claim(claims[1]); r.Turn.PinnedContext != p || r.Turn.Attempt != 3 {
		t.Fatal("retry changed pin or attempt")
	}
	for _, tid := range []turn.TurnID{b.Turn.ID, turn.TurnID(delayed.Turns[0].TurnID), turn.TurnID(delayed.Turns[1].TurnID)} {
		cancelled, err := e.svc.Cancel(e.ctx, turn.CancelCommand{Actor: e.alice, Scope: e.scope, TurnID: tid})
		if err != nil || cancelled.PinnedContext != p {
			t.Fatalf("cancelled turn %s lost initial pin: %v", tid, err)
		}
	}
	e.checkWriter(0)
	later := e.admit("published")
	c1 := e.claim(later[0])
	p = c1.Turn.PinnedContext
	if p.WorkRefUnborn || p.WorkRevision != 1 || p.WorkCommit != strings.Repeat("1", 40) || p.CheckoutCommit() != p.WorkCommit ||
		p.WorkOrigin != coding.Producer || p.WorkActor == nil || p.WorkActor.ID != "e1" || p.WorkExecutionID != "e1" ||
		p.WorkActionName != "implement" || p.SummaryRef != e.summary || p.PlanRevision != 0 {
		t.Fatalf("C1 pin: %+v", p)
	}
	_, err = e.svc.Cancel(e.ctx, turn.CancelCommand{Actor: e.alice, Scope: e.scope, TurnID: later[1].TurnID})
	e.must(err)
	e.complete(e.proposal(c1), 1)
	e.checkWriter(1)
	got, err := e.svc.Read(e.ctx, e.scope, c1.Turn.ID)
	if err != nil || !reflect.DeepEqual(got.PinnedContext, p) {
		t.Fatalf("completion changed the original plan: %+v / %v", got.PinnedContext, err)
	}
}

func TestTurnCodingAdmissionRacesPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	// Neither transaction advances the room sequence. The first two
	// preparations must therefore lose on work and then plan respectively.
	attempts := 0
	e.db.hook = func() {
		attempts++
		switch attempts {
		case 1:
			e.publish()
		case 2:
			e.commit(store.Unit{Writes: []store.Write{{
				Table: "threads", ID: "t1", Expect: map[string]any{"plan_revision": int64(0)},
				Values: map[string]any{"plan_revision": int64(1), "plan_ref": e.plan},
			}}})
		}
	}
	res, err := e.svc.AdmitFrame(e.ctx, e.frame("race"))
	e.must(err)
	e.db.hook = nil
	rows, err := e.svc.ListForThread(e.ctx, e.scope, "t1", false, 10)
	e.must(err)
	if attempts != 3 || len(rows) != 2 || len(res.Turns) != 2 || rows[0].AdmissionSeq != 2 || rows[1].AdmissionSeq != 3 ||
		!reflect.DeepEqual(rows[0].PinnedContext, rows[1].PinnedContext) {
		t.Fatalf("partial or incoherent admission after %d attempts: %+v", attempts, rows)
	}
	p := rows[0].PinnedContext
	if p.WorkRevision != 1 || p.PlanRevision != 1 || p.PlanRef != e.plan || p.SummaryRef != e.summary {
		t.Fatalf("mixed pin: %+v", p)
	}
	e.checkWriter(1)
}

func TestTurnCodingCompletionRacesPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	claims := e.admit("race")
	first := e.claim(claims[0])
	// A publication overtakes the prepared successful plan write. Retrying
	// may only post the proposal, never reuse its speculative result.
	e.db.hook = sync.OnceFunc(e.publish)
	e.complete(e.proposal(first), 0)
	e.db.hook = nil
	e.checkWriter(0)
	e.complete(e.proposal(e.claim(claims[1])), 0)

	claims = e.admit("two-agents")
	a, b := e.claim(claims[0]), e.claim(claims[1])
	competing := e.put(e.scope, "another plan")
	cmds := []turn.CompleteCommand{e.proposal(a), e.proposal(b)}
	cmds[1].PlanRef = "kv://" + competing
	// Both agents prepare real guarded plan writes before either SQL unit
	// can commit. The loser must retry only its reply.
	var arrived atomic.Int32
	gate := make(chan struct{})
	e.db.hook = func() {
		if arrived.Add(1) == 2 {
			close(gate)
		}
		select {
		case <-gate:
		case <-time.After(10 * time.Second):
			t.Error("second agent did not reach the plan CAS")
		}
	}
	var wg sync.WaitGroup
	for _, cmd := range cmds {
		wg.Go(func() {
			if _, err := e.svc.Complete(e.ctx, cmd); err != nil {
				t.Errorf("concurrent proposal: %v", err)
			}
		})
	}
	wg.Wait()
	e.db.hook = nil
	p := e.fence().Pin
	if p.PlanRevision != 1 || (p.PlanRef != e.plan && p.PlanRef != competing) || arrived.Load() < 3 {
		t.Fatalf("concurrent selection: %+v", p)
	}
	for i, cmd := range cmds {
		reply, err := e.svc.Read(e.ctx, e.scope, cmd.TurnID)
		e.must(err)
		want := []string{e.plan, competing}[i]
		if reply.State != turn.StateDone || reply.Result == nil || reply.Result.PlanSelected == nil ||
			reply.Result.PlanRef != want || *reply.Result.PlanSelected != (p.PlanRef == want) ||
			(reply.Result.PlanRevision == 1) != (p.PlanRef == want) || reply.PinnedContext.PlanRevision != 0 {
			t.Fatalf("wrong plan outcome: %+v", reply.Result)
		}
	}
}

func TestTurnCodingRotationAndBindingPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	e.publish()
	e.sql(`UPDATE threads SET writer_execution_id=NULL WHERE id='t1'`)
	claims := e.admit("before-reset")
	a := e.claim(claims[0])
	old := a.Turn.PinnedContext
	ref := "refs/heads/work/recovery." + strings.Repeat("b", 32)
	e.db.hook = sync.OnceFunc(func() {
		var u store.Unit
		e.must(e.fence().Reset(&u, 2, ref))
		e.commit(u)
	})
	e.complete(e.proposal(a), 0)
	e.db.hook = nil
	b := e.claim(claims[1])
	if !reflect.DeepEqual(old, b.Turn.PinnedContext) {
		t.Fatal("reset rebound pre-reset turn")
	}
	e.complete(e.proposal(b), 0)
	later := e.admit("after-reset")
	reset := e.claim(later[0])
	p := reset.Turn.PinnedContext
	if p.WorkRevision != 1 || p.WorkCommit != old.WorkCommit || p.WorkRef != ref || !p.WorkRefUnborn ||
		p.CheckoutCommit() != old.WorkCommit || p.SummaryRef != old.SummaryRef {
		t.Fatalf("reset forgot a retained candidate: %+v", p)
	}
	// Replace the binding after its guard was built, reusing the exact ID,
	// version and path. A subsequent read must not trust the replacement.
	e.db.hook = sync.OnceFunc(func() {
		e.sql(`UPDATE resource_bindings SET origins='["https://other.example"]' WHERE id='binding'`)
	})
	e.complete(e.proposal(reset), 0)
	e.db.hook = nil
	if _, err := e.svc.AdmitFrame(e.ctx, e.frame("replaced")); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("accepted a different binding: %v", err)
	}
	if _, found, err := e.turns.GetDeliveryByFrame(e.ctx, e.scope, "t1", "replaced"); err != nil || found {
		t.Fatalf("binding conflict staged a room delivery: %v", err)
	}
	meta, err := e.turns.GetThreadMeta(e.ctx, e.scope, "t1")
	e.must(err)
	if meta.PlanRevision != 0 || meta.WorkRevision != 1 || meta.WorkRef != ref || meta.LifecycleVersion != 3 {
		t.Fatalf("turn modified repaired work: %+v", meta)
	}
}

func TestTurnCodingRefusalsPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	other := pgtest.Scope("north", "other")
	spoof := e.frame("spoof")
	spoof.Frame.Meta["repository"] = "private/other"
	if _, err := e.svc.AdmitFrame(e.ctx, spoof); !isFaultClass(err, fault.InvalidInput) {
		t.Fatalf("repository spoof: %v", err)
	}
	foreign := e.frame("foreign")
	foreign.Scope, foreign.Actor.Scope = other, other
	if _, err := e.svc.AdmitFrame(e.ctx, foreign); !isFaultClass(err, fault.NotFound) {
		t.Fatalf("foreign thread: %v", err)
	}
	claims := e.admit("valid")
	wrongScope := e.frame("valid")
	wrongScope.Actor.Scope = other
	if _, err := e.svc.AdmitFrame(e.ctx, wrongScope); !isFaultClass(err, fault.Forbidden) {
		t.Fatalf("wrong-scope frame replay: %v", err)
	}
	if _, err := e.svc.Read(e.ctx, other, claims[0].TurnID); !isFaultClass(err, fault.NotFound) {
		t.Fatalf("foreign read: %v", err)
	}
	substitute := claims[0]
	substitute.Actor = claims[1].Actor
	if _, err := e.svc.Claim(e.ctx, substitute); !isFaultClass(err, fault.Forbidden) {
		t.Fatalf("substituted service: %v", err)
	}
	// Force a second claimant to win before the original commit.
	competing := claims[0]
	competing.ClaimNonce = strings.Repeat("z", 32)
	var winner turn.ClaimResult
	e.db.hook = func() {
		e.db.hook = nil
		winner = e.claim(competing)
	}
	if _, err := e.svc.Claim(e.ctx, claims[0]); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("losing claim: %v", err)
	}
	proposal := e.proposal(winner)
	proposal.PlanRef = e.put(other, "private")
	if _, err := e.svc.Complete(e.ctx, proposal); !isFaultClass(err, fault.NotFound) {
		t.Fatalf("selected foreign KV: %v", err)
	}
	proposal = e.proposal(winner)
	proposal.ClaimToken = "kodturn." + strings.Repeat("a", 64)
	if _, err := e.svc.Complete(e.ctx, proposal); !isFaultClass(err, fault.Forbidden) {
		t.Fatalf("bad claim proof: %v", err)
	}
	proposal = e.proposal(winner)
	e.db.hook = sync.OnceFunc(func() {
		e.sql(`UPDATE services SET state='disabled', version=version+1 WHERE id='agent-a'`)
	})
	if _, err := e.svc.Complete(e.ctx, proposal); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("revoked selection: %v", err)
	}
	e.db.hook = nil
	if p := e.fence().Pin; p.PlanRevision != 0 || p.PlanRef != "" || p.WorkRevision != 0 {
		t.Fatalf("refusal mutated pin: %+v", p)
	}
	tid := string(claims[1].TurnID)
	e.db.hook = sync.OnceFunc(func() {
		e.sql(`UPDATE turns SET pinned_context='{}' WHERE id=$1`, tid)
	})
	if _, err := e.svc.Claim(e.ctx, claims[1]); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("corruption between read and claim: %v", err)
	}
	e.db.hook = nil
	e.sql(`UPDATE turns SET pinned_context=(SELECT pinned_context FROM turns WHERE id=$1) WHERE id=$2`, string(winner.Turn.ID), tid)
	for _, change := range []string{
		`pinned_context - 'work_revision'`, `pinned_context - 'work_ref_unborn'`,
		`pinned_context || '{"repository":"other/repo"}'::jsonb`, `'{}'`, `'null'`, `'{"work_commit":"forged"}'`,
	} {
		e.sql(`UPDATE turns SET pinned_context=(`+change+`) WHERE id=$1`, tid)
		if _, err := e.svc.Claim(e.ctx, claims[1]); !isFaultClass(err, fault.InternalFailure) {
			t.Fatalf("corrupt pin claim (%s): %v", change, err)
		}
		if _, err := e.svc.ListForThread(e.ctx, e.scope, "t1", true, 10); !isFaultClass(err, fault.InternalFailure) {
			t.Fatalf("corrupt pin list (%s): %v", change, err)
		}
		e.sql(`UPDATE turns SET pinned_context=(SELECT pinned_context FROM turns WHERE id=$1) WHERE id=$2`, string(winner.Turn.ID), tid)
	}
	if got := e.claim(claims[1]); got.Turn.Attempt != 1 {
		t.Fatal("failed claim consumed an attempt")
	}
}

func TestTurnLegacyBeforeBindingPostgreSQL(t *testing.T) {
	e := newExplorePG(t)
	e.shard.SeedTask(e.ctx, e.scope, "old", "open", 1, "")
	frame := e.frame("legacy")
	frame.ThreadID = "old"
	frame.Frame.Meta["repository"], frame.Frame.Meta["base_ref"] = "legacy/repo", "refs/heads/legacy"
	res, err := e.svc.AdmitFrame(e.ctx, frame)
	e.must(err)
	d, found, err := e.turns.GetDeliveryByFrame(e.ctx, e.scope, "old", "legacy")
	if err != nil || !found || len(res.Turns) != 2 {
		t.Fatalf("legacy admission: %+v / %v", res, err)
	}
	e.must(e.svc.MarkDelivered(e.ctx, d, 1))
	cmd := turn.ClaimCommand{
		Actor: identity.Principal{ID: "agent-a", Kind: identity.KindService, Scope: e.scope, Enabled: true},
		Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID),
		PinnedContext: &turn.PinnedContext{WorkCommit: "legacy-sha"},
	}
	old := e.claim(cmd)
	if p := old.Turn.PinnedContext; p.Repository != "legacy/repo" || p.WorkRef != "refs/heads/legacy" ||
		p.WorkCommit != "legacy-sha" || p.CheckoutCommit() != "" {
		t.Fatalf("lost legacy supplementation: %+v", p)
	}
	f := e.fence()
	f.ThreadID, f.Pin.WorkRef = "old", "refs/heads/work/old"
	var u store.Unit
	e.must(f.Bind(&u))
	e.commit(u)
	cmd.Actor.ID, cmd.TurnID = "agent-b", turn.TurnID(res.Turns[1].TurnID)
	if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.VersionConflict) {
		t.Fatalf("supplemented an already bound thread: %v", err)
	}
	cmd.PinnedContext = nil
	if p := e.claim(cmd).Turn.PinnedContext; p.BaseCommit != "" || p.Repository != "legacy/repo" || p.WorkCommit != "" {
		t.Fatalf("first Build rebound a legacy turn: %+v", p)
	}
	done, err := e.svc.Complete(e.ctx, e.proposal(old))
	e.must(err)
	meta, err := e.turns.GetThreadMeta(e.ctx, e.scope, "old")
	e.must(err)
	if done.Result == nil || done.Result.PlanSelected == nil || *done.Result.PlanSelected ||
		done.Result.PlanRevision != 0 || meta.PlanRevision != 0 || meta.BaseCommit != f.Pin.BaseCommit {
		t.Fatalf("legacy proposal changed work after binding: %+v / %+v", done.Result, meta)
	}
}

func (e *explorePG) invalidateClaim(tid string, reason string) {
	e.t.Helper()
	switch reason {
	case "lease":
		e.sql(`UPDATE turns SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, tid)
	case "deadline":
		e.sql(`UPDATE turns SET deadline=clock_timestamp()-interval '1 second' WHERE id=$1`, tid)
	case "closed":
		e.sql(`UPDATE threads SET state='cancelled', settled_at=clock_timestamp(), settled_reason='cancelled',
			lifecycle_version=lifecycle_version+1, writer_execution_id=NULL WHERE id='t1'`)
	case "disabled":
		e.sql(`UPDATE services SET state='disabled', version=version+1 WHERE id='agent-a'`)
	default:
		e.t.Fatalf("unexpected invalidation %q", reason)
	}
}

func TestTurnCodingCommitFencesPostgreSQL(t *testing.T) {
	for _, reason := range []string{"lease", "deadline", "closed"} {
		for _, retry := range []bool{false, true} {
			name := reason
			if retry {
				name += "-on-retry"
			}
			t.Run(name, func(t *testing.T) {
				e := newExplorePG(t)
				c := e.claim(e.admit("fenced")[0])
				tid := string(c.Turn.ID)
				before, err := e.turns.GetThreadMeta(e.ctx, e.scope, "t1")
				e.must(err)
				// Interpose on the SQL unit itself, after all reads. On the
				// retry path first simulate a heartbeat winning the row CAS.
				attempts := 0
				e.db.hook = func() {
					attempts++
					if retry && attempts == 1 {
						e.sql(`UPDATE turns SET version=version+1 WHERE id=$1`, tid)
						return
					}
					e.db.hook = nil
					e.invalidateClaim(tid, reason)
				}
				done, err := e.svc.Complete(e.ctx, e.proposal(c))
				want := fault.DeadlineExpired
				if reason == "closed" {
					want = fault.VersionConflict
				}
				if !isFaultClass(err, want) || done.Result != nil || retry && attempts != 2 {
					t.Fatalf("completion after %s: result=%+v err=%v attempts=%d", name, done.Result, err, attempts)
				}
				got, err := e.svc.Read(e.ctx, e.scope, c.Turn.ID)
				e.must(err)
				after, err := e.turns.GetThreadMeta(e.ctx, e.scope, "t1")
				e.must(err)
				if got.State != turn.StateRunning || got.Result != nil || got.ReplyFrameID != "" || got.CompletedAt != nil ||
					after.NextAdmissionSeq != before.NextAdmissionSeq || !reflect.DeepEqual(after.PinnedContext, before.PinnedContext) {
					t.Fatalf("refusal left partial state: turn=%+v thread=%+v", got, after)
				}
				if reason == "closed" && after.State != thread.StateCancelled {
					t.Fatal("completion undid cancellation")
				}
				for label, q := range map[string]string{
					"reply": `SELECT count(*) FROM thread_deliveries WHERE kind='reply'`,
					"event": `SELECT count(*) FROM events WHERE type='turn.completed'`,
					"audit": `SELECT count(*) FROM audit WHERE operation='turn.complete'`,
				} {
					pgtest.RequireRowCount(t, e.ctx, e.shard.Admin(), q, 0, label)
				}
			})
		}
	}
}

func TestTurnCodingClaimAndRenewalFencesPostgreSQL(t *testing.T) {
	t.Run("fast-final-attempt", func(t *testing.T) {
		e := newExplorePG(t)
		cmd := e.admit("final-attempt")[0]
		last := e.claim(cmd)
		for attempt := 2; attempt <= turn.DefaultMaxAttempts; attempt++ {
			e.invalidateClaim(string(cmd.TurnID), "lease")
			e.clock.now = time.Now().UTC().Truncate(time.Microsecond)
			last = e.claim(cmd)
			if last.Turn.Attempt != attempt {
				t.Fatalf("reclaim attempt = %d, want %d", last.Turn.Attempt, attempt)
			}
		}
		for _, fast := range []time.Time{*last.Turn.LeaseExpiresAt, last.Turn.Deadline} {
			e.clock.now = fast
			if _, err := e.svc.Claim(e.ctx, cmd); err == nil {
				t.Fatal("allowed another attempt after the last claim")
			}
			got, err := e.svc.Read(e.ctx, e.scope, cmd.TurnID)
			e.must(err)
			if got.State != turn.StateRunning || got.Version != last.Turn.Version || got.LeaseExpiresAt == nil {
				t.Fatalf("fast clock revoked the live final lease: state=%s version=%d", got.State, got.Version)
			}
		}
		e.clock.now = time.Now().UTC().Truncate(time.Microsecond)
		if retry := e.claim(cmd); retry.ClaimToken != last.ClaimToken {
			t.Fatal("original claim proof changed")
		}
	})
	t.Run("transaction-claim-window", func(t *testing.T) {
		e := newExplorePG(t)
		cmd := e.admit("clock-skew")[0]
		issued := e.clock.now
		e.clock.now = issued.Add(-2 * turn.DefaultLeaseDuration)
		if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.DeadlineExpired) {
			t.Fatalf("committed a first claim already expired on arrival: %v", err)
		}
		e.clock.now = issued
		first := e.claim(cmd)
		if first.Turn.Attempt != 1 {
			t.Fatal("late attempt consumed the first claim")
		}
		e.clock.now = *first.Turn.LeaseExpiresAt
		if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.VersionConflict) {
			t.Fatalf("fast replica took a live lease: %v", err)
		}
		e.clock.now = issued
		retry := e.claim(cmd)
		if retry.Turn.Attempt != 1 || retry.ClaimToken != first.ClaimToken {
			t.Fatal("failed takeover invalidated the original claim")
		}
	})
	for _, reason := range []string{"lease", "deadline", "closed", "disabled"} {
		t.Run("heartbeat-"+reason, func(t *testing.T) {
			e := newExplorePG(t)
			cmd := e.admit("renew")[0]
			c := e.claim(cmd)
			e.clock.now = e.clock.now.Add(time.Second)
			e.db.hook = sync.OnceFunc(func() { e.invalidateClaim(string(cmd.TurnID), reason) })
			_, err := e.svc.Heartbeat(e.ctx, turn.HeartbeatCommand{
				Actor: cmd.Actor, Scope: cmd.Scope, TurnID: cmd.TurnID, Attempt: c.Turn.Attempt, ClaimToken: c.ClaimToken,
			})
			want := fault.DeadlineExpired
			if reason == "closed" || reason == "disabled" {
				want = fault.VersionConflict
			}
			if !isFaultClass(err, want) {
				t.Fatalf("renewal after %s: %v", reason, err)
			}
			got, err := e.svc.Read(e.ctx, e.scope, cmd.TurnID)
			e.must(err)
			if got.Version != c.Turn.Version || got.LeaseExpiresAt == nil || got.LeaseExpiresAt.After(*c.Turn.LeaseExpiresAt) ||
				reason == "lease" && !got.LeaseExpiresAt.Before(e.clock.now) {
				t.Fatalf("lost lease renewed: %+v", got)
			}
		})
	}
	t.Run("first-claim-deadline", func(t *testing.T) {
		e := newExplorePG(t)
		cmd := e.admit("claim")[0]
		e.db.hook = sync.OnceFunc(func() { e.invalidateClaim(string(cmd.TurnID), "deadline") })
		if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.DeadlineExpired) {
			t.Fatalf("claimed past deadline: %v", err)
		}
		got, err := e.svc.Read(e.ctx, e.scope, cmd.TurnID)
		e.must(err)
		if got.Attempt != 0 || got.State != turn.StateQueued {
			t.Fatalf("failed claim took a lease: %+v", got)
		}
	})
	t.Run("reclaim-lost-to-renewal", func(t *testing.T) {
		e := newExplorePG(t)
		cmd := e.admit("claim")[0]
		c := e.claim(cmd)
		e.clock.now = e.clock.now.Add(turn.DefaultLeaseDuration)
		e.db.hook = sync.OnceFunc(func() {
			e.sql(`UPDATE turns SET lease_expires_at=clock_timestamp()+interval '2 minutes' WHERE id=$1`, string(cmd.TurnID))
		})
		if _, err := e.svc.Claim(e.ctx, cmd); !isFaultClass(err, fault.VersionConflict) {
			t.Fatalf("stole a renewed lease: %v", err)
		}
		got, err := e.svc.Read(e.ctx, e.scope, cmd.TurnID)
		e.must(err)
		if got.Attempt != c.Turn.Attempt || !got.LeaseExpiresAt.After(e.clock.now) {
			t.Fatalf("failed reclaim altered lease: %+v", got)
		}
	})
}
