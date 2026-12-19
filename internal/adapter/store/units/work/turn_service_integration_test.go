package work_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/memory"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/inbox"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type seqIDSource struct {
	n atomic.Int64
}

func (s *seqIDSource) NewEventID() (id.EventID, error) {
	return id.EventID(fmt.Sprintf("ev-%06d", s.n.Add(1))), nil
}

type turnTestEnv struct {
	t         *testing.T
	scope     tenancy.Scope
	mem       *memory.Store
	clock     *fakeClock
	ids       *seqIDSource
	turnStore *work.Turns
	svc       *turn.Service
	alice     identity.Principal
	bob       identity.Principal
	viewer    identity.Principal
	reviewer  identity.Principal
	coder     identity.Principal
	revBot    identity.Principal
	threadID  id.ThreadID
}

func newTurnTestEnv(t *testing.T) *turnTestEnv {
	return newTurnTestEnvWithCheckout(t, nil)
}

func newTurnTestEnvWithCheckout(t *testing.T, checkout turn.CheckoutResolver) *turnTestEnv {
	t.Helper()
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &fakeClock{now: now}
	mem := memory.NewWithClock(clk.Now)
	ids := &seqIDSource{}

	// Seed tenant, project, memberships, services, and an open thread.
	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: "tenant-1"}, store.Unit{
		Writes: []store.Write{
			{Table: "tenants", ID: "tenant-1", Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": now}},
			{Table: "projects", ID: "proj-1", Insert: true, Values: map[string]any{"name": "App", "version": int64(1), "created_at": now}},
		},
	}); err != nil {
		t.Fatalf("seed tenant/project: %v", err)
	}
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{Table: "memberships", ID: "m-alice", Insert: true, Values: map[string]any{"principal_id": "alice", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": now}},
			{Table: "memberships", ID: "m-bob", Insert: true, Values: map[string]any{"principal_id": "bob", "roles": []byte(`["operator"]`), "version": int64(1), "created_at": now}},
			{Table: "memberships", ID: "m-viewer", Insert: true, Values: map[string]any{"principal_id": "viewer", "roles": []byte(`["viewer"]`), "version": int64(1), "created_at": now}},
			{Table: "memberships", ID: "m-rev", Insert: true, Values: map[string]any{"principal_id": "reviewer", "roles": []byte(`["reviewer"]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "coder", Insert: true, Values: map[string]any{"name": "coder", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "reviewer-bot", Insert: true, Values: map[string]any{"name": "reviewer-bot", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "git-svc", Insert: true, Values: map[string]any{"name": "git-svc", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`[]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "disabled-bot", Insert: true, Values: map[string]any{"name": "disabled-bot", "state": "disabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
			{Table: "threads", ID: "thr-1", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Fix CI", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "last_activity_at": now, "created_at": now,
			}},
		},
	}); err != nil {
		t.Fatalf("seed project data: %v", err)
	}

	idAdapter, err := identitystore.New(identitystore.Config{Executor: mem, Scanner: mem, Clock: clk})
	if err != nil {
		t.Fatalf("identitystore.New: %v", err)
	}
	turnStore, err := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return []tenancy.Scope{scope}, nil
	})
	if err != nil {
		t.Fatalf("work.NewTurns: %v", err)
	}
	svc, err := turn.NewService(turn.ServiceConfig{
		Store:     turnStore,
		Checkout:  checkout,
		Services:  idAdapter,
		Authority: idAdapter,
		Clock:     clk,
		IDs:       ids,
	})
	if err != nil {
		t.Fatalf("turn.NewService: %v", err)
	}

	return &turnTestEnv{
		t:         t,
		scope:     scope,
		mem:       mem,
		clock:     clk,
		ids:       ids,
		turnStore: turnStore,
		svc:       svc,
		alice:     identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true},
		bob:       identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleOperator}, Enabled: true},
		viewer:    identity.Principal{ID: "viewer", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true},
		reviewer:  identity.Principal{ID: "reviewer", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleReviewer}, Enabled: true},
		coder:     identity.Principal{ID: "coder", Kind: identity.KindService, Scope: scope, Enabled: true},
		revBot:    identity.Principal{ID: "reviewer-bot", Kind: identity.KindService, Scope: scope, Enabled: true},
		threadID:  "thr-1",
	}
}

func (e *turnTestEnv) admitAndConfirm(actor identity.Principal, frameID string, mentions []string, body string, meta map[string]string) turn.AdmitResult {
	e.t.Helper()
	ctx := context.Background()
	author, err := thread.FormatAuthor(actor)
	if err != nil {
		e.t.Fatalf("FormatAuthor: %v", err)
	}
	res, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    actor,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame: thread.Frame{
			ID:       frameID,
			TS:       e.clock.Now(),
			Kind:     thread.KindChat,
			Author:   author,
			Mentions: mentions,
			Body:     body,
			Meta:     meta,
		},
	})
	if err != nil {
		e.t.Fatalf("AdmitFrame(%s): %v", frameID, err)
	}
	dlv, found, err := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, frameID)
	if err != nil || !found {
		e.t.Fatalf("GetDeliveryByFrame(%s) = (%v, %v)", frameID, found, err)
	}
	if dlv.State == turn.DeliveryStatePending {
		if err := e.svc.MarkDelivered(ctx, dlv, dlv.AdmissionOrder); err != nil {
			e.t.Fatalf("MarkDelivered(%s): %v", frameID, err)
		}
	}
	return res
}

func TestTurnParallelAdmissionQueueLimitsIdempotencyAndRefusals(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := context.Background()

	// 1. Multi-agent mention: coder + reviewer-bot queued, git-svc (non-agent) and disabled-bot unavailable.
	res := e.admitAndConfirm(e.alice, "frm-1", []string{"@service/coder", "service/reviewer-bot", "service/git-svc", "service/disabled-bot", "service/coder"}, "Why did CI fail?", nil)
	if len(res.Turns) != 4 {
		t.Fatalf("outcomes = %+v; want 4 deduplicated targets", res.Turns)
	}
	if res.Turns[0].ServiceID != "coder" || res.Turns[0].Status != api.ThreadTurnStatusQueued || res.Turns[0].TurnID == "" {
		t.Fatalf("outcome[0] = %+v; want coder queued", res.Turns[0])
	}
	if res.Turns[1].ServiceID != "reviewer-bot" || res.Turns[1].Status != api.ThreadTurnStatusQueued || res.Turns[1].TurnID == "" {
		t.Fatalf("outcome[1] = %+v; want reviewer-bot queued", res.Turns[1])
	}
	if res.Turns[2].ServiceID != "git-svc" || res.Turns[2].Status != api.ThreadTurnStatusUnavailable {
		t.Fatalf("outcome[2] = %+v; want git-svc unavailable (non-agent integration)", res.Turns[2])
	}
	if res.Turns[3].ServiceID != "disabled-bot" || res.Turns[3].Status != api.ThreadTurnStatusUnavailable {
		t.Fatalf("outcome[3] = %+v; want disabled-bot unavailable", res.Turns[3])
	}

	// 2. Both coder and reviewer-bot can claim and run concurrently!
	c1, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID), ClaimNonce: "worker-a-nonce-0123456789abcdef0123456789"})
	if err != nil {
		t.Fatalf("claim coder: %v", err)
	}
	r1, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.revBot, Scope: e.scope, TurnID: turn.TurnID(res.Turns[1].TurnID)})
	if err != nil {
		t.Fatalf("claim reviewer-bot: %v", err)
	}
	if c1.Turn.State != turn.StateRunning || r1.Turn.State != turn.StateRunning {
		t.Fatalf("both agents must run concurrently: coder=%s reviewer=%s", c1.Turn.State, r1.Turn.State)
	}

	// Safe lost-response claim retry with same claim_nonce returns exact token without incrementing attempt!
	c1Retry, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: c1.Turn.ID, ClaimNonce: "worker-a-nonce-0123456789abcdef0123456789"})
	if err != nil {
		t.Fatalf("claim retry: %v", err)
	}
	if c1Retry.ClaimToken != c1.ClaimToken || c1Retry.Turn.Attempt != 1 {
		t.Fatalf("claim retry = (attempt=%d, sameToken=%v); want (1, true)", c1Retry.Turn.Attempt, c1Retry.ClaimToken == c1.ClaimToken)
	}

	// 3. Queue boundary: 1 running + up to 5 queued per (thread, service).
	for i := 1; i <= 5; i++ {
		q := e.admitAndConfirm(e.alice, fmt.Sprintf("frm-q-%d", i), []string{"service/coder"}, fmt.Sprintf("Follow-up %d", i), nil)
		if len(q.Turns) != 1 || q.Turns[0].Status != api.ThreadTurnStatusQueued {
			t.Fatalf("queued #%d = %+v; want queued", i, q.Turns)
		}
	}
	// 6th queued for coder gets queue_full, while reviewer-bot in the SAME frame still succeeds!
	partial := e.admitAndConfirm(e.alice, "frm-q-6", []string{"service/coder", "service/reviewer-bot"}, "Partial overflow", nil)
	if partial.Turns[0].Status != api.ThreadTurnStatusQueueFull || partial.Turns[1].Status != api.ThreadTurnStatusQueued {
		t.Fatalf("partial refusal = %+v; want coder=queue_full, reviewer-bot=queued", partial.Turns)
	}

	// 4. Idempotent replay after partial refusal returns original outcomes without re-evaluating!
	replay, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame: thread.Frame{
			ID:       "frm-q-6",
			TS:       e.clock.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder", "service/reviewer-bot"},
			Body:     "Partial overflow",
		},
	})
	if err != nil {
		t.Fatalf("replay frm-q-6: %v", err)
	}
	if !replay.Replayed || replay.Turns[0].Status != api.ThreadTurnStatusQueueFull || replay.Turns[1].TurnID != partial.Turns[1].TurnID {
		t.Fatalf("replay = %+v; want exact original outcomes", replay)
	}

	// Changed body or different actor reusing occupied frame ID is refused!
	if _, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame: thread.Frame{
			ID:       "frm-q-6",
			TS:       e.clock.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Mutated body",
		},
	}); err == nil {
		t.Fatal("mutated body reusing frame id unexpectedly succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
		t.Fatalf("mutated body err = %v; want changed_idempotency_content", err)
	}

	// 5. Mode smuggling (implement/fix) rejected on chat path.
	for _, forbiddenMode := range []string{"implement", "fix"} {
		_, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    e.alice,
			Scope:    e.scope,
			ThreadID: e.threadID,
			Frame: thread.Frame{
				ID:       "frm-smuggle-" + forbiddenMode,
				TS:       e.clock.Now(),
				Kind:     thread.KindChat,
				Author:   "human/alice",
				Mentions: []string{"service/coder"},
				Body:     "smuggle",
				Meta:     map[string]string{"mode": forbiddenMode},
			},
		})
		if class, _ := fault.ClassOf(err); class != fault.InvalidInput {
			t.Fatalf("mode %q err = %v; want invalid_input", forbiddenMode, err)
		}
	}

	// 6. Reviewer can post chat frame, but lacks agent.invoke -> frame committed with targets denied.
	revRes := e.admitAndConfirm(e.reviewer, "frm-rev-1", []string{"service/coder"}, "Hello from reviewer", nil)
	if len(revRes.Turns) != 1 || revRes.Turns[0].Status != api.ThreadTurnStatusDenied {
		t.Fatalf("reviewer invoke outcome = %+v; want denied", revRes.Turns)
	}
}

func TestTurnFencingHeartbeatReclaimCancelControlAndReaping(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := context.Background()

	// Admit two sequential turns for coder: t1 and t2.
	a1 := e.admitAndConfirm(e.alice, "frm-a1", []string{"service/coder"}, "First question", nil)
	a2 := e.admitAndConfirm(e.alice, "frm-a2", []string{"service/coder"}, "Second follow-up", nil)
	t1ID := turn.TurnID(a1.Turns[0].TurnID)
	t2ID := turn.TurnID(a2.Turns[0].TurnID)

	// Follower t2 CANNOT be claimed before FIFO head t1!
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID}); err == nil {
		t.Fatal("FIFO follower t2 was claimed ahead of head t1")
	}

	// Worker 1 claims t1.
	claim1, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID})
	if err != nil {
		t.Fatalf("claim t1: %v", err)
	}

	// Heartbeat extends lease and does NOT invalidate in-flight completion!
	e.clock.Advance(20 * time.Second)
	hb, err := e.svc.Heartbeat(ctx, turn.HeartbeatCommand{
		Actor:      e.coder,
		Scope:      e.scope,
		TurnID:     t1ID,
		Attempt:    claim1.Turn.Attempt,
		ClaimToken: claim1.ClaimToken,
	})
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if !hb.LeaseExpiresAt.After(claim1.Turn.LeaseExpiresAt.Add(10 * time.Second)) {
		t.Fatalf("heartbeat did not extend lease: before=%v after=%v", claim1.Turn.LeaseExpiresAt, hb.LeaseExpiresAt)
	}

	// Steer directive requires agent.invoke (alice allowed, bob/operator denied).
	if _, err := e.svc.Control(ctx, turn.ControlCommand{Actor: e.bob, Scope: e.scope, TurnID: t1ID, Intent: "steer", Body: "nope"}); err == nil {
		t.Fatal("operator without agent.invoke was allowed to steer")
	}
	steered, err := e.svc.Control(ctx, turn.ControlCommand{Actor: e.alice, Scope: e.scope, TurnID: t1ID, Intent: "steer", Body: "Check auth tests too"})
	if err != nil {
		t.Fatalf("steer by alice: %v", err)
	}
	if steered.ControlDirective == nil || steered.ControlDirective.Seq != 1 || steered.ControlDirective.Body != "Check auth tests too" {
		t.Fatalf("steered directive = %+v", steered.ControlDirective)
	}

	// Advance past lease expiry so Worker 1 crashes; follower t2 STILL cannot overtake crashed head t1!
	e.clock.Advance(50 * time.Second)
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID}); err == nil {
		t.Fatal("follower t2 overtook crashed head t1")
	}
	claimable, err := e.svc.ListClaimableForService(ctx, e.scope, "coder", 10)
	if err != nil || len(claimable) != 1 || claimable[0].Turn.ID != t1ID || !claimable[0].Reclaim {
		t.Fatalf("ListClaimableForService = (%+v, %v); want reclaimable head t1", claimable, err)
	}

	// Worker 2 reclaims t1 (attempt=2, new claim token).
	claim2, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID})
	if err != nil {
		t.Fatalf("reclaim t1: %v", err)
	}
	if claim2.Turn.Attempt != 2 || claim2.ClaimToken == claim1.ClaimToken {
		t.Fatalf("reclaim = (attempt=%d, sameToken=%v); want (2, false)", claim2.Turn.Attempt, claim2.ClaimToken == claim1.ClaimToken)
	}

	// Stale Worker 1 is fenced from heartbeat, VerifyActiveClaim, and complete!
	if _, err := e.svc.Heartbeat(ctx, turn.HeartbeatCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID, Attempt: 1, ClaimToken: claim1.ClaimToken}); err == nil {
		t.Fatal("stale worker 1 heartbeat unexpectedly succeeded")
	}
	if _, err := e.svc.VerifyActiveClaim(ctx, e.coder, e.scope, t1ID, claim1.ClaimToken); err == nil {
		t.Fatal("stale worker 1 proxy claim unexpectedly succeeded")
	}
	if _, err := e.svc.Complete(ctx, turn.CompleteCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID, Attempt: 1, ClaimToken: claim1.ClaimToken, Body: "stale reply"}); err == nil {
		t.Fatal("stale worker 1 complete unexpectedly succeeded")
	}

	// Worker 2 completes t1 even after a heartbeat bumped version!
	if _, err := e.svc.Heartbeat(ctx, turn.HeartbeatCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID, Attempt: 2, ClaimToken: claim2.ClaimToken}); err != nil {
		t.Fatalf("worker 2 heartbeat: %v", err)
	}
	done1, err := e.svc.Complete(ctx, turn.CompleteCommand{
		Actor:      e.coder,
		Scope:      e.scope,
		TurnID:     t1ID,
		Attempt:    2,
		ClaimToken: claim2.ClaimToken,
		Body:       "CI failed because of missing mock setup.",
		ToolSummaries: []api.ThreadToolSummary{
			{Name: "read_file", Detail: "auth_test.go", Status: "ok", DurationMS: 12},
		},
	})
	if err != nil {
		t.Fatalf("worker 2 complete: %v", err)
	}
	if done1.State != turn.StateDone || done1.ReplyFrameID != turn.ReplyFrameIDFor(t1ID) {
		t.Fatalf("done1 = %+v", done1)
	}

	// Follower t2 MUST remain blocked until done1's reply delivery is confirmed in the room!
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID}); err == nil {
		t.Fatal("follower t2 was claimed while t1 reply delivery was still pending")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("blocked follower err = %v; want version_conflict", err)
	}
	if claimable, err := e.svc.ListClaimableForService(ctx, e.scope, "coder", 10); err != nil || len(claimable) != 0 {
		t.Fatalf("ListClaimableForService while reply pending = (%+v, %v); want empty", claimable, err)
	}
	replyDlv, found, err := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, done1.ReplyFrameID)
	if err != nil || !found {
		t.Fatalf("GetDeliveryByFrame(reply) = (%v, %v)", found, err)
	}
	if err := e.svc.MarkDelivered(ctx, replyDlv, replyDlv.AdmissionOrder); err != nil {
		t.Fatalf("MarkDelivered(reply): %v", err)
	}

	// Now t2 is claimable! Claim t2, then test Bob (operator) cancelling t2 vs late completion.
	c2, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID})
	if err != nil {
		t.Fatalf("claim t2: %v", err)
	}
	// Viewer cannot cancel someone else's turn.
	if _, err := e.svc.Cancel(ctx, turn.CancelCommand{Actor: e.viewer, Scope: e.scope, TurnID: t2ID}); err == nil {
		t.Fatal("viewer was allowed to cancel alice's turn")
	}
	// Bob (operator) cancels t2.
	cancelled, err := e.svc.Cancel(ctx, turn.CancelCommand{Actor: e.bob, Scope: e.scope, TurnID: t2ID, Reason: "operator stop"})
	if err != nil || cancelled.State != turn.StateCancelled {
		t.Fatalf("bob cancel t2 = (%+v, %v)", cancelled, err)
	}
	// Late completion by worker MUST fail and NEVER create a reply delivery!
	if _, err := e.svc.Complete(ctx, turn.CompleteCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID, Attempt: c2.Turn.Attempt, ClaimToken: c2.ClaimToken, Body: "late"}); err == nil {
		t.Fatal("late completion after cancel unexpectedly succeeded")
	}
	if _, found, _ := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, turn.ReplyFrameIDFor(t2ID)); found {
		t.Fatal("cancelled turn must not stage a reply delivery")
	}

	// Budget exhaustion failure is ALWAYS terminal (never retried as transient).
	a3 := e.admitAndConfirm(e.alice, "frm-a3", []string{"service/coder"}, "Budget test", nil)
	t3ID := turn.TurnID(a3.Turns[0].TurnID)
	c3, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t3ID})
	if err != nil {
		t.Fatalf("claim t3: %v", err)
	}
	f3, err := e.svc.Fail(ctx, turn.FailCommand{
		Actor:      e.coder,
		Scope:      e.scope,
		TurnID:     t3ID,
		Attempt:    c3.Turn.Attempt,
		ClaimToken: c3.ClaimToken,
		Code:       "budget_exceeded",
		Reason:     "thread 30-day token budget reached",
		Retryable:  true, // even if caller sets retryable=true, budget_exceeded must be terminal!
	})
	if err != nil || f3.State != turn.StateFailed {
		t.Fatalf("budget fail = (%+v, %v); want terminal failed", f3, err)
	}

	// Deadline reaping sweeps queued turns with no worker online and without NATS.
	a4 := e.admitAndConfirm(e.alice, "frm-a4", []string{"service/coder"}, "Will expire", nil)
	t4ID := turn.TurnID(a4.Turns[0].TurnID)
	e.clock.Advance(35 * time.Minute)
	reaped, err := e.svc.ReapExpired(ctx)
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpired = (%d, %v); want (1, nil)", reaped, err)
	}
	t4, err := e.svc.Read(ctx, e.scope, t4ID)
	if err != nil || t4.State != turn.StateExpired {
		t.Fatalf("t4 after reap = (%+v, %v); want expired", t4, err)
	}
}

func TestTurnFollowupGatingInboxClaimAndTerminalRelease(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := context.Background()

	inboxAdapter, err := work.NewInbox(e.mem, e.mem)
	if err != nil {
		t.Fatalf("work.NewInbox: %v", err)
	}
	inboxAdapter.SetClock(e.clock.Now)

	queryInboxTurns := func(principal identity.Principal) []inbox.Item {
		t.Helper()
		page, err := inboxAdapter.Query(ctx, inbox.Query{
			Scope:     e.scope,
			Principal: principal,
			Kinds:     []inbox.Kind{inbox.KindTurn},
		})
		if err != nil {
			t.Fatalf("inbox.Query(%s): %v", principal.ID, err)
		}
		return page.Items
	}

	// 1. Admit t1 (coder + reviewer-bot) and follow-up t2 (coder).
	a1 := e.admitAndConfirm(e.alice, "frm-gate-1", []string{"service/coder", "service/reviewer-bot"}, "First question", nil)
	a2 := e.admitAndConfirm(e.alice, "frm-gate-2", []string{"service/coder"}, "Follow-up question", nil)
	t1ID := turn.TurnID(a1.Turns[0].TurnID)
	revID := turn.TurnID(a1.Turns[1].TurnID)
	t2ID := turn.TurnID(a2.Turns[0].TurnID)

	// Claim and complete t1 for coder WITHOUT delivering its reply frame.
	c1, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t1ID})
	if err != nil {
		t.Fatalf("claim t1: %v", err)
	}
	done1, err := e.svc.Complete(ctx, turn.CompleteCommand{
		Actor:      e.coder,
		Scope:      e.scope,
		TurnID:     t1ID,
		Attempt:    c1.Turn.Attempt,
		ClaimToken: c1.ClaimToken,
		Body:       "First answer",
	})
	if err != nil {
		t.Fatalf("complete t1: %v", err)
	}

	// Coder's follower t2 MUST be hidden from inbox, hidden from ListClaimableForService,
	// and rejected by direct Claim while t1's reply delivery is pending.
	if items := queryInboxTurns(e.coder); len(items) != 0 {
		t.Fatalf("coder inbox while reply pending = %+v; want empty", items)
	}
	if claimable, err := e.svc.ListClaimableForService(ctx, e.scope, "coder", 10); err != nil || len(claimable) != 0 {
		t.Fatalf("coder ListClaimableForService while reply pending = (%+v, %v); want empty", claimable, err)
	}
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID}); err == nil {
		t.Fatal("coder follower t2 was claimed while t1 reply delivery was pending")
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("blocked claim err = %v; want version_conflict", err)
	}

	// Independent service lane (reviewer-bot) in the SAME thread MUST NOT be blocked by coder's pending reply!
	if items := queryInboxTurns(e.revBot); len(items) != 1 || items[0].TurnID != string(revID) {
		t.Fatalf("reviewer-bot inbox = %+v; want %s unaffected by coder pending reply", items, revID)
	}

	// Deliver t1's reply -> coder's t2 immediately becomes discoverable and claimable.
	replyDlv, found, err := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, done1.ReplyFrameID)
	if err != nil || !found {
		t.Fatalf("GetDeliveryByFrame(reply) = (%v, %v)", found, err)
	}
	if err := e.svc.MarkDelivered(ctx, replyDlv, replyDlv.AdmissionOrder); err != nil {
		t.Fatalf("MarkDelivered(reply): %v", err)
	}
	if items := queryInboxTurns(e.coder); len(items) != 1 || items[0].TurnID != string(t2ID) {
		t.Fatalf("coder inbox after reply delivered = %+v; want %s", items, t2ID)
	}
	if claimable, err := e.svc.ListClaimableForService(ctx, e.scope, "coder", 10); err != nil || len(claimable) != 1 || claimable[0].Turn.ID != t2ID {
		t.Fatalf("coder ListClaimableForService after reply delivered = (%+v, %v); want %s", claimable, err, t2ID)
	}

	// 2. Failed head MUST stage no reply delivery and release lane immediately.
	a3 := e.admitAndConfirm(e.alice, "frm-gate-3", []string{"service/coder"}, "After failure", nil)
	t3ID := turn.TurnID(a3.Turns[0].TurnID)
	c2, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t2ID})
	if err != nil {
		t.Fatalf("claim t2: %v", err)
	}
	if _, err := e.svc.Fail(ctx, turn.FailCommand{
		Actor:      e.coder,
		Scope:      e.scope,
		TurnID:     t2ID,
		Attempt:    c2.Turn.Attempt,
		ClaimToken: c2.ClaimToken,
		Code:       "execution_failed",
		Reason:     "terminal crash",
		Retryable:  false,
	}); err != nil {
		t.Fatalf("fail t2: %v", err)
	}
	if items := queryInboxTurns(e.coder); len(items) != 1 || items[0].TurnID != string(t3ID) {
		t.Fatalf("coder inbox after failed head = %+v; want %s immediately", items, t3ID)
	}

	// 3. Cancelled head MUST stage no reply delivery and release lane immediately.
	a4 := e.admitAndConfirm(e.alice, "frm-gate-4", []string{"service/coder"}, "After cancel", nil)
	t4ID := turn.TurnID(a4.Turns[0].TurnID)
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t3ID}); err != nil {
		t.Fatalf("claim t3: %v", err)
	}
	if _, err := e.svc.Cancel(ctx, turn.CancelCommand{Actor: e.alice, Scope: e.scope, TurnID: t3ID, Reason: "stop"}); err != nil {
		t.Fatalf("cancel t3: %v", err)
	}
	if items := queryInboxTurns(e.coder); len(items) != 1 || items[0].TurnID != string(t4ID) {
		t.Fatalf("coder inbox after cancelled head = %+v; want %s immediately", items, t4ID)
	}

	// 4. Max-attempts expired head releases lane immediately once expired on claim.
	a5 := e.admitAndConfirm(e.alice, "frm-gate-5", []string{"service/coder"}, "After max attempts", nil)
	t5ID := turn.TurnID(a5.Turns[0].TurnID)
	for attempt := 1; attempt <= turn.DefaultMaxAttempts; attempt++ {
		if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t4ID}); err != nil {
			t.Fatalf("claim t4 attempt %d: %v", attempt, err)
		}
		e.clock.Advance(turn.DefaultLeaseDuration + time.Second)
	}
	// Exceeded maxAttempts: next claim attempt expires t4 terminally.
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t4ID}); err == nil {
		t.Fatal("expected max_attempts expiration error on t4")
	}
	t4After, err := e.svc.Read(ctx, e.scope, t4ID)
	if err != nil || t4After.State != turn.StateExpired {
		t.Fatalf("t4 after max attempts = (%+v, %v); want expired", t4After, err)
	}
	if items := queryInboxTurns(e.coder); len(items) != 1 || items[0].TurnID != string(t5ID) {
		t.Fatalf("coder inbox after max-attempts expired head = %+v; want %s immediately", items, t5ID)
	}

	// 5. Deadlined head releases lane immediately once expired on claim or reaped.
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t5ID}); err != nil {
		t.Fatalf("claim t5: %v", err)
	}
	// Advance 20m and admit follower t6 (so t6 gets a fresher deadline than t5).
	e.clock.Advance(20 * time.Minute)
	a6 := e.admitAndConfirm(e.alice, "frm-gate-6", []string{"service/coder"}, "After deadline", nil)
	t6ID := turn.TurnID(a6.Turns[0].TurnID)
	// Advance another 15m so t5's 30m deadline has elapsed while t6 still has 15m left.
	e.clock.Advance(15 * time.Minute)
	// Attempting to claim deadlined t5 expires it immediately and unblocks t6.
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t5ID}); err == nil {
		t.Fatal("expected deadline_expired on t5")
	} else if class, _ := fault.ClassOf(err); class != fault.DeadlineExpired {
		t.Fatalf("deadlined t5 err = %v; want deadline_expired", err)
	}
	t5After, err := e.svc.Read(ctx, e.scope, t5ID)
	if err != nil || t5After.State != turn.StateExpired {
		t.Fatalf("t5 after deadlined claim = (%+v, %v); want expired", t5After, err)
	}
	if items := queryInboxTurns(e.coder); len(items) != 1 || items[0].TurnID != string(t6ID) {
		t.Fatalf("coder inbox after deadlined head = %+v; want %s immediately", items, t6ID)
	}
	if _, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: t6ID}); err != nil {
		t.Fatalf("claim t6 after deadlined t5 released lane: %v", err)
	}
}

func TestTurnPaginationReapAndPurgeBeyondFirstPage(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &fakeClock{now: now}
	mem := memory.NewWithClock(clk.Now)
	ids := &seqIDSource{}

	scope1 := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	scope2 := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-2"}

	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: "tenant-1"}, store.Unit{
		Writes: []store.Write{
			{Table: "tenants", ID: "tenant-1", Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": now}},
			{Table: "projects", ID: "proj-1", Insert: true, Values: map[string]any{"name": "App1", "version": int64(1), "created_at": now}},
			{Table: "projects", ID: "proj-2", Insert: true, Values: map[string]any{"name": "App2", "version": int64(1), "created_at": now}},
		},
	}); err != nil {
		t.Fatalf("seed tenant/projects: %v", err)
	}
	for _, sc := range []tenancy.Scope{scope1, scope2} {
		pid := string(sc.ProjectID)
		if _, err := mem.Execute(ctx, sc, store.Unit{
			Writes: []store.Write{
				{Table: "memberships", ID: "m-alice-" + pid, Insert: true, Values: map[string]any{"principal_id": "alice", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": now}},
				{Table: "services", ID: "coder-" + pid, Insert: true, Values: map[string]any{"name": "coder-" + pid, "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
				{Table: "threads", ID: "thr-big-" + pid, Insert: true, Values: map[string]any{
					"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
					"initiator_id": "alice", "title": "Pagination", "next_admission_seq": int64(0),
					"plan_revision": int64(0), "last_activity_at": now, "created_at": now,
				}},
			},
		}); err != nil {
			t.Fatalf("seed scope %s: %v", sc.ProjectID, err)
		}
	}

	idAdapter, err := identitystore.New(identitystore.Config{Executor: mem, Scanner: mem, Clock: clk})
	if err != nil {
		t.Fatalf("identitystore.New: %v", err)
	}
	turnStore, err := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return []tenancy.Scope{scope1, scope2}, nil
	})
	if err != nil {
		t.Fatalf("work.NewTurns: %v", err)
	}
	svc, err := turn.NewService(turn.ServiceConfig{
		Store:              turnStore,
		Services:           idAdapter,
		Authority:          idAdapter,
		Clock:              clk,
		IDs:                ids,
		MaxQueuedPerLane:   1000,
		MaxPendingDelivery: 1000,
	})
	if err != nil {
		t.Fatalf("turn.NewService: %v", err)
	}

	alice1 := identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope1, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}
	alice2 := identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope2, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}

	// Seed 510 fresh turns + pending deliveries directly into scope1 (crosses both
	// 200-row reap cap and 500-row MaxQueryLimit quickly without O(N^2) test setup).
	const totalScope1 = 520
	seedWrites := make([]store.Write, 0, (totalScope1-10)*2)
	for i := 0; i < totalScope1-10; i++ {
		frameID := fmt.Sprintf("frm-s1-%04d", i)
		turnID := fmt.Sprintf("turn-s1-%04d", i)
		dlvID := fmt.Sprintf("dlv-s1-%04d", i)
		order := int64(i + 1)
		hash := turn.ComputeFrameContentHash(scope1, "thr-big-proj-1", "alice", thread.KindChat, []string{"service/coder-proj-1"}, fmt.Sprintf("msg %d", i), nil, nil)
		payloadBytes := []byte(fmt.Sprintf(`{"id":%q,"ts":"2026-12-11T12:00:00Z","kind":"chat","author":"human/alice","mentions":["service/coder-proj-1"],"body":"msg %d"}`, frameID, i))
		seedWrites = append(seedWrites,
			store.Write{
				Table:  store.ThreadDeliveriesTable,
				ID:     dlvID,
				Insert: true,
				Values: map[string]any{
					"thread_id":       "thr-big-proj-1",
					"frame_id":        frameID,
					"kind":            string(turn.DeliveryKindInput),
					"actor_id":        "alice",
					"content_sha256":  hash[:],
					"admission_order": order,
					"payload":         payloadBytes,
					"state":           string(turn.DeliveryStatePending),
					"attempts":        int64(0),
					"created_at":      now,
				},
			},
			store.Write{
				Table:  store.TurnsTable,
				ID:     turnID,
				Insert: true,
				Values: map[string]any{
					"thread_id":       "thr-big-proj-1",
					"service_id":      "coder-proj-1",
					"invoked_by":      "alice",
					"frame_id":        frameID,
					"admission_seq":   order,
					"mode":            "chat",
					"session_policy":  "reuse",
					"prompt":          fmt.Sprintf("msg %d", i),
					"pinned_context":  []byte(`{}`),
					"state":           string(turn.StateQueued),
					"version":         int64(1),
					"attempt":         int64(0),
					"deadline":        now.Add(30 * time.Minute),
					"input_confirmed": true,
					"created_at":      now,
					"updated_at":      now,
				},
			},
		)
	}
	if _, err := mem.Execute(ctx, scope1, store.Unit{
		Writes: append([]store.Write{{
			Table:  "threads",
			ID:     "thr-big-proj-1",
			Expect: map[string]any{"next_admission_seq": int64(0)},
			Values: map[string]any{"next_admission_seq": int64(totalScope1 - 10)},
		}}, seedWrites...),
	}); err != nil {
		t.Fatalf("seed 510 rows in scope1: %v", err)
	}

	// Verify ListTurns and ListPendingDeliveries do NOT clamp limit > 500 down to 100.
	// Add 10 more in scope1 (with expired deadline by inserting via CommitAdmit / earlier clock) and 10 in scope2.
	expiredClock := &fakeClock{now: now.Add(-40 * time.Minute)}
	expiredSvc, err := turn.NewService(turn.ServiceConfig{
		Store:              turnStore,
		Services:           idAdapter,
		Authority:          idAdapter,
		Clock:              expiredClock,
		IDs:                ids,
		MaxQueuedPerLane:   1000,
		MaxPendingDelivery: 1000,
	})
	if err != nil {
		t.Fatalf("expiredSvc: %v", err)
	}
	var expiredIDsScope1 []turn.TurnID
	for i := 0; i < 10; i++ {
		res, err := expiredSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    alice1,
			Scope:    scope1,
			ThreadID: "thr-big-proj-1",
			Frame: thread.Frame{
				ID:       fmt.Sprintf("frm-s1-exp-%02d", i),
				TS:       expiredClock.Now(),
				Kind:     thread.KindChat,
				Author:   "human/alice",
				Mentions: []string{"service/coder-proj-1"},
				Body:     "expired tail in scope1",
			},
		})
		if err != nil {
			t.Fatalf("AdmitFrame scope1 expired[%d]: %v", i, err)
		}
		expiredIDsScope1 = append(expiredIDsScope1, turn.TurnID(res.Turns[0].TurnID))
	}
	var expiredIDsScope2 []turn.TurnID
	for i := 0; i < 10; i++ {
		res, err := expiredSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    alice2,
			Scope:    scope2,
			ThreadID: "thr-big-proj-2",
			Frame: thread.Frame{
				ID:       fmt.Sprintf("frm-s2-exp-%02d", i),
				TS:       expiredClock.Now(),
				Kind:     thread.KindChat,
				Author:   "human/alice",
				Mentions: []string{"service/coder-proj-2"},
				Body:     "expired tail in scope2",
			},
		})
		if err != nil {
			t.Fatalf("AdmitFrame scope2 expired[%d]: %v", i, err)
		}
		expiredIDsScope2 = append(expiredIDsScope2, turn.TurnID(res.Turns[0].TurnID))
	}

	gotTurns, err := turnStore.ListTurns(ctx, scope1, turn.ListFilter{ThreadID: "thr-big-proj-1", Limit: 600})
	if err != nil || len(gotTurns) != totalScope1 {
		t.Fatalf("ListTurns(limit=600) = (%d, %v); want %d", len(gotTurns), err, totalScope1)
	}
	gotPending, err := turnStore.ListPendingDeliveries(ctx, scope1, "thr-big-proj-1", 600)
	if err != nil || len(gotPending) != totalScope1 {
		t.Fatalf("ListPendingDeliveries(limit=600) = (%d, %v); want %d", len(gotPending), err, totalScope1)
	}

	// ReapExpired MUST reap all 20 expired turns at the tail across both scopes (beyond 200 and 500!).
	reaped, err := svc.ReapExpired(ctx)
	if err != nil || reaped != 20 {
		t.Fatalf("ReapExpired = (%d, %v); want (20, nil)", reaped, err)
	}
	for _, tid := range expiredIDsScope1 {
		tr, err := svc.Read(ctx, scope1, tid)
		if err != nil || tr.State != turn.StateExpired {
			t.Fatalf("scope1 tail turn %s = (%s, %v); want expired", tid, tr.State, err)
		}
	}
	for _, tid := range expiredIDsScope2 {
		tr, err := svc.Read(ctx, scope2, tid)
		if err != nil || tr.State != turn.StateExpired {
			t.Fatalf("scope2 tail turn %s = (%s, %v); want expired", tid, tr.State, err)
		}
	}

	// PurgeThreadTurnsAndDeliveries MUST delete ALL 520 turns (not just the first 500!).
	if err := turnStore.PurgeThreadTurnsAndDeliveries(ctx, scope1, "thr-big-proj-1", clk.Now()); err != nil {
		t.Fatalf("PurgeThreadTurnsAndDeliveries: %v", err)
	}
	remaining, err := turnStore.ListTurns(ctx, scope1, turn.ListFilter{ThreadID: "thr-big-proj-1", IncludeAll: true})
	if err != nil || len(remaining) != 0 {
		t.Fatalf("remaining turns after purge = (%d, %v); want 0", len(remaining), err)
	}
	stillPending, err := turnStore.ListPendingDeliveries(ctx, scope1, "thr-big-proj-1", 0)
	if err != nil || len(stillPending) != 0 {
		t.Fatalf("remaining pending deliveries after purge = (%d, %v); want 0", len(stillPending), err)
	}
}

func TestTurnReplayStabilityAfterRefusalDeliveryAndPurge(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := context.Background()

	// Fill coder's queue (5 queued turns) so the next frame has mixed queued + refused targets.
	for i := 0; i < turn.MaxQueuedPerLane; i++ {
		e.admitAndConfirm(e.alice, fmt.Sprintf("frm-fill-%d", i), []string{"service/coder"}, fmt.Sprintf("fill %d", i), nil)
	}
	origFrame := thread.Frame{
		ID:       "frm-stable-1",
		TS:       e.clock.Now(),
		Kind:     thread.KindChat,
		Author:   "human/alice",
		Mentions: []string{"service/coder", "service/reviewer-bot", "service/disabled-bot"},
		Body:     "Mixed outcomes",
		Refs:     []string{"git:main"},
		Meta:     map[string]string{"mode": "chat"},
	}
	first, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    origFrame,
	})
	if err != nil {
		t.Fatalf("AdmitFrame(first): %v", err)
	}
	if len(first.Turns) != 3 ||
		first.Turns[0].Status != api.ThreadTurnStatusQueueFull ||
		first.Turns[1].Status != api.ThreadTurnStatusQueued ||
		first.Turns[2].Status != api.ThreadTurnStatusUnavailable {
		t.Fatalf("first outcomes = %+v", first.Turns)
	}

	// Cancel all 5 queued fill turns for coder so coder now has queue space!
	active, _ := e.turnStore.ListTurns(ctx, e.scope, turn.ListFilter{ThreadID: e.threadID, ServiceID: "coder", ActiveOnly: true, IncludeAll: true})
	for _, tr := range active {
		if _, err := e.svc.Cancel(ctx, turn.CancelCommand{Actor: e.alice, Scope: e.scope, TurnID: tr.ID}); err != nil {
			t.Fatalf("cancel fill turn %s: %v", tr.ID, err)
		}
	}

	// Replay BEFORE delivery MUST NOT re-evaluate coder (must preserve queue_full) and returns exact same IDs.
	replayPending, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    origFrame,
	})
	if err != nil {
		t.Fatalf("replayPending: %v", err)
	}
	if !replayPending.Replayed || replayPending.FrameID != first.FrameID || replayPending.DeliveryID != first.DeliveryID ||
		replayPending.DeliveryStatus != api.ThreadDeliveryStatusPending ||
		len(replayPending.Turns) != 3 ||
		replayPending.Turns[0].Status != api.ThreadTurnStatusQueueFull ||
		replayPending.Turns[1].TurnID != first.Turns[1].TurnID ||
		replayPending.Turns[2].Status != api.ThreadTurnStatusUnavailable {
		t.Fatalf("replayPending = %+v; want exact match with %+v", replayPending, first)
	}

	// Deliver, then replay AFTER delivery -> exact same outcomes + confirmed BrokerSeq.
	dlv, found, err := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, origFrame.ID)
	if err != nil || !found {
		t.Fatalf("GetDeliveryByFrame: found=%v err=%v", found, err)
	}
	if err := e.svc.MarkDelivered(ctx, dlv, 42); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	replayDelivered, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    origFrame,
	})
	if err != nil || !replayDelivered.Replayed || replayDelivered.BrokerSeq != 42 ||
		replayDelivered.DeliveryStatus != api.ThreadDeliveryStatusDelivered ||
		replayDelivered.Turns[0].Status != api.ThreadTurnStatusQueueFull ||
		replayDelivered.Turns[1].TurnID != first.Turns[1].TurnID {
		t.Fatalf("replayDelivered = (%+v, %v)", replayDelivered, err)
	}

	// Different actor reusing occupied frame ID MUST be refused with ChangedIdempotencyContent.
	if _, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.bob,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    origFrame,
	}); err == nil {
		t.Fatal("different actor reusing frame ID unexpectedly succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
		t.Fatalf("different actor err = %v; want changed_idempotency_content", err)
	}

	// Purge thread -> content-free receipt survives, replay still returns exact outcomes, changed content still refused.
	if err := e.turnStore.PurgeThreadTurnsAndDeliveries(ctx, e.scope, e.threadID, e.clock.Now()); err != nil {
		t.Fatalf("PurgeThreadTurnsAndDeliveries: %v", err)
	}
	replayPurged, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    origFrame,
	})
	if err != nil || !replayPurged.Replayed || replayPurged.BrokerSeq != 42 ||
		replayPurged.DeliveryStatus != api.ThreadDeliveryStatusDelivered ||
		replayPurged.Turns[1].TurnID != first.Turns[1].TurnID {
		t.Fatalf("replayPurged = (%+v, %v)", replayPurged, err)
	}
	mutated := origFrame.Clone()
	mutated.Refs = []string{"git:other"}
	if _, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame:    mutated,
	}); err == nil {
		t.Fatal("mutated refs reusing purged frame ID unexpectedly succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
		t.Fatalf("mutated refs err = %v; want changed_idempotency_content", err)
	}

	// Empty-slice vs nil mentions/refs must compute identical content hashes across JSON roundtrips.
	emptyFrame := thread.Frame{
		ID:       "frm-empty-slices",
		TS:       e.clock.Now(),
		Kind:     thread.KindChat,
		Author:   "human/alice",
		Mentions: []string{},
		Refs:     []string{},
		Body:     "Hello",
	}
	h1 := turn.ComputeFrameContentHash(e.scope, e.threadID, e.alice.ID, emptyFrame.Kind, emptyFrame.Mentions, emptyFrame.Body, emptyFrame.Refs, nil)
	h2 := turn.ComputeFrameContentHash(e.scope, e.threadID, e.alice.ID, emptyFrame.Kind, nil, emptyFrame.Body, nil, map[string]string{})
	if h1 != h2 {
		t.Fatal("ComputeFrameContentHash differed between empty slices/maps and nil")
	}
}

func TestListForThreadReturnsLatestAndActiveTurnsBeyondLimit50(t *testing.T) {
	ctx := context.Background()
	e := newTurnTestEnv(t)

	// Seed 60 completed turns plus 1 active queued turn (#61).
	for i := 1; i <= 60; i++ {
		frameID := fmt.Sprintf("frm-old-%03d", i)
		admit, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    e.alice,
			Scope:    e.scope,
			ThreadID: e.threadID,
			Frame: thread.Frame{
				ID:       frameID,
				TS:       e.clock.Now(),
				Kind:     thread.KindPrompt,
				Author:   "human/alice",
				Mentions: []string{"service/coder"},
				Body:     fmt.Sprintf("turn %d", i),
			},
		})
		if err != nil {
			t.Fatalf("AdmitFrame %d: %v", i, err)
		}
		if _, err := e.svc.Cancel(ctx, turn.CancelCommand{
			Actor:  e.alice,
			Scope:  e.scope,
			TurnID: turn.TurnID(admit.Turns[0].TurnID),
			Reason: "done",
		}); err != nil {
			t.Fatalf("Cancel %d: %v", i, err)
		}
	}

	admitActive, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    e.alice,
		Scope:    e.scope,
		ThreadID: e.threadID,
		Frame: thread.Frame{
			ID:       "frm-active-61",
			TS:       e.clock.Now(),
			Kind:     thread.KindPrompt,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "latest active turn",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame active: %v", err)
	}
	activeID := turn.TurnID(admitActive.Turns[0].TurnID)

	got, err := e.svc.ListForThread(ctx, e.scope, e.threadID, false, 50)
	if err != nil {
		t.Fatalf("ListForThread: %v", err)
	}
	if len(got) != 50 {
		t.Fatalf("len(ListForThread(limit=50)) = %d; want 50", len(got))
	}
	if got[len(got)-1].ID != activeID {
		t.Fatalf("last returned turn = %q; want latest active turn %q", got[len(got)-1].ID, activeID)
	}
	if got[0].AdmissionSeq <= 10 {
		t.Fatalf("first returned admission_seq = %d; want recent window (>10)", got[0].AdmissionSeq)
	}
}
