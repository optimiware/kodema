package work_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
)

func TestTurnSubmissionFreezesCheckoutAndPlan(t *testing.T) {
	ctx := t.Context()
	tip := strings.Repeat("a", 40)
	calls := 0
	e := newTurnTestEnvWithCheckout(t, func(_ context.Context, actor identity.Principal, meta turn.ThreadMeta, commit turn.CommitCheckout) error {
		calls++
		if actor.ID != "alice" || meta.Repository != "legacy/path" || meta.WorkRef != "refs/heads/topic" {
			t.Fatal("wrong checkout request")
		}
		pin := meta.PinnedContext
		pin.RepositoryResourceID, pin.WorkCommit = "repo", tip
		return commit(pin, nil)
	})
	res := e.admitAndConfirm(e.alice, "legacy", []string{"service/coder", "service/reviewer-bot"}, "why?", map[string]string{
		"repository": "legacy/path", "base_ref": "refs/heads/topic",
	})
	if calls != 1 {
		t.Fatalf("checkout observations: %d", calls)
	}
	original := tip
	tip = strings.Repeat("b", 40)
	cmd := turn.ClaimCommand{
		Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID),
	}
	first, err := e.svc.Claim(ctx, cmd)
	if err != nil || first.Turn.PinnedContext.Repository != "legacy/path" ||
		first.Turn.PinnedContext.WorkRef != "refs/heads/topic" || first.Turn.PinnedContext.WorkCommit != original {
		t.Fatalf("first claim = %+v: %v", first.Turn.PinnedContext, err)
	}
	e.clock.Advance(turn.DefaultLeaseDuration)
	reclaim, err := e.svc.Claim(ctx, cmd)
	if err != nil || reclaim.Turn.PinnedContext != first.Turn.PinnedContext {
		t.Fatalf("reclaim changed legacy pin: %+v / %v", reclaim.Turn.PinnedContext, err)
	}
	key := api.KVKeyPrefix + strings.Repeat("1", 64)
	proposal := turn.CompleteCommand{
		Actor: e.coder, Scope: e.scope, TurnID: cmd.TurnID, Attempt: reclaim.Turn.Attempt, ClaimToken: reclaim.ClaimToken,
		Body: "proposal", PlanRef: "kv://" + key, ExpectedPlanRevision: new(uint64),
	}
	for _, bad := range []string{"", " " + key, "session:private"} {
		invalid := proposal
		invalid.PlanRef = bad
		if _, err := e.svc.Complete(ctx, invalid); err == nil {
			t.Errorf("accepted malformed plan %q", bad)
		}
	}
	exhausted := proposal
	exhausted.ExpectedPlanRevision = new(uint64(api.MaxSafeRevision))
	if _, err := e.svc.Complete(ctx, exhausted); err == nil {
		t.Fatal("accepted exhausted revision")
	}
	selected, err := e.svc.Complete(ctx, proposal)
	if err != nil || selected.Result == nil || selected.Result.PlanSelected == nil ||
		!*selected.Result.PlanSelected || selected.Result.PlanRef != key || selected.Result.PlanRevision != 1 {
		t.Fatalf("selection = %+v / %v", selected.Result, err)
	}
	other, err := e.svc.Claim(ctx, turn.ClaimCommand{
		Actor: e.revBot, Scope: e.scope, TurnID: turn.TurnID(res.Turns[1].TurnID),
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := other.Turn.PinnedContext; p.PlanRevision != 0 || p.PlanRef != "" || p.WorkCommit != original || calls != 1 {
		t.Fatalf("first claim replaced the observed plan fence: %+v", p)
	}
	proposal.Actor, proposal.TurnID = e.revBot, other.Turn.ID
	proposal.Attempt, proposal.ClaimToken = other.Turn.Attempt, other.ClaimToken
	proposal.PlanRef = api.NormalizeKVURI(api.KVKeyPrefix + strings.Repeat("2", 64))
	proposal.ExpectedPlanRevision = new(uint64(1)) // guessed latest, not the observed zero
	stale, err := e.svc.Complete(ctx, proposal)
	if err != nil || stale.Result == nil || stale.Result.PlanSelected == nil ||
		*stale.Result.PlanSelected || stale.Result.PlanRevision != 0 {
		t.Fatalf("stale result = %+v / %v", stale.Result, err)
	}
	meta, err := e.turnStore.GetThreadMeta(ctx, e.scope, e.threadID)
	if err != nil || meta.PlanRevision != 1 || meta.PlanRef != key {
		t.Fatalf("plan changed: %+v / %v", meta, err)
	}
}

type failingTurnRead struct {
	store.Executor
	target string
}

func (f failingTurnRead) Read(ctx context.Context, scope tenancy.Scope, table, key string) (store.Row, error) {
	if table == store.TurnsTable && key == f.target {
		return store.Row{}, fault.New(fault.DependencyUnavailable, "transient read error")
	}
	return f.Executor.Read(ctx, scope, table, key)
}

func TestTurnDeliveryRetriesAllAgentsAfterTransientReadFailure(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := t.Context()
	res, err := e.svc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor: e.alice, Scope: e.scope, ThreadID: e.threadID,
		Frame: thread.Frame{ID: "retry", TS: e.clock.Now(), Kind: thread.KindChat, Author: "human/alice",
			Body: "hello", Mentions: []string{"service/coder", "service/reviewer-bot"}},
	})
	if err != nil || len(res.Turns) != 2 {
		t.Fatalf("admission: %+v / %v", res, err)
	}
	ids := []turn.TurnID{turn.TurnID(res.Turns[0].TurnID), turn.TurnID(res.Turns[1].TurnID)}
	adapter, err := work.NewTurns(failingTurnRead{e.mem, res.Turns[1].TurnID}, e.mem, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = adapter.CommitMarkDelivered(ctx, turn.MarkDeliveredUnit{
		Scope: e.scope, ThreadID: e.threadID, DeliveryID: res.DeliveryID, FrameID: res.FrameID,
		Kind: turn.DeliveryKindInput, TurnIDs: ids, BrokerSeq: 1, At: e.clock.Now(),
	})
	if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
		t.Fatalf("transient read failure was swallowed: %v", err)
	}
	d, ok, err := e.turnStore.GetDeliveryByFrame(ctx, e.scope, e.threadID, res.FrameID)
	if err != nil || !ok || d.State != turn.DeliveryStatePending || d.Payload == nil {
		t.Fatalf("lost pending delivery: %+v / %v", d, err)
	}
	for _, confirmed := range []bool{false, true} {
		if confirmed {
			if err := e.svc.MarkDelivered(ctx, d, 1); err != nil {
				t.Fatal(err)
			}
		}
		for _, tid := range ids {
			tr, err := e.svc.Read(ctx, e.scope, tid)
			if err != nil || tr.InputConfirmed != confirmed {
				t.Fatalf("turn %s confirmation=%v, want %v: %v", tid, tr.InputConfirmed, confirmed, err)
			}
		}
	}
}

func TestLegacyRepoFreeTurnAndDisplayOnlyPlan(t *testing.T) {
	e := newTurnTestEnv(t)
	res := e.admitAndConfirm(e.alice, "chat", []string{"service/coder"}, "hi", nil)
	cmd := turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID)}
	foreign := cmd
	foreign.Actor.Scope.ProjectID = "other"
	_, err := e.svc.Claim(t.Context(), foreign)
	if class, _ := fault.ClassOf(err); class != fault.Forbidden {
		t.Fatalf("wrong-scope claim: %v", err)
	}
	claim, err := e.svc.Claim(t.Context(), cmd)
	if err != nil || claim.Turn.PinnedContext != (turn.PinnedContext{}) {
		t.Fatalf("repository-free claim: %+v / %v", claim.Turn.PinnedContext, err)
	}
	done, err := e.svc.Complete(t.Context(), turn.CompleteCommand{
		Actor: e.coder, Scope: e.scope, TurnID: cmd.TurnID, Attempt: 1, ClaimToken: claim.ClaimToken,
		Body: "hi", PlanRef: "opaque-legacy-pointer",
	})
	if err != nil || done.Result == nil || done.Result.PlanRef != "opaque-legacy-pointer" ||
		done.Result.PlanSelected != nil || done.Result.PlanRevision != 0 {
		t.Fatalf("display-only proposal: %+v / %v", done.Result, err)
	}
}

func TestTurnClaimUsesTransactionClock(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := t.Context()
	res := e.admitAndConfirm(e.alice, "claim-window", []string{"service/coder"}, "hello", nil)
	id := turn.TurnID(res.Turns[0].TurnID)
	queued, err := e.svc.Read(ctx, e.scope, id)
	if err != nil {
		t.Fatal(err)
	}
	now := e.clock.Now()
	first := turn.ClaimUnit{
		Scope: e.scope, TurnID: id, ThreadID: e.threadID, ServiceID: queued.ServiceID, ServiceVersion: 1,
		ExpectedVersion: queued.Version, ExpectedState: turn.StateQueued, ExpectedPin: queued.PinnedContext,
		NextAttempt: 1, ClaimedAt: now.Add(-turn.DefaultLeaseDuration), LeaseExpiresAt: now, At: now,
	}
	if err := e.turnStore.CommitClaim(ctx, first); !faultIs(err, fault.DeadlineExpired) {
		t.Fatalf("delayed first claim at proposed expiry: %v", err)
	}
	first.LeaseExpiresAt = now.Add(123 * time.Nanosecond)
	if err := e.turnStore.CommitClaim(ctx, first); !faultIs(err, fault.DeadlineExpired) {
		t.Fatalf("sub-microsecond remainder extended a persisted lease: %v", err)
	}
	claim, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: id})
	if err != nil || claim.Turn.Attempt != 1 {
		t.Fatalf("first valid claim: %v", err)
	}
	expiry := *claim.Turn.LeaseExpiresAt
	reclaim := turn.ClaimUnit{
		Scope: e.scope, TurnID: id, ThreadID: e.threadID, ServiceID: queued.ServiceID, ServiceVersion: 1,
		ExpectedVersion: claim.Turn.Version, ExpectedState: turn.StateRunning, ExpectedPin: claim.Turn.PinnedContext,
		ExpectedAttempt: 1, ExpectedLease: &expiry, NextAttempt: 2,
		ClaimedAt: expiry, LeaseExpiresAt: expiry.Add(turn.DefaultLeaseDuration), At: expiry,
	}
	e.clock.Advance(turn.DefaultLeaseDuration - time.Second)
	if err := e.turnStore.CommitClaim(ctx, reclaim); !faultIs(err, fault.VersionConflict) {
		t.Fatalf("fast replica acquired an active lease: %v", err)
	}
	e.clock.Advance(time.Second)
	if err := e.turnStore.CommitClaim(ctx, reclaim); err != nil {
		t.Fatalf("reclaim at exact prior expiry: %v", err)
	}
}

func faultIs(err error, want fault.Class) bool {
	got, ok := fault.ClassOf(err)
	return ok && got == want
}

func TestTurnExpirationRequiresElapsedTransactionTime(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := t.Context()
	res := e.admitAndConfirm(e.alice, "fast-reaper", []string{"service/coder"}, "hello", nil)
	cmd := turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID)}
	var last turn.ClaimResult
	for i := 0; i < turn.DefaultMaxAttempts; i++ {
		if i > 0 {
			e.clock.Advance(turn.DefaultLeaseDuration)
		}
		var err error
		last, err = e.svc.Claim(ctx, cmd)
		if err != nil {
			t.Fatal(err)
		}
	}
	for code, expiry := range map[string]time.Time{
		"lease_expired": *last.Turn.LeaseExpiresAt, "deadline_expired": last.Turn.Deadline,
	} {
		err := e.turnStore.CommitExpire(ctx, turn.ExpireUnit{
			Scope: e.scope, TurnID: cmd.TurnID, ExpectedState: turn.StateRunning,
			ExpectedVersion: last.Turn.Version, ExpectedExpiry: expiry, FailureCode: code, At: expiry,
		})
		if !faultIs(err, fault.VersionConflict) {
			t.Fatalf("fast %s changed the live attempt: %v", code, err)
		}
	}
	e.clock.Advance(turn.DefaultLeaseDuration)
	if count, err := e.svc.ReapExpired(ctx); err != nil || count != 1 {
		t.Fatalf("reap at exact final expiry: %d, %v", count, err)
	}
}

func TestTurnHeartbeatAtExactLeaseBoundaryCannotRenew(t *testing.T) {
	e := newTurnTestEnv(t)
	ctx := t.Context()
	res := e.admitAndConfirm(e.alice, "expiry", []string{"service/coder"}, "hello", nil)
	claim, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID)})
	if err != nil {
		t.Fatal(err)
	}
	unit := turn.HeartbeatUnit{
		Scope: e.scope, TurnID: claim.Turn.ID, ExpectedAttempt: claim.Turn.Attempt, ServiceVersion: 1,
		ExpectedClaimHash:  turn.HashClaimToken(claim.ClaimToken),
		NextLeaseExpiresAt: claim.Turn.LeaseExpiresAt.Add(turn.DefaultLeaseDuration), At: e.clock.Now(),
	}
	// Advance the transaction clock to equality after preparing the unit,
	// without updating the version, lease, claim proof or any other row.
	e.clock.Advance(turn.DefaultLeaseDuration)
	err = e.turnStore.CommitHeartbeat(ctx, unit)
	if class, _ := fault.ClassOf(err); class != fault.DeadlineExpired {
		t.Fatalf("renewal exactly at lease expiry: %v", err)
	}
	got, err := e.svc.Read(ctx, e.scope, claim.Turn.ID)
	if err != nil || got.Version != claim.Turn.Version || !got.LeaseExpiresAt.Equal(e.clock.Now()) {
		t.Fatalf("expired heartbeat altered the lease: %+v / %v", got, err)
	}
}
