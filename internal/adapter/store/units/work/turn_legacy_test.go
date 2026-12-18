package work_test

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
)

func TestLegacyTurnClaimSupplementAndPlanSelection(t *testing.T) {
	ctx := t.Context()
	e := newTurnTestEnv(t)
	res := e.admitAndConfirm(e.alice, "legacy", []string{"service/coder", "service/reviewer-bot"}, "why?", map[string]string{
		"repository": "legacy/path", "base_ref": "refs/heads/topic",
	})
	cmd := turn.ClaimCommand{
		Actor: e.coder, Scope: e.scope, TurnID: turn.TurnID(res.Turns[0].TurnID),
		PinnedContext: &turn.PinnedContext{Repository: "ignored", WorkRef: "ignored", WorkCommit: "legacy-sha"},
	}
	first, err := e.svc.Claim(ctx, cmd)
	if err != nil || first.Turn.PinnedContext.Repository != "legacy/path" ||
		first.Turn.PinnedContext.WorkRef != "refs/heads/topic" || first.Turn.PinnedContext.WorkCommit != "legacy-sha" {
		t.Fatalf("legacy supplementary claim = %+v: %v", first.Turn.PinnedContext, err)
	}
	e.clock.Advance(turn.DefaultLeaseDuration)
	cmd.PinnedContext.WorkCommit = "changed"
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
	other, err := e.svc.Claim(ctx, turn.ClaimCommand{Actor: e.revBot, Scope: e.scope, TurnID: turn.TurnID(res.Turns[1].TurnID)})
	if err != nil {
		t.Fatal(err)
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
