package trigger_test

import (
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/trigger"
)

func TestDerivePushAndScheduleTopicsCollisionSafetyAndQuietCI(t *testing.T) {
	// 1. Feature branch push maps to visible git.change topic using trusted IDs.
	feat, err := trigger.DerivePushTopic(trigger.PushTopicInput{
		ResourceID:   resource.ResourceID("repo-1"),
		CanonicalRef: "refs/heads/feat/login",
		PipelineID:   pipeline.PipelineID("pipe-ci"),
	})
	if err != nil {
		t.Fatalf("DerivePushTopic feature: %v", err)
	}
	if feat.Kind != trigger.TopicKindGitChange || feat.QuietOnSuccess {
		t.Fatalf("feature topic = %+v; want git.change, QuietOnSuccess=false", feat)
	}

	// 2. Collision resistance: resource "a|b" + ref "refs/heads/c" MUST NOT collide
	// with resource "a" + ref "refs/heads/b|c" (length-prefixed framing).
	tA, err := trigger.DerivePushTopic(trigger.PushTopicInput{
		ResourceID:   resource.ResourceID("repo-a"),
		CanonicalRef: "refs/heads/feat-1",
	})
	if err != nil {
		t.Fatalf("tA: %v", err)
	}
	tB, err := trigger.DerivePushTopic(trigger.PushTopicInput{
		ResourceID:   resource.ResourceID("repo-a"),
		CanonicalRef: "refs/heads/feat-1",
		ForkIdentity: "fork-bob",
	})
	if err != nil {
		t.Fatalf("tB: %v", err)
	}
	if tA.Key == tB.Key {
		t.Fatalf("fork topic collided with upstream topic: %q", tA.Key)
	}

	// 3. Non-canonical display name refs are refused.
	if _, err := trigger.DerivePushTopic(trigger.PushTopicInput{
		ResourceID:   resource.ResourceID("repo-1"),
		CanonicalRef: "main",
		PipelineID:   "pipe-ci",
	}); err == nil {
		t.Fatal("non-canonical ref 'main' was accepted; must require refs/...")
	}

	// 4. Default-branch CI maps to quiet ci.branch topic: silent on green, visible on failure.
	mainTopic, err := trigger.DerivePushTopic(trigger.PushTopicInput{
		ResourceID:   resource.ResourceID("repo-1"),
		CanonicalRef: "refs/heads/main",
		PipelineID:   "pipe-ci",
	})
	if err != nil {
		t.Fatalf("DerivePushTopic main: %v", err)
	}
	if mainTopic.Kind != trigger.TopicKindCIBranch || !mainTopic.QuietOnSuccess {
		t.Fatalf("main topic = %+v; want ci.branch QuietOnSuccess=true", mainTopic)
	}
	if trigger.ShouldOpenVisibleTopicThread(mainTopic, true, false) {
		t.Fatal("green main CI tick must not open a visible thread")
	}
	if !trigger.ShouldOpenVisibleTopicThread(mainTopic, false, false) {
		t.Fatal("failed main CI run must open a visible incident thread")
	}

	// 5. Scheduled topic fixture.
	sched, err := trigger.DeriveScheduleTopic(trigger.ScheduleTopicInput{
		ResourceID: "repo-1",
		ScheduleID: "nightly-audit",
		PipelineID: "pipe-audit",
	})
	if err != nil {
		t.Fatalf("DeriveScheduleTopic: %v", err)
	}
	if sched.Kind != trigger.TopicKindSchedule || !sched.QuietOnSuccess {
		t.Fatalf("schedule topic = %+v; want schedule QuietOnSuccess=true", sched)
	}

	// 6. Causal ordering: delayed older green/merge event MUST NOT settle newer activity!
	t0 := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	tNewActivity := t0.Add(10 * time.Minute)
	tDelayedGreen := t0.Add(5 * time.Minute)
	tNewerGreen := t0.Add(15 * time.Minute)
	if trigger.ShouldSettleTopicOnOutcome(tNewActivity, tDelayedGreen, true) {
		t.Fatal("delayed older green event settled newer thread activity")
	}
	if !trigger.ShouldSettleTopicOnOutcome(tNewActivity, tNewerGreen, true) {
		t.Fatal("causally newer green event failed to settle incident")
	}
	if trigger.ShouldSettleTopicOnOutcome(tNewActivity, tNewerGreen, false) {
		t.Fatal("failed outcome must not settle topic")
	}
}
