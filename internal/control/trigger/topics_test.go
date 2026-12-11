package trigger_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/trigger"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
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

type fakeTopicThreads struct {
	mu      sync.Mutex
	open    map[string]id.ThreadID
	nextID  int
	calls   int
	settled map[id.ThreadID]bool
}

func newFakeTopicThreads() *fakeTopicThreads {
	return &fakeTopicThreads{
		open:    make(map[string]id.ThreadID),
		settled: make(map[id.ThreadID]bool),
	}
}

func (f *fakeTopicThreads) FindOrOpenTopicThread(
	_ context.Context,
	scope tenancy.Scope,
	topic trigger.TopicKey,
	_ string,
	_ id.PrincipalID,
	_ string,
	_ string,
) (id.ThreadID, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	k := string(scope.TenantID) + "/" + string(scope.ProjectID) + "/" + topic.Kind + "/" + topic.Key
	if existing, ok := f.open[k]; ok && !f.settled[existing] {
		return existing, false, nil
	}
	f.nextID++
	tid := id.ThreadID(fmt.Sprintf("thr-topic-%d", f.nextID))
	f.open[k] = tid
	return tid, true, nil
}

func (f *fakeTopicThreads) settle(tid id.ThreadID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settled[tid] = true
}

func (f *fakeTopicThreads) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func TestPushTriggerTopicAttachmentAndReplayAfterSettlement(t *testing.T) {
	ctx := context.Background()
	scope := testScope()
	topics := newFakeTopicThreads()

	featYAML := pushYAML("repo-1", "svc-a", []string{"refs/heads/feat/"}, []string{"repository", "ref", "commit"}, "")
	mainYAML := pushYAML("repo-1", "svc-a", []string{"refs/heads/main"}, []string{"repository", "ref", "commit"}, "")
	binding := testBinding(scope, "repo-1", "git-svc", 1)

	events := &fakeEvents{}
	candidates := &fakeCandidates{}
	candidates.set(
		testCandidate(testDefinition("pipe-feat", featYAML, 1, "repo-1", "svc-a", []string{"refs/heads/feat/"}), binding),
		testCandidate(testDefinition("pipe-main", mainYAML, 1, "repo-1", "svc-a", []string{"refs/heads/main"}), binding),
	)
	selections := newFakeSelections()
	admission := &fakeAdmission{}
	start := newFakeStart(selections)
	completion := &fakeCompletion{}

	processor, err := trigger.NewProcessor(trigger.ProcessorConfig{
		Events:         events,
		Candidates:     candidates,
		Selections:     selections,
		Select:         selections,
		Topics:         topics,
		Admission:      admission,
		Start:          start,
		Completion:     completion,
		Clock:          fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)},
		IDs:            &fakeIDs{},
		DefaultTimeout: 5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}

	// 1. Feature branch push: transient Start failure after Select freezes ThreadID into receipt.
	events.setRows(pushEvent(1, "evt-feat-1", "repo-1", "git-svc", "refs/heads/feat/auth", "base-1", "cand-1"))
	var failOnce sync.Mutex
	shouldFail := true
	start.setFn(func(unit trigger.StartUnit) (trigger.Result, error) {
		failOnce.Lock()
		fail := shouldFail
		shouldFail = false
		failOnce.Unlock()
		if fail {
			return trigger.Result{}, fault.New(fault.DependencyUnavailable, "transient db blip")
		}
		return start.defaultStart(unit)
	})

	pass1, err := processor.Process(ctx)
	if err != nil {
		t.Fatalf("pass 1: %v", err)
	}
	if len(pass1.Deferred) != 1 || pass1.Deferred[0] != "evt-feat-1" {
		t.Fatalf("pass 1 deferred = %v; want [evt-feat-1]", pass1.Deferred)
	}
	if topics.callCount() != 1 {
		t.Fatalf("FindOrOpenTopicThread calls = %d; want 1", topics.callCount())
	}

	stored, found, err := selections.Lookup(ctx, scope, "pipe-feat", "evt-feat-1")
	if err != nil || !found {
		t.Fatalf("Lookup unfinished selection = (%v, %v)", found, err)
	}
	if stored.Selection.ThreadID != "thr-topic-1" || stored.Selection.TopicKind != trigger.TopicKindGitChange || stored.Selection.TopicKey == "" {
		t.Fatalf("frozen selection = %+v; want ThreadID=thr-topic-1 TopicKind=git.change", stored.Selection)
	}

	// 2. Settle thr-topic-1 BEFORE replay resumes the unfinished selection!
	topics.settle("thr-topic-1")

	pass2, err := processor.Process(ctx)
	if err != nil {
		t.Fatalf("pass 2 replay: %v", err)
	}
	if len(pass2.Started) != 1 {
		t.Fatalf("pass 2 started = %v; want 1", pass2.Started)
	}
	// Replay MUST NOT call FindOrOpenTopicThread again (would have minted thr-topic-2)!
	if topics.callCount() != 1 {
		t.Fatalf("FindOrOpenTopicThread calls after replay = %d; want 1 (must reuse frozen ThreadID)", topics.callCount())
	}
	if admission.callCount() == 0 {
		t.Fatal("expected Admission.Admit requests")
	}
	lastAdmit := admission.call(admission.callCount() - 1)
	if lastAdmit.Thread.ThreadID != "thr-topic-1" ||
		lastAdmit.Thread.RepositoryResourceID != "repo-1" ||
		lastAdmit.Thread.WorkRef != "refs/heads/feat/auth" ||
		lastAdmit.Thread.WorkCommit != "cand-1" {
		t.Fatalf("replay AdmitRequest.Thread = %+v; want original frozen thr-topic-1 context", lastAdmit.Thread)
	}
	if start.callCount() == 0 || start.call(start.callCount()-1).Selection.ThreadID != "thr-topic-1" {
		t.Fatalf("StartUnit selection ThreadID = %+v; want thr-topic-1", start.call(start.callCount()-1).Selection)
	}

	// 3. Default branch push (refs/heads/main) stays quiet: no FindOrOpenTopicThread call, empty ThreadID.
	events.setRows(pushEvent(2, "evt-main-1", "repo-1", "git-svc", "refs/heads/main", "base-2", "cand-2"))
	pass3, err := processor.Process(ctx)
	if err != nil {
		t.Fatalf("pass 3 main push: %v", err)
	}
	if len(pass3.Started) != 1 {
		t.Fatalf("pass 3 started = %v; want 1", pass3.Started)
	}
	if topics.callCount() != 1 {
		t.Fatalf("default-branch push unexpectedly called FindOrOpenTopicThread (calls=%d)", topics.callCount())
	}
	mainAdmit := admission.call(admission.callCount() - 1)
	if mainAdmit.Thread.ThreadID != "" {
		t.Fatalf("default-branch AdmitRequest.Thread.ThreadID = %q; want empty (quiet CI)", mainAdmit.Thread.ThreadID)
	}
	mainStored, found, err := selections.Lookup(ctx, scope, "pipe-main", "evt-main-1")
	if err != nil || !found || mainStored.Selection.TopicKind != trigger.TopicKindCIBranch || mainStored.Selection.ThreadID != "" {
		t.Fatalf("main selection = %+v; want TopicKind=ci.branch ThreadID empty", mainStored.Selection)
	}
}
