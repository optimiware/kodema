package continuity

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/storetest"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	identityunits "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func (c *defaultsClock) NewExecutionID() (id.ExecutionID, error) {
	return id.ExecutionID(fmt.Sprintf("run-%d", c.seq.Add(1))), nil
}
func (c *defaultsClock) NewThreadID() (id.ThreadID, error) {
	return id.ThreadID(fmt.Sprintf("thread-%d", c.seq.Add(1))), nil
}
func (c *defaultsClock) NewPrincipalID() (id.PrincipalID, error) {
	return id.PrincipalID(fmt.Sprintf("principal-%d", c.seq.Add(1))), nil
}
func (c *defaultsClock) NewQuestionID() (thread.QuestionID, error) {
	return thread.QuestionID(fmt.Sprintf("question-%d", c.seq.Add(1))), nil
}
func (c *defaultsClock) Resolve(_ context.Context, r pipeline.ResolveRequest) (pipeline.ResolvedImage, error) {
	return pipeline.ResolvedImage{Reference: r.Reference, Digest: "sha256:" + strings.Repeat("a", 64)}, nil
}

// RunIntent covers both stores, including PostgreSQL JSONB handoff decoding,
// membership and configuration changes between observation and commit.
func RunIntent(t *testing.T, db backend) {
	ctx := t.Context()
	seed(t, db, 3)
	apply := func(u store.Unit) {
		t.Helper()
		_, err := db.Execute(ctx, scope, u)
		must(t, err)
	}
	actor := func(name string, role tenancy.Role) identity.Principal {
		apply(store.Unit{Writes: []store.Write{insert("memberships", "grant-"+name, map[string]any{
			"principal_id": name, "roles": []byte(`["` + string(role) + `"]`), "version": 1,
		})}})
		return identity.Principal{ID: id.PrincipalID(name), Kind: identity.KindHuman, Scope: scope,
			Enabled: true, Roles: []tenancy.Role{role}, Version: 1}.WithVerifiedExpiry(at.Add(time.Hour))
	}
	alice, bob, ruth := actor("alice-dev", tenancy.RoleEngineer), actor("bob", tenancy.RoleEngineer), actor("ruth", tenancy.RoleReviewer)
	apply(store.Unit{Writes: []store.Write{
		insert("services", "agent-a", map[string]any{"name": "agent-a", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": 1}),
		{Table: "resource_bindings", ID: "binding-shop", ExpectVersion: 3, Values: map[string]any{
			"operations": []byte(`["git.read","git.ref.update"]`), "reportable_events": []byte(`["git.ref.updated"]`),
			"origins": []byte(`["https://git.example"]`), "metadata": []byte(`{"kind":"git","repository":"shop/cart","default_branch":"main"}`),
		}},
	}})
	clock := &defaultsClock{}
	adapter, err := identityunits.New(identityunits.Config{Executor: db, Scanner: db, Clock: clock})
	must(t, err)
	defaultsPipelines(t, db, adapter, clock, alice)
	changeDefault := func(version uint64, pipelineID string) {
		var u store.Unit
		must(t, u.ReplaceCodingDefaults(scope.ProjectID, version, &tenancy.CodingDefaults{DefaultCodingPipelineID: pipelineID, DefaultRepositoryResourceID: "git-shop"}))
		apply(u)
	}
	changeDefault(1, "container")
	tasks, err := work.NewTask(db, db)
	must(t, err)
	pipes, err := work.NewPipelines(db, db, func() (pipeline.PipelineID, error) { return "unused", nil })
	must(t, err)
	executions, err := readers.NewExecutionReader(db, db)
	must(t, err)
	aggregates := executionstore.New(db, db)
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: clock, Reader: pipes})
	must(t, err)
	live := &storetest.SeededWorkspace{DB: db, Target: strings.Repeat("a", 40)}
	config := thread.ServiceConfig{Clock: clock, IDs: clock, Authorizer: authorize.NewMatrix(), Authority: adapter, Principals: adapter,
		Pipelines: pipes, Reader: tasks, Executions: executions, Aggregates: aggregates, Admission: admission,
		Creates: tasks, Starts: tasks, Asks: tasks, Replies: tasks, Cancels: tasks, Completes: tasks, Edits: tasks, Progress: tasks,
		DefaultTimeout: time.Minute}
	disabled, err := thread.NewService(config)
	must(t, err)
	config.Coding = &thread.CodingAdmission{Reader: adapter, Fences: tasks, Workspace: live}
	t.Run("git-admission", func(t *testing.T) { checkGitAdmission(t, db, config, alice, ruth) })
	s, err := thread.NewService(config)
	must(t, err)
	content := func(key string) receipt.Content { return receipt.Content{MediaType: "text/plain", Bytes: []byte(key)} }
	cmd := thread.CreateCommand{Scope: scope, Actor: alice, Start: true, Title: "Cart", Description: "initial fallback", CallerKey: "create", Content: content("create"),
		Run: api.ThreadRunOptions{Intent: "build", Instruction: "Alice"}, Inputs: map[id.InputKey]string{"suite": "private"}}
	live.Before = func() { changeDefault(2, "service") }
	_, err = s.Create(ctx, cmd)
	requireClass(t, err, fault.VersionConflict)
	if !slices.Equal(live.Outcomes, []observation.Outcome{observation.RolledBack}) {
		t.Fatalf("stale default committed: %v", live.Outcomes)
	}
	live.Before = nil
	changeDefault(3, "container")
	// The final transaction can reject a credential after the observer
	// returns. Release its hold, leave no binding, and allow a fresh retry.
	apply(store.Unit{Writes: []store.Write{insert("services", "starter", map[string]any{
		"name": "starter", "state": "enabled", "roles": []byte(`["engineer"]`), "capabilities": []byte(`[]`),
		"version": 1, "token_nonce": make([]byte, 32), "token_expires_at": time.Unix(1, 0).UTC(),
	})}})
	serviceCmd := cmd
	serviceCmd.Actor = identity.Principal{ID: "starter", Kind: identity.KindService, Scope: scope,
		Enabled: true, Roles: []tenancy.Role{tenancy.RoleEngineer}, Version: 1}
	live.AuthorityLocks = []store.Lock{{Table: "services", IDs: []string{"starter"}, ExpectVersion: 1,
		Deadline: &store.DeadlineGuard{Column: "token_expires_at"}}}
	_, err = s.Create(ctx, serviceCmd)
	requireClass(t, err, fault.DeadlineExpired)
	if !slices.Equal(live.Outcomes, []observation.Outcome{observation.RolledBack, observation.RolledBack}) {
		t.Fatalf("refused credential left an uncertain Git observation: %v", live.Outcomes)
	}
	_, err = tasks.Get(ctx, scope, live.Requests[1].ThreadID)
	requireClass(t, err, fault.NotFound)
	apply(store.Unit{Writes: []store.Write{{Table: "services", ID: "starter", ExpectVersion: 1,
		Values: map[string]any{"token_expires_at": time.Now().UTC().Add(time.Hour)}}}})
	serviceCmd.Actor.Version = 2
	live.AuthorityLocks[0].ExpectVersion = 2
	retry, err := s.Create(ctx, serviceCmd)
	must(t, err)
	if retry.Replayed || retry.ExecutionID == "" || live.Outcomes[len(live.Outcomes)-1] != observation.Committed {
		t.Fatalf("expired credential consumed the start: %+v, outcomes %v", retry, live.Outcomes)
	}
	live.AuthorityLocks = nil
	// A project service can be reauthorized as the stored initiator of
	// a handoff. The answer comes from the independently assigned human.
	question, err := s.Ask(ctx, thread.AskCommand{Actor: alice, Scope: scope, ThreadID: retry.ThreadID,
		ExpectedLifecycleVersion: retry.LifecycleVersion, CallerKey: "service-ask", Content: content("service-ask"),
		Question: "Proceed?", Assignment: request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleReviewer}})
	must(t, err)
	pending, err := tasks.Get(ctx, scope, retry.ThreadID)
	must(t, err)
	// Rotation/revocation of the old starter token is independent of the
	// still-enabled service's current grant. Only Ruth is answering.
	apply(store.Unit{Writes: []store.Write{{Table: "services", ID: "starter", ExpectVersion: 2,
		Values: map[string]any{"token_nonce": nil, "token_expires_at": nil}}}})
	resumed, err := s.Reply(ctx, thread.ReplyCommand{Actor: ruth, Scope: scope, ThreadID: retry.ThreadID,
		QuestionID: pending.Question.ID, ExpectedQuestionVersion: question.QuestionVersion, ExpectedLifecycleVersion: question.LifecycleVersion,
		Answer: "Yes", CallerKey: "service-reply", Content: content("service-reply")})
	must(t, err)
	_, continued, err := aggregates.LoadWithAdmitted(ctx, scope, resumed.ExecutionID)
	must(t, err)
	if continued.StartedBy != serviceCmd.Actor.ID || continued.StartedByKind != identity.KindService ||
		pending.Question.Selection.InitiatorKind != identity.KindService || continued.Snapshot.WorkOrder.HandoffAnswer != "Yes" {
		t.Fatalf("lost project service on continuation: %s", continued.StartedBy)
	}
	t.Run("starter-kind", func(t *testing.T) { checkStarterKind(t, db, config, alice, ruth) })
	for _, path := range []string{"coding", "legacy", "no-pipeline"} {
		t.Run("respondent-"+path, func(t *testing.T) { checkRespondentCredential(t, db, config, alice, path) })
	}
	first, err := s.Create(ctx, cmd)
	must(t, err)
	get := func() thread.Thread {
		v, err := tasks.Get(ctx, scope, first.ThreadID)
		must(t, err)
		return v
	}
	// Represent the completed first execution; no publication is inferred.
	apply(store.Unit{Writes: []store.Write{
		{Table: "executions", ID: string(first.ExecutionID), ExpectVersion: 1, Values: map[string]any{"state": "failed"}},
		{Table: "threads", ID: string(first.ThreadID), Expect: map[string]any{"writer_execution_id": string(first.ExecutionID)}, Values: map[string]any{"writer_execution_id": nil}},
	}})
	ref := "kv:sha256:" + strings.Repeat("f", 64)
	start := thread.StartCommand{Actor: bob, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: 2, CallerKey: "bob", Content: content("bob"),
		Run: api.ThreadRunOptions{Intent: "build", Instruction: " 修正 ✓\n", References: []string{ref}}}
	second, err := s.Start(ctx, start)
	must(t, err)
	_, before, err := aggregates.LoadWithAdmitted(ctx, scope, second.ExecutionID)
	must(t, err)
	if before.StartedBy != bob.ID || before.Snapshot.Inputs["suite"] != "unit" || before.Snapshot.Inputs["task"] != start.Run.Instruction ||
		get().Initiator != bob.ID || !maps.Equal(get().Inputs, map[id.InputKey]string{"suite": "unit"}) {
		t.Fatalf("sticky Build: %+v", before)
	}
	// Seed a publication between admission and interruption. The question
	// must bind C1, not the work order's earlier absence expectation.
	fence, err := tasks.ReadCodingFence(ctx, scope, first.ThreadID)
	must(t, err)
	live.Tip = strings.Repeat("1", 40)
	agg, err := aggregates.Load(ctx, scope, second.ExecutionID)
	must(t, err)
	action := agg.Actions[0]
	var publish store.Unit
	if _, err := fence.Publish(&publish, store.RevisionProducer{ExecutionID: second.ExecutionID, ActionID: action.ID, ActionName: "implement",
		Actor: coding.Actor{Kind: "execution", ID: string(second.ExecutionID)}, Commit: live.Tip, At: at}); err != nil {
		t.Fatal(err)
	}
	publish.Writes = append(publish.Writes, store.Write{Table: "actions", ID: string(action.ID), ExpectVersion: 1, Values: map[string]any{"state": "succeeded"}})
	apply(publish)
	// A tenant-wide service may be an enforcer, but cannot start a stage
	// whose continuation would require a project-owned service principal.
	wide := tenancy.Scope{TenantID: scope.TenantID}
	_, err = db.Execute(ctx, wide, store.Unit{Writes: []store.Write{insert("services", "tenant-starter", map[string]any{
		"name": "tenant-starter", "state": "enabled", "roles": []byte(`["engineer"]`), "capabilities": []byte(`[]`), "version": 1,
	})}})
	must(t, err)
	wideActor := identity.Principal{ID: "tenant-starter", Kind: identity.KindService, Scope: wide,
		Enabled: true, Roles: []tenancy.Role{tenancy.RoleEngineer}, Version: 1}
	observations := len(live.Requests)
	_, err = s.Start(ctx, thread.StartCommand{Actor: wideActor, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: 3,
		CallerKey: "wide", Content: content("wide"), PipelineID: "verify", Run: api.ThreadRunOptions{Intent: "stage"}})
	requireClass(t, err, fault.Forbidden)
	if len(live.Requests) != observations || get().LifecycleVersion != 3 {
		t.Fatal("tenant-wide starter reached workspace admission")
	}
	_, err = s.Restart(ctx, thread.RestartCommand{Reason: "try again", StartCommand: thread.StartCommand{
		Actor: wideActor, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: 3,
		CallerKey: "wide-restart", Content: content("wide-restart")}})
	requireClass(t, err, fault.Forbidden)
	if cur := get(); len(live.Requests) != observations || cur.LifecycleVersion != 3 || cur.WriterExecutionID != second.ExecutionID {
		t.Fatal("tenant-wide restart reached observation or cancelled the writer")
	}
	reader, err := s.Start(ctx, thread.StartCommand{Actor: alice, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: 3, CallerKey: "verify",
		Content: content("verify"), PipelineID: "verify", Run: api.ThreadRunOptions{Intent: "stage"}})
	must(t, err)
	if cur := get(); cur.Initiator != bob.ID || cur.CurrentExecution != second.ExecutionID || cur.SelectedPipeline != "container" {
		t.Fatalf("parallel reader redirected the writer: %+v", cur)
	}
	ask := thread.AskCommand{Actor: bob, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: reader.LifecycleVersion, CallerKey: "ask",
		Content: content("ask"), Question: "Which API?", Assignment: request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleReviewer}, References: []string{"commit:abc", ref}}
	_, err = disabled.Ask(ctx, ask)
	requireClass(t, err, fault.UnsupportedCapability)
	_, err = s.Ask(ctx, ask)
	must(t, err)
	waiting := get()
	bound := waiting.Question.Selection
	if bound.Initiator != bob.ID || bound.Pin.WorkCommit != live.Tip || bound.Instruction != start.Run.Instruction || bound.InputBindings["task"] != "thread.instruction" ||
		!maps.Equal(bound.Inputs, map[id.InputKey]string{"suite": "unit"}) || !slices.Equal(bound.References, []string{ref}) {
		t.Fatalf("incorrect question binding: %+v", bound)
	}
	changeDefault(4, "service")
	live.Target = strings.Repeat("b", 40)
	reply := thread.ReplyCommand{Actor: ruth, Scope: scope, ThreadID: first.ThreadID, QuestionID: waiting.Question.ID, ExpectedQuestionVersion: 1,
		ExpectedLifecycleVersion: waiting.LifecycleVersion, Answer: "Use public API.\n", CallerKey: "reply", Content: content("reply")}
	_, err = disabled.Reply(ctx, reply)
	requireClass(t, err, fault.UnsupportedCapability)
	setRole := func(name string, version uint64, role string) {
		apply(store.Unit{Writes: []store.Write{{Table: "memberships", ID: "grant-" + name, ExpectVersion: version, Values: map[string]any{"roles": []byte(`["` + role + `"]`)}}}})
	}
	for _, who := range []string{"ruth", "bob"} {
		live.Before = func() { setRole(who, 1, "viewer") }
		_, err = s.Reply(ctx, reply)
		requireClass(t, err, fault.Forbidden)
		if cur := get(); cur.State != thread.StateWaiting || cur.Question == nil || len(cur.ExecutionHistory) != 3 {
			t.Fatalf("revocation lost: %+v", cur)
		}
		setRole(who, 2, map[string]string{"bob": "engineer", "ruth": "reviewer"}[who])
	}
	live.Before = nil
	answered, err := s.Reply(ctx, reply)
	must(t, err)
	live.Offline = true
	count := len(live.Requests)
	replayed, err := s.Reply(ctx, reply)
	must(t, err)
	if !replayed.Replayed || replayed.ExecutionID != answered.ExecutionID || len(live.Requests) != count {
		t.Fatalf("committed reply needed a second observation: %+v", replayed)
	}
	firstReplay, err := s.Create(ctx, cmd)
	must(t, err)
	if !firstReplay.Replayed || firstReplay.ExecutionID != first.ExecutionID || len(live.Requests) != count {
		t.Fatalf("committed creation needed a second observation: %+v", firstReplay)
	}
	_, after, err := aggregates.LoadWithAdmitted(ctx, scope, answered.ExecutionID)
	must(t, err)
	order := after.Snapshot.WorkOrder
	last := live.Requests[len(live.Requests)-1]
	if last.Actor.ID != bob.ID || last.Source != observation.BoundContinuation || last.First != nil ||
		after.StartedBy != bob.ID || after.PipelineID != "container" || order.Instruction != start.Run.Instruction || order.HandoffAnswer != reply.Answer ||
		!slices.Equal(order.References, []string{ref, "commit:abc", ref}) || order.WorkCommit != live.Tip || after.Snapshot.Inputs["target_tip"] != live.Target ||
		!maps.Equal(get().Inputs, bound.Inputs) || !maps.Equal(after.Snapshot.InputBindings, bound.InputBindings) {
		t.Fatalf("interrupted admission lost: %+v", after)
	}

	// An unpublished push must not move a reader's checkout. Then publish
	// during the next reader's preparation; the stale transaction must lose
	// even though neither the lifecycle nor the current execution changed.
	live.Offline = false
	c1, c2 := live.Tip, strings.Repeat("2", 40)
	live.Tip = c2
	rev := uint64(1)
	verify := thread.StartCommand{Actor: alice, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: answered.LifecycleVersion,
		CallerKey: "verify-c1", Content: content("verify-c1"), PipelineID: "verify",
		Run: api.ThreadRunOptions{Intent: api.IntentStage, ExpectedWorkCommit: &c1, ExpectedWorkRevision: &rev}}
	pinned, err := s.Start(ctx, verify)
	must(t, err)
	verify.ExpectedLifecycleVersion = pinned.LifecycleVersion
	verify.CallerKey, verify.Content = "race-c2", content("race-c2")
	live.Before = func() {
		f, err := tasks.ReadCodingFence(ctx, scope, first.ThreadID)
		must(t, err)
		agg, err := aggregates.Load(ctx, scope, answered.ExecutionID)
		must(t, err)
		var u store.Unit
		if _, err := f.Publish(&u, store.RevisionProducer{ExecutionID: answered.ExecutionID, ActionID: agg.Actions[0].ID, ActionName: "implement",
			Actor: coding.Actor{Kind: "execution", ID: string(answered.ExecutionID)}, Commit: c2, At: at}); err != nil {
			t.Fatal(err)
		}
		u.Writes = append(u.Writes, store.Write{Table: "actions", ID: string(agg.Actions[0].ID), ExpectVersion: 1, Values: map[string]any{"state": "succeeded"}})
		apply(u)
	}
	_, err = s.Start(ctx, verify)
	requireClass(t, err, fault.VersionConflict)
	live.Before = nil
	count = len(live.Requests)
	empty := ""
	for _, guard := range []*string{&c1, &empty, nil} {
		verify.Run.ExpectedWorkCommit = guard
		_, err = s.Start(ctx, verify)
		requireReason(t, err, "stale_candidate")
	}
	_, historical, err := aggregates.LoadWithAdmitted(ctx, scope, pinned.ExecutionID)
	must(t, err)
	if cur := get(); cur.WorkRevision != 2 || cur.WorkCommit != c2 || cur.LifecycleVersion != pinned.LifecycleVersion ||
		historical.Snapshot.WorkOrder.CheckoutCommit != c1 || historical.Snapshot.Inputs["candidate"] != c1 || len(live.Requests) != count {
		t.Fatal("publication refreshed an admitted reader or stale client guard")
	}
}
