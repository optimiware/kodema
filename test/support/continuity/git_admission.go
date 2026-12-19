package continuity

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Only the companion is substituted. Exercise both scoped reads on either
// side of the network boundary and the actual guarded admission transaction.
type admissionGit struct {
	db          backend
	target, tip string
	during      func()
	calls       []api.GitObservationRequest
	finished    int
}

func (*admissionGit) DefaultServiceID(id.TenantID) string { return "agent-shop" }

func (g *admissionGit) ObserveGit(ctx context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	g.calls = append(g.calls, q)
	if q.Actor.ID == "ruth" {
		return api.GitObservationResult{}, fault.New(fault.Forbidden, "reviewer has no Git access")
	}
	if g.during != nil {
		fn := g.during
		g.during = nil
		fn()
	}
	_, err := g.db.Read(ctx, scope, "resource_bindings", q.BindingID)
	r := api.GitObservationResult{GitObservationRequest: q, Retained: true, ObjectFormat: "sha1", Found: g.tip != "", Commit: g.tip}
	if q.TargetRef != "" {
		r.TargetCommit = g.target
	}
	return r, err
}

func (g *admissionGit) KeepGit(_ context.Context, q api.GitKeepRequest) error {
	g.finished++
	return nil
}

func checkGitAdmission(t *testing.T, db backend, cfg thread.ServiceConfig, alice, ruth identity.Principal) {
	ctx := t.Context()
	b0, b1, c1 := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("1", 40)
	g := &admissionGit{db: db, target: b0}
	observer := &readers.CodingGit{DB: db, Scanner: db, Principals: cfg.Principals, Live: g, Now: cfg.Clock.Now,
		CleanupFailure: func(err error) { t.Error(err) }}
	coding := *cfg.Coding
	coding.Workspace = thread.GitWorkspace{Reader: observer}
	cfg.Coding = &coding
	s, err := thread.NewService(cfg)
	must(t, err)
	content := func(key string) receipt.Content { return receipt.Content{MediaType: "text/plain", Bytes: []byte(key)} }
	created, err := s.Create(ctx, thread.CreateCommand{Scope: scope, Actor: alice, Title: "Live", CallerKey: "live", Content: content("live")})
	must(t, err)
	tid := created.ThreadID
	get := func() thread.Thread {
		cur, err := cfg.Reader.Get(ctx, scope, tid)
		must(t, err)
		return cur
	}
	if get().BaseCommit != "" || len(g.calls) != 0 {
		t.Fatal("creation alone observed Git")
	}
	start := thread.StartCommand{Actor: alice, Scope: scope, ThreadID: tid, ExpectedLifecycleVersion: 1, CallerKey: "first-live",
		Content: content("first-live"), Run: api.ThreadRunOptions{Intent: api.IntentBuild, Instruction: "Build this."}}
	for _, legacy := range []id.ThreadID{"partial", "topic"} {
		cmd := start
		cmd.ThreadID = legacy
		_, err = s.Start(ctx, cmd)
		requireReason(t, err, "binding_changed")
	}
	cross := start
	cross.Run.RepositoryResourceID = "git-other"
	_, err = s.Start(ctx, cross)
	requireClass(t, err, fault.NotFound)
	if len(g.calls) != 0 {
		t.Fatal("legacy, topic or sibling project selection reached Git")
	}
	g.tip = c1
	_, err = s.Start(ctx, start)
	requireReason(t, err, "work_ref_mismatch")
	if cur := get(); cur.BaseCommit != "" || len(cur.ExecutionHistory) != 0 || g.finished != 1 {
		t.Fatal("occupied ref consumed the first admission")
	}
	g.tip = ""
	// Interleave two first writers at the live read. Even if both observe
	// absence, the losing command must leave no facts.
	var first thread.StartResult
	g.during = func() {
		var err error
		first, err = s.Start(ctx, start)
		must(t, err)
	}
	loser := start
	loser.CallerKey, loser.Content = "other-live", content("other-live")
	_, err = s.Start(ctx, loser)
	requireClass(t, err, fault.VersionConflict)
	if cur := get(); cur.WriterExecutionID != first.ExecutionID || cur.BaseCommit != b0 || len(cur.ExecutionHistory) != 1 {
		t.Fatalf("first writer race: %+v", cur)
	}
	for _, table := range []string{"events", "audit"} {
		page, err := db.Query(ctx, scope, store.ScanQuery{Table: table, Limit: 100})
		must(t, err)
		n := 0
		for _, row := range page.Rows {
			v := row.Values
			if v["type"] != api.EventThreadWorkspaceBound && v["operation"] != api.EventThreadWorkspaceBound {
				continue
			}
			n++
			if table == "events" {
				var change api.RevisionChange
				must(t, json.Unmarshal(v["data"].([]byte), &change))
				must(t, change.Validate())
				if change.ThreadID != string(tid) || change.Pin.BaseCommit != b0 || change.LifecycleVersion != 2 || v["subject_version"] != int64(2) {
					t.Fatalf("bad binding fact: %+v", change)
				}
			} else if !strings.Contains(v["detail"].(string), string(first.ExecutionID)) {
				t.Fatal("binding audit missing execution")
			}
		}
		if n != 1 {
			t.Fatalf("%s: %d binding facts", table, n)
		}
	}
	verify := thread.StartCommand{Actor: alice, Scope: scope, ThreadID: tid, ExpectedLifecycleVersion: 2,
		PipelineID: "verify", CallerKey: "verify-live", Content: content("verify-live"), Run: api.ThreadRunOptions{Intent: api.IntentStage}}
	_, err = s.Start(ctx, verify)
	requireReason(t, err, "missing_input")
	if g.calls[len(g.calls)-1].FenceReceives || g.calls[len(g.calls)-1].TargetRef != "" {
		t.Fatal("Verify acquired a writer fence or observed an undeclared target")
	}
	g.target = b1
	restart := thread.RestartCommand{Actor: alice, Scope: scope, ThreadID: tid, ExpectedLifecycleVersion: 2,
		CallerKey: "live-restart", Content: content("live-restart"), Reason: "retry"}
	g.during = func() {
		_, err := db.Execute(ctx, scope, store.Unit{Writes: []store.Write{{Table: "threads", ID: string(tid),
			Expect: map[string]any{"plan_revision": int64(0)}, Values: map[string]any{"plan_revision": int64(1), "plan_ref": "kv:sha256:" + strings.Repeat("c", 64)}}}})
		must(t, err)
	}
	_, err = s.Restart(ctx, restart)
	requireClass(t, err, fault.VersionConflict)
	if get().WriterExecutionID != first.ExecutionID {
		t.Fatal("stale plan cancelled predecessor")
	}
	// The other invocation commits during this one's observation, before
	// the latter can even reach the receipt-first transaction.
	var winner thread.RestartResult
	g.during = func() {
		var err error
		winner, err = s.Restart(ctx, restart)
		must(t, err)
		g.tip = c1
	}
	next, err := s.Restart(ctx, restart)
	must(t, err)
	if !next.Replayed || next.ExecutionID != winner.ExecutionID {
		t.Fatal("lost a concurrent restart receipt to a later Git refusal")
	}
	_, admitted, err := executionstore.New(db, db).LoadWithAdmitted(ctx, scope, next.ExecutionID)
	must(t, err)
	w := admitted.Snapshot.WorkOrder
	if w.CheckoutCommit != b0 || w.ExpectedBase != b1 || w.PlanRevision != 1 || !w.WorkRefUnborn || admitted.Snapshot.Inputs["target_tip"] != b1 {
		t.Fatalf("moved target replaced base: %+v", w)
	}
	ask := thread.AskCommand{Actor: alice, Scope: scope, ThreadID: tid, ExpectedLifecycleVersion: next.LifecycleVersion,
		Question: "Continue?", Assignment: request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleReviewer},
		CallerKey: "live-ask", Content: content("live-ask")}
	g.tip = c1
	_, err = s.Ask(ctx, ask)
	requireReason(t, err, "work_ref_mismatch")
	if cur := get(); cur.State != thread.StateOpen || cur.WriterExecutionID != next.ExecutionID || cur.Question != nil {
		t.Fatal("drift interrupted the writer")
	}
	g.tip = ""
	asked, err := s.Ask(ctx, ask)
	must(t, err)
	reply := thread.ReplyCommand{Actor: ruth, Scope: scope, ThreadID: tid, ExpectedLifecycleVersion: asked.LifecycleVersion,
		QuestionID: get().Question.ID, ExpectedQuestionVersion: asked.QuestionVersion, Answer: "Yes", CallerKey: "live-reply", Content: content("live-reply")}
	g.tip = c1
	_, err = s.Reply(ctx, reply)
	requireClass(t, err, fault.Forbidden)
	if cur := get(); cur.State != thread.StateWaiting || cur.Question == nil || cur.Question.ID != reply.QuestionID ||
		len(cur.ExecutionHistory) != 2 || strings.Contains(err.Error(), c1) || strings.Contains(err.Error(), cur.WorkRef) {
		t.Fatalf("reply exposed a private tip or changed the question: %v", err)
	}
	lookup, err := readers.NewReceiptLookup(db)
	must(t, err)
	_, found, err := lookup.Lookup(ctx, receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID,
		PrincipalID: ruth.ID, Operation: "thread.reply", CallerKey: reply.CallerKey})
	must(t, err)
	if found {
		t.Fatal("refused reply consumed the receipt")
	}
	g.tip = ""
	answered, err := s.Reply(ctx, reply)
	must(t, err)
	if get().WriterExecutionID != answered.ExecutionID || g.finished != len(g.calls) {
		t.Fatalf("lost writer or leaked observation: %d/%d", g.finished, len(g.calls))
	}
	readers := 0
	for _, q := range g.calls {
		if !q.FenceReceives {
			readers++
		}
		if q.Actor.ID != string(alice.ID) || q.Ref != "refs/heads/work/"+string(tid) ||
			!q.FenceReceives && q.TargetRef != "" {
			t.Fatalf("unexpected observation: %+v", q)
		}
	}
	if readers != 1 {
		t.Fatalf("only Verify can omit receive exclusion; got %d unfenced observations", readers)
	}
	restart.ExpectedLifecycleVersion = answered.LifecycleVersion
	restart.CallerKey, restart.Content = "cancel-race", content("cancel-race")
	g.during = func() {
		_, err := s.Cancel(ctx, thread.CancelCommand{Actor: alice, Scope: scope, ThreadID: tid,
			ExpectedLifecycleVersion: answered.LifecycleVersion, CallerKey: "cancel-live", Content: content("cancel-live")})
		must(t, err)
	}
	_, err = s.Restart(ctx, restart)
	requireClass(t, err, fault.VersionConflict)
	if cur := get(); cur.State != thread.StateCancelled || cur.WriterExecutionID != "" ||
		len(cur.ExecutionHistory) != 3 || g.finished != len(g.calls) {
		t.Fatalf("restart survived cancellation: %+v", cur)
	}
}
