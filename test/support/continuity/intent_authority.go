package continuity

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/storetest"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func intentContent(key string) receipt.Content {
	return receipt.Content{MediaType: "text/plain", Bytes: []byte(key)}
}

func checkStarterKind(t *testing.T, db backend, cfg thread.ServiceConfig, asker, responder identity.Principal) {
	ctx := t.Context()
	live := &storetest.SeededWorkspace{DB: db, Target: strings.Repeat("a", 40)}
	cfg.Coding = &thread.CodingAdmission{Reader: cfg.Coding.Reader, Fences: cfg.Coding.Fences, Workspace: live}
	s, err := thread.NewService(cfg)
	must(t, err)
	write := func(writes ...store.Write) {
		t.Helper()
		_, err := db.Execute(ctx, scope, store.Unit{Writes: writes})
		must(t, err)
	}
	const key = "kind-owner"
	starter := identity.Principal{ID: key, Kind: identity.KindHuman, Enabled: true, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Version: 1}
	human := func() store.Write {
		return insert("memberships", key, map[string]any{"principal_id": key, "roles": []byte(`["engineer"]`), "version": 1})
	}
	service := func() store.Write {
		return insert("services", key, map[string]any{"name": key, "state": "enabled", "roles": []byte(`["engineer"]`), "version": 1})
	}
	remove := func(table string) store.Write {
		return store.Write{Table: table, ID: key, Delete: true, ExpectVersion: 1}
	}
	swap := func() { write(remove("memberships"), service()) }
	restore := func() { live.Before = nil; write(remove("services"), human()) }
	write(human())
	run, err := s.Create(ctx, thread.CreateCommand{Actor: starter, Scope: scope, Title: "Starter kind", Start: true, CallerKey: key,
		Content: intentContent(key), Run: api.ThreadRunOptions{Intent: api.IntentBuild, Instruction: "Only as human."}})
	must(t, err)
	get := func() thread.Thread {
		cur, err := cfg.Reader.Get(ctx, scope, run.ThreadID)
		must(t, err)
		return cur
	}
	ask := thread.AskCommand{Actor: asker, Scope: scope, ThreadID: run.ThreadID, ExpectedLifecycleVersion: run.LifecycleVersion,
		Question: "Continue?", Assignment: request.Assignment{Kind: request.AssignmentRole, Role: tenancy.RoleReviewer}, CallerKey: key, Content: intentContent(key)}
	refuseAsk := func() {
		t.Helper()
		_, err := s.Ask(ctx, ask)
		requireClass(t, err, fault.Forbidden)
		if cur := get(); cur.State != thread.StateOpen || cur.Question != nil || cur.WriterExecutionID != run.ExecutionID {
			t.Fatal("failed starter reauthorization interrupted the writer")
		}
	}
	write(remove("memberships"))
	refuseAsk()
	write(service())
	refuseAsk()
	restore()
	live.Before = swap
	refuseAsk()
	restore()
	question, err := s.Ask(ctx, ask)
	must(t, err)
	bound := get().Question
	if bound.Selection.InitiatorKind != identity.KindHuman || bound.Selection.Initiator != key || question.Replayed {
		t.Fatalf("wrong starter: %+v", bound.Selection)
	}
	reply := thread.ReplyCommand{Actor: responder, Scope: scope, ThreadID: run.ThreadID, QuestionID: bound.ID, ExpectedLifecycleVersion: question.LifecycleVersion,
		ExpectedQuestionVersion: 1, Answer: "Yes", CallerKey: key, Content: intentContent(key)}
	refuseReply := func(want fault.Class) {
		t.Helper()
		_, err := s.Reply(ctx, reply)
		requireClass(t, err, want)
		if cur := get(); cur.State != thread.StateWaiting || cur.Question == nil || len(cur.ExecutionHistory) != 1 {
			t.Fatal("a different starter answered the question")
		}
	}
	write(remove("memberships"))
	refuseReply(fault.Forbidden)
	write(service())
	refuseReply(fault.Forbidden)
	restore()
	live.Before = swap
	refuseReply(fault.Forbidden)
	restore()
	setKind := func(kind identity.PrincipalKind) {
		b := *bound.Selection
		b.InitiatorKind = kind
		data, err := json.Marshal(b)
		must(t, err)
		write(store.Write{Table: "threads", ID: string(run.ThreadID), Expect: map[string]any{"question_id": string(bound.ID)}, Values: map[string]any{"question_selection": data}})
	}
	setKind("")
	refuseReply(fault.VersionConflict)
	setKind(identity.KindExecution)
	refuseReply(fault.VersionConflict)
	setKind(identity.KindHuman)
	resumed, err := s.Reply(ctx, reply)
	must(t, err)
	view, err := cfg.Executions.Get(ctx, scope, resumed.ExecutionID)
	must(t, err)
	if resumed.Replayed || view.Selection.InitiatorKind != identity.KindHuman || view.Selection.Initiator != key {
		t.Fatalf("lost starter on reply: %+v", view.Selection)
	}
	ask.ExpectedLifecycleVersion, ask.CallerKey = resumed.LifecycleVersion, "kind-second"
	swap()
	_, err = s.Ask(ctx, ask)
	requireClass(t, err, fault.Forbidden)
	restore()
}

// Interleave after the answer has been authorized and any admission prepared
// but before the work adapter reads the current service and builds its locks.
type beforeReply struct {
	thread.ReplyPort
	change func()
}

func (p *beforeReply) Reply(ctx context.Context, unit thread.ReplyUnit) (thread.ReplyResult, error) {
	if p.change != nil {
		p.change()
	}
	return p.ReplyPort.Reply(ctx, unit)
}

func checkRespondentCredential(t *testing.T, db backend, cfg thread.ServiceConfig, starter identity.Principal, path string) {
	ctx := t.Context()
	owner := scope
	if path == "no-pipeline" {
		owner.ProjectID = ""
	}
	key := "responder-" + path
	respondent := identity.Principal{ID: id.PrincipalID(key), Kind: identity.KindService, Enabled: true, Scope: owner, Version: 1}
	write := func(w store.Write) {
		_, err := db.Execute(ctx, owner, store.Unit{Writes: []store.Write{w}})
		must(t, err)
	}
	write(insert("services", key, map[string]any{"name": key, "state": "enabled", "roles": []byte(`[]`), "version": 1,
		"token_nonce": make([]byte, 32), "token_expires_at": time.Now().UTC().Add(time.Hour)}))
	issue := func(version uint64, expires time.Time) {
		var nonce, expiry any
		if !expires.IsZero() {
			data := make([]byte, 32)
			data[0] = byte(version)
			nonce, expiry = data, expires
		}
		write(store.Write{Table: "services", ID: key, ExpectVersion: version, Values: map[string]any{"token_expires_at": expiry, "token_nonce": nonce}})
	}
	port := &beforeReply{ReplyPort: cfg.Replies}
	cfg.Replies = port
	live := &storetest.SeededWorkspace{DB: db, Target: strings.Repeat("a", 40)}
	cfg.Coding = &thread.CodingAdmission{Reader: cfg.Coding.Reader, Fences: cfg.Coding.Fences, Workspace: live}
	s, err := thread.NewService(cfg)
	must(t, err)
	create := thread.CreateCommand{Actor: starter, Scope: scope, Title: "Service answer", CallerKey: key, Content: intentContent(key)}
	switch path {
	case "coding":
		create.Start = true
		create.Run = api.ThreadRunOptions{Intent: api.IntentBuild, Instruction: "Answer under your own grant."}
	case "legacy":
		create.Start = true
		create.PipelineID = "legacy"
	}
	first, err := s.Create(ctx, create)
	must(t, err)
	assignment, err := request.ParseAssignment("service/" + key)
	must(t, err)
	ask, err := s.Ask(ctx, thread.AskCommand{Actor: starter, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: first.LifecycleVersion,
		Question: "Proceed?", Assignment: assignment, CallerKey: key, Content: intentContent(key)})
	must(t, err)
	waiting, err := cfg.Reader.Get(ctx, scope, first.ThreadID)
	must(t, err)
	reply := thread.ReplyCommand{Actor: respondent, Scope: scope, ThreadID: first.ThreadID, ExpectedLifecycleVersion: ask.LifecycleVersion,
		QuestionID: waiting.Question.ID, ExpectedQuestionVersion: 1, Answer: "Proceed.", CallerKey: key, Content: intentContent(key)}
	receipts, err := readers.NewReceiptLookup(db)
	must(t, err)
	refuse := func(want fault.Class) {
		t.Helper()
		_, err := s.Reply(ctx, reply)
		requireClass(t, err, want)
		cur, err := cfg.Reader.Get(ctx, scope, first.ThreadID)
		must(t, err)
		_, found, err := receipts.Lookup(ctx, receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID, PrincipalID: respondent.ID,
			Operation: "thread.reply", CallerKey: key})
		must(t, err)
		if found || cur.State != thread.StateWaiting || cur.Question == nil || cur.Question.ID != waiting.Question.ID ||
			len(cur.ExecutionHistory) != len(waiting.ExecutionHistory) || len(cur.Messages) != len(waiting.Messages) {
			t.Fatal("credential refusal left an answer, receipt or execution")
		}
	}
	port.change = func() { issue(1, time.Now().UTC().Add(time.Hour)) }
	refuse(fault.VersionConflict)
	port.change = nil
	refuse(fault.Forbidden)
	reply.Actor.Version = 2
	port.change = func() { issue(2, time.Time{}) }
	refuse(fault.VersionConflict)
	port.change = nil
	issue(3, time.Unix(1, 0).UTC())
	reply.Actor.Version = 4
	refuse(fault.DeadlineExpired)
	if path == "coding" && live.Outcomes[len(live.Outcomes)-1] != observation.RolledBack {
		t.Fatal("refused respondent deadline did not roll back the observation")
	}
	issue(4, time.Now().UTC().Add(time.Hour))
	reply.Actor.Version = 5
	resumed, err := s.Reply(ctx, reply)
	must(t, err)
	if resumed.Replayed || (resumed.ExecutionID != "") != create.Start {
		t.Fatalf("unexpected reply: %+v", resumed)
	}
	if create.Start {
		view, err := cfg.Executions.Get(ctx, scope, resumed.ExecutionID)
		must(t, err)
		if view.Selection.InitiatorKind != identity.KindHuman || view.Selection.Initiator != starter.ID {
			t.Fatal("respondent became starter")
		}
	}
}
