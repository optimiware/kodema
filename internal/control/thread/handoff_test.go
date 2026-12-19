package thread_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func askCommand(actor authorize.Principal, expectedLifecycle uint64, question string, assignment request.Assignment) thread.AskCommand {
	return thread.AskCommand{
		Actor:                    actor,
		Scope:                    actor.Scope,
		ThreadID:                 threadID,
		ExpectedLifecycleVersion: expectedLifecycle,
		Question:                 question,
		Assignment:               assignment,
		References:               []string{"git:abc123"},
		CallerKey:                "caller-ask",
		Content:                  receiptContent(`{"question":"` + question + `"}`),
	}
}

func replyCommand(actor authorize.Principal, expectedLifecycle uint64, questionID thread.QuestionID, questionVersion uint64, answer string) thread.ReplyCommand {
	return thread.ReplyCommand{
		Actor:                    actor,
		Scope:                    actor.Scope,
		ThreadID:                 threadID,
		ExpectedLifecycleVersion: expectedLifecycle,
		QuestionID:               questionID,
		ExpectedQuestionVersion:  questionVersion,
		Answer:                   answer,
		CallerKey:                "caller-reply",
		Content:                  receiptContent(`{"answer":"` + answer + `"}`),
	}
}

func cancelCommand(actor authorize.Principal, expectedLifecycle uint64) thread.CancelCommand {
	return thread.CancelCommand{
		Actor:                    actor,
		Scope:                    actor.Scope,
		ThreadID:                 threadID,
		ExpectedLifecycleVersion: expectedLifecycle,
		CallerKey:                "caller-cancel",
		Content:                  receiptContent(`{"cancel":"task"}`),
	}
}

func TestGenericAskPreservesOperatorStarterWithoutRequiringFreshStart(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	value := baseTask()
	value.Initiator = operatorPrincipal
	env.reader.put(value)
	run := openExecution(2)
	run.Selection = &thread.Continuation{PipelineID: pipelineID, Initiator: operatorPrincipal, InitiatorKind: identity.KindHuman}
	env.executions.put(run)
	_, err := env.service.Ask(t.Context(), askCommand(actor, 4, "Which candidate?", roleAssignment(t, tenancy.RoleReviewer)))
	requireNoError(t, err, "interrupt generic retry")
	unit := env.ports.lastAsk(t)
	if unit.Selection == nil || unit.Selection.Initiator != operatorPrincipal || unit.Selection.InitiatorKind != identity.KindHuman {
		t.Fatalf("interruption changed the starter: %+v", unit.Selection)
	}
	for _, read := range unit.Authority {
		if read.Operation == "thread.start" {
			t.Fatal("generic interruption required a new start grant")
		}
	}
}

// TestAskCommitsWaitingHandoff proves ask is one indivisible command: question,
// waiting state, cancellation of the nonterminal execution at its version,
// credential revocation, event and publish, with no request action.
func TestAskCommitsWaitingHandoff(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	value := baseTask()
	env.reader.put(value)
	env.executions.put(openExecution(2))

	assignment := roleAssignment(t, tenancy.RoleReviewer)
	command := askCommand(actor, 4, "Which candidate should land?", assignment)
	result, err := env.service.Ask(t.Context(), command)
	requireNoError(t, err, "Ask")

	if calls := env.executions.calledIDs(); len(calls) != 1 || calls[0] != executionOne {
		t.Fatalf("execution reads = %v; want the current execution %q", calls, executionOne)
	}
	unit := env.ports.lastAsk(t)
	if unit.Owner != actor.Scope || unit.ThreadID != threadID {
		t.Fatalf("ask identity = %+v/%q", unit.Owner, unit.ThreadID)
	}
	if unit.ExpectedLifecycleVersion != 4 || unit.ExpectedExecutionVersion != 2 {
		t.Fatalf("expected versions = %d/%d; want lifecycle 4 and execution 2", unit.ExpectedLifecycleVersion, unit.ExpectedExecutionVersion)
	}
	if unit.QuestionID == "" {
		t.Fatal("ask has no question id")
	}
	if unit.Question != "Which candidate should land?" || unit.Assignment != assignment {
		t.Fatalf("question = %q/%+v", unit.Question, unit.Assignment)
	}
	if len(unit.References) != 1 || unit.References[0] != "git:abc123" {
		t.Fatalf("references = %+v", unit.References)
	}
	if unit.CredentialUpdate == nil || unit.CredentialUpdate.Present() {
		t.Fatalf("credential update = %+v; want a present revocation (absent credential)", unit.CredentialUpdate)
	}

	requireReceipt(t, unit.Receipt, actor.Scope, actor.ID, "thread.ask", command.CallerKey, command.Content, testNow)
	requireAudit(t, unit.Audit, actor.Scope, actor.ID, "thread.ask", testNow)
	requireEvent(t, unit.Events, event.TypeThreadQuestion, actor.Scope, string(threadID), 5, testNow)
	requireNoEvent(t, unit.Events, event.TypeActionRequested)
	requireNoEvent(t, unit.Events, event.TypeRequestActivated)
	requireNoEvent(t, unit.Events, event.TypeExecutionQueued)
	requirePublish(t, unit.PostCommit)
	requireNoDispatch(t, unit.PostCommit)

	requireAuthority(t, unit.Authority, "thread.ask", authorize.CheckMembership)
	taskVersion := requireAuthority(t, unit.Authority, "thread.ask", authorize.CheckThreadVersion)
	if taskVersion.ExpectedVersion != 4 {
		t.Fatalf("thread_version read = %d; want 4", taskVersion.ExpectedVersion)
	}
	executionVersion := requireAuthority(t, unit.Authority, "thread.ask", authorize.CheckExecutionVersion)
	if executionVersion.TargetID != string(executionOne) || executionVersion.ExpectedVersion != 2 {
		t.Fatalf("execution_version read = %+v; want %q@2", executionVersion, executionOne)
	}
	if result.LifecycleVersion != 5 || result.QuestionVersion != 1 || result.Replayed {
		t.Fatalf("ask result = %+v; want lifecycle 5 question 1 fresh", result)
	}
	if env.ports.totalCalls() != 1 {
		t.Fatalf("commit port calls = %d; ask must be one unit", env.ports.totalCalls())
	}
}

func TestAskWaitingReplayPrecedesAdmission(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	env.reader.put(openTaskWithoutExecution())
	var storedHash string
	env.ports.setAsk(func(unit thread.AskUnit) (thread.AskResult, error) {
		storedHash = unit.Receipt.ContentHash
		return thread.AskResult{}, fault.New(fault.DependencyUnavailable, "response lost after commit")
	})

	assignment := roleAssignment(t, tenancy.RoleReviewer)
	cmd := askCommand(actor, 4, "First question", assignment)
	if _, err := env.service.Ask(t.Context(), cmd); err == nil {
		t.Fatal("first ask reported success despite the lost response")
	} else {
		requireFaultClass(t, err, fault.DependencyUnavailable)
	}
	env.reader.put(waitingTask(t))
	env.reader.receipt = func(key receipt.Key, content receipt.Content) ([]byte, error) {
		if key.CallerKey != "caller-ask" {
			return nil, nil
		}
		hash, err := receipt.Fingerprint(content)
		if err != nil || hash != storedHash {
			return nil, fault.New(fault.VersionConflict, "changed question")
		}
		return json.Marshal(thread.AskResult{LifecycleVersion: 5, QuestionVersion: 1})
	}
	result, err := env.service.Ask(t.Context(), cmd)
	requireNoError(t, err, "Ask retry")
	if !result.Replayed || result.LifecycleVersion != 5 {
		t.Fatalf("retry result = %+v; want the original replay", result)
	}
	_, err = env.service.Ask(t.Context(), askCommand(actor, 4, "Different question", assignment))
	requireFaultClass(t, err, fault.VersionConflict)
	cmd.CallerKey = "new-ask"
	_, err = env.service.Ask(t.Context(), cmd)
	requireFaultClass(t, err, fault.VersionConflict)
	if len(env.ports.asks) != 1 {
		t.Fatalf("ask port calls = %d; want only the original commit", len(env.ports.asks))
	}
}

// TestAskRefusesTerminalStates proves done and cancelled tasks are refused
// immediately as version conflicts before reading executions or reaching the port.
func TestAskRefusesTerminalStates(t *testing.T) {
	cases := map[string]thread.Thread{
		"done task":      doneTask(),
		"cancelled task": cancelledTask(),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
			env.reader.put(value)
			_, err := env.service.Ask(t.Context(), askCommand(actor, value.LifecycleVersion, "Question?", roleAssignment(t, tenancy.RoleReviewer)))
			requireFaultClass(t, err, fault.VersionConflict)
			if env.executions.callCount() != 0 {
				t.Fatalf("execution reader calls = %d; want none for terminal task", env.executions.callCount())
			}
			requireNoPortCalls(t, env.ports)
		})
	}
}

// TestReplyQueuesOneFreshExecutionWithUpdatedConversation proves reply is one
// indivisible command: answer, reopen, exactly one fresh execution with the
// updated conversation snapshot, initiator start authority and one receipt.
func TestReplyQueuesOneFreshExecutionWithUpdatedConversation(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	value := waitingTask(t)
	value.Messages = []thread.Message{{
		Author: engineerPrincipal,
		At:     testNow.Add(-time.Hour),
		Body:   "Initial investigation",
	}}
	env.reader.put(value)
	env.executions.put(thread.ExecutionView{
		ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
	})

	command := replyCommand(actor, 4, questionID, 1, "Use candidate B")
	result, err := env.service.Reply(t.Context(), command)
	requireNoError(t, err, "Reply")

	if env.admission.callCount() != 1 {
		t.Fatalf("admission calls = %d; want exactly one", env.admission.callCount())
	}
	admitted := env.admission.requestsSnapshot()[0]
	if admitted.Actor.ID != engineerPrincipal {
		t.Fatalf("admitted actor = %q; want initiator %q (not replier %q)", admitted.Actor.ID, engineerPrincipal, reviewerPrincipal)
	}
	if admitted.Definition.ID != pipelineID {
		t.Fatalf("admitted pipeline = %q; want %q", admitted.Definition.ID, pipelineID)
	}
	if admitted.Inputs["repository"] != "example/repo" {
		t.Fatalf("admitted inputs = %+v", admitted.Inputs)
	}
	if admitted.Thread.ThreadID != threadID {
		t.Fatalf("admitted task id = %q", admitted.Thread.ThreadID)
	}
	conversation := string(admitted.Thread.Conversation)
	if !strings.Contains(conversation, "Use candidate B") {
		t.Fatalf("admitted conversation %q does not carry the answer", conversation)
	}
	if !strings.Contains(conversation, "Initial investigation") {
		t.Fatalf("admitted conversation %q does not retain prior messages", conversation)
	}
	var decodedConversation []thread.Message
	if err := json.Unmarshal(admitted.Thread.Conversation, &decodedConversation); err != nil {
		t.Fatalf("decode admitted conversation: %v", err)
	}
	wantConversation := []thread.Message{
		{
			Author: engineerPrincipal,
			At:     testNow.Add(-time.Hour),
			Body:   "Initial investigation",
		},
		{
			Author:     engineerPrincipal,
			At:         testNow,
			Body:       "Which candidate should land?",
			References: []string{"git:abc123"},
		},
		{
			Author: reviewerPrincipal,
			At:     testNow,
			Body:   "Use candidate B",
		},
	}
	if !reflect.DeepEqual(decodedConversation, wantConversation) {
		t.Fatalf("admitted conversation = %+v; want %+v", decodedConversation, wantConversation)
	}

	if len(env.ports.replies) != 1 {
		t.Fatalf("reply port calls = %d; want exactly one", len(env.ports.replies))
	}
	unit := env.ports.lastReply(t)
	if unit.Owner != actor.Scope || unit.ThreadID != threadID {
		t.Fatalf("reply identity = %+v/%q", unit.Owner, unit.ThreadID)
	}
	if unit.ExpectedLifecycleVersion != 4 || unit.ExpectedQuestionVersion != 1 {
		t.Fatalf("expected versions = %d/%d; want lifecycle 4 question 1", unit.ExpectedLifecycleVersion, unit.ExpectedQuestionVersion)
	}
	if unit.QuestionID != questionID || unit.Answer != "Use candidate B" {
		t.Fatalf("reply = %q/%q", unit.QuestionID, unit.Answer)
	}
	if unit.PipelineID != pipelineID || unit.ExpectedPipelineVersion != 7 {
		t.Fatalf("reply pipeline = %q@%d; want %q@7", unit.PipelineID, unit.ExpectedPipelineVersion, pipelineID)
	}
	if unit.Snapshot.ThreadID != threadID || !strings.Contains(string(unit.Snapshot.ConversationBytes()), "Use candidate B") {
		t.Fatalf("reply snapshot = task %q conversation %q", unit.Snapshot.ThreadID, unit.Snapshot.ConversationBytes())
	}
	if len(unit.Actions) != 1 || unit.Actions[0].Name != "run" {
		t.Fatalf("reply actions = %+v", unit.Actions)
	}
	if unit.Initiator != engineerPrincipal || unit.Initiator == actor.ID {
		t.Fatalf("reply initiator = %q; want the task initiator %q", unit.Initiator, engineerPrincipal)
	}
	if unit.ExecutionPrincipal == "" || unit.NewExecutionID == "" {
		t.Fatalf("reply principals/execution = %q/%q", unit.ExecutionPrincipal, unit.NewExecutionID)
	}
	if !unit.At.Equal(testNow) {
		t.Fatalf("reply time = %v; want %v", unit.At, testNow)
	}
	if !env.principals.called(engineerPrincipal) || !env.principals.called(reviewerPrincipal) {
		t.Fatalf("principal reads = %v; want both the initiator and the respondent", env.principals.calledIDs())
	}

	requireReceipt(t, unit.Receipt, actor.Scope, actor.ID, "thread.reply", command.CallerKey, command.Content, testNow)
	if unit.Receipt.ExecutionID != result.ExecutionID {
		t.Fatalf("receipt execution = %q; want %q", unit.Receipt.ExecutionID, result.ExecutionID)
	}
	if unit.Receipt.SnapshotHash == nil || *unit.Receipt.SnapshotHash != unit.Snapshot.YAMLSHA256 {
		t.Fatalf("receipt snapshot hash = %v; want the admitted snapshot hash", unit.Receipt.SnapshotHash)
	}
	requireAudit(t, unit.Audit, actor.Scope, actor.ID, "thread.reply", testNow)
	requireEvent(t, unit.Events, event.TypeThreadReply, actor.Scope, string(threadID), 5, testNow)
	requireEvent(t, unit.Events, event.TypeExecutionQueued, actor.Scope, string(result.ExecutionID), 1, testNow)
	requirePublish(t, unit.PostCommit)
	requireDispatch(t, unit.PostCommit)

	requireAuthority(t, unit.Authority, "thread.reply", authorize.CheckMembership)
	taskVersion := requireAuthority(t, unit.Authority, "thread.reply", authorize.CheckThreadVersion)
	if taskVersion.ExpectedVersion != 4 {
		t.Fatalf("thread_version read = %d; want 4", taskVersion.ExpectedVersion)
	}
	executionVersion := requireAuthority(t, unit.Authority, "thread.reply", authorize.CheckExecutionVersion)
	if executionVersion.TargetID != string(executionOne) || executionVersion.ExpectedVersion != 2 {
		t.Fatalf("execution_version read = %+v; want %q@2", executionVersion, executionOne)
	}
	pipelineVersion := requireAuthority(t, unit.Authority, "thread.reply", authorize.CheckPipelineVersion)
	if pipelineVersion.TargetID != string(pipelineID) || pipelineVersion.ExpectedVersion != 7 {
		t.Fatalf("pipeline_version read = %+v; want %q@7", pipelineVersion, pipelineID)
	}
	startAuthority := requireStartAuthority(t, unit.Authority, engineerPrincipal)
	if startAuthority.PrincipalID != engineerPrincipal {
		t.Fatalf("initiator start authority = %+v; want %q", startAuthority, engineerPrincipal)
	}
	// A reply always creates a fresh execution, so the conditional operator
	// retry grant can never apply to the initiator. The carried read must not
	// list the operator role: an initiator demoted from engineer to operator-only
	// between the pre-admission check and the commit must be refused by the
	// in-transaction re-evaluation.
	for _, role := range startAuthority.Required.HumanRoles {
		if role == tenancy.RoleOperator {
			t.Fatalf("reply initiator start read requires the conditional operator role: %+v", startAuthority.Required)
		}
	}
	if !reflect.DeepEqual(startAuthority.Required.HumanRoles, []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer}) {
		t.Fatalf("reply initiator start read human roles = %v; want [admin engineer]", startAuthority.Required.HumanRoles)
	}
	if len(startAuthority.Required.ServiceRoles) != 0 {
		t.Fatalf("reply could reauthorize a human starter as a service: %+v", startAuthority.Required)
	}
	if result.ExecutionID != unit.NewExecutionID || result.LifecycleVersion != 5 || result.QuestionVersion != 2 || result.Replayed {
		t.Fatalf("reply result = %+v", result)
	}
	if env.ports.totalCalls() != 1 {
		t.Fatalf("commit port calls = %d; reply must be one unit", env.ports.totalCalls())
	}
}

// TestReplyPreservesQuestionAndReferencesWithoutDuplication proves that a reply
// admits the asked question (with durable references) and the human answer in
// chronological order, without duplicating the question when the store already
// persisted it in Messages during thread.ask (even if a comment arrived while
// waiting).
func TestReplyPreservesQuestionAndReferencesWithoutDuplication(t *testing.T) {
	askAt := testNow.Add(-10 * time.Minute)
	commentAt := testNow.Add(-5 * time.Minute)

	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	value := waitingTask(t)
	value.Question.Body = "Which target environment should I configure (staging or prod)?"
	value.Question.References = []string{"commit=0123456789abcdef"}
	value.Question.At = askAt
	value.Messages = []thread.Message{
		{
			Author:     engineerPrincipal,
			At:         askAt,
			Body:       value.Question.Body,
			References: []string{"commit=0123456789abcdef"},
		},
		{
			Author: engineerPrincipal,
			At:     commentAt,
			Body:   "Added staging notes while waiting",
		},
	}
	env.reader.put(value)
	env.executions.put(thread.ExecutionView{
		ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
	})

	_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Use TARGET_ENV=staging"))
	requireNoError(t, err, "Reply")

	admitted := env.admission.requestsSnapshot()[0]
	var decoded []thread.Message
	if err := json.Unmarshal(admitted.Thread.Conversation, &decoded); err != nil {
		t.Fatalf("decode admitted conversation: %v", err)
	}
	want := []thread.Message{
		{
			Author:     engineerPrincipal,
			At:         askAt,
			Body:       "Which target environment should I configure (staging or prod)?",
			References: []string{"commit=0123456789abcdef"},
		},
		{
			Author: engineerPrincipal,
			At:     commentAt,
			Body:   "Added staging notes while waiting",
		},
		{
			Author: reviewerPrincipal,
			At:     testNow,
			Body:   "Use TARGET_ENV=staging",
		},
	}
	if !reflect.DeepEqual(decoded, want) {
		t.Fatalf("admitted conversation = %+v; want %+v", decoded, want)
	}
}

// TestReplyDispatchWaitsForPredecessorStop proves reply and stop confirmation
// may arrive in either order; the queued execution is the durable dispatch
// record and dispatch waits for confirmed stop.
func TestReplyDispatchWaitsForPredecessorStop(t *testing.T) {
	cases := map[string]struct {
		stop         engine.StopEvidence
		wantDispatch bool
	}{
		"reply before stop confirmation": {stop: pendingStop(), wantDispatch: false},
		"stop confirmed before reply":    {stop: confirmedStop(), wantDispatch: true},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
			env.reader.put(waitingTask(t))
			env.executions.put(thread.ExecutionView{
				ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: testCase.stop,
			})

			_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Answer"))
			requireNoError(t, err, "Reply")
			unit := env.ports.lastReply(t)
			requirePublish(t, unit.PostCommit)
			if testCase.wantDispatch {
				requireDispatch(t, unit.PostCommit)
			} else {
				requireNoDispatch(t, unit.PostCommit)
			}
		})
	}
}

// TestReplyRollsBackOnAdmissionFailure proves a failed admission commits no
// answer, no state change and no reply unit.
func TestReplyRollsBackOnAdmissionFailure(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	env.reader.put(waitingTask(t))
	env.executions.put(thread.ExecutionView{
		ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
	})
	env.admission.admit = func(pipeline.AdmitRequest) (pipeline.AdmissionResult, error) {
		return pipeline.AdmissionResult{}, fault.New(fault.DependencyUnavailable, "admission unavailable")
	}

	_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Answer"))
	requireFaultClass(t, err, fault.DependencyUnavailable)
	if env.admission.callCount() != 1 {
		t.Fatalf("admission calls = %d; want one failed attempt", env.admission.callCount())
	}
	requireNoPortCalls(t, env.ports)
}

// TestReplyRollsBackOnRevokedInitiator proves the initiator's current start
// authority is re-read before admission; a revoked initiator commits nothing.
func TestReplyRollsBackOnRevokedInitiator(t *testing.T) {
	cases := map[string]func(*testEnv){
		"initiator membership removed": func(env *testEnv) {
			delete(env.principals.principals, engineerPrincipal)
		},
		"disabled initiator": func(env *testEnv) {
			env.principals.put(identity.Principal{
				ID: engineerPrincipal, Kind: identity.KindHuman, Scope: projectScope(),
				Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: false, Version: 2,
			})
		},
		"initiator lost start role": func(env *testEnv) {
			env.principals.put(identity.Principal{
				ID: engineerPrincipal, Kind: identity.KindHuman, Scope: projectScope(),
				Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 2,
			})
		},
		// The operator role holds thread.start only conditionally. The reply
		// initiator check is a pre-admission read that cannot evaluate the
		// failed-task condition, so an operator-only initiator must not pass
		// it.
		"initiator holds only the conditional operator grant": func(env *testEnv) {
			env.principals.put(identity.Principal{
				ID: engineerPrincipal, Kind: identity.KindHuman, Scope: projectScope(),
				Roles: []tenancy.Role{tenancy.RoleOperator}, Enabled: true, Version: 2,
			})
		},
		"start authority read denied": func(env *testEnv) {
			env.authority.read = func(reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
				return allowFacts(reads, func(read authorize.AuthorityRead) bool {
					return read.Operation == "thread.start"
				}), nil
			}
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
			env.reader.put(waitingTask(t))
			env.executions.put(thread.ExecutionView{
				ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
			})
			mutate(env)

			_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Answer"))
			requireFaultClass(t, err, fault.Forbidden)
			if env.admission.callCount() != 0 {
				t.Fatalf("admission calls = %d; a revoked initiator must not admit", env.admission.callCount())
			}
			requireNoPortCalls(t, env.ports)
		})
	}
}

// TestReplyEnforcesAssignment proves role assignments require a current human
// role holder and service assignments require the exact service principal.
func TestReplyEnforcesAssignment(t *testing.T) {
	t.Run("role assignment", func(t *testing.T) {
		env := newTestEnv(t)
		env.reader.put(waitingTask(t))
		env.executions.put(thread.ExecutionView{
			ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
		})
		viewer := humanActor(viewerPrincipal, tenancy.RoleViewer)
		_, err := env.service.Reply(t.Context(), replyCommand(viewer, 4, questionID, 1, "Answer"))
		requireFaultClass(t, err, fault.Forbidden)
		if env.admission.callCount() != 0 {
			t.Fatalf("admission calls = %d for an unassigned viewer", env.admission.callCount())
		}
		requireNoPortCalls(t, env.ports)
	})

	t.Run("stale command role", func(t *testing.T) {
		env := newTestEnv(t)
		env.reader.put(waitingTask(t))
		env.executions.put(thread.ExecutionView{
			ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
		})
		// The command claims reviewer but the current principal has only viewer.
		env.principals.put(identity.Principal{
			ID: reviewerPrincipal, Kind: identity.KindHuman, Scope: projectScope(),
			Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 2,
		})
		actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
		_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Answer"))
		requireFaultClass(t, err, fault.Forbidden)
		requireNoPortCalls(t, env.ports)
	})

	t.Run("service assignment", func(t *testing.T) {
		env := newTestEnv(t)
		value := waitingTask(t)
		value.Question.Assignment = serviceAssignment(t, string(serviceAPrincipal))
		env.reader.put(value)
		env.executions.put(thread.ExecutionView{
			ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
		})

		other := serviceActor(serviceBPrincipal, tenancy.RoleReviewer)
		_, err := env.service.Reply(t.Context(), replyCommand(other, 4, questionID, 1, "Answer"))
		requireFaultClass(t, err, fault.Forbidden)
		requireNoPortCalls(t, env.ports)

		human := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
		_, err = env.service.Reply(t.Context(), replyCommand(human, 4, questionID, 1, "Answer"))
		requireFaultClass(t, err, fault.Forbidden)
		requireNoPortCalls(t, env.ports)

		assigned := serviceActor(serviceAPrincipal, tenancy.RoleReviewer)
		_, err = env.service.Reply(t.Context(), replyCommand(assigned, 4, questionID, 1, "Answer"))
		requireNoError(t, err, "assigned service reply")
		if len(env.ports.replies) != 1 {
			t.Fatalf("reply port calls = %d; want the assigned service's one reply", len(env.ports.replies))
		}
	})
}

// TestReplyRefusesStaleQuestionAndTerminalStates proves the outstanding
// question/version and terminal task state are checked before admission.
func TestReplyRefusesStaleQuestionAndTerminalStates(t *testing.T) {
	cases := map[string]struct {
		task    func(*testing.T) thread.Thread
		command func(authorize.Principal) thread.ReplyCommand
		want    []fault.Class
	}{
		"wrong question": {
			task: waitingTask,
			command: func(actor authorize.Principal) thread.ReplyCommand {
				return replyCommand(actor, 4, thread.QuestionID("question-other"), 1, "Answer")
			},
			want: []fault.Class{fault.VersionConflict, fault.NotFound},
		},
		"stale question version": {
			task: waitingTask,
			command: func(actor authorize.Principal) thread.ReplyCommand {
				return replyCommand(actor, 4, questionID, 0, "Answer")
			},
			want: []fault.Class{fault.VersionConflict},
		},
		"done task": {
			task: func(*testing.T) thread.Thread { return doneTask() },
			command: func(actor authorize.Principal) thread.ReplyCommand {
				return replyCommand(actor, 4, questionID, 1, "Answer")
			},
			want: []fault.Class{fault.VersionConflict},
		},
		"cancelled task": {
			task: func(*testing.T) thread.Thread { return cancelledTask() },
			command: func(actor authorize.Principal) thread.ReplyCommand {
				return replyCommand(actor, 4, questionID, 1, "Answer")
			},
			want: []fault.Class{fault.VersionConflict},
		},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
			env.reader.put(testCase.task(t))
			_, err := env.service.Reply(t.Context(), testCase.command(actor))
			requireFaultClassOneOf(t, err, testCase.want...)
			if env.admission.callCount() != 0 {
				t.Fatalf("admission calls = %d", env.admission.callCount())
			}
			requireNoPortCalls(t, env.ports)
		})
	}
}

func TestReplyOpenThreadOnlyReplaysCommittedAnswer(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	value := baseTask()
	env.reader.put(value)
	original := thread.ReplyResult{ExecutionID: "execution-original", LifecycleVersion: 5, QuestionVersion: 2, Replayed: true}
	cmd := replyCommand(actor, 4, questionID, 1, "Answer")
	env.reader.receipt = func(key receipt.Key, _ receipt.Content) ([]byte, error) {
		if key.CallerKey == "caller-reply" {
			return json.Marshal(original)
		}
		return nil, nil
	}
	result, err := env.service.Reply(t.Context(), cmd)
	requireNoError(t, err, "Reply retry on an open task")
	if result != original {
		t.Fatalf("reply result = %+v; want the original replay %+v", result, original)
	}
	cmd.CallerKey = "fresh-reply"
	_, err = env.service.Reply(t.Context(), cmd)
	requireFaultClass(t, err, fault.VersionConflict)
	requireNoPortCalls(t, env.ports)
	if env.admission.callCount() != 0 {
		t.Fatal("reply on an open thread reached admission")
	}
}

// TestReplyPreservesPredecessorCompletesThread proves a paused execution started
// with a per-start completes_thread override keeps that setting across
// thread.ask -> thread.reply rather than silently reverting to the pipeline default.
func TestReplyPreservesPredecessorCompletesThread(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	value := waitingTask(t)
	env.reader.put(value)
	falseVal := false
	env.executions.put(thread.ExecutionView{
		ID:              executionOne,
		Version:         2,
		State:           engine.ExecutionCancelled,
		StopEvidence:    confirmedStop(),
		CompletesThread: &falseVal,
	})

	_, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Continue stage"))
	requireNoError(t, err, "Reply")

	admitReq := env.admission.requestsSnapshot()[0]
	if admitReq.CompletesThread == nil || *admitReq.CompletesThread {
		t.Fatalf("admit CompletesThread = %v; want pointer to false", admitReq.CompletesThread)
	}
}

// TestReplyWithoutSelectedPipelineReopensTask proves #149: answering a
// waiting question on a pipeline-less task commits the reply, clears the
// question, transitions waiting -> open, and emits thread.reply without
// admitting an execution.
func TestReplyWithoutSelectedPipelineReopensTask(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
	value := waitingTask(t)
	value.SelectedPipeline = ""
	value.CurrentExecution = ""
	value.ExecutionHistory = nil
	env.reader.put(value)

	result, err := env.service.Reply(t.Context(), replyCommand(actor, 4, questionID, 1, "Soft warning badge"))
	requireNoError(t, err, "Reply without selected pipeline")

	if result.ExecutionID != "" {
		t.Fatalf("reply result ExecutionID = %q; want empty", result.ExecutionID)
	}
	if result.LifecycleVersion != 5 || result.QuestionVersion != 2 {
		t.Fatalf("reply result = %+v; want lifecycle 5 question 2", result)
	}
	if env.admission.callCount() != 0 {
		t.Fatalf("admission calls = %d; want 0", env.admission.callCount())
	}
	unit := env.ports.lastReply(t)
	if unit.PipelineID != "" || unit.NewExecutionID != "" || unit.ExpectedPipelineVersion != 0 {
		t.Fatalf("reply unit unexpectedly populated execution fields: %+v", unit)
	}
	requireEvent(t, unit.Events, event.TypeThreadReply, actor.Scope, string(threadID), 5, testNow)
	if len(unit.Events) != 1 {
		t.Fatalf("events count = %d; want 1 (thread.reply only)", len(unit.Events))
	}
	requirePublish(t, unit.PostCommit)
	requireNoDispatch(t, unit.PostCommit)
}

// TestCancelCommitsCancelledTask proves cancel is one unit: cancelled state,
// execution cancellation at its expected version, credential revocation,
// event and publish.
func TestCancelCommitsCancelledTask(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(operatorPrincipal, tenancy.RoleOperator)
	value := baseTask()
	env.reader.put(value)
	env.executions.put(openExecution(2))

	command := cancelCommand(actor, 4)
	result, err := env.service.Cancel(t.Context(), command)
	requireNoError(t, err, "Cancel")

	if calls := env.executions.calledIDs(); len(calls) != 1 || calls[0] != executionOne {
		t.Fatalf("execution reads = %v; want %q", calls, executionOne)
	}
	unit := env.ports.lastCancel(t)
	if unit.Owner != actor.Scope || unit.ThreadID != threadID {
		t.Fatalf("cancel identity = %+v/%q", unit.Owner, unit.ThreadID)
	}
	if unit.ExpectedLifecycleVersion != 4 || unit.ExpectedExecutionVersion != 2 {
		t.Fatalf("expected versions = %d/%d; want lifecycle 4 execution 2", unit.ExpectedLifecycleVersion, unit.ExpectedExecutionVersion)
	}
	if unit.CredentialUpdate == nil || unit.CredentialUpdate.Present() {
		t.Fatalf("credential update = %+v; want an absent credential", unit.CredentialUpdate)
	}
	requireReceipt(t, unit.Receipt, actor.Scope, actor.ID, "thread.cancel", command.CallerKey, command.Content, testNow)
	requireAudit(t, unit.Audit, actor.Scope, actor.ID, "thread.cancel", testNow)
	requireEvent(t, unit.Events, event.TypeThreadCancelled, actor.Scope, string(threadID), 5, testNow)
	requirePublish(t, unit.PostCommit)
	requireNoDispatch(t, unit.PostCommit)

	requireAuthority(t, unit.Authority, "thread.cancel", authorize.CheckMembership)
	taskVersion := requireAuthority(t, unit.Authority, "thread.cancel", authorize.CheckThreadVersion)
	if taskVersion.ExpectedVersion != 4 {
		t.Fatalf("thread_version read = %d; want 4", taskVersion.ExpectedVersion)
	}
	executionVersion := requireAuthority(t, unit.Authority, "thread.cancel", authorize.CheckExecutionVersion)
	if executionVersion.TargetID != string(executionOne) || executionVersion.ExpectedVersion != 2 {
		t.Fatalf("execution_version read = %+v; want %q@2", executionVersion, executionOne)
	}
	if result.LifecycleVersion != 5 || result.Replayed {
		t.Fatalf("cancel result = %+v; want lifecycle 5 fresh", result)
	}
	if env.admission.callCount() != 0 {
		t.Fatalf("admission calls = %d during cancel", env.admission.callCount())
	}
}

// TestCancelStateChecksStayAtThePort proves a done or already-cancelled task
// still reaches the receipt-first port: the port returns the conflict or the
// original replay, so a lost-response retry converges.
func TestCancelStateChecksStayAtThePort(t *testing.T) {
	t.Run("done task conflict", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(operatorPrincipal, tenancy.RoleOperator)
		env.reader.put(doneTask())
		env.ports.setCancel(func(unit thread.CancelUnit) (thread.CancelResult, error) {
			return thread.CancelResult{}, fault.New(fault.VersionConflict, "task is done")
		})
		_, err := env.service.Cancel(t.Context(), cancelCommand(actor, 4))
		requireFaultClass(t, err, fault.VersionConflict)
		if len(env.ports.cancels) != 1 {
			t.Fatalf("cancel port calls = %d; want the port to check state", len(env.ports.cancels))
		}
	})
	t.Run("already cancelled replay", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(operatorPrincipal, tenancy.RoleOperator)
		env.reader.put(cancelledTask())
		original := thread.CancelResult{LifecycleVersion: 5, Replayed: true}
		env.ports.setCancel(func(unit thread.CancelUnit) (thread.CancelResult, error) {
			return original, nil
		})
		result, err := env.service.Cancel(t.Context(), cancelCommand(actor, 4))
		requireNoError(t, err, "Cancel replay")
		if result != original {
			t.Fatalf("cancel result = %+v; want %+v", result, original)
		}
	})
}

// TestAskAndCancelConflictOnOneTaskVersion proves ask and cancel carry the same
// expected lifecycle version, so the second command loses as a version conflict
// rather than producing a partial handoff.
func TestAskAndCancelConflictOnOneTaskVersion(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	value := baseTask()
	env.reader.put(value)
	env.executions.put(openExecution(2))

	applied := uint64(4)
	env.ports.setAsk(func(unit thread.AskUnit) (thread.AskResult, error) {
		if unit.ExpectedLifecycleVersion != applied {
			return thread.AskResult{}, fault.New(fault.VersionConflict, "stale ask")
		}
		applied++
		return thread.AskResult{LifecycleVersion: applied, QuestionVersion: 1}, nil
	})
	env.ports.setCancel(func(unit thread.CancelUnit) (thread.CancelResult, error) {
		if unit.ExpectedLifecycleVersion != applied {
			return thread.CancelResult{}, fault.New(fault.VersionConflict, "stale cancel")
		}
		applied++
		return thread.CancelResult{LifecycleVersion: applied}, nil
	})

	assignment := roleAssignment(t, tenancy.RoleReviewer)
	_, err := env.service.Ask(t.Context(), askCommand(actor, 4, "Question", assignment))
	requireNoError(t, err, "Ask")
	_, err = env.service.Cancel(t.Context(), cancelCommand(actor, 4))
	requireFaultClass(t, err, fault.VersionConflict)
	if applied != 5 {
		t.Fatalf("applied version = %d; want only the ask to commit", applied)
	}
}

// requireStartAuthority returns the thread.start membership read for one
// initiator. Unlike requireAuthority it does not require the read's Required set
// to equal the registry grant: a reply's initiator read deliberately narrows the
// human roles because the conditional operator retry can never apply to a fresh
// reply execution.
func requireStartAuthority(t *testing.T, reads []authorize.AuthorityRead, initiator id.PrincipalID) authorize.AuthorityRead {
	t.Helper()
	for _, read := range reads {
		if read.Operation == "thread.start" && read.Check == authorize.CheckMembership && read.PrincipalID == initiator {
			return read
		}
	}
	t.Fatalf("authority reads %+v do not contain the thread.start membership read for %q", reads, initiator)
	return authorize.AuthorityRead{}
}
