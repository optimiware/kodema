package thread_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func historyCommand(actor authorize.Principal, limit int, cursor string) thread.HistoryCommand {
	return thread.HistoryCommand{
		Actor:    actor,
		Scope:    actor.Scope,
		ThreadID: threadID,
		Limit:    limit,
		Cursor:   cursor,
	}
}

// TestHistoryPassesScopeLimitAndCursor proves history is an authorized read
// whose stable cursor and limit reach the reader unchanged.
func TestHistoryPassesScopeLimitAndCursor(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	entry := thread.HistoryEntry{
		Kind:        thread.HistoryExecution,
		ExecutionID: executionOne,
		State:       engine.ExecutionSucceeded,
		At:          testNow,
	}
	message := thread.Message{Author: engineerPrincipal, At: testNow, Body: "comment"}
	question := thread.Question{ID: questionID, Body: "question", Version: 1, AskedBy: engineerPrincipal, At: testNow}
	page := thread.HistoryPage{
		Entries: []thread.HistoryEntry{
			entry,
			{Kind: thread.HistoryMessage, Message: &message, At: testNow},
			{Kind: thread.HistoryQuestion, Question: &question, At: testNow},
		},
		NextCursor: "cursor-2",
	}
	env.reader.history = func(_ context.Context, scope tenancy.Scope, threadIDValue id.ThreadID, query thread.HistoryQuery) (thread.HistoryPage, error) {
		if scope != projectScope() || threadIDValue != threadID {
			t.Fatalf("history read = %+v/%q", scope, threadIDValue)
		}
		return page, nil
	}

	result, err := env.service.History(t.Context(), historyCommand(actor, 2, "cursor-1"))
	requireNoError(t, err, "History")
	if !reflect.DeepEqual(result, page) {
		t.Fatalf("history page = %+v; want %+v", result, page)
	}
	queries := env.reader.historyQueries()
	if len(queries) != 1 || queries[0].Limit != 2 || queries[0].Cursor != "cursor-1" {
		t.Fatalf("history queries = %+v; want one with limit 2 cursor cursor-1", queries)
	}
	calls := env.authorizer.captured()
	if len(calls) != 1 || calls[0].Operation != "thread.history" || calls[0].Scope != projectScope() {
		t.Fatalf("authorizer calls = %+v; want one thread.history", calls)
	}
	requireNoPortCalls(t, env.ports)
}

// TestHistoryRefusesUnauthorizedAndCrossScope proves reads are scoped and
// authorized before the reader is called.
func TestHistoryRefusesUnauthorizedAndCrossScope(t *testing.T) {
	t.Run("actor scope mismatch", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		actor.Scope = otherScope()
		_, err := env.service.History(t.Context(), historyCommand(actor, 1, ""))
		requireFaultClass(t, err, fault.Forbidden)
		if len(env.reader.historyQueries()) != 0 {
			t.Fatal("reader called for a cross-scope history command")
		}
	})
	t.Run("authorizer denies", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		env.authorizer.authorize = func(context.Context, authorize.Principal, authorize.OperationName, tenancy.Scope) (authorize.Decision, error) {
			return authorize.DecisionDeny, nil
		}
		_, err := env.service.History(t.Context(), historyCommand(actor, 1, ""))
		requireFaultClass(t, err, fault.Forbidden)
		if len(env.reader.historyQueries()) != 0 {
			t.Fatal("reader called for a denied history command")
		}
	})
	t.Run("membership removed", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		env.authority.read = func(reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
			return allowFacts(reads, func(read authorize.AuthorityRead) bool {
				return read.Check == authorize.CheckMembership
			}), nil
		}
		_, err := env.service.History(t.Context(), historyCommand(actor, 1, ""))
		requireFaultClass(t, err, fault.Forbidden)
		if len(env.reader.historyQueries()) != 0 {
			t.Fatal("reader called after membership removal")
		}
	})
	t.Run("cross-scope task", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		value := baseTask()
		value.Scope = otherScope()
		env.reader.put(value)
		_, err := env.service.History(t.Context(), historyCommand(actor, 1, ""))
		requireFaultClass(t, err, fault.NotFound)
	})
}
