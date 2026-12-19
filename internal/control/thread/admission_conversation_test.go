package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// requirePresentEmptyConversation asserts the admission input the task service
// hands to pipeline.Admit for a task-bound execution with zero messages. The
// value is the present JSON empty array: non-nil so the pipeline snapshot
// distinguishes it from an absent (nil, thread-free) conversation and workspace
// materialization writes /kodema/thread.json, and valid JSON so a workload can
// parse that file. Every non-empty conversation is a JSON array of messages, so
// the empty array is the consistent encoding rather than zero bytes.
func requirePresentEmptyConversation(t *testing.T, label string, conversation []byte) {
	t.Helper()
	if conversation == nil {
		t.Fatalf("%s admitted a nil task conversation for a task-bound execution with zero messages; want the present JSON empty array so /kodema/thread.json exists", label)
	}
	if string(conversation) != "[]" {
		t.Fatalf("%s admitted conversation = %q; want the present JSON empty array %q of a zero-message task", label, conversation, "[]")
	}
	if !json.Valid(conversation) {
		t.Fatalf("%s admitted conversation %q is not valid JSON", label, conversation)
	}
	var messages []json.RawMessage
	if err := json.Unmarshal(conversation, &messages); err != nil {
		t.Fatalf("%s admitted conversation %q is not a JSON array: %v", label, conversation, err)
	}
	if len(messages) != 0 {
		t.Fatalf("%s admitted conversation %q decodes to %d messages; want a JSON array with zero elements", label, conversation, len(messages))
	}
}

// requireAdmittedMetadata asserts the opaque task metadata travels with the
// admission alongside the conversation.
func requireAdmittedMetadata(t *testing.T, label string, raw []byte, want map[string]string) {
	t.Helper()
	if raw == nil {
		t.Fatalf("%s admitted no task metadata; want %+v", label, want)
	}
	var got map[string]string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("%s admitted metadata %q is not a JSON string object: %v", label, raw, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s admitted metadata = %+v; want %+v", label, got, want)
	}
}

// requireAdmittedSnapshotConversation asserts the admitted snapshot downstream
// of the fake admission keeps the conversation present as the JSON empty
// array. This is the value the execution store and the activation
// materialization consume, so a nil here is the reported missing
// /kodema/thread.json and zero bytes would be an unparseable task file.
func requireAdmittedSnapshotConversation(t *testing.T, label string, snapshot interface {
	HasConversation() bool
	ConversationBytes() []byte
}) {
	t.Helper()
	if !snapshot.HasConversation() {
		t.Fatalf("%s admitted snapshot reports no conversation for a task-bound execution; want an admitted JSON empty-array conversation", label)
	}
	conversation := snapshot.ConversationBytes()
	if conversation == nil {
		t.Fatalf("%s admitted snapshot conversation is nil; want the present JSON empty array", label)
	}
	requirePresentEmptyConversation(t, label+" snapshot", conversation)
}

// TestStartAdmitsPresentEmptyConversation pins that an ordinary thread.start of a
// task whose conversation has zero messages must hand admission the present
// JSON empty array ([]), not nil and not zero bytes. nil is reserved for a
// thread-free execution, and a task-bound execution with nil bytes materializes
// no /kodema/thread.json while KODEMA_THREAD is still set; zero bytes would
// materialize an empty, unparseable task file.
func TestStartAdmitsPresentEmptyConversation(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	value := openTaskWithoutExecution()
	if len(value.Messages) != 0 {
		t.Fatalf("fixture has %d messages; this case must exercise a zero-message task", len(value.Messages))
	}
	env.reader.put(value)

	result, err := env.service.Start(t.Context(), startCommand(actor, value.LifecycleVersion))
	requireNoError(t, err, "Start")

	if env.admission.callCount() != 1 {
		t.Fatalf("admission calls = %d; want exactly one", env.admission.callCount())
	}
	admitted := env.admission.requestsSnapshot()[0]
	if admitted.Thread.ThreadID != threadID {
		t.Fatalf("admitted task id = %q; want %q", admitted.Thread.ThreadID, threadID)
	}
	requirePresentEmptyConversation(t, "thread.start", admitted.Thread.Conversation)
	requireAdmittedMetadata(t, "thread.start", admitted.Thread.Metadata, value.Metadata)

	unit := env.ports.lastStart(t)
	if unit.Snapshot.ThreadID != threadID {
		t.Fatalf("admitted snapshot task id = %q; want %q", unit.Snapshot.ThreadID, threadID)
	}
	requireAdmittedSnapshotConversation(t, "thread.start", unit.Snapshot)
	if unit.NewExecutionID != result.ExecutionID {
		t.Fatalf("queued execution = %q; want result %q", unit.NewExecutionID, result.ExecutionID)
	}
}

// TestCreateAndStartAdmitsPresentEmptyConversation pins the same rule on the
// create_and_start path, which admits a brand-new zero-message thread. The task
// context id, the present JSON empty-array conversation and the caller's opaque
// metadata must reach admission together.
func TestCreateAndStartAdmitsPresentEmptyConversation(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	command := createCommand(actor, "Run release")
	command.Start = true

	result, err := env.service.Create(t.Context(), command)
	requireNoError(t, err, "CreateAndStart")

	if env.admission.callCount() != 1 {
		t.Fatalf("admission calls = %d; want exactly one", env.admission.callCount())
	}
	admitted := env.admission.requestsSnapshot()[0]
	if admitted.Thread.ThreadID == "" || admitted.Thread.ThreadID != result.ThreadID {
		t.Fatalf("admitted task id = %q; want the created task %q", admitted.Thread.ThreadID, result.ThreadID)
	}
	requirePresentEmptyConversation(t, "thread.create_and_start", admitted.Thread.Conversation)
	requireAdmittedMetadata(t, "thread.create_and_start", admitted.Thread.Metadata, map[string]string{
		"stage":    "review",
		"priority": "high",
	})

	unit := env.ports.lastCreate(t)
	if unit.Start == nil {
		t.Fatal("create_and_start committed no start unit")
	}
	requireAdmittedSnapshotConversation(t, "thread.create_and_start", unit.Start.Snapshot)
}

// TestReplyAdmitsConversationWithAnswer is the regression pin for reply
// conversation admission: a reply hands admission the prior messages, the
// answered question (with its durable references, without duplicating it when
// already persisted in messages), and the new answer in chronological order.
func TestReplyAdmitsConversationWithAnswer(t *testing.T) {
	prior := thread.Message{
		Author: engineerPrincipal,
		At:     testNow.Add(-time.Hour),
		Body:   "Initial investigation",
	}
	questionAt := testNow.Add(-5 * time.Minute)
	questionWithRefs := thread.Message{
		Author:     engineerPrincipal,
		At:         questionAt,
		Body:       "Which candidate should land?",
		References: []string{"commit=abcdef123456"},
	}
	cases := map[string]struct {
		messages   []thread.Message
		references []string
		want       []thread.Message
	}{
		"question from waiting slot and answer": {
			messages:   nil,
			references: []string{"commit=abcdef123456"},
			want: []thread.Message{
				questionWithRefs,
				{Author: reviewerPrincipal, At: testNow, Body: "Use candidate B"},
			},
		},
		"prior message plus waiting question and answer": {
			messages:   []thread.Message{prior},
			references: []string{"commit=abcdef123456"},
			want: []thread.Message{
				prior,
				questionWithRefs,
				{Author: reviewerPrincipal, At: testNow, Body: "Use candidate B"},
			},
		},
		"already persisted question message is not duplicated": {
			messages:   []thread.Message{prior, questionWithRefs},
			references: []string{"commit=abcdef123456"},
			want: []thread.Message{
				prior,
				questionWithRefs,
				{Author: reviewerPrincipal, At: testNow, Body: "Use candidate B"},
			},
		},
		"legacy waiting question with intervening comment stays chronological": {
			messages: []thread.Message{
				prior,
				{Author: reviewerPrincipal, At: questionAt.Add(30 * time.Second), Body: "Checking candidate B"},
			},
			references: []string{"commit=abcdef123456"},
			want: []thread.Message{
				prior,
				questionWithRefs,
				{Author: reviewerPrincipal, At: questionAt.Add(30 * time.Second), Body: "Checking candidate B"},
				{Author: reviewerPrincipal, At: testNow, Body: "Use candidate B"},
			},
		},
		"question without references omits references key": {
			messages:   nil,
			references: nil,
			want: []thread.Message{
				{Author: engineerPrincipal, At: questionAt, Body: "Which candidate should land?"},
				{Author: reviewerPrincipal, At: testNow, Body: "Use candidate B"},
			},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			actor := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
			value := waitingTask(t)
			value.Question.At = questionAt
			value.Question.References = tc.references
			value.Messages = tc.messages
			env.reader.put(value)
			env.executions.put(thread.ExecutionView{
				ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
			})

			_, err := env.service.Reply(t.Context(), replyCommand(actor, value.LifecycleVersion, questionID, 1, "Use candidate B"))
			requireNoError(t, err, "Reply")

			admitted := env.admission.requestsSnapshot()[0]
			if admitted.Thread.Conversation == nil {
				t.Fatal("thread.reply admitted a nil conversation; want the prior messages plus the question and answer")
			}
			var decoded []thread.Message
			if err := json.Unmarshal(admitted.Thread.Conversation, &decoded); err != nil {
				t.Fatalf("admitted conversation %q is not a message array: %v", admitted.Thread.Conversation, err)
			}
			if !reflect.DeepEqual(decoded, tc.want) {
				t.Fatalf("admitted conversation = %+v; want %+v", decoded, tc.want)
			}
			if len(tc.references) == 0 {
				var raw []map[string]any
				if err := json.Unmarshal(admitted.Thread.Conversation, &raw); err != nil {
					t.Fatalf("decode raw conversation: %v", err)
				}
				for i, entry := range raw {
					if _, present := entry["references"]; present {
						t.Fatalf("message[%d] serialized empty references key: %s", i, admitted.Thread.Conversation)
					}
				}
			}

			unit := env.ports.lastReply(t)
			if unit.Snapshot.ThreadID != threadID || unit.Snapshot.ConversationBytes() == nil {
				t.Fatalf("reply snapshot task = %q conversation = %q; want task %q with a present conversation", unit.Snapshot.ThreadID, unit.Snapshot.ConversationBytes(), threadID)
			}
			if !json.Valid(unit.Snapshot.ConversationBytes()) {
				t.Fatalf("reply snapshot conversation %q is not valid JSON", unit.Snapshot.ConversationBytes())
			}
		})
	}
}

// TestStartReplayKeepsPresentEmptyConversationAndOneAppliedAdmission models a
// lost response after the start committed: the identical retry must return the
// original execution with one applied admission, and the re-run admission must
// still carry the present JSON empty-array conversation. Admission is
// re-invoked before the receipt-first port replay; the durable invariant is that
// only one start is applied and no second execution exists.
func TestStartReplayKeepsPresentEmptyConversationAndOneAppliedAdmission(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	env.reader.put(openTaskWithoutExecution())

	type committed struct {
		result thread.StartResult
		hash   string
	}
	var mu sync.Mutex
	receipts := make(map[string]committed)
	applied := 0
	original := thread.StartResult{ExecutionID: "execution-original", LifecycleVersion: 5}
	env.ports.setStart(func(unit thread.StartUnit) (thread.StartResult, error) {
		mu.Lock()
		defer mu.Unlock()
		key := unit.Receipt.Key.CallerKey
		if previous, ok := receipts[key]; ok {
			if previous.hash != unit.Receipt.ContentHash {
				return thread.StartResult{}, fault.New(fault.ChangedIdempotencyContent, "changed idempotency content")
			}
			replayed := previous.result
			replayed.Replayed = true
			return replayed, nil
		}
		receipts[key] = committed{result: original, hash: unit.Receipt.ContentHash}
		applied++
		return thread.StartResult{}, fault.New(fault.DependencyUnavailable, "response lost after commit")
	})

	if _, err := env.service.Start(t.Context(), startCommand(actor, 4)); err == nil {
		t.Fatal("first start reported success despite the lost response")
	} else {
		requireFaultClass(t, err, fault.DependencyUnavailable)
	}
	result, err := env.service.Start(t.Context(), startCommand(actor, 4))
	requireNoError(t, err, "Start retry")
	if result.ExecutionID != original.ExecutionID || !result.Replayed {
		t.Fatalf("retry result = %+v; want original %q replayed", result, original.ExecutionID)
	}
	if applied != 1 {
		t.Fatalf("applied starts = %d; want exactly one", applied)
	}

	requests := env.admission.requestsSnapshot()
	if len(requests) == 0 {
		t.Fatal("no admission request was recorded")
	}
	for attempt, admitted := range requests {
		if admitted.Thread.ThreadID != threadID {
			t.Fatalf("attempt %d admitted task id = %q; want %q", attempt, admitted.Thread.ThreadID, threadID)
		}
		requirePresentEmptyConversation(t, "thread.start retry", admitted.Thread.Conversation)
	}
}

// TestTaskAdmissionsPassTitleDescriptionAndMetadata pins that all three
// task-bound admission paths (create_and_start, start, reply) pass the task's
// Title, Description, Metadata, and Conversation into Admission.Admit and
// persist them in the admitted snapshot.
func TestTaskAdmissionsPassTitleDescriptionAndMetadata(t *testing.T) {
	t.Run("create_and_start", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		command := createCommand(actor, "Fix login race")
		command.Start = true
		command.Description = "Reproduce under -race and guard token refresh."
		command.Metadata = []byte(`{"priority":"high","component":"auth"}`)

		_, err := env.service.Create(t.Context(), command)
		requireNoError(t, err, "Create(Start=true)")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.Title != command.Title || admitted.Thread.Description != command.Description {
			t.Fatalf("create_and_start admitted title/description = %q/%q; want %q/%q",
				admitted.Thread.Title, admitted.Thread.Description, command.Title, command.Description)
		}
		requireAdmittedMetadata(t, "create_and_start", admitted.Thread.Metadata, map[string]string{"priority": "high", "component": "auth"})
		unit := env.ports.lastCreate(t)
		if unit.Start == nil || unit.Start.Snapshot.Title != command.Title || unit.Start.Snapshot.Description != command.Description {
			t.Fatalf("create_and_start snapshot title/description = %q/%q; want %q/%q",
				unit.Start.Snapshot.Title, unit.Start.Snapshot.Description, command.Title, command.Description)
		}
		if unit.Start.Snapshot.Metadata["priority"] != "high" || unit.Start.Snapshot.Metadata["component"] != "auth" {
			t.Fatalf("create_and_start snapshot metadata = %+v", unit.Start.Snapshot.Metadata)
		}
	})

	t.Run("start", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		value := openTaskWithoutExecution()
		value.Title = "Harden webhook parser"
		value.Description = "Reject malformed signatures."
		value.Metadata = map[string]string{"team": "platform", "issue": "40"}
		env.reader.put(value)

		_, err := env.service.Start(t.Context(), startCommand(actor, value.LifecycleVersion))
		requireNoError(t, err, "Start")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.Title != value.Title || admitted.Thread.Description != value.Description {
			t.Fatalf("start admitted title/description = %q/%q; want %q/%q",
				admitted.Thread.Title, admitted.Thread.Description, value.Title, value.Description)
		}
		requireAdmittedMetadata(t, "start", admitted.Thread.Metadata, value.Metadata)
		unit := env.ports.lastStart(t)
		if unit.Snapshot.Title != value.Title || unit.Snapshot.Description != value.Description {
			t.Fatalf("start snapshot title/description = %q/%q; want %q/%q",
				unit.Snapshot.Title, unit.Snapshot.Description, value.Title, value.Description)
		}
		if !reflect.DeepEqual(unit.Snapshot.Metadata, value.Metadata) {
			t.Fatalf("start snapshot metadata = %+v; want %+v", unit.Snapshot.Metadata, value.Metadata)
		}
	})

	t.Run("reply", func(t *testing.T) {
		env := newTestEnv(t)
		reviewer := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
		value := waitingTask(t)
		value.Title = "Updated task title"
		value.Description = "Updated description before reply."
		value.Metadata = map[string]string{"env": "staging"}
		env.reader.put(value)
		env.executions.put(thread.ExecutionView{
			ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
		})

		_, err := env.service.Reply(t.Context(), replyCommand(reviewer, value.LifecycleVersion, questionID, value.Question.Version, "Proceed"))
		requireNoError(t, err, "Reply")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.Title != value.Title || admitted.Thread.Description != value.Description {
			t.Fatalf("reply admitted title/description = %q/%q; want %q/%q",
				admitted.Thread.Title, admitted.Thread.Description, value.Title, value.Description)
		}
		requireAdmittedMetadata(t, "reply", admitted.Thread.Metadata, value.Metadata)
		unit := env.ports.lastReply(t)
		if unit.Snapshot.Title != value.Title || unit.Snapshot.Description != value.Description {
			t.Fatalf("reply snapshot title/description = %q/%q; want %q/%q",
				unit.Snapshot.Title, unit.Snapshot.Description, value.Title, value.Description)
		}
		if !reflect.DeepEqual(unit.Snapshot.Metadata, value.Metadata) {
			t.Fatalf("reply snapshot metadata = %+v; want %+v", unit.Snapshot.Metadata, value.Metadata)
		}
	})
}

type stubSnapshotReader struct {
	messages []thread.Message
}

func (s stubSnapshotReader) ReadRecentMessages(context.Context, tenancy.Scope, id.ThreadID, int) ([]thread.Message, error) {
	return s.messages, nil
}

// TestConversationSnapshotBoundsLargeThreadRoom proves that thread.start and
// thread.reply succeed even when the thread room exceeds 64 KiB of messages,
// keeping the newest messages within the 64 KiB admission budget.
func TestConversationSnapshotBoundsLargeThreadRoom(t *testing.T) {
	t.Run("trims older frames to stay within 64 KiB", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		env.reader.put(openTaskWithoutExecution())

		// 3 frames of 30 KiB each (~90 KiB total > 64 KiB limit).
		big1 := strings.Repeat("a", 30<<10)
		big2 := strings.Repeat("b", 30<<10)
		big3 := strings.Repeat("c", 30<<10)
		cfg := env.config
		cfg.ThreadSnapshots = stubSnapshotReader{messages: []thread.Message{
			{Author: "svc-1", At: testNow, Body: big1},
			{Author: "svc-1", At: testNow.Add(time.Second), Body: big2},
			{Author: "svc-1", At: testNow.Add(2 * time.Second), Body: big3},
		}}
		svc, err := thread.NewService(cfg)
		requireNoError(t, err, "NewService")

		_, err = svc.Start(t.Context(), startCommand(actor, 4))
		requireNoError(t, err, "Start with >64 KiB room")

		admitted := env.admission.requestsSnapshot()[0]
		if len(admitted.Thread.Conversation) > 64<<10 {
			t.Fatalf("admitted conversation = %d bytes; want <= 65536", len(admitted.Thread.Conversation))
		}
		var decoded []thread.Message
		if err := json.Unmarshal(admitted.Thread.Conversation, &decoded); err != nil {
			t.Fatalf("unmarshal admitted conversation: %v", err)
		}
		if len(decoded) != 2 || decoded[0].Body != big2 || decoded[1].Body != big3 {
			t.Fatalf("decoded kept %d messages; want newest 2 (big2, big3)", len(decoded))
		}
	})

	t.Run("truncates a single oversized message UTF-8 safely", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		env.reader.put(openTaskWithoutExecution())

		huge := strings.Repeat("é", 40<<10) // 80 KiB UTF-8
		cfg := env.config
		cfg.ThreadSnapshots = stubSnapshotReader{messages: []thread.Message{
			{Author: "svc-1", At: testNow, Body: huge},
		}}
		svc, err := thread.NewService(cfg)
		requireNoError(t, err, "NewService")

		_, err = svc.Start(t.Context(), startCommand(actor, 4))
		requireNoError(t, err, "Start with single >64 KiB frame")

		admitted := env.admission.requestsSnapshot()[0]
		if len(admitted.Thread.Conversation) > 64<<10 {
			t.Fatalf("admitted conversation = %d bytes; want <= 65536", len(admitted.Thread.Conversation))
		}
		var decoded []thread.Message
		if err := json.Unmarshal(admitted.Thread.Conversation, &decoded); err != nil {
			t.Fatalf("unmarshal admitted conversation: %v", err)
		}
		if len(decoded) != 1 || len(decoded[0].Body) == 0 {
			t.Fatalf("decoded = %d messages; want 1 truncated message", len(decoded))
		}
	})
}

func TestWorkOrderFieldsPopulatedOnCreateStartRestartReply(t *testing.T) {
	t.Run("create_and_start keeps ordinary inputs and metadata out of the work identity and brief", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		cmd := createCommand(actor, "Ship work order")
		cmd.Start = true
		cmd.Description = "Default description instruction"
		cmd.Metadata = []byte(`{"repository_resource_id":"repo-meta-1","work_commit":"sha-meta-1"}`)
		cmd.Inputs = map[id.InputKey]string{"work_ref": "refs/heads/work/1", "instruction": "Explicit create instruction"}

		_, err := env.service.Create(t.Context(), cmd)
		requireNoError(t, err, "Create(Start=true)")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.RepositoryResourceID != "" || admitted.Thread.WorkRef != "" ||
			admitted.Thread.WorkCommit != "" || admitted.Thread.Instruction != "" || admitted.Thread.Description != cmd.Description ||
			admitted.Inputs["instruction"] != cmd.Inputs["instruction"] || admitted.Inputs["work_ref"] != cmd.Inputs["work_ref"] ||
			!bytes.Equal(admitted.Thread.Metadata, cmd.Metadata) {
			t.Fatalf("create_and_start ThreadContext = %+v", admitted.Thread)
		}
	})

	t.Run("start populates thread row work_ref, repo, plan_ref, plan_revision", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		value := openTaskWithoutExecution()
		value.RepositoryResourceID = "repo-row-1"
		value.WorkRef = "refs/heads/work/row-1"
		value.PlanRef = "kv:sha256:plan-1"
		value.PlanRevision = 4
		value.Description = "Start brief"
		value.Inputs = map[id.InputKey]string{"work_commit": "commit-start-1"}
		env.reader.put(value)

		_, err := env.service.Start(t.Context(), startCommand(actor, value.LifecycleVersion))
		requireNoError(t, err, "Start")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.RepositoryResourceID != "repo-row-1" ||
			admitted.Thread.WorkRef != "refs/heads/work/row-1" ||
			admitted.Thread.WorkCommit != "" || admitted.Inputs["work_commit"] != "commit-start-1" ||
			admitted.Thread.PlanRef != "kv:sha256:plan-1" ||
			admitted.Thread.PlanRevision != 4 ||
			admitted.Thread.Instruction != "" || admitted.Thread.Description != "Start brief" {
			t.Fatalf("start ThreadContext = %+v", admitted.Thread)
		}
	})

	t.Run("restart keeps cancellation reason out of work order", func(t *testing.T) {
		env := newTestEnv(t)
		actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
		value := openTaskWithoutExecution()
		value.RepositoryResourceID = "repo-row-2"
		value.WorkRef = "refs/heads/work/row-2"
		value.PlanRef = "kv:sha256:plan-2"
		value.PlanRevision = 2
		env.reader.put(value)

		_, err := env.service.Restart(t.Context(), restartCommand(actor, value.LifecycleVersion, "Retry after rebase"))
		requireNoError(t, err, "Restart")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.RepositoryResourceID != "repo-row-2" ||
			admitted.Thread.WorkRef != "refs/heads/work/row-2" ||
			admitted.Thread.PlanRef != "kv:sha256:plan-2" ||
			admitted.Thread.PlanRevision != 2 ||
			admitted.Thread.Instruction != "" || admitted.Thread.Description != value.Description {
			t.Fatalf("restart ThreadContext = %+v", admitted.Thread)
		}
	})

	t.Run("reply populates handoff_answer and question references", func(t *testing.T) {
		env := newTestEnv(t)
		reviewer := humanActor(reviewerPrincipal, tenancy.RoleReviewer)
		value := waitingTask(t)
		value.RepositoryResourceID = "repo-row-3"
		value.WorkRef = "refs/heads/work/row-3"
		value.PlanRef = "kv:sha256:plan-3"
		value.PlanRevision = 5
		value.Question.References = []string{"commit=abc123"}
		env.reader.put(value)
		env.executions.put(thread.ExecutionView{
			ID: executionOne, Version: 2, State: engine.ExecutionCancelled, StopEvidence: confirmedStop(),
		})

		_, err := env.service.Reply(t.Context(), replyCommand(reviewer, value.LifecycleVersion, questionID, value.Question.Version, "Ship option B"))
		requireNoError(t, err, "Reply")

		admitted := env.admission.requestsSnapshot()[0]
		if admitted.Thread.RepositoryResourceID != "repo-row-3" ||
			admitted.Thread.WorkRef != "refs/heads/work/row-3" ||
			admitted.Thread.PlanRef != "kv:sha256:plan-3" ||
			admitted.Thread.PlanRevision != 5 ||
			admitted.Thread.HandoffAnswer != "Ship option B" ||
			len(admitted.Thread.References) != 1 || admitted.Thread.References[0] != "commit=abc123" {
			t.Fatalf("reply ThreadContext = %+v", admitted.Thread)
		}
	})
}

func TestRunOptionsValidatedBeforeAdmission(t *testing.T) {
	env := newTestEnv(t)
	actor := humanActor(engineerPrincipal, tenancy.RoleEngineer)
	env.reader.put(openTaskWithoutExecution())
	for _, options := range []api.ThreadRunOptions{
		{Instruction: "\xff"}, {Instruction: "a\x00b"}, {Instruction: " \n"},
		{Instruction: strings.Repeat("é", api.ThreadMaxBodyBytes/2+1)},
		{References: []string{"session:local"}}, {References: []string{"kv:sha256:bad"}},
		{Intent: "stage"}, {TargetRef: "refs/heads/main"}, {AgentServiceID: "agent-a"},
		{ExpectedWorkRevision: new(uint64(0))}, {ExpectedWorkCommit: new("")},
	} {
		cmd := startCommand(actor, 4)
		cmd.Run = options
		_, err := env.service.Start(t.Context(), cmd)
		requireFaultClass(t, err, fault.InvalidInput)
	}
	if env.admission.callCount() != 0 {
		t.Fatal("invalid intent reached admission")
	}
	requireNoPortCalls(t, env.ports)
	cmd := startCommand(actor, 4)
	cmd.Run.Instruction = strings.Repeat("é", api.ThreadMaxBodyBytes/2-1) + "\r\n"
	cmd.Run.References = []string{"kv://sha256:" + strings.Repeat("b", 64)}
	_, err := env.service.Start(t.Context(), cmd)
	requireNoError(t, err, "bounded run")
	admitted := env.admission.requestsSnapshot()[0]
	if admitted.Thread.Instruction != cmd.Run.Instruction || admitted.Thread.References[0] != cmd.Run.References[0] ||
		!strings.HasPrefix(cmd.Run.References[0], "kv://") {
		t.Fatalf("lost text or mutated caller references: %v", admitted.Thread.References)
	}
}
