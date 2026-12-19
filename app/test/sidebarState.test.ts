import assert from "node:assert/strict";
import test from "node:test";
import type { StreamEvent } from "@kodema/sdk";
import {
  INITIAL_SIDEBAR_TASKS_STATE,
  applyProjectStreamEvent,
  clearTaskUnread,
  filterSidebarThreads,
  formatProjectDisplay,
  getSidebarInboxPill,
  getSidebarThreadIndicators,
  groupSidebarThreadsHierarchy,
  isInboxSidebarThread,
  isRequestActivatedEvent,
  isRequestResolvedEvent,
  isSettledThreadState,
  isTerminalExecutionEvent,
  sidebarThreadsReducer,
  taskStateBadgeVariant,
  type InboxItem,
  type SidebarThreadItem,
} from "../src/features/sidebar/sidebarState.js";

function makeTask(overrides: Partial<SidebarThreadItem> = {}): SidebarThreadItem {
  return {
    thread_id: "tsk_1",
    title: "Implement live thread UI",
    state: "open",
    content_version: 1,
    lifecycle_version: 1,
    unreadCount: 0,
    ...overrides,
  };
}

function makeEvent(overrides: Partial<StreamEvent> = {}): StreamEvent {
  return {
    id: "evt_1",
    at: "2026-12-09T12:00:00Z",
    cursor: "cur_1",
    sequence: 1,
    type: "thread.started",
    scope: { tenant_id: "ten_1", project_id: "prj_1" },
    source: { kind: "human", principal_id: "alice" },
    subject_id: "tsk_1",
    subject_version: 2,
    ...overrides,
  };
}

test("replayed publication and older lifecycle events never replace the active writer", () => {
  const task = makeTask({ lifecycle_version: 5, current_execution: "writer" });
  for (const type of [
    "thread.revision.published",
    "thread.revision.reset",
    "thread.cancelled",
  ]) {
    const event = makeEvent({
      type,
      subject_version: 3,
      data: { execution_id: "producer" },
    });
    const result = applyProjectStreamEvent([task], event, null);
    assert.equal(result.needsRefresh, true);
    assert.deepEqual(result.tasks, [task]);
  }
});

test("applyProjectStreamEvent updates state and increments unread only for non-selected tasks", () => {
  const initial = [
    makeTask({ thread_id: "tsk_1", state: "open" }),
    makeTask({ thread_id: "tsk_2", title: "Review PR #147", state: "running" }),
  ];

  // Event on non-selected thread increments unread and updates state (thread.question -> waiting)
  const folded1 = applyProjectStreamEvent(
    initial,
    makeEvent({
      subject_id: "tsk_1",
      type: "thread.question",
      subject_version: 2,
    }),
    "tsk_2",
  );
  assert.equal(folded1.needsRefresh, false);
  assert.equal(folded1.tasks[0]?.state, "waiting");
  assert.equal(folded1.tasks[0]?.lifecycle_version, 2);
  assert.equal(folded1.tasks[0]?.unreadCount, 1);

  // thread.reply transitions back to open
  const foldedReply = applyProjectStreamEvent(
    folded1.tasks,
    makeEvent({
      subject_id: "tsk_1",
      type: "thread.reply",
      subject_version: 3,
    }),
    "tsk_2",
  );
  assert.equal(foldedReply.tasks[0]?.state, "open");

  // Event on selected thread keeps unread at 0 and maps thread.completed -> done
  const folded2 = applyProjectStreamEvent(
    foldedReply.tasks,
    makeEvent({
      subject_id: "tsk_2",
      type: "thread.completed",
      subject_version: 3,
    }),
    "tsk_2",
  );
  assert.equal(folded2.tasks[1]?.state, "done");
  assert.equal(folded2.tasks[1]?.unreadCount, 0);

  // execution.* event without thread_id requests refresh
  const foldedExec = applyProjectStreamEvent(
    folded2.tasks,
    makeEvent({
      type: "execution.started",
      subject_id: "exec_99",
    }),
    "tsk_2",
  );
  assert.equal(foldedExec.needsRefresh, true);

  // Clearing unread resets counter
  const cleared = clearTaskUnread(folded2.tasks, "tsk_1");
  assert.equal(cleared[0]?.unreadCount, 0);
});

test("applyProjectStreamEvent adds newly created tasks and requests refresh when title is missing", () => {
  const folded = applyProjectStreamEvent(
    [],
    makeEvent({
      type: "thread.created",
      subject_id: "tsk_new",
      subject_version: 1,
    }),
    null,
  );
  assert.equal(folded.tasks.length, 1);
  assert.equal(folded.tasks[0]?.thread_id, "tsk_new");
  assert.equal(folded.tasks[0]?.unreadCount, 1);
  assert.equal(folded.needsRefresh, true);
});

test("filterSidebarThreads filters by status tabs and instant search query", () => {
  const tasks = [
    makeTask({ thread_id: "tsk_a", title: "Fix OIDC refresh", state: "running" }),
    makeTask({
      thread_id: "tsk_b",
      title: "Ship Desktop UI",
      state: "completed",
    }),
    makeTask({
      thread_id: "tsk_c",
      title: "Cancel flaky job",
      state: "cancelled",
    }),
  ];

  assert.equal(isSettledThreadState("done"), true);
  assert.equal(isSettledThreadState("completed"), true);
  assert.equal(isSettledThreadState("cancelled"), true);
  assert.equal(isSettledThreadState("waiting"), false);
  assert.equal(isSettledThreadState("open"), false);
  assert.equal(taskStateBadgeVariant("done"), "success");
  assert.equal(taskStateBadgeVariant("waiting"), "warning");
  assert.equal(taskStateBadgeVariant("cancelled"), "destructive");
  assert.equal(taskStateBadgeVariant("open"), "outline");

  const hierarchy = groupSidebarThreadsHierarchy([
    makeTask({ thread_id: "child_1", parent_id: "epic_1", title: "Child 1" }),
    makeTask({ thread_id: "epic_1", title: "Epic 1" }),
    makeTask({ thread_id: "orphan_1", parent_id: "missing_epic", title: "Orphan" }),
  ]);
  assert.deepEqual(
    hierarchy.map((h) => [h.item.thread_id, h.depth]),
    [
      ["epic_1", 0],
      ["child_1", 1],
      ["orphan_1", 0],
    ],
  );

  assert.equal(filterSidebarThreads(tasks, "all", "").length, 3);
  assert.deepEqual(
    filterSidebarThreads(tasks, "active", "").map((t) => t.thread_id),
    ["tsk_a"],
  );
  assert.deepEqual(
    filterSidebarThreads(tasks, "settled", "").map((t) => t.thread_id),
    ["tsk_b", "tsk_c"],
  );
  assert.deepEqual(
    filterSidebarThreads(tasks, "all", "oidc").map((t) => t.thread_id),
    ["tsk_a"],
  );
});

test("sidebarThreadsReducer increments refreshNonce purely when SSE event needsRefresh and tolerates non-object data", () => {
  let state = INITIAL_SIDEBAR_TASKS_STATE;

  // Non-object event data (widened StreamEvent.data: unknown) must not throw
  state = sidebarThreadsReducer(state, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "thread.created",
      subject_id: "tsk_new",
      data: "raw-string-payload",
    }),
    selectedTaskId: null,
  });
  assert.equal(state.tasks.length, 1);
  assert.equal(state.tasks[0]?.thread_id, "tsk_new");
  assert.equal(state.refreshNonce, 1);

  // Subsequent update on existing thread does not bump refreshNonce
  state = sidebarThreadsReducer(state, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "thread.question",
      subject_id: "tsk_new",
      subject_version: 2,
      data: { title: "Hydrated title" },
    }),
    selectedTaskId: null,
  });
  assert.equal(state.tasks[0]?.title, "Hydrated title");
  assert.equal(state.tasks[0]?.state, "waiting");
  assert.equal(state.refreshNonce, 1);

  // Event for an unknown thread.completed triggers another refreshNonce bump
  state = sidebarThreadsReducer(state, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "thread.completed",
      subject_id: "tsk_missing",
    }),
    selectedTaskId: null,
  });
  assert.equal(state.refreshNonce, 2);

  state = sidebarThreadsReducer(state, { type: "CLEAR_UNREAD", threadId: "tsk_new" });
  assert.equal(state.tasks[0]?.unreadCount, 0);

  state = sidebarThreadsReducer(state, { type: "CLEAR" });
  assert.deepEqual(state, INITIAL_SIDEBAR_TASKS_STATE);
});

test("taskStateBadgeVariant maps succeeded and queued execution states", () => {
  assert.equal(taskStateBadgeVariant("succeeded"), "success");
  assert.equal(taskStateBadgeVariant("queued"), "warning");
  assert.equal(taskStateBadgeVariant("cancelled"), "destructive");
});

test("groupSidebarThreadsHierarchy preserves grandchildren, deeper descendants, multi-branch order, and orphan cycles with depth capped at 1", () => {
  const threads: SidebarThreadItem[] = [
    makeTask({ thread_id: "sub_1a", parent_id: "story_1", title: "Sub 1a" }),
    makeTask({ thread_id: "leaf_1a", parent_id: "sub_1a", title: "Leaf 1a" }),
    makeTask({ thread_id: "story_1", parent_id: "epic_1", title: "Story 1" }),
    makeTask({ thread_id: "sub_1b", parent_id: "story_1", title: "Sub 1b" }),
    makeTask({ thread_id: "story_2", parent_id: "epic_1", title: "Story 2" }),
    makeTask({ thread_id: "epic_1", title: "Epic 1" }),
    makeTask({ thread_id: "self_1", parent_id: "self_1", title: "Self parent" }),
    makeTask({ thread_id: "cyc_a", parent_id: "cyc_b", title: "Cycle A" }),
    makeTask({ thread_id: "cyc_b", parent_id: "cyc_a", title: "Cycle B" }),
    makeTask({ thread_id: "cyc_child", parent_id: "cyc_b", title: "Cycle Child" }),
  ];

  const grouped = groupSidebarThreadsHierarchy(threads);

  // Every input thread must be emitted exactly once — zero dropped grandchildren or cycles
  assert.equal(grouped.length, threads.length);
  assert.equal(new Set(grouped.map((g) => g.item.thread_id)).size, threads.length);

  assert.deepEqual(
    grouped.map((g) => [g.item.thread_id, g.depth]),
    [
      ["epic_1", 0],
      ["story_1", 1],
      ["sub_1a", 1],
      ["leaf_1a", 1],
      ["sub_1b", 1],
      ["story_2", 1],
      ["self_1", 0],
      ["cyc_a", 0],
      ["cyc_b", 1],
      ["cyc_child", 1],
    ],
  );
});

test("applyProjectStreamEvent clears current_execution and triggers refresh on terminal execution.* events (with or without thread_id)", () => {
  const terminalEventTypes = [
    "execution.succeeded",
    "execution.completed",
    "execution.failed",
    "execution.cancelled",
    "execution.canceled",
    "execution.timed_out",
    "execution.aborted",
  ] as const;

  for (const eventType of terminalEventTypes) {
    assert.equal(
      isTerminalExecutionEvent(makeEvent({ type: eventType, subject_id: "exec_1" })),
      true,
      `expected ${eventType} to be terminal`,
    );

    // Case A: event includes both thread_id and execution_id
    const withThreadId = applyProjectStreamEvent(
      [
        makeTask({
          thread_id: "tsk_1",
          state: "open",
          current_execution: "exec_1",
          hasPendingRequest: true,
          lifecycle_version: 2,
        }),
      ],
      makeEvent({
        type: eventType,
        subject_id: "exec_1",
        subject_version: 99,
        data: { thread_id: "tsk_1", execution_id: "exec_1", state: "failed" },
      }),
      "tsk_1",
    );
    assert.equal(withThreadId.tasks[0]?.current_execution, undefined);
    assert.equal(withThreadId.tasks[0]?.hasPendingRequest, undefined);
    // Execution state/version must NOT corrupt thread state/lifecycle_version
    assert.equal(withThreadId.tasks[0]?.state, "open");
    assert.equal(withThreadId.tasks[0]?.lifecycle_version, 2);
    assert.equal(withThreadId.needsRefresh, true);

    // Case B: canonical server shape — subject_id is execution_id, no thread_id in data
    const withoutThreadId = applyProjectStreamEvent(
      [
        makeTask({
          thread_id: "tsk_1",
          state: "open",
          current_execution: "exec_1",
          hasPendingRequest: true,
        }),
      ],
      makeEvent({
        type: eventType,
        subject_id: "exec_1",
        data: { execution_id: "exec_1" },
      }),
      "tsk_1",
    );
    assert.equal(withoutThreadId.tasks[0]?.current_execution, undefined);
    assert.equal(withoutThreadId.tasks[0]?.hasPendingRequest, undefined);
    assert.equal(withoutThreadId.needsRefresh, true);
  }

  // Late terminal event for an older execution must NOT clear a newer active execution
  const staleTerminal = applyProjectStreamEvent(
    [
      makeTask({
        thread_id: "tsk_1",
        state: "open",
        current_execution: "exec_2",
        hasPendingRequest: true,
      }),
    ],
    makeEvent({
      type: "execution.cancelled",
      subject_id: "exec_1",
      data: { thread_id: "tsk_1", execution_id: "exec_1" },
    }),
    "tsk_1",
  );
  assert.equal(staleTerminal.tasks[0]?.current_execution, "exec_2");
  assert.equal(staleTerminal.tasks[0]?.hasPendingRequest, true);
  assert.equal(staleTerminal.needsRefresh, true);

  // execution.cleanup never resurrects a cleared execution
  const cleanup = applyProjectStreamEvent(
    [makeTask({ thread_id: "tsk_1", state: "open" })],
    makeEvent({
      type: "execution.cleanup",
      subject_id: "exec_1",
      data: { thread_id: "tsk_1", execution_id: "exec_1" },
    }),
    null,
  );
  assert.equal(cleanup.tasks[0]?.current_execution, undefined);
  assert.equal(cleanup.tasks[0]?.unreadCount, 0);
});

test("waiting approval request-gate state tracks inbox MERGE, SSE action.requested / request.resolved, and sidebar indicators", () => {
  const inboxItem = (overrides: Partial<InboxItem> = {}): InboxItem => ({
    kind: "request",
    at: "2026-12-10T12:00:00Z",
    version: 1,
    thread_id: "tsk_1",
    execution_id: "exec_1",
    action_id: "act_approve",
    assignment: "role/reviewer",
    ...overrides,
  });

  // Initial MERGE with inbox request item flags tsk_1 as waiting on approval gate
  let state = sidebarThreadsReducer(INITIAL_SIDEBAR_TASKS_STATE, {
    type: "MERGE",
    incoming: [
      makeTask({ thread_id: "tsk_1", state: "open", current_execution: "exec_1" }),
      makeTask({ thread_id: "tsk_2", state: "open", current_execution: "exec_2" }),
      makeTask({ thread_id: "tsk_3", state: "done" }),
    ],
    inboxItems: [inboxItem({ thread_id: "tsk_1", execution_id: "exec_1" })],
  });

  assert.equal(state.tasks[0]?.hasPendingRequest, true);
  assert.equal(state.tasks[1]?.hasPendingRequest, undefined);
  assert.equal(state.tasks[2]?.hasPendingRequest, undefined);

  // Indicators: tsk_1 shows waiting approval (not pulsing emerald dot); tsk_2 shows pulsing dot
  assert.deepEqual(getSidebarThreadIndicators(state.tasks[0]!), {
    settled: false,
    isRunning: true,
    isWaitingQuestion: false,
    isWaitingApproval: true,
    showRunningPulse: false,
  });
  assert.deepEqual(getSidebarThreadIndicators(state.tasks[1]!), {
    settled: false,
    isRunning: true,
    isWaitingQuestion: false,
    isWaitingApproval: false,
    showRunningPulse: true,
  });

  // SSE action.requested (matched via execution_id only) flips tsk_2 to pending approval
  assert.equal(
    isRequestActivatedEvent(makeEvent({ type: "action.requested", subject_id: "exec_2" })),
    true,
  );
  assert.equal(
    isRequestActivatedEvent(
      makeEvent({
        type: "action.transition",
        subject_id: "exec_2",
        data: { kind: "request", state: "running" },
      }),
    ),
    true,
  );
  state = sidebarThreadsReducer(state, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "action.requested",
      subject_id: "exec_2",
      data: { action_id: "act_gate_2" },
    }),
    selectedTaskId: "tsk_1",
  });
  assert.equal(state.tasks[1]?.hasPendingRequest, true);
  assert.equal(getSidebarThreadIndicators(state.tasks[1]!).isWaitingApproval, true);
  assert.equal(getSidebarThreadIndicators(state.tasks[1]!).showRunningPulse, false);

  // SSE request.resolved clears hasPendingRequest and bumps refreshNonce
  assert.equal(
    isRequestResolvedEvent(makeEvent({ type: "request.resolved", subject_id: "exec_2" })),
    true,
  );
  const nonceBefore = state.refreshNonce;
  state = sidebarThreadsReducer(state, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "request.resolved",
      subject_id: "exec_2",
      data: { action_id: "act_gate_2", decision: "pass" },
    }),
    selectedTaskId: "tsk_1",
  });
  assert.equal(state.tasks[1]?.hasPendingRequest, undefined);
  assert.equal(getSidebarThreadIndicators(state.tasks[1]!).isWaitingApproval, false);
  assert.equal(getSidebarThreadIndicators(state.tasks[1]!).showRunningPulse, true);
  assert.equal(state.refreshNonce, nonceBefore + 1);

  // Subsequent MERGE with empty inbox clears tsk_1's approval flag authoritatively
  state = sidebarThreadsReducer(state, {
    type: "MERGE",
    incoming: [
      makeTask({ thread_id: "tsk_1", state: "open", current_execution: "exec_1" }),
      makeTask({ thread_id: "tsk_2", state: "waiting" }),
    ],
    inboxItems: [],
  });
  assert.equal(state.tasks[0]?.hasPendingRequest, undefined);
  assert.deepEqual(getSidebarThreadIndicators(state.tasks[1]!), {
    settled: false,
    isRunning: false,
    isWaitingQuestion: true,
    isWaitingApproval: false,
    showRunningPulse: false,
  });
});

test("sidebarState retains request (with stale), waiting_thread, and failed_thread inbox items, supports Inbox tab, and computes concise pills", () => {
  const inboxItems: InboxItem[] = [
    {
      kind: "request",
      at: "2026-12-10T12:00:00Z",
      version: 2,
      thread_id: "tsk_approve",
      execution_id: "exec_1",
      action_id: "act_1",
      assignment: "role/reviewer",
      stale: true,
      stale_reason: "branch head advanced",
    },
    {
      kind: "waiting_thread",
      at: "2026-12-10T12:01:00Z",
      version: 1,
      lifecycle_version: 3,
      thread_id: "tsk_wait",
      assignment: "role/reviewer",
      question_id: "q_1",
      question: "Proceed with schema change?",
    },
    {
      kind: "failed_thread",
      at: "2026-12-10T12:02:00Z",
      version: 4,
      thread_id: "tsk_fail",
      assignment: "role/operator",
    },
  ];

  const merged = sidebarThreadsReducer(INITIAL_SIDEBAR_TASKS_STATE, {
    type: "MERGE",
    incoming: [
      makeTask({ thread_id: "tsk_approve", state: "open", current_execution: "exec_1" }),
      makeTask({ thread_id: "tsk_wait", state: "waiting" }),
      makeTask({ thread_id: "tsk_fail", state: "open" }),
      makeTask({ thread_id: "tsk_plain", state: "open" }),
      makeTask({ thread_id: "tsk_done", state: "done" }),
    ],
    inboxItems,
  });

  const byId = new Map(merged.tasks.map((t) => [t.thread_id, t]));
  const approveTask = byId.get("tsk_approve")!;
  const waitTask = byId.get("tsk_wait")!;
  const failTask = byId.get("tsk_fail")!;
  const plainTask = byId.get("tsk_plain")!;
  const doneTask = byId.get("tsk_done")!;

  assert.equal(approveTask.hasPendingRequest, true);
  assert.equal(approveTask.hasStaleRequest, true);
  assert.deepEqual(approveTask.inboxKinds, ["request"]);
  assert.deepEqual(getSidebarInboxPill(approveTask), { label: "approve", stale: true });

  assert.equal(waitTask.hasWaitingQuestionInbox, true);
  assert.deepEqual(waitTask.inboxKinds, ["waiting_thread"]);
  assert.deepEqual(getSidebarInboxPill(waitTask), { label: "reply" });

  assert.equal(failTask.hasFailedRetryInbox, true);
  assert.deepEqual(failTask.inboxKinds, ["failed_thread"]);
  assert.deepEqual(getSidebarInboxPill(failTask), { label: "retry" });

  assert.equal(isInboxSidebarThread(plainTask), false);
  assert.equal(getSidebarInboxPill(plainTask), null);
  assert.equal(isInboxSidebarThread(doneTask), false);

  // Inbox tab returns only role-inbox threads
  assert.deepEqual(
    filterSidebarThreads(merged.tasks, "inbox", "").map((t) => t.thread_id),
    ["tsk_approve", "tsk_wait", "tsk_fail"],
  );
  // Search composes with Inbox tab
  assert.deepEqual(
    filterSidebarThreads(merged.tasks, "inbox", "tsk_fail").map((t) => t.thread_id),
    ["tsk_fail"],
  );

  // SSE thread.reply clears waiting_thread flag, execution.started clears failed_thread flag
  const afterReply = sidebarThreadsReducer(merged, {
    type: "STREAM_EVENT",
    event: makeEvent({ type: "thread.reply", subject_id: "tsk_wait", subject_version: 4 }),
    selectedTaskId: null,
  });
  const waitAfter = afterReply.tasks.find((t) => t.thread_id === "tsk_wait")!;
  assert.equal(waitAfter.hasWaitingQuestionInbox, undefined);
  assert.equal(isInboxSidebarThread(waitAfter), false);

  const afterRetryStart = sidebarThreadsReducer(afterReply, {
    type: "STREAM_EVENT",
    event: makeEvent({
      type: "execution.started",
      subject_id: "exec_retry",
      data: { thread_id: "tsk_fail", execution_id: "exec_retry" },
    }),
    selectedTaskId: null,
  });
  const failAfter = afterRetryStart.tasks.find((t) => t.thread_id === "tsk_fail")!;
  assert.equal(failAfter.hasFailedRetryInbox, undefined);
  assert.equal(isInboxSidebarThread(failAfter), false);
});

test("formatProjectDisplay exposes distinct project_id slug alongside generic display names", () => {
  assert.deepEqual(
    formatProjectDisplay({ project_id: "tenant-qa", name: "Local project" }),
    {
      primary: "Local project",
      slug: "tenant-qa",
      title: "Local project (tenant-qa)",
    },
  );

  assert.deepEqual(
    formatProjectDisplay({ project_id: "tenant-qa", name: "tenant-qa" }),
    {
      primary: "tenant-qa",
      slug: null,
      title: "tenant-qa",
    },
  );

  assert.deepEqual(
    formatProjectDisplay({ project_id: "prj_only", name: "   " }),
    {
      primary: "prj_only",
      slug: null,
      title: "prj_only",
    },
  );
});
