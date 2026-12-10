import assert from "node:assert/strict";
import test from "node:test";
import type { StreamEvent } from "@kodema/sdk";
import {
  INITIAL_SIDEBAR_TASKS_STATE,
  applyProjectStreamEvent,
  clearTaskUnread,
  filterSidebarThreads,
  groupSidebarThreadsHierarchy,
  isSettledThreadState,
  sidebarThreadsReducer,
  taskStateBadgeVariant,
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
