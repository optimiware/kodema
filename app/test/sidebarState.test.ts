import assert from "node:assert/strict";
import test from "node:test";
import type { StreamEvent } from "@kodema/sdk";
import {
  applyProjectStreamEvent,
  clearTaskUnread,
  filterSidebarTasks,
  isSettledTaskState,
  type SidebarTaskItem,
} from "../src/features/sidebar/sidebarState.js";

function makeTask(overrides: Partial<SidebarTaskItem> = {}): SidebarTaskItem {
  return {
    task_id: "tsk_1",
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
    type: "task.started",
    scope: { tenant_id: "ten_1", project_id: "prj_1" },
    source: { kind: "human", principal_id: "alice" },
    subject_id: "tsk_1",
    subject_version: 2,
    ...overrides,
  };
}

test("applyProjectStreamEvent updates state and increments unread only for non-selected tasks", () => {
  const initial = [
    makeTask({ task_id: "tsk_1", state: "open" }),
    makeTask({ task_id: "tsk_2", title: "Review PR #147", state: "running" }),
  ];

  // Event on non-selected task increments unread and updates state
  const folded1 = applyProjectStreamEvent(
    initial,
    makeEvent({
      subject_id: "tsk_1",
      type: "task.started",
      subject_version: 2,
    }),
    "tsk_2",
  );
  assert.equal(folded1.needsRefresh, false);
  assert.equal(folded1.tasks[0]?.state, "running");
  assert.equal(folded1.tasks[0]?.lifecycle_version, 2);
  assert.equal(folded1.tasks[0]?.unreadCount, 1);

  // Event on selected task keeps unread at 0
  const folded2 = applyProjectStreamEvent(
    folded1.tasks,
    makeEvent({
      subject_id: "tsk_2",
      type: "task.completed",
      subject_version: 3,
    }),
    "tsk_2",
  );
  assert.equal(folded2.tasks[1]?.state, "completed");
  assert.equal(folded2.tasks[1]?.unreadCount, 0);

  // Clearing unread resets counter
  const cleared = clearTaskUnread(folded2.tasks, "tsk_1");
  assert.equal(cleared[0]?.unreadCount, 0);
});

test("applyProjectStreamEvent adds newly created tasks and requests refresh when title is missing", () => {
  const folded = applyProjectStreamEvent(
    [],
    makeEvent({
      type: "task.created",
      subject_id: "tsk_new",
      subject_version: 1,
    }),
    null,
  );
  assert.equal(folded.tasks.length, 1);
  assert.equal(folded.tasks[0]?.task_id, "tsk_new");
  assert.equal(folded.tasks[0]?.unreadCount, 1);
  assert.equal(folded.needsRefresh, true);
});

test("filterSidebarTasks filters by status tabs and instant search query", () => {
  const tasks = [
    makeTask({ task_id: "tsk_a", title: "Fix OIDC refresh", state: "running" }),
    makeTask({
      task_id: "tsk_b",
      title: "Ship Desktop UI",
      state: "completed",
    }),
    makeTask({
      task_id: "tsk_c",
      title: "Cancel flaky job",
      state: "cancelled",
    }),
  ];

  assert.equal(isSettledTaskState("completed"), true);
  assert.equal(isSettledTaskState("running"), false);

  assert.equal(filterSidebarTasks(tasks, "all", "").length, 3);
  assert.deepEqual(
    filterSidebarTasks(tasks, "active", "").map((t) => t.task_id),
    ["tsk_a"],
  );
  assert.deepEqual(
    filterSidebarTasks(tasks, "settled", "").map((t) => t.task_id),
    ["tsk_b", "tsk_c"],
  );
  assert.deepEqual(
    filterSidebarTasks(tasks, "all", "oidc").map((t) => t.task_id),
    ["tsk_a"],
  );
});
