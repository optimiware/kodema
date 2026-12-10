import type { StreamEvent, components } from "@kodema/sdk";

export type ProjectView = components["schemas"]["ProjectView"];
export type TaskSummaryView = components["schemas"]["TaskSummaryView"];

export type TaskFilterTab = "all" | "active" | "settled";

export type ProjectSseStatus = "idle" | "connecting" | "connected" | "reconnecting" | "error";

export interface SidebarTaskItem extends TaskSummaryView {
  unreadCount: number;
  lastEventAt?: string;
}

const SETTLED_TASK_STATES = new Set([
  "completed",
  "complete",
  "cancelled",
  "canceled",
  "failed",
  "settled",
  "archived",
  "closed",
]);

export function isSettledTaskState(state: string): boolean {
  return SETTLED_TASK_STATES.has(state.trim().toLowerCase());
}

export function taskStateBadgeVariant(
  state: string,
): "success" | "warning" | "destructive" | "secondary" | "outline" {
  const normalized = state.trim().toLowerCase();
  if (normalized === "completed" || normalized === "complete") {
    return "success";
  }
  if (
    normalized === "running" ||
    normalized === "in_progress" ||
    normalized === "waiting_for_reply" ||
    normalized === "waiting_for_approval" ||
    normalized === "blocked" ||
    normalized === "pending"
  ) {
    return "warning";
  }
  if (
    normalized === "failed" ||
    normalized === "cancelled" ||
    normalized === "canceled"
  ) {
    return "destructive";
  }
  if (normalized === "open" || normalized === "draft" || normalized === "ready") {
    return "outline";
  }
  return "secondary";
}

export function mergeTaskList(
  existing: readonly SidebarTaskItem[],
  incoming: readonly TaskSummaryView[],
): SidebarTaskItem[] {
  const prevById = new Map<string, SidebarTaskItem>();
  for (const task of existing) {
    prevById.set(task.task_id, task);
  }

  return incoming.map((task) => {
    const prev = prevById.get(task.task_id);
    return {
      ...task,
      unreadCount: prev?.unreadCount ?? 0,
      lastEventAt: prev?.lastEventAt,
    };
  });
}

export function clearTaskUnread(
  tasks: readonly SidebarTaskItem[],
  taskId: string,
): SidebarTaskItem[] {
  let changed = false;
  const next = tasks.map((task) => {
    if (task.task_id === taskId && task.unreadCount > 0) {
      changed = true;
      return { ...task, unreadCount: 0 };
    }
    return task;
  });
  return changed ? next : [...tasks];
}

export function filterSidebarTasks(
  tasks: readonly SidebarTaskItem[],
  filter: TaskFilterTab,
  searchQuery: string,
): SidebarTaskItem[] {
  const query = searchQuery.trim().toLowerCase();
  return tasks.filter((task) => {
    const settled = isSettledTaskState(task.state);
    if (filter === "active" && settled) {
      return false;
    }
    if (filter === "settled" && !settled) {
      return false;
    }
    if (query.length > 0) {
      const matchesTitle = task.title.toLowerCase().includes(query);
      const matchesId = task.task_id.toLowerCase().includes(query);
      const matchesState = task.state.toLowerCase().includes(query);
      return matchesTitle || matchesId || matchesState;
    }
    return true;
  });
}

export interface ProjectEventFoldResult {
  tasks: SidebarTaskItem[];
  needsRefresh: boolean;
  affectedTaskId?: string;
}

export interface SidebarTasksState {
  tasks: SidebarTaskItem[];
  refreshNonce: number;
}

export type SidebarTasksAction =
  | { type: "CLEAR" }
  | { type: "MERGE"; incoming: readonly TaskSummaryView[] }
  | { type: "CLEAR_UNREAD"; taskId: string }
  | {
      type: "STREAM_EVENT";
      event: StreamEvent;
      selectedTaskId: string | null;
    };

export const INITIAL_SIDEBAR_TASKS_STATE: SidebarTasksState = {
  tasks: [],
  refreshNonce: 0,
};

/**
 * Pure React reducer for sidebar task list state.
 * Increments `refreshNonce` whenever a project SSE event signals `needsRefresh`,
 * avoiding impure variable mutations inside `setState` updaters under React 18/19.
 */
export function sidebarTasksReducer(
  state: SidebarTasksState,
  action: SidebarTasksAction,
): SidebarTasksState {
  switch (action.type) {
    case "CLEAR":
      return state.tasks.length === 0 && state.refreshNonce === 0
        ? state
        : INITIAL_SIDEBAR_TASKS_STATE;
    case "MERGE":
      return {
        ...state,
        tasks: mergeTaskList(state.tasks, action.incoming),
      };
    case "CLEAR_UNREAD":
      return {
        ...state,
        tasks: clearTaskUnread(state.tasks, action.taskId),
      };
    case "STREAM_EVENT": {
      const folded = applyProjectStreamEvent(
        state.tasks,
        action.event,
        action.selectedTaskId,
      );
      return {
        tasks: folded.tasks,
        refreshNonce: folded.needsRefresh
          ? state.refreshNonce + 1
          : state.refreshNonce,
      };
    }
  }
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return undefined;
}

function extractTaskIdFromEvent(event: StreamEvent): string | undefined {
  const data = asRecord(event.data);
  if (data && typeof data.task_id === "string" && data.task_id.trim().length > 0) {
    return data.task_id.trim();
  }
  if (
    event.type.startsWith("task.") &&
    typeof event.subject_id === "string" &&
    event.subject_id.trim().length > 0
  ) {
    return event.subject_id.trim();
  }
  return undefined;
}

function inferStateFromEvent(event: StreamEvent): string | undefined {
  const data = asRecord(event.data);
  if (data && typeof data.state === "string" && data.state.trim().length > 0) {
    return data.state.trim();
  }
  switch (event.type) {
    case "task.created":
      return "open";
    case "task.started":
    case "task.restarted":
      return "running";
    case "task.completed":
      return "completed";
    case "task.cancelled":
    case "task.canceled":
      return "cancelled";
    case "task.failed":
      return "failed";
    case "task.question_asked":
    case "task.asked":
      return "waiting_for_reply";
    case "task.replied":
      return "running";
    default:
      return undefined;
  }
}

/**
 * Pure reducer folding a committed project SSE `StreamEvent` into the sidebar task list.
 * Updates task state badges, lifecycle versions, titles, and unread counts for non-selected tasks.
 */
export function applyProjectStreamEvent(
  tasks: readonly SidebarTaskItem[],
  event: StreamEvent,
  selectedTaskId: string | null,
): ProjectEventFoldResult {
  const taskId = extractTaskIdFromEvent(event);
  if (!taskId) {
    return { tasks: [...tasks], needsRefresh: false };
  }

  const idx = tasks.findIndex((t) => t.task_id === taskId);
  const inferredState = inferStateFromEvent(event);
  const data = asRecord(event.data);
  const newTitle =
    data && typeof data.title === "string" && data.title.trim().length > 0
      ? data.title.trim()
      : undefined;
  const newExecution =
    data &&
    typeof data.execution_id === "string" &&
    data.execution_id.trim().length > 0
      ? data.execution_id.trim()
      : undefined;

  if (idx === -1) {
    if (event.type === "task.created") {
      const created: SidebarTaskItem = {
        task_id: taskId,
        title: newTitle ?? taskId,
        state: inferredState ?? "open",
        content_version: 1,
        lifecycle_version: event.subject_version ?? 1,
        ...(newExecution ? { current_execution: newExecution } : {}),
        unreadCount: taskId === selectedTaskId ? 0 : 1,
        lastEventAt: event.at,
      };
      return {
        tasks: [created, ...tasks],
        needsRefresh: newTitle === undefined,
        affectedTaskId: taskId,
      };
    }
    return {
      tasks: [...tasks],
      needsRefresh: event.type.startsWith("task."),
      affectedTaskId: taskId,
    };
  }

  const current = tasks[idx]!;
  const isSelected = taskId === selectedTaskId;
  const updated: SidebarTaskItem = {
    ...current,
    ...(newTitle ? { title: newTitle } : {}),
    ...(inferredState ? { state: inferredState } : {}),
    ...(newExecution ? { current_execution: newExecution } : {}),
    ...(typeof event.subject_version === "number" &&
    event.subject_version > current.lifecycle_version
      ? { lifecycle_version: event.subject_version }
      : {}),
    unreadCount: isSelected ? 0 : current.unreadCount + 1,
    lastEventAt: event.at,
  };

  const next = [...tasks];
  next[idx] = updated;
  return {
    tasks: next,
    needsRefresh: false,
    affectedTaskId: taskId,
  };
}
