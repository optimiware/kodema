import type { StreamEvent, components } from "@kodema/sdk";

export type ProjectView = components["schemas"]["ProjectView"];
export type ThreadSummaryView = components["schemas"]["ThreadSummaryView"];

export type TaskFilterTab = "all" | "active" | "settled";

export type ProjectSseStatus = "idle" | "connecting" | "connected" | "reconnecting" | "error";

export interface SidebarThreadItem extends ThreadSummaryView {
  unreadCount: number;
  lastEventAt?: string;
}

const SETTLED_TASK_STATES = new Set([
  "done",
  "completed",
  "complete",
  "cancelled",
  "canceled",
  "failed",
  "settled",
  "archived",
  "closed",
]);

export function isSettledThreadState(state: string): boolean {
  return SETTLED_TASK_STATES.has(state.trim().toLowerCase());
}

export function taskStateBadgeVariant(
  state: string,
): "success" | "warning" | "destructive" | "secondary" | "outline" {
  const normalized = state.trim().toLowerCase();
  if (
    normalized === "done" ||
    normalized === "completed" ||
    normalized === "complete" ||
    normalized === "succeeded"
  ) {
    return "success";
  }
  if (
    normalized === "waiting" ||
    normalized === "running" ||
    normalized === "queued" ||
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

export interface HierarchicalSidebarThread {
  item: SidebarThreadItem;
  depth: 0 | 1;
}

/**
 * Orders sidebar threads with 1-level parent_id hierarchy: top-level roots
 * appear first, each immediately followed by its direct children (depth 1).
 * Threads whose parent_id is not present in the current list remain at depth 0
 * so filtered views never drop child threads.
 */
export function groupSidebarThreadsHierarchy(
  threads: readonly SidebarThreadItem[],
): HierarchicalSidebarThread[] {
  const byId = new Set<string>();
  for (const item of threads) {
    byId.add(item.thread_id);
  }
  const childrenByParent = new Map<string, SidebarThreadItem[]>();
  const roots: SidebarThreadItem[] = [];
  for (const item of threads) {
    const parentId = item.parent_id?.trim();
    if (parentId && parentId !== item.thread_id && byId.has(parentId)) {
      const bucket = childrenByParent.get(parentId);
      if (bucket) {
        bucket.push(item);
      } else {
        childrenByParent.set(parentId, [item]);
      }
    } else {
      roots.push(item);
    }
  }
  const out: HierarchicalSidebarThread[] = [];
  for (const root of roots) {
    out.push({ item: root, depth: 0 });
    const children = childrenByParent.get(root.thread_id);
    if (children) {
      for (const child of children) {
        out.push({ item: child, depth: 1 });
      }
    }
  }
  return out;
}

export function mergeTaskList(
  existing: readonly SidebarThreadItem[],
  incoming: readonly ThreadSummaryView[],
): SidebarThreadItem[] {
  const prevById = new Map<string, SidebarThreadItem>();
  for (const task of existing) {
    prevById.set(task.thread_id, task);
  }

  return incoming.map((task) => {
    const prev = prevById.get(task.thread_id);
    return {
      ...task,
      unreadCount: prev?.unreadCount ?? 0,
      lastEventAt: prev?.lastEventAt,
    };
  });
}

export function clearTaskUnread(
  tasks: readonly SidebarThreadItem[],
  threadId: string,
): SidebarThreadItem[] {
  let changed = false;
  const next = tasks.map((task) => {
    if (task.thread_id === threadId && task.unreadCount > 0) {
      changed = true;
      return { ...task, unreadCount: 0 };
    }
    return task;
  });
  return changed ? next : [...tasks];
}

export function filterSidebarThreads(
  tasks: readonly SidebarThreadItem[],
  filter: TaskFilterTab,
  searchQuery: string,
): SidebarThreadItem[] {
  const query = searchQuery.trim().toLowerCase();
  return tasks.filter((task) => {
    const settled = isSettledThreadState(task.state);
    if (filter === "active" && settled) {
      return false;
    }
    if (filter === "settled" && !settled) {
      return false;
    }
    if (query.length > 0) {
      const matchesTitle = task.title.toLowerCase().includes(query);
      const matchesId = task.thread_id.toLowerCase().includes(query);
      const matchesState = task.state.toLowerCase().includes(query);
      return matchesTitle || matchesId || matchesState;
    }
    return true;
  });
}

export interface ProjectEventFoldResult {
  tasks: SidebarThreadItem[];
  needsRefresh: boolean;
  affectedTaskId?: string;
}

export interface SidebarThreadsState {
  tasks: SidebarThreadItem[];
  refreshNonce: number;
}

export type SidebarThreadsAction =
  | { type: "CLEAR" }
  | { type: "MERGE"; incoming: readonly ThreadSummaryView[] }
  | { type: "CLEAR_UNREAD"; threadId: string }
  | {
      type: "STREAM_EVENT";
      event: StreamEvent;
      selectedTaskId: string | null;
    };

export const INITIAL_SIDEBAR_TASKS_STATE: SidebarThreadsState = {
  tasks: [],
  refreshNonce: 0,
};

/**
 * Pure React reducer for sidebar task list state.
 * Increments `refreshNonce` whenever a project SSE event signals `needsRefresh`,
 * avoiding impure variable mutations inside `setState` updaters under React 18/19.
 */
export function sidebarThreadsReducer(
  state: SidebarThreadsState,
  action: SidebarThreadsAction,
): SidebarThreadsState {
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
        tasks: clearTaskUnread(state.tasks, action.threadId),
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
  if (data && typeof data.thread_id === "string" && data.thread_id.trim().length > 0) {
    return data.thread_id.trim();
  }
  if (
    event.type.startsWith("thread.") &&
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
    case "thread.created":
      return "open";
    case "thread.question":
    case "thread.question_asked":
    case "thread.asked":
      return "waiting";
    case "thread.reply":
    case "thread.replied":
      return "open";
    case "thread.completed":
      return "done";
    case "thread.cancelled":
    case "thread.canceled":
      return "cancelled";
    case "thread.started":
    case "thread.restarted":
      return "open";
    default:
      return undefined;
  }
}

/**
 * Pure reducer folding a committed project SSE `StreamEvent` into the sidebar task list.
 * Updates task state badges, lifecycle versions, titles, and unread counts for non-selected tasks.
 */
export function applyProjectStreamEvent(
  tasks: readonly SidebarThreadItem[],
  event: StreamEvent,
  selectedTaskId: string | null,
): ProjectEventFoldResult {
  const threadId = extractTaskIdFromEvent(event);
  if (!threadId) {
    const executionRelated =
      event.type.startsWith("execution.") ||
      event.type === "request.resolved" ||
      event.type === "action.requested";
    return { tasks: [...tasks], needsRefresh: executionRelated };
  }

  const idx = tasks.findIndex((t) => t.thread_id === threadId);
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
    if (event.type === "thread.created") {
      const created: SidebarThreadItem = {
        thread_id: threadId,
        title: newTitle ?? threadId,
        state: inferredState ?? "open",
        content_version: 1,
        lifecycle_version: event.subject_version ?? 1,
        ...(newExecution ? { current_execution: newExecution } : {}),
        unreadCount: threadId === selectedTaskId ? 0 : 1,
        lastEventAt: event.at,
      };
      return {
        tasks: [created, ...tasks],
        needsRefresh: newTitle === undefined,
        affectedTaskId: threadId,
      };
    }
    return {
      tasks: [...tasks],
      needsRefresh: event.type.startsWith("thread."),
      affectedTaskId: threadId,
    };
  }

  const current = tasks[idx]!;
  const isSelected = threadId === selectedTaskId;
  const updated: SidebarThreadItem = {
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
    affectedTaskId: threadId,
  };
}
