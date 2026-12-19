import type { StreamEvent, components } from "@kodema/sdk";

export type ProjectView = components["schemas"]["ProjectView"];
export type ThreadSummaryView = components["schemas"]["ThreadSummaryView"];
export type InboxItem = components["schemas"]["InboxItem"];

export type TaskFilterTab = "all" | "inbox" | "active" | "settled";

export type SidebarInboxKind = "request" | "waiting_thread" | "failed_thread";

export type ProjectSseStatus = "idle" | "connecting" | "connected" | "reconnecting" | "error";

export interface SidebarThreadItem extends ThreadSummaryView {
  unreadCount: number;
  hasPendingRequest?: boolean;
  hasStaleRequest?: boolean;
  hasWaitingQuestionInbox?: boolean;
  hasFailedRetryInbox?: boolean;
  inboxKinds?: SidebarInboxKind[];
}

export interface SidebarInboxPill {
  label: "approve" | "reply" | "retry";
  stale?: boolean;
}

export interface ProjectDisplayLabel {
  /** Primary display name (project name or project_id fallback). */
  primary: string;
  /** Distinct project_id slug when name differs from project_id; otherwise null. */
  slug: string | null;
  /** Full tooltip label combining name and slug when they differ. */
  title: string;
}

/**
 * Formats a project for the sidebar project switcher trigger so generic names
 * like `Local project` also expose their `project_id` slug concisely.
 */
export function formatProjectDisplay(
  project: Pick<ProjectView, "project_id" | "name">,
): ProjectDisplayLabel {
  const id = project.project_id.trim();
  const name = project.name?.trim() || "";
  if (!name || name === id) {
    return { primary: id, slug: null, title: id };
  }
  return {
    primary: name,
    slug: id,
    title: `${name} (${id})`,
  };
}

export interface SidebarThreadIndicators {
  settled: boolean;
  isRunning: boolean;
  isWaitingQuestion: boolean;
  isWaitingApproval: boolean;
  showRunningPulse: boolean;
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

export function getSidebarThreadIndicators(
  task: Pick<
    SidebarThreadItem,
    "state" | "current_execution" | "hasPendingRequest"
  >,
): SidebarThreadIndicators {
  const settled = isSettledThreadState(task.state);
  const isRunning = !settled && Boolean(task.current_execution);
  const isWaitingQuestion = task.state.trim().toLowerCase() === "waiting";
  const isWaitingApproval = !settled && Boolean(task.hasPendingRequest);
  return {
    settled,
    isRunning,
    isWaitingQuestion,
    isWaitingApproval,
    showRunningPulse: isRunning && !isWaitingApproval,
  };
}

export interface HierarchicalSidebarThread {
  item: SidebarThreadItem;
  depth: 0 | 1;
}

/**
 * Orders sidebar threads in deterministic pre-order parent-first hierarchy with
 * indentation capped at depth 1 (so grandchildren and deeper descendants are
 * always emitted at depth 1 instead of being dropped).
 *
 * Threads whose parent_id is not present in the current list remain at depth 0
 * so filtered views never drop child threads, and any cyclic parent_id chains
 * are broken via a visited set so every input thread is emitted exactly once.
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

  const visited = new Set<string>();
  const out: HierarchicalSidebarThread[] = [];

  const visitSubtree = (start: SidebarThreadItem) => {
    const stack: Array<{ item: SidebarThreadItem; depth: 0 | 1 }> = [
      { item: start, depth: 0 },
    ];
    while (stack.length > 0) {
      const current = stack.pop()!;
      if (visited.has(current.item.thread_id)) {
        continue;
      }
      visited.add(current.item.thread_id);
      out.push(current);
      const children = childrenByParent.get(current.item.thread_id);
      if (children) {
        for (let i = children.length - 1; i >= 0; i -= 1) {
          const child = children[i]!;
          if (!visited.has(child.thread_id)) {
            stack.push({ item: child, depth: 1 });
          }
        }
      }
    }
  };

  for (const root of roots) {
    if (!visited.has(root.thread_id)) {
      visitSubtree(root);
    }
  }

  // Emit any remaining threads belonging to parent_id cycles in deterministic input order.
  for (const item of threads) {
    if (!visited.has(item.thread_id)) {
      visitSubtree(item);
    }
  }

  return out;
}

const ARCHIVED_NO_RETRY_STATES = new Set([
  "done",
  "completed",
  "complete",
  "cancelled",
  "canceled",
  "settled",
  "archived",
  "closed",
]);

export function isInboxSidebarThread(
  task: Pick<
    SidebarThreadItem,
    "hasPendingRequest" | "hasWaitingQuestionInbox" | "hasFailedRetryInbox"
  >,
): boolean {
  return Boolean(
    task.hasPendingRequest ||
      task.hasWaitingQuestionInbox ||
      task.hasFailedRetryInbox,
  );
}

export function getSidebarInboxPill(
  task: Pick<
    SidebarThreadItem,
    | "state"
    | "hasPendingRequest"
    | "hasStaleRequest"
    | "hasWaitingQuestionInbox"
    | "hasFailedRetryInbox"
  >,
): SidebarInboxPill | null {
  const settled = isSettledThreadState(task.state);
  if (!settled && task.hasPendingRequest) {
    return {
      label: "approve",
      ...(task.hasStaleRequest ? { stale: true } : {}),
    };
  }
  if (
    !settled &&
    (task.hasWaitingQuestionInbox ||
      task.state.trim().toLowerCase() === "waiting")
  ) {
    return { label: "reply" };
  }
  if (task.hasFailedRetryInbox) {
    return { label: "retry" };
  }
  return null;
}

function buildInboxKinds(flags: {
  hasPendingRequest: boolean;
  hasWaitingQuestionInbox: boolean;
  hasFailedRetryInbox: boolean;
}): SidebarInboxKind[] {
  const kinds: SidebarInboxKind[] = [];
  if (flags.hasPendingRequest) kinds.push("request");
  if (flags.hasWaitingQuestionInbox) kinds.push("waiting_thread");
  if (flags.hasFailedRetryInbox) kinds.push("failed_thread");
  return kinds;
}

function mergeTaskList(
  existing: readonly SidebarThreadItem[],
  incoming: readonly ThreadSummaryView[],
  inboxItems?: readonly InboxItem[],
): SidebarThreadItem[] {
  const prevById = new Map<string, SidebarThreadItem>();
  for (const task of existing) {
    prevById.set(task.thread_id, task);
  }

  let pendingRequestThreadIds: Set<string> | null = null;
  let pendingRequestExecIds: Set<string> | null = null;
  let staleRequestThreadIds: Set<string> | null = null;
  let staleRequestExecIds: Set<string> | null = null;
  let waitingThreadIds: Set<string> | null = null;
  let failedThreadIds: Set<string> | null = null;

  if (inboxItems !== undefined) {
    pendingRequestThreadIds = new Set<string>();
    pendingRequestExecIds = new Set<string>();
    staleRequestThreadIds = new Set<string>();
    staleRequestExecIds = new Set<string>();
    waitingThreadIds = new Set<string>();
    failedThreadIds = new Set<string>();

    for (const item of inboxItems) {
      const kind = item.kind.trim().toLowerCase();
      const tid = item.thread_id?.trim();
      const eid = item.execution_id?.trim();

      if (kind === "request") {
        if (tid) {
          pendingRequestThreadIds.add(tid);
          if (item.stale) staleRequestThreadIds.add(tid);
        }
        if (eid) {
          pendingRequestExecIds.add(eid);
          if (item.stale) staleRequestExecIds.add(eid);
        }
      } else if (kind === "waiting_thread") {
        if (tid) {
          waitingThreadIds.add(tid);
        }
      } else if (kind === "failed_thread") {
        if (tid) {
          failedThreadIds.add(tid);
        }
      }
    }
  }

  return incoming.map((task) => {
    const prev = prevById.get(task.thread_id);
    const normalizedState = task.state.trim().toLowerCase();
    const settled = isSettledThreadState(task.state);
    const archivedNoRetry = ARCHIVED_NO_RETRY_STATES.has(normalizedState);

    let hasPendingRequest = false;
    let hasStaleRequest = false;
    let hasWaitingQuestionInbox = false;
    let hasFailedRetryInbox = false;

    if (
      pendingRequestThreadIds &&
      pendingRequestExecIds &&
      staleRequestThreadIds &&
      staleRequestExecIds &&
      waitingThreadIds &&
      failedThreadIds
    ) {
      if (!settled) {
        hasPendingRequest =
          pendingRequestThreadIds.has(task.thread_id) ||
          Boolean(
            task.current_execution &&
              pendingRequestExecIds.has(task.current_execution),
          );
        if (hasPendingRequest) {
          hasStaleRequest =
            staleRequestThreadIds.has(task.thread_id) ||
            Boolean(
              task.current_execution &&
                staleRequestExecIds.has(task.current_execution),
            );
        }
        hasWaitingQuestionInbox = waitingThreadIds.has(task.thread_id);
      }
      if (!archivedNoRetry) {
        hasFailedRetryInbox = failedThreadIds.has(task.thread_id);
      }
    } else if (prev) {
      if (!settled) {
        if (
          prev.hasPendingRequest &&
          task.current_execution &&
          (!prev.current_execution ||
            prev.current_execution === task.current_execution)
        ) {
          hasPendingRequest = true;
          hasStaleRequest = Boolean(prev.hasStaleRequest);
        }
        if (prev.hasWaitingQuestionInbox && normalizedState === "waiting") {
          hasWaitingQuestionInbox = true;
        }
      }
      if (!archivedNoRetry && prev.hasFailedRetryInbox) {
        hasFailedRetryInbox = true;
      }
    }

    const inboxKinds = buildInboxKinds({
      hasPendingRequest,
      hasWaitingQuestionInbox,
      hasFailedRetryInbox,
    });

    return {
      ...task,
      unreadCount: prev?.unreadCount ?? 0,
      ...(hasPendingRequest ? { hasPendingRequest: true } : {}),
      ...(hasStaleRequest ? { hasStaleRequest: true } : {}),
      ...(hasWaitingQuestionInbox ? { hasWaitingQuestionInbox: true } : {}),
      ...(hasFailedRetryInbox ? { hasFailedRetryInbox: true } : {}),
      ...(inboxKinds.length > 0 ? { inboxKinds } : {}),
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
    if (filter === "inbox" && !isInboxSidebarThread(task)) {
      return false;
    }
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
}

export interface SidebarThreadsState {
  tasks: SidebarThreadItem[];
  refreshNonce: number;
}

export type SidebarThreadsAction =
  | { type: "CLEAR" }
  | {
      type: "MERGE";
      incoming: readonly ThreadSummaryView[];
      inboxItems?: readonly InboxItem[];
    }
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
        tasks: mergeTaskList(state.tasks, action.incoming, action.inboxItems),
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

const TERMINAL_EXECUTION_EVENT_TYPES = new Set([
  "execution.succeeded",
  "execution.completed",
  "execution.failed",
  "execution.cancelled",
  "execution.canceled",
  "execution.timed_out",
  "execution.aborted",
]);

const TERMINAL_EXECUTION_STATES = new Set([
  "succeeded",
  "completed",
  "complete",
  "done",
  "failed",
  "cancelled",
  "canceled",
  "timed_out",
  "aborted",
]);

const ACTIVE_EXECUTION_EVENT_TYPES = new Set([
  "execution.queued",
  "execution.started",
]);

const REQUEST_ACTIVATED_EVENT_TYPES = new Set([
  "action.requested",
  "request.activated",
  "execution.waiting",
  "execution.request.created",
  "execution.request.requested",
]);

const REQUEST_RESOLVED_EVENT_TYPES = new Set([
  "request.resolved",
  "execution.request.resolved",
  "execution.resolved",
]);

const RESOLVED_REQUEST_ACTION_STATES = new Set([
  ...TERMINAL_EXECUTION_STATES,
  "passed",
  "revised",
  "resolved",
]);

export function isTerminalExecutionEvent(event: StreamEvent): boolean {
  const eventType = event.type.trim().toLowerCase();
  if (TERMINAL_EXECUTION_EVENT_TYPES.has(eventType)) {
    return true;
  }
  if (eventType.startsWith("execution.") && eventType !== "execution.cleanup") {
    const data = asRecord(event.data);
    if (data && typeof data.state === "string") {
      return TERMINAL_EXECUTION_STATES.has(data.state.trim().toLowerCase());
    }
  }
  return false;
}

export function isRequestActivatedEvent(event: StreamEvent): boolean {
  const eventType = event.type.trim().toLowerCase();
  if (REQUEST_ACTIVATED_EVENT_TYPES.has(eventType)) {
    return true;
  }
  if (eventType === "action.transition") {
    const data = asRecord(event.data);
    const kind =
      data && typeof data.kind === "string" ? data.kind.trim().toLowerCase() : "";
    const state =
      data && typeof data.state === "string"
        ? data.state.trim().toLowerCase()
        : "";
    return kind === "request" && (state === "running" || state === "waiting");
  }
  return false;
}

export function isRequestResolvedEvent(event: StreamEvent): boolean {
  const eventType = event.type.trim().toLowerCase();
  if (REQUEST_RESOLVED_EVENT_TYPES.has(eventType)) {
    return true;
  }
  if (eventType === "action.transition") {
    const data = asRecord(event.data);
    const kind =
      data && typeof data.kind === "string" ? data.kind.trim().toLowerCase() : "";
    const state =
      data && typeof data.state === "string"
        ? data.state.trim().toLowerCase()
        : "";
    return kind === "request" && RESOLVED_REQUEST_ACTION_STATES.has(state);
  }
  return false;
}

function extractTaskIdFromEvent(event: StreamEvent): string | undefined {
  const data = asRecord(event.data);
  if (
    data &&
    typeof data.thread_id === "string" &&
    data.thread_id.trim().length > 0
  ) {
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

function extractExecutionIdFromEvent(event: StreamEvent): string | undefined {
  const data = asRecord(event.data);
  if (
    data &&
    typeof data.execution_id === "string" &&
    data.execution_id.trim().length > 0
  ) {
    return data.execution_id.trim();
  }
  if (
    (event.type.startsWith("execution.") ||
      event.type.startsWith("action.") ||
      event.type.startsWith("request.")) &&
    typeof event.subject_id === "string" &&
    event.subject_id.trim().length > 0
  ) {
    return event.subject_id.trim();
  }
  return undefined;
}

function inferThreadStateFromEvent(event: StreamEvent): string | undefined {
  if (!event.type.startsWith("thread.")) {
    return undefined;
  }
  const data = asRecord(event.data);
  if (data && typeof data.state === "string" && data.state.trim().length > 0) {
    return data.state.trim();
  }
  switch (event.type) {
    case "thread.created":
      return "open";
    case "thread.question":
      return "waiting";
    case "thread.reply":
    case "thread.replied":
      return "open";
    case "thread.completed":
      return "done";
    case "thread.cancelled":
    case "thread.canceled":
      return "cancelled";
    default:
      return undefined;
  }
}

/**
 * Pure reducer folding a committed project SSE `StreamEvent` into the sidebar task list.
 * Updates task state badges, active execution indicators, pending approval gates,
 * lifecycle versions, titles, and unread counts for non-selected tasks.
 */
export function applyProjectStreamEvent(
  tasks: readonly SidebarThreadItem[],
  event: StreamEvent,
  selectedTaskId: string | null,
): ProjectEventFoldResult {
  const eventType = event.type.trim().toLowerCase();
  const threadId = extractTaskIdFromEvent(event);
  const executionId = extractExecutionIdFromEvent(event);

  const idx = threadId
    ? tasks.findIndex((t) => t.thread_id === threadId)
    : executionId
      ? tasks.findIndex((t) => t.current_execution === executionId)
      : -1;

  const inferredState = inferThreadStateFromEvent(event);
  const data = asRecord(event.data);
  const newTitle =
    data && typeof data.title === "string" && data.title.trim().length > 0
      ? data.title.trim()
      : undefined;

  const isTerminalExec = isTerminalExecutionEvent(event);
  const isCleanupExec = eventType === "execution.cleanup";
  const isActiveExec = ACTIVE_EXECUTION_EVENT_TYPES.has(eventType);
  const isReqActivated = isRequestActivatedEvent(event);
  const isReqResolved = isRequestResolvedEvent(event);

  if (idx === -1) {
    if (threadId && eventType === "thread.created") {
      const created: SidebarThreadItem = {
        thread_id: threadId,
        title: newTitle ?? threadId,
        state: inferredState ?? "open",
        content_version: 1,
        lifecycle_version: event.subject_version ?? 1,
        ...(executionId ? { current_execution: executionId } : {}),
        unreadCount: threadId === selectedTaskId ? 0 : 1,
      };
      return {
        tasks: [created, ...tasks],
        needsRefresh: newTitle === undefined,
      };
    }
    const relevantToSidebar =
      eventType.startsWith("thread.") ||
      eventType.startsWith("execution.") ||
      eventType.startsWith("action.") ||
      eventType.startsWith("request.");
    return {
      tasks: [...tasks],
      needsRefresh: relevantToSidebar,
    };
  }

  const current = tasks[idx]!;
  // Continuity events invalidate the list. Their producer isn't necessarily
  // the current run, and several changes can share one lifecycle version.
  if (
    /^thread\.(workspace|revision)\./.test(eventType) ||
    (eventType.startsWith("thread.") &&
      event.subject_version !== undefined &&
      event.subject_version < current.lifecycle_version)
  ) {
    return { tasks: [...tasks], needsRefresh: true };
  }
  const isSelected = current.thread_id === selectedTaskId;
  const nextState = inferredState ?? current.state;
  const nextSettled = isSettledThreadState(nextState);
  const matchesCurrentExecution =
    !executionId ||
    !current.current_execution ||
    current.current_execution === executionId;

  let nextCurrentExecution: string | undefined = current.current_execution;
  if (nextSettled) {
    nextCurrentExecution = undefined;
  } else if (isTerminalExec || isCleanupExec) {
    if (!executionId || current.current_execution === executionId) {
      nextCurrentExecution = undefined;
    }
  } else if (
    isActiveExec ||
    (eventType.startsWith("thread.") && Boolean(executionId))
  ) {
    if (executionId) {
      nextCurrentExecution = executionId;
    }
  } else if (isReqActivated) {
    if (executionId && !current.current_execution) {
      nextCurrentExecution = executionId;
    }
  } else if (eventType === "thread.question" && !executionId) {
    nextCurrentExecution = undefined;
  }

  let nextHasPendingRequest = Boolean(current.hasPendingRequest);
  let nextHasStaleRequest = Boolean(current.hasStaleRequest);
  if (nextSettled) {
    nextHasPendingRequest = false;
    nextHasStaleRequest = false;
  } else if (isTerminalExec || isCleanupExec) {
    if (matchesCurrentExecution) {
      nextHasPendingRequest = false;
      nextHasStaleRequest = false;
    }
  } else if (eventType === "thread.question" && !executionId) {
    nextHasPendingRequest = false;
    nextHasStaleRequest = false;
  } else if (isReqActivated) {
    if (!executionId || !nextCurrentExecution || nextCurrentExecution === executionId) {
      nextHasPendingRequest = true;
    }
  } else if (isReqResolved) {
    if (!executionId || !nextCurrentExecution || nextCurrentExecution === executionId) {
      nextHasPendingRequest = false;
      nextHasStaleRequest = false;
    }
  } else if (
    isActiveExec &&
    executionId &&
    current.current_execution &&
    executionId !== current.current_execution
  ) {
    nextHasPendingRequest = false;
    nextHasStaleRequest = false;
  }

  let nextHasWaitingQuestionInbox = Boolean(current.hasWaitingQuestionInbox);
  if (
    nextSettled ||
    eventType === "thread.reply" ||
    eventType === "thread.replied"
  ) {
    nextHasWaitingQuestionInbox = false;
  }

  let nextHasFailedRetryInbox = Boolean(current.hasFailedRetryInbox);
  if (
    ARCHIVED_NO_RETRY_STATES.has(nextState.trim().toLowerCase()) ||
    isActiveExec
  ) {
    nextHasFailedRetryInbox = false;
  }

  const nextInboxKinds = buildInboxKinds({
    hasPendingRequest: nextHasPendingRequest,
    hasWaitingQuestionInbox: nextHasWaitingQuestionInbox,
    hasFailedRetryInbox: nextHasFailedRetryInbox,
  });

  const {
    current_execution: _prevExec,
    hasPendingRequest: _prevReq,
    hasStaleRequest: _prevStale,
    hasWaitingQuestionInbox: _prevWait,
    hasFailedRetryInbox: _prevFail,
    inboxKinds: _prevKinds,
    ...restCurrent
  } = current;

  const updated: SidebarThreadItem = {
    ...restCurrent,
    ...(newTitle ? { title: newTitle } : {}),
    state: nextState,
    ...(nextCurrentExecution ? { current_execution: nextCurrentExecution } : {}),
    ...(nextHasPendingRequest ? { hasPendingRequest: true } : {}),
    ...(nextHasPendingRequest && nextHasStaleRequest
      ? { hasStaleRequest: true }
      : {}),
    ...(nextHasWaitingQuestionInbox ? { hasWaitingQuestionInbox: true } : {}),
    ...(nextHasFailedRetryInbox ? { hasFailedRetryInbox: true } : {}),
    ...(nextInboxKinds.length > 0 ? { inboxKinds: nextInboxKinds } : {}),
    ...(eventType.startsWith("thread.") &&
    typeof event.subject_version === "number" &&
    event.subject_version > current.lifecycle_version
      ? { lifecycle_version: event.subject_version }
      : {}),
    unreadCount: isSelected
      ? 0
      : isCleanupExec
        ? current.unreadCount
        : current.unreadCount + 1,
  };

  const next = [...tasks];
  next[idx] = updated;
  return {
    tasks: next,
    needsRefresh: isTerminalExec || isReqResolved,
  };
}
