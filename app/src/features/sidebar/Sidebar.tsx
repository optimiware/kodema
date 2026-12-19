import {
  KodemaApiError,
  streamProjectEvents,
  type KodemaClient,
  type StreamEvent,
  type components,
} from "@kodema/sdk";
import {
  Plus,
  RefreshCw,
  Search,
} from "lucide-react";
import {
  useCallback,
  useEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
} from "react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { desktopGetWithEnvelope } from "@/lib/kodema";
import { getThreadRoleCapabilities, type WhoamiLike } from "@/lib/rbac";
import { cn } from "@/lib/utils";
import { NewThreadDialog } from "./NewThreadDialog";
import {
  INITIAL_SIDEBAR_TASKS_STATE,
  filterSidebarThreads,
  formatProjectDisplay,
  getSidebarInboxPill,
  getSidebarThreadIndicators,
  groupSidebarThreadsHierarchy,
  isInboxSidebarThread,
  isSettledThreadState,
  sidebarThreadsReducer,
  type InboxItem,
  type ProjectSseStatus,
  type ProjectView,
  type SidebarThreadItem,
  type TaskFilterTab,
  type ThreadSummaryView,
} from "./sidebarState";

type PipelineSummaryView = components["schemas"]["PipelineSummaryView"];

export interface SubthreadParentTarget {
  parentId: string;
  parentTitle: string;
}

export interface SidebarProps {
  client: KodemaClient;
  connected: boolean;
  whoami?: WhoamiLike | null;
  pipelines?: readonly PipelineSummaryView[];
  defaultProjectId?: string;
  selectedProjectId: string | null;
  selectedTaskId: string | null;
  onSelectProject: (projectId: string | null) => void;
  onSelectTask: (task: SidebarThreadItem | null) => void;
  taskRefreshNonce: number;
  onProjectEvent?: (event: StreamEvent) => void;
  onStreamOpen?: () => void;
  onTasksChange?: (tasks: readonly SidebarThreadItem[]) => void;
  subthreadTarget?: SubthreadParentTarget | null;
  onSubthreadTargetClear?: () => void;
}

export function Sidebar({
  client,
  connected,
  whoami = null,
  pipelines,
  defaultProjectId,
  selectedProjectId,
  selectedTaskId,
  onSelectProject,
  onSelectTask,
  taskRefreshNonce,
  onProjectEvent,
  onStreamOpen,
  onTasksChange,
  subthreadTarget = null,
  onSubthreadTargetClear,
}: SidebarProps) {
  const [projects, setProjects] = useState<ProjectView[]>([]);
  const [projectsLoading, setProjectsLoading] = useState(false);
  const [tasksState, dispatchTasks] = useReducer(
    sidebarThreadsReducer,
    INITIAL_SIDEBAR_TASKS_STATE,
  );
  const tasks = tasksState.tasks;
  const [tasksLoading, setTasksLoading] = useState(false);
  const [sidebarError, setSidebarError] = useState<string | null>(null);
  const [filterTab, setFilterTab] = useState<TaskFilterTab>("all");
  const [searchQuery, setSearchQuery] = useState("");
  const [sseStatus, setSseStatus] = useState<ProjectSseStatus>("idle");
  const [reconnectAttempt, setReconnectAttempt] = useState(0);
  const [newTaskOpen, setNewTaskOpen] = useState(false);
  const [dialogParent, setDialogParent] =
    useState<SubthreadParentTarget | null>(null);

  const roleCaps = useMemo(
    () => getThreadRoleCapabilities(whoami, selectedProjectId),
    [whoami, selectedProjectId],
  );
  const canCreateThread = !whoami || roleCaps.canCreateThread;

  useEffect(() => {
    if (subthreadTarget) {
      if (!canCreateThread) {
        onSubthreadTargetClear?.();
        return;
      }
      setDialogParent(subthreadTarget);
      setNewTaskOpen(true);
    }
  }, [subthreadTarget, canCreateThread, onSubthreadTargetClear]);

  useEffect(() => {
    onTasksChange?.(tasks);
  }, [tasks, onTasksChange]);

  const selectedProjectIdRef = useRef<string | null>(selectedProjectId);
  selectedProjectIdRef.current = selectedProjectId;
  const selectedTaskIdRef = useRef<string | null>(selectedTaskId);
  selectedTaskIdRef.current = selectedTaskId;
  const onProjectEventRef = useRef(onProjectEvent);
  const onStreamOpenRef = useRef(onStreamOpen);
  onStreamOpenRef.current = onStreamOpen;
  onProjectEventRef.current = onProjectEvent;

  const projectsReqIdRef = useRef(0);
  const projectsAbortRef = useRef<AbortController | null>(null);
  const tasksReqIdRef = useRef(0);
  const tasksAbortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    return () => {
      projectsAbortRef.current?.abort();
      tasksAbortRef.current?.abort();
    };
  }, []);

  // Load projects whenever connected (intentionally decoupled from selectedProjectId)
  const loadProjects = useCallback(async () => {
    projectsAbortRef.current?.abort();
    const requestId = ++projectsReqIdRef.current;

    if (!connected) {
      setProjects([]);
      setProjectsLoading(false);
      return;
    }

    const controller = new AbortController();
    projectsAbortRef.current = controller;
    setProjectsLoading(true);
    setSidebarError(null);
    try {
      const res = await client.get("/api/v1/projects", {
        signal: controller.signal,
      });
      if (requestId !== projectsReqIdRef.current || controller.signal.aborted) {
        return;
      }
      const list = res.projects ?? [];
      setProjects(list);

      if (list.length === 0) {
        onSelectProject(null);
        return;
      }

      const currentSelected = selectedProjectIdRef.current;
      const stillValid =
        currentSelected &&
        list.some((p) => p.project_id === currentSelected);
      if (!stillValid) {
        const preferred = defaultProjectId
          ? list.find((p) => p.project_id === defaultProjectId)
          : undefined;
        onSelectProject((preferred ?? list[0])!.project_id);
      }
    } catch (err) {
      if (requestId !== projectsReqIdRef.current || controller.signal.aborted) {
        return;
      }
      setSidebarError(
        err instanceof KodemaApiError
          ? `${err.code}: ${err.message}`
          : err instanceof Error
            ? err.message
            : "Failed to load projects",
      );
    } finally {
      if (requestId === projectsReqIdRef.current) {
        setProjectsLoading(false);
      }
    }
  }, [client, connected, defaultProjectId, onSelectProject]);

  useEffect(() => {
    void loadProjects();
  }, [loadProjects]);

  // Load tasks for active project with request-ID & AbortController guard
  const loadTasks = useCallback(
    async (projectId: string): Promise<ThreadSummaryView[] | null> => {
      tasksAbortRef.current?.abort();
      const requestId = ++tasksReqIdRef.current;
      const controller = new AbortController();
      tasksAbortRef.current = controller;

      setTasksLoading(true);
      setSidebarError(null);
      try {
        const [threadsRes, inboxItems] = await Promise.all([
          client.get("/api/v1/projects/{project}/threads", {
            params: { path: { project: projectId } },
            signal: controller.signal,
          }),
          client
            .get("/api/v1/projects/{project}/inbox", {
              params: { path: { project: projectId } },
              signal: controller.signal,
            })
            .then((res): readonly InboxItem[] => res.items ?? [])
            .catch(() => undefined),
        ]);
        if (requestId !== tasksReqIdRef.current || controller.signal.aborted) {
          return null;
        }
        let list = [...(threadsRes.threads ?? [])];
        let nextCursor: string | undefined = threadsRes.next_cursor;
        if (nextCursor && window.kodemaDesktop) {
          for (let page = 0; page < 5 && nextCursor; page += 1) {
            if (requestId !== tasksReqIdRef.current || controller.signal.aborted) {
              return null;
            }
            const more: components["schemas"]["ThreadListResult"] =
              await desktopGetWithEnvelope<
                components["schemas"]["ThreadListResult"]
              >(
                `/api/v1/projects/${encodeURIComponent(projectId)}/threads`,
                { page: { cursor: nextCursor, limit: 100 } },
                "thread.list",
              );
            list = [...list, ...(more.threads ?? [])];
            nextCursor = more.next_cursor;
          }
        }
        if (requestId !== tasksReqIdRef.current || controller.signal.aborted) {
          return null;
        }
        dispatchTasks({
          type: "MERGE",
          incoming: list,
          ...(inboxItems !== undefined ? { inboxItems } : {}),
        });
        return list;
      } catch (err) {
        if (requestId !== tasksReqIdRef.current || controller.signal.aborted) {
          return null;
        }
        setSidebarError(
          err instanceof KodemaApiError
            ? `${err.code}: ${err.message}`
            : err instanceof Error
              ? err.message
              : "Failed to load threads",
        );
        return null;
      } finally {
        if (requestId === tasksReqIdRef.current) {
          setTasksLoading(false);
        }
      }
    },
    [client],
  );

  useEffect(() => {
    if (!connected || !selectedProjectId) {
      tasksAbortRef.current?.abort();
      tasksReqIdRef.current += 1;
      dispatchTasks({ type: "CLEAR" });
      return;
    }
    void loadTasks(selectedProjectId);
  }, [connected, selectedProjectId, taskRefreshNonce, loadTasks]);

  // Refresh task list when a project SSE event signals missing metadata (e.g. new task title)
  useEffect(() => {
    if (!connected || !selectedProjectId || tasksState.refreshNonce === 0) {
      return;
    }
    void loadTasks(selectedProjectId);
  }, [connected, selectedProjectId, tasksState.refreshNonce, loadTasks]);

  // Clear unread badge when selecting a task
  useEffect(() => {
    if (!selectedTaskId) return;
    dispatchTasks({ type: "CLEAR_UNREAD", threadId: selectedTaskId });
  }, [selectedTaskId]);

  // Keep selected task summary synced with parent if state updated via SSE
  useEffect(() => {
    if (!selectedTaskId) return;
    const found = tasks.find((t) => t.thread_id === selectedTaskId);
    if (found) {
      onSelectTask(found);
    }
  }, [tasks, selectedTaskId, onSelectTask]);

  // Live SSE project event stream
  useEffect(() => {
    if (!connected || !selectedProjectId) {
      setSseStatus("idle");
      setReconnectAttempt(0);
      return;
    }

    const controller = new AbortController();
    setSseStatus("connecting");
    setReconnectAttempt(0);

    const runStream = async () => {
      let sequence = 0;
      try {
        for await (const evt of streamProjectEvents(client, selectedProjectId, {
          signal: controller.signal,
          onOpen: () => {
            if (controller.signal.aborted) return;
            onStreamOpenRef.current?.();
            setSseStatus("connected");
            setReconnectAttempt(0);
          },
          onReconnect: (info) => {
            setSseStatus("reconnecting");
            setReconnectAttempt(info.attempt);
          },
        })) {
          if (controller.signal.aborted) break;
          if (
            evt.scope?.project_id &&
            evt.scope.project_id !== selectedProjectId
          )
            continue;
          if (Number.isSafeInteger(evt.sequence)) {
            if (evt.sequence <= sequence) continue;
            sequence = evt.sequence;
          }
          dispatchTasks({
            type: "STREAM_EVENT",
            event: evt,
            selectedTaskId: selectedTaskIdRef.current,
          });
          onProjectEventRef.current?.(evt);
        }
      } catch {
        if (!controller.signal.aborted) {
          setSseStatus("error");
        }
      }
    };

    void runStream();
    return () => {
      controller.abort();
    };
  }, [client, connected, selectedProjectId]);

  const counts = useMemo(() => {
    let inbox = 0;
    let active = 0;
    let settled = 0;
    for (const t of tasks) {
      if (isInboxSidebarThread(t)) {
        inbox += 1;
      }
      if (isSettledThreadState(t.state)) {
        settled += 1;
      } else {
        active += 1;
      }
    }
    return { all: tasks.length, inbox, active, settled };
  }, [tasks]);

  const visibleTasks = useMemo(
    () => filterSidebarThreads(tasks, filterTab, searchQuery),
    [tasks, filterTab, searchQuery],
  );

  const selectedProject = projects.find(
    (p) => p.project_id === selectedProjectId,
  );
  const selectedProjectDisplay = selectedProject
    ? formatProjectDisplay(selectedProject)
    : null;

  const handleTaskCreated = async (threadId: string) => {
    if (!selectedProjectId) return;
    const list = await loadTasks(selectedProjectId);
    const created = list?.find((t) => t.thread_id === threadId);
    if (created) {
      dispatchTasks({ type: "CLEAR_UNREAD", threadId });
      onSelectTask({ ...created, unreadCount: 0 });
    }
  };

  return (
    <aside className="flex w-64 shrink-0 flex-col border-r border-border bg-card xl:w-72">
      {/* Project Switcher (h-10 aligned with ThreadRoom & Inspector) */}
      <div className="flex h-10 shrink-0 items-center gap-1.5 border-b border-border px-2.5">
        <div className="min-w-0 flex-1">
          <Select
            value={selectedProjectId ?? ""}
            disabled={!connected || projects.length === 0}
            onValueChange={(val) => {
              if (val && val !== selectedProjectId) {
                onSelectTask(null);
                onSelectProject(val);
              }
            }}
          >
            <SelectTrigger
              aria-label="Select project"
              title={selectedProjectDisplay?.title}
              className="h-7 border-transparent px-1.5 font-medium hover:border-border"
            >
              <SelectValue>
                {selectedProjectDisplay ? (
                  <span className="inline-flex max-w-full min-w-0 items-baseline gap-1 overflow-hidden">
                    <span className="truncate">
                      {selectedProjectDisplay.primary}
                    </span>
                    {selectedProjectDisplay.slug && (
                      <span className="max-w-[55%] shrink-0 truncate font-mono text-[10px] font-normal text-muted-foreground">
                        · {selectedProjectDisplay.slug}
                      </span>
                    )}
                  </span>
                ) : connected ? (
                  projectsLoading ? (
                    "Loading projects…"
                  ) : (
                    "No projects"
                  )
                ) : (
                  "Not connected"
                )}
              </SelectValue>
            </SelectTrigger>
            <SelectContent>
              {projects.map((p) => (
                <SelectItem key={p.project_id} value={p.project_id}>
                  <span className="font-medium">{p.name || p.project_id}</span>
                  {p.name && p.name !== p.project_id && (
                    <span className="ml-1.5 font-mono text-[10px] text-muted-foreground">
                      {p.project_id}
                    </span>
                  )}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        <span
          title={
            sseStatus === "connected"
              ? "Live event stream connected"
              : sseStatus === "reconnecting" || sseStatus === "connecting"
                ? reconnectAttempt > 0
                  ? `Reconnecting #${reconnectAttempt}`
                  : "Connecting…"
                : "Offline"
          }
          className={cn(
            "size-1.5 shrink-0 rounded-full",
            sseStatus === "connected"
              ? "bg-emerald-400"
              : sseStatus === "reconnecting" || sseStatus === "connecting"
                ? "bg-amber-400 animate-pulse"
                : "bg-muted-foreground/40",
          )}
        />

        <Button
          type="button"
          size="icon"
          variant="ghost"
          className="size-6 text-muted-foreground"
          aria-label="Refresh projects and threads"
          disabled={!connected || projectsLoading || tasksLoading}
          onClick={() => {
            void loadProjects();
            if (selectedProjectId) {
              void loadTasks(selectedProjectId);
            }
          }}
        >
          <RefreshCw
            className={cn(
              "size-3",
              (projectsLoading || tasksLoading) && "animate-spin",
            )}
          />
        </Button>

        <Button
          type="button"
          size="icon"
          variant="ghost"
          className="size-6 text-muted-foreground"
          aria-label="New thread"
          title={
            !canCreateThread ? "Requires engineer or admin role" : "New thread"
          }
          disabled={!connected || !selectedProjectId || !canCreateThread}
          onClick={() => {
            setDialogParent(null);
            onSubthreadTargetClear?.();
            setNewTaskOpen(true);
          }}
        >
          <Plus className="size-3.5" />
        </Button>
      </div>

      {/* Search + Flat Underline Filter Tabs */}
      <div className="border-b border-border">
        <div className="relative border-b border-border/60">
          <Search className="pointer-events-none absolute top-1/2 left-3 size-3 -translate-y-1/2 text-muted-foreground" />
          <Input
            aria-label="Filter threads"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            placeholder="Filter threads…"
            className="h-8 rounded-none border-0 pl-8 text-xs focus-visible:border-0"
            disabled={!selectedProjectId}
          />
        </div>

        <div className="grid grid-cols-4 text-[11px]">
          {(
            [
              ["all", "All", counts.all],
              ["inbox", "Inbox", counts.inbox],
              ["active", "Active", counts.active],
              ["settled", "Settled", counts.settled],
            ] as const
          ).map(([tabKey, label, count]) => (
            <button
              key={tabKey}
              type="button"
              onClick={() => setFilterTab(tabKey)}
              className={cn(
                "flex items-center justify-center gap-1 border-b-2 py-2 font-medium transition-colors cursor-pointer",
                filterTab === tabKey
                  ? "border-foreground text-foreground"
                  : "border-transparent text-muted-foreground hover:text-foreground",
              )}
            >
              <span>{label}</span>
              <span
                className={cn(
                  "font-mono text-[10px]",
                  tabKey === "inbox" && count > 0
                    ? "text-amber-400"
                    : "opacity-60",
                )}
              >
                {count}
              </span>
            </button>
          ))}
        </div>
      </div>

      {/* Task List */}
      <ScrollArea className="flex-1">
        <div>
          {sidebarError && (
            <div className="border-b border-destructive/40 bg-destructive/10 px-3 py-2 font-mono text-[11px] text-rose-300">
              {sidebarError}
            </div>
          )}

          {!connected ? (
            <div className="px-4 py-8 text-center text-xs text-muted-foreground">
              Connect to a Kodema server to browse projects and threads.
            </div>
          ) : !selectedProjectId ? (
            <div className="px-4 py-8 text-center text-xs text-muted-foreground">
              Select a project to view threads.
            </div>
          ) : visibleTasks.length === 0 ? (
            <div className="px-4 py-10 text-center text-xs text-muted-foreground">
              {tasksLoading
                ? "Loading threads…"
                : tasks.length === 0
                  ? "No threads yet."
                  : "No matching threads."}
            </div>
          ) : (
            groupSidebarThreadsHierarchy(visibleTasks).map(({ item: task, depth }) => {
              const isSelected = task.thread_id === selectedTaskId;
              const settled = isSettledThreadState(task.state);
              const {
                showRunningPulse,
                isWaitingQuestion,
                isWaitingApproval,
              } = getSidebarThreadIndicators(task);
              const inboxPill = getSidebarInboxPill(task);
              const isWaiting = isWaitingApproval || isWaitingQuestion;
              const isFailedRetry = Boolean(task.hasFailedRetryInbox);
              return (
                <button
                  key={task.thread_id}
                  type="button"
                  title={task.thread_id}
                  onClick={() => {
                    dispatchTasks({ type: "CLEAR_UNREAD", threadId: task.thread_id });
                    onSelectTask(task);
                  }}
                  className={cn(
                    "group flex w-full items-center justify-between gap-2 border-b border-border/40 border-l-2 py-2.5 pr-3 text-left transition-colors cursor-pointer",
                    depth === 1 ? "pl-6" : "pl-3",
                    isSelected
                      ? "border-l-foreground bg-accent text-foreground"
                      : "border-l-transparent text-foreground/85 hover:bg-accent/50",
                  )}
                >
                  <div className="flex min-w-0 items-center gap-2">
                    <span
                      title={
                        isWaitingApproval
                          ? task.hasStaleRequest
                            ? "Waiting for approval gate (stale)"
                            : "Waiting for approval gate"
                          : isWaitingQuestion
                            ? "Waiting for reply"
                            : isFailedRetry
                              ? "Failed run — retry available"
                              : showRunningPulse
                                ? `Active execution: ${task.current_execution}`
                                : task.state
                      }
                      className={cn(
                        "size-1.5 shrink-0 rounded-full",
                        isWaiting
                          ? "bg-amber-400"
                          : isFailedRetry
                            ? "bg-rose-400"
                            : showRunningPulse
                              ? "bg-emerald-400 animate-pulse"
                              : settled
                                ? "bg-muted-foreground/30"
                                : "bg-muted-foreground/60",
                      )}
                    />
                    <span
                      className={cn(
                        "truncate text-xs",
                        task.unreadCount > 0 && !isSelected
                          ? "font-semibold text-foreground"
                          : settled && !isFailedRetry
                            ? "text-muted-foreground"
                            : "font-normal",
                      )}
                    >
                      {task.title}
                    </span>
                  </div>

                  <div className="flex shrink-0 items-center gap-1.5">
                    {task.unreadCount > 0 && !isSelected && (
                      <span className="inline-flex min-w-4 items-center justify-center rounded-[2px] bg-primary px-1 py-0.5 font-mono text-[10px] font-semibold leading-none text-primary-foreground">
                        {task.unreadCount > 99 ? "99+" : task.unreadCount}
                      </span>
                    )}
                    {inboxPill?.stale && (
                      <span
                        title="Pending approval target has moved (stale)"
                        className="rounded-[2px] border border-rose-500/40 bg-rose-500/15 px-1 py-0.5 font-mono text-[9px] leading-none text-rose-300"
                      >
                        stale
                      </span>
                    )}
                    {inboxPill && (
                      <span
                        title={
                          inboxPill.label === "approve"
                            ? "Pending pipeline approval gate"
                            : inboxPill.label === "reply"
                              ? "Waiting for reply"
                              : "Failed run — retry available"
                        }
                        className={cn(
                          "font-mono text-[10px]",
                          inboxPill.label === "retry"
                            ? "text-rose-400"
                            : "text-amber-400",
                        )}
                      >
                        {inboxPill.label}
                      </span>
                    )}
                  </div>
                </button>
              );
            })
          )}
        </div>
      </ScrollArea>

      <NewThreadDialog
        key={`${selectedProjectId}:${dialogParent?.parentId ?? ""}`}
        canBuild={roleCaps.canBuild}
        open={newTaskOpen}
        onOpenChange={(open) => {
          setNewTaskOpen(open);
          if (!open) {
            setDialogParent(null);
            onSubthreadTargetClear?.();
          }
        }}
        client={client}
        projectId={selectedProjectId}
        parentId={dialogParent?.parentId ?? null}
        parentTitle={dialogParent?.parentTitle ?? null}
        canCreateThread={canCreateThread}
        pipelines={pipelines}
        onCreated={(threadId) => void handleTaskCreated(threadId)}
      />
    </aside>
  );
}
