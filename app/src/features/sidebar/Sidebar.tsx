import {
  KodemaApiError,
  streamProjectEvents,
  type KodemaClient,
  type StreamEvent,
} from "@kodema/sdk";
import {
  AlertCircle,
  CornerDownRight,
  FolderKanban,
  Hash,
  Plus,
  Radio,
  RefreshCw,
  Search,
  WifiOff,
} from "lucide-react";
import {
  useCallback,
  useEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
} from "react";
import { Badge } from "@/components/ui/badge";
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
import { Separator } from "@/components/ui/separator";
import { cn } from "@/lib/utils";
import { NewThreadDialog } from "./NewThreadDialog";
import {
  INITIAL_SIDEBAR_TASKS_STATE,
  filterSidebarThreads,
  getSidebarThreadIndicators,
  groupSidebarThreadsHierarchy,
  isSettledThreadState,
  sidebarThreadsReducer,
  taskStateBadgeVariant,
  type InboxItem,
  type ProjectSseStatus,
  type ProjectView,
  type SidebarThreadItem,
  type TaskFilterTab,
  type ThreadSummaryView,
} from "./sidebarState";

export interface SidebarProps {
  client: KodemaClient;
  connected: boolean;
  defaultProjectId?: string;
  selectedProjectId: string | null;
  selectedTaskId: string | null;
  onSelectProject: (projectId: string | null) => void;
  onSelectTask: (task: SidebarThreadItem | null) => void;
  taskRefreshNonce: number;
  onProjectEvent?: (event: StreamEvent) => void;
}

export function Sidebar({
  client,
  connected,
  defaultProjectId,
  selectedProjectId,
  selectedTaskId,
  onSelectProject,
  onSelectTask,
  taskRefreshNonce,
  onProjectEvent,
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

  const selectedProjectIdRef = useRef<string | null>(selectedProjectId);
  selectedProjectIdRef.current = selectedProjectId;
  const selectedTaskIdRef = useRef<string | null>(selectedTaskId);
  selectedTaskIdRef.current = selectedTaskId;
  const onProjectEventRef = useRef(onProjectEvent);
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
        const list = threadsRes.threads ?? [];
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
      try {
        for await (const evt of streamProjectEvents(client, selectedProjectId, {
          signal: controller.signal,
          onOpen: () => {
            setSseStatus("connected");
            setReconnectAttempt(0);
          },
          onReconnect: (info) => {
            setSseStatus("reconnecting");
            setReconnectAttempt(info.attempt);
          },
        })) {
          if (controller.signal.aborted) break;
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
    let active = 0;
    let settled = 0;
    for (const t of tasks) {
      if (isSettledThreadState(t.state)) {
        settled += 1;
      } else {
        active += 1;
      }
    }
    return { all: tasks.length, active, settled };
  }, [tasks]);

  const visibleTasks = useMemo(
    () => filterSidebarThreads(tasks, filterTab, searchQuery),
    [tasks, filterTab, searchQuery],
  );

  const selectedProject = projects.find(
    (p) => p.project_id === selectedProjectId,
  );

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
    <aside className="flex w-72 shrink-0 flex-col border-r border-border bg-card/40">
      {/* Project Switcher */}
      <div className="space-y-2 p-3">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-1.5 text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
            <FolderKanban className="size-3.5" />
            Project
          </div>
          <div className="flex items-center gap-1">
            {sseStatus === "connected" ? (
              <span
                title="Live project event stream connected"
                className="inline-flex items-center gap-1 rounded-full bg-emerald-500/15 px-2 py-0.5 text-[10px] font-medium text-emerald-300"
              >
                <Radio className="size-2.5 animate-pulse" />
                Live
              </span>
            ) : sseStatus === "reconnecting" || sseStatus === "connecting" ? (
              <span
                title="Reconnecting to project event stream"
                className="inline-flex items-center gap-1 rounded-full bg-amber-500/15 px-2 py-0.5 text-[10px] font-medium text-amber-300"
              >
                <RefreshCw className="size-2.5 animate-spin" />
                {reconnectAttempt > 0 ? `Retry #${reconnectAttempt}` : "Syncing"}
              </span>
            ) : connected ? (
              <span className="inline-flex items-center gap-1 rounded-full bg-muted px-2 py-0.5 text-[10px] text-muted-foreground">
                <WifiOff className="size-2.5" />
                Offline
              </span>
            ) : null}

            <Button
              type="button"
              size="icon"
              variant="ghost"
              className="size-6"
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
          </div>
        </div>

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
          <SelectTrigger aria-label="Select project">
            <SelectValue>
              {selectedProject
                ? selectedProject.name || selectedProject.project_id
                : connected
                  ? projectsLoading
                    ? "Loading projects…"
                    : "No projects found"
                  : "Not connected"}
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

      <Separator />

      {/* Threads Header, Search, Filter Tabs */}
      <div className="space-y-2 p-3">
        <div className="flex items-center justify-between">
          <span className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
            Threads
          </span>
          <Button
            type="button"
            size="sm"
            variant="secondary"
            className="h-6 px-2 text-[11px]"
            disabled={!connected || !selectedProjectId}
            onClick={() => setNewTaskOpen(true)}
          >
            <Plus className="size-3" />
            New Thread
          </Button>
        </div>

        <div className="relative">
          <Search className="pointer-events-none absolute top-1/2 left-2.5 size-3.5 -translate-y-1/2 text-muted-foreground" />
          <Input
            aria-label="Filter threads"
            value={searchQuery}
            onChange={(e) => setSearchQuery(e.target.value)}
            placeholder="Search threads…"
            className="h-7 pl-8 text-xs"
            disabled={!selectedProjectId}
          />
        </div>

        <div className="grid grid-cols-3 gap-1 rounded-md bg-muted/50 p-0.5 text-[11px]">
          {(
            [
              ["all", "All", counts.all],
              ["active", "Active", counts.active],
              ["settled", "Settled", counts.settled],
            ] as const
          ).map(([tabKey, label, count]) => (
            <button
              key={tabKey}
              type="button"
              onClick={() => setFilterTab(tabKey)}
              className={cn(
                "flex items-center justify-center gap-1 rounded px-1.5 py-1 font-medium transition-colors cursor-pointer",
                filterTab === tabKey
                  ? "bg-background text-foreground shadow-xs"
                  : "text-muted-foreground hover:text-foreground",
              )}
            >
              <span>{label}</span>
              <span className="font-mono text-[10px] opacity-70">{count}</span>
            </button>
          ))}
        </div>
      </div>

      <Separator />

      {/* Task List */}
      <ScrollArea className="flex-1">
        <div className="space-y-1 p-2">
          {sidebarError && (
            <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2 font-mono text-[11px] text-destructive-foreground">
              {sidebarError}
            </div>
          )}

          {!connected ? (
            <div className="px-2 py-6 text-center text-xs text-muted-foreground">
              Connect to a Kodema server to browse projects and live thread rooms.
            </div>
          ) : !selectedProjectId ? (
            <div className="px-2 py-6 text-center text-xs text-muted-foreground">
              Select or create a project to view threads.
            </div>
          ) : visibleTasks.length === 0 ? (
            <div className="px-2 py-8 text-center text-xs text-muted-foreground">
              {tasksLoading
                ? "Loading threads…"
                : tasks.length === 0
                  ? "No threads in this project yet."
                  : "No threads match your filter."}
            </div>
          ) : (
            groupSidebarThreadsHierarchy(visibleTasks).map(({ item: task, depth }) => {
              const isSelected = task.thread_id === selectedTaskId;
              const {
                showRunningPulse,
                isWaitingQuestion,
                isWaitingApproval,
              } = getSidebarThreadIndicators(task);
              return (
                <button
                  key={task.thread_id}
                  type="button"
                  onClick={() => {
                    dispatchTasks({ type: "CLEAR_UNREAD", threadId: task.thread_id });
                    onSelectTask(task);
                  }}
                  className={cn(
                    "group flex w-full flex-col gap-1 rounded-lg border py-2 pr-2.5 text-left transition-colors cursor-pointer",
                    depth === 1 ? "pl-6" : "pl-2.5",
                    isSelected
                      ? "border-primary/40 bg-accent text-accent-foreground"
                      : "border-transparent hover:bg-accent/50",
                  )}
                >
                  <div className="flex items-start justify-between gap-2">
                    <div className="flex min-w-0 items-center gap-1.5">
                      {depth === 1 ? (
                        <CornerDownRight className="size-3 shrink-0 text-muted-foreground/70" />
                      ) : (
                        <Hash className="size-3.5 shrink-0 text-muted-foreground" />
                      )}
                      {showRunningPulse && (
                        <span
                          title={`Active execution: ${task.current_execution}`}
                          className="size-1.5 shrink-0 rounded-full bg-emerald-400 animate-pulse"
                        />
                      )}
                      {isWaitingApproval ? (
                        <span
                          title="Waiting for approval gate"
                          className="inline-flex shrink-0 items-center"
                        >
                          <AlertCircle
                            className="size-3 shrink-0 text-amber-400"
                            aria-label="Waiting for approval"
                          />
                        </span>
                      ) : isWaitingQuestion ? (
                        <span
                          title="Waiting for reply"
                          className="inline-flex shrink-0 items-center"
                        >
                          <AlertCircle
                            className="size-3 shrink-0 text-amber-400"
                            aria-label="Waiting for input"
                          />
                        </span>
                      ) : null}
                      <span
                        className={cn(
                          "truncate text-xs",
                          task.unreadCount > 0 && !isSelected
                            ? "font-semibold text-foreground"
                            : "font-medium",
                        )}
                      >
                        {task.title}
                      </span>
                    </div>
                    {task.unreadCount > 0 && !isSelected && (
                      <span className="inline-flex min-w-4 shrink-0 items-center justify-center rounded-full bg-primary px-1.5 py-0.5 text-[10px] font-semibold text-primary-foreground">
                        {task.unreadCount > 99 ? "99+" : task.unreadCount}
                      </span>
                    )}
                  </div>

                  <div className="flex items-center justify-between gap-2 pl-5">
                    <span className="truncate font-mono text-[10px] text-muted-foreground">
                      {task.thread_id}
                    </span>
                    <div className="flex shrink-0 items-center gap-1">
                      {isWaitingApproval && (
                        <Badge
                          variant="warning"
                          className="px-1.5 py-0 text-[10px]"
                          title="Pending pipeline approval gate"
                        >
                          approval
                        </Badge>
                      )}
                      <Badge
                        variant={taskStateBadgeVariant(task.state)}
                        className="px-1.5 py-0 text-[10px]"
                      >
                        {task.state}
                      </Badge>
                    </div>
                  </div>
                </button>
              );
            })
          )}
        </div>
      </ScrollArea>

      <NewThreadDialog
        open={newTaskOpen}
        onOpenChange={setNewTaskOpen}
        client={client}
        projectId={selectedProjectId}
        onCreated={(threadId) => void handleTaskCreated(threadId)}
      />
    </aside>
  );
}
