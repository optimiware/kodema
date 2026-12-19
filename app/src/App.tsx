import type { ThreadFrame, components } from "@kodema/sdk";
import { PanelRight, Settings2, Terminal } from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { ConnectionSettingsDialog } from "@/features/auth/ConnectionSettingsDialog";
import {
  useAuthSession,
  type AuthSessionState,
} from "@/features/auth/useAuthSession";
import {
  InspectorDrawer,
  type InspectorTab,
} from "@/features/inspector/InspectorDrawer";
import {
  Sidebar,
  type SubthreadParentTarget,
} from "@/features/sidebar/Sidebar";
import type { SidebarThreadItem } from "@/features/sidebar/sidebarState";
import { ThreadRoom } from "@/features/thread/ThreadRoom";
import { CodingConfigEpoch } from "@/features/composer/BuildPanel";
import { useActiveThread } from "@/features/thread/useActiveThread";
import { formatAuthorDisplay } from "@/lib/authorDisplay";

type PipelineSummaryView = components["schemas"]["PipelineSummaryView"];

const NARROW_DESKTOP_QUERY = "(max-width: 1179px)";

function readIsNarrowDesktop(): boolean {
  if (
    typeof window === "undefined" ||
    typeof window.matchMedia !== "function"
  ) {
    return false;
  }
  return window.matchMedia(NARROW_DESKTOP_QUERY).matches;
}

export function App() {
  const auth = useAuthSession();
  const [settingsOpen, setSettingsOpen] = useState(false);
  const handleOpenSettings = useCallback(() => setSettingsOpen(true), []);
  const { whoami } = auth;
  // Unmount the previous session's streams, selections and in-flight UI
  // callbacks together. The settings dialog survives signing in and out.
  const workspaceKey = JSON.stringify([
    auth.config.baseUrl,
    whoami?.tenant_id,
    whoami?.project_id,
    whoami?.kind,
    whoami?.principal_id,
  ]);
  return (
    <>
      <Workspace
        key={workspaceKey}
        auth={auth}
        onOpenSettings={handleOpenSettings}
      />
      <ConnectionSettingsDialog
        open={settingsOpen}
        onOpenChange={setSettingsOpen}
        auth={auth}
      />
    </>
  );
}

function Workspace({
  auth,
  onOpenSettings,
}: {
  auth: AuthSessionState;
  onOpenSettings: () => void;
}) {
  const [isNarrowViewport, setIsNarrowViewport] =
    useState<boolean>(readIsNarrowDesktop);
  const [showInspector, setShowInspector] = useState<boolean>(
    () => !readIsNarrowDesktop(),
  );
  const prevNarrowRef = useRef<boolean>(isNarrowViewport);
  const showInspectorRef = useRef<boolean>(showInspector);
  showInspectorRef.current = showInspector;
  const autoCollapsedForNarrowRef = useRef<boolean>(false);

  const [selectedProjectId, setSelectedProjectId] = useState<string | null>(
    null,
  );
  const [projectPipelines, setProjectPipelines] = useState<
    PipelineSummaryView[]
  >([]);
  const [selectedTask, setSelectedTask] = useState<SidebarThreadItem | null>(
    null,
  );
  const [threadFrames, setThreadFrames] = useState<readonly ThreadFrame[]>([]);
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("overview");
  const [selectedKvUri, setSelectedKvUri] = useState<string | null>(null);
  const [taskRefreshNonce, setTaskRefreshNonce] = useState(0);
  const [configEpoch, setConfigEpoch] = useState(0);
  const [inspect, setInspect] = useState<{ id: string }>();
  const [subthreadTarget, setSubthreadTarget] =
    useState<SubthreadParentTarget | null>(null);

  const selectedTaskIdRef = useRef<string | null>(null);
  const sidebarTasksRef = useRef<readonly SidebarThreadItem[]>([]);

  const isConnected = auth.status === "connected" && auth.whoami !== null;

  // Track narrow desktop viewport (< 1180px) and auto-collapse docked Inspector
  // when transitioning from wide (>= 1180px) to narrow (< 1180px).
  useEffect(() => {
    if (
      typeof window === "undefined" ||
      typeof window.matchMedia !== "function"
    ) {
      return;
    }
    const mediaQuery = window.matchMedia(NARROW_DESKTOP_QUERY);
    const applyMatch = (matches: boolean) => {
      if (!prevNarrowRef.current && matches) {
        if (showInspectorRef.current) {
          autoCollapsedForNarrowRef.current = true;
          setShowInspector(false);
        }
      } else if (prevNarrowRef.current && !matches) {
        if (autoCollapsedForNarrowRef.current) {
          autoCollapsedForNarrowRef.current = false;
          setShowInspector(true);
        }
      }
      prevNarrowRef.current = matches;
      setIsNarrowViewport(matches);
    };
    applyMatch(mediaQuery.matches);
    const handleChange = (event: MediaQueryListEvent) => {
      applyMatch(event.matches);
    };
    mediaQuery.addEventListener("change", handleChange);
    return () => {
      mediaQuery.removeEventListener("change", handleChange);
    };
  }, []);

  // Load project pipelines once at App level and share across ThreadRoom, Sidebar, and Inspector.
  useEffect(() => {
    if (!isConnected || !selectedProjectId) {
      setProjectPipelines([]);
      return;
    }
    const controller = new AbortController();
    let active = true;
    const loadPipelines = async () => {
      try {
        const res = await auth.client.get(
          "/api/v1/projects/{project}/pipelines",
          {
            params: { path: { project: selectedProjectId } },
            signal: controller.signal,
          },
        );
        if (!active || controller.signal.aborted) return;
        setProjectPipelines(res.pipelines ?? []);
      } catch {
        if (active && !controller.signal.aborted) {
          setProjectPipelines([]);
        }
      }
    };
    void loadPipelines();
    return () => {
      active = false;
      controller.abort();
    };
  }, [auth.client, isConnected, selectedProjectId, configEpoch]);

  const pipelineNameById = useMemo(
    () => new Map(projectPipelines.map((p) => [p.pipeline_id, p.name])),
    [projectPipelines],
  );

  const activeThread = useActiveThread({
    client: auth.client,
    connected: isConnected,
    projectId: selectedProjectId,
    threadId: selectedTask?.thread_id ?? null,
    refreshNonce: taskRefreshNonce,
  });

  const navigation = useRef(0);
  const handleSelectProject = useCallback((projectId: string | null) => {
    navigation.current++;
    selectedTaskIdRef.current = null;
    sidebarTasksRef.current = [];
    setSelectedProjectId(projectId);
    setProjectPipelines([]);
    setSelectedTask(null);
    setInspect(undefined);
    setThreadFrames([]);
    setSelectedKvUri(null);
    setSubthreadTarget(null);
  }, []);

  const handleSelectTask = useCallback((task: SidebarThreadItem | null) => {
    const nextTaskId = task?.thread_id ?? null;
    if (selectedTaskIdRef.current !== nextTaskId) {
      navigation.current++;
      selectedTaskIdRef.current = nextTaskId;
      setInspect(undefined);
      setSelectedKvUri(null);
    }
    setSelectedTask(task);
  }, []);

  const handleSidebarTasksChange = useCallback(
    (tasks: readonly SidebarThreadItem[]) => {
      sidebarTasksRef.current = tasks;
    },
    [],
  );

  const handleNavigateToThread = useCallback(
    (targetThreadId: string) => {
      const request = ++navigation.current;
      const existing = sidebarTasksRef.current.find(
        (t) => t.thread_id === targetThreadId,
      );
      if (existing) {
        handleSelectTask(existing);
        return;
      }
      void auth.client
        .get("/api/v1/threads/{thread}", {
          params: { path: { thread: targetThreadId } },
        })
        .then((detail) => {
          if (navigation.current !== request) return;
          handleSelectTask({
            thread_id: detail.thread_id,
            title: detail.title,
            state: detail.state,
            content_version: detail.content_version,
            lifecycle_version: detail.lifecycle_version,
            ...(detail.parent_id ? { parent_id: detail.parent_id } : {}),
            ...(detail.selected_pipeline
              ? { selected_pipeline: detail.selected_pipeline }
              : {}),
            ...(detail.current_execution
              ? { current_execution: detail.current_execution }
              : {}),
            unreadCount: 0,
          });
        })
        .catch(() => {
          // Ignore navigation errors if parent thread is inaccessible
        });
    },
    [auth.client, handleSelectTask],
  );

  const handleCreateSubthread = useCallback(
    (parentId: string, parentTitle: string) => {
      setSubthreadTarget({ parentId, parentTitle });
    },
    [],
  );

  const handleClearSubthreadTarget = useCallback(() => {
    setSubthreadTarget(null);
  }, []);

  const handleOpenPipelineRun = useCallback(() => {
    setShowInspector(true);
    setInspectorTab("overview");
  }, []);

  const handleSelectKvRef = useCallback((kvUri: string) => {
    setShowInspector(true);
    setInspectorTab("artifacts");
    setSelectedKvUri(kvUri);
  }, []);

  const handleInspectorSelectKvUri = useCallback(
    (kvUri: string | null) => {
      if (kvUri) {
        handleSelectKvRef(kvUri);
      } else {
        setSelectedKvUri(null);
      }
    },
    [handleSelectKvRef],
  );

  const handleTaskMutated = useCallback(() => {
    setTaskRefreshNonce((n) => n + 1);
  }, []);

  const handleCloseInspector = useCallback(() => {
    setShowInspector(false);
  }, []);

  const isMacDesktop =
    auth.isElectron &&
    typeof navigator !== "undefined" &&
    /Mac/i.test(navigator.platform || navigator.userAgent);
  const hostLabel = auth.config.baseUrl.replace(/^https?:\/\//, "");
  const inspector = showInspector && (
    <InspectorDrawer
      key={`inspector:${selectedProjectId}:${selectedTask?.thread_id}`}
      inspect={inspect}
      client={auth.client}
      projectId={selectedProjectId}
      threadId={selectedTask?.thread_id ?? null}
      activeThread={activeThread}
      currentPrincipalId={auth.whoami?.principal_id ?? null}
      whoami={auth.whoami}
      pipelines={projectPipelines}
      isOverlay={isNarrowViewport}
      onClose={handleCloseInspector}
      frames={threadFrames}
      activeTab={inspectorTab}
      onTabChange={setInspectorTab}
      selectedKvUri={selectedKvUri}
      onSelectKvUri={handleInspectorSelectKvUri}
      onTaskMutated={handleTaskMutated}
    />
  );

  return (
    <div className="flex h-full w-full flex-col bg-background text-foreground">
      {/* Top Bar */}
      <header
        className={`flex h-10 shrink-0 items-center justify-between gap-3 border-b border-border bg-card pr-3 ${
          isMacDesktop ? "titlebar-drag select-none pl-[80px]" : "pl-3"
        }`}
      >
        <div className="flex min-w-0 items-center gap-2">
          <Terminal className="size-3.5 shrink-0 text-muted-foreground" />
          <span className="truncate text-xs font-semibold tracking-tight text-foreground">
            Kodema
          </span>
        </div>

        <div className="titlebar-no-drag flex min-w-0 shrink-0 items-center gap-1.5">
          <button
            type="button"
            onClick={onOpenSettings}
            title={
              isConnected && auth.whoami
                ? `${auth.whoami.principal_id} — ${auth.config.baseUrl}`
                : auth.config.baseUrl
            }
            className="inline-flex h-7 max-w-full min-w-0 items-center gap-2 rounded-[3px] border border-transparent px-2 text-[11px] text-muted-foreground transition-colors hover:border-border hover:bg-accent hover:text-foreground cursor-pointer"
          >
            <span
              className={`size-1.5 shrink-0 rounded-full ${
                isConnected
                  ? "bg-emerald-400"
                  : auth.status === "connecting"
                    ? "bg-amber-400 animate-pulse"
                    : auth.status === "error"
                      ? "bg-rose-400"
                      : "bg-muted-foreground/50"
              }`}
            />
            {isConnected && auth.whoami ? (
              <>
                <span className="max-w-36 truncate font-medium text-foreground">
                  {formatAuthorDisplay(auth.whoami.principal_id).label}
                </span>
                <span className="hidden max-w-44 truncate font-mono text-[10px] text-muted-foreground/80 md:inline">
                  {hostLabel}
                </span>
              </>
            ) : auth.status === "connecting" ? (
              <span className="shrink-0">Connecting…</span>
            ) : auth.status === "error" ? (
              <span className="shrink-0 text-rose-400">Disconnected</span>
            ) : (
              <span className="shrink-0">Sign in</span>
            )}
            <Settings2 className="size-3 shrink-0 opacity-60" />
          </button>

          <Button
            type="button"
            size="icon"
            variant={showInspector ? "secondary" : "ghost"}
            className="shrink-0"
            aria-label="Toggle inspector"
            aria-pressed={showInspector}
            title={showInspector ? "Hide inspector" : "Show inspector"}
            onClick={() => {
              autoCollapsedForNarrowRef.current = false;
              setShowInspector((prev) => !prev);
            }}
          >
            <PanelRight className="size-4" />
          </Button>
        </div>
      </header>

      {/* Disconnected Banner (non-blocking quick access) */}
      {!isConnected && auth.errorText && (
        <div className="flex items-center justify-between gap-2 border-b border-destructive/30 bg-destructive/10 px-4 py-1.5 text-xs text-destructive-foreground">
          <span className="truncate font-mono">{auth.errorText}</span>
          <Button
            type="button"
            size="sm"
            variant="outline"
            className="h-6 shrink-0 px-2 text-[11px]"
            onClick={onOpenSettings}
          >
            Configure
          </Button>
        </div>
      )}

      {/* Main 3-Pane Workspace */}
      <CodingConfigEpoch.Provider value={configEpoch}>
        <div className="relative flex min-h-0 flex-1 overflow-hidden">
          <Sidebar
            client={auth.client}
            connected={isConnected}
            whoami={auth.whoami}
            pipelines={projectPipelines}
            defaultProjectId={auth.config.defaultProjectId}
            selectedProjectId={selectedProjectId}
            selectedTaskId={selectedTask?.thread_id ?? null}
            onSelectProject={handleSelectProject}
            onSelectTask={handleSelectTask}
            taskRefreshNonce={taskRefreshNonce}
            onStreamOpen={() => {
              setConfigEpoch((n) => n + 1);
              handleTaskMutated();
            }}
            onProjectEvent={(event) => {
              if (/^(project\.coding_defaults|pipeline)\./.test(event.type))
                setConfigEpoch((n) => n + 1);
              activeThread.invalidate(event);
            }}
            onTasksChange={handleSidebarTasksChange}
            subthreadTarget={subthreadTarget}
            onSubthreadTargetClear={handleClearSubthreadTarget}
          />

          <ThreadRoom
            key={`${selectedProjectId}:${selectedTask?.thread_id}`}
            onInspect={(id) => {
              setInspect({ id });
              setShowInspector(true);
              setInspectorTab("executions");
            }}
            client={auth.client}
            projectId={selectedProjectId}
            task={selectedTask}
            activeThread={activeThread}
            currentPrincipalId={auth.whoami?.principal_id ?? "you"}
            whoami={auth.whoami}
            connected={isConnected}
            pipelineNameById={pipelineNameById}
            onOpenSettings={onOpenSettings}
            onSelectKvRef={handleSelectKvRef}
            onFramesChange={setThreadFrames}
            onTaskMutated={handleTaskMutated}
            onNavigateToThread={handleNavigateToThread}
            onCreateSubthread={handleCreateSubthread}
            onOpenPipelineRun={handleOpenPipelineRun}
          />

          {showInspector &&
            (isNarrowViewport ? (
              <div
                className="absolute inset-0 z-30 flex justify-end"
                role="presentation"
              >
                <div
                  className="absolute inset-0 bg-black/45 backdrop-blur-[1px]"
                  aria-hidden="true"
                  onClick={handleCloseInspector}
                />
                <div className="relative z-10 flex h-full max-w-[90vw] shadow-2xl">
                  {inspector}
                </div>
              </div>
            ) : (
              inspector
            ))}
        </div>
      </CodingConfigEpoch.Provider>
    </div>
  );
}
