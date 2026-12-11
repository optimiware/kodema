import type { StreamEvent, ThreadFrame } from "@kodema/sdk";
import {
  PanelRight,
  Settings2,
  Terminal,
} from "lucide-react";
import { useCallback, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { ConnectionSettingsDialog } from "@/features/auth/ConnectionSettingsDialog";
import { useAuthSession } from "@/features/auth/useAuthSession";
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
import { useActiveThread } from "@/features/thread/useActiveThread";
import { formatAuthorDisplay } from "@/lib/authorDisplay";

export function App() {
  const auth = useAuthSession();
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [showInspector, setShowInspector] = useState(true);

  const [selectedProjectId, setSelectedProjectId] = useState<string | null>(
    null,
  );
  const [selectedTask, setSelectedTask] = useState<SidebarThreadItem | null>(
    null,
  );
  const [threadFrames, setThreadFrames] = useState<readonly ThreadFrame[]>([]);
  const [inspectorTab, setInspectorTab] = useState<InspectorTab>("overview");
  const [selectedKvUri, setSelectedKvUri] = useState<string | null>(null);
  const [taskRefreshNonce, setTaskRefreshNonce] = useState(0);
  const [lastProjectEvent, setLastProjectEvent] = useState<StreamEvent | null>(
    null,
  );
  const [subthreadTarget, setSubthreadTarget] =
    useState<SubthreadParentTarget | null>(null);

  const selectedTaskIdRef = useRef<string | null>(null);
  const sidebarTasksRef = useRef<readonly SidebarThreadItem[]>([]);

  const isConnected = auth.status === "connected" && auth.whoami !== null;

  const activeThread = useActiveThread({
    client: auth.client,
    connected: isConnected,
    projectId: selectedProjectId,
    threadId: selectedTask?.thread_id ?? null,
    refreshNonce: taskRefreshNonce,
    lastProjectEvent,
  });

  const handleSelectProject = useCallback((projectId: string | null) => {
    selectedTaskIdRef.current = null;
    sidebarTasksRef.current = [];
    setSelectedProjectId(projectId);
    setSelectedTask(null);
    setThreadFrames([]);
    setSelectedKvUri(null);
    setLastProjectEvent(null);
    setSubthreadTarget(null);
  }, []);

  const handleSelectTask = useCallback((task: SidebarThreadItem | null) => {
    const nextTaskId = task?.thread_id ?? null;
    if (selectedTaskIdRef.current !== nextTaskId) {
      selectedTaskIdRef.current = nextTaskId;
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

  const isMacDesktop =
    auth.isElectron &&
    typeof navigator !== "undefined" &&
    /Mac/i.test(navigator.platform || navigator.userAgent);
  const hostLabel = auth.config.baseUrl.replace(/^https?:\/\//, "");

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
          <span className="text-xs font-semibold tracking-tight text-foreground">
            Kodema
          </span>
        </div>

        <div className="titlebar-no-drag flex shrink-0 items-center gap-1">
          <button
            type="button"
            onClick={() => setSettingsOpen(true)}
            title={
              isConnected && auth.whoami
                ? `${auth.whoami.principal_id} — ${auth.config.baseUrl}`
                : auth.config.baseUrl
            }
            className="inline-flex h-7 items-center gap-2 rounded-[3px] border border-transparent px-2 text-[11px] text-muted-foreground transition-colors hover:border-border hover:bg-accent hover:text-foreground cursor-pointer"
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
                <span className="font-medium text-foreground">
                  {formatAuthorDisplay(auth.whoami.principal_id).label}
                </span>
                <span className="hidden font-mono text-[10px] text-muted-foreground/80 md:inline">
                  {hostLabel}
                </span>
              </>
            ) : auth.status === "connecting" ? (
              <span>Connecting…</span>
            ) : auth.status === "error" ? (
              <span className="text-rose-400">Disconnected</span>
            ) : (
              <span>Sign in</span>
            )}
            <Settings2 className="size-3 opacity-60" />
          </button>

          <Button
            type="button"
            size="icon"
            variant={showInspector ? "secondary" : "ghost"}
            aria-label="Toggle inspector"
            onClick={() => setShowInspector((prev) => !prev)}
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
            onClick={() => setSettingsOpen(true)}
          >
            Configure
          </Button>
        </div>
      )}

      {/* Main 3-Pane Workspace */}
      <div className="flex min-h-0 flex-1">
        <Sidebar
          client={auth.client}
          connected={isConnected}
          defaultProjectId={auth.config.defaultProjectId}
          selectedProjectId={selectedProjectId}
          selectedTaskId={selectedTask?.thread_id ?? null}
          onSelectProject={handleSelectProject}
          onSelectTask={handleSelectTask}
          taskRefreshNonce={taskRefreshNonce}
          onProjectEvent={setLastProjectEvent}
          onTasksChange={handleSidebarTasksChange}
          subthreadTarget={subthreadTarget}
          onSubthreadTargetClear={handleClearSubthreadTarget}
        />

        <ThreadRoom
          client={auth.client}
          projectId={selectedProjectId}
          task={selectedTask}
          activeThread={activeThread}
          currentPrincipalId={auth.whoami?.principal_id ?? "you"}
          onSelectKvRef={handleSelectKvRef}
          onFramesChange={setThreadFrames}
          onTaskMutated={handleTaskMutated}
          onNavigateToThread={handleNavigateToThread}
          onCreateSubthread={handleCreateSubthread}
          onOpenPipelineRun={handleOpenPipelineRun}
        />

        {showInspector && (
          <InspectorDrawer
            client={auth.client}
            projectId={selectedProjectId}
            threadId={selectedTask?.thread_id ?? null}
            activeThread={activeThread}
            currentPrincipalId={auth.whoami?.principal_id ?? null}
            frames={threadFrames}
            activeTab={inspectorTab}
            onTabChange={setInspectorTab}
            selectedKvUri={selectedKvUri}
            onSelectKvUri={handleInspectorSelectKvUri}
            onTaskMutated={handleTaskMutated}
            lastProjectEvent={lastProjectEvent}
          />
        )}
      </div>

      <ConnectionSettingsDialog
        open={settingsOpen}
        onOpenChange={setSettingsOpen}
        auth={auth}
      />
    </div>
  );
}
