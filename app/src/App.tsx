import type { StreamEvent, ThreadFrame } from "@kodema/sdk";
import {
  PanelRight,
  RefreshCw,
  Settings2,
  ShieldAlert,
  ShieldCheck,
  Terminal,
} from "lucide-react";
import { useCallback, useRef, useState } from "react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { ConnectionSettingsDialog } from "@/features/auth/ConnectionSettingsDialog";
import { useAuthSession } from "@/features/auth/useAuthSession";
import {
  InspectorDrawer,
  type InspectorTab,
} from "@/features/inspector/InspectorDrawer";
import { Sidebar } from "@/features/sidebar/Sidebar";
import type { SidebarThreadItem } from "@/features/sidebar/sidebarState";
import { ThreadRoom } from "@/features/thread/ThreadRoom";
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
  const selectedTaskIdRef = useRef<string | null>(null);

  const handleSelectProject = useCallback((projectId: string | null) => {
    selectedTaskIdRef.current = null;
    setSelectedProjectId(projectId);
    setSelectedTask(null);
    setThreadFrames([]);
    setSelectedKvUri(null);
    setLastProjectEvent(null);
  }, []);

  const handleSelectTask = useCallback((task: SidebarThreadItem | null) => {
    const nextTaskId = task?.thread_id ?? null;
    if (selectedTaskIdRef.current !== nextTaskId) {
      selectedTaskIdRef.current = nextTaskId;
      setSelectedKvUri(null);
    }
    setSelectedTask(task);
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

  const isConnected = auth.status === "connected" && auth.whoami !== null;

  return (
    <div className="flex h-full w-full flex-col bg-background text-foreground">
        {/* Top Bar */}
        <header className="flex h-12 shrink-0 items-center justify-between gap-3 border-b border-border px-4">
          <div className="flex min-w-0 items-center gap-2.5">
            <div className="flex size-7 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground">
              <Terminal className="size-4" />
            </div>
            <span className="text-sm font-semibold tracking-tight">Kodema</span>
            <Badge variant="outline" className="hidden sm:inline-flex">
              {auth.isElectron ? "Desktop" : "Web Dev"}
            </Badge>

            <button
              type="button"
              onClick={() => setSettingsOpen(true)}
              className="inline-flex items-center gap-1.5 rounded-md transition-opacity hover:opacity-85 cursor-pointer"
            >
              {isConnected && auth.whoami ? (
                <Badge
                  variant="success"
                  title={auth.whoami.principal_id}
                >
                  <ShieldCheck className="size-3" />
                  {formatAuthorDisplay(auth.whoami.principal_id).label}
                </Badge>
              ) : auth.status === "connecting" ? (
                <Badge variant="secondary">
                  <RefreshCw className="size-3 animate-spin" />
                  Connecting…
                </Badge>
              ) : auth.status === "error" ? (
                <Badge variant="destructive">
                  <ShieldAlert className="size-3" />
                  Disconnected
                </Badge>
              ) : (
                <Badge variant="secondary">Sign in</Badge>
              )}
            </button>

            <span className="hidden truncate font-mono text-[11px] text-muted-foreground lg:inline">
              {auth.config.baseUrl}
            </span>
          </div>

          <div className="flex shrink-0 items-center gap-1.5">
            <Button
              type="button"
              size="sm"
              variant="outline"
              onClick={() => setSettingsOpen(true)}
            >
              <Settings2 className="size-3.5" />
              Connection
            </Button>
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
          />

          <ThreadRoom
            client={auth.client}
            projectId={selectedProjectId}
            task={selectedTask}
            currentPrincipalId={auth.whoami?.principal_id ?? "you"}
            onSelectKvRef={handleSelectKvRef}
            onFramesChange={setThreadFrames}
          />

          {showInspector && (
            <InspectorDrawer
              client={auth.client}
              projectId={selectedProjectId}
              threadId={selectedTask?.thread_id ?? null}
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
