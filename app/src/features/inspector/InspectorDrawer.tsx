import {
  KodemaApiError,
  type KodemaClient,
  type StreamEvent,
  type ThreadFrame,
  type components,
} from "@kodema/sdk";
import {
  Ban,
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Copy,
  FileCode2,
  Loader2,
  Maximize2,
  Play,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  Terminal,
  WrapText,
  X,
  XCircle,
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
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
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
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Textarea } from "@/components/ui/textarea";
import {
  isSettledThreadState,
  taskStateBadgeVariant,
} from "@/features/sidebar/sidebarState";
import { MarkdownBody } from "@/features/thread/MarkdownBody";
import {
  replyToThreadQuestion,
  resolveRequestAction,
} from "@/features/thread/threadActions";
import { foldThreadTimeline } from "@/features/thread/threadState";
import type { ActiveThreadState } from "@/features/thread/useActiveThread";
import { formatAuthorDisplay } from "@/lib/authorDisplay";
import { desktopGetWithEnvelope } from "@/lib/kodema";
import {
  getThreadRoleCapabilities,
  hasRoleForAssignment,
  type WhoamiLike,
} from "@/lib/rbac";
import { cn } from "@/lib/utils";
import {
  INITIAL_INSPECTOR_TRANSIENT_STATE,
  buildStartPipelinePlan,
  canStartPipelineForThread,
  deriveOverviewRunLabel,
  getPipelineStartPermission,
  inspectorTransientReducer,
  isMarkdownContentType,
  openKvArtifactInInspector,
  parsePipelineInputsText,
  resolvePipelineDisplayName,
  shouldRefreshInspectorForProjectEvent,
  type InspectorRefreshPlan,
} from "./inspectorHelpers";
import {
  decodeBase64Utf8,
  decodeKvContent,
  extractKvRefsFromFrames,
  isUnifiedDiff,
  parseKvUri,
  type KVGetResult,
} from "./kvUtils";

type ThreadReadResult = components["schemas"]["ThreadReadResult"];
type PipelineSummaryView = components["schemas"]["PipelineSummaryView"];
type ExecutionListResult = components["schemas"]["ExecutionListResult"];
type ExecutionSummary = components["schemas"]["ExecutionSummary"];
type ExecutionInspectResult = components["schemas"]["ExecutionInspectResult"];
type ExecutionLogsReadResult = components["schemas"]["ExecutionLogsReadResult"];

export type InspectorTab = "overview" | "artifacts" | "executions";

export interface InspectorDrawerProps {
  client: KodemaClient;
  projectId: string | null;
  threadId: string | null;
  activeThread: ActiveThreadState;
  currentPrincipalId?: string | null;
  whoami?: WhoamiLike | null;
  pipelines?: readonly PipelineSummaryView[];
  isOverlay?: boolean;
  onClose?: () => void;
  frames: readonly ThreadFrame[];
  activeTab: InspectorTab;
  onTabChange: (tab: InspectorTab) => void;
  selectedKvUri: string | null;
  onSelectKvUri: (uri: string | null) => void;
  onTaskMutated: () => void;
  lastProjectEvent?: StreamEvent | null;
}

function formatError(err: unknown): string {
  if (err instanceof KodemaApiError) {
    return `${err.status} ${err.code}: ${err.message}`;
  }
  if (err instanceof Error) {
    return err.message;
  }
  return "Request failed";
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function RenderedArtifactContent({
  content,
  contentType,
  wrapLines = false,
  showRawMarkdown = false,
  onSelectKvRef,
  className,
}: {
  content: string;
  contentType: string;
  wrapLines?: boolean;
  showRawMarkdown?: boolean;
  onSelectKvRef?: (kvUri: string) => void;
  className?: string;
}) {
  if (isMarkdownContentType(contentType) && !showRawMarkdown) {
    return (
      <div
        className={cn(
          "overflow-auto rounded-md border border-border bg-muted/20 p-3",
          className,
        )}
      >
        <MarkdownBody text={content} onSelectKvRef={onSelectKvRef} />
      </div>
    );
  }

  const diff = isUnifiedDiff(content, contentType);
  const lines = content.split("\n");

  return (
    <pre
      className={cn(
        "overflow-auto rounded-md border border-border bg-zinc-950/90 p-2.5 font-mono text-[11px] leading-relaxed",
        className,
      )}
    >
      {lines.map((line, idx) => {
        let cls = "text-zinc-200";
        if (diff) {
          if (line.startsWith("+++") || line.startsWith("---")) {
            cls = "text-zinc-400 font-semibold";
          } else if (line.startsWith("@@")) {
            cls = "text-sky-400 bg-sky-500/10";
          } else if (line.startsWith("+")) {
            cls = "text-emerald-300 bg-emerald-500/10";
          } else if (line.startsWith("-")) {
            cls = "text-rose-300 bg-rose-500/10";
          }
        }
        return (
          <div
            key={idx}
            className={cn(
              "flex gap-2 px-1",
              wrapLines ? "whitespace-pre-wrap" : "whitespace-pre",
              cls,
            )}
          >
            <span className="w-8 shrink-0 text-right text-zinc-600 select-none">
              {idx + 1}
            </span>
            <span
              className={
                wrapLines ? "min-w-0 flex-1 [overflow-wrap:anywhere]" : undefined
              }
            >
              {line || " "}
            </span>
          </div>
        );
      })}
    </pre>
  );
}

export function InspectorDrawer({
  client,
  projectId,
  threadId,
  activeThread,
  currentPrincipalId,
  whoami = null,
  pipelines: pipelinesProp,
  isOverlay = false,
  onClose,
  frames,
  activeTab,
  onTabChange,
  selectedKvUri,
  onSelectKvUri,
  onTaskMutated,
  lastProjectEvent = null,
}: InspectorDrawerProps) {
  const isElectron = Boolean(window.kodemaDesktop?.isElectron);

  // Overview state sourced from shared `useActiveThread` hook (no duplicate GET)
  const taskDetail = activeThread.threadDetail;
  const taskLoading = activeThread.loading;
  const taskError = activeThread.error;
  const refreshTaskDetail = activeThread.refresh;
  const [fetchedPipelines, setFetchedPipelines] = useState<
    PipelineSummaryView[]
  >([]);
  const pipelines = pipelinesProp ?? fetchedPipelines;
  const [selectedPipelineId, setSelectedPipelineId] = useState("");
  const [actionBusy, setActionBusy] = useState(false);
  const [resolveBusy, setResolveBusy] = useState(false);
  const [copiedPipelineId, setCopiedPipelineId] = useState(false);

  // Transient form & feedback state (reset on thread / execution / action switch)
  const [transient, dispatchTransient] = useReducer(
    inspectorTransientReducer,
    INITIAL_INSPECTOR_TRANSIENT_STATE,
  );
  const {
    completeReason,
    replyAnswer,
    pipelineInputsText,
    showPipelineInputs,
    actionFeedback,
    resolveNote,
    resolveFeedback,
    manualKvInput,
  } = transient;

  // Artifacts state
  const discoveredRefs = useMemo(() => extractKvRefsFromFrames(frames), [frames]);
  const [kvResult, setKvResult] = useState<KVGetResult | null>(null);
  const [kvLoading, setKvLoading] = useState(false);
  const [kvError, setKvError] = useState<string | null>(null);
  const [copiedArtifact, setCopiedArtifact] = useState(false);
  const [artifactWrapLines, setArtifactWrapLines] = useState(false);
  const [artifactRawMode, setArtifactRawMode] = useState(false);
  const [artifactExpanded, setArtifactExpanded] = useState(false);

  // Executions & Logs state
  const [executions, setExecutions] = useState<ExecutionSummary[]>([]);
  const [executionsLoading, setExecutionsLoading] = useState(false);
  const [executionsError, setExecutionsError] = useState<string | null>(null);
  const [selectedExecutionId, setSelectedExecutionId] = useState<string | null>(
    null,
  );
  const [executionDetail, setExecutionDetail] =
    useState<ExecutionInspectResult | null>(null);
  const [executionDetailLoading, setExecutionDetailLoading] = useState(false);
  const [selectedActionId, setSelectedActionId] = useState<string | null>(null);
  const [logStream, setLogStream] = useState<"stdout" | "stderr">("stdout");
  const [logText, setLogText] = useState<string>("");
  const [logTruncated, setLogTruncated] = useState(false);
  const [logsLoading, setLogsLoading] = useState(false);
  const [logsError, setLogsError] = useState<string | null>(null);

  const pipelinesRef = useRef<readonly PipelineSummaryView[]>([]);
  pipelinesRef.current = pipelines;
  const taskDetailRef = useRef<ThreadReadResult | null>(null);
  taskDetailRef.current = taskDetail;
  const executionsRef = useRef<ExecutionSummary[]>([]);
  executionsRef.current = executions;
  const selectedExecutionIdRef = useRef<string | null>(null);
  selectedExecutionIdRef.current = selectedExecutionId;
  const activeTabRef = useRef<InspectorTab>(activeTab);
  activeTabRef.current = activeTab;

  const kvReqIdRef = useRef(0);
  const kvAbortRef = useRef<AbortController | null>(null);
  const executionsReqIdRef = useRef(0);
  const executionsAbortRef = useRef<AbortController | null>(null);
  const executionDetailReqIdRef = useRef(0);
  const executionDetailAbortRef = useRef<AbortController | null>(null);
  const logsReqIdRef = useRef(0);
  const copyArtifactTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const copyPipelineTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const sseRefreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const ssePendingRefreshRef = useRef<InspectorRefreshPlan>({
    refreshTask: false,
    refreshExecutions: false,
    refreshExecutionDetail: false,
  });
  const prevExecIdForTabEffectRef = useRef<string | null>(null);
  const prevActionIdRef = useRef<string | null>(null);
  const lastHandledProjectEventRef = useRef<StreamEvent | null>(
    lastProjectEvent,
  );

  const clearSseRefreshTimer = useCallback(() => {
    if (sseRefreshTimerRef.current !== null) {
      clearTimeout(sseRefreshTimerRef.current);
      sseRefreshTimerRef.current = null;
    }
    ssePendingRefreshRef.current = {
      refreshTask: false,
      refreshExecutions: false,
      refreshExecutionDetail: false,
    };
  }, []);

  useEffect(() => {
    return () => {
      clearSseRefreshTimer();
      if (copyArtifactTimerRef.current !== null) {
        clearTimeout(copyArtifactTimerRef.current);
      }
      if (copyPipelineTimerRef.current !== null) {
        clearTimeout(copyPipelineTimerRef.current);
      }
      kvAbortRef.current?.abort();
      executionsAbortRef.current?.abort();
      executionDetailAbortRef.current?.abort();
    };
  }, [clearSseRefreshTimer]);

  const handleOpenKvArtifact = useCallback(
    (uri: string) => {
      openKvArtifactInInspector(uri, onSelectKvUri, onTabChange);
    },
    [onSelectKvUri, onTabChange],
  );

  // Sync selected pipeline from shared activeThread detail and loaded pipelines
  useEffect(() => {
    if (taskDetail?.selected_pipeline) {
      setSelectedPipelineId(taskDetail.selected_pipeline);
      return;
    }
    setSelectedPipelineId((prev) =>
      prev && pipelines.some((p) => p.pipeline_id === prev)
        ? prev
        : (pipelines[0]?.pipeline_id ?? ""),
    );
  }, [taskDetail, pipelines]);

  // Reset inspector-local execution & transient state when switching threads
  useEffect(() => {
    clearSseRefreshTimer();
    executionsAbortRef.current?.abort();
    executionsReqIdRef.current += 1;
    executionDetailAbortRef.current?.abort();
    executionDetailReqIdRef.current += 1;
    logsReqIdRef.current += 1;
    selectedExecutionIdRef.current = null;
    prevExecIdForTabEffectRef.current = null;
    prevActionIdRef.current = null;

    dispatchTransient({ type: "RESET_FOR_THREAD" });
    setSelectedPipelineId(pipelinesRef.current[0]?.pipeline_id ?? "");
    setExecutions([]);
    setExecutionsError(null);
    setSelectedExecutionId(null);
    setExecutionDetail(null);
    setExecutionDetailLoading(false);
    setSelectedActionId(null);
    setLogText("");
    setLogTruncated(false);
    setLogsError(null);
    setArtifactExpanded(false);
    setCopiedPipelineId(false);
  }, [threadId, clearSseRefreshTimer]);

  // Fallback: load project pipelines only when not provided by parent App.tsx
  useEffect(() => {
    if (pipelinesProp !== undefined) {
      return;
    }
    if (!projectId) {
      setFetchedPipelines([]);
      setSelectedPipelineId("");
      return;
    }
    const controller = new AbortController();
    let active = true;
    const load = async () => {
      try {
        const res = await client.get("/api/v1/projects/{project}/pipelines", {
          params: { path: { project: projectId } },
          signal: controller.signal,
        });
        if (!active || controller.signal.aborted) return;
        setFetchedPipelines(res.pipelines ?? []);
      } catch {
        if (active && !controller.signal.aborted) setFetchedPipelines([]);
      }
    };
    void load();
    return () => {
      active = false;
      controller.abort();
    };
  }, [client, projectId, pipelinesProp]);

  // Load selected KV artifact with request-ID & AbortController guard
  const loadKvArtifact = useCallback(
    async (uriOrKey: string) => {
      kvAbortRef.current?.abort();
      const requestId = ++kvReqIdRef.current;

      if (!projectId) return;
      const parsed = parseKvUri(uriOrKey);
      if (!parsed) {
        setKvError(`Invalid KV URI: ${uriOrKey}`);
        setKvResult(null);
        setKvLoading(false);
        return;
      }

      const controller = new AbortController();
      kvAbortRef.current = controller;
      setKvLoading(true);
      setKvError(null);
      try {
        const result = await client.get("/api/v1/projects/{project}/kv/{key}", {
          params: {
            path: {
              project: projectId,
              key: parsed.apiKey,
            },
          },
          signal: controller.signal,
        });
        if (requestId !== kvReqIdRef.current || controller.signal.aborted) {
          return;
        }
        setKvResult(result);
      } catch (err) {
        if (requestId !== kvReqIdRef.current || controller.signal.aborted) {
          return;
        }
        setKvResult(null);
        setKvError(formatError(err));
      } finally {
        if (requestId === kvReqIdRef.current) {
          setKvLoading(false);
        }
      }
    },
    [client, projectId],
  );

  useEffect(() => {
    setArtifactRawMode(false);
    if (selectedKvUri && projectId) {
      void loadKvArtifact(selectedKvUri);
    } else {
      kvAbortRef.current?.abort();
      kvReqIdRef.current += 1;
      setKvResult(null);
      setKvError(null);
      setKvLoading(false);
      setArtifactExpanded(false);
    }
  }, [selectedKvUri, projectId, loadKvArtifact]);

  // Load executions for active task with request-ID & AbortController guard
  const loadExecutions = useCallback(async () => {
    executionsAbortRef.current?.abort();
    const requestId = ++executionsReqIdRef.current;

    if (!projectId || !threadId) {
      setExecutions([]);
      setSelectedExecutionId(null);
      setExecutionsLoading(false);
      return;
    }

    const controller = new AbortController();
    executionsAbortRef.current = controller;
    setExecutionsLoading(true);
    setExecutionsError(null);
    try {
      let list: ExecutionSummary[] = [];
      if (isElectron) {
        const res = await desktopGetWithEnvelope<ExecutionListResult>(
          `/api/v1/projects/${encodeURIComponent(projectId)}/executions`,
          { thread_id: threadId },
          "execution.list",
        );
        list = res.executions ?? [];
      } else {
        const res = await client.get("/api/v1/projects/{project}/executions", {
          params: { path: { project: projectId } },
          signal: controller.signal,
        });
        list = (res.executions ?? []).filter((ex) => ex.thread_id === threadId);
      }
      if (
        requestId !== executionsReqIdRef.current ||
        controller.signal.aborted
      ) {
        return;
      }
      setExecutions(list);
      setSelectedExecutionId((prev) =>
        prev && list.some((e) => e.execution_id === prev)
          ? prev
          : (list[0]?.execution_id ?? null),
      );
    } catch (err) {
      if (
        requestId !== executionsReqIdRef.current ||
        controller.signal.aborted
      ) {
        return;
      }
      setExecutionsError(formatError(err));
    } finally {
      if (requestId === executionsReqIdRef.current) {
        setExecutionsLoading(false);
      }
    }
  }, [client, projectId, threadId, isElectron]);

  // Load execution detail with request-ID & AbortController guard
  const loadExecutionDetail = useCallback(
    async (execId: string | null) => {
      executionDetailAbortRef.current?.abort();
      const requestId = ++executionDetailReqIdRef.current;

      if (!execId) {
        setExecutionDetail(null);
        setSelectedActionId(null);
        setExecutionDetailLoading(false);
        return;
      }

      const controller = new AbortController();
      executionDetailAbortRef.current = controller;
      setExecutionDetailLoading(true);
      try {
        const detail = await client.get("/api/v1/executions/{execution}", {
          params: { path: { execution: execId } },
          signal: controller.signal,
        });
        if (
          requestId !== executionDetailReqIdRef.current ||
          controller.signal.aborted
        ) {
          return;
        }
        setExecutionDetail(detail);
        setSelectedActionId((prev) =>
          prev && detail.actions.some((a) => a.action_id === prev)
            ? prev
            : (detail.actions.find(
                (a) => a.kind === "request" && a.state === "running",
              )?.action_id ??
                detail.actions[0]?.action_id ??
                null),
        );
      } catch (err) {
        if (
          requestId !== executionDetailReqIdRef.current ||
          controller.signal.aborted
        ) {
          return;
        }
        setExecutionDetail(null);
        setExecutionsError(formatError(err));
      } finally {
        if (requestId === executionDetailReqIdRef.current) {
          setExecutionDetailLoading(false);
        }
      }
    },
    [client],
  );

  useEffect(() => {
    const execChanged = prevExecIdForTabEffectRef.current !== selectedExecutionId;
    prevExecIdForTabEffectRef.current = selectedExecutionId;
    if (activeTab === "executions") {
      void loadExecutions();
      if (!execChanged && selectedExecutionIdRef.current) {
        void loadExecutionDetail(selectedExecutionIdRef.current);
      }
    }
  }, [activeTab, selectedExecutionId, loadExecutions, loadExecutionDetail]);

  // Load execution detail and reset execution-scoped transient state on selection change
  useEffect(() => {
    dispatchTransient({ type: "RESET_FOR_EXECUTION" });
    setLogText("");
    setLogTruncated(false);
    setLogsError(null);
    void loadExecutionDetail(selectedExecutionId);
  }, [selectedExecutionId, loadExecutionDetail]);

  // Reset request-gate note & feedback when switching to a different action
  useEffect(() => {
    if (prevActionIdRef.current !== selectedActionId) {
      prevActionIdRef.current = selectedActionId;
      dispatchTransient({ type: "RESET_FOR_ACTION" });
    }
  }, [selectedActionId]);

  // Coalesced live refresh driven by the single project SSE stream owned by Sidebar
  useEffect(() => {
    if (
      !lastProjectEvent ||
      lastProjectEvent === lastHandledProjectEventRef.current
    ) {
      return;
    }
    lastHandledProjectEventRef.current = lastProjectEvent;
    if (!threadId) {
      return;
    }
    const plan = shouldRefreshInspectorForProjectEvent(lastProjectEvent, {
      threadId,
      currentExecutionId: taskDetailRef.current?.current_execution ?? null,
      selectedExecutionId: selectedExecutionIdRef.current,
      knownExecutionIds: executionsRef.current.map((e) => e.execution_id),
    });
    if (
      !plan.refreshTask &&
      !plan.refreshExecutions &&
      !plan.refreshExecutionDetail
    ) {
      return;
    }

    const pending = ssePendingRefreshRef.current;
    pending.refreshExecutions =
      pending.refreshExecutions || plan.refreshExecutions;
    pending.refreshExecutionDetail =
      pending.refreshExecutionDetail || plan.refreshExecutionDetail;

    if (!pending.refreshExecutions && !pending.refreshExecutionDetail) {
      return;
    }

    if (sseRefreshTimerRef.current !== null) {
      clearTimeout(sseRefreshTimerRef.current);
    }
    sseRefreshTimerRef.current = setTimeout(() => {
      sseRefreshTimerRef.current = null;
      const toRun = { ...ssePendingRefreshRef.current };
      ssePendingRefreshRef.current = {
        refreshTask: false,
        refreshExecutions: false,
        refreshExecutionDetail: false,
      };
      if (toRun.refreshExecutions && activeTabRef.current === "executions") {
        void loadExecutions();
      }
      if (toRun.refreshExecutionDetail && selectedExecutionIdRef.current) {
        void loadExecutionDetail(selectedExecutionIdRef.current);
      }
    }, 150);
  }, [
    lastProjectEvent,
    threadId,
    loadExecutions,
    loadExecutionDetail,
  ]);

  const selectedAction = useMemo(
    () =>
      executionDetail?.actions.find((a) => a.action_id === selectedActionId) ??
      null,
    [executionDetail, selectedActionId],
  );
  const isSelectedActionRequest = selectedAction?.kind === "request";

  // Load execution logs for selected action & stream via desktopGetWithEnvelope with request-ID guard
  const loadExecutionLogs = useCallback(async () => {
    const requestId = ++logsReqIdRef.current;

    if (
      !selectedExecutionId ||
      !selectedActionId ||
      !selectedAction ||
      selectedAction.kind === "request"
    ) {
      setLogText("");
      setLogTruncated(false);
      setLogsError(null);
      setLogsLoading(false);
      return;
    }
    if (!isElectron) {
      setLogsError(
        "Reading execution logs (`execution.logs.read`) requires the Electron desktop bridge because HTTP GET carries a JSON envelope.",
      );
      setLogText("");
      setLogsLoading(false);
      return;
    }
    setLogsLoading(true);
    setLogsError(null);
    try {
      const result = await desktopGetWithEnvelope<ExecutionLogsReadResult>(
        `/api/v1/executions/${encodeURIComponent(selectedExecutionId)}/logs`,
        {
          action_id: selectedActionId,
          stream: logStream,
          page: { limit: 200 },
        },
        "execution.logs.read",
      );
      if (requestId !== logsReqIdRef.current) {
        return;
      }
      const sorted = [...(result.chunks ?? [])].sort(
        (a, b) => a.sequence - b.sequence,
      );
      const combined = sorted.map((c) => decodeBase64Utf8(c.data)).join("");
      setLogText(combined);
      setLogTruncated(Boolean(result.truncated));
    } catch (err) {
      if (requestId !== logsReqIdRef.current) {
        return;
      }
      setLogsError(formatError(err));
      setLogText("");
    } finally {
      if (requestId === logsReqIdRef.current) {
        setLogsLoading(false);
      }
    }
  }, [selectedExecutionId, selectedActionId, selectedAction, logStream, isElectron]);

  useEffect(() => {
    if (activeTab !== "executions" || !selectedExecutionId || !selectedActionId) {
      return;
    }
    if (!selectedAction || selectedAction.kind === "request") {
      logsReqIdRef.current += 1;
      setLogText("");
      setLogTruncated(false);
      setLogsError(null);
      setLogsLoading(false);
      return;
    }
    void loadExecutionLogs();
  }, [
    activeTab,
    selectedExecutionId,
    selectedActionId,
    selectedAction,
    logStream,
    loadExecutionLogs,
  ]);

  // Lifecycle mutations
  const handleCompleteTask = async () => {
    if (!threadId || !taskDetail) return;
    setActionBusy(true);
    dispatchTransient({ type: "SET_ACTION_FEEDBACK", value: null });
    try {
      await client.post("/api/v1/threads/{thread}/complete", {
        params: { path: { thread: threadId } },
        body: {
          expected_version: taskDetail.lifecycle_version,
          input: completeReason.trim()
            ? { reason: completeReason.trim() }
            : {},
        },
      });
      dispatchTransient({ type: "SET_COMPLETE_REASON", value: "" });
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: "Thread marked as completed.",
      });
      onTaskMutated();
      await refreshTaskDetail();
    } catch (err) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Error: ${formatError(err)}`,
      });
    } finally {
      setActionBusy(false);
    }
  };

  const handleCancelTask = async () => {
    if (!threadId || !taskDetail) return;
    setActionBusy(true);
    dispatchTransient({ type: "SET_ACTION_FEEDBACK", value: null });
    try {
      await client.post("/api/v1/threads/{thread}/cancel", {
        params: { path: { thread: threadId } },
        body: {
          expected_version: taskDetail.lifecycle_version,
          input: {},
        },
      });
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: "Thread cancelled.",
      });
      onTaskMutated();
      await refreshTaskDetail();
    } catch (err) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Error: ${formatError(err)}`,
      });
    } finally {
      setActionBusy(false);
    }
  };

  const handleReplyQuestion = async () => {
    if (!threadId || !taskDetail?.question) return;
    const trimmed = replyAnswer.trim();
    if (!trimmed) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: "Error: Reply answer cannot be empty.",
      });
      return;
    }
    setActionBusy(true);
    dispatchTransient({ type: "SET_ACTION_FEEDBACK", value: null });
    try {
      const res = await replyToThreadQuestion(client, {
        threadId,
        expectedLifecycleVersion: taskDetail.lifecycle_version,
        questionId: taskDetail.question.question_id,
        expectedQuestionVersion: taskDetail.question.version,
        answer: trimmed,
      });
      dispatchTransient({ type: "SET_REPLY_ANSWER", value: "" });
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: res.execution_id
          ? `Reply sent (execution: ${res.execution_id}).`
          : "Reply sent; thread reopened.",
      });
      onTaskMutated();
      await refreshTaskDetail();
    } catch (err) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Error: ${formatError(err)}`,
      });
    } finally {
      setActionBusy(false);
    }
  };

  const handleResolveRequest = async (
    actionId: string,
    actionVersion: number,
    decision: "pass" | "revise" | "fail",
  ) => {
    if (!executionDetail) return;
    const resolvedExecutionId = executionDetail.execution_id;
    setResolveBusy(true);
    dispatchTransient({ type: "SET_RESOLVE_FEEDBACK", value: null });
    try {
      await resolveRequestAction(client, {
        executionId: resolvedExecutionId,
        actionId,
        expectedActionVersion: actionVersion,
        expectedExecutionVersion: executionDetail.version,
        decision,
        note: resolveNote,
      });
      dispatchTransient({ type: "SET_RESOLVE_NOTE", value: "" });
      dispatchTransient({
        type: "SET_RESOLVE_FEEDBACK",
        value: `Resolved (${decision}).`,
      });
      onTaskMutated();
      await Promise.all([
        refreshTaskDetail(),
        loadExecutions(),
        loadExecutionDetail(resolvedExecutionId),
      ]);
    } catch (err) {
      dispatchTransient({
        type: "SET_RESOLVE_FEEDBACK",
        value: `Error: ${formatError(err)}`,
      });
    } finally {
      setResolveBusy(false);
    }
  };

  const handleStartPipeline = async () => {
    const selectedPipeline =
      pipelines.find((p) => p.pipeline_id === selectedPipelineId) ?? null;
    const parsedInputs = parsePipelineInputsText(pipelineInputsText);
    if (parsedInputs.error) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Error: ${parsedInputs.error}`,
      });
      return;
    }
    const plan = buildStartPipelinePlan({
      projectId,
      threadId,
      taskDetail,
      selectedPipeline,
      inputs: parsedInputs.inputs,
    });
    if (!plan) return;
    setActionBusy(true);
    dispatchTransient({ type: "SET_ACTION_FEEDBACK", value: null });
    try {
      if (plan.operation !== "thread.start") return;
      const res = await client.post(plan.path, {
        params: plan.params,
        body: plan.body,
      });
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Pipeline started (execution: ${res.execution_id}).`,
      });
      onTaskMutated();
      await refreshTaskDetail();
    } catch (err) {
      dispatchTransient({
        type: "SET_ACTION_FEEDBACK",
        value: `Error: ${formatError(err)}`,
      });
    } finally {
      setActionBusy(false);
    }
  };

  const handleCopyArtifact = async () => {
    if (!kvResult) return;
    try {
      await navigator.clipboard.writeText(decodeKvContent(kvResult));
      setCopiedArtifact(true);
      if (copyArtifactTimerRef.current !== null) {
        clearTimeout(copyArtifactTimerRef.current);
      }
      copyArtifactTimerRef.current = setTimeout(() => {
        copyArtifactTimerRef.current = null;
        setCopiedArtifact(false);
      }, 1600);
    } catch {
      // Ignore clipboard failure
    }
  };

  const handleCopyPipelineId = async (pipelineId: string) => {
    try {
      await navigator.clipboard.writeText(pipelineId);
      setCopiedPipelineId(true);
      if (copyPipelineTimerRef.current !== null) {
        clearTimeout(copyPipelineTimerRef.current);
      }
      copyPipelineTimerRef.current = setTimeout(() => {
        copyPipelineTimerRef.current = null;
        setCopiedPipelineId(false);
      }, 1600);
    } catch {
      // Ignore clipboard failure
    }
  };

  const settled = taskDetail ? isSettledThreadState(taskDetail.state) : false;
  const canStartPipeline = canStartPipelineForThread(taskDetail);

  const roleCaps = useMemo(
    () => getThreadRoleCapabilities(whoami, projectId),
    [whoami, projectId],
  );
  const canCompleteThread = !whoami || roleCaps.canCompleteThread;
  const canCancelThread = !whoami || roleCaps.canCancelThread;
  const hasFailedThreadInbox = activeThread.inboxItems.some(
    (item) => item.kind.trim().toLowerCase() === "failed_thread",
  );
  const currentExecutionState = useMemo(() => {
    const execId = taskDetail?.current_execution;
    if (!execId) return null;
    if (executionDetail && executionDetail.execution_id === execId) {
      return executionDetail.state;
    }
    const fromList = executions.find((e) => e.execution_id === execId)?.state;
    if (fromList) return fromList;
    const timeline = foldThreadTimeline(frames);
    for (let i = timeline.length - 1; i >= 0; i -= 1) {
      const item = timeline[i]!;
      if (item.type === "execution" && item.execution.executionId === execId) {
        return item.execution.status;
      }
    }
    return null;
  }, [taskDetail?.current_execution, executionDetail, executions, frames]);

  const latestExecutionState =
    currentExecutionState ?? executions[0]?.state ?? null;
  const isFailedLatestRun =
    hasFailedThreadInbox ||
    latestExecutionState?.trim().toLowerCase() === "failed";

  const overviewRunInfo = deriveOverviewRunLabel({
    threadState: taskDetail?.state,
    executionState: currentExecutionState,
    hasFailedThreadInbox,
  });

  const pipelineStartPerm = getPipelineStartPermission({
    whoami,
    projectId,
    isFailedLatestRun,
  });

  const resolvedThreadPipeline = resolvePipelineDisplayName(
    taskDetail?.selected_pipeline,
    pipelines,
  );
  const decodedArtifactContent = kvResult ? decodeKvContent(kvResult) : "";
  const isMarkdownArtifact = kvResult
    ? isMarkdownContentType(kvResult.content_type)
    : false;

  return (
    <aside
      className={cn(
        "flex shrink-0 flex-col border-l border-border bg-card",
        isOverlay ? "h-full w-96 max-w-[90vw]" : "w-96",
      )}
    >
      <div className="flex h-10 shrink-0 items-center justify-between border-b border-border px-3">
        <span className="text-xs font-medium text-muted-foreground">
          Inspector
        </span>
        <div className="flex items-center gap-1">
          {threadId && (
            <Button
              type="button"
              size="icon"
              variant="ghost"
              className="size-6 text-muted-foreground"
              aria-label="Refresh inspector"
              onClick={() => {
                void refreshTaskDetail();
                if (activeTab === "executions") {
                  void loadExecutions();
                  if (selectedExecutionId) {
                    void loadExecutionDetail(selectedExecutionId);
                  }
                }
                if (activeTab === "artifacts" && selectedKvUri) {
                  void loadKvArtifact(selectedKvUri);
                }
              }}
            >
              <RefreshCw
                className={cn(
                  "size-3",
                  (taskLoading ||
                    executionsLoading ||
                    executionDetailLoading ||
                    kvLoading) &&
                    "animate-spin",
                )}
              />
            </Button>
          )}
          {isOverlay && onClose && (
            <Button
              type="button"
              size="icon"
              variant="ghost"
              className="size-6 text-muted-foreground"
              aria-label="Close inspector"
              title="Close inspector"
              onClick={onClose}
            >
              <X className="size-3.5" />
            </Button>
          )}
        </div>
      </div>

      {!projectId || !threadId ? (
        <div className="flex flex-1 items-center justify-center p-6 text-center text-xs text-muted-foreground">
          Select a thread to inspect overview, artifacts, and runs.
        </div>
      ) : (
        <Tabs
          value={activeTab}
          onValueChange={(val) => onTabChange(val as InspectorTab)}
          className="min-h-0 flex-1"
        >
          <TabsList className="w-full px-3">
            <TabsTrigger value="overview">
              Overview
            </TabsTrigger>
            <TabsTrigger value="artifacts">
              Artifacts
              {discoveredRefs.length > 0 && (
                <span className="font-mono text-[10px] opacity-60">
                  {discoveredRefs.length}
                </span>
              )}
            </TabsTrigger>
            <TabsTrigger value="executions">
              Runs
            </TabsTrigger>
          </TabsList>

          {/* OVERVIEW TAB */}
          <TabsContent value="overview" className="min-h-0 flex-1">
            <ScrollArea className="h-full">
              <div className="space-y-4 p-3 text-xs">
                {taskError && (
                  <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2 font-mono text-[11px] text-destructive-foreground">
                    {taskError}
                  </div>
                )}

                {taskDetail ? (
                  <>
                    <div className="space-y-2">
                      <div className="flex items-start justify-between gap-2">
                        <h3 className="text-sm font-semibold leading-snug text-foreground">
                          {taskDetail.title}
                        </h3>
                        <Badge variant={taskStateBadgeVariant(taskDetail.state)}>
                          {taskDetail.state}
                        </Badge>
                      </div>

                      {taskDetail.description && (
                        <p className="rounded-md border border-border/70 bg-muted/20 p-2.5 leading-relaxed whitespace-pre-wrap text-muted-foreground">
                          {taskDetail.description}
                        </p>
                      )}

                      <div className="grid grid-cols-2 gap-2 rounded-md border border-border/70 bg-muted/20 p-2.5 text-[11px]">
                        <div>
                          <div className="text-muted-foreground">Thread ID</div>
                          <div className="truncate font-mono text-foreground">
                            {taskDetail.thread_id}
                          </div>
                        </div>
                        <div>
                          <div className="text-muted-foreground">Initiator</div>
                          <div
                            className="truncate font-mono text-foreground"
                            title={taskDetail.initiator}
                          >
                            {
                              formatAuthorDisplay(
                                taskDetail.initiator,
                                currentPrincipalId,
                              ).label
                            }
                          </div>
                        </div>
                        <div>
                          <div className="text-muted-foreground">
                            Lifecycle Ver
                          </div>
                          <div className="font-mono text-foreground">
                            v{taskDetail.lifecycle_version}
                          </div>
                        </div>
                        <div>
                          <div className="text-muted-foreground">
                            Content Ver
                          </div>
                          <div className="font-mono text-foreground">
                            v{taskDetail.content_version}
                          </div>
                        </div>
                        {resolvedThreadPipeline && (
                          <div className="col-span-2 min-w-0">
                            <div className="text-muted-foreground">Pipeline</div>
                            <div className="flex items-center justify-between gap-1.5">
                              <span
                                className={cn(
                                  "truncate text-foreground",
                                  resolvedThreadPipeline.isResolved
                                    ? "font-medium"
                                    : "font-mono",
                                )}
                                title={resolvedThreadPipeline.rawId}
                              >
                                {resolvedThreadPipeline.name}
                              </span>
                              <button
                                type="button"
                                onClick={() =>
                                  void handleCopyPipelineId(
                                    resolvedThreadPipeline.rawId,
                                  )
                                }
                                title={`Copy pipeline ID (${resolvedThreadPipeline.rawId})`}
                                aria-label="Copy pipeline ID"
                                className="inline-flex size-5 shrink-0 items-center justify-center rounded text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer"
                              >
                                {copiedPipelineId ? (
                                  <Check className="size-3 text-emerald-400" />
                                ) : (
                                  <Copy className="size-3" />
                                )}
                              </button>
                            </div>
                          </div>
                        )}
                        {taskDetail.current_execution && (
                          <div className="col-span-2 min-w-0">
                            <div className="flex items-center justify-between gap-1.5 text-muted-foreground">
                              <span>{overviewRunInfo.label}</span>
                              {overviewRunInfo.executionState && (
                                <Badge
                                  variant={taskStateBadgeVariant(
                                    overviewRunInfo.executionState,
                                  )}
                                  className="h-4 px-1.5 text-[9px]"
                                >
                                  {overviewRunInfo.executionState}
                                </Badge>
                              )}
                            </div>
                            <button
                              type="button"
                              title={taskDetail.current_execution}
                              onClick={() => {
                                setSelectedExecutionId(
                                  taskDetail.current_execution!,
                                );
                                onTabChange("executions");
                              }}
                              className="block max-w-full truncate text-left font-mono text-sky-400 hover:underline cursor-pointer"
                            >
                              {taskDetail.current_execution}
                            </button>
                          </div>
                        )}
                      </div>
                    </div>

                    {/* Metadata / Labels */}
                    {taskDetail.metadata &&
                      Object.keys(taskDetail.metadata).length > 0 && (
                        <div className="space-y-1.5">
                          <div className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                            Metadata &amp; Labels
                          </div>
                          <div className="divide-y divide-border/60 rounded-md border border-border/70 bg-muted/20">
                            {Object.entries(taskDetail.metadata).map(
                              ([k, v]) => (
                                <div
                                  key={k}
                                  className="flex items-center justify-between gap-2 px-2.5 py-1.5 font-mono text-[11px]"
                                >
                                  <span className="text-muted-foreground">
                                    {k}
                                  </span>
                                  <span className="truncate text-foreground">
                                    {v}
                                  </span>
                                </div>
                              ),
                            )}
                          </div>
                        </div>
                      )}

                    {/* Pending Question with Inline Reply */}
                    {taskDetail.question && (
                      <div className="space-y-2 rounded-md border border-amber-500/30 bg-amber-500/10 p-2.5">
                        <div className="flex items-center justify-between text-[11px] font-semibold text-amber-300">
                          <span>Pending Question</span>
                          <span className="font-mono">
                            {taskDetail.question.assignment}
                          </span>
                        </div>
                        <p className="text-xs text-foreground">
                          {taskDetail.question.body}
                        </p>
                        <div className="space-y-1.5 pt-1">
                          <Textarea
                            value={replyAnswer}
                            onChange={(e) =>
                              dispatchTransient({
                                type: "SET_REPLY_ANSWER",
                                value: e.target.value,
                              })
                            }
                            placeholder="Write your reply…"
                            rows={2}
                            className="text-xs"
                            disabled={actionBusy}
                          />
                          <Button
                            type="button"
                            size="sm"
                            variant="default"
                            className="w-full"
                            disabled={actionBusy || !replyAnswer.trim()}
                            onClick={() => void handleReplyQuestion()}
                          >
                            <Send className="size-3.5" />
                            Send Reply
                          </Button>
                        </div>
                      </div>
                    )}

                    <Separator />

                    {/* Lifecycle Controls */}
                    <div className="space-y-3">
                      <div className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                        Lifecycle Controls
                      </div>

                      {!settled ? (
                        <>
                          <div className="space-y-2">
                            <Input
                              value={completeReason}
                              onChange={(e) =>
                                dispatchTransient({
                                  type: "SET_COMPLETE_REASON",
                                  value: e.target.value,
                                })
                              }
                              placeholder="Optional completion note…"
                              className="h-8 text-xs"
                              disabled={actionBusy || !canCompleteThread}
                            />
                            <div className="grid grid-cols-2 gap-2">
                              <Button
                                type="button"
                                size="sm"
                                variant="default"
                                disabled={actionBusy || !canCompleteThread}
                                title={
                                  !canCompleteThread
                                    ? "Requires engineer, operator, or admin role"
                                    : undefined
                                }
                                onClick={() => void handleCompleteTask()}
                              >
                                <CheckCircle2 className="size-3.5" />
                                Complete
                              </Button>
                              <Button
                                type="button"
                                size="sm"
                                variant="destructive"
                                disabled={actionBusy || !canCancelThread}
                                title={
                                  !canCancelThread
                                    ? "Requires engineer, operator, or admin role"
                                    : undefined
                                }
                                onClick={() => void handleCancelTask()}
                              >
                                <Ban className="size-3.5" />
                                Cancel
                              </Button>
                            </div>
                            {whoami && !canCompleteThread && !canCancelThread && (
                              <p className="text-[11px] text-muted-foreground">
                                Lifecycle actions require engineer or operator
                                role.
                              </p>
                            )}
                          </div>

                          {/* Start Pipeline */}
                          {canStartPipeline && (
                            <div className="space-y-2 rounded-md border border-border/70 bg-muted/20 p-2.5">
                              <div className="text-[11px] font-medium text-foreground">
                                Start Pipeline
                              </div>
                              {pipelines.length > 0 ? (
                                <div className="flex gap-2">
                                  <div className="min-w-0 flex-1">
                                    <Select
                                      value={selectedPipelineId}
                                      disabled={
                                        actionBusy ||
                                        !pipelineStartPerm.allowed ||
                                        pipelineStartPerm.isRetryOnly
                                      }
                                      onValueChange={(v) =>
                                        setSelectedPipelineId(v ?? "")
                                      }
                                    >
                                      <SelectTrigger>
                                        <SelectValue>
                                          {pipelines.find(
                                            (p) =>
                                              p.pipeline_id ===
                                              selectedPipelineId,
                                          )?.name || selectedPipelineId}
                                        </SelectValue>
                                      </SelectTrigger>
                                      <SelectContent>
                                        {pipelines.map((p) => (
                                          <SelectItem
                                            key={p.pipeline_id}
                                            value={p.pipeline_id}
                                          >
                                            {p.name} ({p.pipeline_id})
                                          </SelectItem>
                                        ))}
                                      </SelectContent>
                                    </Select>
                                  </div>
                                  <Button
                                    type="button"
                                    size="sm"
                                    variant="secondary"
                                    disabled={
                                      actionBusy ||
                                      !selectedPipelineId ||
                                      !pipelineStartPerm.allowed
                                    }
                                    title={
                                      pipelineStartPerm.disabledReason ??
                                      (pipelineStartPerm.isRetryOnly
                                        ? "Retry failed run"
                                        : undefined)
                                    }
                                    onClick={() => void handleStartPipeline()}
                                  >
                                    <Play className="size-3.5" />
                                    Run
                                  </Button>
                                </div>
                              ) : (
                                <p className="text-[11px] text-muted-foreground">
                                  No pipelines registered in this project.
                                </p>
                              )}
                              {!pipelineStartPerm.allowed &&
                                pipelineStartPerm.disabledReason && (
                                  <p className="text-[11px] text-muted-foreground">
                                    {pipelineStartPerm.disabledReason}
                                  </p>
                                )}
                              {pipelines.length > 0 &&
                                pipelineStartPerm.allowed &&
                                !pipelineStartPerm.isRetryOnly && (
                                <div className="space-y-1.5 pt-1">
                                  <button
                                    type="button"
                                    onClick={() =>
                                      dispatchTransient({
                                        type: "TOGGLE_PIPELINE_INPUTS",
                                      })
                                    }
                                    className="inline-flex items-center gap-1 text-[11px] font-medium text-muted-foreground hover:text-foreground cursor-pointer"
                                  >
                                    {showPipelineInputs ? (
                                      <ChevronDown className="size-3.5" />
                                    ) : (
                                      <ChevronRight className="size-3.5" />
                                    )}
                                    Inputs (optional)
                                  </button>
                                  {showPipelineInputs && (
                                    <Textarea
                                      value={pipelineInputsText}
                                      onChange={(e) =>
                                        dispatchTransient({
                                          type: "SET_PIPELINE_INPUTS_TEXT",
                                          value: e.target.value,
                                        })
                                      }
                                      placeholder={
                                        'repository=shop/web\nmode=implement\n# or JSON: {"repository":"shop/web"}'
                                      }
                                      rows={3}
                                      className="font-mono text-[11px]"
                                      disabled={actionBusy}
                                    />
                                  )}
                                </div>
                              )}
                            </div>
                          )}
                        </>
                      ) : (
                        <p className="text-[11px] text-muted-foreground">
                          This thread is settled ({taskDetail.state}); lifecycle
                          actions and pipeline runs are disabled.
                        </p>
                      )}

                      {actionFeedback && (
                        <div className="rounded-md border border-border bg-muted/40 px-2.5 py-2 font-mono text-[11px] text-foreground">
                          {actionFeedback}
                        </div>
                      )}
                    </div>
                  </>
                ) : taskLoading ? (
                  <div className="flex items-center gap-2 py-8 text-muted-foreground">
                    <Loader2 className="size-4 animate-spin" />
                    Loading thread overview…
                  </div>
                ) : null}
              </div>
            </ScrollArea>
          </TabsContent>

          {/* ARTIFACTS / KV DIFFS TAB */}
          <TabsContent value="artifacts" className="min-h-0 flex-1">
            <ScrollArea className="h-full">
              <div className="space-y-3 p-3 text-xs">
                {/* Manual KV Lookup */}
                <form
                  onSubmit={(e) => {
                    e.preventDefault();
                    const raw = manualKvInput.trim();
                    if (raw) {
                      const parsed = parseKvUri(raw);
                      handleOpenKvArtifact(parsed ? parsed.uri : raw);
                    }
                  }}
                  className="flex gap-1.5"
                >
                  <Input
                    value={manualKvInput}
                    onChange={(e) =>
                      dispatchTransient({
                        type: "SET_MANUAL_KV_INPUT",
                        value: e.target.value,
                      })
                    }
                    placeholder="kv://sha256:..."
                    className="h-7 flex-1 font-mono text-[11px]"
                  />
                  <Button
                    type="submit"
                    size="sm"
                    variant="secondary"
                    className="h-7 px-2"
                    disabled={!manualKvInput.trim()}
                  >
                    <Search className="size-3" />
                    Fetch
                  </Button>
                </form>

                {/* Thread Discovered Refs */}
                <div className="space-y-1.5">
                  <div className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                    Thread References ({discoveredRefs.length})
                  </div>
                  {discoveredRefs.length === 0 ? (
                    <p className="text-[11px] text-muted-foreground">
                      No <code className="font-mono">kv://sha256:...</code>{" "}
                      references in this thread yet. Click any ref badge in a
                      diff/CI frame or paste a URI above.
                    </p>
                  ) : (
                    <div className="flex flex-wrap gap-1.5">
                      {discoveredRefs.map((ref) => {
                        const active = selectedKvUri === ref.uri;
                        return (
                          <button
                            key={ref.uri}
                            type="button"
                            onClick={() => handleOpenKvArtifact(ref.uri)}
                            className={cn(
                              "inline-flex items-center gap-1 rounded-md border px-2 py-1 font-mono text-[11px] transition-colors cursor-pointer",
                              active
                                ? "border-sky-400 bg-sky-500/20 text-sky-200"
                                : "border-border bg-muted/30 text-muted-foreground hover:bg-accent hover:text-foreground",
                            )}
                          >
                            <FileCode2 className="size-3" />
                            <span>{ref.shortLabel}</span>
                            <span className="text-[9px] uppercase opacity-70">
                              {ref.sourceFrameKind}
                            </span>
                          </button>
                        );
                      })}
                    </div>
                  )}
                </div>

                <Separator />

                {/* Selected KV Content */}
                {kvLoading ? (
                  <div className="flex items-center gap-2 py-6 text-muted-foreground">
                    <Loader2 className="size-4 animate-spin" />
                    Fetching KV artifact…
                  </div>
                ) : kvError ? (
                  <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2.5 font-mono text-[11px] text-destructive-foreground">
                    {kvError}
                  </div>
                ) : kvResult ? (
                  <div className="space-y-2">
                    <div className="space-y-1.5">
                      <div className="min-w-0">
                        <div
                          className="truncate font-mono text-[11px] font-medium text-foreground"
                          title={kvResult.key}
                        >
                          {kvResult.key}
                        </div>
                        <div className="text-[10px] text-muted-foreground">
                          {kvResult.content_type} ·{" "}
                          {formatBytes(kvResult.size_bytes)} ·{" "}
                          <span title={kvResult.created_by}>
                            {
                              formatAuthorDisplay(
                                kvResult.created_by,
                                currentPrincipalId,
                              ).label
                            }
                          </span>
                        </div>
                      </div>
                      <div className="flex flex-wrap items-center gap-1">
                        {isMarkdownArtifact && (
                          <div className="inline-flex items-center rounded-md border border-border bg-muted/40 p-0.5">
                            <button
                              type="button"
                              onClick={() => setArtifactRawMode(false)}
                              className={cn(
                                "rounded px-1.5 py-0.5 text-[10px] font-medium transition-colors cursor-pointer",
                                !artifactRawMode
                                  ? "bg-background text-foreground shadow-xs"
                                  : "text-muted-foreground hover:text-foreground",
                              )}
                            >
                              Rendered
                            </button>
                            <button
                              type="button"
                              onClick={() => setArtifactRawMode(true)}
                              className={cn(
                                "rounded px-1.5 py-0.5 text-[10px] font-medium transition-colors cursor-pointer",
                                artifactRawMode
                                  ? "bg-background text-foreground shadow-xs"
                                  : "text-muted-foreground hover:text-foreground",
                              )}
                            >
                              Raw
                            </button>
                          </div>
                        )}
                        {(!isMarkdownArtifact || artifactRawMode) && (
                          <Button
                            type="button"
                            size="sm"
                            variant={artifactWrapLines ? "secondary" : "outline"}
                            className="h-6 px-2 text-[10px]"
                            aria-pressed={artifactWrapLines}
                            onClick={() =>
                              setArtifactWrapLines((prev) => !prev)
                            }
                            title={
                              artifactWrapLines
                                ? "Disable line wrapping"
                                : "Soft-wrap long lines"
                            }
                          >
                            <WrapText className="size-3" />
                            {artifactWrapLines ? "No wrap" : "Wrap"}
                          </Button>
                        )}
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          className="h-6 px-2 text-[10px]"
                          onClick={() => setArtifactExpanded(true)}
                          title="Expand artifact in full-width modal"
                        >
                          <Maximize2 className="size-3" />
                          Expand
                        </Button>
                        <Button
                          type="button"
                          size="sm"
                          variant="outline"
                          className="h-6 px-2 text-[10px]"
                          onClick={() => void handleCopyArtifact()}
                        >
                          {copiedArtifact ? (
                            <Check className="size-3 text-emerald-400" />
                          ) : (
                            <Copy className="size-3" />
                          )}
                          {copiedArtifact ? "Copied" : "Copy"}
                        </Button>
                      </div>
                    </div>
                    <RenderedArtifactContent
                      content={decodedArtifactContent}
                      contentType={kvResult.content_type}
                      wrapLines={artifactWrapLines}
                      showRawMarkdown={artifactRawMode}
                      onSelectKvRef={handleOpenKvArtifact}
                    />
                  </div>
                ) : (
                  <div className="py-6 text-center text-[11px] text-muted-foreground">
                    Select a KV reference to preview its content or diff.
                  </div>
                )}
              </div>
            </ScrollArea>
          </TabsContent>

          {/* EXECUTIONS & LOGS TAB */}
          <TabsContent value="executions" className="min-h-0 flex-1">
            <ScrollArea className="h-full">
              <div className="space-y-3 p-3 text-xs">
                {executionsError && (
                  <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2 font-mono text-[11px] text-destructive-foreground">
                    {executionsError}
                  </div>
                )}

                <div className="space-y-1.5">
                  <div className="flex items-center justify-between">
                    <span className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                      Executions ({executions.length})
                    </span>
                    <Button
                      type="button"
                      size="sm"
                      variant="ghost"
                      className="h-6 px-2 text-[11px]"
                      onClick={() => {
                        void loadExecutions();
                        if (selectedExecutionId) {
                          void loadExecutionDetail(selectedExecutionId);
                        }
                      }}
                      disabled={executionsLoading || executionDetailLoading}
                    >
                      <RefreshCw
                        className={cn(
                          "size-3",
                          (executionsLoading || executionDetailLoading) &&
                            "animate-spin",
                        )}
                      />
                      Refresh
                    </Button>
                  </div>

                  {executions.length === 0 ? (
                    <p className="text-[11px] text-muted-foreground">
                      {executionsLoading
                        ? "Loading executions…"
                        : "No executions found for this thread."}
                    </p>
                  ) : (
                    <div className="space-y-1">
                      {executions.map((ex) => {
                        const active = ex.execution_id === selectedExecutionId;
                        return (
                          <button
                            key={ex.execution_id}
                            type="button"
                            onClick={() =>
                              setSelectedExecutionId(ex.execution_id)
                            }
                            className={cn(
                              "flex w-full items-center justify-between gap-2 rounded-md border px-2.5 py-1.5 text-left transition-colors cursor-pointer",
                              active
                                ? "border-primary/40 bg-accent text-accent-foreground"
                                : "border-border/60 bg-muted/20 hover:bg-accent/50",
                            )}
                          >
                            <div className="min-w-0">
                              <div className="truncate font-mono text-[11px] font-medium">
                                {ex.execution_id}
                              </div>
                              {ex.pipeline_id && (() => {
                                const resolved = resolvePipelineDisplayName(
                                  ex.pipeline_id,
                                  pipelines,
                                );
                                return (
                                  <div
                                    className="truncate text-[10px] text-muted-foreground"
                                    title={ex.pipeline_id}
                                  >
                                    pipeline: {resolved?.name ?? ex.pipeline_id}
                                  </div>
                                );
                              })()}
                            </div>
                            <Badge
                              variant={taskStateBadgeVariant(ex.state)}
                              className="text-[10px]"
                            >
                              {ex.state}
                            </Badge>
                          </button>
                        );
                      })}
                    </div>
                  )}
                </div>

                {executionDetailLoading ? (
                  <div className="flex items-center gap-2 py-4 text-muted-foreground">
                    <Loader2 className="size-4 animate-spin" />
                    Loading execution details…
                  </div>
                ) : executionDetail ? (
                  <>
                    <Separator />

                    {/* Actions selector */}
                    <div className="space-y-2">
                      <div className="flex items-center justify-between">
                        <span className="text-[11px] font-semibold tracking-wider text-muted-foreground uppercase">
                          Actions ({executionDetail.actions.length})
                        </span>
                        {executionDetail.model_usage && (
                          <span className="font-mono text-[10px] text-muted-foreground">
                            {executionDetail.model_usage.total_tokens.toLocaleString()}{" "}
                            tokens
                          </span>
                        )}
                      </div>

                      {executionDetail.failure && (
                        <div className="rounded-md border border-destructive/40 bg-destructive/10 p-2 text-[11px] text-destructive-foreground">
                          <div className="font-semibold">
                            {executionDetail.failure.kind}
                          </div>
                          {executionDetail.failure.detail && (
                            <div className="mt-0.5 font-mono">
                              {executionDetail.failure.detail}
                            </div>
                          )}
                        </div>
                      )}

                      <div className="flex flex-wrap gap-1">
                        {executionDetail.actions.map((act) => {
                          const isWaitingRequest =
                            act.kind === "request" && act.state === "running";
                          return (
                            <button
                              key={act.action_id}
                              type="button"
                              onClick={() => setSelectedActionId(act.action_id)}
                              className={cn(
                                "inline-flex items-center gap-1 rounded-md border px-2 py-1 text-[11px] transition-colors cursor-pointer",
                                selectedActionId === act.action_id
                                  ? "border-primary/40 bg-accent text-accent-foreground"
                                  : isWaitingRequest
                                    ? "border-amber-500/40 bg-amber-500/10 text-amber-200 hover:bg-amber-500/20"
                                    : "border-border/60 bg-muted/20 text-muted-foreground hover:text-foreground",
                              )}
                            >
                              <span className="font-mono">{act.name}</span>
                              <span className="text-[9px] uppercase opacity-75">
                                {isWaitingRequest ? "waiting" : act.state}
                              </span>
                            </button>
                          );
                        })}
                      </div>

                      {/* Selected Action Request Gate & Outputs */}
                      {(() => {
                        const selectedAct =
                          executionDetail.actions.find(
                            (a) => a.action_id === selectedActionId,
                          ) ?? null;
                        if (!selectedAct) return null;
                        const isWaitingReq =
                          selectedAct.kind === "request" &&
                          selectedAct.state === "running";
                        const outputEntries = selectedAct.outputs
                          ? Object.entries(selectedAct.outputs)
                          : [];
                        const subjectFields = selectedAct.subject?.fields ?? [];
                        const canResolveRequest =
                          !whoami ||
                          !selectedAct.assignment ||
                          hasRoleForAssignment(
                            whoami,
                            projectId,
                            selectedAct.assignment,
                          );
                        const resolveRoleNotice =
                          !canResolveRequest && selectedAct.assignment
                            ? `Requires ${selectedAct.assignment} authority to resolve`
                            : null;
                        return (
                          <div className="space-y-2">
                            {isWaitingReq && (
                              <div className="space-y-2 rounded-md border border-amber-500/35 bg-amber-500/10 p-2.5">
                                <div className="flex items-center justify-between gap-2 text-[11px] font-semibold text-amber-300">
                                  <span>Pending Request Gate</span>
                                  {selectedAct.assignment && (
                                    <span className="truncate font-mono">
                                      {selectedAct.assignment}
                                    </span>
                                  )}
                                </div>
                                {subjectFields.length > 0 && (
                                  <div className="divide-y divide-amber-500/20 rounded border border-amber-500/20 bg-background/40">
                                    {subjectFields.map((field) => {
                                      const parsedKv = parseKvUri(field.value);
                                      return (
                                        <div
                                          key={field.name}
                                          className="flex items-center justify-between gap-2 px-2 py-1 font-mono text-[11px]"
                                        >
                                          <span className="text-muted-foreground">
                                            {field.name}
                                          </span>
                                          {parsedKv ? (
                                            <button
                                              type="button"
                                              onClick={() =>
                                                handleOpenKvArtifact(parsedKv.uri)
                                              }
                                              className="inline-flex items-center gap-1 text-sky-300 hover:underline cursor-pointer"
                                            >
                                              <FileCode2 className="size-3" />
                                              {parsedKv.shortLabel}
                                            </button>
                                          ) : (
                                            <span className="truncate text-foreground">
                                              {field.value}
                                            </span>
                                          )}
                                        </div>
                                      );
                                    })}
                                  </div>
                                )}
                                {resolveRoleNotice && (
                                  <div className="rounded border border-border/60 bg-background/50 px-2 py-1.5 text-[11px] text-muted-foreground">
                                    {resolveRoleNotice}
                                  </div>
                                )}
                                <Input
                                  value={resolveNote}
                                  onChange={(e) =>
                                    dispatchTransient({
                                      type: "SET_RESOLVE_NOTE",
                                      value: e.target.value,
                                    })
                                  }
                                  placeholder="Optional approval / revision note…"
                                  className="h-8 text-xs"
                                  disabled={resolveBusy || !canResolveRequest}
                                />
                                <div className="grid grid-cols-3 gap-1.5">
                                  <Button
                                    type="button"
                                    size="sm"
                                    variant="default"
                                    disabled={resolveBusy || !canResolveRequest}
                                    title={resolveRoleNotice ?? undefined}
                                    onClick={() =>
                                      void handleResolveRequest(
                                        selectedAct.action_id,
                                        selectedAct.version,
                                        "pass",
                                      )
                                    }
                                  >
                                    <CheckCircle2 className="size-3" />
                                    Approve
                                  </Button>
                                  <Button
                                    type="button"
                                    size="sm"
                                    variant="secondary"
                                    disabled={resolveBusy || !canResolveRequest}
                                    title={resolveRoleNotice ?? undefined}
                                    onClick={() =>
                                      void handleResolveRequest(
                                        selectedAct.action_id,
                                        selectedAct.version,
                                        "revise",
                                      )
                                    }
                                  >
                                    <RotateCcw className="size-3" />
                                    Revise
                                  </Button>
                                  <Button
                                    type="button"
                                    size="sm"
                                    variant="destructive"
                                    disabled={resolveBusy || !canResolveRequest}
                                    title={resolveRoleNotice ?? undefined}
                                    onClick={() =>
                                      void handleResolveRequest(
                                        selectedAct.action_id,
                                        selectedAct.version,
                                        "fail",
                                      )
                                    }
                                  >
                                    <XCircle className="size-3" />
                                    Reject
                                  </Button>
                                </div>
                              </div>
                            )}

                            {resolveFeedback && (
                              <div className="rounded border border-border bg-muted/40 px-2 py-1 font-mono text-[10px] text-foreground">
                                {resolveFeedback}
                              </div>
                            )}

                            {outputEntries.length > 0 && (
                              <div className="space-y-1">
                                <div className="text-[10px] font-semibold tracking-wider text-muted-foreground uppercase">
                                  Action Outputs
                                </div>
                                <div className="divide-y divide-border/60 rounded-md border border-border/70 bg-muted/20">
                                  {outputEntries.map(([key, val]) => {
                                    const parsedKv = parseKvUri(val);
                                    return (
                                      <div
                                        key={key}
                                        className="flex items-center justify-between gap-2 px-2.5 py-1.5 font-mono text-[11px]"
                                      >
                                        <span className="text-muted-foreground">
                                          {key}
                                        </span>
                                        {parsedKv ? (
                                          <button
                                            type="button"
                                            onClick={() =>
                                              handleOpenKvArtifact(parsedKv.uri)
                                            }
                                            className="inline-flex items-center gap-1 text-sky-300 hover:underline cursor-pointer"
                                          >
                                            <FileCode2 className="size-3" />
                                            {parsedKv.shortLabel}
                                          </button>
                                        ) : (
                                          <span className="truncate text-foreground">
                                            {val}
                                          </span>
                                        )}
                                      </div>
                                    );
                                  })}
                                </div>
                              </div>
                            )}
                          </div>
                        );
                      })()}
                    </div>

                    {/* Log Viewer */}
                    {selectedActionId &&
                      (isSelectedActionRequest ? (
                        <div className="rounded-md border border-border/70 bg-muted/20 px-2.5 py-2 text-[11px] text-muted-foreground">
                          Request actions are human approval gates and do not
                          produce container stdout/stderr logs.
                        </div>
                      ) : (
                        <div className="space-y-2">
                          <div className="flex items-center justify-between gap-2">
                            <div className="inline-flex items-center gap-1 rounded-md bg-muted/60 p-0.5">
                              {(["stdout", "stderr"] as const).map((stream) => (
                                <button
                                  key={stream}
                                  type="button"
                                  onClick={() => setLogStream(stream)}
                                  className={cn(
                                    "rounded px-2 py-0.5 font-mono text-[10px] transition-colors cursor-pointer",
                                    logStream === stream
                                      ? "bg-background text-foreground shadow-xs"
                                      : "text-muted-foreground hover:text-foreground",
                                  )}
                                >
                                  {stream}
                                </button>
                              ))}
                            </div>
                            <Button
                              type="button"
                              size="sm"
                              variant="ghost"
                              className="h-6 px-2 text-[10px]"
                              onClick={() => void loadExecutionLogs()}
                              disabled={logsLoading}
                            >
                              <RefreshCw
                                className={cn(
                                  "size-3",
                                  logsLoading && "animate-spin",
                                )}
                              />
                              Reload
                            </Button>
                          </div>

                          {logsError ? (
                            <div className="rounded-md border border-amber-500/30 bg-amber-500/10 p-2 text-[11px] text-amber-200">
                              {logsError}
                            </div>
                          ) : (
                            <div className="overflow-hidden rounded-md border border-border bg-zinc-950/90">
                              <div className="flex items-center justify-between border-b border-border/60 bg-muted/20 px-2.5 py-1 text-[10px] text-muted-foreground">
                                <span className="inline-flex items-center gap-1 font-mono">
                                  <Terminal className="size-3" />
                                  {selectedActionId} · {logStream}
                                </span>
                                {logTruncated && (
                                  <span className="text-amber-300">
                                    truncated
                                  </span>
                                )}
                              </div>
                              <pre className="max-h-72 overflow-auto p-2.5 font-mono text-[11px] leading-relaxed whitespace-pre-wrap text-zinc-200">
                                {logsLoading
                                  ? "Loading logs…"
                                  : logText || "(no log output)"}
                              </pre>
                            </div>
                          )}
                        </div>
                      ))}
                  </>
                ) : null}
              </div>
            </ScrollArea>
          </TabsContent>
        </Tabs>
      )}

      <Dialog
        open={artifactExpanded && kvResult !== null}
        onOpenChange={setArtifactExpanded}
      >
        <DialogContent className="flex max-h-[85vh] w-[calc(100vw-2rem)] max-w-4xl flex-col gap-3 overflow-hidden">
          {kvResult && (
            <>
              <DialogHeader className="pr-8">
                <DialogTitle className="truncate font-mono text-sm">
                  {kvResult.key}
                </DialogTitle>
                <DialogDescription>
                  {kvResult.content_type} · {formatBytes(kvResult.size_bytes)} ·{" "}
                  <span title={kvResult.created_by}>
                    {
                      formatAuthorDisplay(
                        kvResult.created_by,
                        currentPrincipalId,
                      ).label
                    }
                  </span>
                </DialogDescription>
              </DialogHeader>
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border/70 pb-2">
                <div className="flex flex-wrap items-center gap-1.5">
                  {isMarkdownArtifact && (
                    <div className="inline-flex items-center rounded-md border border-border bg-muted/40 p-0.5">
                      <button
                        type="button"
                        onClick={() => setArtifactRawMode(false)}
                        className={cn(
                          "rounded px-2 py-0.5 text-[11px] font-medium transition-colors cursor-pointer",
                          !artifactRawMode
                            ? "bg-background text-foreground shadow-xs"
                            : "text-muted-foreground hover:text-foreground",
                        )}
                      >
                        Rendered
                      </button>
                      <button
                        type="button"
                        onClick={() => setArtifactRawMode(true)}
                        className={cn(
                          "rounded px-2 py-0.5 text-[11px] font-medium transition-colors cursor-pointer",
                          artifactRawMode
                            ? "bg-background text-foreground shadow-xs"
                            : "text-muted-foreground hover:text-foreground",
                        )}
                      >
                        Raw
                      </button>
                    </div>
                  )}
                  {(!isMarkdownArtifact || artifactRawMode) && (
                    <Button
                      type="button"
                      size="sm"
                      variant={artifactWrapLines ? "secondary" : "outline"}
                      className="h-7 px-2.5 text-[11px]"
                      aria-pressed={artifactWrapLines}
                      onClick={() => setArtifactWrapLines((prev) => !prev)}
                    >
                      <WrapText className="size-3.5" />
                      {artifactWrapLines ? "No wrap" : "Wrap"}
                    </Button>
                  )}
                </div>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-7 px-2.5 text-[11px]"
                  onClick={() => void handleCopyArtifact()}
                >
                  {copiedArtifact ? (
                    <Check className="size-3.5 text-emerald-400" />
                  ) : (
                    <Copy className="size-3.5" />
                  )}
                  {copiedArtifact ? "Copied" : "Copy"}
                </Button>
              </div>
              <div className="min-h-0 flex-1 overflow-auto">
                <RenderedArtifactContent
                  content={decodedArtifactContent}
                  contentType={kvResult.content_type}
                  wrapLines={artifactWrapLines}
                  showRawMarkdown={artifactRawMode}
                  onSelectKvRef={(uri) => {
                    setArtifactExpanded(false);
                    handleOpenKvArtifact(uri);
                  }}
                />
              </div>
            </>
          )}
        </DialogContent>
      </Dialog>
    </aside>
  );
}
