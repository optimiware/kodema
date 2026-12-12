import {
  DeltaBatcher,
  KodemaApiError,
  PresenceTracker,
  cancelTurn,
  controlTurn,
  createOptimisticFrame,
  listThreadTurns,
  postLivePulse,
  postThreadFrame,
  streamThread,
  type DeltaBatch,
  type KodemaClient,
  type ThreadFrame,
  type ThreadTurnOutcome,
  type TurnView,
  type components,
} from "@kodema/sdk";
import {
  AlertTriangle,
  Archive,
  ArrowDown,
  ArrowUp,
  Bot,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  FileCode2,
  Gavel,
  GitBranchPlus,
  Hash,
  HelpCircle,
  Loader2,
  Lock,
  LogIn,
  MessageSquareText,
  RefreshCw,
  RotateCcw,
  Terminal,
  User,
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
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  STANDARD_ROLE_MENTIONS,
  buildThreadPublishInput,
  classifyMentionHandle,
  deriveComposerStrip,
  filterAgentServiceHandles,
  isAgentCapableService,
  parseComposerInput,
  type MentionOption,
  type ParsedComposerSubmission,
} from "@/features/composer/composerHelpers";
import { ThreadComposer } from "@/features/composer/ThreadComposer";
import { parseKvUri } from "@/features/inspector/kvUtils";
import {
  isSettledThreadState,
  taskStateBadgeVariant,
  type SidebarThreadItem,
} from "@/features/sidebar/sidebarState";
import { formatAuthorDisplay, isSamePrincipal } from "@/lib/authorDisplay";
import {
  canListProjectMemberships,
  getThreadRoleCapabilities,
  type WhoamiLike,
} from "@/lib/rbac";
import { cn } from "@/lib/utils";
import { ExecutionRunCard } from "./ExecutionRunCard";
import { MarkdownBody } from "./MarkdownBody";
import {
  askThreadQuestion,
  replyToThreadQuestion,
  resolveRequestAction,
  type RequestDecision,
} from "./threadActions";
import { ThreadFrameRow, colorClassForAuthor } from "./ThreadFrameRow";
import {
  INITIAL_THREAD_ROOM_STATE,
  foldThreadTimeline,
  isTerminalExecutionState,
  partitionPresence,
  partitionThreadTurns,
  resetDeltaBatcherForTurn,
  resolveControlTurnTarget,
  resolveQuickPauseTarget,
  summarizeActivitySteps,
  threadRoomReducer,
  type LiveActivityBucket,
  type ThreadDisplayFrame,
} from "./threadState";
import type { ActiveThreadState } from "./useActiveThread";

type ExecutionAction = components["schemas"]["ExecutionAction"];

export interface ThreadRoomProps {
  client: KodemaClient;
  projectId: string | null;
  task: SidebarThreadItem | null;
  activeThread: ActiveThreadState;
  currentPrincipalId: string;
  whoami?: WhoamiLike | null;
  connected?: boolean;
  pipelineNameById?: ReadonlyMap<string, string>;
  onOpenSettings?: () => void;
  onSelectKvRef: (kvUri: string) => void;
  onFramesChange?: (frames: readonly ThreadFrame[]) => void;
  onTaskMutated: () => void;
  onNavigateToThread?: (threadId: string) => void;
  onCreateSubthread?: (parentId: string, parentTitle: string) => void;
  onOpenPipelineRun?: () => void;
}

interface ComposerNotice {
  tone: "warning" | "error" | "info";
  message: string;
}

const NEAR_BOTTOM_PX = 84;
const PRESENCE_HEARTBEAT_MS = 20_000;
const TYPING_THROTTLE_MS = 3_000;
const TYPING_IDLE_REVERT_MS = 4_000;

function formatApiError(err: unknown, fallback: string): string {
  if (err instanceof KodemaApiError) {
    return `${err.code}: ${err.message}`;
  }
  if (err instanceof Error) {
    return err.message;
  }
  return fallback;
}

function normalizeMemberHandle(principalId: string): string {
  const trimmed = principalId.trim();
  if (!trimmed) return "";
  if (/^(human|service|role|agent)\//i.test(trimmed)) {
    return trimmed;
  }
  return `human/${trimmed}`;
}

function shortActionId(id: string): string {
  if (id.length <= 16) return id;
  return `${id.slice(0, 12)}…`;
}

export function ThreadRoom({
  client,
  projectId,
  task,
  activeThread,
  currentPrincipalId,
  whoami,
  connected,
  pipelineNameById,
  onOpenSettings,
  onSelectKvRef,
  onFramesChange,
  onTaskMutated,
  onNavigateToThread,
  onCreateSubthread,
  onOpenPipelineRun,
}: ThreadRoomProps) {
  const [state, dispatch] = useReducer(
    threadRoomReducer,
    INITIAL_THREAD_ROOM_STATE,
  );
  const [isNearBottom, setIsNearBottom] = useState(true);
  const [unreadBelowCount, setUnreadBelowCount] = useState(0);
  const [projectServices, setProjectServices] = useState<string[]>([]);
  const [nonAgentServices, setNonAgentServices] = useState<string[]>([]);
  const [projectMembers, setProjectMembers] = useState<string[]>([]);
  const [projectRoles, setProjectRoles] = useState<string[]>([]);

  // Collapsible brief, live activity fold state, inline HITL controls & notices
  const [briefExpanded, setBriefExpanded] = useState(true);
  const [collapsedActivityKeys, setCollapsedActivityKeys] = useState<
    Record<string, boolean>
  >({});
  const [inlineResolveNote, setInlineResolveNote] = useState("");
  const [allowStale, setAllowStale] = useState(false);
  const [inlineResolveBusy, setInlineResolveBusy] = useState(false);
  const [inlineResolveError, setInlineResolveError] = useState<string | null>(
    null,
  );
  const [composerReplyMode, setComposerReplyMode] = useState<"reply" | "chat">(
    "reply",
  );
  const [composerNotice, setComposerNotice] = useState<ComposerNotice | null>(
    null,
  );
  const [turnRefreshNonce, setTurnRefreshNonce] = useState(0);
  const deltaBatcherRef = useRef<DeltaBatcher | null>(null);
  const [quickRunBusy, setQuickRunBusy] = useState(false);

  const viewportRef = useRef<HTMLDivElement | null>(null);
  const isNearBottomRef = useRef(true);
  isNearBottomRef.current = isNearBottom;

  const onTaskMutatedRef = useRef(onTaskMutated);
  onTaskMutatedRef.current = onTaskMutated;

  const isTypingRef = useRef(false);
  const lastTypingPulseAtRef = useRef(0);
  const typingIdleTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const threadId = task?.thread_id ?? null;
  const threadDetail = activeThread.threadDetail;
  const effectiveState =
    state.settledInfo?.state ?? threadDetail?.state ?? task?.state ?? "open";
  const isArchived =
    state.settledInfo !== null || isSettledThreadState(effectiveState);
  const isArchivedRef = useRef(isArchived);
  isArchivedRef.current = isArchived;

  const roleCaps = useMemo(
    () => (whoami ? getThreadRoleCapabilities(whoami, projectId) : null),
    [whoami, projectId],
  );

  // Populate live `@` mention targets from enabled agent-capable project services
  useEffect(() => {
    if (!projectId) {
      setProjectServices([]);
      setNonAgentServices([]);
      return;
    }
    const controller = new AbortController();

    const loadServices = async () => {
      try {
        const res = await client.get("/api/v1/projects/{project}/services", {
          params: { path: { project: projectId } },
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        const allServices = res.services ?? [];
        setProjectServices(filterAgentServiceHandles(allServices));
        setNonAgentServices(
          allServices
            .filter((svc) => !isAgentCapableService(svc))
            .map((svc) => `service/${svc.service_id}`.toLowerCase()),
        );
      } catch {
        if (!controller.signal.aborted) {
          setProjectServices([]);
          setNonAgentServices([]);
        }
      }
    };

    void loadServices();
    return () => controller.abort();
  }, [client, projectId]);

  // Populate project members & roles only when caller holds tenant-scoped membership.list authority
  useEffect(() => {
    if (!projectId || !canListProjectMemberships(whoami)) {
      setProjectMembers([]);
      setProjectRoles([]);
      return;
    }
    const controller = new AbortController();

    const loadMemberships = async () => {
      try {
        const res = await client.get("/api/v1/projects/{project}/memberships", {
          params: { path: { project: projectId } },
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        const members: string[] = [];
        const roles = new Set<string>();
        for (const m of res.memberships ?? []) {
          const handle = normalizeMemberHandle(m.principal_id);
          if (handle) {
            members.push(handle);
          }
          for (const r of m.roles ?? []) {
            const cleanRole = r.trim();
            if (cleanRole) {
              roles.add(
                cleanRole.startsWith("role/") ? cleanRole : `role/${cleanRole}`,
              );
            }
          }
        }
        setProjectMembers(members);
        setProjectRoles(Array.from(roles));
      } catch {
        // Graceful fallback if caller lacks membership.list permission
        if (!controller.signal.aborted) {
          setProjectMembers([]);
          setProjectRoles([]);
        }
      }
    };

    void loadMemberships();
    return () => controller.abort();
  }, [client, projectId, whoami]);

  // Reset thread-scoped UI state when switching threads
  useEffect(() => {
    setBriefExpanded(true);
    setCollapsedActivityKeys({});
    setInlineResolveNote("");
    setAllowStale(false);
    setInlineResolveError(null);
    setComposerReplyMode("reply");
    setComposerNotice(null);
    setQuickRunBusy(false);
    setWaitingRequestAction(null);
  }, [threadId]);

  // Notify parent (for Inspector KV artifact list) whenever frames update
  useEffect(() => {
    onFramesChange?.(state.frames);
  }, [state.frames, onFramesChange]);

  const scrollToBottom = useCallback((behavior: ScrollBehavior = "smooth") => {
    const el = viewportRef.current;
    if (!el) return;
    el.scrollTo({ top: el.scrollHeight, behavior });
    setIsNearBottom(true);
    setUnreadBelowCount(0);
  }, []);

  const handleViewportScroll = useCallback(() => {
    const el = viewportRef.current;
    if (!el) return;
    const distanceFromBottom =
      el.scrollHeight - el.scrollTop - el.clientHeight;
    const near = distanceFromBottom <= NEAR_BOTTOM_PX;
    setIsNearBottom(near);
    if (near) {
      setUnreadBelowCount(0);
    }
  }, []);

  // True Presence Lifecycle: viewing on mount + every 20s while visible,
  // typing throttled + 4s idle revert to viewing, best-effort left on switch/unmount.
  const sendPresencePulse = useCallback(
    (status: "viewing" | "typing" | "left") => {
      if (!projectId || !threadId) return;
      void postLivePulse(client, projectId, threadId, {
        kind: "presence",
        meta: { status },
      }).catch(() => {
        // Ephemeral presence pulses are best-effort
      });
    },
    [client, projectId, threadId],
  );

  const clearTypingIdleTimer = useCallback(() => {
    if (typingIdleTimerRef.current !== null) {
      clearTimeout(typingIdleTimerRef.current);
      typingIdleTimerRef.current = null;
    }
  }, []);

  const revertTypingToViewing = useCallback(() => {
    clearTypingIdleTimer();
    const wasTyping = isTypingRef.current;
    isTypingRef.current = false;
    lastTypingPulseAtRef.current = 0;
    if (wasTyping && !isArchivedRef.current) {
      sendPresencePulse("viewing");
    }
  }, [clearTypingIdleTimer, sendPresencePulse]);

  useEffect(() => {
    if (!projectId || !threadId) {
      return;
    }

    const sendHeartbeat = () => {
      if (isArchivedRef.current) return;
      if (
        typeof document !== "undefined" &&
        document.visibilityState === "hidden"
      ) {
        return;
      }
      sendPresencePulse(isTypingRef.current ? "typing" : "viewing");
    };

    sendHeartbeat();

    const intervalId = setInterval(sendHeartbeat, PRESENCE_HEARTBEAT_MS);
    const onVisibilityChange = () => {
      if (
        typeof document !== "undefined" &&
        document.visibilityState === "visible" &&
        !isArchivedRef.current
      ) {
        sendPresencePulse(isTypingRef.current ? "typing" : "viewing");
      }
    };
    if (typeof document !== "undefined") {
      document.addEventListener("visibilitychange", onVisibilityChange);
    }

    return () => {
      clearInterval(intervalId);
      if (typeof document !== "undefined") {
        document.removeEventListener("visibilitychange", onVisibilityChange);
      }
      clearTypingIdleTimer();
      isTypingRef.current = false;
      lastTypingPulseAtRef.current = 0;
      if (!isArchivedRef.current) {
        sendPresencePulse("left");
      }
    };
  }, [projectId, threadId, sendPresencePulse, clearTypingIdleTimer]);

  const handleTypingPulse = useCallback(() => {
    if (!projectId || !threadId || isArchivedRef.current) return;
    isTypingRef.current = true;
    const now = Date.now();
    if (now - lastTypingPulseAtRef.current >= TYPING_THROTTLE_MS) {
      lastTypingPulseAtRef.current = now;
      sendPresencePulse("typing");
    }
    clearTypingIdleTimer();
    typingIdleTimerRef.current = setTimeout(() => {
      typingIdleTimerRef.current = null;
      if (isTypingRef.current && !isArchivedRef.current) {
        isTypingRef.current = false;
        lastTypingPulseAtRef.current = 0;
        sendPresencePulse("viewing");
      }
    }, TYPING_IDLE_REVERT_MS);
  }, [projectId, threadId, sendPresencePulse, clearTypingIdleTimer]);

  // Subscribe to `#148` live thread stream
  useEffect(() => {
    dispatch({ type: "RESET" });
    setIsNearBottom(true);
    setUnreadBelowCount(0);

    if (!projectId || !threadId) {
      return;
    }

    const controller = new AbortController();
    dispatch({ type: "STREAM_STATUS", status: "connecting" });

    const deltaBatcher = new DeltaBatcher({
      flushIntervalMs: 33,
      onFlush: () => {
        dispatch({
          type: "DELTAS_UPDATED",
          deltas: Array.from(deltaBatcher.snapshot().values()),
        });
      },
    });
    deltaBatcherRef.current = deltaBatcher;

    const presenceTracker = new PresenceTracker({
      ttlMs: 45_000,
      onChange: (active) => {
        dispatch({ type: "PRESENCE_CHANGED", presence: active });
      },
    });

    const pruneTimer = setInterval(() => {
      presenceTracker.prune();
    }, 5000);

    const run = async () => {
      try {
        for await (const evt of streamThread(client, projectId, threadId, {
          afterSeq: 0,
          live: true,
          signal: controller.signal,
          onOpen: () => {
            dispatch({ type: "STREAM_STATUS", status: "replaying" });
          },
          onReconnect: (info) => {
            dispatch({
              type: "STREAM_STATUS",
              status: "reconnecting",
              reconnectAttempt: info.attempt,
            });
          },
        })) {
          if (controller.signal.aborted) break;

          switch (evt.type) {
            case "frame": {
              if (evt.frame.kind === "agent") {
                resetDeltaBatcherForTurn(
                  deltaBatcher,
                  evt.frame.meta?.turn_id,
                  evt.frame.author,
                );
                dispatch({
                  type: "DELTAS_UPDATED",
                  deltas: Array.from(deltaBatcher.snapshot().values()),
                });
              }
              dispatch({ type: "FRAME_RECEIVED", frame: evt.frame });
              if (!isNearBottomRef.current) {
                setUnreadBelowCount((n) => n + 1);
              }
              break;
            }
            case "caught_up":
              dispatch({ type: "CAUGHT_UP", lastSeq: evt.lastSeq });
              setTurnRefreshNonce((n) => n + 1);
              break;
            case "live":
              if (evt.live.kind === "delta") {
                deltaBatcher.push(evt.live);
              } else if (evt.live.kind === "presence") {
                presenceTracker.update(evt.live);
              } else if (evt.live.kind === "activity") {
                dispatch({ type: "ACTIVITY_RECEIVED", live: evt.live });
              }
              break;
            case "live_overflow":
              dispatch({ type: "LIVE_OVERFLOW", dropped: evt.dropped });
              break;
            case "settled":
              deltaBatcher.reset();
              presenceTracker.clear();
              dispatch({
                type: "SETTLED",
                settled: evt.settled ?? { state: "settled" },
              });
              onTaskMutatedRef.current();
              break;
          }
        }
      } catch (err) {
        if (controller.signal.aborted) return;
        const msg =
          err instanceof KodemaApiError
            ? `${err.status} ${err.code}: ${err.message}`
            : err instanceof Error
              ? err.message
              : "Thread stream disconnected";
        dispatch({ type: "ERROR", message: msg });
      }
    };

    void run();

    return () => {
      controller.abort();
      clearInterval(pruneTimer);
      if (deltaBatcherRef.current === deltaBatcher) {
        deltaBatcherRef.current = null;
      }
      deltaBatcher.dispose();
      presenceTracker.clear();
    };
  }, [client, projectId, threadId]);

  // Stick to bottom when new frames, deltas, or live activity arrive while near bottom
  useEffect(() => {
    if (isNearBottomRef.current) {
      scrollToBottom("auto");
    }
  }, [state.frames.length, state.deltas, state.activities, scrollToBottom]);

  const timelineItems = useMemo(
    () => foldThreadTimeline(state.frames),
    [state.frames],
  );

  // Merge live streaming deltas + live tool/command activities into unified agent blocks
  const liveAgentStreams = useMemo(() => {
    const activityList = Object.values(state.activities);
    const pairedKeys = new Set<string>();
    const combined: Array<{
      key: string;
      author: string;
      batch: DeltaBatch | null;
      activity: LiveActivityBucket | null;
    }> = [];

    for (const batch of state.deltas) {
      const batchTurnId = batch.meta?.turn_id?.trim();
      const batchExecId = batch.meta?.execution_id?.trim();
      let matched: LiveActivityBucket | null = null;
      for (const bucket of activityList) {
        if (pairedKeys.has(bucket.key)) continue;
        if (batchTurnId || bucket.turnId) {
          if (batchTurnId && bucket.turnId && batchTurnId === bucket.turnId) {
            matched = bucket;
            pairedKeys.add(bucket.key);
            break;
          }
          continue;
        }
        if (bucket.author !== batch.author) continue;
        if (batchExecId && bucket.executionId && bucket.executionId !== batchExecId) {
          continue;
        }
        matched = bucket;
        pairedKeys.add(bucket.key);
        break;
      }
      combined.push({
        key: batch.key,
        author: batch.author,
        batch,
        activity: matched,
      });
    }

    for (const bucket of activityList) {
      if (pairedKeys.has(bucket.key)) continue;
      combined.push({
        key: `act:${bucket.key}`,
        author: bucket.author,
        batch: null,
        activity: bucket,
      });
    }

    return combined;
  }, [state.deltas, state.activities]);

  // Partition active presence into online Humans and active Agents
  const partitionedPresence = useMemo(
    () => partitionPresence(state.presence),
    [state.presence],
  );

  // Build grouped `@` mention options: Agents, People, Roles
  const mentionParticipants = useMemo<MentionOption[]>(() => {
    const out: MentionOption[] = [];
    const seen = new Set<string>();
    const nonAgentSet = new Set(nonAgentServices);

    const addOption = (
      rawHandle: string,
      opts?: { allowAgentService?: boolean },
    ) => {
      const handle = rawHandle.trim();
      if (!handle || handle === "system") return;
      if (isSamePrincipal(handle, currentPrincipalId)) return;
      const key = handle.toLowerCase();
      if (seen.has(key)) return;
      const category = classifyMentionHandle(handle);
      if (category === "agents") {
        if (nonAgentSet.has(key)) return;
        if (opts?.allowAgentService === false) return;
      }
      seen.add(key);
      const display = formatAuthorDisplay(handle, currentPrincipalId);
      out.push({
        handle,
        label:
          category === "people" && display.label !== handle
            ? display.label
            : handle,
        category,
      });
    };

    for (const svc of projectServices) addOption(svc);
    for (const member of projectMembers) addOption(member);
    if (threadDetail?.initiator) {
      const rawInit = threadDetail.initiator.trim();
      if (
        rawInit &&
        rawInit.toLowerCase() !== "system" &&
        !/^(service|agent|execution)[:/]/i.test(rawInit)
      ) {
        addOption(normalizeMemberHandle(rawInit));
      }
    }
    for (const entry of state.presence) {
      if (entry.author) addOption(entry.author);
    }
    for (const frame of state.frames) {
      if (frame.author) {
        addOption(frame.author, {
          allowAgentService: frame.kind === "agent",
        });
      }
    }
    for (const role of STANDARD_ROLE_MENTIONS) addOption(role);
    for (const role of projectRoles) addOption(role);

    return out;
  }, [
    projectServices,
    nonAgentServices,
    projectMembers,
    projectRoles,
    threadDetail?.initiator,
    state.presence,
    state.frames,
    currentPrincipalId,
  ]);

  // Inline HITL data: pending inbox request & waiting question
  const pendingRequestItem = useMemo(() => {
    if (isArchived) return null;
    return (
      activeThread.inboxItems.find(
        (item) =>
          item.kind.trim().toLowerCase() === "request" &&
          Boolean(item.execution_id) &&
          Boolean(item.action_id),
      ) ?? null
    );
  }, [activeThread.inboxItems, isArchived]);

  const waitingQuestionInboxItem = useMemo(
    () =>
      activeThread.inboxItems.find(
        (item) => item.kind.trim().toLowerCase() === "waiting_thread",
      ) ?? null,
    [activeThread.inboxItems],
  );

  const activeQuestion = useMemo(() => {
    if (isArchived || effectiveState.trim().toLowerCase() !== "waiting") {
      return null;
    }
    if (threadDetail?.question) {
      return {
        questionId: threadDetail.question.question_id,
        questionVersion: threadDetail.question.version,
        lifecycleVersion: threadDetail.lifecycle_version,
        assignment: threadDetail.question.assignment,
        body: threadDetail.question.body,
        references: threadDetail.question.references ?? [],
      };
    }
    if (
      waitingQuestionInboxItem?.question_id &&
      waitingQuestionInboxItem.question &&
      waitingQuestionInboxItem.lifecycle_version
    ) {
      return {
        questionId: waitingQuestionInboxItem.question_id,
        questionVersion: waitingQuestionInboxItem.version,
        lifecycleVersion: waitingQuestionInboxItem.lifecycle_version,
        assignment: waitingQuestionInboxItem.assignment ?? "",
        body: waitingQuestionInboxItem.question,
        references: waitingQuestionInboxItem.references ?? [],
      };
    }
    return null;
  }, [isArchived, effectiveState, threadDetail, waitingQuestionInboxItem]);

  useEffect(() => {
    setInlineResolveNote("");
    setAllowStale(false);
    setInlineResolveError(null);
  }, [pendingRequestItem?.action_id, pendingRequestItem?.execution_id]);

  useEffect(() => {
    setComposerReplyMode("reply");
  }, [activeQuestion?.questionId]);

  const handleInlineResolveRequest = async (decision: RequestDecision) => {
    if (
      !pendingRequestItem ||
      !pendingRequestItem.execution_id ||
      !pendingRequestItem.action_id
    ) {
      return;
    }
    setInlineResolveBusy(true);
    setInlineResolveError(null);
    try {
      await resolveRequestAction(client, {
        executionId: pendingRequestItem.execution_id,
        actionId: pendingRequestItem.action_id,
        expectedActionVersion: pendingRequestItem.version,
        decision,
        note: inlineResolveNote,
        allowStale: Boolean(pendingRequestItem.stale && allowStale),
      });
      setInlineResolveNote("");
      setAllowStale(false);
      onTaskMutated();
      await activeThread.refresh();
    } catch (err) {
      setInlineResolveError(formatApiError(err, "Failed to resolve request"));
    } finally {
      setInlineResolveBusy(false);
    }
  };

  const [threadTurns, setThreadTurns] = useState<TurnView[]>([]);
  const [refusedTurns, setRefusedTurns] = useState<
    Array<{ frameId: string; outcome: ThreadTurnOutcome }>
  >([]);
  const [turnControlBusyId, setTurnControlBusyId] = useState<string | null>(
    null,
  );
  const [waitingRequestAction, setWaitingRequestAction] =
    useState<ExecutionAction | null>(null);

  const { active: activeTurns, terminal: terminalTurns } = useMemo(
    () => partitionThreadTurns(threadTurns),
    [threadTurns],
  );

  // Detect active execution vs waiting gate vs active agent vs idle open thread
  // for the slim 1-line Composer State Strip. `current_execution` stays populated
  // after terminal `completes_thread: false` or failed runs, so check timeline
  // state & inbox failure markers before treating it active.
  const activeExecutionId =
    threadDetail?.current_execution ?? task?.current_execution ?? null;
  const currentExecutionEntry = useMemo(() => {
    if (!activeExecutionId) return null;
    for (let i = timelineItems.length - 1; i >= 0; i -= 1) {
      const item = timelineItems[i]!;
      if (
        item.type === "execution" &&
        item.execution.executionId === activeExecutionId
      ) {
        return item.execution;
      }
    }
    return null;
  }, [activeExecutionId, timelineItems]);
  const hasFailedInbox = Boolean(
    task?.hasFailedRetryInbox ||
      activeThread.inboxItems.some(
        (item) => item.kind.trim().toLowerCase() === "failed_thread",
      ),
  );
  const isCurrentExecutionActive = Boolean(
    activeExecutionId &&
      !hasFailedInbox &&
      (!currentExecutionEntry ||
        !isTerminalExecutionState(currentExecutionEntry.status)),
  );

  // Non-approver read-only context: when the execution is paused on a request
  // gate and the caller has no inbox item to resolve it, inspect the execution
  // once to surface who it's waiting on and what subject/artifacts are under review.
  const shouldInspectWaitingGate = Boolean(
    !isArchived &&
      !pendingRequestItem &&
      activeExecutionId &&
      currentExecutionEntry?.status === "waiting",
  );

  useEffect(() => {
    if (!shouldInspectWaitingGate || !activeExecutionId) {
      setWaitingRequestAction(null);
      return;
    }
    const controller = new AbortController();

    const inspectWaiting = async () => {
      try {
        const res = await client.get("/api/v1/executions/{execution}", {
          params: { path: { execution: activeExecutionId } },
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        if (isTerminalExecutionState(res.state)) {
          setWaitingRequestAction(null);
          return;
        }
        const activeReq =
          (res.actions ?? []).find((action) => {
            const kind = action.kind.trim().toLowerCase();
            const st = action.state.trim().toLowerCase();
            return kind === "request" && (st === "running" || st === "waiting");
          }) ?? null;
        setWaitingRequestAction(activeReq);
      } catch {
        if (!controller.signal.aborted) {
          setWaitingRequestAction(null);
        }
      }
    };

    void inspectWaiting();
    return () => controller.abort();
  }, [
    client,
    shouldInspectWaitingGate,
    activeExecutionId,
    currentExecutionEntry?.eventCount,
  ]);

  const lastRunFailed = useMemo(() => {
    if (
      task?.hasFailedRetryInbox ||
      activeThread.inboxItems.some(
        (item) => item.kind.trim().toLowerCase() === "failed_thread",
      )
    ) {
      return true;
    }
    for (let i = timelineItems.length - 1; i >= 0; i -= 1) {
      const item = timelineItems[i]!;
      if (item.type === "execution") {
        const s = item.execution.status.trim().toLowerCase();
        return s === "failed" || s === "error" || s === "timed_out";
      }
    }
    return false;
  }, [task?.hasFailedRetryInbox, activeThread.inboxItems, timelineItems]);

  const canQuickRun = roleCaps
    ? lastRunFailed
      ? roleCaps.canRetryFailedRun
      : roleCaps.canStartPipeline
    : true;

  const selectedPipelineId =
    threadDetail?.selected_pipeline ?? task?.selected_pipeline ?? undefined;
  const resolvedPipelineName = selectedPipelineId
    ? pipelineNameById?.get(selectedPipelineId)
    : undefined;

  const composerStrip = useMemo(() => {
    const primaryAgent = partitionedPresence.agents[0];
    const primaryStream = liveAgentStreams[0];
    const primaryTurn =
      activeTurns.find((t) => t.state === "running") ?? activeTurns[0];
    const rawAuthor =
      primaryAgent?.author ||
      primaryStream?.author ||
      (primaryTurn?.service_id ? `service/${primaryTurn.service_id}` : undefined);
    const activeAgentLabel = rawAuthor
      ? formatAuthorDisplay(rawAuthor, currentPrincipalId).label
      : "agent";
    const activeAgentMode =
      primaryAgent?.meta?.mode ||
      primaryStream?.activity?.mode ||
      primaryStream?.batch?.meta?.mode ||
      primaryTurn?.mode ||
      primaryAgent?.status ||
      undefined;

    const runningTurnCount = activeTurns.filter(
      (t) => t.state === "running",
    ).length;

    const isWaitingGate = Boolean(
      !isArchived &&
        (pendingRequestItem ||
          waitingRequestAction ||
          (isCurrentExecutionActive &&
            currentExecutionEntry?.status === "waiting")),
    );

    const activePipelineStep = currentExecutionEntry?.steps.find(
      (s) => s.state === "running",
    )?.kind;

    return deriveComposerStrip({
      isArchived,
      effectiveState,
      activeTurnCount: activeTurns.length,
      runningTurnCount,
      activeAgentPresenceCount: partitionedPresence.agents.length,
      liveAgentStreamCount: liveAgentStreams.length,
      activeAgentLabel,
      activeAgentMode,
      isWaitingGate,
      waitingAssignment:
        pendingRequestItem?.assignment || waitingRequestAction?.assignment,
      waitingActionName: waitingRequestAction?.name,
      isCurrentExecutionActive,
      pipelineName: resolvedPipelineName,
      activePipelineStep,
      lastRunFailed,
      canQuickRun,
    });
  }, [
    partitionedPresence.agents,
    liveAgentStreams,
    activeTurns,
    currentPrincipalId,
    isArchived,
    effectiveState,
    pendingRequestItem,
    waitingRequestAction,
    isCurrentExecutionActive,
    currentExecutionEntry,
    resolvedPipelineName,
    lastRunFailed,
    canQuickRun,
  ]);

  const clearTurnLiveState = useCallback((turnId: string, serviceId?: string) => {
    const batcher = deltaBatcherRef.current;
    if (batcher) {
      resetDeltaBatcherForTurn(
        batcher,
        turnId,
        serviceId ? `service/${serviceId}` : undefined,
      );
      dispatch({
        type: "DELTAS_UPDATED",
        deltas: Array.from(batcher.snapshot().values()),
      });
    }
    dispatch({ type: "CLEAR_TURN_ACTIVITY", turnId });
  }, []);

  const turnsReqIdRef = useRef(0);
  const refreshThreadTurns = useCallback(async () => {
    const reqId = ++turnsReqIdRef.current;
    if (!threadId) {
      setThreadTurns([]);
      return;
    }
    try {
      const rawTurns = await listThreadTurns(client, threadId);
      if (reqId !== turnsReqIdRef.current) {
        return;
      }
      const turns = [...rawTurns].sort(
        (a, b) => a.admission_seq - b.admission_seq,
      );
      setThreadTurns(turns);
      const { terminal } = partitionThreadTurns(turns);
      if (terminal.length > 0) {
        const batcher = deltaBatcherRef.current;
        for (const t of terminal) {
          if (batcher) {
            resetDeltaBatcherForTurn(
              batcher,
              t.turn_id,
              t.service_id ? `service/${t.service_id}` : undefined,
            );
          }
          dispatch({ type: "CLEAR_TURN_ACTIVITY", turnId: t.turn_id });
        }
        if (batcher) {
          dispatch({
            type: "DELTAS_UPDATED",
            deltas: Array.from(batcher.snapshot().values()),
          });
        }
      }
    } catch {
      // Non-fatal: reconnect/poll will retry authoritative read.
    }
  }, [client, threadId]);

  useEffect(() => {
    turnsReqIdRef.current += 1;
    setThreadTurns([]);
    setRefusedTurns([]);
  }, [threadId]);

  useEffect(() => {
    void refreshThreadTurns();
  }, [
    refreshThreadTurns,
    state.streamStatus,
    state.frames.length,
    turnRefreshNonce,
  ]);

  const handleStopTurn = useCallback(
    async (turnId: string) => {
      setTurnControlBusyId(turnId);
      setComposerNotice(null);
      try {
        await cancelTurn(client, turnId, "stopped by user");
        clearTurnLiveState(turnId);
        await refreshThreadTurns();
      } catch (err) {
        setComposerNotice({
          tone: "error",
          message: formatApiError(err, "Failed to stop agent turn"),
        });
      } finally {
        setTurnControlBusyId(null);
      }
    },
    [client, clearTurnLiveState, refreshThreadTurns],
  );

  const handlePauseTurn = useCallback(
    async (turnId: string, reason?: string) => {
      setTurnControlBusyId(turnId);
      setComposerNotice(null);
      try {
        await controlTurn(client, turnId, "pause", reason);
        await refreshThreadTurns();
      } catch (err) {
        setComposerNotice({
          tone: "error",
          message: formatApiError(err, "Failed to pause agent turn"),
        });
      } finally {
        setTurnControlBusyId(null);
      }
    },
    [client, refreshThreadTurns],
  );

  const publishOptimisticFrame = useCallback(
    async (
      optFrame: ThreadDisplayFrame,
      parsed: ParsedComposerSubmission,
    ) => {
      if (!projectId || !threadId) return;
      try {
        const ack = await postThreadFrame(
          client,
          projectId,
          threadId,
          buildThreadPublishInput(optFrame.id, parsed),
        );
        const frameId = ack.id || optFrame.id;
        if (ack.seq && ack.seq > 0) {
          dispatch({
            type: "OPTIMISTIC_COMMITTED",
            id: frameId,
            seq: ack.seq,
            ts: ack.ts,
          });
        } else if (ack.delivery_status === "pending") {
          dispatch({
            type: "OPTIMISTIC_PENDING_DELIVERY",
            id: frameId,
            ts: ack.ts,
          });
        }

        const turns = ack.turns ?? [];
        const queued = turns.filter((t) => t.status === "queued");
        const refused = turns.filter((t) => t.status !== "queued");

        if (refused.length > 0) {
          setRefusedTurns((prev) => [
            ...prev.filter((item) => item.frameId !== frameId).slice(-10),
            ...refused.map((outcome) => ({ frameId, outcome })),
          ]);
        }

        if (ack.delivery_status === "pending") {
          const refusedSuffix =
            refused.length > 0
              ? ` Refused: ${refused
                  .map(
                    (r) =>
                      `@${r.service_id}: ${r.status}${r.reason ? ` (${r.reason})` : ""}`,
                  )
                  .join("; ")}.`
              : "";
          setComposerNotice({
            tone: refused.length > 0 ? "warning" : "info",
            message: `Message accepted and queued for room delivery (pending broker confirmation).${refusedSuffix}`,
          });
        } else if (refused.length > 0) {
          const details = refused
            .map(
              (r) =>
                `@${r.service_id}: ${r.status}${r.reason ? ` (${r.reason})` : ""}`,
            )
            .join("; ");
          setComposerNotice({
            tone: refused.some((r) => r.status === "denied")
              ? "warning"
              : "info",
            message:
              queued.length > 0
                ? `Queued ${queued.length} agent(s); refused ${details}`
                : `Agent invocation refused: ${details}`,
          });
        } else if (queued.length > 0) {
          setComposerNotice(null);
        }

        if (turns.length > 0) {
          void refreshThreadTurns();
        }
      } catch (err) {
        const msg = formatApiError(err, "Failed to publish frame");
        dispatch({
          type: "OPTIMISTIC_FAILED",
          id: optFrame.id,
          errorMessage: msg,
        });
      }
    },
    [client, projectId, threadId, refreshThreadTurns],
  );

  const isReplyingToQuestion = Boolean(
    activeQuestion && composerReplyMode === "reply",
  );

  const handleComposerSend = useCallback(
    async (parsed: ParsedComposerSubmission): Promise<boolean | void> => {
      if (!projectId || !threadId) return false;
      revertTypingToViewing();
      setComposerNotice(null);

      // Handle `/ask @<assignee> <question>` via `thread.ask`
      if (parsed.ask) {
        const lifecycleVersion =
          threadDetail?.lifecycle_version ?? task?.lifecycle_version;
        if (lifecycleVersion === undefined) {
          setComposerNotice({
            tone: "error",
            message: "Thread metadata is still loading; try /ask again.",
          });
          return false;
        }
        try {
          await askThreadQuestion(client, {
            threadId,
            expectedLifecycleVersion: lifecycleVersion,
            assignment: parsed.ask.assignment,
            question: parsed.ask.question,
          });
          onTaskMutated();
          await activeThread.refresh();
          scrollToBottom("smooth");
          return true;
        } catch (err) {
          setComposerNotice({
            tone: "error",
            message: formatApiError(err, "Failed to post question"),
          });
          return false;
        }
      }

      // Handle waiting-question Reply & Reopen mode (plain reply -> `thread.reply`)
      if (
        isReplyingToQuestion &&
        activeQuestion &&
        parsed.kind === "chat" &&
        !parsed.meta
      ) {
        try {
          await replyToThreadQuestion(client, {
            threadId,
            expectedLifecycleVersion: activeQuestion.lifecycleVersion,
            questionId: activeQuestion.questionId,
            expectedQuestionVersion: activeQuestion.questionVersion,
            answer: parsed.body,
          });
          onTaskMutated();
          await activeThread.refresh();
          scrollToBottom("smooth");
          return true;
        } catch (err) {
          setComposerNotice({
            tone: "error",
            message: formatApiError(err, "Failed to submit reply"),
          });
          return false;
        }
      }

      // Handle targeted /steer and /pause via explicit turn.control (never untrusted meta.intent).
      const controlIntent = parsed.meta?.intent?.trim().toLowerCase();
      if (controlIntent === "steer" || controlIntent === "pause") {
        const resolution = resolveControlTurnTarget(
          activeTurns,
          controlIntent,
          parsed.mentions,
        );
        if (resolution.kind === "ambiguous_mentions") {
          setComposerNotice({
            tone: "warning",
            message: `Multiple agents mentioned (${resolution.services.map((s) => `@${s}`).join(", ")}); specify exactly one @service/<id> to ${controlIntent}.`,
          });
          return false;
        }
        if (resolution.kind === "none") {
          setComposerNotice({
            tone: "info",
            message: resolution.targetService
              ? `No active turn found for @${resolution.targetService} to ${controlIntent}.`
              : `No active turn found to ${controlIntent}.`,
          });
          return false;
        }
        if (resolution.kind === "ambiguous_turns") {
          setComposerNotice({
            tone: "warning",
            message: `Multiple active turns (${resolution.candidates.map((t) => `@${t.service_id} (${t.turn_id.slice(0, 10)})`).join(", ")}); mention @service/<id> or use per-turn controls below to ${controlIntent} one.`,
          });
          return false;
        }
        const targetTurn = resolution.turn;
        try {
          await controlTurn(
            client,
            targetTurn.turn_id,
            controlIntent,
            parsed.body,
          );
          await refreshThreadTurns();
          setComposerNotice({
            tone: "info",
            message:
              controlIntent === "steer"
                ? `Steered @${targetTurn.service_id}.`
                : `Paused @${targetTurn.service_id}.`,
          });
          return true;
        } catch (err) {
          setComposerNotice({
            tone: "error",
            message: formatApiError(
              err,
              `Failed to ${controlIntent} agent turn`,
            ),
          });
          return false;
        }
      }

      // /implement and /fix require explicit governed pipeline admission, never chat frame smuggling.
      const requestedMode = parsed.meta?.mode?.trim().toLowerCase();
      if (requestedMode === "implement" || requestedMode === "fix") {
        if (onOpenPipelineRun) {
          onOpenPipelineRun();
        }
        setComposerNotice({
          tone: "info",
          message: `/${requestedMode} requires explicit pipeline admission; select a project pipeline to start a governed run.`,
        });
        return false;
      }

      const optimistic = createOptimisticFrame({
        author: currentPrincipalId || "you",
        kind: parsed.kind,
        body: parsed.body,
        ...(parsed.mentions.length > 0 ? { mentions: parsed.mentions } : {}),
        ...(parsed.meta ? { meta: parsed.meta } : {}),
      });
      dispatch({ type: "OPTIMISTIC_ADD", frame: optimistic });
      scrollToBottom("smooth");
      void publishOptimisticFrame(optimistic, parsed);
      return true;
    },
    [
      projectId,
      threadId,
      revertTypingToViewing,
      threadDetail?.lifecycle_version,
      task?.lifecycle_version,
      client,
      onTaskMutated,
      activeThread,
      scrollToBottom,
      isReplyingToQuestion,
      activeQuestion,
      activeTurns,
      refreshThreadTurns,
      onOpenPipelineRun,
      currentPrincipalId,
      publishOptimisticFrame,
    ],
  );

  const handleQuickPause = useCallback(() => {
    const resolution = resolveQuickPauseTarget(activeTurns);
    if (resolution.kind === "resolved") {
      void handlePauseTurn(resolution.turn.turn_id, "paused by user");
      return;
    }
    if (resolution.kind === "ambiguous") {
      setComposerNotice({
        tone: "warning",
        message: `Multiple agent turns are running (${resolution.running.map((t) => `@${t.service_id}`).join(", ")}); use the per-turn Pause button below or type /pause @<service> to target one.`,
      });
      return;
    }
    setComposerNotice({
      tone: "info",
      message: "No running agent turn to pause.",
    });
  }, [activeTurns, handlePauseTurn]);

  const handleQuickRun = useCallback(async () => {
    if (!threadId) return;
    const selectedPipeline =
      threadDetail?.selected_pipeline ?? task?.selected_pipeline;
    if (lastRunFailed && selectedPipeline && threadDetail) {
      setQuickRunBusy(true);
      setComposerNotice(null);
      try {
        await client.post("/api/v1/threads/{thread}/start", {
          params: { path: { thread: threadId } },
          body: {
            expected_version: threadDetail.lifecycle_version,
            input: {
              pipeline_id: selectedPipeline,
              ...(threadDetail.inputs &&
              Object.keys(threadDetail.inputs).length > 0
                ? { inputs: threadDetail.inputs }
                : {}),
            },
          },
        });
        onTaskMutated();
        await activeThread.refresh();
      } catch (err) {
        setComposerNotice({
          tone: "error",
          message: formatApiError(err, "Failed to retry pipeline"),
        });
      } finally {
        setQuickRunBusy(false);
      }
      return;
    }
    onOpenPipelineRun?.();
  }, [
    threadId,
    threadDetail,
    task?.selected_pipeline,
    lastRunFailed,
    client,
    onTaskMutated,
    activeThread,
    onOpenPipelineRun,
  ]);

  const handleRetryOptimistic = useCallback(
    (frame: ThreadDisplayFrame) => {
      dispatch({ type: "OPTIMISTIC_RETRY", id: frame.id });
      void publishOptimisticFrame(frame, {
        kind: frame.kind,
        body: frame.body ?? "",
        mentions: frame.mentions ?? [],
        meta: frame.meta,
      });
    },
    [publishOptimisticFrame],
  );

  const handleDismissOptimistic = useCallback((frameId: string) => {
    dispatch({ type: "OPTIMISTIC_DISMISS", id: frameId });
  }, []);

  const typingParticipants = useMemo(
    () =>
      state.presence.filter(
        (p) =>
          !isSamePrincipal(p.author, currentPrincipalId) &&
          (p.status?.toLowerCase() === "typing" ||
            p.meta?.status?.toLowerCase() === "typing"),
      ),
    [state.presence, currentPrincipalId],
  );

  const archivedArchiveRef = state.settledInfo?.archive_ref;
  const parsedArchiveRef = archivedArchiveRef
    ? parseKvUri(archivedArchiveRef)
    : null;
  const archivedReason = isArchived
    ? `This thread is settled (${effectiveState}) and locked in read-only mode.`
    : null;

  const parentId = task?.parent_id ?? threadDetail?.parent_id ?? null;
  const briefMetadataEntries = useMemo(
    () =>
      threadDetail?.metadata ? Object.entries(threadDetail.metadata) : [],
    [threadDetail?.metadata],
  );
  const hasBrief = Boolean(
    threadDetail &&
      (threadDetail.description?.trim() || briefMetadataEntries.length > 0),
  );

  if (!projectId || !task) {
    if (connected === false) {
      return (
        <main className="flex min-w-0 flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
          <div className="flex size-10 items-center justify-center rounded-[3px] border border-border bg-card text-muted-foreground">
            <LogIn className="size-4" />
          </div>
          <h2 className="text-sm font-medium tracking-tight">
            Welcome to Kodema
          </h2>
          <p className="max-w-xs text-xs leading-relaxed text-muted-foreground">
            Connect to your Kodema control plane and sign in to browse projects,
            threads, and pipeline runs.
          </p>
          {onOpenSettings && (
            <Button
              type="button"
              size="sm"
              className="mt-1"
              onClick={onOpenSettings}
            >
              <LogIn className="size-3.5" />
              Connect &amp; Sign In
            </Button>
          )}
        </main>
      );
    }
    return (
      <main className="flex min-w-0 flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
        <div className="flex size-10 items-center justify-center rounded-[3px] border border-border bg-card text-muted-foreground">
          <MessageSquareText className="size-4" />
        </div>
        <h2 className="text-sm font-medium tracking-tight">
          No thread selected
        </h2>
        <p className="max-w-xs text-xs leading-relaxed text-muted-foreground">
          Select a thread from the sidebar or create a new one.
        </p>
      </main>
    );
  }

  return (
    <main className="flex min-w-0 flex-1 flex-col bg-background">
      {/* Thread Header (h-10 aligned with Sidebar & Inspector) */}
      <div className="flex h-10 shrink-0 items-center justify-between gap-2 border-b border-border px-4">
        <div className="flex min-w-0 items-center gap-2">
          {parentId && onNavigateToThread && (
            <button
              type="button"
              title={`Parent thread: ${parentId}`}
              onClick={() => onNavigateToThread(parentId)}
              className="inline-flex shrink-0 items-center gap-1 rounded-[2px] border border-border/80 bg-muted/30 px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer"
            >
              <ArrowUp className="size-2.5" />
              Parent
            </button>
          )}
          <Hash className="size-3.5 shrink-0 text-muted-foreground" />
          <h1 className="truncate text-xs font-semibold tracking-tight">
            {task.title}
          </h1>
          <Badge variant={taskStateBadgeVariant(effectiveState)}>
            {effectiveState}
          </Badge>
        </div>

        <div className="flex shrink-0 items-center gap-2">
          {/* Multiplayer Presence Strip: Online Humans + Active Agents */}
          {partitionedPresence.humans.length > 0 && (
            <div className="flex items-center gap-1" aria-label="Online humans">
              {partitionedPresence.humans.slice(0, 4).map((p) => {
                const display = formatAuthorDisplay(p.author, currentPrincipalId);
                const isTyping =
                  p.status?.toLowerCase() === "typing" ||
                  p.meta?.status?.toLowerCase() === "typing";
                return (
                  <span
                    key={p.author}
                    title={`${display.label}${p.status ? ` (${p.status})` : ""}`}
                    className={cn(
                      "relative inline-flex size-5 items-center justify-center rounded-[3px] border text-[9px] font-semibold",
                      colorClassForAuthor(p.author),
                    )}
                  >
                    {display.isOpaqueId ? (
                      <User className="size-3" />
                    ) : (
                      display.initials
                    )}
                    {isTyping && (
                      <span className="absolute -right-0.5 -bottom-0.5 size-1.5 rounded-full bg-emerald-400" />
                    )}
                  </span>
                );
              })}
              {partitionedPresence.humans.length > 4 && (
                <span className="font-mono text-[10px] text-muted-foreground">
                  +{partitionedPresence.humans.length - 4}
                </span>
              )}
            </div>
          )}

          {partitionedPresence.agents.length > 0 && (
            <div className="flex items-center gap-1" aria-label="Active agents">
              {partitionedPresence.agents.slice(0, 2).map((p) => {
                const display = formatAuthorDisplay(p.author, currentPrincipalId);
                const qualifier = p.meta?.mode || p.status;
                return (
                  <span
                    key={p.author}
                    title={`${display.title}${qualifier ? ` (${qualifier})` : ""}`}
                    className="inline-flex items-center gap-1 rounded-[2px] border border-emerald-500/30 bg-emerald-500/10 px-1.5 py-0.5 font-mono text-[10px] text-emerald-300"
                  >
                    <Bot className="size-3 shrink-0" />
                    <span className="max-w-24 truncate">{display.label}</span>
                    {qualifier && (
                      <span className="text-emerald-200/75">· {qualifier}</span>
                    )}
                  </span>
                );
              })}
              {partitionedPresence.agents.length > 2 && (
                <span className="font-mono text-[10px] text-emerald-300">
                  +{partitionedPresence.agents.length - 2}
                </span>
              )}
            </div>
          )}

          {onCreateSubthread && (
            <button
              type="button"
              disabled={Boolean(roleCaps && !roleCaps.canCreateThread)}
              onClick={() => onCreateSubthread(task.thread_id, task.title)}
              title={
                roleCaps && !roleCaps.canCreateThread
                  ? "Requires engineer or admin role"
                  : "Create a sub-thread under this thread"
              }
              className="inline-flex items-center gap-1 rounded-[2px] border border-border/80 bg-transparent px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer disabled:cursor-not-allowed disabled:opacity-45 disabled:hover:bg-transparent disabled:hover:text-muted-foreground"
            >
              <GitBranchPlus className="size-3" />
              <span className="hidden sm:inline">+ Sub-thread</span>
            </button>
          )}

          {/* Stream Status */}
          {state.streamStatus === "live" ? (
            <span className="inline-flex items-center gap-1.5 font-mono text-[10px] text-muted-foreground">
              <span className="size-1.5 rounded-full bg-emerald-400" />
              live
            </span>
          ) : state.streamStatus === "settled" ? (
            <Badge variant="secondary">
              <Archive className="size-2.5" />
              archived
            </Badge>
          ) : state.streamStatus === "reconnecting" ||
            state.streamStatus === "connecting" ||
            state.streamStatus === "replaying" ? (
            <span className="inline-flex items-center gap-1.5 font-mono text-[10px] text-amber-300">
              <RefreshCw className="size-2.5 animate-spin" />
              {state.streamStatus === "reconnecting"
                ? `retry #${state.reconnectAttempt}`
                : state.streamStatus === "replaying"
                  ? "replaying"
                  : "connecting"}
            </span>
          ) : state.streamStatus === "error" ? (
            <Badge variant="destructive">disconnected</Badge>
          ) : null}
        </div>
      </div>

      {/* Subtle Non-Blocking Overflow Notice */}
      {state.overflowDropped > 0 && (
        <div className="flex items-center justify-between gap-2 border-b border-amber-500/25 bg-amber-500/10 px-4 py-1.5 text-xs text-amber-200">
          <div className="flex items-center gap-2">
            <AlertTriangle className="size-3.5 shrink-0" />
            <span>
              {state.overflowDropped} ephemeral live delta/presence pulse
              {state.overflowDropped === 1 ? "" : "s"} dropped due to slow
              connection. Committed frames remain complete.
            </span>
          </div>
          <button
            type="button"
            aria-label="Dismiss overflow notice"
            onClick={() => dispatch({ type: "DISMISS_OVERFLOW" })}
            className="rounded p-0.5 hover:bg-amber-500/20 cursor-pointer"
          >
            <X className="size-3.5" />
          </button>
        </div>
      )}

      {/* Settled / Archived Banner */}
      {state.settledInfo && (
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-muted/40 px-4 py-2 text-xs">
          <div className="flex items-center gap-2 text-muted-foreground">
            <Archive className="size-4 text-amber-400" />
            <span>
              Thread settled in state{" "}
              <span className="font-mono font-medium text-foreground">
                {state.settledInfo.state ?? "settled"}
              </span>
              {state.settledInfo.last_seq !== undefined && (
                <> (final seq #{state.settledInfo.last_seq})</>
              )}
              .
            </span>
          </div>
          {archivedArchiveRef &&
            (parsedArchiveRef ? (
              <Button
                type="button"
                size="sm"
                variant="outline"
                className="h-6 px-2 font-mono text-[11px]"
                onClick={() => onSelectKvRef(parsedArchiveRef.uri)}
              >
                <FileCode2 className="size-3" />
                {parsedArchiveRef.shortLabel}
              </Button>
            ) : (
              <Badge variant="outline" className="font-mono text-[10px]">
                archive: {archivedArchiveRef}
              </Badge>
            ))}
        </div>
      )}

      {/* Message Stream */}
      <div className="relative flex min-h-0 flex-1 flex-col">
        <ScrollArea
          className="flex-1"
          viewportRef={viewportRef}
          onViewportScroll={handleViewportScroll}
        >
          <div className="mx-auto flex w-full max-w-4xl flex-col gap-1 px-4 py-4">
            {state.error && (
              <div className="mb-2 rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 font-mono text-xs text-destructive-foreground">
                {state.error}
              </div>
            )}

            {/* Collapsible Thread Brief (above frame #1) */}
            {hasBrief && threadDetail && (
              <div className="mb-2 rounded-[2px] border border-border bg-card/60">
                <button
                  type="button"
                  data-testid="thread-brief-toggle"
                  aria-expanded={briefExpanded}
                  onClick={() => setBriefExpanded((prev) => !prev)}
                  className="flex w-full items-center justify-between gap-2 px-3 py-1.5 text-left text-xs transition-colors hover:bg-accent/40 cursor-pointer"
                >
                  <div className="flex min-w-0 flex-1 items-center gap-2">
                    {briefExpanded ? (
                      <ChevronDown className="size-3.5 shrink-0 text-muted-foreground" />
                    ) : (
                      <ChevronRight className="size-3.5 shrink-0 text-muted-foreground" />
                    )}
                    <span className="shrink-0 font-semibold tracking-tight text-foreground">
                      Brief
                    </span>
                    {threadDetail.selected_pipeline && (
                      <Badge
                        variant="outline"
                        title={threadDetail.selected_pipeline}
                        className="max-w-[60%] min-w-0 truncate px-1.5 py-0 font-mono text-[10px]"
                      >
                        <span className="truncate">
                          {pipelineNameById?.get(
                            threadDetail.selected_pipeline,
                          ) ?? threadDetail.selected_pipeline}
                        </span>
                      </Badge>
                    )}
                  </div>
                  <span className="shrink-0 font-mono text-[10px] text-muted-foreground">
                    {briefExpanded ? "Collapse" : "Expand"}
                  </span>
                </button>
                {briefExpanded && (
                  <div className="space-y-2 border-t border-border/60 px-3 py-2.5">
                    {threadDetail.description?.trim() && (
                      <MarkdownBody
                        text={threadDetail.description}
                        onSelectKvRef={onSelectKvRef}
                        className="text-xs"
                      />
                    )}
                    {briefMetadataEntries.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {briefMetadataEntries.map(([k, v]) => (
                          <span
                            key={k}
                            className="inline-flex items-center gap-1 rounded-[2px] border border-border/70 bg-muted/30 px-1.5 py-0.5 font-mono text-[10px]"
                          >
                            <span className="text-muted-foreground">{k}:</span>
                            <span className="text-foreground">{v}</span>
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                )}
              </div>
            )}

            {state.frames.length === 0 && liveAgentStreams.length === 0 ? (
              <div className="flex flex-col items-center justify-center gap-2 py-16 text-center text-xs text-muted-foreground">
                {state.streamStatus === "connecting" ||
                state.streamStatus === "replaying" ? (
                  <>
                    <RefreshCw className="size-5 animate-spin" />
                    <span>Loading thread history…</span>
                  </>
                ) : (
                  <>
                    <MessageSquareText className="size-5 opacity-60" />
                    <span>
                      No messages yet. Start the conversation or steer an agent
                      below.
                    </span>
                  </>
                )}
              </div>
            ) : (
              timelineItems.map((item) =>
                item.type === "execution" ? (
                  <ExecutionRunCard
                    key={`exec:${item.execution.executionId}`}
                    client={client}
                    execution={item.execution}
                    onSelectKvRef={onSelectKvRef}
                  />
                ) : (
                  <ThreadFrameRow
                    key={item.frame.id}
                    frame={item.frame}
                    client={client}
                    projectId={projectId}
                    currentPrincipalId={currentPrincipalId}
                    onSelectKvRef={onSelectKvRef}
                    onRetryOptimistic={handleRetryOptimistic}
                    onDismissOptimistic={handleDismissOptimistic}
                  />
                ),
              )
            )}

            {/* Live Streaming Agent Token Deltas + Folded Live Tool/Command Activity */}
            {liveAgentStreams.map(({ key, author, batch, activity }) => {
              const deltaAuthor = formatAuthorDisplay(
                author,
                currentPrincipalId,
              );
              const activitySummary = activity
                ? summarizeActivitySteps(activity.steps)
                : null;
              const isStepsCollapsed = Boolean(collapsedActivityKeys[key]);
              const streamMode = activity?.mode || batch?.meta?.mode;
              return (
                <div
                  key={key}
                  className="flex gap-3 rounded-[2px] border border-border border-l-2 border-l-emerald-400 bg-card/70 px-2.5 py-2"
                >
                  <div className="mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-[3px] border border-emerald-500/30 bg-emerald-500/10 text-emerald-400">
                    <Bot className="size-3.5 animate-pulse" />
                  </div>
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <span
                        className="text-xs font-semibold text-foreground"
                        title={deltaAuthor.title}
                      >
                        {deltaAuthor.label}
                      </span>
                      <Badge variant="success" className="px-1.5 py-0 text-[10px]">
                        {batch?.text ? "streaming…" : "working…"}
                      </Badge>
                      {streamMode && (
                        <Badge
                          variant="outline"
                          className="px-1.5 py-0 font-mono text-[10px]"
                        >
                          {streamMode}
                        </Badge>
                      )}
                    </div>

                    {activity && activity.steps.length > 0 && activitySummary && (
                      <div className="mt-1.5">
                        <button
                          type="button"
                          onClick={() =>
                            setCollapsedActivityKeys((prev) => ({
                              ...prev,
                              [key]: !prev[key],
                            }))
                          }
                          className="inline-flex items-center gap-1.5 rounded-[2px] border border-border/70 bg-muted/30 px-2 py-0.5 font-mono text-[11px] text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer"
                        >
                          {isStepsCollapsed ? (
                            <ChevronRight className="size-3 shrink-0" />
                          ) : (
                            <ChevronDown className="size-3 shrink-0" />
                          )}
                          <span>{activitySummary.label}</span>
                        </button>

                        {!isStepsCollapsed && (
                          <div className="mt-1.5 max-h-40 space-y-1 overflow-auto rounded-[2px] border border-border/60 bg-background/70 px-2.5 py-1.5 font-mono text-[11px]">
                            {activity.steps.map((step) => {
                              const st = step.status.toLowerCase();
                              const isErr = st === "error" || step.phase === "error";
                              const isRunning = st === "running";
                              const isOk = st === "ok";
                              return (
                                <div
                                  key={step.id}
                                  className="flex items-start gap-1.5"
                                >
                                  {isRunning ? (
                                    <Loader2 className="mt-0.5 size-3 shrink-0 animate-spin text-amber-400" />
                                  ) : isErr ? (
                                    <XCircle className="mt-0.5 size-3 shrink-0 text-rose-400" />
                                  ) : isOk ? (
                                    <CheckCircle2 className="mt-0.5 size-3 shrink-0 text-emerald-400" />
                                  ) : (
                                    <Terminal className="mt-0.5 size-3 shrink-0 text-muted-foreground" />
                                  )}
                                  <span className="shrink-0 font-semibold text-foreground/90">
                                    {step.tool || step.phase}
                                  </span>
                                  {step.detail && (
                                    <span className="min-w-0 truncate text-muted-foreground">
                                      {step.detail}
                                    </span>
                                  )}
                                </div>
                              );
                            })}
                          </div>
                        )}
                      </div>
                    )}

                    {batch && batch.text && (
                      <div className="mt-1">
                        <MarkdownBody
                          text={batch.text}
                          onSelectKvRef={onSelectKvRef}
                        />
                        <span className="ml-0.5 inline-block h-3.5 w-1.5 animate-pulse bg-emerald-400 align-middle" />
                      </div>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </ScrollArea>

        {/* Jump to latest floating pill */}
        {!isNearBottom && (
          <div className="pointer-events-none absolute right-0 bottom-3 left-0 flex justify-center">
            <Button
              type="button"
              size="sm"
              className="pointer-events-auto rounded-full shadow-lg"
              onClick={() => scrollToBottom("smooth")}
            >
              <ArrowDown className="size-3.5" />
              {unreadBelowCount > 0
                ? `${unreadBelowCount} new message${unreadBelowCount === 1 ? "" : "s"}`
                : "Jump to latest"}
            </Button>
          </div>
        )}
      </div>

      {/* Typing presence indicator */}
      {typingParticipants.length > 0 && (
        <div className="flex items-center gap-2 border-t border-border/50 bg-card/20 px-4 py-1 text-[11px] text-muted-foreground">
          <span className="inline-flex gap-0.5">
            <span className="size-1.5 animate-bounce rounded-full bg-emerald-400 [animation-delay:0ms]" />
            <span className="size-1.5 animate-bounce rounded-full bg-emerald-400 [animation-delay:150ms]" />
            <span className="size-1.5 animate-bounce rounded-full bg-emerald-400 [animation-delay:300ms]" />
          </span>
          <span>
            {typingParticipants
              .map((p) => formatAuthorDisplay(p.author, currentPrincipalId).label)
              .join(", ")}{" "}
            {typingParticipants.length === 1 ? "is" : "are"} typing…
          </span>
        </div>
      )}

      {/* Inline Human-in-the-Loop Strip: Pending Request Gate */}
      {pendingRequestItem && (
        <div className="space-y-2 border-t border-amber-500/35 bg-amber-500/10 px-4 py-2.5 text-xs">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2 text-amber-200">
              <Gavel className="size-3.5 shrink-0 text-amber-400" />
              <span className="font-semibold">Approval Required</span>
              {pendingRequestItem.assignment && (
                <Badge variant="warning" className="font-mono text-[10px]">
                  {pendingRequestItem.assignment}
                </Badge>
              )}
            </div>
            {pendingRequestItem.action_id && (
              <span
                className="shrink-0 font-mono text-[10px] text-muted-foreground"
                title={pendingRequestItem.action_id}
              >
                {shortActionId(pendingRequestItem.action_id)}
              </span>
            )}
          </div>

          {pendingRequestItem.subject?.fields &&
            pendingRequestItem.subject.fields.length > 0 && (
              <div className="flex flex-wrap gap-1.5">
                {pendingRequestItem.subject.fields.map((field) => {
                  const parsedKv = parseKvUri(field.value);
                  return (
                    <span
                      key={field.name}
                      className="inline-flex items-center gap-1 rounded-[2px] border border-amber-500/25 bg-background/60 px-2 py-0.5 font-mono text-[11px]"
                    >
                      <span className="text-muted-foreground">
                        {field.name}:
                      </span>
                      {parsedKv ? (
                        <button
                          type="button"
                          onClick={() => onSelectKvRef(parsedKv.uri)}
                          className="inline-flex items-center gap-1 text-sky-300 hover:underline cursor-pointer"
                        >
                          <FileCode2 className="size-3" />
                          {parsedKv.shortLabel}
                        </button>
                      ) : (
                        <span className="max-w-52 truncate text-foreground">
                          {field.value}
                        </span>
                      )}
                    </span>
                  );
                })}
              </div>
            )}

          {pendingRequestItem.stale && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-[2px] border border-rose-500/40 bg-rose-500/15 px-2.5 py-1.5 text-[11px] text-rose-200">
              <div className="flex items-center gap-1.5">
                <AlertTriangle className="size-3.5 shrink-0 text-rose-300" />
                <span>
                  Stale:{" "}
                  {pendingRequestItem.stale_reason ||
                    "Target ref changed after this approval was staged."}
                  {pendingRequestItem.current_ref_commit && (
                    <>
                      {" "}
                      (current ref{" "}
                      <code className="font-mono">
                        {pendingRequestItem.current_ref_commit.slice(0, 12)}
                      </code>
                      )
                    </>
                  )}
                </span>
              </div>
              <label className="inline-flex shrink-0 items-center gap-1.5 font-mono text-[10px] text-rose-100 cursor-pointer">
                <input
                  type="checkbox"
                  checked={allowStale}
                  onChange={(e) => setAllowStale(e.target.checked)}
                  disabled={inlineResolveBusy}
                  className="accent-rose-400"
                />
                Allow stale
              </label>
            </div>
          )}

          <div className="flex flex-wrap items-center gap-1.5">
            <Input
              value={inlineResolveNote}
              onChange={(e) => setInlineResolveNote(e.target.value)}
              placeholder="Optional approval / revision note…"
              className="h-7 min-w-44 flex-1 bg-background/80 text-xs"
              disabled={inlineResolveBusy}
            />
            <Button
              type="button"
              size="sm"
              variant="default"
              className="h-7 px-2.5 text-[11px]"
              disabled={
                inlineResolveBusy ||
                (Boolean(pendingRequestItem.stale) && !allowStale)
              }
              title={
                pendingRequestItem.stale && !allowStale
                  ? "Check 'Allow stale' to approve a stale request"
                  : undefined
              }
              onClick={() => void handleInlineResolveRequest("pass")}
            >
              <CheckCircle2 className="size-3" />
              Approve
            </Button>
            <Button
              type="button"
              size="sm"
              variant="secondary"
              className="h-7 px-2.5 text-[11px]"
              disabled={inlineResolveBusy}
              onClick={() => void handleInlineResolveRequest("revise")}
            >
              <RotateCcw className="size-3" />
              Revise
            </Button>
            <Button
              type="button"
              size="sm"
              variant="destructive"
              className="h-7 px-2.5 text-[11px]"
              disabled={inlineResolveBusy}
              onClick={() => void handleInlineResolveRequest("fail")}
            >
              <XCircle className="size-3" />
              Reject
            </Button>
          </div>

          {inlineResolveError && (
            <div className="font-mono text-[11px] text-rose-300">
              {inlineResolveError}
            </div>
          )}
        </div>
      )}

      {/* Read-only Approval Context Strip for Non-Approvers */}
      {!pendingRequestItem && waitingRequestAction && (
        <div
          data-testid="waiting-approval-readonly-banner"
          className="space-y-2 border-t border-amber-500/25 bg-amber-500/5 px-4 py-2.5 text-xs"
        >
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 items-center gap-2 text-amber-200/90">
              <Lock className="size-3.5 shrink-0 text-amber-400" />
              <span className="font-semibold">
                {waitingRequestAction.assignment
                  ? `Waiting on ${waitingRequestAction.assignment} approval`
                  : "Waiting on approval"}
              </span>
              {waitingRequestAction.assignment && (
                <Badge variant="warning" className="font-mono text-[10px]">
                  {waitingRequestAction.assignment}
                </Badge>
              )}
            </div>
            {(waitingRequestAction.name || waitingRequestAction.action_id) && (
              <span
                className="shrink-0 font-mono text-[10px] text-muted-foreground"
                title={waitingRequestAction.action_id}
              >
                {waitingRequestAction.name ||
                  shortActionId(waitingRequestAction.action_id)}
              </span>
            )}
          </div>

          {waitingRequestAction.subject?.fields &&
            waitingRequestAction.subject.fields.length > 0 && (
              <div className="flex flex-wrap gap-1.5">
                {waitingRequestAction.subject.fields.map((field) => {
                  const parsedKv = parseKvUri(field.value);
                  return (
                    <span
                      key={field.name}
                      className="inline-flex items-center gap-1 rounded-[2px] border border-amber-500/20 bg-background/60 px-2 py-0.5 font-mono text-[11px]"
                    >
                      <span className="text-muted-foreground">
                        {field.name}:
                      </span>
                      {parsedKv ? (
                        <button
                          type="button"
                          onClick={() => onSelectKvRef(parsedKv.uri)}
                          className="inline-flex items-center gap-1 text-sky-300 hover:underline cursor-pointer"
                        >
                          <FileCode2 className="size-3" />
                          {parsedKv.shortLabel}
                        </button>
                      ) : (
                        <span className="max-w-52 truncate text-foreground">
                          {field.value}
                        </span>
                      )}
                    </span>
                  );
                })}
              </div>
            )}

          <p className="text-[11px] text-muted-foreground">
            {waitingRequestAction.assignment
              ? `Only members holding ${waitingRequestAction.assignment} can approve, revise, or reject this step.`
              : "Only authorized approvers can approve, revise, or reject this step."}
          </p>
        </div>
      )}

      {/* Inline Human-in-the-Loop Strip: Waiting Question */}
      {activeQuestion && (
        <div className="space-y-1.5 border-t border-amber-500/30 bg-amber-500/10 px-4 py-2 text-xs">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex min-w-0 items-center gap-2 text-amber-200">
              <HelpCircle className="size-3.5 shrink-0 text-amber-400" />
              <span className="font-semibold">Waiting for Reply</span>
              {activeQuestion.assignment && (
                <Badge variant="warning" className="font-mono text-[10px]">
                  {activeQuestion.assignment}
                </Badge>
              )}
            </div>
            <div className="inline-flex items-center gap-0.5 rounded-[2px] border border-amber-500/30 bg-background/60 p-0.5 font-mono text-[10px]">
              <button
                type="button"
                onClick={() => setComposerReplyMode("reply")}
                className={cn(
                  "rounded-[2px] px-2 py-0.5 transition-colors cursor-pointer",
                  composerReplyMode === "reply"
                    ? "bg-amber-500/25 text-amber-100"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                Reply &amp; Reopen
              </button>
              <button
                type="button"
                onClick={() => setComposerReplyMode("chat")}
                className={cn(
                  "rounded-[2px] px-2 py-0.5 transition-colors cursor-pointer",
                  composerReplyMode === "chat"
                    ? "bg-accent text-foreground"
                    : "text-muted-foreground hover:text-foreground",
                )}
              >
                Chat comment
              </button>
            </div>
          </div>

          <p className="text-xs leading-relaxed text-foreground">
            {activeQuestion.body}
          </p>

          {activeQuestion.references.length > 0 && (
            <div className="flex flex-wrap gap-1.5">
              {activeQuestion.references.map((ref) => {
                const parsed = parseKvUri(ref);
                if (!parsed) return null;
                return (
                  <button
                    key={ref}
                    type="button"
                    onClick={() => onSelectKvRef(parsed.uri)}
                    className="inline-flex items-center gap-1 rounded-[2px] border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 font-mono text-[10px] text-sky-300 hover:bg-sky-500/20 cursor-pointer"
                  >
                    <FileCode2 className="size-3" />
                    {parsed.shortLabel}
                  </button>
                );
              })}
            </div>
          )}
        </div>
      )}

      {/* Active, Refused, and Reconciled Terminal Disposable Turns Bar (per-turn Pause/Stop, never locks composer) */}
      {(!isArchived && (activeTurns.length > 0 || refusedTurns.length > 0)) ||
      terminalTurns.length > 0 ? (
        <div className="flex flex-wrap items-center gap-2 border-t border-border/60 bg-muted/20 px-4 py-1.5 text-[11px]">
          {!isArchived &&
            activeTurns.map((turn) => {
              const isBusy = turnControlBusyId === turn.turn_id;
              const isRunning = turn.state === "running";
              const sameServiceCount = activeTurns.filter(
                (t) => t.service_id === turn.service_id,
              ).length;
              return (
                <div
                  key={turn.turn_id}
                  className="inline-flex items-center gap-1.5 rounded-[2px] border border-border/70 bg-background/80 px-2 py-0.5 font-mono"
                >
                  <Bot className="size-3 text-emerald-400" />
                  <span className="font-medium text-foreground">
                    @{turn.service_id}
                  </span>
                  {sameServiceCount > 1 && (
                    <span className="text-[10px] text-muted-foreground">
                      #{turn.turn_id.slice(-6)}
                    </span>
                  )}
                  <Badge
                    variant={isRunning ? "warning" : "secondary"}
                    className="px-1 py-0 text-[9px] uppercase"
                  >
                    {turn.state}
                  </Badge>
                  {isRunning && (
                    <button
                      type="button"
                      disabled={isBusy}
                      onClick={() =>
                        void handlePauseTurn(turn.turn_id, "paused by user")
                      }
                      className="rounded px-1 text-[10px] text-amber-300 hover:bg-amber-500/15 disabled:opacity-50 cursor-pointer"
                      title={`Pause ${turn.turn_id}`}
                    >
                      Pause
                    </button>
                  )}
                  <button
                    type="button"
                    disabled={isBusy}
                    onClick={() => void handleStopTurn(turn.turn_id)}
                    className="rounded px-1 text-[10px] text-rose-300 hover:bg-rose-500/15 disabled:opacity-50 cursor-pointer"
                    title={`Stop ${turn.turn_id}`}
                  >
                    Stop
                  </button>
                </div>
              );
            })}

          {!isArchived &&
            refusedTurns.map(({ frameId, outcome }) => (
              <div
                key={`refused:${frameId}:${outcome.service_id}`}
                className="inline-flex items-center gap-1.5 rounded-[2px] border border-amber-500/35 bg-amber-500/10 px-2 py-0.5 font-mono text-amber-200"
                title={outcome.reason || outcome.status}
              >
                <AlertTriangle className="size-3 shrink-0 text-amber-400" />
                <span>@{outcome.service_id}</span>
                <Badge variant="warning" className="px-1 py-0 text-[9px] uppercase">
                  {outcome.status}
                </Badge>
                {outcome.reason && (
                  <span className="max-w-44 truncate text-[10px] text-amber-200/80">
                    {outcome.reason}
                  </span>
                )}
                <button
                  type="button"
                  aria-label={`Dismiss refused @${outcome.service_id}`}
                  onClick={() =>
                    setRefusedTurns((prev) =>
                      prev.filter(
                        (item) =>
                          !(
                            item.frameId === frameId &&
                            item.outcome.service_id === outcome.service_id
                          ),
                      ),
                    )
                  }
                  className="rounded p-0.5 opacity-75 hover:opacity-100 cursor-pointer"
                >
                  <X className="size-3" />
                </button>
              </div>
            ))}

          {terminalTurns.slice(-4).map((turn) => {
            const isFailed = turn.state === "failed" || turn.state === "expired";
            const isCancelled = turn.state === "cancelled";
            return (
              <div
                key={turn.turn_id}
                className={cn(
                  "inline-flex items-center gap-1.5 rounded-[2px] border px-2 py-0.5 font-mono",
                  isFailed
                    ? "border-rose-500/35 bg-rose-500/10 text-rose-200"
                    : isCancelled
                      ? "border-border/70 bg-muted/30 text-muted-foreground"
                      : "border-emerald-500/25 bg-emerald-500/5 text-emerald-200/90",
                )}
                title={
                  turn.failure_reason
                    ? `${turn.failure_code ?? turn.state}: ${turn.failure_reason}`
                    : `${turn.turn_id} (${turn.state})`
                }
              >
                <span className="font-medium">@{turn.service_id}</span>
                <Badge
                  variant={
                    isFailed
                      ? "destructive"
                      : isCancelled
                        ? "secondary"
                        : "success"
                  }
                  className="px-1 py-0 text-[9px] uppercase"
                >
                  {turn.state}
                </Badge>
                {isFailed && turn.failure_reason && (
                  <span className="max-w-48 truncate text-[10px] text-rose-200/85">
                    {turn.failure_reason}
                  </span>
                )}
              </div>
            );
          })}
        </div>
      ) : null}

      {/* Subtle Non-Blocking Composer / Turn-Status Notice */}
      {composerNotice && (
        <div
          className={cn(
            "flex items-center justify-between gap-2 border-t px-4 py-1.5 text-xs",
            composerNotice.tone === "error"
              ? "border-destructive/40 bg-destructive/10 text-rose-200"
              : composerNotice.tone === "warning"
                ? "border-amber-500/30 bg-amber-500/10 text-amber-200"
                : "border-border bg-muted/40 text-muted-foreground",
          )}
        >
          <span className="truncate font-mono text-[11px]">
            {composerNotice.message}
          </span>
          <button
            type="button"
            aria-label="Dismiss notice"
            onClick={() => setComposerNotice(null)}
            className="rounded p-0.5 opacity-75 hover:opacity-100 cursor-pointer"
          >
            <X className="size-3.5" />
          </button>
        </div>
      )}

      {/* Composer */}
      <ThreadComposer
        key={task.thread_id}
        disabled={!projectId || !threadId || isArchived}
        archivedReason={archivedReason}
        participants={mentionParticipants}
        hasActiveExecution={composerStrip.hasActiveAgentTurn}
        hasActiveAgentTurn={composerStrip.hasActiveAgentTurn}
        activeRun={composerStrip.activeRun}
        waitingGate={
          pendingRequestItem || waitingRequestAction
            ? null
            : composerStrip.waitingGate
        }
        pipelineRun={composerStrip.pipelineRun}
        idleRun={composerStrip.idleRun}
        quickActionBusy={quickRunBusy}
        onQuickPause={
          composerStrip.activeRun?.canPause ? handleQuickPause : undefined
        }
        onQuickRun={canQuickRun ? () => void handleQuickRun() : undefined}
        placeholder={
          isReplyingToQuestion
            ? "Write your reply to answer and reopen this thread…"
            : undefined
        }
        submitLabel={isReplyingToQuestion ? "Reply & Reopen" : "Send"}
        onSend={handleComposerSend}
        onTypingPulse={handleTypingPulse}
      />
    </main>
  );
}
