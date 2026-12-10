import {
  DeltaBatcher,
  KodemaApiError,
  PresenceTracker,
  createOptimisticFrame,
  postLivePulse,
  postThreadFrame,
  streamThread,
  type KodemaClient,
  type ThreadFrame,
} from "@kodema/sdk";
import {
  AlertTriangle,
  Archive,
  ArrowDown,
  Bot,
  FileCode2,
  Hash,
  MessageSquareText,
  Radio,
  RefreshCw,
  Users,
  X,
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
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  buildThreadPublishInput,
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
import { ExecutionRunCard } from "./ExecutionRunCard";
import { MarkdownBody } from "./MarkdownBody";
import { ThreadFrameRow } from "./ThreadFrameRow";
import {
  INITIAL_THREAD_ROOM_STATE,
  foldThreadTimeline,
  threadRoomReducer,
  type ThreadDisplayFrame,
} from "./threadState";

export interface ThreadRoomProps {
  client: KodemaClient;
  projectId: string | null;
  task: SidebarThreadItem | null;
  currentPrincipalId: string;
  onSelectKvRef: (kvUri: string) => void;
  onFramesChange?: (frames: readonly ThreadFrame[]) => void;
}

const NEAR_BOTTOM_PX = 84;

export function ThreadRoom({
  client,
  projectId,
  task,
  currentPrincipalId,
  onSelectKvRef,
  onFramesChange,
}: ThreadRoomProps) {
  const [state, dispatch] = useReducer(
    threadRoomReducer,
    INITIAL_THREAD_ROOM_STATE,
  );
  const [isNearBottom, setIsNearBottom] = useState(true);
  const [unreadBelowCount, setUnreadBelowCount] = useState(0);
  const [projectServices, setProjectServices] = useState<string[]>([]);

  const viewportRef = useRef<HTMLDivElement | null>(null);
  const isNearBottomRef = useRef(true);
  isNearBottomRef.current = isNearBottom;

  const threadId = task?.thread_id ?? null;

  // Populate live `@` mention targets from registered project services.
  useEffect(() => {
    if (!projectId) {
      setProjectServices([]);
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
        const handles = (res.services ?? [])
          .filter((svc) => svc.state === "enabled")
          .map((svc) => `service/${svc.service_id}`);
        setProjectServices(handles);
      } catch {
        if (!controller.signal.aborted) {
          setProjectServices([]);
        }
      }
    };
    void loadServices();
    return () => controller.abort();
  }, [client, projectId]);

  // Notify parent (for Inspector KV artifact list) whenever committed frames update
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
                deltaBatcher.reset(evt.frame.author);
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
              break;
            case "live":
              if (evt.live.kind === "delta") {
                deltaBatcher.push(evt.live);
              } else if (evt.live.kind === "presence") {
                presenceTracker.update(evt.live);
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
      deltaBatcher.dispose();
      presenceTracker.clear();
    };
  }, [client, projectId, threadId]);

  // Stick to bottom when new frames or streaming deltas arrive while near bottom
  useEffect(() => {
    if (isNearBottomRef.current) {
      scrollToBottom("auto");
    }
  }, [state.frames.length, state.deltas, scrollToBottom]);

  const timelineItems = useMemo(
    () => foldThreadTimeline(state.frames),
    [state.frames],
  );

  // Build candidate handles for `@` mention autocomplete from live project services,
  // active presence, and thread participants.
  const mentionParticipants = useMemo(() => {
    const set = new Set<string>();
    for (const svc of projectServices) {
      set.add(svc);
    }
    for (const entry of state.presence) {
      if (entry.author && !isSamePrincipal(entry.author, currentPrincipalId)) {
        set.add(entry.author);
      }
    }
    for (const frame of state.frames) {
      if (
        frame.author &&
        frame.author !== "system" &&
        !isSamePrincipal(frame.author, currentPrincipalId)
      ) {
        set.add(frame.author);
      }
    }
    return Array.from(set);
  }, [projectServices, state.presence, state.frames, currentPrincipalId]);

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
        dispatch({
          type: "OPTIMISTIC_COMMITTED",
          id: ack.id || optFrame.id,
          seq: ack.seq,
          ts: ack.ts,
        });
      } catch (err) {
        const msg =
          err instanceof KodemaApiError
            ? `${err.code}: ${err.message}`
            : err instanceof Error
              ? err.message
              : "Failed to publish frame";
        dispatch({
          type: "OPTIMISTIC_FAILED",
          id: optFrame.id,
          errorMessage: msg,
        });
      }
    },
    [client, projectId, threadId],
  );

  const handleComposerSend = useCallback(
    async (parsed: ParsedComposerSubmission) => {
      if (!projectId || !threadId) return;
      const optimistic = createOptimisticFrame({
        author: currentPrincipalId || "you",
        kind: parsed.kind,
        body: parsed.body,
        ...(parsed.mentions.length > 0 ? { mentions: parsed.mentions } : {}),
        ...(parsed.meta ? { meta: parsed.meta } : {}),
      });
      dispatch({ type: "OPTIMISTIC_ADD", frame: optimistic });
      scrollToBottom("smooth");
      await publishOptimisticFrame(optimistic, parsed);
    },
    [projectId, threadId, currentPrincipalId, publishOptimisticFrame, scrollToBottom],
  );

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

  const handleTypingPulse = useCallback(() => {
    if (!projectId || !threadId) return;
    void postLivePulse(client, projectId, threadId, {
      kind: "presence",
      meta: { status: "typing" },
    }).catch(() => {
      // Ephemeral presence pulses are best-effort
    });
  }, [client, projectId, threadId]);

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

  const isArchived =
    state.settledInfo !== null || (task ? isSettledThreadState(task.state) : false);
  const archivedArchiveRef = state.settledInfo?.archive_ref;
  const parsedArchiveRef = archivedArchiveRef
    ? parseKvUri(archivedArchiveRef)
    : null;
  const archivedReason = isArchived
    ? `This thread is settled (${state.settledInfo?.state ?? task?.state ?? "archived"}) and locked in read-only mode.`
    : null;

  if (!projectId || !task) {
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
      <div className="flex h-10 shrink-0 items-center justify-between gap-3 border-b border-border px-4">
        <div className="flex min-w-0 items-center gap-2">
          <Hash className="size-3.5 shrink-0 text-muted-foreground" />
          <h1 className="truncate text-xs font-semibold tracking-tight">
            {task.title}
          </h1>
          <Badge variant={taskStateBadgeVariant(task.state)}>
            {state.settledInfo?.state ?? task.state}
          </Badge>
        </div>

        <div className="flex shrink-0 items-center gap-2.5">
          {/* Active Participants */}
          {state.presence.length > 0 && (
            <div
              title={state.presence
                .map((p) => {
                  const display = formatAuthorDisplay(p.author, currentPrincipalId);
                  return `${display.label}${p.status ? ` (${p.status})` : ""}`;
                })
                .join(", ")}
              className="flex items-center gap-1.5 font-mono text-[11px] text-muted-foreground"
            >
              <Users className="size-3 text-emerald-400" />
              <span>{state.presence.length}</span>
            </div>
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
          {archivedArchiveRef && (
            parsedArchiveRef ? (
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
            )
          )}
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

            {state.frames.length === 0 && state.deltas.length === 0 ? (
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
                    currentPrincipalId={currentPrincipalId}
                    onSelectKvRef={onSelectKvRef}
                    onRetryOptimistic={handleRetryOptimistic}
                    onDismissOptimistic={handleDismissOptimistic}
                  />
                ),
              )
            )}

            {/* Live Streaming Agent Token Deltas */}
            {state.deltas.map((batch) => {
              const deltaAuthor = formatAuthorDisplay(
                batch.author,
                currentPrincipalId,
              );
              return (
                <div
                  key={batch.key}
                  className="flex gap-3 rounded-[2px] border border-border border-l-2 border-l-emerald-400 bg-card/70 px-2.5 py-2"
                >
                  <div className="mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-[3px] border border-emerald-500/30 bg-emerald-500/10 text-emerald-400">
                    <Bot className="size-3.5 animate-pulse" />
                  </div>
                  <div className="min-w-0 flex-1">
                    <div className="flex items-center gap-2">
                      <span
                        className="text-xs font-semibold text-foreground"
                        title={deltaAuthor.title}
                      >
                        {deltaAuthor.label}
                      </span>
                      <Badge variant="success" className="px-1.5 py-0 text-[10px]">
                        streaming…
                      </Badge>
                    </div>
                    <div className="mt-1">
                      <MarkdownBody
                        text={batch.text}
                        onSelectKvRef={onSelectKvRef}
                      />
                      <span className="ml-0.5 inline-block h-3.5 w-1.5 animate-pulse bg-emerald-400 align-middle" />
                    </div>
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

      {/* Composer */}
      <ThreadComposer
        key={task.thread_id}
        disabled={!projectId || !threadId || isArchived}
        archivedReason={archivedReason}
        participants={mentionParticipants}
        onSend={handleComposerSend}
        onTypingPulse={handleTypingPulse}
      />
    </main>
  );
}
