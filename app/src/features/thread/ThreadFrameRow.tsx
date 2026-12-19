import { TurnPin } from "./Changes";
import type { KodemaClient, TurnView } from "@kodema/sdk";
import {
  AlertCircle,
  Bot,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Clock,
  FileCode2,
  FileDiff,
  Gavel,
  HelpCircle,
  Loader2,
  RotateCcw,
  Sparkles,
  Terminal,
  Trash2,
  User,
  XCircle,
} from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { decodeKvContent, parseKvUri } from "@/features/inspector/kvUtils";
import {
  formatAuthorDisplay,
  formatGovernanceDecisionBody,
} from "@/lib/authorDisplay";
import { cn } from "@/lib/utils";
import { MarkdownBody } from "./MarkdownBody";
import {
  correlateTranscriptSteps,
  formatAgentWorkSummary,
  isUnifiedDiff,
  parseDiffFrameMeta,
  parseTurnTranscript,
  type ThreadDisplayFrame,
  type TurnTranscript,
} from "./threadState";

export { isUnifiedDiff, parseDiffFrameMeta };

export interface ThreadFrameRowProps {
  turns?: TurnView[];
  frame: ThreadDisplayFrame;
  client?: KodemaClient;
  projectId?: string | null;
  currentPrincipalId?: string | null;
  onSelectKvRef: (kvUri: string) => void;
  onRetryOptimistic?: (frame: ThreadDisplayFrame) => void;
  onDismissOptimistic?: (frameId: string) => void;
}

const AVATAR_COLORS = [
  "bg-indigo-500/20 text-indigo-300 border-indigo-500/30",
  "bg-emerald-500/20 text-emerald-300 border-emerald-500/30",
  "bg-amber-500/20 text-amber-300 border-amber-500/30",
  "bg-sky-500/20 text-sky-300 border-sky-500/30",
  "bg-rose-500/20 text-rose-300 border-rose-500/30",
  "bg-violet-500/20 text-violet-300 border-violet-500/30",
];

export function colorClassForAuthor(author: string): string {
  let hash = 0;
  for (let i = 0; i < author.length; i += 1) {
    hash = (hash * 31 + author.charCodeAt(i)) >>> 0;
  }
  return AVATAR_COLORS[hash % AVATAR_COLORS.length]!;
}

function formatTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) {
    return "";
  }
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function RefChips({
  refs,
  onSelectKvRef,
}: {
  refs?: string[];
  onSelectKvRef: (kvUri: string) => void;
}) {
  if (!refs || refs.length === 0) return null;
  return (
    <div className="mt-2 flex flex-wrap gap-1.5">
      {refs.map((ref) => {
        const parsed = parseKvUri(ref);
        if (parsed) {
          return (
            <button
              key={ref}
              type="button"
              onClick={() => onSelectKvRef(parsed.uri)}
              className="inline-flex items-center gap-1.5 rounded-md border border-sky-500/30 bg-sky-500/10 px-2 py-0.5 font-mono text-[11px] text-sky-300 transition-colors hover:bg-sky-500/20 cursor-pointer"
            >
              <FileCode2 className="size-3" />
              <span>{parsed.shortLabel}</span>
              <span className="text-[10px] text-sky-200/70">Inspect</span>
            </button>
          );
        }
        return (
          <Badge key={ref} variant="outline" className="font-mono text-[10px]">
            {ref}
          </Badge>
        );
      })}
    </div>
  );
}

function DiffPreviewLines({ body }: { body: string }) {
  const lines = body.split("\n");
  return (
    <pre className="max-h-72 overflow-auto rounded-md border border-border/70 bg-zinc-950/90 p-2.5 font-mono text-[11px] leading-relaxed">
      {lines.map((line, i) => {
        const cls = line.startsWith("+++") || line.startsWith("---")
          ? "text-zinc-400 font-semibold"
          : line.startsWith("@@")
            ? "text-sky-400 bg-sky-500/10"
            : line.startsWith("+")
              ? "text-emerald-300 bg-emerald-500/10"
              : line.startsWith("-")
                ? "text-rose-300 bg-rose-500/10"
                : "text-zinc-300";
        return (
          <div key={i} className={cn("px-1 whitespace-pre", cls)}>
            {line || " "}
          </div>
        );
      })}
    </pre>
  );
}

function DiffFrameCard({
  frame,
  currentPrincipalId,
  onSelectKvRef,
}: {
  frame: ThreadDisplayFrame;
  currentPrincipalId?: string | null;
  onSelectKvRef: (kvUri: string) => void;
}) {
  const authorDisplay = formatAuthorDisplay(frame.author, currentPrincipalId);
  const [expanded, setExpanded] = useState(true);
  const diffMeta = parseDiffFrameMeta(frame.meta);
  const firstKvRef = frame.refs
    ?.map((r) => parseKvUri(r))
    .find((p) => p !== null);
  const bodyIsUnifiedDiff = frame.body ? isUnifiedDiff(frame.body) : false;

  return (
    <div className="my-1.5 rounded-[2px] border border-border border-l-2 border-l-sky-400 bg-card px-3 py-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <button
          type="button"
          onClick={() => setExpanded((e) => !e)}
          className="flex min-w-0 items-center gap-2 text-left text-xs font-medium text-foreground cursor-pointer"
        >
          {expanded ? (
            <ChevronDown className="size-3.5 shrink-0 text-muted-foreground" />
          ) : (
            <ChevronRight className="size-3.5 shrink-0 text-muted-foreground" />
          )}
          <FileDiff className="size-4 shrink-0 text-sky-400" />
          <span className="truncate font-mono">{diffMeta.label}</span>
          {diffMeta.filesLabel && (
            <Badge variant="outline" className="px-1.5 py-0 font-mono text-[10px]">
              {diffMeta.filesLabel}
            </Badge>
          )}
          {diffMeta.additions !== undefined && (
            <span className="font-mono text-[11px] text-emerald-400">
              +{diffMeta.additions}
            </span>
          )}
          {diffMeta.deletions !== undefined && (
            <span className="font-mono text-[11px] text-rose-400">
              -{diffMeta.deletions}
            </span>
          )}
        </button>

        <div className="flex items-center gap-2">
          <span
            className="text-[11px] text-muted-foreground"
            title={authorDisplay.title}
          >
            {authorDisplay.label} · {formatTime(frame.ts)}
          </span>
          {firstKvRef && (
            <Button
              type="button"
              size="sm"
              variant="outline"
              className="h-6 px-2 text-[11px]"
              onClick={() => onSelectKvRef(firstKvRef.uri)}
            >
              <FileCode2 className="size-3" />
              Open in Inspector
            </Button>
          )}
        </div>
      </div>

      {expanded && (
        <div className="mt-2.5 space-y-2">
          {frame.body &&
            (bodyIsUnifiedDiff ? (
              <DiffPreviewLines body={frame.body} />
            ) : (
              <p className="text-xs leading-relaxed text-muted-foreground break-words">
                {frame.body}
              </p>
            ))}
          <RefChips refs={frame.refs} onSelectKvRef={onSelectKvRef} />
        </div>
      )}
    </div>
  );
}

function CiFrameCard({
  frame,
  currentPrincipalId,
  onSelectKvRef,
}: {
  frame: ThreadDisplayFrame;
  currentPrincipalId?: string | null;
  onSelectKvRef: (kvUri: string) => void;
}) {
  const authorDisplay = formatAuthorDisplay(frame.author, currentPrincipalId);
  const [expanded, setExpanded] = useState(false);
  const rawStatus = (
    frame.meta?.status ||
    frame.meta?.conclusion ||
    frame.meta?.state ||
    "info"
  ).toLowerCase();

  const isPass =
    rawStatus === "pass" ||
    rawStatus === "passed" ||
    rawStatus === "success" ||
    rawStatus === "succeeded" ||
    rawStatus === "ok";
  const isFail =
    rawStatus === "fail" ||
    rawStatus === "failed" ||
    rawStatus === "failure" ||
    rawStatus === "error" ||
    rawStatus === "cancelled" ||
    rawStatus === "canceled";
  const isRunning =
    rawStatus === "running" ||
    rawStatus === "queued" ||
    rawStatus === "pending" ||
    rawStatus === "in_progress";

  const checkName =
    frame.meta?.check ||
    frame.meta?.workflow ||
    frame.meta?.job ||
    "CI Verification";
  const duration = frame.meta?.duration;

  return (
    <div
      className={cn(
        "my-1 rounded-[2px] border border-border/70 border-l-2 bg-card/60 px-2.5 py-1.5",
        isPass
          ? "border-l-emerald-400"
          : isFail
            ? "border-l-rose-400"
            : isRunning
              ? "border-l-amber-400"
              : "border-l-muted-foreground/40",
      )}
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          {isPass ? (
            <CheckCircle2 className="size-4 text-emerald-400" />
          ) : isFail ? (
            <XCircle className="size-4 text-rose-400" />
          ) : isRunning ? (
            <Loader2 className="size-4 animate-spin text-amber-400" />
          ) : (
            <Clock className="size-4 text-muted-foreground" />
          )}
          <span className="text-xs font-semibold text-foreground">
            {checkName}
          </span>
          <Badge
            variant={
              isPass
                ? "success"
                : isFail
                  ? "destructive"
                  : isRunning
                    ? "warning"
                    : "secondary"
            }
            className="text-[10px] uppercase"
          >
            {rawStatus}
          </Badge>
          {duration && (
            <span className="font-mono text-[11px] text-muted-foreground">
              {duration}
            </span>
          )}
        </div>

        <div className="flex items-center gap-2">
          <span
            className="text-[11px] text-muted-foreground"
            title={authorDisplay.title}
          >
            {authorDisplay.label} · {formatTime(frame.ts)}
          </span>
          {frame.body && (
            <button
              type="button"
              onClick={() => setExpanded((v) => !v)}
              className="text-[11px] text-muted-foreground hover:text-foreground cursor-pointer"
            >
              {expanded ? "Hide output" : "Details"}
            </button>
          )}
        </div>
      </div>

      {frame.body && (expanded || isFail) && (
        <div className="mt-2">
          <MarkdownBody
            text={frame.body}
            onSelectKvRef={onSelectKvRef}
            className="text-xs"
          />
        </div>
      )}
      <RefChips refs={frame.refs} onSelectKvRef={onSelectKvRef} />
    </div>
  );
}

function DecisionBanner({
  frame,
  currentPrincipalId,
  onSelectKvRef,
}: {
  frame: ThreadDisplayFrame;
  currentPrincipalId?: string | null;
  onSelectKvRef: (kvUri: string) => void;
}) {
  const authorDisplay = formatAuthorDisplay(frame.author, currentPrincipalId);
  const outcome = (
    frame.meta?.outcome ||
    frame.meta?.decision ||
    frame.meta?.state ||
    frame.meta?.verdict ||
    "decision"
  ).toLowerCase();
  const isApproved =
    outcome === "approved" ||
    outcome === "approve" ||
    outcome === "completed" ||
    outcome === "pass" ||
    outcome === "done";
  const isRejected =
    outcome === "rejected" ||
    outcome === "reject" ||
    outcome === "cancelled" ||
    outcome === "canceled" ||
    outcome === "fail";
  const isRevise = outcome === "revise";

  return (
    <div
      className={cn(
        "my-1.5 rounded-[2px] border border-border border-l-2 bg-card px-3 py-2",
        isApproved
          ? "border-l-emerald-400"
          : isRejected
            ? "border-l-rose-400"
            : isRevise
              ? "border-l-amber-400"
              : "border-l-violet-400",
      )}
    >
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <Gavel
            className={cn(
              "size-4",
              isApproved
                ? "text-emerald-300"
                : isRejected
                  ? "text-rose-300"
                  : isRevise
                    ? "text-amber-300"
                    : "text-violet-300",
            )}
          />
          <span className="text-xs font-semibold tracking-tight text-foreground">
            Governance Decision
          </span>
          <Badge
            variant={
              isApproved
                ? "success"
                : isRejected
                  ? "destructive"
                  : isRevise
                    ? "warning"
                    : "outline"
            }
            className="text-[10px] uppercase"
          >
            {outcome}
          </Badge>
        </div>
        <span
          className="text-[11px] text-muted-foreground"
          title={authorDisplay.title}
        >
          {authorDisplay.label} · {formatTime(frame.ts)}
        </span>
      </div>

      {frame.body && (
        <div className="mt-1.5 break-words" title={frame.body}>
          <MarkdownBody
            text={formatGovernanceDecisionBody(
              frame.body,
              frame.meta,
              currentPrincipalId,
            )}
            onSelectKvRef={onSelectKvRef}
            className="text-xs break-words"
          />
        </div>
      )}
      <RefChips refs={frame.refs} onSelectKvRef={onSelectKvRef} />
    </div>
  );
}

export function ThreadFrameRow({
  turns,
  frame,
  client,
  projectId,
  currentPrincipalId,
  onSelectKvRef,
  onRetryOptimistic,
  onDismissOptimistic,
}: ThreadFrameRowProps) {
  const [workExpanded, setWorkExpanded] = useState(false);
  const [transcript, setTranscript] = useState<TurnTranscript | null>(null);
  const [transcriptLoading, setTranscriptLoading] = useState(false);
  const [transcriptError, setTranscriptError] = useState<string | null>(null);
  const transcriptLoadedRef = useRef(false);
  const transcriptAbortRef = useRef<AbortController | null>(null);

  const isAgent = frame.kind === "agent";
  const inlineToolSummaries = isAgent ? (frame.tool_summaries ?? []) : [];
  const workSummary = isAgent
    ? formatAgentWorkSummary(frame.meta) ??
      (inlineToolSummaries.length > 0
        ? `${inlineToolSummaries.length} tool call${inlineToolSummaries.length === 1 ? "" : "s"}`
        : null)
    : null;
  const transcriptKvRef = isAgent
    ? (frame.refs?.map((r) => parseKvUri(r)).find((p) => p !== null) ?? null)
    : null;

  useEffect(() => {
    return () => {
      transcriptAbortRef.current?.abort();
    };
  }, []);

  useEffect(() => {
    if (!workExpanded || !transcriptKvRef || !client || !projectId) {
      return;
    }
    if (transcriptLoadedRef.current) {
      return;
    }

    transcriptAbortRef.current?.abort();
    const controller = new AbortController();
    transcriptAbortRef.current = controller;
    setTranscriptLoading(true);
    setTranscriptError(null);

    const load = async () => {
      try {
        const res = await client.get("/api/v1/projects/{project}/kv/{key}", {
          params: {
            path: {
              project: projectId,
              key: transcriptKvRef.apiKey,
            },
          },
          signal: controller.signal,
        });
        if (controller.signal.aborted) return;
        const parsed = parseTurnTranscript(decodeKvContent(res));
        if (!parsed) {
          setTranscriptError("Transcript payload is not valid JSON.");
          return;
        }
        transcriptLoadedRef.current = true;
        setTranscript(parsed);
      } catch (err) {
        if (controller.signal.aborted) return;
        setTranscriptError(
          err instanceof Error ? err.message : "Failed to load transcript",
        );
      } finally {
        if (!controller.signal.aborted) {
          setTranscriptLoading(false);
        }
      }
    };
    void load();
  }, [workExpanded, transcriptKvRef, client, projectId]);

  if (frame.kind === "diff") {
    return (
      <DiffFrameCard
        frame={frame}
        currentPrincipalId={currentPrincipalId}
        onSelectKvRef={onSelectKvRef}
      />
    );
  }
  if (frame.kind === "ci") {
    return (
      <CiFrameCard
        frame={frame}
        currentPrincipalId={currentPrincipalId}
        onSelectKvRef={onSelectKvRef}
      />
    );
  }
  if (frame.kind === "decision") {
    return (
      <DecisionBanner
        frame={frame}
        currentPrincipalId={currentPrincipalId}
        onSelectKvRef={onSelectKvRef}
      />
    );
  }

  const isPrompt = frame.kind === "prompt";
  const isQuestion = frame.meta?.event?.trim().toLowerCase() === "thread.question";
  const authorDisplay = formatAuthorDisplay(frame.author, currentPrincipalId);

  const promptQualifier = frame.meta?.mode || frame.meta?.intent;

  return (
    <div
      className={cn(
        "group flex gap-3 border-b border-border/40 px-2 py-3 transition-colors hover:bg-card/60",
        isQuestion && "rounded-[2px] border-l-2 border-l-amber-400 bg-amber-500/5",
        frame.pending && !frame.failed && "opacity-75",
        frame.failed && "border-l-2 border-l-destructive bg-destructive/5",
      )}
    >
      {/* Avatar */}
      <div
        title={authorDisplay.title}
        className={cn(
          "mt-0.5 flex size-6 shrink-0 items-center justify-center rounded-[3px] border text-[10px] font-semibold",
          isAgent
            ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-400"
            : colorClassForAuthor(frame.author),
        )}
      >
        {isAgent ? (
          <Bot className="size-3.5" />
        ) : authorDisplay.isOpaqueId ? (
          <User className="size-3.5" />
        ) : (
          authorDisplay.initials
        )}
      </div>

      {/* Message Body */}
      <div className="min-w-0 flex-1">
        <div className="flex flex-wrap items-center gap-2">
          <span
            className="text-xs font-semibold text-foreground"
            title={authorDisplay.title}
          >
            {authorDisplay.label}
          </span>

          {isAgent && (
            <Badge variant="success" className="px-1.5 py-0 text-[10px]">
              <Sparkles className="size-2.5" />
              agent
            </Badge>
          )}

          {isQuestion && (
            <Badge variant="warning" className="px-1.5 py-0 text-[10px]">
              <HelpCircle className="size-2.5" />
              question
              {frame.meta?.assignment ? ` → ${frame.meta.assignment}` : ""}
            </Badge>
          )}

          {isPrompt && (
            <Badge variant="warning" className="px-1.5 py-0 text-[10px]">
              {promptQualifier ? `prompt:${promptQualifier}` : "prompt"}
            </Badge>
          )}

          {frame.meta?.model && (
            <Badge variant="outline" className="px-1.5 py-0 font-mono text-[10px]">
              {frame.meta.model}
            </Badge>
          )}

          <span
            title={frame.ts}
            className="text-[11px] text-muted-foreground"
          >
            {formatTime(frame.ts)}
          </span>

          {frame.seq > 0 && (
            <span className="font-mono text-[10px] text-muted-foreground/70 opacity-0 transition-opacity group-hover:opacity-100">
              #{frame.seq}
            </span>
          )}

          {frame.pending && !frame.failed && (
            <span
              className={cn(
                "inline-flex items-center gap-1 text-[11px] italic",
                frame.deliveryStatus === "pending"
                  ? "text-amber-300"
                  : "text-muted-foreground",
              )}
            >
              <Loader2 className="size-3 animate-spin" />
              {frame.deliveryStatus === "pending"
                ? "pending delivery…"
                : "sending…"}
            </span>
          )}

          {frame.failed && (
            <span className="inline-flex items-center gap-1 text-[11px] text-rose-400">
              <AlertCircle className="size-3" />
              {frame.errorMessage || "Failed to send"}
            </span>
          )}
        </div>

        {/* Durable Agent Turn Summary (collapsed by default, lazy KV transcript load) */}
        {isAgent && workSummary && (
          <div className="mt-1.5">
            <button
              type="button"
              onClick={() => setWorkExpanded((prev) => !prev)}
              className="inline-flex items-center gap-1.5 rounded-[2px] border border-border/70 bg-muted/30 px-2 py-0.5 font-mono text-[11px] text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer"
            >
              {workExpanded ? (
                <ChevronDown className="size-3 shrink-0" />
              ) : (
                <ChevronRight className="size-3 shrink-0" />
              )}
              <span>{workSummary}</span>
            </button>

            {workExpanded && (
              <div className="mt-1.5 rounded-[2px] border border-border/70 bg-background/80 px-2.5 py-2 text-[11px]">
                {inlineToolSummaries.length > 0 ? (
                  <div className="max-h-48 space-y-1 overflow-auto font-mono">
                    {inlineToolSummaries.map((tool, idx) => {
                      const status = tool.status.toLowerCase();
                      const isErr = status === "error" || status === "failed";
                      const isOk = status === "ok" || status === "succeeded";
                      return (
                        <div
                          key={`${tool.name}-${idx}`}
                          className="flex items-start gap-1.5 text-[11px]"
                        >
                          {isErr ? (
                            <XCircle className="mt-0.5 size-3 shrink-0 text-rose-400" />
                          ) : isOk ? (
                            <CheckCircle2 className="mt-0.5 size-3 shrink-0 text-emerald-400" />
                          ) : (
                            <Terminal className="mt-0.5 size-3 shrink-0 text-muted-foreground" />
                          )}
                          <span className="shrink-0 font-semibold text-foreground">
                            {tool.name}
                          </span>
                          {tool.detail && (
                            <span className="truncate text-muted-foreground">
                              {tool.detail}
                            </span>
                          )}
                          {tool.duration_ms !== undefined &&
                            tool.duration_ms > 0 && (
                              <span className="ml-auto shrink-0 text-[10px] text-muted-foreground">
                                {tool.duration_ms}ms
                              </span>
                            )}
                        </div>
                      );
                    })}
                  </div>
                ) : transcriptLoading ? (
                  <div className="flex items-center gap-1.5 font-mono text-muted-foreground">
                    <Loader2 className="size-3 animate-spin" />
                    Loading transcript…
                  </div>
                ) : transcriptError ? (
                  <div className="flex items-center justify-between gap-2 font-mono text-rose-300">
                    <span className="truncate">{transcriptError}</span>
                    {transcriptKvRef && (
                      <button
                        type="button"
                        onClick={() => onSelectKvRef(transcriptKvRef.uri)}
                        className="shrink-0 text-sky-300 hover:underline cursor-pointer"
                      >
                        Inspect raw
                      </button>
                    )}
                  </div>
                ) : transcript?.steps && transcript.steps.length > 0 ? (
                  <div className="max-h-48 space-y-1 overflow-auto font-mono">
                    {correlateTranscriptSteps(transcript.steps).map((step) => {
                      const status = step.status.toLowerCase();
                      const isErr = status === "error" || step.phase === "error";
                      const isOk = status === "ok" || step.phase === "tool_result";
                      return (
                        <div
                          key={step.id}
                          className="flex items-start gap-1.5 text-[11px]"
                        >
                          {isErr ? (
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
                ) : transcript?.tool_summary && transcript.tool_summary.length > 0 ? (
                  <div className="max-h-48 space-y-1 overflow-auto font-mono text-muted-foreground">
                    {transcript.tool_summary.map((line, idx) => (
                      <div key={idx} className="truncate">
                        • {line}
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="flex items-center justify-between gap-2 font-mono text-muted-foreground">
                    <span>No step transcript attached.</span>
                    {transcriptKvRef && (
                      <button
                        type="button"
                        onClick={() => onSelectKvRef(transcriptKvRef.uri)}
                        className="shrink-0 text-sky-300 hover:underline cursor-pointer"
                      >
                        Open artifact
                      </button>
                    )}
                  </div>
                )}
              </div>
            )}
          </div>
        )}

        {turns?.map((turn) => (
          <div key={turn.turn_id} className="text-xs">
            @{turn.service_id} · {turn.state} · <TurnPin turn={turn} />
          </div>
        ))}
        {frame.body && (
          <div className="mt-1">
            <MarkdownBody text={frame.body} onSelectKvRef={onSelectKvRef} />
          </div>
        )}

        <RefChips refs={frame.refs} onSelectKvRef={onSelectKvRef} />

        {frame.failed && (
          <div className="mt-2 flex items-center gap-2">
            {onRetryOptimistic && (
              <Button
                type="button"
                size="sm"
                variant="secondary"
                className="h-6 px-2 text-[11px]"
                onClick={() => onRetryOptimistic(frame)}
              >
                <RotateCcw className="size-3" />
                Retry
              </Button>
            )}
            {onDismissOptimistic && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                className="h-6 px-2 text-[11px] text-muted-foreground"
                onClick={() => onDismissOptimistic(frame.id)}
              >
                <Trash2 className="size-3" />
                Dismiss
              </Button>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
