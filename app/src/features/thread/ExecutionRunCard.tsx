import { WorkOrder } from "./Changes";
import type { KodemaClient, components } from "@kodema/sdk";
import {
  Check,
  CheckCircle2,
  ChevronDown,
  ChevronRight,
  Clock,
  Copy,
  FileCode2,
  Loader2,
  RefreshCw,
  Terminal,
  XCircle,
} from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";
import { Badge } from "@/components/ui/badge";
import {
  decodeBase64Utf8,
  parseKvUri,
} from "@/features/inspector/kvUtils";
import { desktopGetWithEnvelope } from "@/lib/kodema";
import { cn } from "@/lib/utils";
import type { FoldedExecutionEntry } from "./threadState";

type ExecutionInspectResult = components["schemas"]["ExecutionInspectResult"];
type ExecutionLogsReadResult = components["schemas"]["ExecutionLogsReadResult"];

export interface ExecutionRunCardProps {
  client: KodemaClient;
  execution: FoldedExecutionEntry;
  onSelectKvRef: (kvUri: string) => void;
}

function formatTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return "";
  return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
}

function shortExecId(id: string): string {
  if (id.length <= 18) return id;
  return `${id.slice(0, 14)}…`;
}

function statusCategory(raw: string): "pass" | "fail" | "running" | "waiting" | "other" {
  const s = raw.trim().toLowerCase();
  if (s === "succeeded" || s === "pass" || s === "passed" || s === "ok") {
    return "pass";
  }
  if (
    s === "failed" ||
    s === "fail" ||
    s === "error" ||
    s === "cancelled" ||
    s === "canceled" ||
    s === "timed_out"
  ) {
    return "fail";
  }
  if (s === "waiting" || s === "awaiting_approval") {
    return "waiting";
  }
  if (s === "running" || s === "queued" || s === "pending") {
    return "running";
  }
  return "other";
}

function StatusIcon({ state }: { state: string }) {
  const cat = statusCategory(state);
  if (cat === "pass") {
    return <CheckCircle2 className="size-3.5 shrink-0 text-emerald-400" />;
  }
  if (cat === "fail") {
    return <XCircle className="size-3.5 shrink-0 text-rose-400" />;
  }
  if (cat === "waiting") {
    return <Clock className="size-3.5 shrink-0 text-amber-400" />;
  }
  if (cat === "running") {
    return <Loader2 className="size-3.5 shrink-0 animate-spin text-amber-400" />;
  }
  return <Terminal className="size-3.5 shrink-0 text-muted-foreground" />;
}

function badgeVariantForState(
  state: string,
): "success" | "destructive" | "warning" | "secondary" {
  const cat = statusCategory(state);
  if (cat === "pass") return "success";
  if (cat === "fail") return "destructive";
  if (cat === "running" || cat === "waiting") return "warning";
  return "secondary";
}

export function ExecutionRunCard({
  client,
  execution,
  onSelectKvRef,
}: ExecutionRunCardProps) {
  const [expanded, setExpanded] = useState(false);
  const [detail, setDetail] = useState<ExecutionInspectResult | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [selectedActionId, setSelectedActionId] = useState<string | null>(
    execution.steps[0]?.actionId ?? null,
  );
  const [logStream, setLogStream] = useState<"stdout" | "stderr">("stdout");
  const [logText, setLogText] = useState<string>("");
  const [logTruncated, setLogTruncated] = useState(false);
  const [logsLoading, setLogsLoading] = useState(false);
  const [logsError, setLogsError] = useState<string | null>(null);
  const [logCopied, setLogCopied] = useState(false);

  const logsReqIdRef = useRef(0);
  const detailReqIdRef = useRef(0);
  const detailAbortRef = useRef<AbortController | null>(null);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const isElectron =
    typeof window !== "undefined" && Boolean(window.kodemaDesktop);

  useEffect(() => {
    return () => {
      detailAbortRef.current?.abort();
      detailReqIdRef.current += 1;
      logsReqIdRef.current += 1;
      if (copyTimerRef.current !== null) {
        clearTimeout(copyTimerRef.current);
        copyTimerRef.current = null;
      }
    };
  }, []);

  useEffect(() => {
    setLogCopied(false);
  }, [selectedActionId, logStream]);

  const handleCopyLogs = useCallback(async () => {
    if (!logText) return;
    try {
      await navigator.clipboard.writeText(logText);
      setLogCopied(true);
      if (copyTimerRef.current !== null) {
        clearTimeout(copyTimerRef.current);
      }
      copyTimerRef.current = setTimeout(() => {
        copyTimerRef.current = null;
        setLogCopied(false);
      }, 1800);
    } catch {
      // Clipboard API may be unavailable in restricted contexts
    }
  }, [logText]);

  // Keep a default selected step when steps arrive
  useEffect(() => {
    if (!selectedActionId && execution.steps.length > 0) {
      setSelectedActionId(execution.steps[0]!.actionId);
    }
  }, [execution.steps, selectedActionId]);

  const loadExecutionDetail = useCallback(async () => {
    detailAbortRef.current?.abort();
    const reqId = ++detailReqIdRef.current;
    const controller = new AbortController();
    detailAbortRef.current = controller;
    setDetailLoading(true);
    try {
      const res = await client.get("/api/v1/executions/{execution}", {
        params: { path: { execution: execution.executionId } },
        signal: controller.signal,
      });
      if (reqId !== detailReqIdRef.current || controller.signal.aborted) {
        return;
      }
      setDetail(res);
      setSelectedActionId((prev) =>
        prev ||
        (res.actions && res.actions.length > 0 ? res.actions[0]!.action_id : null),
      );
    } catch {
      // Non-fatal: folded frame metadata still renders
    } finally {
      if (reqId === detailReqIdRef.current) {
        setDetailLoading(false);
      }
    }
  }, [client, execution.executionId]);

  const loadStepLogs = useCallback(
    async (actionId: string, stream: "stdout" | "stderr") => {
      if (!isElectron) {
        setLogsError("Inline step logs require the desktop IPC transport.");
        setLogText("");
        return;
      }
      const reqId = ++logsReqIdRef.current;
      setLogsLoading(true);
      setLogsError(null);
      try {
        const result = await desktopGetWithEnvelope<ExecutionLogsReadResult>(
          `/api/v1/executions/${encodeURIComponent(execution.executionId)}/logs`,
          {
            action_id: actionId,
            stream,
            page: { limit: 200 },
          },
          "execution.logs.read",
        );
        if (reqId !== logsReqIdRef.current) return;
        const sorted = [...(result.chunks ?? [])].sort(
          (a, b) => a.sequence - b.sequence,
        );
        setLogText(sorted.map((c) => decodeBase64Utf8(c.data)).join(""));
        setLogTruncated(Boolean(result.truncated));
      } catch (err) {
        if (reqId !== logsReqIdRef.current) return;
        setLogsError(err instanceof Error ? err.message : "Failed to load logs");
        setLogText("");
      } finally {
        if (reqId === logsReqIdRef.current) {
          setLogsLoading(false);
        }
      }
    },
    [execution.executionId, isElectron],
  );

  // Lazily load execution details when expanded or when status changes while expanded
  useEffect(() => {
    if (!expanded) return;
    void loadExecutionDetail();
  }, [expanded, execution.status, execution.eventCount, loadExecutionDetail]);

  // Lazily load logs for the selected container step when expanded
  const inspectedActions = detail?.actions ?? [];
  const selectedInspected = inspectedActions.find(
    (a) => a.action_id === selectedActionId,
  );
  const selectedFolded = execution.steps.find(
    (s) => s.actionId === selectedActionId,
  );
  const selectedKind = selectedInspected?.kind ?? selectedFolded?.kind;

  useEffect(() => {
    if (!expanded || !selectedActionId) return;
    if (selectedKind === "request") {
      setLogText("");
      setLogsError(null);
      setLogsLoading(false);
      return;
    }
    void loadStepLogs(selectedActionId, logStream);
  }, [
    expanded,
    selectedActionId,
    selectedKind,
    logStream,
    execution.status,
    loadStepLogs,
  ]);

  const rawExecState = detail?.state || execution.status;
  const rawExecCat = statusCategory(rawExecState);
  const isTerminalExec = rawExecCat === "pass" || rawExecCat === "fail";
  const hasWaitingRequest =
    !isTerminalExec &&
    (inspectedActions.some(
      (a) => a.kind === "request" && a.state === "running",
    ) ||
      execution.steps.some(
        (s) =>
          s.kind === "request" &&
          (s.state === "running" || s.state === "waiting"),
      ));
  const effectiveStatus = hasWaitingRequest ? "waiting" : rawExecState;
  const cat = statusCategory(effectiveStatus);

  const stepDisplayList =
    inspectedActions.length > 0
      ? inspectedActions.map((a) => ({
          actionId: a.action_id,
          label: a.name || a.action_id,
          kind: a.kind,
          state:
            a.kind === "request" && a.state === "running"
              ? "waiting"
              : a.state,
          assignment: a.assignment,
          outputs: a.outputs,
        }))
      : execution.steps.map((s) => ({
          actionId: s.actionId,
          label: s.actionId,
          kind: s.kind || "step",
          state:
            s.kind === "request" && s.state === "running" ? "waiting" : s.state,
          assignment: undefined as string | undefined,
          outputs: undefined as Record<string, string> | undefined,
        }));

  const headerTitle =
    inspectedActions.length > 0
      ? inspectedActions.map((a) => a.name).join(" → ")
      : execution.steps.length > 0
        ? `Pipeline run (${execution.steps.length} step${execution.steps.length === 1 ? "" : "s"})`
        : "Pipeline run";

  return (
    <div
      className={cn(
        "my-1.5 rounded-[2px] border border-border border-l-2 bg-card/70",
        cat === "pass"
          ? "border-l-emerald-400"
          : cat === "fail"
            ? "border-l-rose-400"
            : cat === "waiting" || cat === "running"
              ? "border-l-amber-400"
              : "border-l-muted-foreground/40",
      )}
    >
      {/* Compact single-line header */}
      <button
        type="button"
        aria-expanded={expanded}
        data-testid="execution-run-card-toggle"
        onClick={() => setExpanded((v) => !v)}
        className="flex w-full items-center justify-between gap-2 px-2.5 py-1.5 text-left transition-colors hover:bg-accent/40 cursor-pointer"
      >
        <div className="flex min-w-0 flex-1 items-center gap-2">
          {expanded ? (
            <ChevronDown className="size-3.5 shrink-0 text-muted-foreground" />
          ) : (
            <ChevronRight className="size-3.5 shrink-0 text-muted-foreground" />
          )}
          <StatusIcon state={effectiveStatus} />
          <span
            className="min-w-0 truncate text-xs font-medium text-foreground"
            title={headerTitle}
          >
            {headerTitle}
          </span>
          <Badge
            variant={badgeVariantForState(effectiveStatus)}
            className="shrink-0 uppercase"
          >
            {effectiveStatus}
          </Badge>
          <span
            className="hidden shrink-0 font-mono text-[10px] text-muted-foreground xl:inline"
            title={execution.executionId}
          >
            {shortExecId(execution.executionId)}
          </span>
        </div>

        <div className="flex shrink-0 items-center gap-2 whitespace-nowrap text-[11px] text-muted-foreground">
          <span className="font-mono text-[10px]">
            {formatTime(execution.updatedAt)}
          </span>
          <span className="text-[10px] text-muted-foreground/80">
            {expanded ? "Hide" : "Logs"}
          </span>
        </div>
      </button>

      {/* Collapsible steps & inline logs */}
      {expanded && (
        <div className="border-t border-border/70 px-3 py-2 space-y-2">
          <WorkOrder order={detail?.work_order} />
          {/* Step selector strip */}
          {stepDisplayList.length > 0 && (
            <div className="flex flex-wrap items-center gap-1.5">
              {stepDisplayList.map((step) => {
                const isActive = step.actionId === selectedActionId;
                return (
                  <button
                    key={step.actionId}
                    type="button"
                    data-testid="execution-step-btn"
                    onClick={() => setSelectedActionId(step.actionId)}
                    className={cn(
                      "inline-flex items-center gap-1.5 rounded-[2px] border px-2 py-0.5 font-mono text-[11px] transition-colors cursor-pointer",
                      isActive
                        ? "border-foreground/50 bg-accent text-foreground"
                        : "border-border bg-transparent text-muted-foreground hover:text-foreground",
                    )}
                  >
                    <StatusIcon state={step.state} />
                    <span>{step.label}</span>{" "}
                    <span className="text-[10px] opacity-65">{step.state}</span>
                  </button>
                );
              })}
              {detailLoading && (
                <Loader2 className="size-3 animate-spin text-muted-foreground" />
              )}
            </div>
          )}

          {/* Selected step panel */}
          {selectedActionId && (
            <div className="space-y-1.5">
              {selectedKind === "request" ? (
                <div className="rounded-[2px] border border-border/70 bg-background/70 px-2.5 py-2 text-xs text-muted-foreground">
                  <div className="flex flex-wrap items-center justify-between gap-2">
                    <span>
                      Request step
                      {selectedInspected?.assignment ? (
                        <>
                          {" · "}
                          <span className="font-mono text-foreground">
                            {selectedInspected.assignment}
                          </span>
                        </>
                      ) : null}
                    </span>
                    <span className="font-mono text-[10px]">
                      {selectedInspected?.state ?? selectedFolded?.state}
                    </span>
                  </div>
                  {selectedInspected?.outputs &&
                    Object.keys(selectedInspected.outputs).length > 0 && (
                      <div className="mt-2 flex flex-wrap gap-1.5">
                        {Object.entries(selectedInspected.outputs).map(
                          ([k, v]) => {
                            const kv = parseKvUri(v);
                            if (kv) {
                              return (
                                <button
                                  key={k}
                                  type="button"
                                  onClick={() => onSelectKvRef(kv.uri)}
                                  className="inline-flex items-center gap-1 rounded-[2px] border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 font-mono text-[10px] text-sky-300 hover:bg-sky-500/20 cursor-pointer"
                                >
                                  <FileCode2 className="size-2.5" />
                                  <span>{k}</span>
                                </button>
                              );
                            }
                            return (
                              <span
                                key={k}
                                className="rounded-[2px] border border-border px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground"
                              >
                                {k}={v}
                              </span>
                            );
                          },
                        )}
                      </div>
                    )}
                </div>
              ) : (
                <>
                  <div className="flex items-center justify-between gap-2">
                    <div className="flex items-center gap-1">
                      {(["stdout", "stderr"] as const).map((stream) => (
                        <button
                          key={stream}
                          type="button"
                          onClick={() => setLogStream(stream)}
                          className={cn(
                            "rounded-[2px] border px-2 py-0.5 font-mono text-[10px] transition-colors cursor-pointer",
                            logStream === stream
                              ? "border-foreground/50 bg-accent text-foreground"
                              : "border-transparent text-muted-foreground hover:text-foreground",
                          )}
                        >
                          {stream}
                        </button>
                      ))}
                      {logTruncated && (
                        <span className="pl-1 font-mono text-[10px] text-amber-400">
                          truncated
                        </span>
                      )}
                    </div>
                    <div className="flex items-center gap-2">
                      <button
                        type="button"
                        onClick={() => void handleCopyLogs()}
                        disabled={!logText}
                        title={logText ? "Copy log output" : "No log output to copy"}
                        className="inline-flex items-center gap-1 font-mono text-[10px] text-muted-foreground hover:text-foreground cursor-pointer disabled:opacity-50"
                      >
                        {logCopied ? (
                          <>
                            <Check className="size-2.5 text-emerald-400" />
                            <span className="text-emerald-400">copied</span>
                          </>
                        ) : (
                          <>
                            <Copy className="size-2.5" />
                            copy
                          </>
                        )}
                      </button>
                      <button
                        type="button"
                        onClick={() =>
                          void loadStepLogs(selectedActionId, logStream)
                        }
                        disabled={logsLoading}
                        className="inline-flex items-center gap-1 font-mono text-[10px] text-muted-foreground hover:text-foreground cursor-pointer disabled:opacity-50"
                      >
                        <RefreshCw
                          className={cn("size-2.5", logsLoading && "animate-spin")}
                        />
                        refresh
                      </button>
                    </div>
                  </div>

                  {logsError ? (
                    <div className="rounded-[2px] border border-destructive/40 bg-destructive/10 px-2.5 py-1.5 font-mono text-[11px] text-rose-300">
                      {logsError}
                    </div>
                  ) : (
                    <pre className="max-h-60 overflow-auto rounded-[2px] border border-border/70 bg-background p-2.5 font-mono text-[11px] leading-relaxed text-foreground/90 whitespace-pre-wrap">
                      {logsLoading && !logText
                        ? "Loading logs…"
                        : logText || `No ${logStream} output yet.`}
                    </pre>
                  )}
                </>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}
