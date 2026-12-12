import type { StreamEvent, components } from "@kodema/sdk";
import {
  getThreadRoleCapabilities,
  type WhoamiLike,
} from "../../lib/rbac.js";
import { isSettledThreadState } from "../sidebar/sidebarState.js";

export type ThreadReadResult = components["schemas"]["ThreadReadResult"];
export type PipelineSummaryView = components["schemas"]["PipelineSummaryView"];
export type InspectorTabId = "overview" | "artifacts" | "executions";

export type StartPipelinePlan =
  | {
      operation: "thread.start";
      path: "/api/v1/threads/{thread}/start";
      params: { path: { thread: string } };
      body: {
        expected_version: number;
        input: {
          pipeline_id: string;
          inputs?: Record<string, string>;
        };
      };
    }
  | {
      operation: "pipeline.start";
      path: "/api/v1/projects/{project}/pipelines/{pipeline}/start";
      params: { path: { project: string; pipeline: string } };
      body: {
        expected_version: number;
        input: {
          pipeline_id: string;
          inputs?: Record<string, string>;
        };
      };
    };

export interface ParsedInputsResult {
  inputs?: Record<string, string>;
  error?: string;
}

/**
 * Parses an optional inputs string entered as either a flat JSON object
 * (`{"repository":"shop/web","mode":"implement"}`) or newline-separated
 * `key=value` lines (ignoring blank lines and `#` comments).
 */
export function parsePipelineInputsText(raw: string): ParsedInputsResult {
  const trimmed = raw.trim();
  if (!trimmed) {
    return {};
  }

  if (trimmed.startsWith("{")) {
    try {
      const parsed: unknown = JSON.parse(trimmed);
      if (
        typeof parsed !== "object" ||
        parsed === null ||
        Array.isArray(parsed)
      ) {
        return { error: "Inputs JSON must be a flat object of string values." };
      }
      const out: Record<string, string> = {};
      for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
        const key = k.trim();
        if (!key) {
          return { error: "Input key cannot be empty." };
        }
        if (typeof v !== "string") {
          return { error: `Input "${key}" must have a string value.` };
        }
        out[key] = v;
      }
      return Object.keys(out).length > 0 ? { inputs: out } : {};
    } catch {
      return { error: "Invalid JSON syntax in inputs." };
    }
  }

  const out: Record<string, string> = {};
  for (const rawLine of trimmed.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) {
      continue;
    }
    const eq = line.indexOf("=");
    if (eq <= 0) {
      return {
        error: `Invalid input line "${line}" (expected key=value or JSON object).`,
      };
    }
    const key = line.slice(0, eq).trim();
    const val = line.slice(eq + 1).trim();
    if (!key) {
      return { error: `Invalid input line "${line}" (empty key).` };
    }
    out[key] = val;
  }
  return Object.keys(out).length > 0 ? { inputs: out } : {};
}

/**
 * Returns true only when a loaded thread is not in a settled terminal state
 * and may start a pipeline execution.
 */
export function canStartPipelineForThread(
  taskDetail: Pick<ThreadReadResult, "state"> | null | undefined,
): boolean {
  if (!taskDetail) return false;
  return !isSettledThreadState(taskDetail.state);
}

/**
 * Builds the exact OpenAPI request payload for starting a pipeline.
 *
 * - When an active thread is loaded, targets `POST /api/v1/threads/{thread}/start` (`thread.start`)
 *   with `expected_version: taskDetail.lifecycle_version` and `input: { pipeline_id, inputs? }`.
 *   Returns `null` if the thread is already settled.
 * - When starting a standalone pipeline without an active thread, targets
 *   `POST /api/v1/projects/{project}/pipelines/{pipeline}/start` (`pipeline.start`)
 *   with `expected_version: selectedPipeline.version` and `input: { pipeline_id, inputs? }`.
 */
export function buildStartPipelinePlan(args: {
  projectId: string | null;
  threadId: string | null;
  taskDetail:
    | (Pick<ThreadReadResult, "lifecycle_version"> & { state?: string })
    | null;
  selectedPipeline: Pick<PipelineSummaryView, "pipeline_id" | "version"> | null;
  inputs?: Record<string, string>;
}): StartPipelinePlan | null {
  const { projectId, threadId, taskDetail, selectedPipeline, inputs } = args;
  if (!selectedPipeline || !selectedPipeline.pipeline_id) {
    return null;
  }
  const hasInputs = inputs && Object.keys(inputs).length > 0;

  if (threadId && taskDetail) {
    if (taskDetail.state && isSettledThreadState(taskDetail.state)) {
      return null;
    }
    return {
      operation: "thread.start",
      path: "/api/v1/threads/{thread}/start",
      params: { path: { thread: threadId } },
      body: {
        expected_version: taskDetail.lifecycle_version,
        input: {
          pipeline_id: selectedPipeline.pipeline_id,
          ...(hasInputs ? { inputs } : {}),
        },
      },
    };
  }

  if (!projectId) {
    return null;
  }

  return {
    operation: "pipeline.start",
    path: "/api/v1/projects/{project}/pipelines/{pipeline}/start",
    params: {
      path: {
        project: projectId,
        pipeline: selectedPipeline.pipeline_id,
      },
    },
    body: {
      expected_version: selectedPipeline.version,
      input: {
        pipeline_id: selectedPipeline.pipeline_id,
        ...(hasInputs ? { inputs } : {}),
      },
    },
  };
}

export interface InspectorEventContext {
  threadId: string | null;
  currentExecutionId?: string | null;
  selectedExecutionId?: string | null;
  knownExecutionIds?: readonly string[];
}

export interface InspectorRefreshPlan {
  refreshTask: boolean;
  refreshExecutions: boolean;
  refreshExecutionDetail: boolean;
}

const NO_REFRESH_PLAN: InspectorRefreshPlan = {
  refreshTask: false,
  refreshExecutions: false,
  refreshExecutionDetail: false,
};

function asRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value === "object" && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  return undefined;
}

/**
 * Decides which Inspector queries (`taskDetail`, `executions`, `executionDetail`)
 * should refresh in response to a project SSE `StreamEvent` for the currently
 * inspected thread, without opening a duplicate SSE stream.
 */
export function shouldRefreshInspectorForProjectEvent(
  event: StreamEvent,
  ctx: InspectorEventContext,
): InspectorRefreshPlan {
  const activeThreadId = ctx.threadId?.trim();
  if (!activeThreadId) {
    return NO_REFRESH_PLAN;
  }

  const eventType = event.type.trim().toLowerCase();
  const isThreadEvent = eventType.startsWith("thread.");
  const isExecutionEvent =
    eventType.startsWith("execution.") ||
    eventType.startsWith("action.") ||
    eventType.startsWith("request.");

  if (!isThreadEvent && !isExecutionEvent) {
    return NO_REFRESH_PLAN;
  }

  const data = asRecord(event.data);
  const dataThreadId =
    data && typeof data.thread_id === "string" && data.thread_id.trim().length > 0
      ? data.thread_id.trim()
      : undefined;
  const eventThreadId =
    dataThreadId ??
    (isThreadEvent &&
    typeof event.subject_id === "string" &&
    event.subject_id.trim().length > 0
      ? event.subject_id.trim()
      : undefined);

  const dataExecutionId =
    data &&
    typeof data.execution_id === "string" &&
    data.execution_id.trim().length > 0
      ? data.execution_id.trim()
      : undefined;
  const eventExecutionId =
    dataExecutionId ??
    (isExecutionEvent &&
    typeof event.subject_id === "string" &&
    event.subject_id.trim().length > 0
      ? event.subject_id.trim()
      : undefined);

  const selectedExecId = ctx.selectedExecutionId?.trim() || null;

  if (eventThreadId) {
    if (eventThreadId !== activeThreadId) {
      return NO_REFRESH_PLAN;
    }
    return {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: Boolean(
        selectedExecId && (!eventExecutionId || eventExecutionId === selectedExecId),
      ),
    };
  }

  if (!isExecutionEvent) {
    return NO_REFRESH_PLAN;
  }

  const matchesActiveExecution = Boolean(
    eventExecutionId &&
      (eventExecutionId === ctx.currentExecutionId ||
        eventExecutionId === selectedExecId ||
        ctx.knownExecutionIds?.includes(eventExecutionId)),
  );

  if (matchesActiveExecution) {
    return {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: Boolean(
        selectedExecId && (!eventExecutionId || eventExecutionId === selectedExecId),
      ),
    };
  }

  // Canonical execution/request SSE events often omit thread_id; newly queued/started
  // executions or request gate events may belong to the active thread before taskDetail
  // has been refreshed.
  if (
    eventType === "execution.queued" ||
    eventType === "execution.started" ||
    eventType === "action.requested" ||
    eventType === "request.resolved"
  ) {
    return {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: false,
    };
  }

  return NO_REFRESH_PLAN;
}

export interface InspectorTransientState {
  completeReason: string;
  replyAnswer: string;
  pipelineInputsText: string;
  showPipelineInputs: boolean;
  actionFeedback: string | null;
  resolveNote: string;
  resolveFeedback: string | null;
  manualKvInput: string;
}

export const INITIAL_INSPECTOR_TRANSIENT_STATE: InspectorTransientState = {
  completeReason: "",
  replyAnswer: "",
  pipelineInputsText: "",
  showPipelineInputs: false,
  actionFeedback: null,
  resolveNote: "",
  resolveFeedback: null,
  manualKvInput: "",
};

export type InspectorTransientAction =
  | { type: "SET_COMPLETE_REASON"; value: string }
  | { type: "SET_REPLY_ANSWER"; value: string }
  | { type: "SET_PIPELINE_INPUTS_TEXT"; value: string }
  | { type: "TOGGLE_PIPELINE_INPUTS" }
  | { type: "SET_ACTION_FEEDBACK"; value: string | null }
  | { type: "SET_RESOLVE_NOTE"; value: string }
  | { type: "SET_RESOLVE_FEEDBACK"; value: string | null }
  | { type: "SET_MANUAL_KV_INPUT"; value: string }
  | { type: "RESET_FOR_THREAD" }
  | { type: "RESET_FOR_EXECUTION" }
  | { type: "RESET_FOR_ACTION" };

/**
 * Pure reducer managing transient Inspector form inputs and action feedback so
 * switching `threadId`, `selectedExecutionId`, or `selectedActionId` always
 * clears stale drafts and stale status/error banners.
 */
export function inspectorTransientReducer(
  state: InspectorTransientState,
  action: InspectorTransientAction,
): InspectorTransientState {
  switch (action.type) {
    case "SET_COMPLETE_REASON":
      return { ...state, completeReason: action.value };
    case "SET_REPLY_ANSWER":
      return { ...state, replyAnswer: action.value };
    case "SET_PIPELINE_INPUTS_TEXT":
      return { ...state, pipelineInputsText: action.value };
    case "TOGGLE_PIPELINE_INPUTS":
      return { ...state, showPipelineInputs: !state.showPipelineInputs };
    case "SET_ACTION_FEEDBACK":
      return { ...state, actionFeedback: action.value };
    case "SET_RESOLVE_NOTE":
      return { ...state, resolveNote: action.value };
    case "SET_RESOLVE_FEEDBACK":
      return { ...state, resolveFeedback: action.value };
    case "SET_MANUAL_KV_INPUT":
      return { ...state, manualKvInput: action.value };
    case "RESET_FOR_THREAD":
      return INITIAL_INSPECTOR_TRANSIENT_STATE;
    case "RESET_FOR_EXECUTION":
    case "RESET_FOR_ACTION":
      if (state.resolveNote === "" && state.resolveFeedback === null) {
        return state;
      }
      return {
        ...state,
        resolveNote: "",
        resolveFeedback: null,
      };
  }
}

/**
 * Selects a KV artifact URI and ensures the Inspector switches to the Artifacts tab.
 */
export function openKvArtifactInInspector(
  uri: string,
  onSelectKvUri: (uri: string | null) => void,
  onTabChange: (tab: InspectorTabId) => void,
): void {
  onSelectKvUri(uri);
  onTabChange("artifacts");
}

export interface ResolvedPipelineName {
  name: string;
  rawId: string;
  isResolved: boolean;
}

/**
 * Resolves a raw pipeline ID (e.g. `pip-6f12...`) to its human-friendly name
 * from the project's loaded pipeline summaries, preserving the raw ID for
 * tooltips and copy actions.
 */
export function resolvePipelineDisplayName(
  pipelineId: string | null | undefined,
  pipelines?: readonly Pick<PipelineSummaryView, "pipeline_id" | "name">[],
): ResolvedPipelineName | null {
  const rawId = pipelineId?.trim();
  if (!rawId) return null;
  const match = pipelines?.find((p) => p.pipeline_id === rawId);
  const friendly = match?.name?.trim();
  if (friendly) {
    return { name: friendly, rawId, isResolved: true };
  }
  return { name: rawId, rawId, isResolved: false };
}

const TERMINAL_EXECUTION_STATES = new Set([
  "succeeded",
  "completed",
  "complete",
  "done",
  "failed",
  "cancelled",
  "canceled",
  "timed_out",
  "aborted",
]);

/**
 * Returns true when an execution state string represents a finished terminal run.
 */
export function isTerminalExecutionState(
  state: string | null | undefined,
): boolean {
  if (!state) return false;
  return TERMINAL_EXECUTION_STATES.has(state.trim().toLowerCase());
}

export interface OverviewRunLabelResult {
  label: "Active Run" | "Latest Run";
  executionState: string | null;
}

/**
 * Derives the Inspector Overview label for `taskDetail.current_execution` so
 * settled threads or finished executions display `"Latest Run"` rather than a
 * stale `"Active Run"` / `"Active Execution"` label.
 */
export function deriveOverviewRunLabel(args: {
  threadState: string | null | undefined;
  executionState?: string | null;
  hasFailedThreadInbox?: boolean;
}): OverviewRunLabelResult {
  const settled = Boolean(
    args.threadState && isSettledThreadState(args.threadState),
  );
  const knownState =
    args.executionState?.trim() ||
    (args.hasFailedThreadInbox ? "failed" : "");
  const executionState = knownState || null;
  const terminalExec = isTerminalExecutionState(executionState);
  return {
    label: settled || terminalExec ? "Latest Run" : "Active Run",
    executionState,
  };
}

export interface PipelineStartPermission {
  allowed: boolean;
  isRetryOnly: boolean;
  disabledReason: string | null;
}

/**
 * Derives whether the current principal may invoke `Start Pipeline` on an open
 * thread (`admin`/`engineer` always; `operator` only to retry a failed latest run).
 */
export function getPipelineStartPermission(args: {
  whoami: WhoamiLike | null | undefined;
  projectId: string | null | undefined;
  isFailedLatestRun: boolean;
}): PipelineStartPermission {
  if (!args.whoami) {
    return { allowed: true, isRetryOnly: false, disabledReason: null };
  }
  const caps = getThreadRoleCapabilities(args.whoami, args.projectId);
  if (caps.canStartPipeline) {
    return { allowed: true, isRetryOnly: false, disabledReason: null };
  }
  if (caps.canRetryFailedRun) {
    if (args.isFailedLatestRun) {
      return { allowed: true, isRetryOnly: true, disabledReason: null };
    }
    return {
      allowed: false,
      isRetryOnly: true,
      disabledReason:
        "Starting a pipeline requires engineer role (operators may retry failed runs).",
    };
  }
  return {
    allowed: false,
    isRetryOnly: false,
    disabledReason: "Starting a pipeline requires engineer role.",
  };
}

/**
 * Returns true when a KV artifact MIME content type represents Markdown text.
 */
export function isMarkdownContentType(
  contentType: string | null | undefined,
): boolean {
  if (!contentType) return false;
  return contentType.trim().toLowerCase().includes("markdown");
}
