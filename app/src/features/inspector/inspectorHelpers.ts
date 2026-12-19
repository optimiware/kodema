import type { StreamEvent, components } from "@kodema/sdk";
import {
  hasRoleForAssignment,
  getThreadRoleCapabilities,
  type WhoamiLike,
} from "../../lib/rbac.js";
import { isSettledThreadState } from "../sidebar/sidebarState.js";
import { currentCheck, matchesCandidate } from "../thread/threadState.js";

export type ReviewRequest = Pick<
  components["schemas"]["InboxItem"],
  | "thread_id"
  | "execution_id"
  | "action_id"
  | "assignment"
  | "version"
  | "subject"
  | "stale"
  | "stale_reason"
  | "current_ref_commit"
>;

function isCommit(value?: string): value is string {
  return (
    !!value &&
    /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(value) &&
    !/^0+$/.test(value)
  );
}

// Legacy execution.inspect omits the verified ref-head observation carried by
// the inbox. Never borrow it from another request or action version.
export function withInboxObservation(
  request: ReviewRequest,
  items: readonly ReviewRequest[],
): ReviewRequest {
  const item = items.find(
    (i) =>
      i.execution_id === request.execution_id &&
      i.action_id === request.action_id,
  );
  if (!item || request.stale !== undefined) return request;
  if (
    item.version !== request.version ||
    item.assignment !== request.assignment ||
    JSON.stringify(item.subject) !== JSON.stringify(request.subject)
  ) {
    return { ...request, stale: true, stale_reason: "unavailable" };
  }
  return {
    ...request,
    stale: item.stale,
    stale_reason: item.stale_reason,
    current_ref_commit: item.current_ref_commit,
  };
}

export function reviewEligibility(
  thread: ThreadReadResult | null,
  request: ReviewRequest,
  whoami: WhoamiLike | null | undefined,
  project: string | null,
) {
  const subject = request.subject?.fields ?? [];
  const fields = Object.fromEntries(subject.map((f) => [f.name, f.value]));
  const authorized = Boolean(
    project &&
    thread &&
    thread.state === "open" &&
    (!request.thread_id || request.thread_id === thread.thread_id) &&
    request.execution_id &&
    request.action_id &&
    request.version > 0 &&
    hasRoleForAssignment(whoami, project, request.assignment),
  );
  let reason = request.stale_reason || (request.stale ? "unavailable" : "");
  if (!request.subject?.fields?.length) reason = "unavailable";
  const git = fields.operation === "git.ref.update";
  const coding = git && thread?.base_commit;
  const base = fields.expected_base;
  const unborn = base === "" || /^(?:0{40}|0{64})$/.test(base ?? "");
  const current = request.current_ref_commit;
  const exactGit =
    git &&
    subject.length === Object.keys(fields).length &&
    subject.every((f) => f.kind === "string") &&
    fields.resource &&
    fields.ref &&
    isCommit(fields.candidate) &&
    (isCommit(base) || (!coding && unborn));
  if (git && !exactGit) reason = "unavailable";
  if (coding && thread && exactGit) {
    const evidence = thread.checks?.some(
      (c) =>
        (currentCheck(thread, c) ||
          (request.stale &&
            reason === "target_moved" &&
            c.stale_reason === "target_moved" &&
            matchesCandidate(thread, c))) &&
        c.kind === "review" &&
        c.status === "pending" &&
        c.execution_id === request.execution_id &&
        c.expected_base === fields.expected_base &&
        c.reviewed_candidate === fields.candidate &&
        c.target_ref === fields.ref,
    );
    if (!fields.candidate || fields.candidate !== thread.work_commit)
      reason = "stale_candidate";
    else if (
      reason !== "superseded" &&
      reason !== "stale_candidate" &&
      (!evidence ||
        !fields.expected_base ||
        fields.resource !== thread.repository_resource_id ||
        fields.ref !== thread.target_ref)
    )
      reason = "unavailable";
  }
  // Legacy Git requests carry the ref-head diagnostic rather than a reason
  // code. Bind that diagnostic to this exact subject and verified live OID.
  const moved = coding
    ? reason === "target_moved"
    : reason ===
      `ref ${fields.ref} on ${fields.resource} moved from expected_base ${unborn ? "<unborn>" : base} to ${current}`;
  const acknowledge = Boolean(
    authorized &&
    exactGit &&
    request.stale &&
    moved &&
    isCommit(current) &&
    current.length === fields.candidate?.length &&
    current !== base,
  );
  return {
    git,
    authorized,
    reason,
    acknowledge,
    canPass: authorized && !reason,
    key: JSON.stringify([
      project,
      thread?.thread_id,
      thread?.work_revision,
      thread?.work_commit,
      thread?.work_ref,
      request.execution_id,
      request.action_id,
      request.version,
      request.current_ref_commit,
      request.subject,
      reason,
      authorized,
      whoami?.principal_id,
    ]),
  };
}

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
  if (
    eventType === "git.ref.updated" ||
    event.report_type === "git.ref.updated" ||
    eventType.startsWith("turn.") ||
    eventType.startsWith("project.coding_defaults.")
  ) {
    return {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: Boolean(ctx.selectedExecutionId),
    };
  }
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
    eventType === "action.succeeded" ||
    eventType === "action.failed" ||
    eventType === "action.cancelled" ||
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
  manualKvInput: string;
}

export const INITIAL_INSPECTOR_TRANSIENT_STATE: InspectorTransientState = {
  completeReason: "",
  replyAnswer: "",
  pipelineInputsText: "",
  showPipelineInputs: false,
  actionFeedback: null,
  manualKvInput: "",
};

export type InspectorTransientAction =
  | { type: "SET_COMPLETE_REASON"; value: string }
  | { type: "SET_REPLY_ANSWER"; value: string }
  | { type: "SET_PIPELINE_INPUTS_TEXT"; value: string }
  | { type: "TOGGLE_PIPELINE_INPUTS" }
  | { type: "SET_ACTION_FEEDBACK"; value: string | null }
  | { type: "SET_MANUAL_KV_INPUT"; value: string }
  | { type: "RESET_FOR_THREAD" };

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
    case "SET_MANUAL_KV_INPUT":
      return { ...state, manualKvInput: action.value };
    case "RESET_FOR_THREAD":
      return INITIAL_INSPECTOR_TRANSIENT_STATE;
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
