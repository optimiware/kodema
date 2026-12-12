import {
  reconcileFrames,
  type DeltaBatch,
  type DeltaBatcher,
  type LiveFrame,
  type PresenceEntry,
  type ReconciledThreadFrame,
  type ThreadFrame,
  type ThreadSettledEvent,
  type TurnView,
} from "@kodema/sdk";
import { isUnifiedDiff } from "../inspector/kvUtils.js";

export { isUnifiedDiff };

export interface ThreadDisplayFrame extends ReconciledThreadFrame {
  /** Set when an optimistic publish request fails before reaching the server. */
  failed?: boolean;
  /** Human-readable error message for failed optimistic frames. */
  errorMessage?: string;
  /** Server delivery status when frame was accepted with delayed room delivery. */
  deliveryStatus?: "delivered" | "pending" | string;
}

export type ThreadStreamStatus =
  | "idle"
  | "connecting"
  | "replaying"
  | "live"
  | "reconnecting"
  | "settled"
  | "error";

export const MAX_ACTIVITY_STEPS_PER_KEY = 200;

export interface TranscriptStep {
  seq: number;
  phase: string; // "tool_use" | "tool_result" | "progress" | "error"
  tool?: string;
  tool_id?: string;
  detail?: string;
  status?: string; // "running" | "ok" | "error"
  ts?: string;
}

export interface TurnTranscript {
  duration_ms?: number;
  tool_count?: number;
  command_count?: number;
  steps?: TranscriptStep[];
  tool_summary?: string[];
}

export interface LiveActivityStep {
  id: string;
  seq: number;
  phase: string;
  tool?: string;
  toolId?: string;
  detail?: string;
  resultDetail?: string;
  status: string;
  ts: string;
}

export interface LiveActivityBucket {
  key: string;
  author: string;
  turnId?: string;
  executionId?: string;
  actionId?: string;
  mode?: string;
  steps: LiveActivityStep[];
  startedAt: string;
  updatedAt: string;
}

export interface ThreadRoomState {
  frames: ThreadDisplayFrame[];
  deltas: DeltaBatch[];
  presence: PresenceEntry[];
  activities: Record<string, LiveActivityBucket>;
  streamStatus: ThreadStreamStatus;
  reconnectAttempt: number;
  overflowDropped: number;
  settledInfo: ThreadSettledEvent | null;
  error: string | null;
}

export const INITIAL_THREAD_ROOM_STATE: ThreadRoomState = {
  frames: [],
  deltas: [],
  presence: [],
  activities: {},
  streamStatus: "idle",
  reconnectAttempt: 0,
  overflowDropped: 0,
  settledInfo: null,
  error: null,
};

export type ThreadRoomAction =
  | { type: "RESET" }
  | {
      type: "STREAM_STATUS";
      status: ThreadStreamStatus;
      reconnectAttempt?: number;
    }
  | { type: "FRAME_RECEIVED"; frame: ThreadFrame }
  | { type: "OPTIMISTIC_ADD"; frame: ThreadDisplayFrame }
  | {
      type: "OPTIMISTIC_COMMITTED";
      id: string;
      seq: number;
      ts: string;
    }
  | {
      type: "OPTIMISTIC_PENDING_DELIVERY";
      id: string;
      ts?: string;
    }
  | { type: "OPTIMISTIC_FAILED"; id: string; errorMessage: string }
  | { type: "OPTIMISTIC_RETRY"; id: string }
  | { type: "OPTIMISTIC_DISMISS"; id: string }
  | { type: "CAUGHT_UP"; lastSeq: number }
  | { type: "DELTAS_UPDATED"; deltas: DeltaBatch[] }
  | { type: "PRESENCE_CHANGED"; presence: PresenceEntry[] }
  | { type: "ACTIVITY_RECEIVED"; live: LiveFrame }
  | { type: "CLEAR_TURN_ACTIVITY"; turnId: string }
  | { type: "LIVE_OVERFLOW"; dropped: number }
  | { type: "DISMISS_OVERFLOW" }
  | { type: "SETTLED"; settled: ThreadSettledEvent }
  | { type: "ERROR"; message: string };

const OFFLINE_PRESENCE_STATUSES = new Set([
  "left",
  "offline",
  "inactive",
  "stopped",
]);

export function isOfflinePresenceEntry(entry: PresenceEntry): boolean {
  if (
    typeof entry.meta?.active === "string" &&
    entry.meta.active.trim().toLowerCase() === "false"
  ) {
    return true;
  }
  const status = (entry.status ?? entry.meta?.status ?? "").trim().toLowerCase();
  return OFFLINE_PRESENCE_STATUSES.has(status);
}

export function filterActivePresence(
  entries: readonly PresenceEntry[],
): PresenceEntry[] {
  return entries.filter((entry) => !isOfflinePresenceEntry(entry));
}

export function isAgentAuthor(author: string): boolean {
  return /^(service|agent|execution)[:/]/i.test(author.trim());
}

export function isAgentPresenceEntry(entry: PresenceEntry): boolean {
  if (isAgentAuthor(entry.author)) {
    return true;
  }
  return Boolean(entry.meta?.mode?.trim() || entry.meta?.execution_id?.trim());
}

export function partitionPresence(entries: readonly PresenceEntry[]): {
  humans: PresenceEntry[];
  agents: PresenceEntry[];
} {
  const active = filterActivePresence(entries);
  const humans: PresenceEntry[] = [];
  const agents: PresenceEntry[] = [];
  for (const entry of active) {
    if (isAgentPresenceEntry(entry)) {
      agents.push(entry);
    } else {
      humans.push(entry);
    }
  }
  return { humans, agents };
}

export function activityBucketKey(
  author: string,
  executionId?: string,
  turnId?: string,
): string {
  const cleanAuthor = author.trim();
  const cleanTurn = turnId?.trim();
  if (cleanTurn) {
    return `${cleanAuthor}::turn:${cleanTurn}`;
  }
  const cleanExec = executionId?.trim();
  return cleanExec ? `${cleanAuthor}::${cleanExec}` : cleanAuthor;
}

function applyLiveActivity(
  activities: Record<string, LiveActivityBucket>,
  live: LiveFrame,
): Record<string, LiveActivityBucket> {
  if (live.kind !== "activity") {
    return activities;
  }
  const author = live.author.trim();
  if (!author) {
    return activities;
  }

  const turnId = live.meta?.turn_id?.trim() || undefined;
  const executionId = live.meta?.execution_id?.trim() || undefined;
  const actionId = live.meta?.action_id?.trim() || undefined;
  const mode = live.meta?.mode?.trim() || undefined;
  const phase = live.meta?.phase?.trim().toLowerCase() || "progress";
  const tool = live.meta?.tool?.trim() || undefined;
  const toolId = live.meta?.tool_id?.trim() || undefined;
  const rawStatus = live.meta?.status?.trim().toLowerCase();
  const status =
    rawStatus ||
    (phase === "error"
      ? "error"
      : phase === "tool_result"
        ? "ok"
        : "running");
  const detail = live.body?.trim() || undefined;
  const ts = live.ts || "";

  const key = activityBucketKey(author, executionId, turnId);
  const prev = activities[key];
  const prevSteps = prev ? prev.steps : [];

  const parsedSeq = live.meta?.seq ? Number.parseInt(live.meta.seq, 10) : NaN;
  const seq = Number.isFinite(parsedSeq) ? parsedSeq : prevSteps.length + 1;

  let nextSteps: LiveActivityStep[];

  if (toolId) {
    let existingIdx = -1;
    for (let i = prevSteps.length - 1; i >= 0; i -= 1) {
      if (prevSteps[i]!.toolId === toolId) {
        existingIdx = i;
        break;
      }
    }

    if (existingIdx >= 0) {
      const target = prevSteps[existingIdx]!;
      const updatedStep: LiveActivityStep = {
        ...target,
        phase,
        status,
        ts: ts || target.ts,
        ...(tool ? { tool } : {}),
        ...(phase === "tool_result"
          ? {
              ...(target.detail ? {} : detail ? { detail } : {}),
              ...(detail && detail !== target.detail
                ? { resultDetail: detail }
                : {}),
            }
          : detail
            ? { detail }
            : {}),
      };
      nextSteps = prevSteps.map((step, idx) =>
        idx === existingIdx ? updatedStep : step,
      );
    } else {
      const newStep: LiveActivityStep = {
        id: toolId,
        seq,
        phase,
        status,
        ts,
        ...(tool ? { tool } : {}),
        toolId,
        ...(detail ? { detail } : {}),
      };
      nextSteps = [...prevSteps, newStep];
    }
  } else {
    const newStep: LiveActivityStep = {
      id: `${phase}:${seq}:${prevSteps.length}`,
      seq,
      phase,
      status,
      ts,
      ...(tool ? { tool } : {}),
      ...(detail ? { detail } : {}),
    };
    nextSteps = [...prevSteps, newStep];
  }

  if (nextSteps.length > MAX_ACTIVITY_STEPS_PER_KEY) {
    nextSteps = nextSteps.slice(nextSteps.length - MAX_ACTIVITY_STEPS_PER_KEY);
  }

  const nextBucket: LiveActivityBucket = {
    key,
    author,
    ...(turnId ? { turnId } : prev?.turnId ? { turnId: prev.turnId } : {}),
    ...(executionId ? { executionId } : prev?.executionId ? { executionId: prev.executionId } : {}),
    ...(actionId ? { actionId } : prev?.actionId ? { actionId: prev.actionId } : {}),
    ...(mode ? { mode } : prev?.mode ? { mode: prev.mode } : {}),
    steps: nextSteps,
    startedAt: prev?.startedAt || ts,
    updatedAt: ts || prev?.updatedAt || "",
  };

  return {
    ...activities,
    [key]: nextBucket,
  };
}

function clearActivitiesForTurnId(
  activities: Record<string, LiveActivityBucket>,
  turnId: string,
): Record<string, LiveActivityBucket> {
  const cleanTurn = turnId.trim();
  if (!cleanTurn) return activities;
  const keys = Object.keys(activities);
  if (keys.length === 0) return activities;

  let removedAny = false;
  const next: Record<string, LiveActivityBucket> = {};
  for (const key of keys) {
    const bucket = activities[key]!;
    if (bucket.turnId === cleanTurn) {
      removedAny = true;
      continue;
    }
    next[key] = bucket;
  }
  return removedAny ? next : activities;
}

function clearActivitiesForAgentFrame(
  activities: Record<string, LiveActivityBucket>,
  frame: ThreadFrame,
): Record<string, LiveActivityBucket> {
  if (frame.kind !== "agent") {
    return activities;
  }
  const keys = Object.keys(activities);
  if (keys.length === 0) {
    return activities;
  }

  const frameAuthor = frame.author.trim();
  const frameTurnId = frame.meta?.turn_id?.trim() || undefined;
  const frameExecId = frame.meta?.execution_id?.trim() || undefined;

  if (frameTurnId) {
    const hasExactTurnBucket = keys.some(
      (k) => activities[k]?.turnId === frameTurnId,
    );
    let removedAny = false;
    const next: Record<string, LiveActivityBucket> = {};
    for (const key of keys) {
      const bucket = activities[key]!;
      if (bucket.turnId === frameTurnId) {
        removedAny = true;
        continue;
      }
      // Never wipe a sibling turn that has a different turn_id.
      if (bucket.turnId) {
        next[key] = bucket;
        continue;
      }
      // Only fall back to clearing an untagged author bucket when no exact
      // turn_id bucket was present.
      if (!hasExactTurnBucket && bucket.author === frameAuthor) {
        const matchesExec =
          !frameExecId ||
          !bucket.executionId ||
          bucket.executionId === frameExecId;
        if (matchesExec) {
          removedAny = true;
          continue;
        }
      }
      next[key] = bucket;
    }
    return removedAny ? next : activities;
  }

  let removedAny = false;
  const next: Record<string, LiveActivityBucket> = {};

  for (const key of keys) {
    const bucket = activities[key]!;
    const matchesAuthor = bucket.author === frameAuthor;
    const matchesExec =
      !frameExecId ||
      !bucket.executionId ||
      bucket.executionId === frameExecId;
    if (matchesAuthor && matchesExec) {
      removedAny = true;
      continue;
    }
    next[key] = bucket;
  }

  return removedAny ? next : activities;
}

const COMMAND_TOOL_NAMES = new Set([
  "bash",
  "sh",
  "zsh",
  "shell",
  "exec",
  "command",
  "run_command",
  "run_shell_command",
  "execute_command",
  "command_execution",
  "sandbox_exec",
  "sandbox_bash",
  "sandbox_shell",
  "terminal",
]);

export function isCommandToolName(tool?: string): boolean {
  if (!tool) return false;
  const name = tool.trim().toLowerCase();
  if (!name) return false;
  if (COMMAND_TOOL_NAMES.has(name)) {
    return true;
  }
  for (const sep of ["__", ".", "/", ":"]) {
    const idx = name.lastIndexOf(sep);
    if (idx >= 0 && idx + sep.length < name.length) {
      if (COMMAND_TOOL_NAMES.has(name.slice(idx + sep.length))) {
        return true;
      }
    }
  }
  if (name.startsWith("sandbox_")) {
    return COMMAND_TOOL_NAMES.has(name.slice("sandbox_".length));
  }
  return false;
}

export function summarizeActivitySteps(steps: readonly LiveActivityStep[]): {
  toolCount: number;
  commandCount: number;
  label: string;
} {
  let toolCount = 0;
  let commandCount = 0;
  for (const step of steps) {
    const isToolPhase =
      step.phase === "tool_use" ||
      step.phase === "tool_result" ||
      Boolean(step.tool);
    if (!isToolPhase) continue;
    if (isCommandToolName(step.tool)) {
      commandCount += 1;
    } else {
      toolCount += 1;
    }
  }

  const parts: string[] = [];
  if (toolCount > 0) {
    parts.push(`${toolCount} ${toolCount === 1 ? "tool" : "tools"}`);
  }
  if (commandCount > 0) {
    parts.push(`${commandCount} ${commandCount === 1 ? "command" : "commands"}`);
  }
  return {
    toolCount,
    commandCount,
    label: parts.length > 0 ? `Working · ${parts.join(", ")}` : "Working…",
  };
}

export function formatDurationMs(ms: number): string {
  if (!Number.isFinite(ms) || ms < 0) return "";
  if (ms < 1000) return "<1s";
  const totalSec = Math.round(ms / 1000);
  if (totalSec < 60) return `${totalSec}s`;
  const mins = Math.floor(totalSec / 60);
  const remSec = totalSec % 60;
  return remSec > 0 ? `${mins}m ${remSec}s` : `${mins}m`;
}

export function formatAgentWorkSummary(
  meta?: Record<string, string>,
): string | null {
  if (!meta) return null;
  const rawDuration = meta.duration_ms?.trim();
  const rawTools = meta.tool_count?.trim();
  const rawCommands = meta.command_count?.trim();

  const durationMs =
    rawDuration !== undefined && /^\d+$/.test(rawDuration)
      ? Number.parseInt(rawDuration, 10)
      : null;
  const toolCount =
    rawTools !== undefined && /^\d+$/.test(rawTools)
      ? Number.parseInt(rawTools, 10)
      : null;
  const commandCount =
    rawCommands !== undefined && /^\d+$/.test(rawCommands)
      ? Number.parseInt(rawCommands, 10)
      : null;

  if (durationMs === null && toolCount === null && commandCount === null) {
    return null;
  }

  const countParts: string[] = [];
  if (commandCount !== null && commandCount > 0) {
    countParts.push(
      `${commandCount} ${commandCount === 1 ? "command" : "commands"}`,
    );
  }
  if (toolCount !== null && toolCount > 0) {
    countParts.push(`${toolCount} ${toolCount === 1 ? "tool" : "tools"}`);
  }

  const durationStr =
    durationMs !== null ? `Worked for ${formatDurationMs(durationMs)}` : null;

  if (durationStr && countParts.length > 0) {
    return `${durationStr} · ${countParts.join(", ")}`;
  }
  if (durationStr) {
    return durationStr;
  }
  if (countParts.length > 0) {
    return `Worked · ${countParts.join(", ")}`;
  }
  if (toolCount === 0 && commandCount === 0) {
    return "Worked · 0 tools";
  }
  return null;
}

export function correlateTranscriptSteps(
  steps: readonly TranscriptStep[],
): LiveActivityStep[] {
  const out: LiveActivityStep[] = [];
  for (let i = 0; i < steps.length; i += 1) {
    const raw = steps[i]!;
    const phase = raw.phase.trim().toLowerCase() || "progress";
    const tool = raw.tool?.trim() || undefined;
    const toolId = raw.tool_id?.trim() || undefined;
    const detail = raw.detail?.trim() || undefined;
    const status =
      raw.status?.trim().toLowerCase() ||
      (phase === "error"
        ? "error"
        : phase === "tool_result"
          ? "ok"
          : "running");
    const ts = raw.ts || "";

    if (toolId) {
      let existingIdx = -1;
      for (let j = out.length - 1; j >= 0; j -= 1) {
        if (out[j]!.toolId === toolId) {
          existingIdx = j;
          break;
        }
      }
      if (existingIdx >= 0) {
        const target = out[existingIdx]!;
        out[existingIdx] = {
          ...target,
          phase,
          status,
          ts: ts || target.ts,
          ...(tool ? { tool } : {}),
          ...(phase === "tool_result"
            ? {
                ...(target.detail ? {} : detail ? { detail } : {}),
                ...(detail && detail !== target.detail
                  ? { resultDetail: detail }
                  : {}),
              }
            : detail
              ? { detail }
              : {}),
        };
        continue;
      }
    }

    out.push({
      id: toolId || `${phase}:${raw.seq}:${i}`,
      seq: raw.seq,
      phase,
      status,
      ts,
      ...(tool ? { tool } : {}),
      ...(toolId ? { toolId } : {}),
      ...(detail ? { detail } : {}),
    });
  }
  return out;
}

export function parseTurnTranscript(raw: string): TurnTranscript | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      return null;
    }
    const obj = parsed as Record<string, unknown>;
    const out: TurnTranscript = {};
    if (typeof obj.duration_ms === "number" && Number.isFinite(obj.duration_ms)) {
      out.duration_ms = obj.duration_ms;
    }
    if (typeof obj.tool_count === "number" && Number.isFinite(obj.tool_count)) {
      out.tool_count = obj.tool_count;
    }
    if (
      typeof obj.command_count === "number" &&
      Number.isFinite(obj.command_count)
    ) {
      out.command_count = obj.command_count;
    }
    if (Array.isArray(obj.steps)) {
      const steps: TranscriptStep[] = [];
      for (let i = 0; i < obj.steps.length; i += 1) {
        const rawStep = obj.steps[i];
        if (
          typeof rawStep !== "object" ||
          rawStep === null ||
          Array.isArray(rawStep)
        ) {
          continue;
        }
        const s = rawStep as Record<string, unknown>;
        steps.push({
          seq: typeof s.seq === "number" && Number.isFinite(s.seq) ? s.seq : i + 1,
          phase: typeof s.phase === "string" ? s.phase : "progress",
          ...(typeof s.tool === "string" ? { tool: s.tool } : {}),
          ...(typeof s.tool_id === "string" ? { tool_id: s.tool_id } : {}),
          ...(typeof s.detail === "string" ? { detail: s.detail } : {}),
          ...(typeof s.status === "string" ? { status: s.status } : {}),
          ...(typeof s.ts === "string" ? { ts: s.ts } : {}),
        });
      }
      out.steps = steps;
    }
    if (Array.isArray(obj.tool_summary)) {
      out.tool_summary = obj.tool_summary.filter(
        (item): item is string => typeof item === "string" && item.trim().length > 0,
      );
    }
    return out;
  } catch {
    return null;
  }
}

export interface ParsedDiffFrameMeta {
  label: string;
  additions?: string;
  deletions?: string;
  filesCount?: number;
  filesLabel?: string;
}

/**
 * Normalizes `kind: "diff"` frame metadata emitted by either patch publishers
 * (`file`/`path`, `additions`/`deletions`) or `harness.BuildDiffRequest`
 * (`branch`, `head`/`commit`, `files`, `added`, `deleted`).
 */
export function parseDiffFrameMeta(
  meta?: Record<string, string>,
): ParsedDiffFrameMeta {
  const file = meta?.file?.trim();
  const path = meta?.path?.trim();
  const branch = meta?.branch?.trim();
  const head = (meta?.head?.trim() || meta?.commit?.trim()) || "";
  const shortHead = head ? (head.length > 7 ? head.slice(0, 7) : head) : "";

  let label = "Diff";
  if (file) {
    label = file;
  } else if (path) {
    label = path;
  } else if (branch) {
    label = shortHead ? `${branch} (${shortHead})` : branch;
  }

  const additions = (meta?.additions?.trim() || meta?.added?.trim()) || undefined;
  const deletions = (meta?.deletions?.trim() || meta?.deleted?.trim()) || undefined;

  const rawFiles = meta?.files?.trim();
  let filesCount: number | undefined;
  let filesLabel: string | undefined;
  if (rawFiles && /^\d+$/.test(rawFiles)) {
    filesCount = Number.parseInt(rawFiles, 10);
    filesLabel = `${filesCount} ${filesCount === 1 ? "file" : "files"}`;
  }

  return {
    label,
    ...(additions !== undefined ? { additions } : {}),
    ...(deletions !== undefined ? { deletions } : {}),
    ...(filesCount !== undefined ? { filesCount, filesLabel } : {}),
  };
}

function mergePreservingFailures(
  existing: readonly ThreadDisplayFrame[],
  incoming: ThreadDisplayFrame | readonly ThreadDisplayFrame[],
): ThreadDisplayFrame[] {
  const failureMap = new Map<string, string>();
  const pendingDeliveryMap = new Map<string, string>();
  for (const f of existing) {
    if (f.failed) {
      failureMap.set(f.id, f.errorMessage ?? "Failed to send");
    }
    if (f.pending && f.deliveryStatus) {
      pendingDeliveryMap.set(f.id, f.deliveryStatus);
    }
  }

  const reconciled = reconcileFrames(existing, incoming);
  return reconciled.map((frame) => {
    if (!frame.pending) {
      return frame;
    }
    let next: ThreadDisplayFrame = frame;
    if (failureMap.has(frame.id)) {
      next = {
        ...next,
        failed: true,
        errorMessage: failureMap.get(frame.id),
      };
    }
    if (!next.deliveryStatus && pendingDeliveryMap.has(frame.id)) {
      next = {
        ...next,
        deliveryStatus: pendingDeliveryMap.get(frame.id),
      };
    }
    return next;
  });
}

export function threadRoomReducer(
  state: ThreadRoomState,
  action: ThreadRoomAction,
): ThreadRoomState {
  switch (action.type) {
    case "RESET":
      return { ...INITIAL_THREAD_ROOM_STATE, activities: {} };

    case "STREAM_STATUS":
      return {
        ...state,
        streamStatus: action.status,
        reconnectAttempt: action.reconnectAttempt ?? 0,
        ...(action.status === "live" || action.status === "replaying"
          ? { error: null }
          : {}),
      };

    case "FRAME_RECEIVED": {
      const nextFrames = mergePreservingFailures(state.frames, action.frame);
      const nextActivities = clearActivitiesForAgentFrame(
        state.activities,
        action.frame,
      );
      return {
        ...state,
        frames: nextFrames,
        activities: nextActivities,
      };
    }

    case "OPTIMISTIC_ADD": {
      const nextFrames = mergePreservingFailures(state.frames, {
        ...action.frame,
        pending: true,
      });
      return {
        ...state,
        frames: nextFrames,
      };
    }

    case "OPTIMISTIC_COMMITTED": {
      const target = state.frames.find((f) => f.id === action.id);
      if (!target) {
        return state;
      }
      const committed: ThreadFrame = {
        id: target.id,
        seq: action.seq,
        ts: action.ts || target.ts,
        author: target.author,
        kind: target.kind,
        ...(target.body !== undefined ? { body: target.body } : {}),
        ...(target.mentions !== undefined ? { mentions: target.mentions } : {}),
        ...(target.refs !== undefined ? { refs: target.refs } : {}),
        ...(target.meta !== undefined ? { meta: target.meta } : {}),
      };
      return {
        ...state,
        frames: mergePreservingFailures(state.frames, committed),
      };
    }

    case "OPTIMISTIC_PENDING_DELIVERY": {
      return {
        ...state,
        frames: state.frames.map((frame) => {
          if (frame.id !== action.id || !frame.pending) return frame;
          const { failed: _f, errorMessage: _e, ...rest } = frame;
          return {
            ...rest,
            ...(action.ts ? { ts: action.ts } : {}),
            pending: true,
            deliveryStatus: "pending",
          };
        }),
      };
    }

    case "OPTIMISTIC_FAILED": {
      return {
        ...state,
        frames: state.frames.map((frame) =>
          frame.id === action.id && frame.pending
            ? { ...frame, failed: true, errorMessage: action.errorMessage }
            : frame,
        ),
      };
    }

    case "OPTIMISTIC_RETRY": {
      return {
        ...state,
        frames: state.frames.map((frame) => {
          if (frame.id !== action.id) return frame;
          const {
            failed: _f,
            errorMessage: _e,
            deliveryStatus: _d,
            ...rest
          } = frame;
          return { ...rest, pending: true };
        }),
      };
    }

    case "OPTIMISTIC_DISMISS": {
      return {
        ...state,
        frames: state.frames.filter((frame) => frame.id !== action.id),
      };
    }

    case "CAUGHT_UP":
      return {
        ...state,
        streamStatus: state.settledInfo ? "settled" : "live",
        error: null,
      };

    case "DELTAS_UPDATED":
      return {
        ...state,
        deltas: action.deltas,
      };

    case "PRESENCE_CHANGED":
      return {
        ...state,
        presence: filterActivePresence(action.presence),
      };

    case "ACTIVITY_RECEIVED":
      return {
        ...state,
        activities: applyLiveActivity(state.activities, action.live),
      };

    case "CLEAR_TURN_ACTIVITY":
      return {
        ...state,
        activities: clearActivitiesForTurnId(state.activities, action.turnId),
      };

    case "LIVE_OVERFLOW":
      return {
        ...state,
        overflowDropped: state.overflowDropped + Math.max(1, action.dropped),
      };

    case "DISMISS_OVERFLOW":
      return {
        ...state,
        overflowDropped: 0,
      };

    case "SETTLED":
      return {
        ...state,
        streamStatus: "settled",
        settledInfo: action.settled,
        deltas: [],
        presence: [],
        activities: {},
      };

    case "ERROR":
      return {
        ...state,
        streamStatus: "error",
        error: action.message,
      };

    default:
      return state;
  }
}

export interface ExecutionStepSummary {
  actionId: string;
  kind?: string;
  state: string;
  latestBody?: string;
  updatedAt: string;
  refs: string[];
}

export interface FoldedExecutionEntry {
  executionId: string;
  anchorFrameId: string;
  status: string;
  startedAt: string;
  updatedAt: string;
  eventCount: number;
  steps: ExecutionStepSummary[];
  refs: string[];
}

export type ThreadTimelineItem =
  | { type: "frame"; frame: ThreadDisplayFrame }
  | { type: "execution"; execution: FoldedExecutionEntry };

const TERMINAL_EXEC_STATES = new Set([
  "succeeded",
  "completed",
  "complete",
  "done",
  "failed",
  "fail",
  "error",
  "cancelled",
  "canceled",
  "timed_out",
  "aborted",
]);

export function isTerminalExecutionState(state: string): boolean {
  return TERMINAL_EXEC_STATES.has(state.trim().toLowerCase());
}

function inferCiFrameState(frame: ThreadDisplayFrame): string {
  const raw = (
    frame.meta?.state ||
    frame.meta?.status ||
    frame.meta?.conclusion ||
    ""
  )
    .trim()
    .toLowerCase();
  if (raw) return raw;
  const ev = (frame.meta?.event || "").trim().toLowerCase();
  if (ev.endsWith(".succeeded")) return "succeeded";
  if (ev.endsWith(".failed")) return "failed";
  if (ev.endsWith(".cancelled") || ev.endsWith(".canceled")) return "cancelled";
  if (ev.endsWith(".started")) return "running";
  if (ev.endsWith(".queued")) return "queued";
  return "running";
}

function isExecutionLevelEvent(frame: ThreadDisplayFrame): boolean {
  const ev = (frame.meta?.event || "").trim().toLowerCase();
  if (ev.startsWith("execution.")) return true;
  return !frame.meta?.action_id;
}

function recomputeBucketStatus(bucket: {
  entry: FoldedExecutionEntry;
  baseStatus: string;
}): void {
  if (isTerminalExecutionState(bucket.baseStatus)) {
    bucket.entry.status = bucket.baseStatus;
    return;
  }
  const hasWaitingRequest = bucket.entry.steps.some(
    (step) =>
      step.kind === "request" &&
      (step.state === "running" || step.state === "waiting"),
  );
  bucket.entry.status = hasWaitingRequest
    ? "waiting"
    : bucket.baseStatus || "running";
}

/**
 * Folds append-only `kind: "ci"` lifecycle frames sharing `meta.execution_id`
 * into a single in-place execution card anchored at the execution's first
 * appearance in the thread, with deduplicated per-action step states.
 */
export function foldThreadTimeline(
  frames: readonly ThreadDisplayFrame[],
): ThreadTimelineItem[] {
  const items: ThreadTimelineItem[] = [];
  const executionsById = new Map<
    string,
    {
      entry: FoldedExecutionEntry;
      baseStatus: string;
      hasExecutionLevelStatus: boolean;
      stepMap: Map<string, ExecutionStepSummary>;
      refSet: Set<string>;
    }
  >();

  for (const frame of frames) {
    if (
      frame.kind === "decision" &&
      frame.meta?.event?.trim().toLowerCase() === "request.resolved"
    ) {
      const resolvedExecId = frame.meta.execution_id?.trim();
      const resolvedActionId = frame.meta.action_id?.trim();
      if (resolvedExecId) {
        const bucket = executionsById.get(resolvedExecId);
        if (bucket) {
          const outcome = (
            frame.meta.outcome ||
            frame.meta.decision ||
            frame.meta.verdict ||
            "resolved"
          )
            .trim()
            .toLowerCase();
          if (resolvedActionId) {
            const reqStep = bucket.stepMap.get(resolvedActionId);
            if (
              reqStep &&
              reqStep.kind === "request" &&
              (reqStep.state === "running" || reqStep.state === "waiting")
            ) {
              reqStep.state = outcome || "resolved";
              reqStep.updatedAt = frame.ts;
            }
          } else {
            for (const step of bucket.entry.steps) {
              if (
                step.kind === "request" &&
                (step.state === "running" || step.state === "waiting")
              ) {
                step.state = outcome || "resolved";
                step.updatedAt = frame.ts;
              }
            }
          }
          recomputeBucketStatus(bucket);
        }
      }
      items.push({ type: "frame", frame });
      continue;
    }

    const executionId =
      frame.kind === "ci" ? frame.meta?.execution_id?.trim() : "";

    if (!executionId) {
      items.push({ type: "frame", frame });
      continue;
    }

    const frameState = inferCiFrameState(frame);
    const execLevel = isExecutionLevelEvent(frame);
    const actionId = frame.meta?.action_id?.trim() || "";
    const actionKind = frame.meta?.kind?.trim().toLowerCase() || undefined;

    let bucket = executionsById.get(executionId);
    if (!bucket) {
      const entry: FoldedExecutionEntry = {
        executionId,
        anchorFrameId: frame.id,
        status: frameState,
        startedAt: frame.ts,
        updatedAt: frame.ts,
        eventCount: 0,
        steps: [],
        refs: [],
      };
      bucket = {
        entry,
        baseStatus: frameState,
        hasExecutionLevelStatus: execLevel,
        stepMap: new Map(),
        refSet: new Set(),
      };
      executionsById.set(executionId, bucket);
      items.push({ type: "execution", execution: entry });
    }

    bucket.entry.eventCount += 1;
    bucket.entry.updatedAt = frame.ts;

    if (execLevel) {
      bucket.baseStatus = frameState;
      bucket.hasExecutionLevelStatus = true;
    } else if (!bucket.hasExecutionLevelStatus) {
      if (actionKind === "request") {
        bucket.baseStatus =
          frameState === "failed" ||
          frameState === "cancelled" ||
          frameState === "canceled"
            ? frameState
            : "running";
      } else {
        bucket.baseStatus = frameState;
      }
    }

    if (frame.refs) {
      for (const ref of frame.refs) {
        if (!bucket.refSet.has(ref)) {
          bucket.refSet.add(ref);
          bucket.entry.refs.push(ref);
        }
      }
    }

    if (actionId) {
      // Sequential pipeline steps: if another step transitions to running while
      // an earlier request step is still marked running, treat the request gate as resolved.
      if (frameState === "running") {
        for (const existingStep of bucket.entry.steps) {
          if (
            existingStep.actionId !== actionId &&
            existingStep.kind === "request" &&
            (existingStep.state === "running" || existingStep.state === "waiting")
          ) {
            existingStep.state = "resolved";
            existingStep.updatedAt = frame.ts;
          }
        }
      }

      let step = bucket.stepMap.get(actionId);
      if (!step) {
        step = {
          actionId,
          kind: actionKind,
          state: frameState,
          latestBody: frame.body,
          updatedAt: frame.ts,
          refs: [],
        };
        bucket.stepMap.set(actionId, step);
        bucket.entry.steps.push(step);
      } else {
        step.state = frameState;
        if (actionKind) step.kind = actionKind;
        if (frame.body) step.latestBody = frame.body;
        step.updatedAt = frame.ts;
      }
      if (frame.refs) {
        for (const ref of frame.refs) {
          if (!step.refs.includes(ref)) {
            step.refs.push(ref);
          }
        }
      }
    }

    recomputeBucketStatus(bucket);
  }

  return items;
}

const ACTIVE_TURN_STATES = new Set(["running", "queued"]);
const TERMINAL_TURN_STATES = new Set(["done", "failed", "cancelled", "expired"]);

export function isActiveTurnState(state: string): boolean {
  return ACTIVE_TURN_STATES.has(state.trim().toLowerCase());
}

export function isTerminalTurnState(state: string): boolean {
  return TERMINAL_TURN_STATES.has(state.trim().toLowerCase());
}

/**
 * Partitions authoritative thread turns into active (`running`/`queued`) and
 * terminal (`done`/`failed`/`cancelled`/`expired`) lists so reconnects and
 * reloads reconcile every turn state cleanly.
 */
export function partitionThreadTurns(turns: readonly TurnView[]): {
  active: TurnView[];
  terminal: TurnView[];
} {
  const active: TurnView[] = [];
  const terminal: TurnView[] = [];
  for (const turn of turns) {
    if (isActiveTurnState(turn.state)) {
      active.push(turn);
    } else if (isTerminalTurnState(turn.state)) {
      terminal.push(turn);
    }
  }
  return { active, terminal };
}

/**
 * Extracts deduplicated target service IDs from composer `@mentions`, ignoring
 * explicit non-service prefixes (`human/`, `role/`) and the generic `@agent`.
 */
export function extractServiceMentionTargets(
  mentions: readonly string[],
): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of mentions) {
    const trimmed = raw.trim().replace(/^@+/, "");
    if (!trimmed) continue;
    const lower = trimmed.toLowerCase();
    if (
      lower.startsWith("human/") ||
      lower.startsWith("role/") ||
      lower === "agent"
    ) {
      continue;
    }
    const svc = trimmed.replace(/^service\//i, "").trim();
    if (!svc || svc.toLowerCase() === "agent" || seen.has(svc)) continue;
    seen.add(svc);
    out.push(svc);
  }
  return out;
}

export type TurnControlResolution =
  | { kind: "resolved"; turn: TurnView }
  | { kind: "none"; targetService?: string }
  | { kind: "ambiguous_mentions"; services: string[] }
  | { kind: "ambiguous_turns"; candidates: TurnView[] };

/**
 * Resolves the single unambiguous active turn for `/steer` or `/pause`.
 *
 * - Rejects multiple service mentions as ambiguous (never picks the first).
 * - Prefers `running` turns over `queued` turns (so 1 running + 1 queued turn
 *   on the same service resolves unambiguously to the running turn).
 * - Rejects multiple matching candidates so the user must target a specific turn.
 */
export function resolveControlTurnTarget(
  activeTurns: readonly TurnView[],
  intent: "steer" | "pause",
  mentions: readonly string[],
): TurnControlResolution {
  const serviceTargets = extractServiceMentionTargets(mentions);
  if (serviceTargets.length > 1) {
    return { kind: "ambiguous_mentions", services: serviceTargets };
  }
  const targetService = serviceTargets[0];
  const matching = activeTurns.filter((t) =>
    targetService ? t.service_id === targetService : true,
  );
  const running = matching.filter((t) => t.state === "running");
  const queued = matching.filter((t) => t.state === "queued");

  const candidates =
    intent === "steer"
      ? running
      : running.length > 0
        ? running
        : queued;

  if (candidates.length === 0) {
    return {
      kind: "none",
      ...(targetService ? { targetService } : {}),
    };
  }
  if (candidates.length > 1) {
    return { kind: "ambiguous_turns", candidates };
  }
  return { kind: "resolved", turn: candidates[0]! };
}

export type QuickPauseResolution =
  | { kind: "resolved"; turn: TurnView }
  | { kind: "none" }
  | { kind: "ambiguous"; running: TurnView[] };

/**
 * Resolves the single running turn for the quick-pause button. Refuses to pick
 * an arbitrary turn whenever more than one turn is running simultaneously.
 */
export function resolveQuickPauseTarget(
  activeTurns: readonly TurnView[],
): QuickPauseResolution {
  const running = activeTurns.filter((t) => t.state === "running");
  if (running.length === 0) {
    return { kind: "none" };
  }
  if (running.length > 1) {
    return { kind: "ambiguous", running };
  }
  return { kind: "resolved", turn: running[0]! };
}

/**
 * Clears live deltas in `batcher` for one exact `turnId` (clearing both pending
 * and accumulated entries) without wiping sibling turns from the same author.
 * Falls back to clearing by `fallbackAuthor` only when `turnId` is absent.
 */
export function resetDeltaBatcherForTurn(
  batcher: DeltaBatcher,
  turnId?: string,
  fallbackAuthor?: string,
): void {
  const cleanTurn = turnId?.trim();
  if (!cleanTurn) {
    if (fallbackAuthor) {
      batcher.reset(fallbackAuthor);
    }
    return;
  }

  const snap = batcher.snapshot();
  let matchedAny = false;
  for (const [key, entry] of snap.entries()) {
    const entryTurn = entry.meta?.turn_id?.trim();
    if (
      entryTurn === cleanTurn ||
      (fallbackAuthor && key === `${fallbackAuthor}:${cleanTurn}`) ||
      key.endsWith(`:${cleanTurn}`)
    ) {
      batcher.reset(key);
      matchedAny = true;
    }
  }
  if (fallbackAuthor) {
    // Also clear any unflushed pending entry keyed by `${author}:${turn_id}`.
    batcher.reset(`${fallbackAuthor}:${cleanTurn}`);
    if (!matchedAny) {
      for (const [key, entry] of snap.entries()) {
        if (entry.author === fallbackAuthor && !entry.meta?.turn_id?.trim()) {
          batcher.reset(key);
        }
      }
    }
  }
}
