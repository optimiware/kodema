import {
  reconcileFrames,
  type DeltaBatch,
  type PresenceEntry,
  type ReconciledThreadFrame,
  type ThreadFrame,
  type ThreadSettledEvent,
} from "@kodema/sdk";

export interface ThreadDisplayFrame extends ReconciledThreadFrame {
  /** Set when an optimistic publish request fails before reaching the server. */
  failed?: boolean;
  /** Human-readable error message for failed optimistic frames. */
  errorMessage?: string;
}

export type ThreadStreamStatus =
  | "idle"
  | "connecting"
  | "replaying"
  | "live"
  | "reconnecting"
  | "settled"
  | "error";

export interface ThreadRoomState {
  frames: ThreadDisplayFrame[];
  deltas: DeltaBatch[];
  presence: PresenceEntry[];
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
  | { type: "OPTIMISTIC_FAILED"; id: string; errorMessage: string }
  | { type: "OPTIMISTIC_RETRY"; id: string }
  | { type: "OPTIMISTIC_DISMISS"; id: string }
  | { type: "CAUGHT_UP"; lastSeq: number }
  | { type: "DELTAS_UPDATED"; deltas: DeltaBatch[] }
  | { type: "PRESENCE_CHANGED"; presence: PresenceEntry[] }
  | { type: "LIVE_OVERFLOW"; dropped: number }
  | { type: "DISMISS_OVERFLOW" }
  | { type: "SETTLED"; settled: ThreadSettledEvent }
  | { type: "ERROR"; message: string };

function mergePreservingFailures(
  existing: readonly ThreadDisplayFrame[],
  incoming: ThreadDisplayFrame | readonly ThreadDisplayFrame[],
): ThreadDisplayFrame[] {
  const failureMap = new Map<string, string>();
  for (const f of existing) {
    if (f.failed) {
      failureMap.set(f.id, f.errorMessage ?? "Failed to send");
    }
  }

  const reconciled = reconcileFrames(existing, incoming);
  return reconciled.map((frame) => {
    if (frame.pending && failureMap.has(frame.id)) {
      return {
        ...frame,
        failed: true,
        errorMessage: failureMap.get(frame.id),
      };
    }
    return frame;
  });
}

export function threadRoomReducer(
  state: ThreadRoomState,
  action: ThreadRoomAction,
): ThreadRoomState {
  switch (action.type) {
    case "RESET":
      return { ...INITIAL_THREAD_ROOM_STATE };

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
      return {
        ...state,
        frames: nextFrames,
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
          const { failed: _f, errorMessage: _e, ...rest } = frame;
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
        presence: action.presence,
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
      hasExecutionLevelStatus: boolean;
      stepMap: Map<string, ExecutionStepSummary>;
      refSet: Set<string>;
    }
  >();

  for (const frame of frames) {
    const executionId =
      frame.kind === "ci" ? frame.meta?.execution_id?.trim() : "";

    if (!executionId) {
      items.push({ type: "frame", frame });
      continue;
    }

    const frameState = inferCiFrameState(frame);
    const execLevel = isExecutionLevelEvent(frame);
    const actionId = frame.meta?.action_id?.trim() || "";
    const actionKind = frame.meta?.kind?.trim() || undefined;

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
      bucket.entry.status = frameState;
      bucket.hasExecutionLevelStatus = true;
    } else if (!bucket.hasExecutionLevelStatus) {
      bucket.entry.status = frameState;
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
  }

  return items;
}
