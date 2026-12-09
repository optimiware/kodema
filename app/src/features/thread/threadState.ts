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
  caughtUpSeq: number;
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
  caughtUpSeq: 0,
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
      const nextSeq =
        action.frame.seq > state.caughtUpSeq
          ? action.frame.seq
          : state.caughtUpSeq;
      return {
        ...state,
        frames: nextFrames,
        caughtUpSeq: nextSeq,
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
        caughtUpSeq: Math.max(state.caughtUpSeq, action.seq),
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
        caughtUpSeq: Math.max(state.caughtUpSeq, action.lastSeq),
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
