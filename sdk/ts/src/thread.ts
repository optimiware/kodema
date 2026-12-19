import { assertValidKodemaId, isCommit, type KodemaClient } from "./client.js";
import type { components, operations } from "./generated/openapi.js";
import { streamSSE, type SSEEvent, type SSEStreamOptions } from "./sse.js";

/** Durable thread frame stored on the server. */
export type ThreadFrame = components["schemas"]["ThreadFrame"];

/** Durable thread room frame kinds. */
export type ThreadFrameKind = ThreadFrame["kind"];

/** Ephemeral live frame streamed over SSE. */
export type LiveFrame = components["schemas"]["ThreadLiveFrame"];

/** Ephemeral live frame kinds (not persisted in durable history). */
export type LiveFrameKind = LiveFrame["kind"];

/** SSE `caught_up` payload signaling replay has reached the live tail. */
export type ThreadCaughtUpEvent = components["schemas"]["ThreadCaughtUpEvent"];

/** SSE `settled` payload signaling that the room is read-only. */
export type ThreadSettledEvent = components["schemas"]["ThreadSettledEvent"];

/** SSE `live_overflow` payload reporting dropped ephemeral live frames for a slow subscriber. */
export type ThreadLiveOverflowEvent =
  components["schemas"]["ThreadLiveOverflowEvent"];

/** Discriminated union yielded by `streamThread`. */
export type ThreadStreamEvent =
  | { type: "frame"; frame: ThreadFrame; id?: string }
  | {
      type: "caught_up";
      lastSeq: number;
      id?: string;
      raw?: ThreadCaughtUpEvent;
    }
  | { type: "live"; live: LiveFrame; id?: string }
  | {
      type: "live_overflow";
      dropped: number;
      id?: string;
      raw?: ThreadLiveOverflowEvent;
    }
  | {
      type: "settled";
      settled?: ThreadSettledEvent;
      raw?: unknown;
      id?: string;
    };

/**
 * Input payload for posting a durable frame to `POST .../threads/{thread}/frames`.
 *
 * Matches `api.ThreadPublishRequest` strictly (`author` and `ts` are derived server-side).
 */
export interface PostThreadFrameInput {
  /** Optional client-generated frame ID (e.g. from `createOptimisticFrameId()`) for optimistic reconciliation and NATS dedup. */
  id?: string;
  kind: ThreadFrameKind;
  mentions?: string[];
  body?: string;
  refs?: string[];
  meta?: Record<string, string>;
}

export interface PostThreadFrameOptions {
  signal?: AbortSignal;
  headers?: HeadersInit;
}

/** Per-agent turn admission outcome returned on durable human frame publish. */
export type ThreadTurnOutcome = components["schemas"]["ThreadTurnOutcome"];

/** Compact, secret-redacted tool summary attached to a turn reply frame. */
export type ThreadToolSummary = components["schemas"]["ThreadToolSummary"];

/** Immutable bounded work specification snapshotted on execution start. */
export type ExecutionWorkOrder = components["schemas"]["ExecutionWorkOrder"];
export type CodingPin = components["schemas"]["CodingPin"];
export type CandidateCheck = components["schemas"]["CandidateCheck"];
export type RevisionFeedback = components["schemas"]["RevisionFeedback"];
export type RevisionChange = components["schemas"]["RevisionChange"];
export type ContinuityErrorDetails = components["schemas"]["ContinuityErrorDetails"];

type RunBody<Op extends "thread.start" | "thread.restart" | "thread.create_and_start"> =
  operations[Op]["requestBody"]["content"]["application/json"];

export type StartThreadCommand = RunBody<"thread.start"> & {
  input: { thread_id: string };
};
export type RestartThreadCommand = RunBody<"thread.restart"> & {
  input: { thread_id: string };
};
export type CreateAndStartThreadCommand = RunBody<"thread.create_and_start"> & {
  input: { project_id: string } & (
    | { intent: "build" }
    | { intent?: never; pipeline_id: string }
  );
};

/** Freeze the published pair from one read, including a confirmed absence.
 * A rotated ref still starts from the recorded commit, not the new ref tip. */
export function workGuard(thread?: Pick<components["schemas"]["ThreadReadResult"], "work_revision" | "work_commit">) {
  const revision = thread?.work_revision ?? 0;
  const commit = thread?.work_commit ?? "";
  if (!Number.isSafeInteger(revision) || revision < 0 ||
      (revision === 0 ? commit !== "" : !isCommit(commit))) {
    throw new TypeError("Incomplete published revision");
  }
  return { expected_work_commit: commit, expected_work_revision: revision };
}

// Refuse lossy JSON (e.g. JS NaN -> null) and accidental key regeneration.
// Authority, defaults and comparison with a live pin belong to Control.
function validateRun(command: StartThreadCommand | RestartThreadCommand | CreateAndStartThreadCommand) {
  if (typeof command.idempotency_key !== "string" ||
      !/^[A-Za-z0-9._:-]{1,128}$/.test(command.idempotency_key)) {
    throw new TypeError("A stable idempotency_key is required");
  }
  if ("thread_id" in command.input &&
      (!Number.isSafeInteger(command.expected_version) || (command.expected_version ?? 0) < 1)) {
    throw new TypeError("Invalid lifecycle version");
  }
  const { expected_work_revision: revision, expected_work_commit: commit } = command.input;
  if (revision !== undefined && (!Number.isSafeInteger(revision) || revision < 0)) {
    throw new TypeError("Invalid expected_work_revision");
  }
  if (commit !== undefined && commit !== "" && !isCommit(commit)) {
    throw new TypeError("Invalid expected_work_commit");
  }
  const { instruction, references } = command.input;
  if (instruction !== undefined &&
      (typeof instruction !== "string" || !instruction.trim() ||
       /[\0\uD800-\uDFFF]/u.test(instruction) ||
       new TextEncoder().encode(instruction).length > 48 * 1024)) {
    throw new TypeError("Invalid instruction");
  }
  if (references !== undefined &&
      (!Array.isArray(references) || references.length > 16 ||
       references.some((ref) => typeof ref !== "string" ||
         !/^kv:(?:\/\/(?:kv:)?)?sha256:[0-9a-f]{64}$/.test(ref)))) {
    throw new TypeError("Invalid references");
  }
}

/** Send the exact caller envelope. Omission preserves legacy selection;
 * an ordinary coding Build always needs `intent: "build"`. */
export async function startThread(client: KodemaClient, command: StartThreadCommand, options: TurnActionOptions = {}) {
  validateRun(command);
  return client.invokeEnvelope("post", "/api/v1/threads/{thread}/start", {
    ...options,
    params: { path: { thread: assertValidKodemaId(command.input.thread_id, "thread_id") } },
    body: command,
  });
}

export async function restartThread(client: KodemaClient, command: RestartThreadCommand, options: TurnActionOptions = {}) {
  validateRun(command);
  return client.invokeEnvelope("post", "/api/v1/threads/{thread}/restart", {
    ...options,
    params: { path: { thread: assertValidKodemaId(command.input.thread_id, "thread_id") } },
    body: command,
  });
}

export async function createAndStartThread(client: KodemaClient, command: CreateAndStartThreadCommand, options: TurnActionOptions = {}) {
  validateRun(command);
  return client.invokeEnvelope("post", "/api/v1/projects/{project}/threads/create-and-start", {
    ...options,
    params: { path: { project: assertValidKodemaId(command.input.project_id, "project_id") } },
    body: command,
  });
}

/** Public credential-free observation of one disposable agent turn. */
export type TurnView = components["schemas"]["TurnView"];

/** Authoritative acknowledgement returned by durable `POST .../threads/{thread}/frames`. */
export interface PostThreadFrameResult {
  id: string;
  seq?: number;
  ts: string;
  delivery_status?: "delivered" | "pending" | string;
  turns?: ThreadTurnOutcome[];
}

export interface ListThreadTurnsOptions {
  activeOnly?: boolean;
  limit?: number;
  signal?: AbortSignal;
  headers?: HeadersInit;
}

export interface TurnActionOptions {
  signal?: AbortSignal;
  headers?: HeadersInit;
}

/**
 * Input payload for publishing an ephemeral live pulse (`delta` or `presence`) to
 * `POST .../threads/{thread}/frames?ephemeral=true`.
 *
 * Matches `api.ThreadPublishRequest` strictly (`author` and `ts` are derived server-side;
 * `id`, `mentions`, and `refs` are refused on ephemeral publishes).
 */
export interface PostLivePulseInput {
  kind: LiveFrameKind;
  body?: string;
  meta?: Record<string, string>;
}

export interface PostLivePulseOptions {
  signal?: AbortSignal;
  headers?: HeadersInit;
}

/** Acknowledgement returned by ephemeral `POST .../threads/{thread}/frames?ephemeral=true`. */
export interface PostLivePulseResult {
  ts: string;
}

export interface StreamThreadOptions
  extends Omit<
    SSEStreamOptions,
    "client" | "buildReconnectUrl" | "resolveLastEventId"
  > {
  /** Resume strictly after this durable thread sequence number (`?after_seq=...`). */
  afterSeq?: number;
  /** Whether to include live `delta` / `presence` frames (`?live=true`). Defaults to `true`. */
  live?: boolean;
}

function threadFramesPath(projectId: string, threadId: string): string {
  const validProjectId = assertValidKodemaId(projectId, "projectId");
  const validThreadId = assertValidKodemaId(threadId, "threadId");
  return `/api/v1/projects/${encodeURIComponent(validProjectId)}/threads/${encodeURIComponent(validThreadId)}/frames`;
}

function threadStreamPath(projectId: string, threadId: string): string {
  const validProjectId = assertValidKodemaId(projectId, "projectId");
  const validThreadId = assertValidKodemaId(threadId, "threadId");
  return `/api/v1/projects/${encodeURIComponent(validProjectId)}/threads/${encodeURIComponent(validThreadId)}/stream`;
}

/**
 * Posts a durable `#140` frame to `/api/v1/projects/{project}/threads/{thread}/frames`.
 *
 * Sends the flat `#140` JSON frame directly (reusing `frameInput.id` or generating a
 * client `frm_...` ID for `Nats-Msg-Id` deduplication and optimistic reconciliation),
 * using `client` auth headers/cookies and single-flight 401 refresh.
 */
export async function postThreadFrame(
  client: KodemaClient,
  projectId: string,
  threadId: string,
  frameInput: PostThreadFrameInput,
  options: PostThreadFrameOptions = {},
): Promise<PostThreadFrameResult> {
  const frameId =
    frameInput.id && frameInput.id.trim().length > 0
      ? frameInput.id.trim()
      : createOptimisticFrameId();

  const payload: components["schemas"]["ThreadPublishRequest"] = {
    id: frameId,
    kind: frameInput.kind,
    ...(frameInput.mentions !== undefined
      ? { mentions: frameInput.mentions }
      : {}),
    ...(frameInput.body !== undefined ? { body: frameInput.body } : {}),
    ...(frameInput.refs !== undefined ? { refs: frameInput.refs } : {}),
    ...(frameInput.meta !== undefined ? { meta: frameInput.meta } : {}),
  };

  return client.requestJson<PostThreadFrameResult>(
    "POST",
    threadFramesPath(projectId, threadId),
    {
      body: payload,
      headers: options.headers,
      signal: options.signal,
      operation: "thread.frames.publish",
      unwrapEnvelope: false,
      autoIdempotencyKey: false,
    },
  );
}

/**
 * Publishes an ephemeral `#140` live pulse (`delta` or `presence`) to
 * `/api/v1/projects/{project}/threads/{thread}/frames?ephemeral=true`.
 */
export async function postLivePulse(
  client: KodemaClient,
  projectId: string,
  threadId: string,
  pulse: PostLivePulseInput,
  options: PostLivePulseOptions = {},
): Promise<PostLivePulseResult | void> {
  const payload: components["schemas"]["ThreadPublishRequest"] = {
    kind: pulse.kind,
    ...(pulse.body !== undefined ? { body: pulse.body } : {}),
    ...(pulse.meta !== undefined ? { meta: pulse.meta } : {}),
  };

  return client.requestJson<PostLivePulseResult | void>(
    "POST",
    threadFramesPath(projectId, threadId),
    {
      query: { ephemeral: "true" },
      body: payload,
      headers: options.headers,
      signal: options.signal,
      operation: "thread.frames.publish",
      unwrapEnvelope: false,
      autoIdempotencyKey: false,
    },
  );
}

/**
 * Lists active/queued (or recent) disposable agent turns rooted in `threadId`
 * via `GET /api/v1/threads/{thread}/turns`.
 *
 * Applies `activeOnly` and `limit` client-side because Kodema's HTTP router
 * rejects query strings on registry `GET` routes.
 */
export async function listThreadTurns(
  client: KodemaClient,
  threadId: string,
  options: ListThreadTurnsOptions = {},
): Promise<TurnView[]> {
  const validThreadId = assertValidKodemaId(threadId, "threadId");
  const res = await client.requestJson<components["schemas"]["TurnListResult"]>(
    "GET",
    `/api/v1/threads/${encodeURIComponent(validThreadId)}/turns`,
    {
      headers: options.headers,
      signal: options.signal,
      operation: "turn.list",
    },
  );
  let turns = res.turns ?? [];
  if (options.activeOnly) {
    turns = turns.filter((turn) => {
      const state = turn.state?.trim().toLowerCase();
      return state === "queued" || state === "running";
    });
  }
  if (options.limit !== undefined && options.limit >= 0) {
    turns = turns.slice(0, options.limit);
  }
  return turns;
}

/**
 * Reads one disposable agent turn via `GET /api/v1/turns/{turn}`.
 */
export async function readTurn(
  client: KodemaClient,
  turnId: string,
  options: TurnActionOptions = {},
): Promise<TurnView> {
  const validTurnId = assertValidKodemaId(turnId, "turnId");
  const res = await client.requestJson<components["schemas"]["TurnReadResult"]>(
    "GET",
    `/api/v1/turns/${encodeURIComponent(validTurnId)}`,
    {
      headers: options.headers,
      signal: options.signal,
      operation: "turn.read",
    },
  );
  return res.turn;
}

/**
 * Cancels one exact queued or running disposable agent turn via
 * `POST /api/v1/turns/{turn}/cancel` without affecting sibling turns or
 * pipeline executions.
 */
export async function cancelTurn(
  client: KodemaClient,
  turnId: string,
  reason?: string,
  options: TurnActionOptions = {},
): Promise<TurnView> {
  const validTurnId = assertValidKodemaId(turnId, "turnId");
  const res = await client.requestJson<components["schemas"]["TurnCancelResult"]>(
    "POST",
    `/api/v1/turns/${encodeURIComponent(validTurnId)}/cancel`,
    {
      body: {
        input: {
          turn_id: validTurnId,
          ...(reason ? { reason } : {}),
        },
      },
      headers: options.headers,
      signal: options.signal,
      operation: "turn.cancel",
    },
  );
  return res.turn;
}

/**
 * Sends an authorized targeted `steer` or `pause` directive to one exact turn
 * via `POST /api/v1/turns/{turn}/control`.
 */
export async function controlTurn(
  client: KodemaClient,
  turnId: string,
  intent: "steer" | "pause",
  body?: string,
  options: TurnActionOptions = {},
): Promise<TurnView> {
  const validTurnId = assertValidKodemaId(turnId, "turnId");
  const res = await client.requestJson<components["schemas"]["TurnControlResult"]>(
    "POST",
    `/api/v1/turns/${encodeURIComponent(validTurnId)}/control`,
    {
      body: {
        input: {
          turn_id: validTurnId,
          intent,
          ...(body ? { body } : {}),
        },
      },
      headers: options.headers,
      signal: options.signal,
      operation: "turn.control",
    },
  );
  return res.turn;
}

function safeJsonParse(raw: string): unknown {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return undefined;
  }
  try {
    return JSON.parse(trimmed) as unknown;
  } catch {
    return trimmed;
  }
}

function extractSeqNumber(value: unknown): number | undefined {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return undefined;
  }
  const candidate = (value as Record<string, unknown>).last_seq;
  if (
    typeof candidate === "number" &&
    Number.isSafeInteger(candidate) &&
    candidate >= 0
  ) {
    return candidate;
  }
  return undefined;
}

/**
 * Streams a `#140` task thread room from
 * `/api/v1/projects/{project}/threads/{thread}/stream?after_seq=...&live=true`.
 *
 * Yields typed `ThreadStreamEvent` items (`frame`, `caught_up`, `live`, `settled`),
 * tracks the highest committed `seq` across reconnects (keeping `Last-Event-ID`
 * synchronized with `after_seq`), and stops cleanly without reconnecting upon
 * receiving `event: settled`.
 */
export async function* streamThread(
  client: KodemaClient,
  projectId: string,
  threadId: string,
  options: StreamThreadOptions = {},
): AsyncGenerator<ThreadStreamEvent, void, undefined> {
  const { afterSeq, live = true, isTerminalEvent, ...sseOptions } = options;
  if (
    afterSeq !== undefined &&
    (!Number.isSafeInteger(afterSeq) || afterSeq < 0)
  ) {
    throw new RangeError(
      `streamThread: afterSeq must be a non-negative safe integer, got ${String(afterSeq)}`,
    );
  }
  const streamPath = threadStreamPath(projectId, threadId);

  let highestSeq = afterSeq;

  const buildUrlForSeq = (seq?: number): string => {
    const query = new URLSearchParams();
    if (seq !== undefined) {
      if (!Number.isSafeInteger(seq) || seq < 0) {
        throw new RangeError(
          `streamThread: afterSeq must be a non-negative safe integer, got ${String(seq)}`,
        );
      }
      query.set("after_seq", String(seq));
    }
    query.set("live", String(live));
    return client.buildUrl(streamPath, query);
  };

  const initialUrl = buildUrlForSeq(afterSeq);
  const terminalCheck =
    isTerminalEvent ?? ((evt: SSEEvent) => evt.event === "settled");

  for await (const evt of streamSSE(initialUrl, {
    ...sseOptions,
    client,
    isTerminalEvent: terminalCheck,
    buildReconnectUrl: () => buildUrlForSeq(highestSeq),
    resolveLastEventId: (currentLastEventId, isReconnect) => {
      if (!isReconnect) {
        return currentLastEventId;
      }
      if (
        highestSeq !== undefined &&
        Number.isSafeInteger(highestSeq) &&
        highestSeq >= 0
      ) {
        return highestSeq > 0 ? String(highestSeq) : undefined;
      }
      return currentLastEventId;
    },
  })) {
    if (evt.event === "settled") {
      const raw = safeJsonParse(evt.data);
      const settled =
        typeof raw === "object" && raw !== null && !Array.isArray(raw)
          ? (raw as ThreadSettledEvent)
          : undefined;
      yield {
        type: "settled",
        ...(settled !== undefined ? { settled } : {}),
        ...(raw !== undefined ? { raw } : {}),
        ...(evt.id !== undefined ? { id: evt.id } : {}),
      };
      return;
    }

    if (evt.event === "caught_up") {
      const raw = safeJsonParse(evt.data);
      const lastSeq = extractSeqNumber(raw) ?? 0;
      if (highestSeq === undefined || lastSeq > highestSeq) {
        highestSeq = lastSeq;
      }
      const typedRaw =
        typeof raw === "object" && raw !== null && !Array.isArray(raw)
          ? (raw as ThreadCaughtUpEvent)
          : undefined;
      yield {
        type: "caught_up",
        lastSeq,
        ...(evt.id !== undefined ? { id: evt.id } : {}),
        ...(typedRaw !== undefined ? { raw: typedRaw } : {}),
      };
      continue;
    }

    if (evt.event === "live_overflow") {
      const raw = safeJsonParse(evt.data);
      const dropped =
        typeof raw === "object" &&
        raw !== null &&
        !Array.isArray(raw) &&
        typeof (raw as Record<string, unknown>).dropped === "number"
          ? ((raw as Record<string, unknown>).dropped as number)
          : 0;
      const typedRaw =
        typeof raw === "object" && raw !== null && !Array.isArray(raw)
          ? (raw as ThreadLiveOverflowEvent)
          : undefined;
      yield {
        type: "live_overflow",
        dropped,
        ...(evt.id !== undefined ? { id: evt.id } : {}),
        ...(typedRaw !== undefined ? { raw: typedRaw } : {}),
      };
      continue;
    }

    if (evt.event === "live") {
      const trimmed = evt.data.trim();
      if (trimmed.length === 0) {
        continue;
      }
      const liveFrame = JSON.parse(trimmed) as LiveFrame;
      yield {
        type: "live",
        live: liveFrame,
        ...(evt.id !== undefined ? { id: evt.id } : {}),
      };
      continue;
    }

    if (evt.event === "frame" || evt.event === "message") {
      const trimmed = evt.data.trim();
      if (trimmed.length === 0) {
        continue;
      }
      const frame = JSON.parse(trimmed) as ThreadFrame;
      if (
        typeof frame.seq === "number" &&
        Number.isSafeInteger(frame.seq) &&
        frame.seq >= 0 &&
        (highestSeq === undefined || frame.seq > highestSeq)
      ) {
        highestSeq = frame.seq;
      }
      yield {
        type: "frame",
        frame,
        ...(evt.id !== undefined ? { id: evt.id } : {}),
      };
    }
  }
}

// ---------------------------------------------------------------------------
// Pure client state helpers for Slack-grade thread UX
// ---------------------------------------------------------------------------

/** Client-side frame representation supporting optimistic pending frames. */
export interface ReconciledThreadFrame extends ThreadFrame {
  /** True while this frame only exists optimistically on the client. */
  pending?: boolean;
}

/** Optimistic frame created locally before server confirmation. */
export interface OptimisticThreadFrame extends ReconciledThreadFrame {
  pending: true;
}

/** Generates a client-side optimistic frame ID (`frm_<uuid>`). */
export function createOptimisticFrameId(): string {
  return `frm_${crypto.randomUUID()}`;
}

/** Creates an optimistic local `ThreadFrame` with a generated `frm_...` ID and `pending: true`. */
export function createOptimisticFrame(
  input: Omit<ThreadFrame, "id" | "seq" | "ts"> & {
    id?: string;
    ts?: string;
  },
): OptimisticThreadFrame {
  return {
    ...input,
    id: input.id ?? createOptimisticFrameId(),
    seq: 0,
    ts: input.ts ?? new Date().toISOString(),
    pending: true,
  };
}

function isCommittedFrame(frame: ReconciledThreadFrame): boolean {
  return !frame.pending && typeof frame.seq === "number" && frame.seq > 0;
}

function toCommittedFrame(frame: ReconciledThreadFrame): ReconciledThreadFrame {
  if (!("pending" in frame) || frame.pending === undefined) {
    return { ...frame };
  }
  const { pending: _dropped, ...rest } = frame;
  return rest;
}

/**
 * Pure frame list reconciler supporting optimistic client sends, authoritative server echo
 * deduplication, out-of-order delivery, multi-stage archived threads, and reconnect duplicate
 * suppression.
 *
 * - Committed frames (`!pending && seq > 0`) are deduplicated by `id` and sorted ascending
 *   by `(seq, ts, id)` so multi-stage settled tasks where a later stage restarts at `seq: 1`
 *   preserve all distinct stage frames in timestamp order.
 * - Optimistic/pending frames (`pending === true || seq <= 0`) are replaced in-place as soon
 *   as an authoritative committed frame with the same `id` arrives.
 * - Remaining pending frames are placed after committed frames in their original insertion order.
 * - Never mutates `existing` or `incoming`.
 */
export function reconcileFrames(
  existing: readonly ReconciledThreadFrame[],
  incoming:
    | ThreadFrame
    | ReconciledThreadFrame
    | readonly (ThreadFrame | ReconciledThreadFrame)[],
): ReconciledThreadFrame[] {
  const incomingList = Array.isArray(incoming)
    ? incoming
    : [incoming as ThreadFrame | ReconciledThreadFrame];

  const committedById = new Map<string, ReconciledThreadFrame>();
  const pendingById = new Map<string, ReconciledThreadFrame>();

  const ingest = (raw: ReconciledThreadFrame) => {
    if (isCommittedFrame(raw)) {
      const committed = toCommittedFrame(raw);
      committedById.set(committed.id, committed);
      pendingById.delete(committed.id);
      return;
    }

    // Ignore pending frames whose ID has already been committed.
    if (committedById.has(raw.id)) {
      return;
    }

    // Updating an existing Map entry preserves its original insertion order.
    pendingById.set(raw.id, { ...raw, pending: true });
  };

  for (const frame of existing) {
    ingest(frame);
  }
  for (const frame of incomingList) {
    ingest(frame);
  }

  const committed = Array.from(committedById.values()).sort((a, b) => {
    if (a.seq !== b.seq) {
      return a.seq - b.seq;
    }
    if (a.ts !== b.ts) {
      return a.ts < b.ts ? -1 : 1;
    }
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  return [...committed, ...pendingById.values()];
}

// ---------------------------------------------------------------------------
// DeltaBatcher: ~30fps token delta batching isolated per author/stream
// ---------------------------------------------------------------------------

/** Accumulated live streaming delta state for one author/stream key. */
export interface DeltaBatch {
  /** Stream isolation key (e.g. `author` or `author:stream_id`). */
  key: string;
  /** Author emitting the deltas. */
  author: string;
  /** Full accumulated text since the last `reset(...)`. */
  text: string;
  /** Text newly appended in the most recent flush tick. */
  delta: string;
  /** Total delta frames merged into this batch since `reset(...)`. */
  chunkCount: number;
  firstTs: string;
  lastTs: string;
  meta?: Record<string, string>;
}

export interface DeltaBatcherOptions {
  /** Bounded flush interval in milliseconds. Defaults to `33` (~30fps). */
  flushIntervalMs?: number;
  /** Use `requestAnimationFrame` when available in browsers. Defaults to `false`. */
  useAnimationFrame?: boolean;
  /** Custom key extractor to isolate concurrent streams. */
  keyFor?: (frame: LiveFrame) => string;
  /** Callback invoked on each flush with the map of updated/accumulated streams. */
  onFlush?: (batches: ReadonlyMap<string, DeltaBatch>) => void;
}

function defaultDeltaKey(frame: LiveFrame): string {
  const meta = frame.meta;
  if (meta) {
    for (const candidateKey of ["stream_id", "turn_id", "frame_id"]) {
      const value = meta[candidateKey];
      if (typeof value === "string" && value.trim().length > 0) {
        return `${frame.author}:${value.trim()}`;
      }
    }
  }
  return frame.author;
}

interface PendingDeltaState {
  key: string;
  author: string;
  chunks: string[];
  chunkCount: number;
  firstTs: string;
  lastTs: string;
  meta?: Record<string, string>;
}

/**
 * Buffers high-frequency `#140` `delta` live frames and flushes them on a bounded cadence
 * (~33ms or `requestAnimationFrame`) to avoid UI re-render jank.
 *
 * Isolates concurrent agents by `author` (and optional `meta.stream_id` / `meta.turn_id`)
 * so parallel streams never interleave, and supports `reset(author)` when the durable
 * committed `agent` frame arrives.
 */
export class DeltaBatcher {
  private readonly flushIntervalMs: number;
  private readonly useAnimationFrame: boolean;
  private readonly keyFor: (frame: LiveFrame) => string;
  private readonly onFlush?: (batches: ReadonlyMap<string, DeltaBatch>) => void;

  private readonly pending = new Map<string, PendingDeltaState>();
  private readonly accumulated = new Map<string, DeltaBatch>();

  private timerId: ReturnType<typeof setTimeout> | null = null;
  private rafId: number | null = null;
  private disposed = false;

  constructor(options: DeltaBatcherOptions = {}) {
    this.flushIntervalMs = Math.max(0, options.flushIntervalMs ?? 33);
    this.useAnimationFrame = options.useAnimationFrame ?? false;
    this.keyFor = options.keyFor ?? defaultDeltaKey;
    this.onFlush = options.onFlush;
  }

  /** Returns true when buffered deltas are awaiting the next flush tick. */
  hasPending(): boolean {
    return this.pending.size > 0;
  }

  /**
   * Buffers a `delta` `LiveFrame` and schedules a bounded flush.
   * Ignores non-`delta` frames and returns `false` if ignored or disposed.
   */
  push(frame: LiveFrame): boolean {
    if (this.disposed || frame.kind !== "delta") {
      return false;
    }

    const key = this.keyFor(frame);
    const piece = frame.body ?? "";
    const existing = this.pending.get(key);

    if (existing) {
      existing.chunks.push(piece);
      existing.chunkCount += 1;
      existing.lastTs = frame.ts;
      if (frame.meta) {
        existing.meta = { ...existing.meta, ...frame.meta };
      }
    } else {
      this.pending.set(key, {
        key,
        author: frame.author,
        chunks: [piece],
        chunkCount: 1,
        firstTs: frame.ts,
        lastTs: frame.ts,
        meta: frame.meta ? { ...frame.meta } : undefined,
      });
    }

    this.scheduleFlush();
    return true;
  }

  /**
   * Immediately flushes all buffered delta chunks into accumulated stream state,
   * invokes `onFlush` if any chunks were flushed, and returns the flushed entries.
   */
  flush(): Map<string, DeltaBatch> {
    this.cancelScheduledFlush();
    const flushed = new Map<string, DeltaBatch>();

    if (this.pending.size === 0) {
      return flushed;
    }

    for (const [key, entry] of this.pending.entries()) {
      const deltaText = entry.chunks.join("");
      const prev = this.accumulated.get(key);
      const merged: DeltaBatch = prev
        ? {
            key,
            author: entry.author,
            text: prev.text + deltaText,
            delta: deltaText,
            chunkCount: prev.chunkCount + entry.chunkCount,
            firstTs: prev.firstTs,
            lastTs: entry.lastTs,
            ...(prev.meta || entry.meta
              ? { meta: { ...prev.meta, ...entry.meta } }
              : {}),
          }
        : {
            key,
            author: entry.author,
            text: deltaText,
            delta: deltaText,
            chunkCount: entry.chunkCount,
            firstTs: entry.firstTs,
            lastTs: entry.lastTs,
            ...(entry.meta ? { meta: { ...entry.meta } } : {}),
          };

      this.accumulated.set(key, merged);
      flushed.set(key, { ...merged });
    }

    this.pending.clear();
    if (!this.disposed) {
      this.onFlush?.(flushed);
    }
    return flushed;
  }

  /** Returns a shallow copy of the current flushed accumulated streams. */
  snapshot(): Map<string, DeltaBatch> {
    const copy = new Map<string, DeltaBatch>();
    for (const [key, value] of this.accumulated.entries()) {
      copy.set(key, {
        ...value,
        ...(value.meta ? { meta: { ...value.meta } } : {}),
      });
    }
    return copy;
  }

  /**
   * Clears accumulated and pending delta state for one exact `turn_id` without
   * disturbing sibling turns (even from the same author). Falls back to clearing
   * untagged entries for `fallbackAuthor` only when no entry matches `turnId`.
   */
  resetTurn(turnId: string, fallbackAuthor?: string): void {
    const cleanTurnId = turnId.trim();
    if (!cleanTurnId) {
      if (fallbackAuthor !== undefined) {
        this.reset(fallbackAuthor);
      }
      return;
    }

    const matchEntry = (
      key: string,
      entry: { author: string; meta?: Record<string, string> },
    ): boolean => {
      const entryTurn = entry.meta?.turn_id?.trim();
      if (entryTurn) {
        return entryTurn === cleanTurnId;
      }
      if (fallbackAuthor && key === `${fallbackAuthor}:${cleanTurnId}`) {
        return true;
      }
      return key.endsWith(`:${cleanTurnId}`);
    };

    let matchedAny = false;
    for (const [key, entry] of this.pending.entries()) {
      if (matchEntry(key, entry)) {
        this.pending.delete(key);
        matchedAny = true;
      }
    }
    for (const [key, entry] of this.accumulated.entries()) {
      if (matchEntry(key, entry)) {
        this.accumulated.delete(key);
        matchedAny = true;
      }
    }

    if (!matchedAny && fallbackAuthor !== undefined) {
      for (const [key, entry] of this.pending.entries()) {
        if (entry.author === fallbackAuthor && !entry.meta?.turn_id?.trim()) {
          this.pending.delete(key);
        }
      }
      for (const [key, entry] of this.accumulated.entries()) {
        if (entry.author === fallbackAuthor && !entry.meta?.turn_id?.trim()) {
          this.accumulated.delete(key);
        }
      }
    }

    if (this.pending.size === 0) {
      this.cancelScheduledFlush();
    }
  }

  /**
   * Clears delta state matching a committed `agent` frame: uses `meta.turn_id`
   * when present so sibling turns are preserved, falling back to `frame.author`
   * only when `turn_id` is absent.
   */
  resetForFrame(frame: Pick<ThreadFrame, "author" | "meta">): void {
    const turnId = frame.meta?.turn_id?.trim();
    if (turnId) {
      this.resetTurn(turnId, frame.author);
      return;
    }
    this.reset(frame.author);
  }

  /**
   * Clears accumulated and pending delta state for a specific stream key or author
   * (e.g. when a committed `agent` frame arrives), or clears all streams if omitted.
   */
  reset(authorOrKey?: string): void {
    if (authorOrKey === undefined) {
      this.cancelScheduledFlush();
      this.pending.clear();
      this.accumulated.clear();
      return;
    }

    for (const [key, entry] of this.pending.entries()) {
      if (key === authorOrKey || entry.author === authorOrKey) {
        this.pending.delete(key);
      }
    }
    for (const [key, entry] of this.accumulated.entries()) {
      if (key === authorOrKey || entry.author === authorOrKey) {
        this.accumulated.delete(key);
      }
    }
    if (this.pending.size === 0) {
      this.cancelScheduledFlush();
    }
  }

  /** Cancels pending timers/animation frames and prevents further flushes. */
  dispose(): void {
    this.disposed = true;
    this.cancelScheduledFlush();
    this.pending.clear();
  }

  private scheduleFlush(): void {
    if (this.timerId !== null || this.rafId !== null || this.disposed) {
      return;
    }

    if (
      this.useAnimationFrame &&
      typeof globalThis.requestAnimationFrame === "function"
    ) {
      this.rafId = globalThis.requestAnimationFrame(() => {
        this.rafId = null;
        this.flush();
      });
      return;
    }

    this.timerId = setTimeout(() => {
      this.timerId = null;
      this.flush();
    }, this.flushIntervalMs);
  }

  private cancelScheduledFlush(): void {
    if (this.timerId !== null) {
      clearTimeout(this.timerId);
      this.timerId = null;
    }
    if (
      this.rafId !== null &&
      typeof globalThis.cancelAnimationFrame === "function"
    ) {
      globalThis.cancelAnimationFrame(this.rafId);
      this.rafId = null;
    }
  }
}

// ---------------------------------------------------------------------------
// PresenceTracker: active/typing user tracking with automatic TTL expiry
// ---------------------------------------------------------------------------

export interface PresenceEntry {
  author: string;
  lastSeenMs: number;
  lastSeenIso: string;
  status?: string;
  meta?: Record<string, string>;
}

export interface PresenceTrackerOptions {
  /** Entry TTL in milliseconds before expiry. Defaults to `45_000`. */
  ttlMs?: number;
  /**
   * Optional interval in milliseconds to automatically call `prune()` and fire `onChange`
   * when entries expire without new traffic. When omitted, callers should schedule periodic
   * `prune()` calls themselves. Call `dispose()` to stop the interval when done.
   */
  pruneIntervalMs?: number;
  /** Injectable clock function returning epoch milliseconds (defaults to `Date.now`). */
  now?: () => number;
  /** Optional listener invoked whenever active presence entries change. */
  onChange?: (active: PresenceEntry[]) => void;
}

function isOfflinePresence(frame: LiveFrame): boolean {
  const meta = frame.meta;
  if (!meta) {
    return false;
  }
  if (
    typeof meta.active === "string" &&
    meta.active.trim().toLowerCase() === "false"
  ) {
    return true;
  }
  if (typeof meta.status === "string") {
    const normalized = meta.status.trim().toLowerCase();
    return (
      normalized === "offline" ||
      normalized === "left" ||
      normalized === "inactive" ||
      normalized === "stopped"
    );
  }
  return false;
}

/**
 * Tracks active and typing participants from `#140` `presence` live frames with TTL expiry
 * (default 45s).
 *
 * Expiry is evaluated lazily on `update()`, `prune()`, `getActive()`, `isActive()`, and
 * `remove()`. To expire idle users in the background when no new frames arrive, either
 * schedule periodic `prune()` calls or opt in via `pruneIntervalMs` and call `dispose()`
 * on teardown.
 */
export class PresenceTracker {
  private readonly ttlMs: number;
  private readonly now: () => number;
  private readonly onChange?: (active: PresenceEntry[]) => void;
  private readonly entries = new Map<string, PresenceEntry>();
  private pruneTimer: ReturnType<typeof setInterval> | null = null;

  constructor(options: PresenceTrackerOptions = {}) {
    this.ttlMs = Math.max(0, options.ttlMs ?? 45_000);
    this.now = options.now ?? (() => Date.now());
    this.onChange = options.onChange;

    if (
      options.pruneIntervalMs !== undefined &&
      Number.isFinite(options.pruneIntervalMs) &&
      options.pruneIntervalMs > 0
    ) {
      this.pruneTimer = setInterval(() => {
        this.prune();
      }, options.pruneIntervalMs);
      if (
        typeof this.pruneTimer === "object" &&
        this.pruneTimer !== null &&
        "unref" in this.pruneTimer &&
        typeof this.pruneTimer.unref === "function"
      ) {
        this.pruneTimer.unref();
      }
    }
  }

  /**
   * Applies a `presence` `LiveFrame` and prunes expired entries.
   * Ignores non-`presence` frames and returns `false`.
   */
  update(frame: LiveFrame): boolean {
    if (frame.kind !== "presence") {
      return false;
    }

    const author = frame.author.trim();
    if (author.length === 0) {
      return false;
    }

    const expired = this.pruneInternal();

    if (isOfflinePresence(frame)) {
      const removed = this.entries.delete(author);
      if (removed || expired.length > 0) {
        this.emitChange();
      }
      return true;
    }

    const tsMs = this.now();
    const statusFromMeta =
      typeof frame.meta?.status === "string" && frame.meta.status.trim().length > 0
        ? frame.meta.status.trim()
        : undefined;
    const statusFromBody =
      typeof frame.body === "string" && frame.body.trim().length > 0
        ? frame.body.trim()
        : undefined;
    const status = statusFromMeta ?? statusFromBody;

    this.entries.set(author, {
      author,
      lastSeenMs: tsMs,
      lastSeenIso: frame.ts || new Date(tsMs).toISOString(),
      ...(status !== undefined ? { status } : {}),
      ...(frame.meta ? { meta: { ...frame.meta } } : {}),
    });

    this.emitChange();
    return true;
  }

  /** Removes expired entries and returns the list of expired author IDs. */
  prune(): string[] {
    const expired = this.pruneInternal();
    if (expired.length > 0) {
      this.emitChange();
    }
    return expired;
  }

  /** Returns currently active (non-expired) participants, most recently seen first. */
  getActive(): PresenceEntry[] {
    const expired = this.pruneInternal();
    if (expired.length > 0) {
      this.emitChange();
    }
    return this.sortedSnapshot();
  }

  /** Returns true if `author` is currently active (not expired). */
  isActive(author: string): boolean {
    const normalized = author.trim();
    const expired = this.pruneInternal();
    if (expired.length > 0) {
      this.emitChange();
    }
    if (normalized.length === 0) {
      return false;
    }
    return this.entries.has(normalized);
  }

  /** Explicitly removes an author from presence tracking and prunes expired entries. */
  remove(author: string): boolean {
    const normalized = author.trim();
    const expired = this.pruneInternal();
    const deleted =
      normalized.length > 0 ? this.entries.delete(normalized) : false;
    if (deleted || expired.length > 0) {
      this.emitChange();
    }
    return deleted;
  }

  /** Clears all tracked participants. */
  clear(): void {
    if (this.entries.size === 0) {
      return;
    }
    this.entries.clear();
    this.emitChange();
  }

  /** Stops any opt-in periodic prune timer created via `pruneIntervalMs`. */
  dispose(): void {
    if (this.pruneTimer !== null) {
      clearInterval(this.pruneTimer);
      this.pruneTimer = null;
    }
  }

  private pruneInternal(): string[] {
    const current = this.now();
    const expired: string[] = [];
    for (const [author, entry] of this.entries.entries()) {
      if (current - entry.lastSeenMs >= this.ttlMs) {
        this.entries.delete(author);
        expired.push(author);
      }
    }
    return expired;
  }

  private sortedSnapshot(): PresenceEntry[] {
    return Array.from(this.entries.values())
      .map((entry) => ({
        ...entry,
        ...(entry.meta ? { meta: { ...entry.meta } } : {}),
      }))
      .sort((a, b) => {
        if (a.lastSeenMs !== b.lastSeenMs) {
          return b.lastSeenMs - a.lastSeenMs;
        }
        return a.author < b.author ? -1 : a.author > b.author ? 1 : 0;
      });
  }

  private emitChange(): void {
    this.onChange?.(this.sortedSnapshot());
  }
}
