import {
  assertValidKodemaId,
  KodemaApiError,
  type AccessTokenProvider,
  type KodemaClient,
  type UnauthorizedHandler,
  type UnauthorizedRefreshOutcome,
} from "./client.js";
import type { components, operations } from "./generated/openapi.js";

/** Parsed Server-Sent Event frame conforming to the WHATWG EventSource specification. */
export interface SSEEvent {
  /** Event type from `event:` line, defaulting to `"message"`. */
  event: string;
  /** Event payload with multiple `data:` lines joined by `"\n"`. */
  data: string;
  /** Last seen event ID (`id:`), if any. */
  id?: string;
  /** Reconnection interval from `retry:` line in milliseconds, if supplied on this event. */
  retry?: number;
}

/** Default maximum buffered bytes for a single SSE line (8 MiB). */
export const DEFAULT_MAX_SSE_LINE_BYTES = 8 * 1024 * 1024;

/** Default maximum buffered bytes across `data:` lines of a single SSE event (8 MiB). */
export const DEFAULT_MAX_SSE_EVENT_BYTES = 8 * 1024 * 1024;

export interface SSEParserCallbacks {
  onComment?: (comment: string) => void;
  onLastEventId?: (id: string) => void;
  onRetry?: (retryMs: number) => void;
  /** Maximum buffered UTF-8 bytes for a single SSE line. Defaults to 8 MiB. */
  maxLineBytes?: number;
  /** Maximum buffered UTF-8 bytes across `data:` lines of a single SSE event. Defaults to 8 MiB. */
  maxEventBytes?: number;
}

function utf8ByteLength(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && i + 1 < text.length) {
      const next = text.charCodeAt(i + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
        continue;
      }
      bytes += 3;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

/**
 * Incremental WHATWG-compliant Server-Sent Events parser.
 *
 * Handles arbitrary `Uint8Array` chunk boundaries (including multi-byte UTF-8 sequences split
 * mid-codepoint and `\r\n` split across chunks), multi-line `data:` fields, custom `event:`
 * types, `id:` tracking (ignoring IDs containing NUL), `retry:` directives, `: comment`
 * keepalive lines, and configurable per-line/per-event memory bounds.
 */
export class SSEParser {
  private readonly decoder = new TextDecoder("utf-8");
  private readonly callbacks: SSEParserCallbacks;
  private readonly maxLineBytes: number;
  private readonly maxEventBytes: number;

  private started = false;
  private pendingCR = false;
  private lineBuffer = "";
  private lineBytes = 0;
  private eventType = "";
  private dataLines: string[] = [];
  private eventBytes = 0;
  private lastEventId?: string;
  private eventRetryMs?: number;

  constructor(callbacks: SSEParserCallbacks = {}, initialLastEventId?: string) {
    this.callbacks = callbacks;
    this.maxLineBytes = normalizeByteLimit(
      callbacks.maxLineBytes,
      DEFAULT_MAX_SSE_LINE_BYTES,
    );
    this.maxEventBytes = normalizeByteLimit(
      callbacks.maxEventBytes,
      DEFAULT_MAX_SSE_EVENT_BYTES,
    );
    this.lastEventId = initialLastEventId;
  }

  /** Most recent valid `id:` value observed by this parser. */
  get currentLastEventId(): string | undefined {
    return this.lastEventId;
  }

  /** Feeds a raw byte or string chunk and returns any complete SSE events emitted. */
  push(chunk: Uint8Array | string): SSEEvent[] {
    const text =
      typeof chunk === "string"
        ? chunk
        : this.decoder.decode(chunk, { stream: true });
    return this.consumeText(text);
  }

  /** Flushes any trailing decoder bytes at stream EOF and returns any complete events. */
  finish(): SSEEvent[] {
    const tail = this.decoder.decode();
    return tail.length > 0 ? this.consumeText(tail) : [];
  }

  private appendToLineBuffer(segment: string): void {
    const segBytes = utf8ByteLength(segment);
    if (this.lineBytes + segBytes > this.maxLineBytes) {
      this.lineBuffer = "";
      this.lineBytes = 0;
      throw new RangeError(
        `SSE line exceeds maximum allowed size of ${this.maxLineBytes} bytes`,
      );
    }
    this.lineBuffer += segment;
    this.lineBytes += segBytes;
  }

  private consumeText(raw: string): SSEEvent[] {
    if (raw.length === 0) {
      return [];
    }

    let text = raw;
    if (!this.started) {
      this.started = true;
      if (text.startsWith("\uFEFF")) {
        text = text.slice(1);
      }
    }

    let idx = 0;
    if (this.pendingCR) {
      this.pendingCR = false;
      if (text.charCodeAt(0) === 0x0a /* \n */) {
        idx = 1;
      }
    }

    const events: SSEEvent[] = [];
    let segmentStart = idx;

    while (idx < text.length) {
      const code = text.charCodeAt(idx);
      if (code === 0x0a /* \n */ || code === 0x0d /* \r */) {
        if (idx > segmentStart) {
          this.appendToLineBuffer(text.slice(segmentStart, idx));
        }
        const line = this.lineBuffer;
        this.lineBuffer = "";
        this.lineBytes = 0;
        const emitted = this.processLine(line);
        if (emitted) {
          events.push(emitted);
        }

        if (code === 0x0d /* \r */) {
          if (idx + 1 < text.length) {
            if (text.charCodeAt(idx + 1) === 0x0a /* \n */) {
              idx += 2;
            } else {
              idx += 1;
            }
          } else {
            this.pendingCR = true;
            idx += 1;
          }
        } else {
          idx += 1;
        }
        segmentStart = idx;
      } else {
        idx += 1;
      }
    }

    if (segmentStart < text.length) {
      this.appendToLineBuffer(text.slice(segmentStart));
    }

    return events;
  }

  private processLine(line: string): SSEEvent | undefined {
    if (line.length === 0) {
      if (this.dataLines.length === 0) {
        this.eventType = "";
        this.eventRetryMs = undefined;
        this.eventBytes = 0;
        return undefined;
      }
      const evt: SSEEvent = {
        event: this.eventType || "message",
        data: this.dataLines.join("\n"),
      };
      if (this.lastEventId !== undefined) {
        evt.id = this.lastEventId;
      }
      if (this.eventRetryMs !== undefined) {
        evt.retry = this.eventRetryMs;
      }
      this.eventType = "";
      this.dataLines = [];
      this.eventBytes = 0;
      this.eventRetryMs = undefined;
      return evt;
    }

    if (line.charCodeAt(0) === 0x3a /* : */) {
      this.callbacks.onComment?.(line.slice(1));
      return undefined;
    }

    const colonIdx = line.indexOf(":");
    let field: string;
    let value: string;
    if (colonIdx === -1) {
      field = line;
      value = "";
    } else {
      field = line.slice(0, colonIdx);
      value = line.slice(colonIdx + 1);
      if (value.startsWith(" ")) {
        value = value.slice(1);
      }
    }

    switch (field) {
      case "event":
        this.eventType = value;
        break;
      case "data": {
        const addedBytes =
          utf8ByteLength(value) + (this.dataLines.length > 0 ? 1 : 0);
        if (this.eventBytes + addedBytes > this.maxEventBytes) {
          this.eventType = "";
          this.dataLines = [];
          this.eventBytes = 0;
          this.eventRetryMs = undefined;
          throw new RangeError(
            `SSE event exceeds maximum allowed size of ${this.maxEventBytes} bytes`,
          );
        }
        this.dataLines.push(value);
        this.eventBytes += addedBytes;
        break;
      }
      case "id":
        if (!value.includes("\u0000")) {
          this.lastEventId = value;
          this.callbacks.onLastEventId?.(value);
        }
        break;
      case "retry":
        if (/^[0-9]+$/.test(value)) {
          const ms = Number.parseInt(value, 10);
          if (Number.isFinite(ms)) {
            this.eventRetryMs = ms;
            this.callbacks.onRetry?.(ms);
          }
        }
        break;
      default:
        break;
    }

    return undefined;
  }
}

function normalizeByteLimit(limit: number | undefined, fallback: number): number {
  if (limit === undefined) {
    return fallback;
  }
  if (!Number.isFinite(limit) || limit <= 0) {
    throw new RangeError(
      `SSE buffer limit must be a positive finite number, got ${String(limit)}`,
    );
  }
  return Math.floor(limit);
}

export interface SSEReconnectInfo {
  attempt: number;
  delayMs: number;
  lastEventId?: string;
  reason: unknown;
}

export interface SSEStreamOptions {
  /** Optional `KodemaClient` to share auth headers, credentials, fetch, and single-flight 401 refresh. */
  client?: KodemaClient;
  /** Custom fetch implementation (overrides `client.fetch` / `globalThis.fetch`). */
  fetch?: typeof globalThis.fetch;
  /** Additional request headers. */
  headers?: HeadersInit;
  /** Optional Bearer token supplier (used when `client` is not provided). */
  getAccessToken?: AccessTokenProvider;
  /** Fetch credentials mode (defaults to `client?.credentials ?? "include"`). */
  credentials?: RequestCredentials;
  /** Optional 401 refresh hook (used when `client` does not supply one). */
  onUnauthorized?: UnauthorizedHandler;
  /** AbortSignal to stop streaming cleanly without reconnecting. */
  signal?: AbortSignal;
  /** Initial `Last-Event-ID` cursor to send on the first connection. */
  lastEventId?: string;
  /** Whether to reconnect automatically on transient errors or EOF. Defaults to `true`. */
  reconnect?: boolean;
  /** Initial exponential backoff delay in ms. Defaults to `500`. */
  initialRetryMs?: number;
  /** Maximum exponential backoff delay in ms. Defaults to `30_000`. */
  maxRetryMs?: number;
  /** Exponential backoff multiplier. Defaults to `2`. */
  backoffFactor?: number;
  /** Maximum consecutive reconnect attempts before throwing. Defaults to `Infinity`. */
  maxRetries?: number;
  /**
   * Returns true if the given event ends the stream cleanly without reconnecting.
   * Defaults to `(evt) => evt.event === "settled"`.
   */
  isTerminalEvent?: (event: SSEEvent) => boolean;
  /** Called whenever a `200 OK` SSE connection opens. */
  onOpen?: (response: Response) => void;
  /** Called for SSE `: comment` keepalive lines. */
  onComment?: (comment: string) => void;
  /** Called before sleeping to reconnect. */
  onReconnect?: (info: SSEReconnectInfo) => void;
  /** Optional URL customizer invoked before each reconnect attempt. */
  buildReconnectUrl?: (
    baseUrl: string,
    lastEventId: string | undefined,
  ) => string;
  /**
   * Optional customizer for the outgoing `Last-Event-ID` header on each connection attempt.
   * Return `undefined` or `""` to omit `Last-Event-ID`.
   */
  resolveLastEventId?: (
    currentLastEventId: string | undefined,
    isReconnect: boolean,
  ) => string | undefined;
  /** Maximum buffered UTF-8 bytes for a single SSE line. Defaults to 8 MiB. */
  maxLineBytes?: number;
  /** Maximum buffered UTF-8 bytes across `data:` lines of a single SSE event. Defaults to 8 MiB. */
  maxEventBytes?: number;
  /** Injectable PRNG `[0, 1)` for deterministic jitter in tests. */
  random?: () => number;
  /** Injectable sleep function for deterministic tests. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
}

const NON_RETRYABLE_STATUSES = new Set([400, 403, 404, 405, 410, 422]);
const MAX_TIMEOUT_MS = 2_147_483_647;

function defaultIsTerminalEvent(event: SSEEvent): boolean {
  return event.event === "settled";
}

function defaultSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.resolve();
  }
  if (ms <= 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Computes a jittered exponential backoff delay clamped to `[0, min(maxMs, 2^31 - 1)]`,
 * safely avoiding `NaN` (e.g. `0 * Infinity`) and 32-bit `setTimeout` overflow.
 */
export function computeBackoffDelay(
  attempt: number,
  baseMs: number,
  maxMs: number,
  factor: number,
  random: () => number,
): number {
  const safeMax = Math.min(
    MAX_TIMEOUT_MS,
    Math.max(0, Number.isNaN(maxMs) ? 0 : maxMs),
  );
  const safeBase = Math.min(
    safeMax,
    Math.max(0, Number.isNaN(baseMs) ? 0 : baseMs),
  );
  if (safeBase === 0) {
    return 0;
  }
  const safeFactor =
    Number.isFinite(factor) && factor > 0 ? factor : 1;
  const safeAttempt = Math.max(0, Number.isFinite(attempt) ? attempt : 0);
  const raw = Math.min(safeMax, safeBase * Math.pow(safeFactor, safeAttempt));
  const jitter = 0.5 + 0.5 * Math.min(1, Math.max(0, random()));
  return Math.min(safeMax, Math.round(raw * jitter));
}

function readChunkWithAbort(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal?: AbortSignal,
): Promise<ReadableStreamReadResult<Uint8Array>> {
  if (!signal) {
    return reader.read();
  }
  if (signal.aborted) {
    return Promise.resolve({ done: true, value: undefined });
  }

  return new Promise<ReadableStreamReadResult<Uint8Array>>((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      if (settled) {
        return;
      }
      settled = true;
      resolve({ done: true, value: undefined });
    };

    signal.addEventListener("abort", onAbort, { once: true });

    reader.read().then(
      (result) => {
        if (settled) {
          return;
        }
        settled = true;
        signal.removeEventListener("abort", onAbort);
        resolve(result);
      },
      (error) => {
        if (settled) {
          return;
        }
        settled = true;
        signal.removeEventListener("abort", onAbort);
        if (signal.aborted) {
          resolve({ done: true, value: undefined });
        } else {
          reject(error);
        }
      },
    );
  });
}

async function resolveStreamHeaders(
  options: SSEStreamOptions,
  lastEventId: string | undefined,
  tokenOverride: string | undefined,
): Promise<Headers> {
  let headers: Headers;
  if (options.client) {
    headers = await options.client.resolveHeaders(
      options.headers,
      tokenOverride,
    );
  } else {
    headers = new Headers(options.headers);
    if (tokenOverride !== undefined) {
      if (tokenOverride.trim().length > 0) {
        headers.set("Authorization", `Bearer ${tokenOverride.trim()}`);
      } else {
        headers.delete("Authorization");
      }
    } else if (!headers.has("Authorization") && options.getAccessToken) {
      const token = await options.getAccessToken();
      if (typeof token === "string" && token.trim().length > 0) {
        headers.set("Authorization", `Bearer ${token.trim()}`);
      }
    }
  }

  if (!headers.has("Accept")) {
    headers.set("Accept", "text/event-stream");
  }
  if (!headers.has("Cache-Control")) {
    headers.set("Cache-Control", "no-cache");
  }
  if (lastEventId !== undefined && lastEventId.length > 0) {
    headers.set("Last-Event-ID", lastEventId);
  } else {
    headers.delete("Last-Event-ID");
  }

  return headers;
}

async function runUnauthorizedRefresh(
  options: SSEStreamOptions,
  failedGeneration: number,
): Promise<UnauthorizedRefreshOutcome> {
  if (options.client?.hasUnauthorizedHandler()) {
    return options.client.refreshUnauthorized(failedGeneration);
  }
  if (!options.onUnauthorized) {
    return { ok: false };
  }
  try {
    const result = await options.onUnauthorized();
    if (result === false) {
      return { ok: false };
    }
    return {
      ok: true,
      token:
        typeof result === "string" && result.trim().length > 0
          ? result.trim()
          : undefined,
    };
  } catch {
    return { ok: false };
  }
}

/**
 * Browser-grade Server-Sent Events client built on `fetch()` + `ReadableStream`.
 *
 * Unlike `window.EventSource`, this implementation sends `Authorization: Bearer` headers and/or
 * `credentials: "include"` (`HttpOnly` cookies) without ever putting auth tokens in URL query
 * strings, tracks `Last-Event-ID` and `X-Kodema-Event-Cursor`, handles single-flight 401 refresh,
 * and reconnects with bounded exponential backoff + jitter.
 */
export async function* streamSSE(
  url: string,
  options: SSEStreamOptions = {},
): AsyncGenerator<SSEEvent, void, undefined> {
  const fetchImpl =
    options.fetch ?? options.client?.fetch ?? ((...args) => globalThis.fetch(...args));
  const credentials =
    options.credentials ?? options.client?.credentials ?? "include";
  const reconnect = options.reconnect ?? true;
  const initialRetryMs = options.initialRetryMs ?? 500;
  const maxRetryMs = options.maxRetryMs ?? 30_000;
  const backoffFactor = options.backoffFactor ?? 2;
  const maxRetries = options.maxRetries ?? Number.POSITIVE_INFINITY;
  const isTerminalEvent = options.isTerminalEvent ?? defaultIsTerminalEvent;
  const random = options.random ?? Math.random;
  const sleep = options.sleep ?? defaultSleep;
  const signal = options.signal;
  const hasExplicitAuth = new Headers(options.headers).has("Authorization");

  let lastEventId = options.lastEventId;
  let serverRetryMs: number | undefined;
  let attempt = 0;
  let consecutive401s = 0;
  let tokenOverride: string | undefined;
  let isReconnect = false;

  while (!signal?.aborted) {
    const effectiveLastEventId = options.resolveLastEventId
      ? options.resolveLastEventId(lastEventId, isReconnect)
      : lastEventId;
    const targetUrl =
      isReconnect && options.buildReconnectUrl
        ? options.buildReconnectUrl(url, effectiveLastEventId)
        : url;
    const authGen = options.client?.authGeneration ?? 0;

    let response: Response;
    try {
      const headers = await resolveStreamHeaders(
        options,
        effectiveLastEventId,
        tokenOverride,
      );
      tokenOverride = undefined;

      response = await fetchImpl(targetUrl, {
        method: "GET",
        headers,
        credentials,
        signal,
      });
    } catch (error) {
      if (signal?.aborted) {
        return;
      }
      if (!reconnect || attempt >= maxRetries) {
        throw error;
      }
      const delayMs = computeBackoffDelay(
        attempt,
        serverRetryMs ?? initialRetryMs,
        maxRetryMs,
        backoffFactor,
        random,
      );
      attempt += 1;
      isReconnect = true;
      options.onReconnect?.({
        attempt,
        delayMs,
        lastEventId: effectiveLastEventId,
        reason: error,
      });
      await sleep(delayMs, signal);
      continue;
    }

    if (response.status === 401) {
      const hasRefresh =
        !hasExplicitAuth &&
        (Boolean(options.client?.hasUnauthorizedHandler()) ||
          typeof options.onUnauthorized === "function");

      if (hasRefresh && consecutive401s < 1 && !signal?.aborted) {
        const refresh = await runUnauthorizedRefresh(options, authGen);
        if (signal?.aborted) {
          await response.body?.cancel().catch(() => {});
          return;
        }
        if (refresh.ok) {
          await response.body?.cancel().catch(() => {});
          consecutive401s += 1;
          tokenOverride = refresh.token;
          continue;
        }
      }

      if (signal?.aborted) {
        await response.body?.cancel().catch(() => {});
        return;
      }

      throw await KodemaApiError.fromResponse(response);
    }

    if (!response.ok) {
      const apiError = await KodemaApiError.fromResponse(response);
      if (signal?.aborted) {
        return;
      }
      if (
        NON_RETRYABLE_STATUSES.has(response.status) ||
        !reconnect ||
        attempt >= maxRetries
      ) {
        throw apiError;
      }

      const delayMs = computeBackoffDelay(
        attempt,
        serverRetryMs ?? initialRetryMs,
        maxRetryMs,
        backoffFactor,
        random,
      );
      attempt += 1;
      isReconnect = true;
      options.onReconnect?.({
        attempt,
        delayMs,
        lastEventId: effectiveLastEventId,
        reason: apiError,
      });
      await sleep(delayMs, signal);
      continue;
    }

    const contentType = response.headers.get("Content-Type") ?? "";
    if (!contentType.toLowerCase().includes("text/event-stream")) {
      await response.body?.cancel().catch(() => {});
      const contentTypeError = new Error(
        `Expected text/event-stream response, got ${contentType || "missing Content-Type"}`,
      );
      if (signal?.aborted) {
        return;
      }
      if (!reconnect || attempt >= maxRetries) {
        throw contentTypeError;
      }
      const delayMs = computeBackoffDelay(
        attempt,
        serverRetryMs ?? initialRetryMs,
        maxRetryMs,
        backoffFactor,
        random,
      );
      attempt += 1;
      isReconnect = true;
      options.onReconnect?.({
        attempt,
        delayMs,
        lastEventId: effectiveLastEventId,
        reason: contentTypeError,
      });
      await sleep(delayMs, signal);
      continue;
    }

    const headerCursor = response.headers.get("X-Kodema-Event-Cursor")?.trim();
    if (headerCursor && !headerCursor.includes("\u0000") && !lastEventId) {
      lastEventId = headerCursor;
    }

    if (!response.body) {
      const emptyBodyError = new Error("SSE response body was empty");
      if (signal?.aborted) {
        return;
      }
      if (!reconnect || attempt >= maxRetries) {
        throw emptyBodyError;
      }
      const delayMs = computeBackoffDelay(
        attempt,
        serverRetryMs ?? initialRetryMs,
        maxRetryMs,
        backoffFactor,
        random,
      );
      attempt += 1;
      isReconnect = true;
      options.onReconnect?.({
        attempt,
        delayMs,
        lastEventId: effectiveLastEventId,
        reason: emptyBodyError,
      });
      await sleep(delayMs, signal);
      continue;
    }

    options.onOpen?.(response);

    let receivedActivity = false;
    const markStreamHealthy = () => {
      if (!receivedActivity) {
        receivedActivity = true;
        attempt = 0;
        consecutive401s = 0;
      }
    };

    const parser = new SSEParser(
      {
        onComment: (comment) => {
          markStreamHealthy();
          options.onComment?.(comment);
        },
        onLastEventId: (id) => {
          lastEventId = id;
        },
        onRetry: (ms) => {
          serverRetryMs = ms;
        },
        maxLineBytes: options.maxLineBytes,
        maxEventBytes: options.maxEventBytes,
      },
      lastEventId,
    );

    const reader = response.body.getReader();
    let streamError: unknown = undefined;
    let reachedEOF = false;

    try {
      while (!signal?.aborted) {
        const { done, value } = await readChunkWithAbort(reader, signal);
        if (done) {
          if (!signal?.aborted) {
            reachedEOF = true;
          }
          break;
        }
        if (value) {
          const events = parser.push(value);
          for (const evt of events) {
            markStreamHealthy();
            if (evt.id !== undefined) {
              lastEventId = evt.id;
            }
            const terminal = isTerminalEvent(evt);
            yield evt;
            if (terminal) {
              return;
            }
          }
        }
      }

      if (!signal?.aborted) {
        const tailEvents = parser.finish();
        for (const evt of tailEvents) {
          markStreamHealthy();
          if (evt.id !== undefined) {
            lastEventId = evt.id;
          }
          const terminal = isTerminalEvent(evt);
          yield evt;
          if (terminal) {
            return;
          }
        }
      }
    } catch (error) {
      if (signal?.aborted) {
        return;
      }
      if (error instanceof RangeError) {
        throw error;
      }
      streamError = error;
    } finally {
      if (!reachedEOF) {
        await reader.cancel().catch(() => {});
      }
      reader.releaseLock();
    }

    if (signal?.aborted) {
      return;
    }

    if (!reconnect || attempt >= maxRetries) {
      if (streamError !== undefined) {
        throw streamError;
      }
      return;
    }

    const delayMs = computeBackoffDelay(
      attempt,
      serverRetryMs ?? initialRetryMs,
      maxRetryMs,
      backoffFactor,
      random,
    );
    attempt += 1;
    isReconnect = true;
    options.onReconnect?.({
      attempt,
      delayMs,
      lastEventId: options.resolveLastEventId
        ? options.resolveLastEventId(lastEventId, true)
        : lastEventId,
      reason: streamError ?? "stream closed",
    });
    await sleep(delayMs, signal);
  }
}

/** Canonical Kodema project lifecycle event types from OpenAPI, open for forward compatibility. */
export type ProjectEventType =
  | NonNullable<
      NonNullable<operations["event.stream"]["parameters"]["query"]>["type"]
    >[number]
  | (string & {});

/** Generated `StreamEvent` payload with `data` widened to `unknown` (matching `json.RawMessage`). */
export type StreamEvent = Omit<components["schemas"]["StreamEvent"], "data"> & {
  data?: unknown;
};

export interface StreamProjectEventsOptions
  extends Omit<SSEStreamOptions, "client"> {
  /** Opaque cursor to resume strictly after (`?since=...`). */
  since?: string;
  /** Alias for `since` (`?after=...`). */
  after?: string;
  /** Canonical lifecycle event types to subscribe to (repeated `?type=...` query params). */
  types?: readonly ProjectEventType[];
}

/**
 * Streams committed durable project events from `/api/v1/projects/{project}/events/stream`.
 *
 * Uses `fetch()` SSE with header/cookie auth (never query tokens), tracks `X-Kodema-Event-Cursor`
 * and `id:` cursor frames for lossless `Last-Event-ID` reconnection, and yields typed `StreamEvent`
 * payloads.
 */
export async function* streamProjectEvents(
  client: KodemaClient,
  projectId: string,
  options: StreamProjectEventsOptions = {},
): AsyncGenerator<StreamEvent, void, undefined> {
  const validProjectId = assertValidKodemaId(projectId, "projectId");
  const { since, after, types, ...sseOptions } = options;

  const query = new URLSearchParams();
  if (since !== undefined && since.trim().length > 0) {
    query.set("since", since.trim());
  }
  if (after !== undefined && after.trim().length > 0) {
    query.set("after", after.trim());
  }
  if (types) {
    for (const eventType of types) {
      const trimmed = eventType.trim();
      if (trimmed.length > 0) {
        query.append("type", trimmed);
      }
    }
  }

  const url = client.buildUrl(
    `/api/v1/projects/${encodeURIComponent(validProjectId)}/events/stream`,
    query,
  );

  for await (const evt of streamSSE(url, { ...sseOptions, client })) {
    const trimmed = evt.data.trim();
    if (trimmed.length === 0) {
      continue;
    }
    const parsed = JSON.parse(trimmed) as StreamEvent;
    yield parsed;
  }
}
