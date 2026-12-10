import { KodemaApiError, KodemaClient } from "@kodema/sdk";
import type {
  KodemaConnectionConfig,
  KodemaDesktopBridge,
} from "../../electron/types.js";

export interface DesktopClientContext {
  client: KodemaClient;
  config: KodemaConnectionConfig;
  isElectron: boolean;
}

function createAbortError(): Error {
  if (typeof DOMException !== "undefined") {
    return new DOMException("The operation was aborted.", "AbortError");
  }
  const err = new Error("The operation was aborted.");
  err.name = "AbortError";
  return err;
}

function headersToRecord(
  base?: HeadersInit,
  override?: HeadersInit,
): Record<string, string> {
  const merged = new Headers(base);
  if (override) {
    new Headers(override).forEach((value, key) => {
      merged.set(key, value);
    });
  }
  const out: Record<string, string> = {};
  merged.forEach((value, key) => {
    out[key] = value;
  });
  return out;
}

async function normalizeBodyToString(
  input: RequestInfo | URL,
  init?: RequestInit,
): Promise<string | undefined> {
  const rawBody = init?.body;
  if (rawBody !== undefined && rawBody !== null) {
    if (typeof rawBody === "string") {
      return rawBody;
    }
    if (rawBody instanceof URLSearchParams) {
      return rawBody.toString();
    }
    if (rawBody instanceof ArrayBuffer) {
      return new TextDecoder("utf-8").decode(rawBody);
    }
    if (ArrayBuffer.isView(rawBody)) {
      return new TextDecoder("utf-8").decode(rawBody);
    }
    if (typeof Blob !== "undefined" && rawBody instanceof Blob) {
      return rawBody.text();
    }
    return String(rawBody);
  }
  if (typeof Request !== "undefined" && input instanceof Request && input.body !== null) {
    return input.text();
  }
  return undefined;
}

/**
 * Creates a WHATWG `fetch()` implementation backed by Electron's main-process
 * Node `http`/`https` transport (`window.kodemaDesktop`), avoiding single-origin
 * CORS failures, honoring the configured PEM CA bundle natively via OpenSSL,
 * and keeping Bearer tokens strictly isolated in Electron main.
 */
export function createDesktopFetch(
  desktop: KodemaDesktopBridge,
): typeof globalThis.fetch {
  return async (
    input: RequestInfo | URL,
    init?: RequestInit,
  ): Promise<Response> => {
    const isRequestObj =
      typeof Request !== "undefined" && input instanceof Request;
    const urlStr =
      typeof input === "string"
        ? input
        : input instanceof URL
          ? input.href
          : input.url;
    const method = (
      init?.method ?? (isRequestObj ? input.method : "GET")
    ).toUpperCase();
    const headers = headersToRecord(
      isRequestObj ? input.headers : undefined,
      init?.headers,
    );
    const signal = init?.signal ?? (isRequestObj ? input.signal : undefined);

    if (signal?.aborted) {
      throw createAbortError();
    }

    const body = await normalizeBodyToString(input, init);
    if (signal?.aborted) {
      throw createAbortError();
    }

    const accept = (headers.accept ?? headers.Accept ?? "").toLowerCase();
    const isEventStream = accept.includes("text/event-stream");

    if (isEventStream) {
      const streamId = crypto.randomUUID();
      let streamController: ReadableStreamDefaultController<Uint8Array> | null =
        null;
      const bufferedChunks: Uint8Array[] = [];
      let ended = false;
      let streamErr: Error | null = null;
      let aborted = false;

      const onAbort = () => {
        if (aborted) return;
        aborted = true;
        void desktop.abortStream(streamId).catch(() => {});
        if (streamController && !ended && !streamErr) {
          ended = true;
          try {
            streamController.close();
          } catch {
            // Stream already closed/errored
          }
        }
      };

      signal?.addEventListener("abort", onAbort, { once: true });

      const readable = new ReadableStream<Uint8Array>({
        start(controller) {
          streamController = controller;
          for (const chunk of bufferedChunks) {
            controller.enqueue(chunk);
          }
          bufferedChunks.length = 0;
          if (streamErr) {
            controller.error(streamErr);
          } else if (ended || aborted) {
            controller.close();
          }
        },
        cancel() {
          signal?.removeEventListener("abort", onAbort);
          aborted = true;
          void desktop.abortStream(streamId).catch(() => {});
        },
      });

      let openResult;
      try {
        openResult = await desktop.openStream(
          streamId,
          { method, path: urlStr, headers, body },
          {
            onChunk: (chunk) => {
              if (aborted || ended || streamErr) return;
              const copy =
                chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk);
              if (streamController) {
                try {
                  streamController.enqueue(copy);
                } catch {
                  // Stream already closed
                }
              } else {
                bufferedChunks.push(copy);
              }
            },
            onEnd: () => {
              signal?.removeEventListener("abort", onAbort);
              if (ended || streamErr) return;
              ended = true;
              if (streamController) {
                try {
                  streamController.close();
                } catch {
                  // Stream already closed
                }
              }
            },
            onError: (message) => {
              signal?.removeEventListener("abort", onAbort);
              if (ended || streamErr) return;
              const err = new Error(message || "Desktop SSE stream error");
              streamErr = err;
              if (streamController) {
                try {
                  streamController.error(err);
                } catch {
                  // Stream already closed
                }
              }
            },
          },
        );
      } catch (err) {
        signal?.removeEventListener("abort", onAbort);
        if (aborted || signal?.aborted) {
          throw createAbortError();
        }
        throw err;
      }

      if (aborted || signal?.aborted) {
        signal?.removeEventListener("abort", onAbort);
        void desktop.abortStream(streamId).catch(() => {});
        throw createAbortError();
      }

      const nullBody =
        openResult.status === 204 ||
        openResult.status === 304 ||
        method === "HEAD";
      if (nullBody) {
        signal?.removeEventListener("abort", onAbort);
        void desktop.abortStream(streamId).catch(() => {});
      }

      return new Response(nullBody ? null : readable, {
        status: openResult.status,
        statusText: openResult.statusText,
        headers: openResult.headers,
      });
    }

    const requestPromise = desktop.request({
      method,
      path: urlStr,
      headers,
      body,
    });

    const res = signal
      ? await new Promise<Awaited<typeof requestPromise>>((resolve, reject) => {
          const onAbort = () => reject(createAbortError());
          signal.addEventListener("abort", onAbort, { once: true });
          requestPromise.then(
            (value) => {
              signal.removeEventListener("abort", onAbort);
              resolve(value);
            },
            (err) => {
              signal.removeEventListener("abort", onAbort);
              reject(err);
            },
          );
        })
      : await requestPromise;

    const hasNoBody =
      res.status === 204 || res.status === 304 || method === "HEAD";
    return new Response(hasNoBody ? null : res.body, {
      status: res.status,
      statusText: res.statusText,
      headers: res.headers,
    });
  };
}

/**
 * Builds a `KodemaClient` connected either through Electron's main-process
 * HTTPS & SSE transport (`window.kodemaDesktop`, with CA trust, origin-scoped
 * token isolation, and single-flight refresh) or via relative single-origin URLs
 * when running in pure Vite browser dev mode.
 */
export function createAppKodemaClient(options: {
  baseUrl?: string;
  getAccessToken?: () => string | null | Promise<string | null>;
  onUnauthorized?: () => Promise<boolean | string | null | void>;
}): KodemaClient {
  const desktop = window.kodemaDesktop;
  const resolvedBaseUrl = desktop
    ? (options.baseUrl ?? "https://127.0.0.1:8443")
    : "";

  return new KodemaClient({
    baseUrl: resolvedBaseUrl,
    credentials: desktop ? "same-origin" : "include",
    ...(desktop ? { fetch: createDesktopFetch(desktop) } : {}),
    getAccessToken: desktop ? undefined : options.getAccessToken,
    onUnauthorized:
      options.onUnauthorized ??
      (desktop
        ? async () => {
            return desktop.refreshAccessToken();
          }
        : undefined),
  });
}

/**
 * Invokes a Kodema registry `GET` route that requires a JSON envelope body
 * (such as `execution.logs.read`, filtered `thread.list`, or `execution.list`)
 * through Electron's main-process HTTPS bridge, bypassing Chromium `fetch()`'s
 * GET-body restriction. Retries once after single-flight token refresh on 401.
 */
export async function desktopGetWithEnvelope<TBody>(
  path: string,
  input: Record<string, unknown>,
  operation?: string,
): Promise<TBody> {
  const desktop = window.kodemaDesktop;
  if (!desktop) {
    throw new TypeError(
      `desktopGetWithEnvelope(${path}) requires the Electron desktop bridge; browser fetch() forbids bodies on GET.`,
    );
  }

  const executeOnce = () =>
    desktop.request({
      method: "GET",
      path,
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ input }),
    });

  let res = await executeOnce();
  if (res.status === 401) {
    const refreshed = await desktop.refreshAccessToken();
    if (refreshed) {
      res = await executeOnce();
    }
  }

  if (res.status < 200 || res.status >= 300) {
    let parsed: unknown = res.body;
    try {
      parsed = JSON.parse(res.body);
    } catch {
      // Keep raw text
    }
    const errObj =
      typeof parsed === "object" && parsed !== null
        ? (parsed as Record<string, unknown>)
        : {};
    throw new KodemaApiError({
      status: res.status,
      code:
        typeof errObj.code === "string" ? errObj.code : "internal_failure",
      message:
        typeof errObj.message === "string"
          ? errObj.message
          : res.statusText || `HTTP ${res.status}`,
      operation,
      rawBody: parsed,
    });
  }

  const parsed = JSON.parse(res.body) as { operation?: string; body?: TBody };
  if (parsed && typeof parsed === "object" && "body" in parsed) {
    return parsed.body as TBody;
  }
  return parsed as unknown as TBody;
}
