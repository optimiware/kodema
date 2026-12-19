import createClient, {
  type Client,
  type FetchOptions,
  type HeadersOptions,
} from "openapi-fetch";
import type {
  FilterKeys,
  HttpMethod,
  MediaType,
  OperationRequestBodyContent,
  PathsWithMethod,
  RequiredKeysOf,
  ResponseObjectMap,
  SuccessResponse,
} from "openapi-typescript-helpers";
import type { components, paths } from "./generated/openapi.js";

/** Stable public Kodema error code (open for forward-compatible codes). */
export type KodemaErrorCode =
  | components["schemas"]["ErrorCode"]
  | (string & {});

/** Standard Kodema operation response envelope. */
export interface KodemaEnvelope<TBody = unknown, TOp extends string = string> {
  operation: TOp;
  body: TBody;
  replayed?: boolean;
}

/** Unwraps `{ operation, body, replayed? }` envelopes while preserving non-enveloped responses. */
export type UnwrapKodemaBody<T> = T extends {
  operation: string;
  body: infer TBody;
}
  ? TBody
  : T;

/** Makes `idempotency_key` optional on Kodema mutating operation request envelopes. */
export type OptionalIdempotencyKey<T> = T extends {
  idempotency_key: string;
  input: unknown;
}
  ? Omit<T, "idempotency_key"> & { idempotency_key?: string }
  : T;

type RelaxedBodyOption<T> = OperationRequestBodyContent<T> extends never
  ? { body?: never }
  : FetchOptions<T> extends { body: infer TBody }
    ? Omit<FetchOptions<T>, "body"> & { body: OptionalIdempotencyKey<TBody> }
    : FetchOptions<T> extends { body?: infer TBody }
      ? Omit<FetchOptions<T>, "body"> & {
          body?: OptionalIdempotencyKey<Exclude<TBody, undefined>>;
        }
      : FetchOptions<T>;

export type KodemaRequestInit<
  Path extends keyof paths,
  Method extends HttpMethod,
> = RelaxedBodyOption<FilterKeys<paths[Path], Method>>;

type InitArgs<Init> = RequiredKeysOf<Init> extends never
  ? [init?: Init]
  : [init: Init];

type OperationResponses<
  Path extends keyof paths,
  Method extends HttpMethod,
> = ResponseObjectMap<FilterKeys<paths[Path], Method>> extends Record<
  string | number,
  any
>
  ? ResponseObjectMap<FilterKeys<paths[Path], Method>>
  : never;

export type KodemaSuccessResponse<
  Path extends keyof paths,
  Method extends HttpMethod,
  Media extends MediaType = MediaType,
> = SuccessResponse<OperationResponses<Path, Method>, Media>;

export type AccessTokenProvider = () =>
  | string
  | null
  | undefined
  | Promise<string | null | undefined>;

export type UnauthorizedHandlerResult =
  | boolean
  | string
  | null
  | void;

export type UnauthorizedHandler = () =>
  | UnauthorizedHandlerResult
  | Promise<UnauthorizedHandlerResult>;

export interface UnauthorizedRefreshOutcome {
  ok: boolean;
  token?: string;
}

export type QueryValue =
  | string
  | number
  | boolean
  | null
  | undefined
  | readonly (string | number | boolean | null | undefined)[];

export interface KodemaClientOptions {
  /**
   * API origin or base path. Defaults to `""` for single-origin relative URLs in browsers.
   */
  baseUrl?: string;
  /**
   * Optional Bearer token supplier (`Authorization: Bearer <token>`).
   * Tokens are sent strictly via the `Authorization` header and never in query strings.
   */
  getAccessToken?: AccessTokenProvider;
  /**
   * Fetch credentials mode. Defaults to `"include"` for same-origin `HttpOnly` cookie sessions.
   */
  credentials?: RequestCredentials;
  /**
   * Custom fetch implementation (defaults to `globalThis.fetch`).
   */
  fetch?: typeof globalThis.fetch;
  /**
   * Optional extra default headers applied to every request.
   */
  headers?: HeadersInit;
  /**
   * Single-flight OIDC refresh hook invoked on HTTP 401 responses.
   *
   * Concurrent 401s coalesce onto one in-flight refresh promise.
   * - Return `false` (or throw/reject) to abort retry and surface a 401 `KodemaApiError`.
   * - Return a non-empty `string` to retry with that refreshed Bearer token.
   * - Return `true`, `null`, or `undefined` to retry using `getAccessToken()` / refreshed cookies.
   */
  onUnauthorized?: UnauthorizedHandler;
}

export interface KodemaApiErrorInit {
  details?: components["schemas"]["ContinuityErrorDetails"];
  status: number;
  code: string;
  message: string;
  operation?: string;
  requestId?: string;
  rawBody?: unknown;
}

/** Typed error thrown when the Kodema control plane returns a non-2xx HTTP response. */
export class KodemaApiError extends Error {
  readonly details?: components["schemas"]["ContinuityErrorDetails"];
  readonly status: number;
  readonly code: string;
  readonly operation?: string;
  readonly requestId?: string;
  readonly rawBody?: unknown;

  constructor(init: KodemaApiErrorInit) {
    super(init.message);
    this.name = "KodemaApiError";
    this.status = init.status;
    this.code = init.code;
    // Keep untrusted/forward-compatible diagnostics in rawBody. A fallback
    // code inferred from the HTTP status cannot authenticate typed details.
    const details = init.details ?? (isPlainRecord(init.rawBody) && init.rawBody.code === init.code
      ? init.rawBody.details
      : undefined);
    if (isContinuityDetails(details, init.status, init.code)) {
      this.details = { ...details };
    }
    if (init.operation !== undefined) {
      this.operation = init.operation;
    }
    if (init.requestId !== undefined) {
      this.requestId = init.requestId;
    }
    if (init.rawBody !== undefined) {
      this.rawBody = init.rawBody;
    }
    Object.setPrototypeOf(this, new.target.prototype);
  }

  /**
   * Builds a `KodemaApiError` from an HTTP `Response` and an optional pre-parsed body.
   */
  static async fromResponse(
    response: Response,
    parsedBody?: unknown,
    operation?: string,
  ): Promise<KodemaApiError> {
    let rawBody = parsedBody;
    if (rawBody === undefined) {
      rawBody = await readErrorBody(response);
    }

    const fallbackCode = defaultErrorCodeForStatus(response.status);
    const fallbackMessage =
      response.statusText && response.statusText.trim().length > 0
        ? `HTTP ${response.status} ${response.statusText}`
        : `HTTP ${response.status}`;

    if (isPlainRecord(rawBody)) {
      const code =
        typeof rawBody.code === "string" && rawBody.code.trim().length > 0
          ? rawBody.code
          : fallbackCode;
      const message =
        typeof rawBody.message === "string" && rawBody.message.trim().length > 0
          ? rawBody.message
          : fallbackMessage;
      const requestId =
        typeof rawBody.request_id === "string" &&
        rawBody.request_id.trim().length > 0
          ? rawBody.request_id
          : undefined;
      return new KodemaApiError({
        status: response.status,
        code,
        message,
        operation,
        requestId,
        rawBody,
      });
    }

    if (typeof rawBody === "string" && rawBody.trim().length > 0) {
      return new KodemaApiError({
        status: response.status,
        code: fallbackCode,
        message: rawBody.trim(),
        operation,
        rawBody,
      });
    }

    return new KodemaApiError({
      status: response.status,
      code: fallbackCode,
      message: fallbackMessage,
      operation,
      rawBody,
    });
  }
}

const MUTATING_METHODS = new Set(["POST", "PUT", "PATCH", "DELETE"]);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value)
  );
}

type ContinuityDetails = components["schemas"]["ContinuityErrorDetails"];

// Keep this exhaustive against the generated reason union. In particular,
// a stale caller (409) and a mismatched live work ref (412) are distinct.
const reasonStatuses = new Map<string, number>(Object.entries({
  invalid_field: 400,
  missing_input: 400,
  ambiguous_repository: 400,
  missing_defaults: 400,
  ineligible_pipeline: 400,
  stale_candidate: 409,
  lifecycle_changed: 409,
  writer_active: 409,
  selection_changed: 409,
  binding_changed: 409,
  target_moved: 409,
  stale_observation: 409,
  superseded: 409,
  work_ref_mismatch: 412,
} satisfies Record<ContinuityDetails["reason"], 400 | 409 | 412>));

export function isCommit(value: unknown): value is string {
  return typeof value === "string" &&
    /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(value) && !/^0+$/.test(value);
}

function isContinuityDetails(
  value: unknown, status: number, code: string,
): value is ContinuityDetails {
  if (!isPlainRecord(value) || !Object.hasOwn(value, "reason") ||
      typeof value.reason !== "string" || reasonStatuses.get(value.reason) !== status ||
      code !== defaultErrorCodeForStatus(status)) {
    return false;
  }
  for (const [key, member] of Object.entries(value)) {
    switch (key) {
      case "reason":
        break;
      case "field":
        if (typeof member !== "string" || /[\0\uD800-\uDFFF]/u.test(member) ||
            new TextEncoder().encode(member).length > 128) return false;
        break;
      case "writer_execution_id":
        if (typeof member !== "string" || !KODEMA_ID_PATTERN.test(member)) return false;
        break;
      case "work_ref":
        if (typeof member !== "string" || member.length > "refs/heads/".length + 128 ||
            !/^refs\/heads\/work\/[A-Za-z0-9_./-]+$/.test(member) ||
            /\.\.|\/\/|\/\.|\.lock(?:\/|$)|[/.]$/.test(member)) return false;
        break;
      case "work_revision":
        if (typeof member !== "number" || !Number.isSafeInteger(member) || member < 0) return false;
        break;
      case "recorded_work_commit":
      case "observed_work_commit":
        if (member !== "" && !isCommit(member)) return false;
        break;
      case "current_ref_commit":
        if (!isCommit(member)) return false;
        break;
      default:
        return false;
    }
  }
  const recorded = Object.hasOwn(value, "recorded_work_commit");
  if (recorded !== Object.hasOwn(value, "work_revision") ||
      (recorded && (value.work_revision === 0) !== (value.recorded_work_commit === ""))) {
    return false;
  }
  switch (value.reason) {
    case "writer_active":
      return Object.hasOwn(value, "writer_execution_id");
    case "stale_candidate":
      return recorded;
    case "work_ref_mismatch":
      return recorded && Object.hasOwn(value, "work_ref") && Object.hasOwn(value, "observed_work_commit");
    default:
      return true;
  }
}

function isKodemaEnvelopeResponse(
  value: unknown,
): value is KodemaEnvelope<unknown, string> {
  return (
    isPlainRecord(value) &&
    typeof value.operation === "string" &&
    "body" in value
  );
}

function defaultErrorCodeForStatus(status: number): string {
  switch (status) {
    case 400:
    case 405:
      return "invalid_input";
    case 401:
      return "unauthenticated";
    case 403:
      return "forbidden";
    case 404:
      return "not_found";
    case 408:
      return "deadline_expired";
    case 409:
      return "version_conflict";
    case 412:
      return "revision_drift";
    case 422:
      return "changed_idempotency_content";
    case 429:
      return "budget_exceeded";
    case 501:
      return "unsupported_capability";
    case 502:
      return "uncertain_external_effect";
    case 503:
      return "dependency_unavailable";
    default:
      return "internal_failure";
  }
}

async function readErrorBody(response: Response): Promise<unknown> {
  try {
    const text = await response.text();
    if (!text) {
      return undefined;
    }
    try {
      return JSON.parse(text) as unknown;
    } catch {
      return text;
    }
  } catch {
    return undefined;
  }
}

function trimTrailingSlash(url: string): string {
  let end = url.length;
  while (end > 0 && url[end - 1] === "/") {
    end--;
  }
  return url.slice(0, end);
}

const KODEMA_ID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;

/**
 * Validates that a Kodema resource identifier (such as `projectId` or `threadId`) conforms
 * to Kodema's ID grammar (`/^[A-Za-z0-9_-]{1,128}$/`) and cannot traverse URL paths.
 */
export function assertValidKodemaId(value: string, label = "id"): string {
  if (
    typeof value !== "string" ||
    value === "" ||
    value === "." ||
    value === ".." ||
    !KODEMA_ID_PATTERN.test(value)
  ) {
    throw new TypeError(
      `Invalid Kodema ${label}: must match /^[A-Za-z0-9_-]{1,128}$/`,
    );
  }
  return value;
}

/**
 * Shallow-clones a Kodema mutating operation envelope (`{ input, ... }`) and attaches a fresh
 * `crypto.randomUUID()` `idempotency_key` if one is missing or blank. Never mutates `body`.
 */
export function attachIdempotencyKey<T>(method: string, body: T): T {
  if (!MUTATING_METHODS.has(method.toUpperCase())) {
    return body;
  }
  if (!isPlainRecord(body) || !("input" in body)) {
    return body;
  }
  if (
    typeof body.idempotency_key === "string" &&
    body.idempotency_key.trim().length > 0
  ) {
    return body;
  }
  return {
    ...body,
    idempotency_key: crypto.randomUUID(),
  } as T;
}

function maybeAttachIdempotencyKeyToJsonString(
  method: string,
  bodyText: string,
): string {
  if (!MUTATING_METHODS.has(method.toUpperCase())) {
    return bodyText;
  }
  try {
    const parsed = JSON.parse(bodyText) as unknown;
    const updated = attachIdempotencyKey(method, parsed);
    if (updated === parsed) {
      return bodyText;
    }
    return JSON.stringify(updated);
  } catch {
    return bodyText;
  }
}

function normalizeHeadersOptions(headers?: HeadersOptions | HeadersInit): Headers {
  const result = new Headers();
  if (!headers) {
    return result;
  }
  if (headers instanceof Headers) {
    headers.forEach((value, key) => {
      result.set(key, value);
    });
    return result;
  }
  if (Array.isArray(headers)) {
    for (const [key, value] of headers) {
      result.append(key, value);
    }
    return result;
  }
  for (const [key, value] of Object.entries(headers)) {
    if (value === null || value === undefined) {
      continue;
    }
    if (Array.isArray(value)) {
      for (const item of value) {
        result.append(key, String(item));
      }
    } else {
      result.set(key, String(value));
    }
  }
  return result;
}

/**
 * Lightweight request container used only when `openapi-fetch` constructs a relative URL
 * in a non-browser runtime (such as Node.js tests) where `new Request("/api/...")` throws.
 */
interface RelativeRequestShim {
  readonly __kodemaRelativeRequest: true;
  readonly url: string;
  readonly method: string;
  readonly headers: Headers;
  readonly body: BodyInit | null;
  readonly credentials?: RequestCredentials;
  readonly signal?: AbortSignal | null;
  readonly init: RequestInit;
}

function isRelativeRequestShim(value: unknown): value is RelativeRequestShim {
  return (
    typeof value === "object" &&
    value !== null &&
    "__kodemaRelativeRequest" in value &&
    (value as RelativeRequestShim).__kodemaRelativeRequest === true
  );
}

function assertNoBodyOnGetOrHead(
  method: string,
  url: string,
  body: unknown,
): void {
  const upper = method.toUpperCase();
  if ((upper === "GET" || upper === "HEAD") && body !== undefined && body !== null) {
    throw new TypeError(
      `KodemaClient: HTTP ${upper} requests cannot carry a request body in fetch()-based runtimes (${url}). ` +
        `Browser and WHATWG fetch() prohibit bodies on GET/HEAD; use a parameterless GET or proxy filtered GET envelopes server-side.`,
    );
  }
}

function isRelativeUrlOnlyFailure(
  NativeRequest: typeof Request,
  input: string,
  init?: RequestInit,
): boolean {
  try {
    new URL(input);
    return false;
  } catch {
    // Expected for relative URLs
  }
  try {
    new URL(input, "http://kodema.invalid");
  } catch {
    return false;
  }
  try {
    if (init) {
      const { body: _ignoredBody, ...rest } = init;
      new NativeRequest("http://kodema.invalid/", rest);
    }
    return true;
  } catch {
    return false;
  }
}

function createRelativeAwareRequestClass(): typeof Request {
  const NativeRequest = globalThis.Request;

  function KodemaRequest(
    input: RequestInfo | URL,
    init?: RequestInit,
  ): Request {
    const method = (
      init?.method ??
      (typeof input === "object" && input !== null && "method" in input
        ? input.method
        : "GET")
    ).toUpperCase();
    const urlStr =
      typeof input === "string"
        ? input
        : input instanceof URL
          ? input.href
          : input.url;

    assertNoBodyOnGetOrHead(method, urlStr, init?.body);

    try {
      return new NativeRequest(input, init);
    } catch (error) {
      if (
        error instanceof TypeError &&
        typeof input === "string" &&
        !input.startsWith("//") &&
        !/^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(input) &&
        isRelativeUrlOnlyFailure(NativeRequest, input, init)
      ) {
        const shim: RelativeRequestShim = {
          __kodemaRelativeRequest: true,
          url: input,
          method,
          headers: new Headers(init?.headers),
          body: (init?.body ?? null) as BodyInit | null,
          credentials: init?.credentials,
          signal: init?.signal,
          init: init ?? {},
        };
        return shim as unknown as Request;
      }
      throw error;
    }
  }

  Object.defineProperty(KodemaRequest, Symbol.hasInstance, {
    value(instance: unknown): boolean {
      return (
        instance instanceof NativeRequest || isRelativeRequestShim(instance)
      );
    },
  });

  return KodemaRequest as unknown as typeof Request;
}

export interface RequestJsonOptions {
  body?: unknown;
  headers?: HeadersInit;
  query?: URLSearchParams | Record<string, QueryValue>;
  signal?: AbortSignal;
  operation?: string;
  /** Unwrap `{ operation, body, replayed? }` envelopes when present. Defaults to `true`. */
  unwrapEnvelope?: boolean;
  /** Auto-attach `idempotency_key` on mutating Kodema envelopes. Defaults to `true`. */
  autoIdempotencyKey?: boolean;
}

/**
 * Typed REST client for the Kodema control plane.
 *
 * Built on `openapi-fetch` with:
 * - Single-origin relative URLs by default (`baseUrl: ""`)
 * - Same-origin cookie credentials by default (`credentials: "include"`)
 * - Optional Bearer token auth strictly via `Authorization` headers
 * - Single-flight OIDC refresh and one retry on HTTP 401
 * - Automatic `idempotency_key` injection on mutating operation envelopes
 * - Automatic unwrapping of `{ operation, body, replayed? }` responses
 * - Typed `KodemaApiError` exceptions on non-2xx responses
 */
export class KodemaClient {
  readonly baseUrl: string;
  readonly credentials: RequestCredentials;
  readonly raw: Client<paths>;

  private readonly fetchImpl: typeof globalThis.fetch;
  private readonly getAccessToken?: AccessTokenProvider;
  private readonly defaultHeaders: Headers;
  private readonly onUnauthorized?: UnauthorizedHandler;

  private authGen = 0;
  private lastRefreshedToken?: string;
  private refreshInFlight: Promise<UnauthorizedRefreshOutcome> | null = null;

  constructor(options: KodemaClientOptions = {}) {
    this.baseUrl = trimTrailingSlash(options.baseUrl ?? "");
    this.credentials = options.credentials ?? "include";
    this.fetchImpl =
      options.fetch ?? ((...args) => globalThis.fetch(...args));
    this.getAccessToken = options.getAccessToken;
    this.defaultHeaders = new Headers(options.headers);
    this.onUnauthorized = options.onUnauthorized;

    this.raw = createClient<paths>({
      baseUrl: this.baseUrl,
      credentials: this.credentials,
      Request: createRelativeAwareRequestClass(),
      fetch: (request: Request) => this.handleOpenApiFetchRequest(request),
    });
  }

  /** Underlying fetch implementation used by this client (shared with SSE & thread helpers). */
  get fetch(): typeof globalThis.fetch {
    return this.fetchImpl;
  }

  /** Monotonic generation incremented after each successful `onUnauthorized` refresh. */
  get authGeneration(): number {
    return this.authGen;
  }

  /** Returns true when an `onUnauthorized` refresh hook is configured. */
  hasUnauthorizedHandler(): boolean {
    return typeof this.onUnauthorized === "function";
  }

  /**
   * Builds a full request URL from `baseUrl`, a relative path, and optional query parameters.
   * Auth tokens are never placed in query strings.
   */
  buildUrl(
    path: string,
    query?: URLSearchParams | Record<string, QueryValue>,
  ): string {
    if (
      typeof path !== "string" ||
      path.startsWith("//") ||
      path.startsWith("/\\") ||
      path.startsWith("\\") ||
      /[\s\r\n]/.test(path)
    ) {
      throw new TypeError(
        `KodemaClient.buildUrl: invalid relative path ${JSON.stringify(path)}`,
      );
    }
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    const hashIdx = normalizedPath.indexOf("#");
    const pathAndQuery =
      hashIdx >= 0 ? normalizedPath.slice(0, hashIdx) : normalizedPath;
    const fragment = hashIdx >= 0 ? normalizedPath.slice(hashIdx) : "";
    const base = `${this.baseUrl}${pathAndQuery}`;
    if (!query) {
      return `${base}${fragment}`;
    }

    const params =
      query instanceof URLSearchParams
        ? new URLSearchParams(query)
        : new URLSearchParams();

    if (!(query instanceof URLSearchParams)) {
      for (const [key, raw] of Object.entries(query)) {
        if (raw === null || raw === undefined) {
          continue;
        }
        if (Array.isArray(raw)) {
          for (const item of raw) {
            if (item !== null && item !== undefined) {
              params.append(key, String(item));
            }
          }
        } else {
          params.set(key, String(raw));
        }
      }
    }

    const qs = params.toString();
    if (!qs) {
      return `${base}${fragment}`;
    }
    const withQuery = base.includes("?") ? `${base}&${qs}` : `${base}?${qs}`;
    return `${withQuery}${fragment}`;
  }

  /**
   * Resolves request headers by combining default client headers, per-request headers,
   * and an `Authorization: Bearer <token>` header when available.
   */
  async resolveHeaders(
    extra?: HeadersInit | HeadersOptions,
    tokenOverride?: string | null,
  ): Promise<Headers> {
    const headers = new Headers(this.defaultHeaders);
    const extraHeaders = normalizeHeadersOptions(extra);
    extraHeaders.forEach((value, key) => {
      headers.set(key, value);
    });

    if (tokenOverride !== undefined) {
      if (tokenOverride && tokenOverride.trim().length > 0) {
        headers.set("Authorization", `Bearer ${tokenOverride.trim()}`);
      } else {
        headers.delete("Authorization");
      }
      return headers;
    }

    if (!headers.has("Authorization") && this.getAccessToken) {
      const token = await this.getAccessToken();
      if (typeof token === "string" && token.trim().length > 0) {
        headers.set("Authorization", `Bearer ${token.trim()}`);
      }
    }

    return headers;
  }

  /**
   * Runs `onUnauthorized` with single-flight coalescing so concurrent 401s trigger only one
   * token refresh. If another request already completed a refresh after `failedGeneration`,
   * reuses that completed refresh without invoking `onUnauthorized` again.
   */
  async refreshUnauthorized(
    failedGeneration: number = this.authGen,
  ): Promise<UnauthorizedRefreshOutcome> {
    if (!this.onUnauthorized) {
      return { ok: false };
    }

    if (failedGeneration < this.authGen) {
      return {
        ok: true,
        token: this.lastRefreshedToken,
      };
    }

    if (this.refreshInFlight) {
      return this.refreshInFlight;
    }

    const handler = this.onUnauthorized;
    let promise: Promise<UnauthorizedRefreshOutcome> | null = null;
    promise = (async (): Promise<UnauthorizedRefreshOutcome> => {
      try {
        // Defer past `this.refreshInFlight = promise` assignment so a synchronous
        // throw from a non-async handler cannot run `finally` before assignment
        // and leave `refreshInFlight` permanently poisoned.
        await Promise.resolve();
        const result = await handler();
        if (result === false) {
          return { ok: false };
        }
        const refreshedToken =
          typeof result === "string" && result.trim().length > 0
            ? result.trim()
            : undefined;
        this.authGen += 1;
        this.lastRefreshedToken = refreshedToken;
        return {
          ok: true,
          token: refreshedToken,
        };
      } catch {
        return { ok: false };
      } finally {
        if (this.refreshInFlight === promise) {
          this.refreshInFlight = null;
        }
      }
    })();

    this.refreshInFlight = promise;
    return promise;
  }

  /**
   * Executes a `fetch` call with client auth headers, `credentials`, and single-flight
   * 401 refresh + single retry.
   */
  async fetchWithAuth(
    url: string,
    init: RequestInit = {},
  ): Promise<Response> {
    const method = (init.method ?? "GET").toUpperCase();
    const credentials = init.credentials ?? this.credentials;
    const baseHeaders = new Headers(init.headers);
    const hasExplicitAuth = baseHeaders.has("Authorization");

    const authGen = this.authGen;
    const initialHeaders = await this.resolveHeaders(baseHeaders);
    const response = await this.fetchImpl(url, {
      ...init,
      method,
      headers: initialHeaders,
      credentials,
    });

    if (
      response.status !== 401 ||
      !this.onUnauthorized ||
      hasExplicitAuth ||
      init.signal?.aborted
    ) {
      return response;
    }

    const refresh = await this.refreshUnauthorized(authGen);
    if (!refresh.ok) {
      return response;
    }

    // Drain/cancel the 401 body before retrying so sockets can be reused cleanly.
    await response.body?.cancel().catch(() => {});

    const retryHeaders = await this.resolveHeaders(
      baseHeaders,
      refresh.token,
    );
    return this.fetchImpl(url, {
      ...init,
      method,
      headers: retryHeaders,
      credentials,
    });
  }

  /**
   * Executes a typed OpenAPI request and returns the full response envelope
   * (`{ operation, body, replayed? }` for operations, or direct payload for non-enveloped endpoints).
   * Throws `KodemaApiError` on any non-2xx HTTP response.
   */
  async invokeEnvelope<
    Method extends HttpMethod,
    Path extends PathsWithMethod<paths, Method>,
  >(
    method: Method,
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, Method>>
  ): Promise<KodemaSuccessResponse<Path, Method>> {
    const init = args[0] as Record<string, unknown> | undefined;
    const preparedInit = prepareOpenApiInit(method, init);

    const result = await (
      this.raw.request as (
        m: HttpMethod,
        p: string,
        i?: Record<string, unknown>,
      ) => Promise<{ data?: unknown; error?: unknown; response: Response }>
    )(method, path as string, preparedInit);

    if (result.error !== undefined || !result.response.ok) {
      throw await KodemaApiError.fromResponse(
        result.response,
        result.error,
      );
    }

    return result.data as KodemaSuccessResponse<Path, Method>;
  }

  /**
   * Executes a typed OpenAPI request and automatically unwraps `{ operation, body, replayed? }`
   * envelopes to return `body`. Throws `KodemaApiError` on any non-2xx HTTP response.
   */
  async invoke<
    Method extends HttpMethod,
    Path extends PathsWithMethod<paths, Method>,
  >(
    method: Method,
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, Method>>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, Method>>> {
    const envelope: unknown = await this.invokeEnvelope(method, path, ...args);
    if (isKodemaEnvelopeResponse(envelope)) {
      return envelope.body as UnwrapKodemaBody<
        KodemaSuccessResponse<Path, Method>
      >;
    }
    return envelope as UnwrapKodemaBody<KodemaSuccessResponse<Path, Method>>;
  }

  /** Typed GET returning unwrapped response `body`. */
  get<Path extends PathsWithMethod<paths, "get">>(
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, "get">>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, "get">>> {
    return this.invoke("get", path, ...args);
  }

  /** Typed POST returning unwrapped response `body` (auto-attaches `idempotency_key`). */
  post<Path extends PathsWithMethod<paths, "post">>(
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, "post">>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, "post">>> {
    return this.invoke("post", path, ...args);
  }

  /** Typed PUT returning unwrapped response `body` (auto-attaches `idempotency_key`). */
  put<Path extends PathsWithMethod<paths, "put">>(
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, "put">>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, "put">>> {
    return this.invoke("put", path, ...args);
  }

  /** Typed PATCH returning unwrapped response `body` (auto-attaches `idempotency_key`). */
  patch<Path extends PathsWithMethod<paths, "patch">>(
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, "patch">>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, "patch">>> {
    return this.invoke("patch", path, ...args);
  }

  /** Typed DELETE returning unwrapped response `body` (auto-attaches `idempotency_key`). */
  delete<Path extends PathsWithMethod<paths, "delete">>(
    path: Path,
    ...args: InitArgs<KodemaRequestInit<Path, "delete">>
  ): Promise<UnwrapKodemaBody<KodemaSuccessResponse<Path, "delete">>> {
    return this.invoke("delete", path, ...args);
  }

  /**
   * Executes a JSON request against a path that may not yet exist in `api/openapi.yaml`
   * (such as forward-compatible `#140` thread endpoints), reusing the same auth headers,
   * single-flight 401 refresh, auto `idempotency_key`, envelope unwrapping, and error parsing.
   */
  async requestJson<T>(
    method: string,
    path: string,
    options: RequestJsonOptions = {},
  ): Promise<T> {
    const upperMethod = method.toUpperCase();
    const url = this.buildUrl(path, options.query);
    assertNoBodyOnGetOrHead(upperMethod, url, options.body);
    const headers = new Headers(options.headers);
    let bodyString: string | undefined;

    if (options.body !== undefined) {
      const prepared =
        options.autoIdempotencyKey === false
          ? options.body
          : attachIdempotencyKey(upperMethod, options.body);
      bodyString = JSON.stringify(prepared);
      if (!headers.has("Content-Type")) {
        headers.set("Content-Type", "application/json");
      }
    }

    const response = await this.fetchWithAuth(url, {
      method: upperMethod,
      headers,
      body: bodyString,
      signal: options.signal,
    });

    if (!response.ok) {
      throw await KodemaApiError.fromResponse(
        response,
        undefined,
        options.operation,
      );
    }

    if (
      response.status === 204 ||
      response.headers.get("Content-Length") === "0"
    ) {
      return undefined as T;
    }

    const text = await response.text();
    if (!text) {
      return undefined as T;
    }

    const parsed = JSON.parse(text) as unknown;
    if (
      options.unwrapEnvelope !== false &&
      isKodemaEnvelopeResponse(parsed)
    ) {
      return parsed.body as T;
    }
    return parsed as T;
  }

  private async handleOpenApiFetchRequest(request: Request): Promise<Response> {
    if (isRelativeRequestShim(request)) {
      assertNoBodyOnGetOrHead(request.method, request.url, request.body);
      let body: BodyInit | null = request.body;
      if (
        typeof body === "string" &&
        (request.headers.get("Content-Type") ?? "")
          .toLowerCase()
          .includes("application/json")
      ) {
        body = maybeAttachIdempotencyKeyToJsonString(request.method, body);
      }

      return this.fetchWithAuth(request.url, {
        ...request.init,
        method: request.method,
        headers: request.headers,
        body,
        credentials: request.credentials ?? this.credentials,
        signal: request.signal ?? undefined,
      });
    }

    const method = request.method.toUpperCase();
    assertNoBodyOnGetOrHead(method, request.url, request.body);
    const headers = new Headers(request.headers);
    let body: BodyInit | undefined;

    if (request.body !== null) {
      const contentType = (headers.get("Content-Type") ?? "").toLowerCase();
      if (contentType.includes("application/json")) {
        const text = await request.text();
        body = maybeAttachIdempotencyKeyToJsonString(method, text);
      } else {
        body = await request.arrayBuffer();
      }
    }

    return this.fetchWithAuth(request.url, {
      method,
      headers,
      body,
      credentials: request.credentials ?? this.credentials,
      signal: request.signal,
      redirect: request.redirect,
    });
  }
}

function prepareOpenApiInit(
  method: string,
  init?: Record<string, unknown>,
): Record<string, unknown> | undefined {
  if (!init) {
    return undefined;
  }
  if (!("body" in init) || init.body === undefined) {
    return init;
  }
  const bodyWithKey = attachIdempotencyKey(method, init.body);
  if (bodyWithKey === init.body) {
    return init;
  }
  return {
    ...init,
    body: bodyWithKey,
  };
}
