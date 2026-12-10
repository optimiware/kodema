# `@kodema/sdk` — Typed TypeScript UI SDK & Browser SSE Bridge

A lightweight, ESM-first TypeScript SDK generated from `api/openapi.yaml` for building browser and Node UIs against the Kodema control plane.

## Features

- **Typed REST client (`KodemaClient`)**: Built on `openapi-fetch` with full OpenAPI 3.1 type safety, automatic `{ operation, body, replayed? }` envelope unwrapping, automatic `idempotency_key` generation on mutating calls, typed `KodemaApiError` exceptions, and single-flight OIDC `401` token refresh.
- **Browser-grade SSE bridge (`streamSSE`, `streamProjectEvents`)**: Built on `fetch()` + `ReadableStream` (not `window.EventSource`) so streams authenticate via `Authorization: Bearer` headers and/or `credentials: "include"` (`HttpOnly` cookies) without ever leaking tokens in query strings. Handles multi-byte UTF-8 chunk boundaries, `X-Kodema-Event-Cursor` + `Last-Event-ID` resumption, exponential backoff with jitter, and single-flight `401` recovery.
- **Forward-compatible `#140` Thread Room primitives**: Typed helpers (`postThreadFrame`, `postLivePulse`, `streamTaskThread`) plus pure UI state primitives (`createOptimisticFrameId`, `reconcileFrames`, `DeltaBatcher`, `PresenceTracker`).

## Setup & Scripts

```bash
cd sdk/ts
npm install
npm run generate   # Regenerate src/generated/openapi.d.ts from ../../api/openapi.yaml
npm run typecheck  # Strict TypeScript check across src/ and test/
npm run build      # Emit ESM + .d.ts declarations into dist/
npm test           # Run unit tests via node --test
```

## Quickstart

### 1. Typed REST calls

```ts
import { KodemaClient, KodemaApiError } from "@kodema/sdk";

// Defaults to baseUrl: "" (single-origin relative URLs) and credentials: "include".
const client = new KodemaClient({
  getAccessToken: () => authStore.accessToken,
  onUnauthorized: async () => {
    // Concurrent 401s coalesce onto a single refresh call.
    const refreshed = await authStore.refreshSession();
    return refreshed ? authStore.accessToken : false;
  },
});

// Envelopes ({ operation, body, replayed? }) are unwrapped automatically:
const whoami = await client.get("/api/v1/whoami");

// Mutating calls auto-attach a fresh UUID idempotency_key when omitted:
const created = await client.post("/api/v1/projects/{project}/tasks", {
  params: { path: { project: "prj_123" } },
  body: { input: { title: "Ship UI SDK" } },
});

// Need { operation, body, replayed } or direct openapi-fetch access?
const envelope = await client.invokeEnvelope("get", "/api/v1/whoami");
const rawResult = await client.raw.GET("/.well-known/kodema-configuration");

try {
  await client.get("/api/v1/projects");
} catch (err) {
  if (err instanceof KodemaApiError) {
    console.error(err.status, err.code, err.message, err.requestId);
  }
}
```

### 2. Project Event Stream (SSE)

```ts
import { streamProjectEvents } from "@kodema/sdk";

const controller = new AbortController();

for await (const evt of streamProjectEvents(client, "prj_123", {
  types: ["task.created", "execution.started", "execution.succeeded"],
  signal: controller.signal,
})) {
  console.log(evt.sequence, evt.type, evt.subject_id, evt.data);
}
```

### 3. `#140` Thread Room Streaming & Client State

```ts
import {
  createOptimisticFrame,
  DeltaBatcher,
  postLivePulse,
  postThreadFrame,
  PresenceTracker,
  reconcileFrames,
  streamTaskThread,
  type ReconciledThreadFrame,
} from "@kodema/sdk";

let frames: ReconciledThreadFrame[] = [];

const deltas = new DeltaBatcher({
  flushIntervalMs: 33, // ~30fps UI updates, isolated per agent/author
  onFlush: (batches) => renderStreamingBubbles(batches),
});

const presence = new PresenceTracker({
  ttlMs: 45_000,
  // Opt-in periodic expiry timer (call presence.dispose() on unmount),
  // or omit pruneIntervalMs and call presence.prune() on your own interval.
  pruneIntervalMs: 5_000,
  onChange: (active) => renderActiveUsers(active),
});

// Optimistic send: flat #140 frame whose client-generated frm_... ID doubles as Nats-Msg-Id dedup.
const optimistic = createOptimisticFrame({
  kind: "chat",
  author: "user:alice",
  body: "Can you re-run the integration tests?",
});
frames = reconcileFrames(frames, optimistic);
const ack = await postThreadFrame(client, "prj_123", "tsk_42", {
  id: optimistic.id,
  kind: optimistic.kind,
  body: optimistic.body,
});
console.log("Committed frame seq:", ack.seq);

// Ephemeral typing / presence pulse (POST .../thread?ephemeral=true; author & ts derived server-side):
await postLivePulse(client, "prj_123", "tsk_42", {
  kind: "presence",
  meta: { status: "typing" },
});

// Stream durable frames, caught_up marker, live deltas/presence, and terminal settled event:
for await (const evt of streamTaskThread(client, "prj_123", "tsk_42", {
  afterSeq: 0,
  live: true,
})) {
  if (evt.type === "frame") {
    frames = reconcileFrames(frames, evt.frame);
    if (evt.frame.kind === "agent") {
      deltas.reset(evt.frame.author);
    }
  } else if (evt.type === "live") {
    if (evt.live.kind === "delta") deltas.push(evt.live);
    if (evt.live.kind === "presence") presence.update(evt.live);
  } else if (evt.type === "settled") {
    break;
  }
}
```

## Single-Origin Local Dev Proxy (`kodema up`)

In production and local development, serve your UI on the same origin as `/api` and `/.well-known` so `KodemaClient` can use its default `baseUrl: ""` and `credentials: "include"`.

### Vite (`vite.config.ts`)

```ts
import { defineConfig } from "vite";

export default defineConfig({
  server: {
    proxy: {
      "/api": {
        target: "https://127.0.0.1:8443",
        changeOrigin: true,
        // Local `kodema up` uses a self-signed dev CA; either trust the local CA
        // via NODE_EXTRA_CA_CERTS or set `secure: false` for local development only.
        secure: false,
      },
      "/.well-known": {
        target: "https://127.0.0.1:8443",
        changeOrigin: true,
        secure: false,
      },
    },
  },
});
```

### Next.js (`next.config.ts`)

```ts
import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  async rewrites() {
    const target = process.env.KODEMA_API_ORIGIN ?? "https://127.0.0.1:8443";
    return [
      { source: "/api/:path*", destination: `${target}/api/:path*` },
      {
        source: "/.well-known/:path*",
        destination: `${target}/.well-known/:path*`,
      },
    ];
  },
};

export default nextConfig;
```

> **Local TLS tip:** When proxying to `kodema up` on `https://127.0.0.1:8443` from Node-based dev servers (Vite or Next.js), prefer exporting `NODE_EXTRA_CA_CERTS` pointing at Kodema's local dev CA certificate so TLS verification stays enabled. Only disable verification (`secure: false` in Vite) on loopback during local development.

## Security Model

- **Single-origin + `HttpOnly` cookies / `Authorization: Bearer` headers**: Serving the UI and `/api` from one origin eliminates the need for wildcard CORS (`Access-Control-Allow-Origin: *`) and lets browsers authenticate safely with `credentials: "include"` or short-lived OIDC access tokens in `Authorization` headers.
- **No tokens in URLs**: Browser `window.EventSource` cannot set custom headers, which tempts apps into passing `?token=...` in query strings (leaking credentials into proxy logs, browser history, and `Referer` headers). `@kodema/sdk` uses `fetch()` + `ReadableStream` for SSE so credentials stay strictly in headers or `HttpOnly` cookies.
- **No direct NATS access from browsers**: Browsers talk exclusively to the authenticated Kodema HTTP/SSE API. The control plane bridges durable Postgres events and internal NATS wakeups into scoped, authorized `text/event-stream` feeds.

## Note on Browser `GET` Request Bodies

Standard WHATWG `fetch()` (all browsers and Node's built-in `fetch`) prohibits request bodies on `GET` and `HEAD` requests. Parameterless `GET` endpoints (such as `/api/v1/whoami`, `/api/v1/projects`, `/.well-known/kodema-configuration`, and SSE streams) work directly in browsers, while `KodemaClient` throws an explicit `TypeError` if a caller passes a `body` on `GET`/`HEAD` (e.g., filtered/paginated registry `GET` envelopes or `execution.logs.read`) rather than silently dropping the payload. Until query-parameter or `POST` read bindings are added for those endpoints, invoke filtered `GET` envelopes from a server-side proxy/BFF.
