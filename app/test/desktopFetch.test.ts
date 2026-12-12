import assert from "node:assert/strict";
import test from "node:test";
import { KodemaClient, streamSSE } from "@kodema/sdk";
import type {
  KodemaDesktopBridge,
  KodemaMainRequest,
  KodemaStreamHandlers,
} from "../electron/types.js";
import { createDesktopFetch } from "../src/lib/kodema.js";

function createMockDesktopBridge(overrides: Partial<KodemaDesktopBridge> = {}): KodemaDesktopBridge {
  return {
    isElectron: true,
    getBootstrap: async () => {
      throw new Error("not implemented");
    },
    setConfig: async () => {
      throw new Error("not implemented");
    },
    pickCAFile: async () => null,
    setAccessToken: async () => {
      throw new Error("not implemented");
    },
    refreshAccessToken: async () => false,
    discoverOidc: async () => null,
    probeConnection: async () => ({ ok: false, status: 0 }),
    loginOidcPkce: async () => ({ ok: false, hasRefreshToken: false }),
    startDeviceAuth: async () => {
      throw new Error("not implemented");
    },
    pollDeviceAuth: async () => ({ ok: false, hasRefreshToken: false }),
    cancelDeviceAuth: async () => {},
    signOut: async () => {
      throw new Error("not implemented");
    },
    request: async () => ({
      status: 200,
      statusText: "OK",
      headers: { "content-type": "application/json" },
      body: "{}",
    }),
    openStream: async () => ({
      status: 200,
      statusText: "OK",
      headers: { "content-type": "text/event-stream" },
    }),
    abortStream: async () => {},
    openExternal: async () => {},
    ...overrides,
  };
}

test("createDesktopFetch routes REST calls through main IPC and retries 401 without exposing tokens", async () => {
  const seenRequests: KodemaMainRequest[] = [];
  let refreshed = false;

  const bridge = createMockDesktopBridge({
    refreshAccessToken: async () => {
      refreshed = true;
      return true;
    },
    request: async (req) => {
      seenRequests.push(req);
      if (!refreshed) {
        return {
          status: 401,
          statusText: "Unauthorized",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ code: "unauthenticated", message: "expired" }),
        };
      }
      return {
        status: 200,
        statusText: "OK",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          operation: "principal.whoami",
          body: {
            principal_id: "usr_alice",
            tenant_id: "ten_1",
            kind: "human",
            enabled: true,
            roles: ["project.member"],
          },
        }),
      };
    },
  });

  const client = new KodemaClient({
    baseUrl: "https://127.0.0.1:8443",
    fetch: createDesktopFetch(bridge),
    onUnauthorized: () => bridge.refreshAccessToken(),
  });

  const whoami = await client.get("/api/v1/whoami");
  assert.equal(whoami.principal_id, "usr_alice");
  assert.equal(seenRequests.length, 2);
  // Renderer never sent a raw Authorization header; Electron main injects it.
  assert.equal(seenRequests[0]?.headers?.Authorization, undefined);
  assert.equal(seenRequests[0]?.headers?.authorization, undefined);
});

test("createDesktopFetch routes SSE streams through openStream and propagates AbortSignal to abortStream", async () => {
  const encoder = new TextEncoder();
  const abortedIds: string[] = [];
  let capturedStreamId = "";
  let capturedHandlers: KodemaStreamHandlers | null = null;

  const bridge = createMockDesktopBridge({
    openStream: async (streamId, req, handlers) => {
      capturedStreamId = streamId;
      capturedHandlers = handlers;
      assert.equal(req.method, "GET");
      // Emit a chunk synchronously before resolving openStream to verify early buffering
      handlers.onChunk(encoder.encode("id: 1\nevent: frame\ndata: hello\n\n"));
      return {
        status: 200,
        statusText: "OK",
        headers: { "content-type": "text/event-stream; charset=utf-8" },
      };
    },
    abortStream: async (streamId) => {
      abortedIds.push(streamId);
    },
  });

  const ac = new AbortController();
  const desktopFetch = createDesktopFetch(bridge);
  const events: string[] = [];

  for await (const evt of streamSSE("https://127.0.0.1:8443/api/v1/stream", {
    fetch: desktopFetch,
    signal: ac.signal,
    reconnect: false,
  })) {
    events.push(`${evt.event}:${evt.data}`);
    ac.abort();
  }

  assert.deepEqual(events, ["frame:hello"]);
  assert.ok(capturedStreamId.length > 0);
  assert.ok(capturedHandlers !== null);
  assert.deepEqual(abortedIds, [capturedStreamId]);
});

test("aborting while desktop SSE headers are pending rejects fetch and releases the stream once", async () => {
  const ac = new AbortController();
  let aborts = 0;
  const fetch = createDesktopFetch(createMockDesktopBridge({
    openStream: async () => {
      ac.abort();
      return { status: 200, statusText: "OK", headers: {} };
    },
    abortStream: async () => { aborts += 1; },
  }));
  await assert.rejects(fetch("/stream", {
    signal: ac.signal,
    headers: { Accept: "text/event-stream" },
  }), { name: "AbortError" });
  assert.equal(aborts, 1);
});
