import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { KodemaApiError, KodemaClient } from "../src/index.js";

function jsonResponse(body: unknown, status = 200, headers?: HeadersInit): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "Content-Type": "application/json",
      ...headers,
    },
  });
}

describe("KodemaClient", () => {
  it("defaults to single-origin relative URLs, credentials=include, and unwraps envelopes", async () => {
    const seen: Array<{ url: string; init?: RequestInit }> = [];

    const client = new KodemaClient({
      getAccessToken: async () => "tok_secret_123",
      headers: { "X-Custom-App": "kodema-web" },
      fetch: async (input, init) => {
        seen.push({ url: String(input), init });
        return jsonResponse({
          operation: "principal.whoami",
          body: {
            principal_id: "usr_alice",
            kind: "human",
            enabled: true,
            roles: ["project.member"],
          },
          replayed: false,
        });
      },
    });

    const whoami = await client.get("/api/v1/whoami");

    assert.equal(whoami.principal_id, "usr_alice");
    assert.equal(seen.length, 1);
    const req = seen[0]!;
    assert.equal(req.url, "/api/v1/whoami");
    assert.ok(!req.url.includes("tok_secret_123"), "token must never appear in URL");
    assert.equal(req.init?.credentials, "include");

    const headers = new Headers(req.init?.headers);
    assert.equal(headers.get("Authorization"), "Bearer tok_secret_123");
    assert.equal(headers.get("X-Custom-App"), "kodema-web");
  });

  it("trims only trailing slashes from the base URL", () => {
    const prefix = "https://example.com/api//v1";
    const client = new KodemaClient({ baseUrl: `${prefix}///` });
    assert.equal(client.baseUrl, prefix);
    assert.equal(new KodemaClient({ baseUrl: "///" }).baseUrl, "");
  });

  it("exposes full envelope via invokeEnvelope and handles non-enveloped endpoints", async () => {
    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443/",
      fetch: async (input) => {
        const url = String(input);
        if (url.endsWith("/.well-known/kodema-configuration")) {
          return jsonResponse({
            api_url: "https://127.0.0.1:8443",
            audience: "kodema",
            authorization_endpoint: "https://idp.example/auth",
            client_id: "kodema-ui",
            device_authorization_endpoint: "https://idp.example/device",
            issuer: "https://idp.example",
            revocation_endpoint: "https://idp.example/revoke",
            scopes: ["openid", "profile"],
            token_endpoint: "https://idp.example/token",
          });
        }
        return jsonResponse({
          operation: "thread.create",
          body: {
            thread_id: "tsk_1",
            lifecycle_version: 1,
          },
          replayed: true,
        });
      },
    });

    const discovery = await client.get("/.well-known/kodema-configuration");
    assert.equal(discovery.client_id, "kodema-ui");

    const envelope = await client.invokeEnvelope(
      "post",
      "/api/v1/projects/{project}/threads",
      {
        params: { path: { project: "prj_1" } },
        body: { input: { title: "Demo task" } },
      },
    );
    assert.equal(envelope.operation, "thread.create");
    assert.equal(envelope.replayed, true);
    assert.equal(envelope.body.thread_id, "tsk_1");
  });

  it("auto-attaches idempotency_key on mutating envelopes without mutating caller input", async () => {
    const bodies: Array<Record<string, unknown>> = [];

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: async (_input, init) => {
        const parsed = JSON.parse(String(init?.body)) as Record<string, unknown>;
        bodies.push(parsed);
        return jsonResponse({
          operation: "thread.create",
          body: { thread_id: "tsk_new", lifecycle_version: 1 },
        });
      },
    });

    const callerBody: { input: { title: string }; idempotency_key?: string } = {
      input: { title: "Ship SDK" },
    };

    const result = await client.post("/api/v1/projects/{project}/threads", {
      params: { path: { project: "prj_1" } },
      body: callerBody,
    });

    assert.equal(result.thread_id, "tsk_new");
    assert.equal(callerBody.idempotency_key, undefined, "caller object must not be mutated");
    assert.equal(bodies.length, 1);
    const sentKey = bodies[0]!.idempotency_key;
    assert.equal(typeof sentKey, "string");
    assert.match(sentKey as string, /^[0-9a-f-]{36}$/i);

    // Caller-supplied idempotency_key is preserved verbatim.
    const explicitBody = {
      idempotency_key: "client-key-42",
      input: { title: "Idempotent task" },
    };
    await client.post("/api/v1/projects/{project}/threads", {
      params: { path: { project: "prj_1" } },
      body: explicitBody,
    });
    assert.equal(bodies[1]!.idempotency_key, "client-key-42");
  });

  it("also exposes underlying openapi-fetch client via .raw with auth & auto idempotency", async () => {
    let sentAuth: string | null = null;
    let sentKey: unknown;

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => "tok_raw",
      fetch: async (_input, init) => {
        sentAuth = new Headers(init?.headers).get("Authorization");
        sentKey = (JSON.parse(String(init?.body)) as Record<string, unknown>)
          .idempotency_key;
        return jsonResponse({
          operation: "thread.create",
          body: { thread_id: "tsk_raw", lifecycle_version: 1 },
        });
      },
    });

    const { data, error } = await client.raw.POST(
      "/api/v1/projects/{project}/threads",
      {
        params: { path: { project: "prj_1" } },
        // Simulate caller omitting idempotency_key at runtime
        body: { input: { title: "Via raw" } } as unknown as {
          idempotency_key: string;
          input: { title: string };
        },
      },
    );

    assert.equal(error, undefined);
    assert.equal(data?.body.thread_id, "tsk_raw");
    assert.equal(sentAuth, "Bearer tok_raw");
    assert.equal(typeof sentKey, "string");
    assert.ok((sentKey as string).length > 0);
  });

  it("throws typed KodemaApiError for JSON api.Error and non-JSON error bodies", async () => {
    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: async (input) => {
        if (String(input).includes("projects")) {
          return jsonResponse(
            {
              code: "version_conflict",
              message: "expected version 2 but current is 3",
              request_id: "req_abc",
            },
            409,
          );
        }
        return new Response("gateway overloaded", {
          status: 503,
          statusText: "Service Unavailable",
          headers: { "Content-Type": "text/plain" },
        });
      },
    });

    await assert.rejects(
      () => client.get("/api/v1/projects"),
      (err: unknown) => {
        assert.ok(err instanceof KodemaApiError);
        assert.equal(err.status, 409);
        assert.equal(err.code, "version_conflict");
        assert.equal(err.message, "expected version 2 but current is 3");
        assert.equal(err.requestId, "req_abc");
        assert.deepEqual(err.rawBody, {
          code: "version_conflict",
          message: "expected version 2 but current is 3",
          request_id: "req_abc",
        });
        return true;
      },
    );

    await assert.rejects(
      () => client.get("/api/v1/whoami"),
      (err: unknown) => {
        assert.ok(err instanceof KodemaApiError);
        assert.equal(err.status, 503);
        assert.equal(err.code, "dependency_unavailable");
        assert.equal(err.message, "gateway overloaded");
        assert.equal(err.rawBody, "gateway overloaded");
        return true;
      },
    );
  });

  it("coalesces concurrent 401s onto a single onUnauthorized refresh and retries once with same idempotency_key", async () => {
    let currentToken = "expired_tok";
    let refreshCalls = 0;
    const seenPostKeys: string[] = [];

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => currentToken,
      onUnauthorized: async () => {
        refreshCalls += 1;
        await new Promise((resolve) => setTimeout(resolve, 15));
        currentToken = "fresh_tok";
        return currentToken;
      },
      fetch: async (input, init) => {
        const auth = new Headers(init?.headers).get("Authorization");
        const url = String(input);
        if (init?.method === "POST" && init.body) {
          const parsed = JSON.parse(String(init.body)) as {
            idempotency_key: string;
          };
          seenPostKeys.push(parsed.idempotency_key);
        }

        if (auth !== "Bearer fresh_tok") {
          return jsonResponse(
            { code: "unauthenticated", message: "token expired" },
            401,
          );
        }

        if (url.includes("/threads")) {
          return jsonResponse({
            operation: "thread.create",
            body: { thread_id: "tsk_retried", lifecycle_version: 1 },
          });
        }

        return jsonResponse({
          operation: "principal.whoami",
          body: {
            principal_id: "usr_alice",
            kind: "human",
            enabled: true,
            roles: [],
          },
        });
      },
    });

    const results = await Promise.all([
      client.get("/api/v1/whoami"),
      client.get("/api/v1/whoami"),
      client.get("/api/v1/whoami"),
      client.get("/api/v1/whoami"),
      client.post("/api/v1/projects/{project}/threads", {
        params: { path: { project: "prj_1" } },
        body: { input: { title: "Retry safely" } },
      }),
    ]);

    assert.equal(refreshCalls, 1, "concurrent 401s must trigger exactly ONE refresh");
    assert.equal(results[0].principal_id, "usr_alice");
    assert.equal(results[4].thread_id, "tsk_retried");
    assert.equal(seenPostKeys.length, 2);
    assert.equal(
      seenPostKeys[0],
      seenPostKeys[1],
      "401 retry must reuse the exact same idempotency_key",
    );
  });

  it("throws 401 KodemaApiError when onUnauthorized returns false, throws, or retry still returns 401", async () => {
    const clientFalse = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      onUnauthorized: () => false,
      fetch: async () =>
        jsonResponse({ code: "unauthenticated", message: "expired" }, 401),
    });

    await assert.rejects(
      () => clientFalse.get("/api/v1/whoami"),
      (err: unknown) =>
        err instanceof KodemaApiError &&
        err.status === 401 &&
        err.code === "unauthenticated",
    );

    const clientThrows = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      onUnauthorized: async () => {
        throw new Error("refresh endpoint down");
      },
      fetch: async () =>
        jsonResponse({ code: "unauthenticated", message: "expired" }, 401),
    });

    await assert.rejects(
      () => clientThrows.get("/api/v1/whoami"),
      (err: unknown) => err instanceof KodemaApiError && err.status === 401,
    );

    let attempts = 0;
    const clientStill401 = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      onUnauthorized: () => "still_bad_token",
      fetch: async () => {
        attempts += 1;
        return jsonResponse({ code: "unauthenticated", message: "revoked" }, 401);
      },
    });

    await assert.rejects(
      () => clientStill401.get("/api/v1/whoami"),
      (err: unknown) =>
        err instanceof KodemaApiError &&
        err.status === 401 &&
        err.message === "revoked",
    );
    assert.equal(attempts, 2, "must retry at most once");
  });

  it("rejects GET requests carrying a request body loudly instead of silently dropping it", async () => {
    let fetchCalls = 0;
    const mockFetch: typeof globalThis.fetch = async () => {
      fetchCalls += 1;
      return jsonResponse({ operation: "thread.list", body: { tasks: [] } });
    };

    const relativeClient = new KodemaClient({ fetch: mockFetch });
    await assert.rejects(
      () =>
        relativeClient.get("/api/v1/projects/{project}/threads", {
          params: { path: { project: "prj_1" } },
          body: { input: { page: { limit: 10 } } },
        }),
      (err: unknown) =>
        err instanceof TypeError &&
        err.message.includes("HTTP GET requests cannot carry a request body"),
    );

    const absoluteClient = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: mockFetch,
    });
    await assert.rejects(
      () =>
        absoluteClient.get("/api/v1/projects/{project}/threads", {
          params: { path: { project: "prj_1" } },
          body: { input: { page: { limit: 10 } } },
        }),
      (err: unknown) =>
        err instanceof TypeError &&
        err.message.includes("HTTP GET requests cannot carry a request body"),
    );

    await assert.rejects(
      () =>
        absoluteClient.requestJson("GET", "/api/v1/projects", {
          body: { input: {} },
        }),
      (err: unknown) =>
        err instanceof TypeError &&
        err.message.includes("HTTP GET requests cannot carry a request body"),
    );

    assert.equal(fetchCalls, 0, "fetch must not be invoked with a GET body");
  });

  it("does not poison refreshInFlight when a non-async onUnauthorized throws synchronously", async () => {
    let refreshCalls = 0;
    let currentToken = "expired";

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => currentToken,
      onUnauthorized: () => {
        refreshCalls += 1;
        if (refreshCalls === 1) {
          throw new Error("sync failure on first refresh");
        }
        currentToken = "recovered";
        return currentToken;
      },
      fetch: async (_input, init) => {
        const auth = new Headers(init?.headers).get("Authorization");
        if (auth !== "Bearer recovered") {
          return jsonResponse(
            { code: "unauthenticated", message: "expired" },
            401,
          );
        }
        return jsonResponse({
          operation: "principal.whoami",
          body: {
            principal_id: "usr_recovered",
            kind: "human",
            enabled: true,
            roles: [],
          },
        });
      },
    });

    await assert.rejects(
      () => client.get("/api/v1/whoami"),
      (err: unknown) => err instanceof KodemaApiError && err.status === 401,
    );
    assert.equal(refreshCalls, 1);

    // Subsequent 401 must invoke onUnauthorized again instead of returning a stuck { ok: false } promise.
    const whoami = await client.get("/api/v1/whoami");
    assert.equal(refreshCalls, 2);
    assert.equal(whoami.principal_id, "usr_recovered");
  });

  it("rejects protocol-relative and whitespace paths in buildUrl and preserves #fragment before ?query", () => {
    const client = new KodemaClient({ baseUrl: "" });
    assert.throws(() => client.buildUrl("//evil.example/leak"), TypeError);
    assert.throws(() => client.buildUrl("/api/v1/threads\r\nX-Evil: 1"), TypeError);
    assert.throws(() => client.buildUrl("/api/v1/threads with space"), TypeError);
    assert.throws(() => client.buildUrl("\\evil.example/leak"), TypeError);

    assert.equal(
      client.buildUrl("/api/v1/threads#top", { limit: 10 }),
      "/api/v1/threads?limit=10#top",
    );
    assert.equal(
      client.buildUrl("/api/v1/threads?state=open#top", { limit: 10 }),
      "/api/v1/threads?state=open&limit=10#top",
    );
    assert.equal(client.buildUrl("/api/v1/threads#top"), "/api/v1/threads#top");
  });

  it("supports openapi-fetch onRequest middleware on relative URLs via Symbol.hasInstance", async () => {
    let middlewareSawRequest = false;
    let seenHeader: string | null = null;

    const client = new KodemaClient({
      baseUrl: "",
      fetch: async (_input, init) => {
        seenHeader = new Headers(init?.headers).get("X-Middleware-Tag");
        return jsonResponse({
          operation: "principal.whoami",
          body: {
            principal_id: "usr_mw",
            kind: "human",
            enabled: true,
            roles: [],
          },
        });
      },
    });

    client.raw.use({
      onRequest({ request }) {
        middlewareSawRequest = true;
        request.headers.set("X-Middleware-Tag", "ok");
        return request;
      },
    });

    const whoami = await client.get("/api/v1/whoami");
    assert.equal(middlewareSawRequest, true);
    assert.equal(seenHeader, "ok");
    assert.equal(whoami.principal_id, "usr_mw");
  });
});
