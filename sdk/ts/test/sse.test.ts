import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  KodemaApiError,
  KodemaClient,
  SSEParser,
  streamProjectEvents,
  streamSSE,
  type SSEEvent,
  type StreamEvent,
} from "../src/index.js";

function streamFromChunks(chunks: Uint8Array[]): ReadableStream<Uint8Array> {
  let index = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (index < chunks.length) {
        controller.enqueue(chunks[index]!);
        index += 1;
      } else {
        controller.close();
      }
    },
  });
}

function sseResponse(
  chunks: Uint8Array[],
  headers: Record<string, string> = {},
): Response {
  return new Response(streamFromChunks(chunks), {
    status: 200,
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      ...headers,
    },
  });
}

describe("SSEParser & streamSSE", () => {
  it("parses multi-byte UTF-8 split mid-codepoint, multi-line data, CRLF splits, comments, id, and retry", () => {
    const encoder = new TextEncoder();
    const raw =
      "\uFEFF" +
      ": keepalive 1\r\n" +
      "id: cur_1\r\n" +
      "event: custom.event\r\n" +
      "retry: 1500\r\n" +
      "data: hello 🚀 世界\r\n" +
      "data: line two 日本語\r\n" +
      "\r\n" +
      "id: bad\u0000id\n" +
      "data: keeps previous id\n\n" +
      ": keepalive 2\n" +
      "id: cur_seed_only\n\n";

    const bytes = encoder.encode(raw);
    const comments: string[] = [];
    const seenIds: string[] = [];
    const retries: number[] = [];

    const parser = new SSEParser({
      onComment: (c) => comments.push(c),
      onLastEventId: (id) => seenIds.push(id),
      onRetry: (ms) => retries.push(ms),
    });

    // Feed 1 byte at a time to stress-test multi-byte UTF-8 and CRLF chunk splitting.
    const events: SSEEvent[] = [];
    for (let i = 0; i < bytes.length; i += 1) {
      events.push(...parser.push(bytes.subarray(i, i + 1)));
    }
    events.push(...parser.finish());

    assert.equal(events.length, 2);
    assert.deepEqual(events[0], {
      event: "custom.event",
      data: "hello 🚀 世界\nline two 日本語",
      id: "cur_1",
      retry: 1500,
    });
    assert.deepEqual(events[1], {
      event: "message",
      data: "keeps previous id",
      id: "cur_1",
    });
    assert.deepEqual(comments, [" keepalive 1", " keepalive 2"]);
    assert.deepEqual(seenIds, ["cur_1", "cur_seed_only"]);
    assert.equal(parser.currentLastEventId, "cur_seed_only");
    assert.deepEqual(retries, [1500]);
  });

  it("reconnects with X-Kodema-Event-Cursor and Last-Event-ID, applies backoff, and resets backoff after open", async () => {
    const encoder = new TextEncoder();
    const seenHeaders: Headers[] = [];
    const sleeps: number[] = [];
    let call = 0;

    const mockFetch: typeof globalThis.fetch = async (_input, init) => {
      seenHeaders.push(new Headers(init?.headers));
      call += 1;

      if (call === 1) {
        // First connection sends X-Kodema-Event-Cursor header only, then closes cleanly.
        return sseResponse([encoder.encode(": keepalive\n\n")], {
          "X-Kodema-Event-Cursor": "cur_header_10",
        });
      }
      if (call === 2) {
        // Transient 503 triggers exponential backoff.
        return new Response(
          JSON.stringify({ code: "dependency_unavailable", message: "retry" }),
          { status: 503, headers: { "Content-Type": "application/json" } },
        );
      }
      if (call === 3) {
        // Emits one event with id: cur_11, then closes (which resets backoff!).
        return sseResponse([
          encoder.encode("id: cur_11\nevent: update\ndata: one\n\n"),
        ]);
      }
      // Fourth connection sends terminal settled event.
      return sseResponse([
        encoder.encode("id: cur_12\nevent: settled\ndata: done\n\n"),
      ]);
    };

    const received: SSEEvent[] = [];
    for await (const evt of streamSSE("/api/v1/stream", {
      fetch: mockFetch,
      getAccessToken: () => "tok_sse",
      initialRetryMs: 100,
      maxRetryMs: 1000,
      random: () => 1, // multiplier = 0.5 + 0.5*1 = 1.0 (deterministic exact powers)
      sleep: async (ms) => {
        sleeps.push(ms);
      },
    })) {
      received.push(evt);
    }

    assert.equal(call, 4);
    assert.deepEqual(
      received.map((e) => ({ event: e.event, data: e.data, id: e.id })),
      [
        { event: "update", data: "one", id: "cur_11" },
        { event: "settled", data: "done", id: "cur_12" },
      ],
    );

    // Request 1: no Last-Event-ID yet, has Authorization header.
    assert.equal(seenHeaders[0]!.get("Last-Event-ID"), null);
    assert.equal(seenHeaders[0]!.get("Authorization"), "Bearer tok_sse");
    // Request 2 & 3: carry X-Kodema-Event-Cursor from request 1.
    assert.equal(seenHeaders[1]!.get("Last-Event-ID"), "cur_header_10");
    assert.equal(seenHeaders[2]!.get("Last-Event-ID"), "cur_header_10");
    // Request 4: carries id: cur_11 from request 3.
    assert.equal(seenHeaders[3]!.get("Last-Event-ID"), "cur_11");

    // Sleeps: after call 1 EOF -> 100ms (attempt 0); after call 2 503 -> 200ms (attempt 1);
    // call 3 opened successfully so backoff reset -> after call 3 EOF -> 100ms (attempt 0).
    assert.deepEqual(sleeps, [100, 200, 100]);
  });

  it("refreshes once on 401 via KodemaClient and throws KodemaApiError if refresh fails or repeats", async () => {
    const encoder = new TextEncoder();
    let token = "stale";
    let refreshes = 0;

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => token,
      onUnauthorized: async () => {
        refreshes += 1;
        token = "fresh";
        return token;
      },
      fetch: async (_input, init) => {
        const auth = new Headers(init?.headers).get("Authorization");
        if (auth !== "Bearer fresh") {
          return new Response(
            JSON.stringify({ code: "unauthenticated", message: "expired" }),
            { status: 401, headers: { "Content-Type": "application/json" } },
          );
        }
        return sseResponse([
          encoder.encode("event: settled\ndata: ok\n\n"),
        ]);
      },
    });

    const events: SSEEvent[] = [];
    for await (const evt of streamSSE(client.buildUrl("/api/v1/stream"), {
      client,
      sleep: async () => {},
    })) {
      events.push(evt);
    }

    assert.equal(refreshes, 1);
    assert.equal(events.length, 1);
    assert.equal(events[0]!.event, "settled");

    // When 401 persists after 1 retry, stop and throw KodemaApiError.
    let persistentCalls = 0;
    await assert.rejects(async () => {
      for await (const _evt of streamSSE("/api/v1/stream", {
        onUnauthorized: () => "still_bad",
        fetch: async () => {
          persistentCalls += 1;
          return new Response(
            JSON.stringify({ code: "unauthenticated", message: "still denied" }),
            { status: 401, headers: { "Content-Type": "application/json" } },
          );
        },
        sleep: async () => {},
      })) {
        // no-op
      }
    }, (err: unknown) => err instanceof KodemaApiError && err.status === 401);
    assert.equal(persistentCalls, 2);
  });

  it("stops immediately without reconnecting on 403 and 404", async () => {
    for (const status of [403, 404]) {
      let calls = 0;
      await assert.rejects(async () => {
        for await (const _evt of streamSSE("/api/v1/stream", {
          fetch: async () => {
            calls += 1;
            return new Response(
              JSON.stringify({
                code: status === 403 ? "forbidden" : "not_found",
                message: "nope",
              }),
              { status, headers: { "Content-Type": "application/json" } },
            );
          },
          sleep: async () => {},
        })) {
          // no-op
        }
      }, (err: unknown) => err instanceof KodemaApiError && err.status === status);
      assert.equal(calls, 1, `status ${status} must not trigger reconnect`);
    }
  });

  it("aborts cleanly via AbortSignal mid-stream without throwing or reconnecting", async () => {
    const encoder = new TextEncoder();
    const ac = new AbortController();
    let calls = 0;
    let canceled = false;

    const mockFetch: typeof globalThis.fetch = async () => {
      calls += 1;
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(encoder.encode("id: 1\ndata: first\n\n"));
          // Never close stream on its own — wait for AbortSignal.
        },
        cancel() {
          canceled = true;
        },
      });
      return new Response(body, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    };

    const events: SSEEvent[] = [];
    for await (const evt of streamSSE("/api/v1/stream", {
      fetch: mockFetch,
      signal: ac.signal,
      sleep: async () => {},
    })) {
      events.push(evt);
      ac.abort();
    }

    assert.equal(calls, 1);
    assert.equal(events.length, 1);
    assert.equal(events[0]!.data, "first");
    assert.equal(canceled, true);
  });

  it("streamProjectEvents builds canonical URL/query without tokens, ignores id-only seed frames, and yields StreamEvent", async () => {
    const encoder = new TextEncoder();
    const capturedUrls: string[] = [];
    const capturedHeaders: Headers[] = [];

    const sampleEvent: StreamEvent = {
      id: "evt_1",
      cursor: "cur_1",
      sequence: 1,
      type: "task.created",
      at: "2026-12-09T12:00:00Z",
      scope: { tenant_id: "ten_1", project_id: "prj_alpha" },
      source: { kind: "human", principal_id: "usr_alice" },
      subject_id: "tsk_1",
      data: { title: "Ship UI SDK" },
    };

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => "super_secret_bearer",
      fetch: async (input, init) => {
        capturedUrls.push(String(input));
        capturedHeaders.push(new Headers(init?.headers));
        return sseResponse(
          [
            encoder.encode("id: cur_0\n\n"),
            encoder.encode(
              `id: cur_1\nevent: task.created\ndata: ${JSON.stringify(sampleEvent)}\n\n`,
            ),
          ],
          { "X-Kodema-Event-Cursor": "cur_0" },
        );
      },
    });

    const received: StreamEvent[] = [];
    for await (const evt of streamProjectEvents(client, "prj/alpha", {
      since: "cur_0",
      types: ["task.created", "execution.started"],
      reconnect: false,
    })) {
      received.push(evt);
    }

    assert.equal(capturedUrls.length, 1);
    const url = new URL(capturedUrls[0]!);
    assert.equal(
      url.pathname,
      "/api/v1/projects/prj%2Falpha/events/stream",
    );
    assert.equal(url.searchParams.get("since"), "cur_0");
    assert.deepEqual(url.searchParams.getAll("type"), [
      "task.created",
      "execution.started",
    ]);
    assert.ok(
      !capturedUrls[0]!.includes("super_secret_bearer"),
      "Bearer token must never be placed in query string",
    );
    assert.equal(
      capturedHeaders[0]!.get("Authorization"),
      "Bearer super_secret_bearer",
    );

    assert.equal(received.length, 1);
    assert.deepEqual(received[0], sampleEvent);
  });

  it("cancels the underlying ReadableStream when consumer breaks early or throws without aborting signal", async () => {
    let cancelCount = 0;
    const makeInfiniteStream = () =>
      new ReadableStream<Uint8Array>({
        start(controller) {
          controller.enqueue(
            new TextEncoder().encode("id: 1\ndata: first\n\nid: 2\ndata: second\n\n"),
          );
        },
        cancel() {
          cancelCount += 1;
        },
      });

    // Case 1: consumer breaks out of for-await after the first event.
    const seenOnBreak: string[] = [];
    for await (const evt of streamSSE("https://127.0.0.1:8443/stream", {
      reconnect: false,
      fetch: async () =>
        new Response(makeInfiniteStream(), {
          status: 200,
          headers: { "Content-Type": "text/event-stream" },
        }),
    })) {
      seenOnBreak.push(evt.data);
      break;
    }
    assert.deepEqual(seenOnBreak, ["first"]);
    assert.equal(
      cancelCount,
      1,
      "reader.cancel() must run on early consumer break to avoid leaking HTTP/2 streams",
    );

    // Case 2: consumer throws while processing an event (e.g. JSON.parse error).
    await assert.rejects(async () => {
      for await (const _evt of streamSSE("https://127.0.0.1:8443/stream", {
        reconnect: false,
        fetch: async () =>
          new Response(makeInfiniteStream(), {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          }),
      })) {
        throw new Error("consumer parse failure");
      }
    }, /consumer parse failure/);
    assert.equal(
      cancelCount,
      2,
      "reader.cancel() must run when the consumer throws mid-stream",
    );
  });
});
