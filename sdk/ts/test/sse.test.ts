import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  computeBackoffDelay,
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

  it("resumes at the last complete block, including id-only keepalives", async () => {
    const encoder = new TextEncoder();
    const cursors: (string | null)[] = [];
    const responses = [
      "id: 1\ndata: one\n\nid: 2\n: keepalive\n\n",
      "id: 3\ndata: truncated\n",
      "id: 3\nevent: settled\ndata: done\n\n",
    ];
    const received: string[] = [];
    for await (const evt of streamSSE("/stream", {
      fetch: async (_, init) => {
        cursors.push(new Headers(init?.headers).get("Last-Event-ID"));
        return sseResponse([encoder.encode(responses.shift())]);
      },
      maxRetries: 2,
      sleep: async () => {},
    })) {
      received.push(evt.data);
    }
    assert.deepEqual(cursors, [null, "2", "2"]);
    assert.deepEqual(received, ["one", "done"]);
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
          controller.enqueue(
            encoder.encode("id: 1\ndata: first\n\nid: 2\ndata: second\n\n"),
          );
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
      type: "thread.created",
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
              `id: cur_1\nevent: thread.created\ndata: ${JSON.stringify(sampleEvent)}\n\n`,
            ),
          ],
          { "X-Kodema-Event-Cursor": "cur_0" },
        );
      },
    });

    const received: StreamEvent[] = [];
    for await (const evt of streamProjectEvents(client, "prj_alpha", {
      since: "cur_0",
      types: ["thread.created", "execution.started"],
      reconnect: false,
    })) {
      received.push(evt);
    }

    assert.equal(capturedUrls.length, 1);
    const url = new URL(capturedUrls[0]!);
    assert.equal(
      url.pathname,
      "/api/v1/projects/prj_alpha/events/stream",
    );
    assert.equal(url.searchParams.get("since"), "cur_0");
    assert.deepEqual(url.searchParams.getAll("type"), [
      "thread.created",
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

  it("respects maxRetries and exponential backoff on non-SSE Content-Type, empty body, and immediate EOF", async () => {
    // 1. Non-SSE Content-Type (e.g. 200 text/html login redirect page)
    let htmlCalls = 0;
    let htmlBodiesCanceled = 0;
    const htmlSleeps: number[] = [];
    await assert.rejects(
      async () => {
        for await (const _evt of streamSSE("/api/v1/stream", {
          initialRetryMs: 50,
          maxRetryMs: 1000,
          maxRetries: 2,
          random: () => 1,
          sleep: async (ms) => {
            htmlSleeps.push(ms);
          },
          fetch: async () => {
            htmlCalls += 1;
            const body = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(new TextEncoder().encode("<html>login</html>"));
              },
              cancel() {
                htmlBodiesCanceled += 1;
              },
            });
            return new Response(body, {
              status: 200,
              headers: { "Content-Type": "text/html" },
            });
          },
        })) {
          // no-op
        }
      },
      /Expected text\/event-stream/,
    );
    assert.equal(htmlCalls, 3);
    assert.equal(htmlBodiesCanceled, 3);
    assert.deepEqual(htmlSleeps, [50, 100]);

    // 2. Missing response.body
    let emptyCalls = 0;
    const emptySleeps: number[] = [];
    await assert.rejects(
      async () => {
        for await (const _evt of streamSSE("/api/v1/stream", {
          initialRetryMs: 50,
          maxRetryMs: 1000,
          maxRetries: 2,
          random: () => 1,
          sleep: async (ms) => {
            emptySleeps.push(ms);
          },
          fetch: async () => {
            emptyCalls += 1;
            return new Response(null, {
              status: 200,
              headers: { "Content-Type": "text/event-stream" },
            });
          },
        })) {
          // no-op
        }
      },
      /empty/,
    );
    assert.equal(emptyCalls, 3);
    assert.deepEqual(emptySleeps, [50, 100]);

    // 3. Immediate EOF with no events or comments must not reset attempt counter
    let eofCalls = 0;
    const eofSleeps: number[] = [];
    for await (const _evt of streamSSE("/api/v1/stream", {
      initialRetryMs: 50,
      maxRetryMs: 1000,
      maxRetries: 2,
      random: () => 1,
      sleep: async (ms) => {
        eofSleeps.push(ms);
      },
      fetch: async () => {
        eofCalls += 1;
        return sseResponse([]);
      },
    })) {
      // no-op
    }
    assert.equal(eofCalls, 3);
    assert.deepEqual(eofSleeps, [50, 100]);
  });

  it("returns cleanly without throwing when aborted during a 401 refresh and skips refresh on explicit Authorization", async () => {
    const ac = new AbortController();
    let refreshInvoked = false;

    const events: SSEEvent[] = [];
    for await (const evt of streamSSE("/api/v1/stream", {
      signal: ac.signal,
      onUnauthorized: async () => {
        refreshInvoked = true;
        ac.abort();
        return false;
      },
      fetch: async () =>
        new Response(
          JSON.stringify({ code: "unauthenticated", message: "expired" }),
          { status: 401, headers: { "Content-Type": "application/json" } },
        ),
    })) {
      events.push(evt);
    }

    assert.equal(refreshInvoked, true);
    assert.equal(events.length, 0);

    // Explicit Authorization header must skip onUnauthorized (matching KodemaClient.fetchWithAuth)
    let explicitRefreshCalled = false;
    await assert.rejects(
      async () => {
        for await (const _evt of streamSSE("/api/v1/stream", {
          headers: { Authorization: "Bearer pinned_tok" },
          onUnauthorized: () => {
            explicitRefreshCalled = true;
            return "other_tok";
          },
          fetch: async () =>
            new Response(
              JSON.stringify({ code: "unauthenticated", message: "bad" }),
              { status: 401, headers: { "Content-Type": "application/json" } },
            ),
        })) {
          // no-op
        }
      },
      (err: unknown) => err instanceof KodemaApiError && err.status === 401,
    );
    assert.equal(explicitRefreshCalled, false);
  });

  it("computeBackoffDelay clamps server retry values, avoids 32-bit overflow, and never returns NaN", () => {
    assert.equal(computeBackoffDelay(10000, 0, 30_000, 2, () => 1), 0);
    assert.equal(
      computeBackoffDelay(0, 999_999_999_999, 30_000, 2, () => 1),
      30_000,
    );
    assert.equal(
      computeBackoffDelay(100, 500, 9_999_999_999, 2, () => 1),
      2_147_483_647,
    );
    assert.equal(
      Number.isNaN(computeBackoffDelay(10_000, 0, 1000, 2, () => 0.5)),
      false,
    );
  });

  it("enforces maxLineBytes and maxEventBytes limits in SSEParser and streamSSE", async () => {
    const lineParser = new SSEParser({ maxLineBytes: 16 });
    assert.throws(
      () => lineParser.push("data: 12345678901234567890"),
      RangeError,
    );

    const eventParser = new SSEParser({ maxEventBytes: 16 });
    eventParser.push("data: 1234567890\n");
    assert.throws(() => eventParser.push("data: 1234567890\n"), RangeError);

    let streamCalls = 0;
    await assert.rejects(
      async () => {
        for await (const _evt of streamSSE("/api/v1/stream", {
          maxLineBytes: 16,
          fetch: async () => {
            streamCalls += 1;
            return sseResponse([
              new TextEncoder().encode("data: 01234567890123456789\n\n"),
            ]);
          },
        })) {
          // no-op
        }
      },
      RangeError,
    );
    assert.equal(streamCalls, 1, "oversized SSE buffer must fail without infinite reconnect");
  });

  it("rejects invalid projectId in streamProjectEvents", async () => {
    const client = new KodemaClient({ baseUrl: "https://127.0.0.1:8443" });
    for (const badId of ["", ".", "..", "../secret", "prj/alpha", "prj a"]) {
      await assert.rejects(async () => {
        for await (const _evt of streamProjectEvents(client, badId)) {
          // no-op
        }
      }, TypeError);
    }
  });
});
