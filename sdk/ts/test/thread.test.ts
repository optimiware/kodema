import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  createOptimisticFrame,
  createOptimisticFrameId,
  DeltaBatcher,
  KodemaClient,
  listThreadTurns,
  postLivePulse,
  postThreadFrame,
  PresenceTracker,
  reconcileFrames,
  streamThread,
  type DeltaBatch,
  type LiveFrame,
  type PresenceEntry,
  type ThreadFrame,
  type ThreadStreamEvent,
  type TurnView,
} from "../src/index.js";

function streamFromText(text: string): ReadableStream<Uint8Array> {
  const bytes = new TextEncoder().encode(text);
  return new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(bytes);
      controller.close();
    },
  });
}

describe("#140 Thread Room network helpers", () => {
  it("postThreadFrame posts a flat #140 frame to /thread with client frame id and returns ack", async () => {
    const captured: Array<{ url: string; init?: RequestInit }> = [];
    const frameId = createOptimisticFrameId();
    assert.match(frameId, /^frm_[0-9a-f-]{36}$/i);

    const serverAck = {
      id: frameId,
      seq: 7,
      ts: "2026-12-09T12:00:01Z",
      delivery_status: "delivered",
      turns: [
        { service_id: "coder", turn_id: "turn-7", status: "queued" },
        { service_id: "reviewer", status: "queue_full" },
      ],
    };

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => "tok_thread",
      fetch: async (input, init) => {
        captured.push({ url: String(input), init });
        return new Response(JSON.stringify(serverAck), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      },
    });

    const input = {
      id: frameId,
      kind: "chat" as const,
      body: "Please run tests",
      mentions: ["agent:coder"],
    };

    const res = await postThreadFrame(client, "prj_1", "tsk_42", input);
    assert.deepEqual(res, serverAck);
    assert.equal(captured.length, 1);
    assert.equal(
      captured[0]!.url,
      "https://127.0.0.1:8443/api/v1/projects/prj_1/threads/tsk_42/frames",
    );
    assert.equal(captured[0]!.init?.method, "POST");
    assert.equal(captured[0]!.init?.credentials, "include");
    assert.equal(
      new Headers(captured[0]!.init?.headers).get("Authorization"),
      "Bearer tok_thread",
    );
    const body = JSON.parse(String(captured[0]!.init?.body)) as Record<
      string,
      unknown
    >;
    assert.deepEqual(body, input);
    assert.equal("idempotency_key" in body, false);
    assert.equal("input" in body, false);

    // When id is omitted, postThreadFrame generates a frm_... id without mutating caller input.
    const noIdInput: { kind: "chat"; body: string; id?: string } = {
      kind: "chat",
      body: "Auto-id frame",
    };
    await postThreadFrame(client, "prj_1", "tsk_42", noIdInput);
    assert.equal(noIdInput.id, undefined, "caller input must not be mutated");
    const body2 = JSON.parse(String(captured[1]!.init?.body)) as Record<
      string,
      unknown
    >;
    assert.match(String(body2.id), /^frm_[0-9a-f-]{36}$/i);
  });

  it("postLivePulse posts strict ephemeral presence/delta frames to ?ephemeral=true without author or ts", async () => {
    let seenUrl = "";
    let seenBody: Record<string, unknown> | undefined;

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: async (input, init) => {
        seenUrl = String(input);
        seenBody = JSON.parse(String(init?.body)) as Record<string, unknown>;
        return new Response(JSON.stringify({ ts: "2026-12-09T12:00:02Z" }), {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
      },
    });

    const pulse = {
      kind: "presence" as const,
      meta: { status: "typing" },
    };

    const result = await postLivePulse(client, "prj_1", "tsk_42", pulse);
    assert.deepEqual(result, { ts: "2026-12-09T12:00:02Z" });
    assert.equal(
      seenUrl,
      "https://127.0.0.1:8443/api/v1/projects/prj_1/threads/tsk_42/frames?ephemeral=true",
    );
    assert.deepEqual(seenBody, {
      kind: "presence",
      meta: { status: "typing" },
    });
    assert.equal("ts" in (seenBody ?? {}), false, "server derives ts; must not send unknown field");
    assert.equal("author" in (seenBody ?? {}), false, "server derives author; must not send unknown field");
  });

  it("listThreadTurns sends no query string and applies activeOnly and limit client-side", async () => {
    const requestedUrls: string[] = [];
    const requestedMethods: Array<string | undefined> = [];

    const makeTurn = (turnId: string, state: string, admissionSeq: number): TurnView => ({
      turn_id: turnId,
      thread_id: "tsk_42",
      frame_id: `frm_${admissionSeq}`,
      service_id: "coder",
      invoked_by: "user:alice",
      mode: "direct",
      session_policy: "ephemeral",
      state,
      attempt: 1,
      admission_seq: admissionSeq,
      input_confirmed: true,
      created_at: "2026-12-12T00:00:00Z",
      updated_at: "2026-12-12T00:00:01Z",
      deadline: "2026-12-12T00:05:00Z",
      version: 1,
    });

    const serverTurns: TurnView[] = [
      makeTurn("turn_1", "completed", 1),
      makeTurn("turn_2", "running", 2),
      makeTurn("turn_3", "cancelled", 3),
      makeTurn("turn_4", "queued", 4),
      makeTurn("turn_5", "failed", 5),
      makeTurn("turn_6", "  RUNNING ", 6),
      makeTurn("turn_7", "Queued", 7),
      makeTurn("turn_8", "timed_out", 8),
    ];

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      getAccessToken: () => "tok_turns",
      fetch: async (input, init) => {
        const url = String(input);
        requestedUrls.push(url);
        requestedMethods.push(init?.method);
        assert.equal(
          url.includes("?"),
          false,
          `registry GET /turns route must not carry a query string, got ${url}`,
        );
        return new Response(
          JSON.stringify({
            operation: "turn.list",
            body: { turns: serverTurns },
          }),
          {
            status: 200,
            headers: { "Content-Type": "application/json" },
          },
        );
      },
    });

    // 1. activeOnly + limit: must request bare path with NO ? query string,
    //    filter strictly to queued/running (case-insensitive trimmed), and preserve server order.
    const activeAll = await listThreadTurns(client, "tsk_42", {
      activeOnly: true,
      limit: 50,
    });
    assert.equal(
      requestedUrls[0],
      "https://127.0.0.1:8443/api/v1/threads/tsk_42/turns",
    );
    assert.equal(requestedMethods[0], "GET");
    assert.deepEqual(
      activeAll.map((t) => t.turn_id),
      ["turn_2", "turn_4", "turn_6", "turn_7"],
    );

    // 2. activeOnly + tight limit slices filtered turns cleanly in server order.
    const activeLimited = await listThreadTurns(client, "tsk_42", {
      activeOnly: true,
      limit: 2,
    });
    assert.deepEqual(
      activeLimited.map((t) => t.turn_id),
      ["turn_2", "turn_4"],
    );

    // 3. limit without activeOnly slices full server list cleanly (including limit: 0).
    const firstThree = await listThreadTurns(client, "tsk_42", { limit: 3 });
    assert.deepEqual(
      firstThree.map((t) => t.turn_id),
      ["turn_1", "turn_2", "turn_3"],
    );
    const emptySlice = await listThreadTurns(client, "tsk_42", { limit: 0 });
    assert.deepEqual(emptySlice, []);

    // 4. Default options return full list preserving server order.
    const allTurns = await listThreadTurns(client, "tsk_42");
    assert.deepEqual(
      allTurns.map((t) => t.turn_id),
      serverTurns.map((t) => t.turn_id),
    );
    assert.equal(requestedUrls.length, 5);
    for (const url of requestedUrls) {
      assert.equal(url, "https://127.0.0.1:8443/api/v1/threads/tsk_42/turns");
    }
  });

  it("streamThread yields frame, caught_up, live, live_overflow, settled, updates after_seq on reconnect, and stops on settled", async () => {
    const requestedUrls: string[] = [];
    let attempt = 0;

    const frame1: ThreadFrame = {
      id: "frm_1",
      seq: 11,
      ts: "2026-12-09T12:00:00Z",
      kind: "prompt",
      author: "user:alice",
      body: "Fix the flaky test",
    };
    const live1: LiveFrame = {
      kind: "delta",
      author: "agent:coder",
      ts: "2026-12-09T12:00:02Z",
      body: "Checking logs...",
    };
    const liveActivity: LiveFrame = {
      kind: "activity",
      author: "execution/exec-1",
      ts: "2026-12-09T12:00:03Z",
      body: "go test ./...",
      meta: { phase: "tool_use", tool: "bash", status: "running" },
    };
    const frame2: ThreadFrame = {
      id: "frm_2",
      seq: 12,
      ts: "2026-12-09T12:00:05Z",
      kind: "agent",
      author: "agent:coder",
      body: "Fixed and verified.",
    };

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: async (input) => {
        requestedUrls.push(String(input));
        attempt += 1;
        if (attempt === 1) {
          return new Response(
            streamFromText(
              `id: 11\nevent: frame\ndata: ${JSON.stringify(frame1)}\n\n` +
                `event: caught_up\ndata: {"last_seq":11}\n\n` +
                `event: live\ndata: ${JSON.stringify(live1)}\n\n` +
                `event: live\ndata: ${JSON.stringify(liveActivity)}\n\n` +
                `event: live_overflow\ndata: {"dropped":3}\n\n`,
            ),
            {
              status: 200,
              headers: { "Content-Type": "text/event-stream" },
            },
          );
        }
        return new Response(
          streamFromText(
            `id: 12\nevent: frame\ndata: ${JSON.stringify(frame2)}\n\n` +
              `event: settled\ndata: {"state":"completed","archive_ref":"thread-archive:kv://sha256:${"a".repeat(64)}","last_seq":12}\n\n`,
          ),
          {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          },
        );
      },
    });

    const events: ThreadStreamEvent[] = [];
    for await (const evt of streamThread(client, "prj_1", "tsk_42", {
      afterSeq: 10,
      live: true,
      sleep: async () => {},
    })) {
      events.push(evt);
    }

    assert.equal(attempt, 2, "must stop cleanly on settled without a 3rd connect");
    assert.equal(
      requestedUrls[0],
      "https://127.0.0.1:8443/api/v1/projects/prj_1/threads/tsk_42/stream?after_seq=10&live=true",
    );
    assert.equal(
      requestedUrls[1],
      "https://127.0.0.1:8443/api/v1/projects/prj_1/threads/tsk_42/stream?after_seq=11&live=true",
    );

    const expectedSettled = {
      state: "completed",
      archive_ref: `thread-archive:kv://sha256:${"a".repeat(64)}`,
      last_seq: 12,
    };

    assert.equal(events.length, 7);
    assert.deepEqual(events[0], { type: "frame", frame: frame1, id: "11" });
    assert.deepEqual(events[1], {
      type: "caught_up",
      lastSeq: 11,
      id: "11",
      raw: { last_seq: 11 },
    });
    assert.deepEqual(events[2], { type: "live", live: live1, id: "11" });
    assert.deepEqual(events[3], { type: "live", live: liveActivity, id: "11" });
    assert.deepEqual(events[4], {
      type: "live_overflow",
      dropped: 3,
      id: "11",
      raw: { dropped: 3 },
    });
    assert.deepEqual(events[5], { type: "frame", frame: frame2, id: "12" });
    assert.equal(events[6]!.type, "settled");
    assert.deepEqual(events[6], {
      type: "settled",
      id: "12",
      settled: expectedSettled,
      raw: expectedSettled,
    });
  });

  it("streamThread synchronizes Last-Event-ID with caught_up.last_seq on reconnect and rejects invalid IDs / fractional afterSeq", async () => {
    const requestedUrls: string[] = [];
    const seenLastEventIds: Array<string | null> = [];
    let attempt = 0;

    const frame1: ThreadFrame = {
      id: "frm_11",
      seq: 11,
      ts: "2026-12-09T12:00:00Z",
      kind: "chat",
      author: "user:alice",
      body: "hello",
    };

    const client = new KodemaClient({
      baseUrl: "https://127.0.0.1:8443",
      fetch: async (input, init) => {
        requestedUrls.push(String(input));
        seenLastEventIds.push(new Headers(init?.headers).get("Last-Event-ID"));
        attempt += 1;
        if (attempt === 1) {
          // Frame has id: 11, then caught_up advances last_seq to 50 without an id: line.
          return new Response(
            streamFromText(
              `id: 11\nevent: frame\ndata: ${JSON.stringify(frame1)}\n\n` +
                `event: caught_up\ndata: {"last_seq":50}\n\n`,
            ),
            {
              status: 200,
              headers: { "Content-Type": "text/event-stream" },
            },
          );
        }
        return new Response(
          streamFromText(`event: settled\ndata: {"state":"completed","last_seq":50}\n\n`),
          {
            status: 200,
            headers: { "Content-Type": "text/event-stream" },
          },
        );
      },
    });

    for await (const _evt of streamThread(client, "prj_1", "tsk_42", {
      afterSeq: 10,
      sleep: async () => {},
    })) {
      // consume
    }

    assert.equal(attempt, 2);
    assert.equal(
      requestedUrls[1],
      "https://127.0.0.1:8443/api/v1/projects/prj_1/threads/tsk_42/stream?after_seq=50&live=true",
    );
    assert.equal(seenLastEventIds[0], null);
    assert.equal(
      seenLastEventIds[1],
      "50",
      "reconnect Last-Event-ID must advance to highestSeq (50), not stale 11",
    );

    // Reject fractional/negative/non-safe-integer afterSeq
    for (const badSeq of [1.5, -1, Number.NaN, Number.POSITIVE_INFINITY]) {
      await assert.rejects(async () => {
        for await (const _evt of streamThread(client, "prj_1", "tsk_42", {
          afterSeq: badSeq,
        })) {
          // no-op
        }
      }, RangeError);
    }

    // Reject path-traversal projectId / threadId
    for (const badId of ["", ".", "..", "../etc", "a/b"]) {
      await assert.rejects(
        () => postThreadFrame(client, badId, "tsk_42", { kind: "chat", body: "x" }),
        TypeError,
      );
      await assert.rejects(
        () => postThreadFrame(client, "prj_1", badId, { kind: "chat", body: "x" }),
        TypeError,
      );
      await assert.rejects(async () => {
        for await (const _evt of streamThread(client, badId, "tsk_42")) {
          // no-op
        }
      }, TypeError);
    }
  });
});

describe("reconcileFrames", () => {
  it("handles optimistic sends, server echo deduplication, out-of-order delivery, and preserves pending order", () => {
    const f1: ThreadFrame = {
      id: "frm_srv_1",
      seq: 1,
      ts: "2026-12-09T12:00:01Z",
      kind: "prompt",
      author: "user:alice",
      body: "Start",
    };
    const f3: ThreadFrame = {
      id: "frm_srv_3",
      seq: 3,
      ts: "2026-12-09T12:00:03Z",
      kind: "agent",
      author: "agent:coder",
      body: "Working",
    };
    const f2: ThreadFrame = {
      id: "frm_srv_2",
      seq: 2,
      ts: "2026-12-09T12:00:02Z",
      kind: "chat",
      author: "user:bob",
      body: "FYI",
    };

    const optA = createOptimisticFrame({
      id: "frm_opt_a",
      kind: "chat",
      author: "user:alice",
      body: "Optimistic A",
      ts: "2026-12-09T12:00:04Z",
    });
    const optB = createOptimisticFrame({
      id: "frm_opt_b",
      kind: "chat",
      author: "user:alice",
      body: "Optimistic B",
      ts: "2026-12-09T12:00:05Z",
    });

    // Out-of-order committed frames + two optimistic frames.
    const initial = [f3, f1];
    const withOptimistic = reconcileFrames(initial, [optA, optB, f2, f1]);

    // Ensure inputs were not mutated.
    assert.deepEqual(initial, [f3, f1]);
    assert.deepEqual(
      withOptimistic.map((f) => ({ id: f.id, seq: f.seq, pending: f.pending })),
      [
        { id: "frm_srv_1", seq: 1, pending: undefined },
        { id: "frm_srv_2", seq: 2, pending: undefined },
        { id: "frm_srv_3", seq: 3, pending: undefined },
        { id: "frm_opt_a", seq: 0, pending: true },
        { id: "frm_opt_b", seq: 0, pending: true },
      ],
    );

    // Server echoes optA as authoritative seq=4, and replays f2 (duplicate).
    const confirmedA: ThreadFrame = {
      id: "frm_opt_a",
      seq: 4,
      ts: "2026-12-09T12:00:04.500Z",
      kind: "chat",
      author: "user:alice",
      body: "Optimistic A",
    };

    const reconciled = reconcileFrames(withOptimistic, [confirmedA, f2]);
    assert.deepEqual(
      reconciled.map((f) => ({ id: f.id, seq: f.seq, pending: f.pending })),
      [
        { id: "frm_srv_1", seq: 1, pending: undefined },
        { id: "frm_srv_2", seq: 2, pending: undefined },
        { id: "frm_srv_3", seq: 3, pending: undefined },
        { id: "frm_opt_a", seq: 4, pending: undefined },
        { id: "frm_opt_b", seq: 0, pending: true },
      ],
    );
  });

  it("preserves multi-stage frames sharing seq=1 without evicting earlier stages", () => {
    const stage1Frame1: ThreadFrame = {
      id: "ms-s1-f1",
      seq: 1,
      ts: "2026-12-09T12:00:01Z",
      kind: "chat",
      author: "human/eng",
      body: "stage 1 frame",
    };
    const stage2Frame1: ThreadFrame = {
      id: "ms-s2-f1",
      seq: 1,
      ts: "2026-12-09T12:01:01Z",
      kind: "prompt",
      author: "human/eng",
      body: "stage 2 frame",
    };

    const merged = reconcileFrames([stage1Frame1], [stage2Frame1]);
    assert.deepEqual(
      merged.map((f) => ({ id: f.id, seq: f.seq })),
      [
        { id: "ms-s1-f1", seq: 1 },
        { id: "ms-s2-f1", seq: 1 },
      ],
    );

    // Re-ingesting a duplicate id deduplicates cleanly without affecting the other stage frame.
    const deduped = reconcileFrames(merged, [stage1Frame1]);
    assert.equal(deduped.length, 2);
  });
});

describe("DeltaBatcher", () => {
  it("batches high-frequency deltas, isolates concurrent authors, and resets cleanly on commit", async () => {
    const flushes: Array<Map<string, DeltaBatch>> = [];

    const batcher = new DeltaBatcher({
      flushIntervalMs: 20,
      onFlush: (batches) => {
        flushes.push(new Map(batches));
      },
    });

    try {
      // Non-delta frames are ignored.
      assert.equal(
        batcher.push({
          kind: "presence",
          author: "user:alice",
          ts: "2026-12-09T12:00:00Z",
        }),
        false,
      );

      // Rapid burst from two concurrent agents.
      batcher.push({
        kind: "delta",
        author: "agent:coder",
        ts: "2026-12-09T12:00:00.001Z",
        body: "Hello ",
      });
      batcher.push({
        kind: "delta",
        author: "agent:reviewer",
        ts: "2026-12-09T12:00:00.002Z",
        body: "LGTM",
      });
      batcher.push({
        kind: "delta",
        author: "agent:coder",
        ts: "2026-12-09T12:00:00.003Z",
        body: "world!",
      });

      assert.equal(batcher.hasPending(), true);
      assert.equal(flushes.length, 0, "must not synchronously flush before interval");

      await new Promise((resolve) => setTimeout(resolve, 45));

      assert.equal(flushes.length, 1, "burst must coalesce into a single flush");
      assert.equal(batcher.hasPending(), false);

      const firstFlush = flushes[0]!;
      assert.equal(firstFlush.get("agent:coder")?.text, "Hello world!");
      assert.equal(firstFlush.get("agent:coder")?.delta, "Hello world!");
      assert.equal(firstFlush.get("agent:coder")?.chunkCount, 2);
      assert.equal(firstFlush.get("agent:reviewer")?.text, "LGTM");

      // Second chunk appends to accumulated text while reporting incremental delta.
      batcher.push({
        kind: "delta",
        author: "agent:coder",
        ts: "2026-12-09T12:00:00.100Z",
        body: " Done.",
      });
      const manual = batcher.flush();
      assert.equal(manual.get("agent:coder")?.text, "Hello world! Done.");
      assert.equal(manual.get("agent:coder")?.delta, " Done.");
      assert.equal(manual.get("agent:coder")?.chunkCount, 3);

      // Reset agent:coder when its committed durable frame arrives; reviewer remains intact.
      batcher.reset("agent:coder");
      const snap = batcher.snapshot();
      assert.equal(snap.has("agent:coder"), false);
      assert.equal(snap.get("agent:reviewer")?.text, "LGTM");
    } finally {
      batcher.dispose();
    }
  });

  it("resetForFrame and resetTurn clear only the matching turn_id without wiping sibling streams", () => {
    const batcher = new DeltaBatcher({ flushIntervalMs: 50 });
    try {
      batcher.push({
        kind: "delta",
        author: "service/coder",
        ts: "2026-12-11T12:00:00Z",
        body: "turn A chunk",
        meta: { turn_id: "turn-a" },
      });
      batcher.push({
        kind: "delta",
        author: "service/coder",
        ts: "2026-12-11T12:00:01Z",
        body: "turn B chunk",
        meta: { turn_id: "turn-b" },
      });
      batcher.flush();

      // Completing turn-a must leave turn-b untouched even for the same author.
      batcher.resetForFrame({
        author: "service/coder",
        meta: { turn_id: "turn-a" },
      });
      let snap = batcher.snapshot();
      assert.equal(snap.has("service/coder:turn-a"), false);
      assert.equal(snap.get("service/coder:turn-b")?.text, "turn B chunk");

      // Cancelling an unknown turn_id must not wipe turn-b either.
      batcher.resetTurn("turn-c", "service/coder");
      snap = batcher.snapshot();
      assert.equal(snap.get("service/coder:turn-b")?.text, "turn B chunk");

      // Cancelling turn-b clears turn-b cleanly.
      batcher.resetTurn("turn-b", "service/coder");
      assert.equal(batcher.snapshot().size, 0);
    } finally {
      batcher.dispose();
    }
  });
});

describe("PresenceTracker", () => {
  it("tracks active/typing users, handles offline pulses, and expires entries after TTL", () => {
    let clock = 1_000_000;
    const snapshots: PresenceEntry[][] = [];

    const tracker = new PresenceTracker({
      ttlMs: 45_000,
      now: () => clock,
      onChange: (active) => snapshots.push(active),
    });

    // Non-presence frames are ignored.
    assert.equal(
      tracker.update({
        kind: "delta",
        author: "agent:coder",
        ts: "2026-12-09T12:00:00Z",
        body: "hi",
      }),
      false,
    );

    assert.equal(
      tracker.update({
        kind: "presence",
        author: "user:alice",
        ts: "2026-12-09T12:00:00Z",
        meta: { status: "typing" },
      }),
      true,
    );

    clock += 10_000;
    tracker.update({
      kind: "presence",
      author: "user:bob",
      ts: "2026-12-09T12:00:10Z",
      body: "viewing",
    });

    assert.equal(tracker.isActive("user:alice"), true);
    assert.equal(tracker.isActive("user:bob"), true);
    assert.deepEqual(
      tracker.getActive().map((e) => ({ author: e.author, status: e.status })),
      [
        { author: "user:bob", status: "viewing" },
        { author: "user:alice", status: "typing" },
      ],
    );

    // Advance 35s -> total 45s since Alice, 35s since Bob -> Alice expires, Bob stays active.
    clock += 35_000;
    const expired = tracker.prune();
    assert.deepEqual(expired, ["user:alice"]);
    assert.equal(tracker.isActive("user:alice"), false);
    assert.equal(tracker.isActive("user:bob"), true);

    // Explicit offline pulse removes Bob immediately.
    tracker.update({
      kind: "presence",
      author: "user:bob",
      ts: "2026-12-09T12:00:46Z",
      meta: { status: "offline" },
    });
    assert.equal(tracker.isActive("user:bob"), false);
    assert.deepEqual(tracker.getActive(), []);
    assert.ok(snapshots.length >= 4);
  });

  it("emits onChange when entries expire during an offline pulse and trims author in isActive/remove", () => {
    let clock = 2_000_000;
    const snapshots: PresenceEntry[][] = [];

    const tracker = new PresenceTracker({
      ttlMs: 10_000,
      now: () => clock,
      onChange: (active) => snapshots.push(active),
    });

    tracker.update({
      kind: "presence",
      author: "  user:alice  ",
      ts: "2026-12-09T12:00:00Z",
      meta: { status: "typing" },
    });
    assert.equal(tracker.isActive("  user:alice "), true);
    const beforeCount = snapshots.length;

    // Advance past Alice's TTL, then send an offline pulse for an unknown user.
    clock += 15_000;
    tracker.update({
      kind: "presence",
      author: "user:ghost",
      ts: "2026-12-09T12:00:15Z",
      meta: { status: "offline" },
    });
    assert.equal(
      snapshots.length,
      beforeCount + 1,
      "onChange must fire when expired entries were pruned during an offline pulse",
    );
    assert.deepEqual(snapshots[snapshots.length - 1], []);

    // Trimmed remove + pruning
    tracker.update({
      kind: "presence",
      author: "user:bob",
      ts: "2026-12-09T12:00:16Z",
      meta: { status: "active" },
    });
    assert.equal(tracker.remove("  user:bob  "), true);
    assert.equal(tracker.isActive("user:bob"), false);
    tracker.dispose();
  });
});
