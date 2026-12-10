import assert from "node:assert/strict";
import test from "node:test";
import { createOptimisticFrame, type ThreadFrame } from "@kodema/sdk";
import {
  INITIAL_THREAD_ROOM_STATE,
  foldThreadTimeline,
  threadRoomReducer,
} from "../src/features/thread/threadState.js";

function sampleFrame(overrides: Partial<ThreadFrame> = {}): ThreadFrame {
  return {
    id: "frm_1",
    seq: 1,
    ts: "2026-12-09T12:00:00Z",
    author: "engineer",
    kind: "chat",
    body: "Hello team",
    ...overrides,
  };
}

test("threadRoomReducer reconciles optimistic frame with server echo and preserves sequence order", () => {
  let state = INITIAL_THREAD_ROOM_STATE;

  const opt = createOptimisticFrame({
    id: "frm_opt_1",
    author: "alice",
    kind: "chat",
    body: "Checking the diff now",
  });
  state = threadRoomReducer(state, { type: "OPTIMISTIC_ADD", frame: opt });
  assert.equal(state.frames.length, 1);
  assert.equal(state.frames[0]?.pending, true);

  // Another user's committed frame arrives first
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({ id: "frm_srv_1", seq: 1, author: "bob" }),
  });
  assert.equal(state.frames.length, 2);
  assert.equal(state.frames[0]?.id, "frm_srv_1");
  assert.equal(state.frames[1]?.id, "frm_opt_1");
  assert.equal(state.frames[1]?.pending, true);

  // Authoritative echo for frm_opt_1 arrives at seq 2
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({
      id: "frm_opt_1",
      seq: 2,
      author: "alice",
      body: "Checking the diff now",
    }),
  });
  assert.equal(state.frames.length, 2);
  assert.equal(state.frames[1]?.seq, 2);
  assert.equal(state.frames[1]?.pending, undefined);
});

test("threadRoomReducer supports optimistic failure, retry, and dismiss without losing failure flags on incoming frames", () => {
  let state = INITIAL_THREAD_ROOM_STATE;

  const opt = createOptimisticFrame({
    id: "frm_fail_1",
    author: "alice",
    kind: "chat",
    body: "Will fail first",
  });
  state = threadRoomReducer(state, { type: "OPTIMISTIC_ADD", frame: opt });
  state = threadRoomReducer(state, {
    type: "OPTIMISTIC_FAILED",
    id: opt.id,
    errorMessage: "dependency_unavailable: NATS timeout",
  });
  assert.equal(state.frames[0]?.failed, true);
  assert.match(state.frames[0]?.errorMessage ?? "", /NATS timeout/);

  // Incoming unrelated frame preserves the failed flag on opt
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({ id: "frm_other", seq: 5 }),
  });
  const failedFrame = state.frames.find((f) => f.id === opt.id);
  assert.equal(failedFrame?.failed, true);

  // Retry clears failed flag and keeps pending
  state = threadRoomReducer(state, { type: "OPTIMISTIC_RETRY", id: opt.id });
  const retryingFrame = state.frames.find((f) => f.id === opt.id);
  assert.equal(retryingFrame?.failed, undefined);
  assert.equal(retryingFrame?.pending, true);

  // Commit ack promotes frame immediately
  state = threadRoomReducer(state, {
    type: "OPTIMISTIC_COMMITTED",
    id: opt.id,
    seq: 6,
    ts: "2026-12-09T12:01:00Z",
  });
  const committed = state.frames.find((f) => f.id === opt.id);
  assert.equal(committed?.seq, 6);
  assert.equal(committed?.pending, undefined);

  // Dismiss removes an optimistic frame cleanly
  const opt2 = createOptimisticFrame({
    id: "frm_drop",
    author: "alice",
    kind: "chat",
    body: "Cancel me",
  });
  state = threadRoomReducer(state, { type: "OPTIMISTIC_ADD", frame: opt2 });
  state = threadRoomReducer(state, { type: "OPTIMISTIC_DISMISS", id: opt2.id });
  assert.equal(
    state.frames.some((f) => f.id === opt2.id),
    false,
  );
});

test("threadRoomReducer handles live_overflow and settled archival state", () => {
  let state = INITIAL_THREAD_ROOM_STATE;

  state = threadRoomReducer(state, { type: "CAUGHT_UP", lastSeq: 10 });
  assert.equal(state.streamStatus, "live");

  state = threadRoomReducer(state, { type: "LIVE_OVERFLOW", dropped: 7 });
  state = threadRoomReducer(state, { type: "LIVE_OVERFLOW", dropped: 3 });
  assert.equal(state.overflowDropped, 10);

  state = threadRoomReducer(state, { type: "DISMISS_OVERFLOW" });
  assert.equal(state.overflowDropped, 0);

  state = threadRoomReducer(state, {
    type: "SETTLED",
    settled: {
      state: "completed",
      last_seq: 12,
      archive_ref: "kv://sha256:abcdef0123456789",
    },
  });
  assert.equal(state.streamStatus, "settled");
  assert.equal(state.settledInfo?.state, "completed");
  assert.equal(state.settledInfo?.archive_ref, "kv://sha256:abcdef0123456789");
  assert.equal(state.deltas.length, 0);
  assert.equal(state.presence.length, 0);
});

test("foldThreadTimeline collapses duplicate execution and action CI frames in place", () => {
  const frames: ThreadFrame[] = [
    sampleFrame({ id: "f1", seq: 1, kind: "chat", body: "Start review" }),
    sampleFrame({
      id: "f2",
      seq: 2,
      ts: "2026-12-09T12:01:00Z",
      kind: "ci",
      author: "system",
      body: "Execution execution-aaa running",
      meta: { event: "execution.started", execution_id: "execution-aaa", state: "running" },
    }),
    sampleFrame({
      id: "f3",
      seq: 3,
      ts: "2026-12-09T12:01:01Z",
      kind: "ci",
      author: "system",
      body: "Action act-1 transitioned to running",
      meta: {
        event: "action.transition",
        execution_id: "execution-aaa",
        action_id: "act-1",
        kind: "container",
        state: "running",
      },
    }),
    sampleFrame({ id: "f4", seq: 4, kind: "agent", author: "service/opencode", body: "Working..." }),
    sampleFrame({
      id: "f5",
      seq: 5,
      ts: "2026-12-09T12:02:00Z",
      kind: "ci",
      author: "system",
      body: "Execution execution-aaa cancelled",
      meta: { event: "execution.cancelled", execution_id: "execution-aaa", state: "cancelled" },
    }),
    sampleFrame({
      id: "f6",
      seq: 6,
      ts: "2026-12-09T12:02:01Z",
      kind: "ci",
      author: "system",
      body: "Action act-1 transitioned to cancelled",
      meta: {
        event: "action.transition",
        execution_id: "execution-aaa",
        action_id: "act-1",
        kind: "container",
        state: "cancelled",
      },
    }),
    // Standalone external CI frame without execution_id stays a normal frame
    sampleFrame({
      id: "f7",
      seq: 7,
      kind: "ci",
      author: "service/ci",
      body: "External check ok",
      meta: { check: "lint", status: "pass" },
    }),
  ];

  const items = foldThreadTimeline(frames);
  // Expect: chat(f1), execution(execution-aaa anchored at f2), agent(f4), standalone ci(f7)
  assert.equal(items.length, 4);
  assert.equal(items[0]?.type, "frame");
  assert.equal(items[1]?.type, "execution");
  assert.equal(items[2]?.type, "frame");
  assert.equal(items[3]?.type, "frame");

  if (items[1]?.type === "execution") {
    assert.equal(items[1].execution.executionId, "execution-aaa");
    assert.equal(items[1].execution.status, "cancelled");
    assert.equal(items[1].execution.eventCount, 4);
    assert.equal(items[1].execution.startedAt, "2026-12-09T12:01:00Z");
    assert.equal(items[1].execution.updatedAt, "2026-12-09T12:02:01Z");
    assert.equal(items[1].execution.steps.length, 1);
    assert.equal(items[1].execution.steps[0]?.actionId, "act-1");
    assert.equal(items[1].execution.steps[0]?.state, "cancelled");
    assert.equal(items[1].execution.steps[0]?.kind, "container");
  }
});
