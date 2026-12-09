import assert from "node:assert/strict";
import test from "node:test";
import { createOptimisticFrame, type ThreadFrame } from "@kodema/sdk";
import {
  INITIAL_THREAD_ROOM_STATE,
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
  assert.equal(state.caughtUpSeq, 2);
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
  assert.equal(state.caughtUpSeq, 10);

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
