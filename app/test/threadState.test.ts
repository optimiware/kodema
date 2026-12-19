import assert from "node:assert/strict";
import test from "node:test";
import {
  createOptimisticFrame,
  DeltaBatcher,
  type LiveFrame,
  type ThreadFrame,
  type TurnView,
} from "@kodema/sdk";
import {
  INITIAL_THREAD_ROOM_STATE,
  MAX_ACTIVITY_STEPS_PER_KEY,
  activityBucketKey,
  correlateTranscriptSteps,
  currentCheck,
  foldThreadTimeline,
  formatAgentWorkSummary,
  isCommandToolName,
  isTerminalExecutionState,
  isUnifiedDiff,
  parseDiffFrameMeta,
  parseTurnTranscript,
  partitionPresence,
  partitionThreadTurns,
  resetDeltaBatcherForTurn,
  resolveControlTurnTarget,
  resolveQuickPauseTarget,
  summarizeActivitySteps,
  threadRoomReducer,
} from "../src/features/thread/threadState.js";

test("scope checks to the exact published pair and binding, independent of selected execution", () => {
  const thread = {
    thread_id: "t",
    title: "Cart",
    state: "open",
    content_version: 1,
    lifecycle_version: 2,
    initiator: "a",
    repository_resource_id: "repo",
    work_revision: 1,
    work_commit: "1".repeat(40),
    writer_execution_id: "writer",
  };
  const check = {
    kind: "check" as const,
    status: "passed" as const,
    execution_id: "reader",
    action_name: "verify",
    at: "",
    current: true,
    repository_resource_id: "repo",
    work_revision: 1,
    work_commit: thread.work_commit,
  };
  assert.ok(currentCheck(thread, check));
  for (const change of [
    { work_commit: "2".repeat(40) },
    { work_revision: 3 },
    { repository_resource_id: "other" },
    { work_commit: undefined },
  ]) {
    assert.ok(!currentCheck({ ...thread, ...change }, check));
  }
  assert.ok(!currentCheck(thread, { ...check, current: false }));
  assert.ok(!currentCheck(thread, { ...check, stale_reason: "superseded" }));
});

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

  // Late publish responses and stale UI actions cannot supersede the echo.
  state = threadRoomReducer(state, {
    type: "OPTIMISTIC_COMMITTED",
    id: opt.id,
    seq: 3,
    ts: opt.ts,
  });
  assert.equal(state.frames[1]?.seq, 2);
  state = threadRoomReducer(state, { type: "OPTIMISTIC_RETRY", id: opt.id });
  assert.equal(state.frames[1]?.pending, undefined);
  state = threadRoomReducer(state, { type: "OPTIMISTIC_DISMISS", id: opt.id });
  assert.equal(state.frames[1]?.seq, 2);
});

test("completing a turn clears unflushed deltas keyed by stream_id, preserving sibling turns", () => {
  const batcher = new DeltaBatcher();
  const delta: LiveFrame = {
    kind: "delta",
    author: "service/coder",
    ts: "2026-12-09T12:00:00Z",
  };
  batcher.push({ ...delta, meta: { turn_id: "a", stream_id: "other" } });
  batcher.push({ ...delta, meta: { turn_id: "b", stream_id: "a" } });
  resetDeltaBatcherForTurn(batcher, "a", delta.author);
  const remaining = [...batcher.flush().values()];
  assert.deepEqual(remaining.map((batch) => batch.meta?.turn_id), ["b"]);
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

test("parseDiffFrameMeta normalizes harness.BuildDiffRequest and patch diff metadata alongside isUnifiedDiff", () => {
  // Harness BuildDiffRequest metadata shape
  const harnessMeta = parseDiffFrameMeta({
    branch: "refs/heads/work/task-9",
    head: "abcdef1234567890",
    files: "3",
    added: "45",
    deleted: "12",
  });
  assert.deepEqual(harnessMeta, {
    label: "refs/heads/work/task-9 (abcdef1)",
    additions: "45",
    deletions: "12",
    filesCount: 3,
    filesLabel: "3 files",
  });

  // Singular file chip and commit fallback
  const singularMeta = parseDiffFrameMeta({
    branch: "feat/fix",
    commit: "1234567890abcdef",
    files: "1",
    additions: "5",
    deletions: "0",
  });
  assert.deepEqual(singularMeta, {
    label: "feat/fix (1234567)",
    additions: "5",
    deletions: "0",
    filesCount: 1,
    filesLabel: "1 file",
  });

  // Label priority: file > path > branch > "Diff"
  assert.equal(
    parseDiffFrameMeta({
      file: "src/app.ts",
      path: "other/path.ts",
      branch: "main",
    }).label,
    "src/app.ts",
  );
  assert.equal(
    parseDiffFrameMeta({
      path: "src/lib/util.ts",
      branch: "main",
    }).label,
    "src/lib/util.ts",
  );
  assert.equal(parseDiffFrameMeta({ files: "not-a-number" }).label, "Diff");
  assert.equal(parseDiffFrameMeta({ files: "not-a-number" }).filesCount, undefined);
  assert.equal(parseDiffFrameMeta(undefined).label, "Diff");

  // Summary body vs unified diff detection
  assert.equal(
    isUnifiedDiff("Updated refs/heads/work/task-9 (abcdef123456): 3 files changed (+45/-12)"),
    false,
  );
  assert.equal(
    isUnifiedDiff("diff --git a/a.ts b/a.ts\n--- a/a.ts\n+++ b/a.ts\n@@ -1 +1 @@\n-a\n+b"),
    true,
  );
});

test("foldThreadTimeline reflects waiting during running request gates and reverts to running on resolve or next step", () => {
  const baseFrames: ThreadFrame[] = [
    sampleFrame({
      id: "e1",
      seq: 1,
      ts: "2026-12-10T10:00:00Z",
      kind: "ci",
      author: "system",
      meta: { event: "execution.started", execution_id: "exec-gate", state: "running" },
    }),
    sampleFrame({
      id: "e2",
      seq: 2,
      ts: "2026-12-10T10:00:05Z",
      kind: "ci",
      author: "system",
      meta: {
        event: "action.transition",
        execution_id: "exec-gate",
        action_id: "act-approve",
        kind: "request",
        state: "running",
      },
    }),
  ];

  // While request action is running, folded execution reflects "waiting"
  const whileWaiting = foldThreadTimeline(baseFrames);
  assert.equal(whileWaiting.length, 1);
  assert.equal(whileWaiting[0]?.type, "execution");
  if (whileWaiting[0]?.type === "execution") {
    assert.equal(whileWaiting[0].execution.status, "waiting");
    assert.equal(whileWaiting[0].execution.steps[0]?.kind, "request");
    assert.equal(whileWaiting[0].execution.steps[0]?.state, "running");
  }

  // Case A: request resolves via action.transition -> reverts to "running"
  const afterTransitionResolve = foldThreadTimeline([
    ...baseFrames,
    sampleFrame({
      id: "e3",
      seq: 3,
      ts: "2026-12-10T10:01:00Z",
      kind: "ci",
      author: "system",
      meta: {
        event: "action.transition",
        execution_id: "exec-gate",
        action_id: "act-approve",
        kind: "request",
        state: "succeeded",
      },
    }),
  ]);
  if (afterTransitionResolve[0]?.type === "execution") {
    assert.equal(afterTransitionResolve[0].execution.status, "running");
  }

  // Case B: request resolves via decision frame (request.resolved) -> reverts to "running" and keeps decision visible
  const afterDecisionResolve = foldThreadTimeline([
    ...baseFrames,
    sampleFrame({
      id: "d1",
      seq: 3,
      ts: "2026-12-10T10:01:00Z",
      kind: "decision",
      author: "human/alice",
      body: "Approved",
      meta: {
        event: "request.resolved",
        execution_id: "exec-gate",
        action_id: "act-approve",
        outcome: "pass",
      },
    }),
  ]);
  assert.equal(afterDecisionResolve.length, 2);
  if (afterDecisionResolve[0]?.type === "execution") {
    assert.equal(afterDecisionResolve[0].execution.status, "running");
  }
  assert.equal(afterDecisionResolve[1]?.type, "frame");

  // Case C: next step starts running -> reverts to "running"
  const afterNextStep = foldThreadTimeline([
    ...baseFrames,
    sampleFrame({
      id: "e4",
      seq: 3,
      ts: "2026-12-10T10:01:05Z",
      kind: "ci",
      author: "system",
      meta: {
        event: "action.transition",
        execution_id: "exec-gate",
        action_id: "act-merge",
        kind: "container",
        state: "running",
      },
    }),
  ]);
  if (afterNextStep[0]?.type === "execution") {
    assert.equal(afterNextStep[0].execution.status, "running");
  }

  // Case D: terminal execution event overrides waiting request
  const afterCancel = foldThreadTimeline([
    ...baseFrames,
    sampleFrame({
      id: "e5",
      seq: 3,
      ts: "2026-12-10T10:02:00Z",
      kind: "ci",
      author: "system",
      meta: { event: "execution.cancelled", execution_id: "exec-gate", state: "cancelled" },
    }),
  ]);
  if (afterCancel[0]?.type === "execution") {
    assert.equal(afterCancel[0].execution.status, "cancelled");
  }
});

test("threadRoomReducer correlates ACTIVITY_RECEIVED tool_use + tool_result, caps at 200 steps, and clears on durable agent frame or SETTLED", () => {
  let state = INITIAL_THREAD_ROOM_STATE;

  const liveActivity = (overrides: Partial<LiveFrame>): LiveFrame => ({
    kind: "activity",
    author: "service/opencode",
    ts: "2026-12-10T12:00:00Z",
    ...overrides,
  });

  // tool_use followed by tool_result with same tool_id correlates in place
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: liveActivity({
      body: "go test ./...",
      meta: {
        execution_id: "exec-1",
        mode: "implement",
        phase: "tool_use",
        tool: "bash",
        tool_id: "call_1",
        status: "running",
        seq: "1",
      },
    }),
  });
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: liveActivity({
      body: "src/app.ts",
      meta: {
        execution_id: "exec-1",
        mode: "implement",
        phase: "tool_use",
        tool: "read_file",
        tool_id: "call_2",
        status: "running",
        seq: "2",
      },
    }),
  });
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: liveActivity({
      body: "ok (0.4s)",
      meta: {
        execution_id: "exec-1",
        phase: "tool_result",
        tool: "bash",
        tool_id: "call_1",
        status: "ok",
        seq: "3",
      },
    }),
  });

  const bucketKey = activityBucketKey("service/opencode", "exec-1");
  const bucket = state.activities[bucketKey];
  assert.ok(bucket);
  assert.equal(bucket.mode, "implement");
  assert.equal(bucket.steps.length, 2);
  assert.equal(bucket.steps[0]?.tool, "bash");
  assert.equal(bucket.steps[0]?.detail, "go test ./...");
  assert.equal(bucket.steps[0]?.resultDetail, "ok (0.4s)");
  assert.equal(bucket.steps[0]?.status, "ok");
  assert.equal(bucket.steps[1]?.status, "running");

  const summary = summarizeActivitySteps(bucket.steps);
  assert.equal(summary.toolCount, 1);
  assert.equal(summary.commandCount, 1);
  assert.equal(summary.label, "Working · 1 tool, 1 command");

  // Concurrent execution for same author uses distinct bucket key
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: liveActivity({
      body: "Inspecting logs",
      meta: {
        execution_id: "exec-2",
        phase: "progress",
        status: "running",
        seq: "1",
      },
    }),
  });
  assert.equal(Object.keys(state.activities).length, 2);

  // Durable agent frame for exec-1 clears only exec-1, preserving exec-2
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({
      id: "frm_agent_1",
      seq: 10,
      kind: "agent",
      author: "service/opencode",
      body: "Tests pass.",
      meta: { execution_id: "exec-1", duration_ms: "52000", tool_count: "3", command_count: "2" },
    }),
  });
  assert.equal(state.activities[bucketKey], undefined);
  assert.ok(state.activities[activityBucketKey("service/opencode", "exec-2")]);

  // Verify 200-step cap per key
  for (let i = 1; i <= 215; i += 1) {
    state = threadRoomReducer(state, {
      type: "ACTIVITY_RECEIVED",
      live: liveActivity({
        body: `step ${i}`,
        meta: {
          execution_id: "exec-2",
          phase: "tool_use",
          tool: "read_file",
          tool_id: `t_${i}`,
          status: "ok",
          seq: String(i),
        },
      }),
    });
  }
  const capped = state.activities[activityBucketKey("service/opencode", "exec-2")];
  assert.ok(capped);
  assert.equal(capped.steps.length, MAX_ACTIVITY_STEPS_PER_KEY);
  assert.equal(capped.steps[0]?.toolId, "t_16");
  assert.equal(capped.steps[MAX_ACTIVITY_STEPS_PER_KEY - 1]?.toolId, "t_215");

  // SETTLED clears all activity buckets
  state = threadRoomReducer(state, {
    type: "SETTLED",
    settled: { state: "done", last_seq: 11 },
  });
  assert.deepEqual(state.activities, {});
});

test("PRESENCE_CHANGED filters out status 'left' and partitionPresence separates humans and agents", () => {
  const next = threadRoomReducer(INITIAL_THREAD_ROOM_STATE, {
    type: "PRESENCE_CHANGED",
    presence: [
      {
        author: "human/alice",
        lastSeenMs: 1000,
        lastSeenIso: "2026-12-10T12:00:00Z",
        status: "viewing",
        meta: { status: "viewing" },
      },
      {
        author: "human/bob",
        lastSeenMs: 1001,
        lastSeenIso: "2026-12-10T12:00:01Z",
        status: "left",
        meta: { status: "left" },
      },
      {
        author: "service/opencode",
        lastSeenMs: 1002,
        lastSeenIso: "2026-12-10T12:00:02Z",
        status: "running",
        meta: { status: "running", mode: "implement", execution_id: "exec-1" },
      },
    ],
  });

  assert.equal(next.presence.length, 2);
  assert.equal(
    next.presence.some((p) => p.author === "human/bob"),
    false,
  );

  const parted = partitionPresence(next.presence);
  assert.deepEqual(
    parted.humans.map((h) => h.author),
    ["human/alice"],
  );
  assert.deepEqual(
    parted.agents.map((a) => a.author),
    ["service/opencode"],
  );
});

test("formatAgentWorkSummary, parseTurnTranscript, and correlateTranscriptSteps format durable agent turns cleanly", () => {
  assert.equal(
    formatAgentWorkSummary({
      duration_ms: "52000",
      tool_count: "3",
      command_count: "2",
    }),
    "Worked for 52s · 2 commands, 3 tools",
  );
  assert.equal(
    formatAgentWorkSummary({ duration_ms: "75000", tool_count: "1" }),
    "Worked for 1m 15s · 1 tool",
  );
  assert.equal(formatAgentWorkSummary({ model: "gpt-5" }), null);

  const parsed = parseTurnTranscript(
    JSON.stringify({
      duration_ms: 1450,
      tool_count: 2,
      command_count: 1,
      steps: [
        { seq: 1, phase: "tool_use", tool: "Bash", tool_id: "c1", detail: "npm test", status: "running" },
        { seq: 2, phase: "tool_result", tool: "Bash", tool_id: "c1", detail: "exit 0", status: "ok" },
      ],
      tool_summary: ["Bash: npm test"],
    }),
  );
  assert.ok(parsed);
  assert.equal(parsed.steps?.length, 2);
  const correlated = correlateTranscriptSteps(parsed.steps ?? []);
  assert.equal(correlated.length, 1);
  assert.equal(correlated[0]?.tool, "Bash");
  assert.equal(correlated[0]?.detail, "npm test");
  assert.equal(correlated[0]?.status, "ok");

  assert.equal(isCommandToolName("sandbox_exec"), true);
  assert.equal(isCommandToolName("mcp__sandbox__bash"), true);
  assert.equal(isCommandToolName("sandbox.run_shell_command"), true);
  assert.equal(isCommandToolName("read_file"), false);

  assert.equal(isTerminalExecutionState("succeeded"), true);
  assert.equal(isTerminalExecutionState("failed"), true);
  assert.equal(isTerminalExecutionState("running"), false);
  assert.equal(isTerminalExecutionState("waiting"), false);
});

function sampleTurn(overrides: Partial<TurnView> = {}): TurnView {
  return {
    turn_id: "turn-1",
    thread_id: "thr-1",
    service_id: "coder",
    invoked_by: "human/alice",
    frame_id: "frm-1",
    admission_seq: 1,
    mode: "chat",
    session_policy: "reuse",
    state: "running",
    version: 2,
    attempt: 1,
    deadline: "2026-12-11T13:00:00Z",
    input_confirmed: true,
    created_at: "2026-12-11T12:00:00Z",
    updated_at: "2026-12-11T12:00:01Z",
    ...overrides,
  };
}

test("resolveQuickPauseTarget never chooses an arbitrary turn when multiple turns are running", () => {
  assert.deepEqual(resolveQuickPauseTarget([]), { kind: "none" });
  assert.deepEqual(
    resolveQuickPauseTarget([sampleTurn({ turn_id: "turn-q", state: "queued" })]),
    { kind: "none" },
  );

  const single = sampleTurn({ turn_id: "turn-1", service_id: "coder", state: "running" });
  assert.deepEqual(resolveQuickPauseTarget([single]), {
    kind: "resolved",
    turn: single,
  });

  const runningA = sampleTurn({ turn_id: "turn-1", service_id: "coder", state: "running" });
  const runningB = sampleTurn({ turn_id: "turn-2", service_id: "reviewer", state: "running" });
  const multi = resolveQuickPauseTarget([runningA, runningB]);
  assert.equal(multi.kind, "ambiguous");
  if (multi.kind === "ambiguous") {
    assert.deepEqual(
      multi.running.map((t) => t.turn_id),
      ["turn-1", "turn-2"],
    );
  }
});

test("resolveControlTurnTarget rejects multi-mention ambiguity and prefers running over queued for /pause", () => {
  const runningCoder = sampleTurn({ turn_id: "turn-r", service_id: "coder", state: "running" });
  const queuedCoder = sampleTurn({ turn_id: "turn-q", service_id: "coder", state: "queued" });
  const runningReviewer = sampleTurn({ turn_id: "turn-rev", service_id: "reviewer", state: "running" });

  // Multiple service mentions must be rejected as ambiguous (never silently picking mentions[0]).
  const ambigSteer = resolveControlTurnTarget(
    [runningCoder, runningReviewer],
    "steer",
    ["service/coder", "service/reviewer"],
  );
  assert.deepEqual(ambigSteer, {
    kind: "ambiguous_mentions",
    services: ["coder", "reviewer"],
  });

  const ambigPause = resolveControlTurnTarget(
    [runningCoder, runningReviewer],
    "pause",
    ["@coder", "@reviewer"],
  );
  assert.deepEqual(ambigPause, {
    kind: "ambiguous_mentions",
    services: ["coder", "reviewer"],
  });

  // 1 running + 1 queued turn on the same service resolves unambiguously to the running turn for /pause!
  const pausePreferRunning = resolveControlTurnTarget(
    [runningCoder, queuedCoder],
    "pause",
    ["service/coder"],
  );
  assert.deepEqual(pausePreferRunning, {
    kind: "resolved",
    turn: runningCoder,
  });

  // 2 queued turns with 0 running turns on the same service is ambiguous.
  const pauseTwoQueued = resolveControlTurnTarget(
    [queuedCoder, sampleTurn({ turn_id: "turn-q2", service_id: "coder", state: "queued" })],
    "pause",
    ["service/coder"],
  );
  assert.equal(pauseTwoQueued.kind, "ambiguous_turns");

  // Single mention narrows across concurrent agents cleanly.
  const targetedSteer = resolveControlTurnTarget(
    [runningCoder, runningReviewer],
    "steer",
    ["service/reviewer"],
  );
  assert.deepEqual(targetedSteer, {
    kind: "resolved",
    turn: runningReviewer,
  });
});

test("partitionThreadTurns reconciles active and terminal turn states across reconnects", () => {
  const turns: TurnView[] = [
    sampleTurn({ turn_id: "t1", state: "running" }),
    sampleTurn({ turn_id: "t2", state: "queued" }),
    sampleTurn({ turn_id: "t3", state: "done" }),
    sampleTurn({ turn_id: "t4", state: "failed", failure_code: "timeout", failure_reason: "turn timed out" }),
    sampleTurn({ turn_id: "t5", state: "cancelled" }),
    sampleTurn({ turn_id: "t6", state: "expired" }),
  ];
  const parted = partitionThreadTurns(turns);
  assert.deepEqual(
    parted.active.map((t) => t.turn_id),
    ["t1", "t2"],
  );
  assert.deepEqual(
    parted.terminal.map((t) => t.turn_id),
    ["t3", "t4", "t5", "t6"],
  );
});

test("threadRoomReducer isolates turn activities by turn_id and preserves pending delivery state", () => {
  let state = INITIAL_THREAD_ROOM_STATE;

  // Two concurrent turns from the same author emit live activities with distinct turn_ids.
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: {
      kind: "activity",
      author: "service/coder",
      ts: "2026-12-11T12:00:00Z",
      body: "reading a.go",
      meta: { turn_id: "turn-a", phase: "tool_use", tool: "read_file", tool_id: "ta1" },
    },
  });
  state = threadRoomReducer(state, {
    type: "ACTIVITY_RECEIVED",
    live: {
      kind: "activity",
      author: "service/coder",
      ts: "2026-12-11T12:00:01Z",
      body: "reading b.go",
      meta: { turn_id: "turn-b", phase: "tool_use", tool: "read_file", tool_id: "tb1" },
    },
  });

  const keyA = activityBucketKey("service/coder", undefined, "turn-a");
  const keyB = activityBucketKey("service/coder", undefined, "turn-b");
  assert.ok(state.activities[keyA]);
  assert.ok(state.activities[keyB]);

  // Completing turn-a via durable agent frame clears ONLY turn-a; turn-b stays intact!
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({
      id: "turn-reply:turn-a",
      seq: 5,
      kind: "agent",
      author: "service/coder",
      body: "Answer A",
      meta: { turn_id: "turn-a" },
    }),
  });
  assert.equal(state.activities[keyA], undefined);
  assert.ok(state.activities[keyB]);

  // Cancelling turn-b clears turn-b cleanly.
  state = threadRoomReducer(state, {
    type: "CLEAR_TURN_ACTIVITY",
    turnId: "turn-b",
  });
  assert.equal(state.activities[keyB], undefined);

  // Optimistic frame with delivery_status === "pending" stays distinct from failed until committed echo arrives.
  const opt = createOptimisticFrame({
    id: "frm_pend",
    author: "human/alice",
    kind: "prompt",
    body: "@coder ping",
    mentions: ["service/coder"],
  });
  state = threadRoomReducer(state, { type: "OPTIMISTIC_ADD", frame: opt });
  state = threadRoomReducer(state, {
    type: "OPTIMISTIC_PENDING_DELIVERY",
    id: "frm_pend",
    ts: "2026-12-11T12:00:05Z",
  });
  const pendingFrame = state.frames.find((f) => f.id === "frm_pend");
  assert.equal(pendingFrame?.pending, true);
  assert.equal(pendingFrame?.failed, undefined);
  assert.equal(pendingFrame?.deliveryStatus, "pending");

  // Once the committed frame arrives on SSE, pending + deliveryStatus clear.
  state = threadRoomReducer(state, {
    type: "FRAME_RECEIVED",
    frame: sampleFrame({
      id: "frm_pend",
      seq: 6,
      kind: "prompt",
      author: "human/alice",
      body: "@coder ping",
    }),
  });
  const committedFrame = state.frames.find((f) => f.id === "frm_pend");
  assert.equal(committedFrame?.pending, undefined);
  assert.equal(committedFrame?.seq, 6);
});
