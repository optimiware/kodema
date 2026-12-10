import assert from "node:assert/strict";
import test from "node:test";
import type { StreamEvent } from "@kodema/sdk";
import {
  INITIAL_INSPECTOR_TRANSIENT_STATE,
  buildStartPipelinePlan,
  canStartPipelineForThread,
  inspectorTransientReducer,
  openKvArtifactInInspector,
  parsePipelineInputsText,
  shouldRefreshInspectorForProjectEvent,
  type InspectorTabId,
} from "../src/features/inspector/inspectorHelpers.js";
import { formatAuthorDisplay } from "../src/lib/authorDisplay.js";

test("buildStartPipelinePlan targets thread.start with task lifecycle_version when an active task is loaded", () => {
  const plan = buildStartPipelinePlan({
    projectId: "prj_1",
    threadId: "tsk_42",
    taskDetail: { lifecycle_version: 5 },
    selectedPipeline: { pipeline_id: "pip_review", version: 2 },
  });

  assert.deepEqual(plan, {
    operation: "thread.start",
    path: "/api/v1/threads/{thread}/start",
    params: { path: { thread: "tsk_42" } },
    body: {
      expected_version: 5,
      input: {
        pipeline_id: "pip_review",
      },
    },
  });
});

test("buildStartPipelinePlan targets pipeline.start with selectedPipeline.version and no inputs.thread_id when standalone", () => {
  const plan = buildStartPipelinePlan({
    projectId: "prj_1",
    threadId: null,
    taskDetail: null,
    selectedPipeline: { pipeline_id: "pip_nightly", version: 7 },
  });

  assert.deepEqual(plan, {
    operation: "pipeline.start",
    path: "/api/v1/projects/{project}/pipelines/{pipeline}/start",
    params: { path: { project: "prj_1", pipeline: "pip_nightly" } },
    body: {
      expected_version: 7,
      input: {
        pipeline_id: "pip_nightly",
      },
    },
  });
  assert.equal("inputs" in (plan?.body.input ?? {}), false);
});

test("buildStartPipelinePlan returns null when pipeline or project context is missing", () => {
  assert.equal(
    buildStartPipelinePlan({
      projectId: "prj_1",
      threadId: "tsk_42",
      taskDetail: { lifecycle_version: 1 },
      selectedPipeline: null,
    }),
    null,
  );
  assert.equal(
    buildStartPipelinePlan({
      projectId: null,
      threadId: null,
      taskDetail: null,
      selectedPipeline: { pipeline_id: "pip_1", version: 1 },
    }),
    null,
  );
});

test("parsePipelineInputsText parses key=value lines and JSON objects and feeds buildStartPipelinePlan", () => {
  assert.deepEqual(parsePipelineInputsText(""), {});
  assert.deepEqual(
    parsePipelineInputsText("# comment\nrepository=shop/web\nmode = implement"),
    { inputs: { repository: "shop/web", mode: "implement" } },
  );
  assert.deepEqual(
    parsePipelineInputsText('{"repository":"shop/web","base_ref":"main"}'),
    { inputs: { repository: "shop/web", base_ref: "main" } },
  );
  assert.ok(parsePipelineInputsText("not-a-pair").error);
  assert.ok(parsePipelineInputsText('{"count": 42}').error);

  const plan = buildStartPipelinePlan({
    projectId: "prj_1",
    threadId: "thr_9",
    taskDetail: { lifecycle_version: 3 },
    selectedPipeline: { pipeline_id: "pip_impl", version: 1 },
    inputs: { repository: "shop/web" },
  });
  assert.deepEqual(plan?.body.input, {
    pipeline_id: "pip_impl",
    inputs: { repository: "shop/web" },
  });
});

function makeProjectEvent(overrides: Partial<StreamEvent> = {}): StreamEvent {
  return {
    id: "evt_1",
    at: "2026-12-10T12:00:00Z",
    cursor: "cur_1",
    sequence: 1,
    type: "thread.question",
    scope: { tenant_id: "ten_1", project_id: "prj_1" },
    source: { kind: "human", principal_id: "alice" },
    subject_id: "thr_1",
    subject_version: 2,
    ...overrides,
  };
}

test("canStartPipelineForThread and buildStartPipelinePlan refuse settled threads", () => {
  assert.equal(canStartPipelineForThread(null), false);
  assert.equal(canStartPipelineForThread({ state: "open" }), true);
  assert.equal(canStartPipelineForThread({ state: "waiting" }), true);
  assert.equal(canStartPipelineForThread({ state: "done" }), false);
  assert.equal(canStartPipelineForThread({ state: "completed" }), false);
  assert.equal(canStartPipelineForThread({ state: "cancelled" }), false);
  assert.equal(canStartPipelineForThread({ state: "failed" }), false);

  for (const settledState of ["done", "completed", "cancelled", "failed"]) {
    assert.equal(
      buildStartPipelinePlan({
        projectId: "prj_1",
        threadId: "thr_settled",
        taskDetail: { lifecycle_version: 4, state: settledState },
        selectedPipeline: { pipeline_id: "pip_impl", version: 1 },
      }),
      null,
      `expected settled state ${settledState} to return null plan`,
    );
  }

  const openPlan = buildStartPipelinePlan({
    projectId: "prj_1",
    threadId: "thr_open",
    taskDetail: { lifecycle_version: 4, state: "open" },
    selectedPipeline: { pipeline_id: "pip_impl", version: 1 },
  });
  assert.equal(openPlan?.operation, "thread.start");
});

test("openKvArtifactInInspector selects KV URI and switches active tab to artifacts", () => {
  const calls: Array<{ kind: "uri" | "tab"; value: string | null }> = [];
  openKvArtifactInInspector(
    "kv://sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
    (uri) => calls.push({ kind: "uri", value: uri }),
    (tab: InspectorTabId) => calls.push({ kind: "tab", value: tab }),
  );
  assert.deepEqual(calls, [
    {
      kind: "uri",
      value:
        "kv://sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
    },
    { kind: "tab", value: "artifacts" },
  ]);
});

test("shouldRefreshInspectorForProjectEvent routes thread.* and execution/request SSE events cleanly", () => {
  // No active thread -> no refresh
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(makeProjectEvent(), {
      threadId: null,
    }),
    {
      refreshTask: false,
      refreshExecutions: false,
      refreshExecutionDetail: false,
    },
  );

  // thread.question on active thread refreshes task, executions, and selected executionDetail
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({ type: "thread.question", subject_id: "thr_1" }),
      { threadId: "thr_1", selectedExecutionId: "exec_1" },
    ),
    {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: true,
    },
  );

  // thread.reply / thread.replied on OTHER thread is ignored
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({ type: "thread.reply", subject_id: "thr_other" }),
      { threadId: "thr_1", selectedExecutionId: "exec_1" },
    ),
    {
      refreshTask: false,
      refreshExecutions: false,
      refreshExecutionDetail: false,
    },
  );

  // Canonical request.resolved / execution.succeeded without thread_id matches selectedExecutionId
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({
        type: "request.resolved",
        subject_id: "exec_1",
        data: { action_id: "act_1", decision: "pass" },
      }),
      {
        threadId: "thr_1",
        currentExecutionId: "exec_1",
        selectedExecutionId: "exec_1",
      },
    ),
    {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: true,
    },
  );

  // Execution event for another known execution in the same thread refreshes list + task but not unrelated detail
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({
        type: "execution.succeeded",
        subject_id: "exec_old",
        data: { execution_id: "exec_old" },
      }),
      {
        threadId: "thr_1",
        selectedExecutionId: "exec_new",
        knownExecutionIds: ["exec_new", "exec_old"],
      },
    ),
    {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: false,
    },
  );

  // Newly queued execution without thread_id triggers task + executions refresh to discover it
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({
        type: "execution.queued",
        subject_id: "exec_brand_new",
      }),
      {
        threadId: "thr_1",
        selectedExecutionId: null,
      },
    ),
    {
      refreshTask: true,
      refreshExecutions: true,
      refreshExecutionDetail: false,
    },
  );

  // Unrelated execution.cleanup for another execution does NOT refresh
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({
        type: "execution.cleanup",
        subject_id: "exec_unrelated",
      }),
      {
        threadId: "thr_1",
        currentExecutionId: "exec_1",
        selectedExecutionId: "exec_1",
      },
    ),
    {
      refreshTask: false,
      refreshExecutions: false,
      refreshExecutionDetail: false,
    },
  );

  // Non-thread/non-execution config.changed event does NOT refresh
  assert.deepEqual(
    shouldRefreshInspectorForProjectEvent(
      makeProjectEvent({ type: "config.changed", subject_id: "prj_1" }),
      { threadId: "thr_1", selectedExecutionId: "exec_1" },
    ),
    {
      refreshTask: false,
      refreshExecutions: false,
      refreshExecutionDetail: false,
    },
  );
});

test("inspectorTransientReducer resets stale drafts and feedback on thread, execution, and action switch", () => {
  let state = INITIAL_INSPECTOR_TRANSIENT_STATE;
  state = inspectorTransientReducer(state, {
    type: "SET_COMPLETE_REASON",
    value: "shipped",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_REPLY_ANSWER",
    value: "looks good",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_PIPELINE_INPUTS_TEXT",
    value: "mode=implement",
  });
  state = inspectorTransientReducer(state, {
    type: "TOGGLE_PIPELINE_INPUTS",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_ACTION_FEEDBACK",
    value: "Error: 409 version_conflict",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_RESOLVE_NOTE",
    value: "Please add tests",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_RESOLVE_FEEDBACK",
    value: "Resolved (revise).",
  });
  state = inspectorTransientReducer(state, {
    type: "SET_MANUAL_KV_INPUT",
    value: "kv://sha256:abcd",
  });

  // Switching selected execution clears resolveNote & resolveFeedback but preserves thread-level drafts
  const afterExecSwitch = inspectorTransientReducer(state, {
    type: "RESET_FOR_EXECUTION",
  });
  assert.equal(afterExecSwitch.resolveNote, "");
  assert.equal(afterExecSwitch.resolveFeedback, null);
  assert.equal(afterExecSwitch.replyAnswer, "looks good");
  assert.equal(afterExecSwitch.pipelineInputsText, "mode=implement");

  // Switching action also clears resolveNote & resolveFeedback
  const afterActionSwitch = inspectorTransientReducer(state, {
    type: "RESET_FOR_ACTION",
  });
  assert.equal(afterActionSwitch.resolveNote, "");
  assert.equal(afterActionSwitch.resolveFeedback, null);

  // Switching thread clears ALL transient form inputs and stale feedback
  const afterThreadSwitch = inspectorTransientReducer(state, {
    type: "RESET_FOR_THREAD",
  });
  assert.deepEqual(afterThreadSwitch, INITIAL_INSPECTOR_TRANSIENT_STATE);
});

test("formatAuthorDisplay formats raw KV created_by principal IDs cleanly", () => {
  const oidcCreator = formatAuthorDisplay(
    "human/oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-someoneelse",
  );
  assert.equal(oidcCreator.label, "oidc-aff8ee50");
  assert.equal(oidcCreator.title, "human/oidc-aff8ee509f51141aeaba2f12433f7740");

  const selfCreator = formatAuthorDisplay(
    "human/oidc-aff8ee509f51141aeaba2f12433f7740",
    "oidc-aff8ee509f51141aeaba2f12433f7740",
  );
  assert.equal(selfCreator.label, "You");

  const execCreator = formatAuthorDisplay("execution/exec-9f8e7d6c", "oidc-me");
  assert.equal(execCreator.label, "exec-9f8e7d6c");
});
