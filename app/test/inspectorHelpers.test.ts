import assert from "node:assert/strict";
import test from "node:test";
import type { StreamEvent } from "@kodema/sdk";
import {
  INITIAL_INSPECTOR_TRANSIENT_STATE,
  buildStartPipelinePlan,
  canStartPipelineForThread,
  deriveOverviewRunLabel,
  getPipelineStartPermission,
  inspectorTransientReducer,
  isMarkdownContentType,
  isTerminalExecutionState,
  openKvArtifactInInspector,
  parsePipelineInputsText,
  resolvePipelineDisplayName,
  reviewEligibility,
  withInboxObservation,
  shouldRefreshInspectorForProjectEvent,
  type InspectorTabId,
} from "../src/features/inspector/inspectorHelpers.js";
import { formatAuthorDisplay } from "../src/lib/authorDisplay.js";
import type { WhoamiLike } from "../src/lib/rbac.js";

test("approval cannot acknowledge an obsolete or unproven subject", () => {
  const actor = { kind: "human", principal_id: "r", roles: ["reviewer"] };
  const candidate = "1".repeat(40),
    expected_base = "a".repeat(40),
    ref = "refs/heads/main";
  const check = {
    kind: "review" as const,
    status: "pending" as const,
    execution_id: "e",
    action_name: "review",
    at: "",
    current: true,
    repository_resource_id: "repo",
    work_revision: 1,
    work_commit: candidate,
    reviewed_candidate: candidate,
    expected_base,
    target_ref: ref,
  };
  const thread = {
    thread_id: "t",
    title: "Cart",
    state: "open",
    content_version: 1,
    lifecycle_version: 3,
    initiator: "a",
    base_commit: expected_base,
    target_ref: ref,
    repository_resource_id: "repo",
    work_revision: 1,
    work_commit: candidate,
    checks: [check],
  };
  const fields = Object.entries({
    operation: "git.ref.update",
    resource: "repo",
    ref,
    candidate,
    expected_base,
  }).map(([name, value]) => ({ name, value, kind: "string" }));
  const req = {
    at: "",
    kind: "request",
    execution_id: "e",
    action_id: "a",
    assignment: "role/reviewer",
    version: 1,
    subject: { fields },
  };
  assert.ok(reviewEligibility(thread, req, actor, "p").canPass);
  const moved = {
    ...req,
    stale: true,
    stale_reason: "target_moved",
    current_ref_commit: "b".repeat(40),
  };
  const movedCheck = {
    ...check,
    current: false,
    stale_reason: "target_moved" as const,
  };
  const marked = { ...thread, checks: [movedCheck] };
  const gate = reviewEligibility(marked, moved, actor, "p");
  assert.ok(!gate.canPass && gate.acknowledge);
  for (const t of [
    null,
    { ...marked, checks: [] },
    { ...marked, work_revision: 3 },
    { ...marked, work_commit: "2".repeat(40) },
    {
      ...marked,
      checks: [{ ...movedCheck, stale_reason: "superseded" as const }],
    },
    { ...marked, checks: [{ ...movedCheck, stale_reason: undefined }] },
    { ...marked, checks: [{ ...movedCheck, execution_id: "other" }] },
  ]) {
    const policy = reviewEligibility(t, moved, actor, "p");
    assert.ok(!policy.canPass && !policy.acknowledge);
  }
  for (const stale_reason of [
    "stale_candidate",
    "superseded",
    "unavailable",
    "unknown",
  ]) {
    assert.ok(
      !reviewEligibility(thread, { ...moved, stale_reason }, actor, "p")
        .acknowledge,
    );
  }
  assert.ok(!reviewEligibility(thread, moved, null, "p").acknowledge);
  assert.notEqual(
    gate.key,
    reviewEligibility(thread, { ...moved, version: 2 }, actor, "p").key,
  );
  const deploy = {
    ...req,
    subject: {
      fields: [
        { name: "operation", kind: "string", value: "deployment.approve" },
        { name: "resource", kind: "string", value: "deploy-repo-1" },
        { name: "candidate", kind: "string", value: "image@sha256:abc" },
      ],
    },
  };
  assert.ok(reviewEligibility(marked, deploy, actor, "p").canPass);
  assert.ok(
    !reviewEligibility(
      marked,
      { ...moved, subject: deploy.subject },
      actor,
      "p",
    ).acknowledge,
  );
});

test("legacy Git acknowledgement needs exact inbox subject, moved diagnostic and current commit", () => {
  const thread = {
    thread_id: "t",
    title: "t",
    initiator: "a",
    state: "open",
    content_version: 1,
    lifecycle_version: 1,
  };
  const actor = { kind: "human", principal_id: "r", roles: ["reviewer"] };
  const base = "a".repeat(40),
    current = "b".repeat(40);
  const fields = Object.entries({
    operation: "git.ref.update",
    resource: "repo",
    ref: "refs/heads/main",
    candidate: "1".repeat(40),
    expected_base: base,
  }).map(([name, value]) => ({ name, value, kind: "string" }));
  const request = {
    execution_id: "e",
    action_id: "a",
    version: 4,
    assignment: "role/reviewer",
    subject: { fields },
  };
  const item = {
    ...request,
    stale: true,
    current_ref_commit: current,
    stale_reason: `ref refs/heads/main on repo moved from expected_base ${base} to ${current}`,
  };
  for (const r of [item, withInboxObservation(request, [item])]) {
    const policy = reviewEligibility(thread, r, actor, "p");
    assert.ok(!policy.canPass && policy.acknowledge);
  }
  for (const r of [
    { ...item, stale_reason: "target_moved" },
    { ...item, stale_reason: "unavailable" },
    { ...item, current_ref_commit: "" },
    { ...item, current_ref_commit: "0".repeat(40) },
    { ...item, current_ref_commit: "short" },
    { ...item, current_ref_commit: base },
    { ...item, subject: { fields: fields.slice(1) } },
    withInboxObservation({ ...request, version: 5 }, [item]),
    withInboxObservation({ ...request, subject: { fields: fields.slice(1) } }, [
      item,
    ]),
  ]) {
    const policy = reviewEligibility(thread, r, actor, "p");
    assert.ok(!policy.canPass && !policy.acknowledge);
  }
});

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

test("inspectorTransientReducer resets stale drafts and feedback on thread switch", () => {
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
    type: "SET_MANUAL_KV_INPUT",
    value: "kv://sha256:abcd",
  });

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

test("resolvePipelineDisplayName maps raw pipeline IDs to friendly names with raw ID preserved", () => {
  const pipelines = [
    { pipeline_id: "pip-6f12abcd", name: "qa-protected-review" },
    { pipeline_id: "pip-blank", name: "   " },
  ];

  assert.deepEqual(resolvePipelineDisplayName("pip-6f12abcd", pipelines), {
    name: "qa-protected-review",
    rawId: "pip-6f12abcd",
    isResolved: true,
  });

  assert.deepEqual(resolvePipelineDisplayName("pip-unknown", pipelines), {
    name: "pip-unknown",
    rawId: "pip-unknown",
    isResolved: false,
  });

  assert.deepEqual(resolvePipelineDisplayName("pip-blank", pipelines), {
    name: "pip-blank",
    rawId: "pip-blank",
    isResolved: false,
  });

  assert.equal(resolvePipelineDisplayName("", pipelines), null);
  assert.equal(resolvePipelineDisplayName(null, pipelines), null);
});

test("deriveOverviewRunLabel switches between Active Run and Latest Run based on thread and execution state", () => {
  assert.equal(isTerminalExecutionState("succeeded"), true);
  assert.equal(isTerminalExecutionState("failed"), true);
  assert.equal(isTerminalExecutionState("cancelled"), true);
  assert.equal(isTerminalExecutionState("running"), false);
  assert.equal(isTerminalExecutionState(null), false);

  assert.deepEqual(
    deriveOverviewRunLabel({ threadState: "open", executionState: "running" }),
    { label: "Active Run", executionState: "running" },
  );

  assert.deepEqual(
    deriveOverviewRunLabel({ threadState: "open", executionState: null }),
    { label: "Active Run", executionState: null },
  );

  assert.deepEqual(
    deriveOverviewRunLabel({ threadState: "done", executionState: null }),
    { label: "Latest Run", executionState: null },
  );

  assert.deepEqual(
    deriveOverviewRunLabel({
      threadState: "open",
      executionState: "succeeded",
    }),
    { label: "Latest Run", executionState: "succeeded" },
  );

  assert.deepEqual(
    deriveOverviewRunLabel({
      threadState: "open",
      executionState: "cancelled",
    }),
    { label: "Latest Run", executionState: "cancelled" },
  );

  assert.deepEqual(
    deriveOverviewRunLabel({
      threadState: "open",
      executionState: null,
      hasFailedThreadInbox: true,
    }),
    { label: "Latest Run", executionState: "failed" },
  );
});

test("getPipelineStartPermission enforces engineer/admin start and operator retry-only rules", () => {
  const makeWhoami = (roles: string[]): WhoamiLike => ({
    principal_id: "alice",
    kind: "human",
    roles,
    memberships: [{ project_id: "prj_1", roles }],
  });

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: null,
      projectId: "prj_1",
      isFailedLatestRun: false,
    }),
    { allowed: true, isRetryOnly: false, disabledReason: null },
  );

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: makeWhoami(["engineer"]),
      projectId: "prj_1",
      isFailedLatestRun: false,
    }),
    { allowed: true, isRetryOnly: false, disabledReason: null },
  );

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: makeWhoami(["operator"]),
      projectId: "prj_1",
      isFailedLatestRun: false,
    }),
    {
      allowed: false,
      isRetryOnly: true,
      disabledReason:
        "Starting a pipeline requires engineer role (operators may retry failed runs).",
    },
  );

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: makeWhoami(["operator"]),
      projectId: "prj_1",
      isFailedLatestRun: true,
    }),
    { allowed: true, isRetryOnly: true, disabledReason: null },
  );

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: makeWhoami(["reviewer"]),
      projectId: "prj_1",
      isFailedLatestRun: true,
    }),
    {
      allowed: false,
      isRetryOnly: false,
      disabledReason: "Starting a pipeline requires engineer role.",
    },
  );

  assert.deepEqual(
    getPipelineStartPermission({
      whoami: makeWhoami(["viewer"]),
      projectId: "prj_1",
      isFailedLatestRun: false,
    }),
    {
      allowed: false,
      isRetryOnly: false,
      disabledReason: "Starting a pipeline requires engineer role.",
    },
  );
});

test("isMarkdownContentType detects Markdown MIME types accurately", () => {
  assert.equal(isMarkdownContentType("text/markdown"), true);
  assert.equal(isMarkdownContentType("text/markdown; charset=utf-8"), true);
  assert.equal(isMarkdownContentType("text/x-markdown"), true);
  assert.equal(isMarkdownContentType("application/markdown"), true);
  assert.equal(isMarkdownContentType("text/plain"), false);
  assert.equal(isMarkdownContentType("text/x-diff"), false);
  assert.equal(isMarkdownContentType("application/json"), false);
  assert.equal(isMarkdownContentType(""), false);
  assert.equal(isMarkdownContentType(null), false);
});
