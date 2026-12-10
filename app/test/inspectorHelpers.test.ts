import assert from "node:assert/strict";
import test from "node:test";
import {
  buildStartPipelinePlan,
  parsePipelineInputsText,
} from "../src/features/inspector/inspectorHelpers.js";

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
