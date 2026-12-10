import type { components } from "@kodema/sdk";

export type ThreadReadResult = components["schemas"]["ThreadReadResult"];
export type PipelineSummaryView = components["schemas"]["PipelineSummaryView"];

export type StartPipelinePlan =
  | {
      operation: "thread.start";
      path: "/api/v1/threads/{thread}/start";
      params: { path: { thread: string } };
      body: {
        expected_version: number;
        input: {
          pipeline_id: string;
        };
      };
    }
  | {
      operation: "pipeline.start";
      path: "/api/v1/projects/{project}/pipelines/{pipeline}/start";
      params: { path: { project: string; pipeline: string } };
      body: {
        expected_version: number;
        input: {
          pipeline_id: string;
        };
      };
    };

/**
 * Builds the exact OpenAPI request payload for starting a pipeline.
 *
 * - When an active task is loaded, targets `POST /api/v1/threads/{thread}/start` (`thread.start`)
 *   with `expected_version: taskDetail.lifecycle_version` and `input: { pipeline_id }`.
 * - When starting a standalone pipeline without an active task, targets
 *   `POST /api/v1/projects/{project}/pipelines/{pipeline}/start` (`pipeline.start`)
 *   with `expected_version: selectedPipeline.version` and `input: { pipeline_id }` (no `inputs.thread_id`).
 */
export function buildStartPipelinePlan(args: {
  projectId: string | null;
  threadId: string | null;
  taskDetail: Pick<ThreadReadResult, "lifecycle_version"> | null;
  selectedPipeline: Pick<PipelineSummaryView, "pipeline_id" | "version"> | null;
}): StartPipelinePlan | null {
  const { projectId, threadId, taskDetail, selectedPipeline } = args;
  if (!selectedPipeline || !selectedPipeline.pipeline_id) {
    return null;
  }

  if (threadId && taskDetail) {
    return {
      operation: "thread.start",
      path: "/api/v1/threads/{thread}/start",
      params: { path: { thread: threadId } },
      body: {
        expected_version: taskDetail.lifecycle_version,
        input: {
          pipeline_id: selectedPipeline.pipeline_id,
        },
      },
    };
  }

  if (!projectId) {
    return null;
  }

  return {
    operation: "pipeline.start",
    path: "/api/v1/projects/{project}/pipelines/{pipeline}/start",
    params: {
      path: {
        project: projectId,
        pipeline: selectedPipeline.pipeline_id,
      },
    },
    body: {
      expected_version: selectedPipeline.version,
      input: {
        pipeline_id: selectedPipeline.pipeline_id,
      },
    },
  };
}
