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
          inputs?: Record<string, string>;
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
          inputs?: Record<string, string>;
        };
      };
    };

export interface ParsedInputsResult {
  inputs?: Record<string, string>;
  error?: string;
}

/**
 * Parses an optional inputs string entered as either a flat JSON object
 * (`{"repository":"shop/web","mode":"implement"}`) or newline-separated
 * `key=value` lines (ignoring blank lines and `#` comments).
 */
export function parsePipelineInputsText(raw: string): ParsedInputsResult {
  const trimmed = raw.trim();
  if (!trimmed) {
    return {};
  }

  if (trimmed.startsWith("{")) {
    try {
      const parsed: unknown = JSON.parse(trimmed);
      if (
        typeof parsed !== "object" ||
        parsed === null ||
        Array.isArray(parsed)
      ) {
        return { error: "Inputs JSON must be a flat object of string values." };
      }
      const out: Record<string, string> = {};
      for (const [k, v] of Object.entries(parsed as Record<string, unknown>)) {
        const key = k.trim();
        if (!key) {
          return { error: "Input key cannot be empty." };
        }
        if (typeof v !== "string") {
          return { error: `Input "${key}" must have a string value.` };
        }
        out[key] = v;
      }
      return Object.keys(out).length > 0 ? { inputs: out } : {};
    } catch {
      return { error: "Invalid JSON syntax in inputs." };
    }
  }

  const out: Record<string, string> = {};
  for (const rawLine of trimmed.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith("#")) {
      continue;
    }
    const eq = line.indexOf("=");
    if (eq <= 0) {
      return {
        error: `Invalid input line "${line}" (expected key=value or JSON object).`,
      };
    }
    const key = line.slice(0, eq).trim();
    const val = line.slice(eq + 1).trim();
    if (!key) {
      return { error: `Invalid input line "${line}" (empty key).` };
    }
    out[key] = val;
  }
  return Object.keys(out).length > 0 ? { inputs: out } : {};
}

/**
 * Builds the exact OpenAPI request payload for starting a pipeline.
 *
 * - When an active thread is loaded, targets `POST /api/v1/threads/{thread}/start` (`thread.start`)
 *   with `expected_version: taskDetail.lifecycle_version` and `input: { pipeline_id, inputs? }`.
 * - When starting a standalone pipeline without an active thread, targets
 *   `POST /api/v1/projects/{project}/pipelines/{pipeline}/start` (`pipeline.start`)
 *   with `expected_version: selectedPipeline.version` and `input: { pipeline_id, inputs? }`.
 */
export function buildStartPipelinePlan(args: {
  projectId: string | null;
  threadId: string | null;
  taskDetail: Pick<ThreadReadResult, "lifecycle_version"> | null;
  selectedPipeline: Pick<PipelineSummaryView, "pipeline_id" | "version"> | null;
  inputs?: Record<string, string>;
}): StartPipelinePlan | null {
  const { projectId, threadId, taskDetail, selectedPipeline, inputs } = args;
  if (!selectedPipeline || !selectedPipeline.pipeline_id) {
    return null;
  }
  const hasInputs = inputs && Object.keys(inputs).length > 0;

  if (threadId && taskDetail) {
    return {
      operation: "thread.start",
      path: "/api/v1/threads/{thread}/start",
      params: { path: { thread: threadId } },
      body: {
        expected_version: taskDetail.lifecycle_version,
        input: {
          pipeline_id: selectedPipeline.pipeline_id,
          ...(hasInputs ? { inputs } : {}),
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
        ...(hasInputs ? { inputs } : {}),
      },
    },
  };
}
