import type { KodemaClient, components } from "@kodema/sdk";

export type RequestDecision = "pass" | "revise" | "fail";
export type ExecutionRequestResolveResult =
  components["schemas"]["ExecutionRequestResolveResult"];
export type ThreadReplyResult = components["schemas"]["ThreadReplyResult"];
export type ThreadAskResult = components["schemas"]["ThreadAskResult"];

export interface ResolveRequestActionParams {
  executionId: string;
  actionId: string;
  expectedActionVersion: number;
  expectedExecutionVersion?: number;
  decision: RequestDecision;
  note?: string;
  allowStale?: boolean;
}

export async function resolveRequestAction(
  client: KodemaClient,
  params: ResolveRequestActionParams,
): Promise<ExecutionRequestResolveResult> {
  const trimmedNote = params.note?.trim();
  return client.post(
    "/api/v1/executions/{execution}/actions/{action}/resolve",
    {
      params: {
        path: {
          execution: params.executionId,
          action: params.actionId,
        },
      },
      body: {
        ...(params.expectedExecutionVersion !== undefined
          ? { expected_version: params.expectedExecutionVersion }
          : {}),
        input: {
          expected_action_version: params.expectedActionVersion,
          decision: params.decision,
          ...(trimmedNote ? { note: trimmedNote } : {}),
          ...(params.allowStale ? { allow_stale: true } : {}),
        },
      },
    },
  );
}

export interface ReplyToThreadQuestionParams {
  threadId: string;
  expectedLifecycleVersion: number;
  questionId: string;
  expectedQuestionVersion: number;
  answer: string;
}

export async function replyToThreadQuestion(
  client: KodemaClient,
  params: ReplyToThreadQuestionParams,
): Promise<ThreadReplyResult> {
  return client.post("/api/v1/threads/{thread}/reply", {
    params: { path: { thread: params.threadId } },
    body: {
      expected_version: params.expectedLifecycleVersion,
      input: {
        question_id: params.questionId,
        expected_question_version: params.expectedQuestionVersion,
        answer: params.answer.trim(),
      },
    },
  });
}

export interface AskThreadQuestionParams {
  threadId: string;
  expectedLifecycleVersion: number;
  assignment: string;
  question: string;
  references?: string[];
}

export async function askThreadQuestion(
  client: KodemaClient,
  params: AskThreadQuestionParams,
): Promise<ThreadAskResult> {
  return client.post("/api/v1/threads/{thread}/ask", {
    params: { path: { thread: params.threadId } },
    body: {
      expected_version: params.expectedLifecycleVersion,
      input: {
        assignment: params.assignment.trim(),
        question: params.question.trim(),
        ...(params.references && params.references.length > 0
          ? { references: params.references }
          : {}),
      },
    },
  });
}
