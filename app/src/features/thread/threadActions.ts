import {
  createAndStartThread,
  restartThread,
  startThread,
  type KodemaClient,
  type components,
} from "@kodema/sdk";

type Thread = components["schemas"]["ThreadReadResult"];
export type BuildTarget =
  | {
      create: {
        project_id: string;
        title: string;
        description: string;
        parent_id?: string;
      };
    }
  | { thread: Thread; supersede?: boolean };

export interface BuildDraft {
  instruction: string;
  references: string[];
  pipeline_id?: string;
  repository_resource_id?: string;
  target_ref?: string;
}

// Keep one receipt identity for the exact outstanding command, not the draft
// text alone. Editing the route, guard or selection creates a new command.
export class BuildAttempt {
  private receipt?: { fingerprint: string; key: string };

  reset() {
    this.receipt = undefined;
  }

  async submit(client: KodemaClient, target: BuildTarget, draft: BuildDraft) {
    const thread = "thread" in target ? target.thread : undefined;
    const restart = "supersede" in target && target.supersede;
    const input = {
      ...draft,
      intent: "build" as const,
      expected_work_commit: thread?.work_commit ?? "",
      expected_work_revision: thread?.work_revision ?? 0,
    };
    const fingerprint = JSON.stringify([
      "create" in target ? target.create : thread?.thread_id,
      restart,
      thread?.lifecycle_version,
      input,
    ]);
    if (this.receipt?.fingerprint !== fingerprint) {
      this.receipt = { fingerprint, key: crypto.randomUUID() };
    }
    const idempotency_key = this.receipt.key;
    if ("create" in target) {
      const result = await createAndStartThread(client, {
        idempotency_key,
        input: { ...input, ...target.create },
      });
      this.reset();
      return result.body.thread_id;
    }
    const command = {
      idempotency_key,
      expected_version: target.thread.lifecycle_version,
      input: { ...input, thread_id: target.thread.thread_id },
    };
    if (restart) await restartThread(client, command);
    else await startThread(client, command);
    this.reset();
    return target.thread.thread_id;
  }
}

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
          ...(params.decision === "pass" && params.allowStale
            ? { allow_stale: true }
            : {}),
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
