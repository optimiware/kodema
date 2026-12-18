import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { it } from "node:test";
import {
  createAndStartThread,
  KodemaApiError,
  KodemaClient,
  restartThread,
  startThread,
  type StartThreadCommand,
  type ExecutionWorkOrder,
} from "../src/index.js";

it("round-trips explicit zero, false, empty and omitted guards without changing the key", async () => {
  const calls: { url: string; body: unknown }[] = [];
  const client = new KodemaClient({
    baseUrl: "https://kodema.example",
    fetch: async (input, init) => {
      const req = new Request(input, init);
      calls.push({ url: req.url, body: await req.json() });
      return Response.json({
        operation: "thread.start",
        replayed: true,
        body: { execution_id: "e", lifecycle_version: 3 },
      });
    },
  });
  const command: StartThreadCommand = {
    expected_version: 2,
    idempotency_key: "once",
    input: {
      thread_id: "t",
      intent: "build",
      instruction: "修正 ✓\n",
      references: [],
      completes_thread: false,
      expected_work_commit: "",
      expected_work_revision: 0,
    },
  };
  const replay = await startThread(client, command);
  assert.equal(replay.replayed, true);
  assert.equal(replay.body.execution_id, "e");
  const retry = { ...command, input: { thread_id: "t", reason: "audit" } };
  await restartThread(client, retry);
  const create = {
    idempotency_key: "new",
    input: {
      project_id: "p",
      title: "Unicode",
      intent: "build" as const,
      instruction: "界".repeat(16384),
      expected_work_commit: "a".repeat(64),
      expected_work_revision: Number.MAX_SAFE_INTEGER,
    },
  };
  await createAndStartThread(client, create);
  assert.deepEqual(calls.map((c) => c.body), [command, retry, create]);
  assert.deepEqual(calls.map((c) => new URL(c.url).pathname), [
    "/api/v1/threads/t/start",
    "/api/v1/threads/t/restart",
    "/api/v1/projects/p/threads/create-and-start",
  ]);
  for (const bad of [
    { expected_work_revision: Number.MAX_SAFE_INTEGER + 1 },
    { expected_work_revision: NaN },
    { expected_work_commit: "0".repeat(40) },
    { expected_work_commit: "A".repeat(64) },
    { instruction: "\ud800" },
    { instruction: "界".repeat(16384) + "!" },
    { references: ["file:///tmp/checkout"] },
    { references: Array<string>(17).fill("kv:sha256:" + "a".repeat(64)) },
  ]) {
    await assert.rejects(
      startThread(client, { ...command, input: { ...command.input, ...bad } }),
      TypeError,
    );
  }
  assert.equal(calls.length, 3);
});

it("keeps typed drift, version conflicts and deletion distinct", async () => {
  const conflicts = JSON.parse(readFileSync(
    "../../docs/specs/fixtures/thread-continuity/conflicts.json", "utf8",
  )) as { cases: { error?: { code: string; details?: unknown } }[] };
  for (const { error } of conflicts.cases) {
    if (!error) continue;
    const status = ({
      revision_drift: 412, version_conflict: 409, changed_idempotency_content: 422,
      invalid_input: 400, not_found: 404, forbidden: 403, dependency_unavailable: 503,
    } as Record<string, number>)[error.code];
    assert.ok(status);
    const refusal = await KodemaApiError.fromResponse(Response.json(error, { status }));
    assert.equal(refusal.code, error.code);
    assert.deepEqual(refusal.details, error.details);
  }
  const order = JSON.parse(readFileSync(
    "../../docs/specs/fixtures/thread-continuity/work-order.json", "utf8",
  )) as ExecutionWorkOrder;
  assert.equal(order.version, 2);
  if (order.version === 2) {
    assert.equal(order.feedback?.[0]?.decision, "revise");
    assert.equal(order.checkout_commit, order.work_commit);
    assert.notEqual(order.expected_base, order.base_commit);
    assert.equal(order.work_ref_unborn, false);
  }
});
