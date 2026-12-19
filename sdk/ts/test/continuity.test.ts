import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { it } from "node:test";
import {
  createAndStartThread,
  KodemaApiError,
  KodemaClient,
  restartThread,
  startThread,
  workGuard,
  type StartThreadCommand,
  type ExecutionWorkOrder,
} from "../src/index.js";

it("captures both candidate guards without guessing a missing revision", () => {
  const commit = "b".repeat(40);
  assert.deepEqual(workGuard(), { expected_work_commit: "", expected_work_revision: 0 });
  assert.deepEqual(workGuard({ work_commit: commit, work_revision: 3 }),
    { expected_work_commit: commit, expected_work_revision: 3 });
  assert.throws(() => workGuard({ work_commit: commit }), /Incomplete/);
  assert.throws(() => workGuard({ work_revision: 3 }), /Incomplete/);
});

it("uses the independent coding defaults version across read, replace and clear", async () => {
  const path = "/api/v1/projects/{project}/coding-defaults";
  const params = { path: { project: "shop" } };
  const calls: unknown[] = [];
  const client = new KodemaClient({
    baseUrl: "https://kodema.example",
    fetch: async (input, init) => {
      const request = new Request(input, init);
      assert.equal(new URL(request.url).pathname, "/api/v1/projects/shop/coding-defaults");
      calls.push([request.method, request.body ? await request.json() : null]);
      return Response.json({
        operation: `project.coding_defaults.${["read", "set", "clear"][calls.length - 1]}`,
        body: { project_id: "shop", coding_defaults_version: calls.length },
      });
    },
  });
  const initial = await client.get(path, { params });
  const set = {
    expected_version: initial.coding_defaults_version,
    idempotency_key: "replace",
    input: { coding_defaults: { default_coding_pipeline_id: "service" } },
  };
  const configured = await client.put(path, { params, body: set });
  const clear = {
    expected_version: configured.coding_defaults_version,
    idempotency_key: "clear",
    input: {},
  };
  const cleared = await client.delete(path, { params, body: clear });
  assert.equal(cleared.coding_defaults_version, 3);
  assert.equal(cleared.coding_defaults, undefined);
  assert.deepEqual(calls, [["GET", null], ["PUT", set], ["DELETE", clear]]);
});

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

it("exposes only validated continuity diagnostics for the exact code and status", async () => {
  const sha = "a".repeat(40);
  const stale = { reason: "stale_candidate", work_revision: 1, recorded_work_commit: sha };
  const drift = {
    ...stale, reason: "work_ref_mismatch", work_ref: "refs/heads/work/t1",
    observed_work_commit: "",
  };
  const conflict = "version_conflict";
  const invalid: [number, string | undefined, unknown][] = [
    [409, undefined, stale],
    [409, conflict, { reason: "unknown" }],
    [409, conflict, { reason: "constructor" }],
    [409, conflict, { reason: "missing_input" }],
    [409, conflict, { ...stale, internal: "private" }],
    [409, conflict, { ...stale, work_revision: -1 }],
    [409, conflict, { ...stale, work_revision: 1.5 }],
    [409, conflict, { ...stale, work_revision: Number.MAX_SAFE_INTEGER + 1 }],
    [409, conflict, { ...stale, work_revision: "1" }],
    [409, conflict, { ...stale, work_revision: 0 }],
    [409, conflict, { ...stale, recorded_work_commit: "" }],
    [409, conflict, { ...stale, recorded_work_commit: "A".repeat(40) }],
    [409, conflict, { ...stale, recorded_work_commit: "0".repeat(64) }],
    [409, conflict, { ...stale, current_ref_commit: "bad" }],
    [409, conflict, { reason: "stale_candidate", work_revision: 0 }],
    [409, conflict, { reason: "writer_active" }],
    [409, conflict, { reason: "writer_active", writer_execution_id: "bad/id" }],
    [409, conflict, drift],
    [412, conflict, drift],
    [409, "revision_drift", drift],
    [412, "revision_drift", { ...drift, work_ref: "refs/heads/main" }],
    [412, "revision_drift", { ...drift, work_ref: "refs/heads/work/a.lock/x" }],
    [412, "revision_drift", { ...drift, observed_work_commit: null }],
    [412, "revision_drift", { ...drift, observed_work_commit: undefined }],
    [412, "revision_drift", { ...drift, observed_work_commit: "1234" }],
    [400, "invalid_input", { reason: "missing_input", field: "界".repeat(43) }],
    [400, "invalid_input", { reason: "missing_input", field: 42 }],
    [403, "forbidden", stale],
  ];
  for (const [status, code, details] of invalid) {
    const response = Response.json({ code, details, message: "refused" }, { status });
    const body = await response.clone().json();
    const refusal = await KodemaApiError.fromResponse(response);
    assert.equal(refusal.details, undefined, JSON.stringify(body));
    assert.deepEqual(refusal.rawBody, body);
  }
  for (const details of [
    stale, { ...stale, work_revision: 0, recorded_work_commit: "" },
    { ...stale, work_revision: Number.MAX_SAFE_INTEGER, recorded_work_commit: "a".repeat(64) },
    { reason: "writer_active", writer_execution_id: "e1" },
  ]) {
    const response = Response.json({ code: conflict, details }, { status: 409 });
    assert.deepEqual((await KodemaApiError.fromResponse(response)).details, details);
  }
});
