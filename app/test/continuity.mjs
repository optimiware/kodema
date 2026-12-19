// Run against the production renderer. No server, credentials or live Git.
import assert from "node:assert/strict";
import { chromium } from "playwright-core";
import { resolve } from "node:path";

const browser = await chromium.launch({ executablePath: process.env.CHROMIUM });
const narrow = process.env.NARROW === "1";
const page = await browser.newPage({
  viewport: narrow ? { width: 860, height: 760 } : { width: 1440, height: 980 },
});
page.setDefaultTimeout(5000);
const failures = [];
page.on("pageerror", (error) => failures.push(error.message));
const c1 = "1".repeat(40),
  c2 = "2".repeat(40),
  base = "a".repeat(40);
const thread = {
  thread_id: "t",
  title: "Cart",
  state: "open",
  content_version: 1,
  lifecycle_version: 3,
  selected_pipeline: "generic",
  initiator: "alice",
  repository_resource_id: "repo",
  repository: "shop/cart",
  target_ref: "refs/heads/main",
  base_commit: base,
  work_revision: 1,
  work_commit: c1,
  work_ref: "refs/heads/work/t",
  work_execution_id: "producer",
  work_action_name: "write",
  checks: [],
};
const other = {
  thread_id: "other",
  initiator: "alice",
  title: "Other",
  state: "open",
  content_version: 1,
  lifecycle_version: 1,
};
const writes = [];
let inbox = [],
  turns = [],
  reads = 0;
let refusal = 503;
let configured = true;
let holdRead = false;
const release = Promise.withResolvers();
const resolveA = Promise.withResolvers();
const readB = Promise.withResolvers();
const createResponse = Promise.withResolvers();
const receipts = new Set();
let producerReads = 0;
let readerReads = 0;
const role = {
  principal_id: "alice",
  kind: "human",
  roles: ["engineer", "reviewer"],
};
await page.addInitScript(() => {
  const fetch = window.fetch;
  window.fetch = (input, init) => {
    const url = input.url ?? String(input);
    if (!url.includes("/stream")) return fetch(input, init);
    const body = new ReadableStream({
      start(controller) {
        if (url.includes("/events/")) {
          window.publish = (event) =>
            controller.enqueue(
              new TextEncoder().encode(`data: ${JSON.stringify(event)}\n\n`),
            );
          window.disconnect = () => controller.close();
        } else if (url.includes("/threads/t/stream")) {
          window.roomCount = (window.roomCount ?? 0) + 1;
          window.room = (event, data) =>
            controller.enqueue(
              new TextEncoder().encode(
                `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`,
              ),
            );
        }
      },
    });
    return Promise.resolve(
      new Response(body, { headers: { "Content-Type": "text/event-stream" } }),
    );
  };
});
await page.route("**/*", async (route) => {
  const req = route.request();
  const { pathname, search } = new URL(req.url());
  if (pathname === "/" || pathname.startsWith("/assets/")) {
    return route.fulfill({
      path: resolve(
        "dist/renderer",
        pathname === "/" ? "index.html" : pathname.slice(1),
      ),
    });
  }
  const path = pathname.replace("/api/v1/", "");
  let body = {};
  if (req.method() === "POST" && !search.includes("ephemeral")) {
    const data = req.postDataJSON();
    writes.push({ path, data });
    if (path.endsWith("/gate2/resolve")) await resolveA.promise;
    if (
      path.endsWith("/create-and-start") &&
      !receipts.has(data.idempotency_key)
    ) {
      receipts.add(data.idempotency_key);
      await createResponse.promise;
      return route.abort("failed");
    }
    if (path.endsWith("/frames")) {
      turns = (data.mentions ?? []).map((service_id, i) => ({
        turn_id: `lane${i}`,
        service_id,
        frame_id: data.id,
        state: "running",
        pinned_context: { checkout_commit: c1 },
        mode: "chat",
        created_at: new Date().toISOString(),
      }));
      return route.fulfill({
        json: {
          id: data.id,
          seq: writes.length,
          turns: turns.map((t) => ({ ...t, status: "queued" })),
        },
      });
    }
    if (path.endsWith("/cancel")) {
      turns[0].state = "cancelled";
      body = { turn: turns[0] };
    }
    if (path.endsWith("/start") && refusal) {
      return route.fulfill({
        status: refusal,
        json:
          refusal === 503
            ? { code: "dependency_unavailable", message: "Try again" }
            : {
                code: "revision_drift",
                message: "Inspect drift",
                details: {
                  reason: "work_ref_mismatch",
                  work_ref: thread.work_ref,
                  work_revision: 1,
                  recorded_work_commit: c1,
                  observed_work_commit: c2,
                },
              },
      });
    }
    if (path.endsWith("/restart"))
      body = { execution_id: "next", lifecycle_version: 4 };
    if (path.endsWith("/start") && !refusal) {
      thread.state = "open";
      thread.lifecycle_version++;
      body = {
        execution_id: "continued",
        lifecycle_version: thread.lifecycle_version,
      };
    }
    if (path.endsWith("/threads") || path.endsWith("/create-and-start"))
      body = { thread_id: "new" };
  } else if (path === "whoami") body = role;
  else if (path === "projects")
    body = { projects: [{ project_id: "p", name: "Shop" }] };
  else if (path.endsWith("/threads")) body = { threads: [thread, other] };
  else if (path === "threads/t") {
    reads++;
    if (holdRead) {
      await release.promise;
    }
    body = thread;
  } else if (path === "threads/other") body = other;
  else if (path.endsWith("/inbox")) body = { items: inbox };
  else if (path.endsWith("/turns")) body = { turns };
  else if (path.endsWith("/pipelines"))
    body = {
      pipelines: [
        { pipeline_id: "generic", name: "Generic" },
        { pipeline_id: "code", name: "Code" },
        { pipeline_id: "alternate", name: "Alternate" },
      ],
    };
  else if (path.endsWith("/coding-defaults"))
    body = {
      project_id: "p",
      coding_defaults_version: 2,
      ...(configured && {
        coding_defaults: { default_coding_pipeline_id: "code" },
      }),
    };
  else if (path.endsWith("/executions"))
    body = {
      executions: [
        { execution_id: "legacy", thread_id: "other", state: "running" },
        {
          execution_id: "producer",
          thread_id: "t",
          state: "running",
          pipeline_id: "code",
        },
        { execution_id: "readerB", thread_id: "t", state: "running" },
      ],
    };
  else if (path === "executions/producer") {
    producerReads++;
    body = {
      execution_id: "producer",
      thread_id: "t",
      state: "running",
      actions: inbox.map((r) => ({ ...r, name: "review", state: "running" })),
    };
  } else if (path === "executions/readerB") {
    readerReads++;
    await readB.promise;
    body = {
      execution_id: "readerB",
      thread_id: "t",
      state: "running",
      actions: [
        {
          kind: "request",
          action_id: "gateB",
          version: 1,
          assignment: "role/reviewer",
          state: "running",
          name: "Reader B only",
          subject: {
            fields: [{ name: "operation", kind: "string", value: "read" }],
          },
        },
      ],
    };
  } else if (path === "executions/legacy") {
    body = {
      execution_id: "legacy",
      thread_id: "other",
      state: "running",
      actions: inbox.map((r) => ({
        action_id: r.action_id,
        version: r.version,
        assignment: r.assignment,
        subject: r.subject,
        kind: "request",
        name: "legacy-review",
        state: "running",
      })),
    };
  }
  return route.fulfill({ json: { operation: path, body } });
});
const button = (name) => page.getByRole("button", { name, exact: true });
const event = (sequence) =>
  page.evaluate(
    (sequence) =>
      window.publish({
        sequence,
        id: `event-${sequence}`,
        type: "thread.revision.published",
        subject_id: "t",
      }),
    sequence,
  );
try {
  await page.goto("https://desktop.test/");
  await page.locator('[title="t"]').first().click();
  const text = page.getByLabel("Message thread");
  await text.fill("@service/a implement this");
  await text.press("Enter");
  await button("Explore").click();
  await text.fill("@service/a @service/b inspect");
  await text.press("Enter");
  await page.locator('[title="Stop lane0"]').waitFor();
  assert.equal(writes.length, 2);
  assert.equal(writes[0].data.mentions, undefined);
  assert.deepEqual(writes[1].data.mentions, ["service/a", "service/b"]);
  assert.ok(writes.every((w) => w.path.endsWith("/frames")));
  await page.locator('[title="Stop lane0"]').click();
  await page.locator('[title="Stop lane0"]').waitFor({ state: "detached" });
  assert.ok(await page.locator('[title="Stop lane1"]').isVisible());
  await button("Build").press("Space");
  const instruction = page.getByLabel("Build instruction");
  await instruction.fill("Continue.\n");
  await button("Submit Build").click();
  await page.getByText(/Try again/).waitFor();
  refusal = 412;
  await button("Submit Build").click();
  await page.getByText(/Inspect drift/).waitFor();
  assert.equal(await instruction.inputValue(), "Continue.\n");
  assert.equal(writes[3].data.idempotency_key, writes[4].data.idempotency_key);
  assert.equal(writes[3].data.input.pipeline_id, undefined);
  assert.equal(writes[3].data.input.expected_work_commit, c1);
  assert.match(
    await page
      .getByRole("link", { name: /Recover drift/ })
      .getAttribute("href"),
    /managed-receive/,
  );
  thread.writer_execution_id = thread.current_execution = "producer";
  await event(1);
  const replace = page.getByLabel(/Supersede current/);
  await replace.waitFor();
  assert.ok(await button("Submit Build").isDisabled());
  await replace.check();
  await button("Supersede & Build").click();
  await text.waitFor();
  assert.deepEqual(
    writes.slice(3).map((w) => w.path),
    ["threads/t/start", "threads/t/start", "threads/t/restart"],
  );
  assert.notEqual(
    writes[4].data.idempotency_key,
    writes[5].data.idempotency_key,
  );
  const subject = {
    fields: Object.entries({
      operation: "git.ref.update",
      resource: "repo",
      ref: thread.target_ref,
      candidate: c1,
      expected_base: base,
    }).map(([name, value]) => ({ name, value, kind: "string" })),
  };
  inbox = [
    {
      execution_id: "producer",
      thread_id: "t",
      kind: "request",
      assignment: "role/reviewer",
      action_id: "gate",
      version: 1,
      subject,
      stale: true,
      stale_reason: "target_moved",
      current_ref_commit: "b".repeat(40),
    },
  ];
  thread.checks = [
    {
      kind: "review",
      execution_id: "producer",
      action_name: "review",
      status: "pending",
      current: false,
      stale_reason: "target_moved",
      work_revision: 1,
      work_commit: c1,
      reviewed_candidate: c1,
      expected_base: base,
      target_ref: thread.target_ref,
      repository_resource_id: "repo",
    },
  ];
  const before = reads;
  await page.evaluate(() => window.disconnect());
  const ack = page.getByLabel(/Acknowledge moved/);
  await ack.first().check();
  assert.ok(reads > before);
  assert.ok(await button("Approve").first().isEnabled());
  await button("Producer producer/write").first().click();
  await button("Approve").nth(1).waitFor();
  await ack.nth(1).check();
  assert.ok(await button("Approve").nth(1).isEnabled());
  inbox[0].version++;
  await event(2);
  await page
    .getByText(/gate · version 2/)
    .first()
    .waitFor();
  assert.ok(await button("Approve").first().isDisabled());
  thread.work_commit = c2;
  thread.work_revision = 2;
  await event(3);
  await event(3);
  await event(2);
  await page
    .getByText(/Stale: stale_candidate/)
    .nth(1)
    .waitFor();
  assert.deepEqual(
    await button("Approve").evaluateAll((items) =>
      items.map((i) => i.disabled),
    ),
    [true, true],
  );
  assert.ok(
    (await page.locator("main").innerText()).includes(`Explore · ${c1}`),
  );
  // A new review, with its own immutable C2 subject, may pass after
  // acknowledging the moved target. No C1 acknowledgement transfers.
  inbox[0].action_id = "gate2";
  inbox[0].subject.fields.find((field) => field.name === "candidate").value =
    c2;
  Object.assign(thread.checks[0], {
    work_commit: c2,
    reviewed_candidate: c2,
    work_revision: 2,
  });
  await event(4);
  await ack.nth(1).waitFor();
  assert.ok(!(await ack.nth(1).isChecked()));
  await ack.nth(1).check();
  const resolved = page.waitForRequest("**/actions/gate2/resolve");
  const finished = page.waitForResponse("**/actions/gate2/resolve");
  await button("Approve").nth(1).click();
  assert.deepEqual((await resolved).postDataJSON().input, {
    expected_action_version: 2,
    decision: "pass",
    allow_stale: true,
  });
  const startedB = page.waitForRequest("**/executions/readerB");
  await page.getByRole("button", { name: /readerB/ }).click();
  await startedB;
  const previousReads = producerReads;
  resolveA.resolve();
  await (await finished).finished();
  readB.resolve();
  await page.getByText("Reader B only").waitFor();
  assert.equal(producerReads, previousReads);
  assert.equal(readerReads, 1);
  // Non-Git subjects may use the same field name for a deployment artifact.
  inbox = [
    {
      execution_id: "producer",
      thread_id: "t",
      kind: "request",
      assignment: "role/reviewer",
      action_id: "deployment",
      version: 1,
      subject: {
        fields: [
          { name: "operation", kind: "string", value: "deployment.approve" },
          { name: "resource", kind: "string", value: "deploy-repo-1" },
          { name: "candidate", kind: "string", value: "image@sha256:abc" },
        ],
      },
    },
  ];
  await event(5);
  await page
    .getByText(/deployment · version 1/)
    .first()
    .waitFor();
  await page.getByRole("button", { name: /^producer pipeline/i }).click();
  await page
    .getByText(/deployment · version 1/)
    .nth(1)
    .waitFor();
  assert.deepEqual(
    await button("Approve").evaluateAll((items) =>
      items.map((i) => i.disabled),
    ),
    [false, false],
  );
  if (narrow) await button("Close inspector").click();

  inbox = [];
  turns = [];
  delete thread.writer_execution_id;
  thread.selected_pipeline = "code";
  const settle = async (state) => {
    thread.state = state;
    thread.lifecycle_version++;
    const refreshed = page.waitForResponse("**/threads/t");
    await page.evaluate((s) => window.room("settled", { state: s }), state);
    await refreshed;
    await page.getByText(`Chat is read-only (${state}).`).waitFor();
    assert.equal(await text.count(), 0);
  };
  const continued = async (count, message) => {
    await page.waitForFunction((n) => window.roomCount === n, count);
    await page.evaluate(
      (body) =>
        window.room("frame", {
          id: "fresh",
          seq: 1,
          kind: "chat",
          author: "bob",
          body,
          ts: new Date().toISOString(),
        }),
      message,
    );
    await page.getByText(message).waitFor();
    await text.waitFor();
    assert.ok(await text.isEnabled());
  };
  await settle("settled");
  thread.state = "open";
  thread.lifecycle_version++;
  await page.evaluate(() =>
    window.publish({
      sequence: 6,
      type: "execution.queued",
      subject_id: "continued",
      data: { thread_id: "t" },
    }),
  );
  await continued(2, "External continuation");
  refusal = 0;
  for (const state of ["settled", "done"]) {
    await settle(state);
    await button("Build").click();
    await instruction.fill(`Continue ${state}`);
    if (state === "done") {
      await page.getByText(/Choose a different coding pipeline/).waitFor();
      assert.ok(await button("Submit Build").isDisabled());
      await page.getByLabel(/Coding pipeline/).selectOption("alternate");
    }
    const start = page.waitForRequest("**/threads/t/start");
    await button("Submit Build").click();
    const payload = (await start).postDataJSON();
    assert.equal(
      payload.input.pipeline_id,
      state === "done" ? "alternate" : undefined,
    );
    assert.equal(payload.input.expected_work_commit, c2);
    await continued(state === "done" ? 4 : 3, `New stage from ${state}`);
  }
  assert.ok(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  await page.setViewportSize({ width: 860, height: 760 });
  holdRead = true;
  configured = false;
  const late = page.waitForRequest("**/threads/t");
  await event(7);
  await late;
  inbox = [
    {
      execution_id: "legacy",
      thread_id: "other",
      kind: "request",
      assignment: "role/reviewer",
      action_id: "legacyGate",
      version: 1,
      subject,
      stale: true,
      stale_reason: `ref refs/heads/main on repo moved from expected_base ${base} to ${"b".repeat(40)}`,
      current_ref_commit: "b".repeat(40),
    },
  ];
  await page.locator('[title="other"]').first().click();
  release.resolve();
  await ack.first().check();
  assert.ok(await button("Approve").first().isEnabled());
  await button("Toggle inspector").click();
  await page.getByRole("tab", { name: "Runs" }).click();
  await ack.nth(1).check();
  assert.ok(await button("Approve").nth(1).isEnabled());
  await button("Close inspector").click();
  await button("Build").press("Enter");
  await instruction.waitFor();
  assert.equal(await instruction.inputValue(), "");
  await page.getByText(/No coding default/).waitFor();
  await instruction.fill("Continue");
  assert.ok(await button("Submit Build").isDisabled());
  assert.ok(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  );
  await button("New thread").click();
  await page.locator("#new-task-title").fill("Conversation");
  await button("Create Thread").click();
  await page.getByRole("dialog").waitFor({ state: "detached" });
  assert.equal(writes.at(-1).path, "projects/p/threads");
  await button("New thread").click();
  const dialog = page.getByRole("dialog");
  await dialog.locator("#new-task-title").fill("New cart");
  await dialog.getByLabel("Build on creation").check();
  await dialog.getByLabel(/Coding pipeline/).selectOption("code");
  await dialog.getByLabel("Build instruction").fill("Fix cart");
  const firstCreate = page.waitForRequest("**/threads/create-and-start");
  await button("Create & Build").click();
  const firstPayload = (await firstCreate).postDataJSON();
  const toggle = dialog.getByLabel("Build on creation");
  assert.ok(await toggle.isDisabled());
  assert.ok(await button("Create & Build").isDisabled());
  createResponse.resolve();
  await dialog.getByRole("alert").waitFor();
  await toggle.uncheck();
  await toggle.check();
  assert.equal(
    await dialog.getByLabel("Build instruction").inputValue(),
    "Fix cart",
  );
  await button("Create & Build").click();
  await dialog.waitFor({ state: "detached" });
  assert.equal(receipts.size, 1);
  assert.deepEqual(writes.at(-1).data, firstPayload);
  assert.equal(writes.at(-1).path, "projects/p/threads/create-and-start");
  assert.equal(writes.at(-1).data.input.pipeline_id, "code");
  assert.equal(writes.at(-1).data.input.intent, "build");
  assert.deepEqual(failures, []);
  console.log(
    `Desktop continuity passed (${narrow ? "860" : "1440 → 860"}): keyboard, Discuss, Explore x2, stop, retry, drift, supersession, reconnect, C2, Git and deployment reviews, run switch, reopening and create replay.`,
  );
} catch (error) {
  console.error(
    failures,
    (await page.locator("body").innerText()).slice(-1600),
  );
  throw error;
} finally {
  await browser.close();
}
