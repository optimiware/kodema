import assert from "node:assert/strict";
import test from "node:test";
import { KodemaClient } from "@kodema/sdk";
import {
  BuildAttempt,
  resolveRequestAction,
} from "../src/features/thread/threadActions.js";
import {
  SLASH_COMMANDS,
  STANDARD_ROLE_MENTIONS,
  buildThreadPublishInput,
  classifyMentionHandle,
  conversationSubmission,
  deriveComposerStrip,
  detectMentionTrigger,
  detectSlashTrigger,
  extractMentions,
  filterAgentServiceHandles,
  groupMentionOptions,
  isAgentCapableService,
  parseComposerInput,
} from "../src/features/composer/composerHelpers.js";

test("only deliberate Explore includes structured agent invocations", () => {
  const prompt = "@service/a @service/b implement Build";
  assert.deepEqual(
    buildThreadPublishInput("id", conversationSubmission(prompt, false)!),
    {
      id: "id",
      kind: "chat",
      body: prompt,
    },
  );
  assert.deepEqual(conversationSubmission(`/plan ${prompt}`, true), {
    kind: "prompt",
    body: prompt,
    mentions: ["service/a", "service/b"],
    meta: { mode: "plan", session: "fresh" },
  });
  for (const text of [
    "Build",
    `/fix ${prompt}`,
    `/ask ${prompt}`,
    `/implement ${prompt}`,
  ]) {
    assert.equal(conversationSubmission(text, true), null);
  }
});

test("SDK admission preserves exact intent, retry identity, guards and ordered references", async () => {
  const calls: {
    path: string;
    body: {
      idempotency_key: string;
      expected_version?: number;
      input: Record<string, unknown>;
    };
  }[] = [];
  const client = new KodemaClient({
    baseUrl: "https://example.test",
    fetch: async (input, init) => {
      const req = new Request(input, init);
      calls.push({ path: new URL(req.url).pathname, body: await req.json() });
      if (calls.length === 1 || calls.length === 3)
        throw new Error("response lost");
      return Response.json({
        operation: "thread.start",
        body: { execution_id: "e", thread_id: "t" },
      });
    },
  });
  const attempt = new BuildAttempt();
  const draft = {
    instruction: "  Continue ✓\n",
    references: ["a", "b", "a"].map((c) => `kv:sha256:${c.repeat(64)}`),
  };
  const create = {
    project_id: "p",
    title: "Cart",
    description: "",
    parent_id: "parent",
  };
  await assert.rejects(attempt.submit(client, { create }, draft));
  await attempt.submit(client, { create }, draft);
  assert.deepEqual(calls[0], calls[1]);
  assert.equal(calls[0]!.path, "/api/v1/projects/p/threads/create-and-start");
  assert.equal(calls[0]!.body.expected_version, undefined);
  assert.deepEqual(calls[0]!.body.input, {
    ...create,
    ...draft,
    intent: "build",
    expected_work_revision: 0,
    expected_work_commit: "",
  });
  const thread = {
    thread_id: "t",
    title: "Cart",
    state: "open",
    content_version: 1,
    lifecycle_version: 5,
    initiator: "a",
    selected_pipeline: "generic",
    work_commit: "1".repeat(40),
    work_revision: 1,
  };
  await assert.rejects(attempt.submit(client, { thread }, draft));
  await attempt.submit(
    client,
    { thread: { ...thread, lifecycle_version: 6, work_revision: 3 } },
    draft,
  );
  assert.notEqual(
    calls[2]!.body.idempotency_key,
    calls[3]!.body.idempotency_key,
  );
  assert.equal(calls[3]!.path, "/api/v1/threads/t/start");
  assert.equal(calls[3]!.body.expected_version, 6);
  assert.equal(calls[3]!.body.input.expected_work_revision, 3);
  assert.equal(calls[3]!.body.input.pipeline_id, undefined);
  await attempt.submit(
    client,
    { thread, supersede: true },
    { ...draft, pipeline_id: "other" },
  );
  assert.equal(calls[4]!.path, "/api/v1/threads/t/restart");
  assert.deepEqual(calls[4]!.body.input, {
    ...draft,
    thread_id: "t",
    intent: "build",
    pipeline_id: "other",
    expected_work_revision: 1,
    expected_work_commit: thread.work_commit,
  });
  for (const decision of ["pass", "revise", "fail"] as const) {
    await resolveRequestAction(client, {
      executionId: "e",
      actionId: "a",
      expectedActionVersion: 7,
      decision,
      allowStale: true,
    });
    assert.deepEqual(calls.at(-1)!.body.input, {
      decision,
      expected_action_version: 7,
      ...(decision === "pass" && { allow_stale: true }),
    });
  }
});

test("parseComposerInput parses chat, /chat, /steer, /pause and extracts unique @mentions", () => {
  assert.equal(parseComposerInput("   "), null);
  assert.equal(parseComposerInput("/steer   "), null);

  const plain = parseComposerInput("Hey @agent and @reviewer, check @agent!");
  assert.ok(plain);
  assert.equal(plain.kind, "chat");
  assert.deepEqual(plain.mentions, ["agent", "reviewer"]);
  assert.equal(plain.meta, undefined);

  const steer = parseComposerInput("/steer @agent focus on unit tests");
  assert.ok(steer);
  assert.equal(steer.kind, "prompt");
  assert.equal(steer.body, "@agent focus on unit tests");
  assert.deepEqual(steer.mentions, ["agent"]);
  assert.deepEqual(steer.meta, { intent: "steer" });

  const pauseDefault = parseComposerInput("/pause");
  assert.ok(pauseDefault);
  assert.equal(pauseDefault.kind, "prompt");
  assert.deepEqual(pauseDefault.meta, { intent: "pause" });
  assert.ok(pauseDefault.body.length > 0);

  const chatSlash = parseComposerInput("/chat looks good to merge");
  assert.ok(chatSlash);
  assert.equal(chatSlash.kind, "chat");
  assert.equal(chatSlash.body, "looks good to merge");
});

test("buildThreadPublishInput enforces #148 strict schema (no author or ts fields)", () => {
  const parsed = parseComposerInput("/steer @engineer fix lint");
  assert.ok(parsed);
  const payload = buildThreadPublishInput("frm_test_123", parsed);
  assert.equal(payload.id, "frm_test_123");
  assert.equal(payload.kind, "prompt");
  assert.deepEqual(payload.mentions, ["engineer"]);
  assert.deepEqual(payload.meta, { intent: "steer" });
  assert.equal("author" in payload, false);
  assert.equal("ts" in payload, false);
});

test("detectMentionTrigger and detectSlashTrigger match active cursor tokens", () => {
  const m1 = detectMentionTrigger("hello @ag", 9);
  assert.deepEqual(m1, { query: "ag", startIndex: 6, endIndex: 9 });

  const m2 = detectMentionTrigger("email user@example.com", 22);
  assert.equal(m2, null);

  assert.equal(detectSlashTrigger("/st", 3), "/st");
  assert.equal(detectSlashTrigger("hello /st", 9), null);
  assert.deepEqual(extractMentions("@one (@two) email@skip.io"), ["one", "two"]);
});

test("mentions and mention triggers preserve slash-qualified @service/<id> and @human/<id>", () => {
  const parsed = parseComposerInput("Ping @service/opencode-pomodoro and @human/alice");
  assert.ok(parsed);
  assert.deepEqual(parsed.mentions, ["service/opencode-pomodoro", "human/alice"]);

  const trigger = detectMentionTrigger("hey @service/open", 17);
  assert.deepEqual(trigger, { query: "service/open", startIndex: 4, endIndex: 17 });
});

test("parseComposerInput handles /plan, /implement, /fix mode prompts and /ask @assignee <question>", () => {
  const expectedCommands = [
    "/chat",
    "/plan",
    "/implement",
    "/fix",
    "/ask",
    "/steer",
    "/pause",
  ];
  assert.deepEqual(
    SLASH_COMMANDS.map((c) => c.command),
    expectedCommands,
  );
  assert.equal(
    SLASH_COMMANDS.find((c) => c.command === "/steer")?.activeRunOnly,
    true,
  );
  assert.equal(
    SLASH_COMMANDS.find((c) => c.command === "/pause")?.activeRunOnly,
    true,
  );

  // Incomplete slash commands return null
  assert.equal(parseComposerInput("/plan"), null);
  assert.equal(parseComposerInput("/implement   "), null);
  assert.equal(parseComposerInput("/fix"), null);
  assert.equal(parseComposerInput("/ask"), null);
  assert.equal(parseComposerInput("/ask @role/reviewer"), null);
  assert.equal(parseComposerInput("/ask @role/reviewer   "), null);

  // /plan, /implement, /fix -> prompt with meta.mode
  const plan = parseComposerInput("/plan @service/opencode design the retry queue");
  assert.ok(plan);
  assert.equal(plan.kind, "prompt");
  assert.equal(plan.body, "@service/opencode design the retry queue");
  assert.deepEqual(plan.mentions, ["service/opencode"]);
  assert.deepEqual(plan.meta, { mode: "plan" });

  const impl = parseComposerInput("/implement add unit tests");
  assert.ok(impl);
  assert.equal(impl.kind, "prompt");
  assert.equal(impl.body, "add unit tests");
  assert.deepEqual(impl.meta, { mode: "implement" });

  const fix = parseComposerInput("/fix @service/opencode resolve null deref");
  assert.ok(fix);
  assert.equal(fix.kind, "prompt");
  assert.equal(fix.body, "@service/opencode resolve null deref");
  assert.deepEqual(fix.meta, { mode: "fix" });

  // /ask @assignee <question>
  const ask = parseComposerInput("/ask @role/reviewer Should we cut the release branch?");
  assert.ok(ask);
  assert.deepEqual(ask.ask, {
    assignment: "role/reviewer",
    question: "Should we cut the release branch?",
  });
  assert.deepEqual(ask.mentions, ["role/reviewer"]);

  // /ask without leading @ also works
  const askBare = parseComposerInput("/ask service/opencode Which DB schema?");
  assert.ok(askBare);
  assert.deepEqual(askBare.ask, {
    assignment: "service/opencode",
    question: "Which DB schema?",
  });
});

test("groupMentionOptions classifies and groups candidates into Agents, People, and Roles with deduplication and filtering", () => {
  assert.equal(classifyMentionHandle("service/opencode"), "agents");
  assert.equal(classifyMentionHandle("role/reviewer"), "roles");
  assert.equal(classifyMentionHandle("human/alice"), "people");
  assert.deepEqual(STANDARD_ROLE_MENTIONS, [
    "role/reviewer",
    "role/operator",
    "role/engineer",
  ]);

  const groups = groupMentionOptions(
    [
      "human/alice",
      "service/opencode",
      "role/reviewer",
      "service/opencode", // duplicate
      { handle: "human/oidc-1234567890abcdef", label: "oidc-12345678", category: "people" },
      "role/operator",
    ],
    "",
  );

  assert.deepEqual(
    groups.map((g) => [g.title, g.options.map((o) => o.handle)]),
    [
      ["Agents", ["service/opencode"]],
      ["People", ["human/alice", "human/oidc-1234567890abcdef"]],
      ["Roles", ["role/reviewer", "role/operator"]],
    ],
  );

  // Query filters across handle and display label and drops empty groups
  const filtered = groupMentionOptions(
    [
      "service/opencode",
      { handle: "human/oidc-1234567890abcdef", label: "oidc-12345678", category: "people" },
      "role/reviewer",
    ],
    "rev",
  );
  assert.deepEqual(
    filtered.map((g) => [g.title, g.options.map((o) => o.handle)]),
    [["Roles", ["role/reviewer"]]],
  );
});

test("filterAgentServiceHandles keeps only enabled services with the agent capability", () => {
  const services = [
    { service_id: "opencode", state: "enabled", capabilities: ["agent", "code"] },
    { service_id: "git", state: "enabled", capabilities: ["git"] },
    { service_id: "engineer", state: "enabled", capabilities: [] },
    { service_id: "ci-runner", state: "enabled" },
    { service_id: "retired-agent", state: "disabled", capabilities: ["agent"] },
    { service_id: "reviewer-bot", state: "enabled", capabilities: ["agent"] },
  ];

  assert.equal(isAgentCapableService(services[0]!), true);
  assert.equal(isAgentCapableService(services[1]!), false);
  assert.equal(isAgentCapableService(services[2]!), false);
  assert.equal(isAgentCapableService(services[3]!), false);
  assert.equal(isAgentCapableService(services[4]!), false);

  assert.deepEqual(filterAgentServiceHandles(services), [
    "service/opencode",
    "service/reviewer-bot",
  ]);
});

test("deriveComposerStrip separates active agent turns, waiting approval gates, non-agent pipelines, and idle RBAC", () => {
  const base = {
    isArchived: false,
    effectiveState: "open",
    activeTurnCount: 0,
    runningTurnCount: 0,
    activeAgentPresenceCount: 0,
    liveAgentStreamCount: 0,
    activeAgentLabel: "agent",
    isWaitingGate: false,
    isCurrentExecutionActive: false,
    lastRunFailed: false,
    canQuickRun: true,
  };

  // Non-agent container pipeline running must NOT look like an active agent run
  const pipelineOnly = deriveComposerStrip({
    ...base,
    isCurrentExecutionActive: true,
    pipelineName: "qa-protected-review",
    activePipelineStep: "container",
  });
  assert.equal(pipelineOnly.hasActiveAgentTurn, false);
  assert.equal(pipelineOnly.activeRun, null);
  assert.equal(pipelineOnly.waitingGate, null);
  assert.equal(pipelineOnly.idleRun, null);
  assert.deepEqual(pipelineOnly.pipelineRun, {
    pipelineName: "qa-protected-review",
    activeStep: "container",
  });

  // Pipeline paused on human approval gate shows waitingGate (no activeRun / Steer / Pause)
  const waitingGate = deriveComposerStrip({
    ...base,
    isCurrentExecutionActive: true,
    isWaitingGate: true,
    waitingAssignment: "role/reviewer",
    waitingActionName: "review",
  });
  assert.equal(waitingGate.hasActiveAgentTurn, false);
  assert.equal(waitingGate.activeRun, null);
  assert.equal(waitingGate.pipelineRun, null);
  assert.equal(waitingGate.idleRun, null);
  assert.deepEqual(waitingGate.waitingGate, {
    assignment: "role/reviewer",
    actionName: "review",
  });

  // Active running agent turn enables activeRun + canPause + activeRunOnly slash commands
  const runningAgent = deriveComposerStrip({
    ...base,
    activeTurnCount: 1,
    runningTurnCount: 1,
    activeAgentLabel: "opencode",
    activeAgentMode: "plan",
  });
  assert.equal(runningAgent.hasActiveAgentTurn, true);
  assert.deepEqual(runningAgent.activeRun, {
    agentLabel: "opencode",
    mode: "plan",
    canPause: true,
  });
  assert.equal(runningAgent.waitingGate, null);
  assert.equal(runningAgent.pipelineRun, null);

  // Queued-only agent turn (no running turn, no agent presence) omits Pause
  const queuedAgent = deriveComposerStrip({
    ...base,
    activeTurnCount: 1,
    runningTurnCount: 0,
    activeAgentLabel: "opencode",
  });
  assert.equal(queuedAgent.hasActiveAgentTurn, true);
  assert.deepEqual(queuedAgent.activeRun, {
    agentLabel: "opencode",
    canPause: false,
  });

  // Idle open thread respects RBAC canQuickRun and lastRunFailed
  const idleReadonly = deriveComposerStrip({
    ...base,
    lastRunFailed: false,
    canQuickRun: false,
  });
  assert.equal(idleReadonly.hasActiveAgentTurn, false);
  assert.deepEqual(idleReadonly.idleRun, {
    lastRunFailed: false,
    canQuickRun: false,
  });

  // Archived thread suppresses all strips
  const archived = deriveComposerStrip({
    ...base,
    isArchived: true,
    activeTurnCount: 1,
    runningTurnCount: 1,
    isCurrentExecutionActive: true,
  });
  assert.deepEqual(archived, {
    hasActiveAgentTurn: false,
    activeRun: null,
    waitingGate: null,
    pipelineRun: null,
    idleRun: null,
  });

  // Waiting question thread (non-open, no active execution/agent/gate) suppresses idle strip
  const waitingQuestion = deriveComposerStrip({
    ...base,
    effectiveState: "waiting",
  });
  assert.equal(waitingQuestion.idleRun, null);
  assert.equal(waitingQuestion.activeRun, null);
  assert.equal(waitingQuestion.waitingGate, null);
  assert.equal(waitingQuestion.pipelineRun, null);
});
