import assert from "node:assert/strict";
import test from "node:test";
import {
  SLASH_COMMANDS,
  STANDARD_ROLE_MENTIONS,
  buildThreadPublishInput,
  classifyMentionHandle,
  detectMentionTrigger,
  detectSlashTrigger,
  extractMentions,
  groupMentionOptions,
  parseComposerInput,
} from "../src/features/composer/composerHelpers.js";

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
