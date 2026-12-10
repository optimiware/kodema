import assert from "node:assert/strict";
import test from "node:test";
import {
  buildThreadPublishInput,
  detectMentionTrigger,
  detectSlashTrigger,
  extractMentions,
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
