import assert from "node:assert/strict";
import test from "node:test";
import type { ThreadFrame } from "@kodema/sdk";
import {
  decodeKvContent,
  extractKvRefsFromFrames,
  isUnifiedDiff,
  parseKvUri,
} from "../src/features/inspector/kvUtils.js";

test("parseKvUri converts kv://sha256:... to API key kv:sha256:...", () => {
  const digest =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
  const parsed = parseKvUri(`kv://sha256:${digest}`);
  assert.ok(parsed);
  assert.equal(parsed.uri, `kv://sha256:${digest}`);
  assert.equal(parsed.apiKey, `kv:sha256:${digest}`);
  assert.equal(parsed.algorithm, "sha256");
  assert.equal(parsed.digest, digest);
  assert.equal(parsed.shortLabel, "sha256:0123456789ab…");
});

test("parseKvUri accepts already-normalized kv: and bare algorithm:digest forms", () => {
  const fromApiKey = parseKvUri("kv:sha256:deadbeef");
  assert.ok(fromApiKey);
  assert.equal(fromApiKey.uri, "kv://sha256:deadbeef");
  assert.equal(fromApiKey.apiKey, "kv:sha256:deadbeef");

  const fromBare = parseKvUri("sha256:cafe1234");
  assert.ok(fromBare);
  assert.equal(fromBare.uri, "kv://sha256:cafe1234");
  assert.equal(fromBare.apiKey, "kv:sha256:cafe1234");

  const fromArchivePrefix = parseKvUri(
    "thread-archive:kv://sha256:e15312767425d1da",
  );
  assert.ok(fromArchivePrefix);
  assert.equal(fromArchivePrefix.uri, "kv://sha256:e15312767425d1da");
  assert.equal(fromArchivePrefix.apiKey, "kv:sha256:e15312767425d1da");

  assert.equal(parseKvUri("   "), null);
  assert.equal(parseKvUri("https://example.com"), null);
});

test("extractKvRefsFromFrames deduplicates refs from frame.refs and inline body", () => {
  const frames: ThreadFrame[] = [
    {
      id: "f1",
      seq: 1,
      ts: "2026-12-09T12:00:00Z",
      author: "agent-1",
      kind: "diff",
      body: "Uploaded patch at kv://sha256:aaaa1111 and log kv://sha256:bbbb2222",
      refs: ["kv://sha256:aaaa1111", "https://not-a-kv-ref.example"],
    },
    {
      id: "f2",
      seq: 2,
      ts: "2026-12-09T12:01:00Z",
      author: "ci-bot",
      kind: "ci",
      refs: ["kv://sha256:bbbb2222", "kv://sha256:cccc3333"],
    },
  ];

  const refs = extractKvRefsFromFrames(frames);
  assert.equal(refs.length, 3);
  assert.deepEqual(
    refs.map((r) => r.apiKey),
    ["kv:sha256:aaaa1111", "kv:sha256:bbbb2222", "kv:sha256:cccc3333"],
  );
  assert.equal(refs[0]?.sourceFrameKind, "diff");
  assert.equal(refs[2]?.sourceFrameKind, "ci");
});

test("decodeKvContent prefers text and falls back to UTF-8 base64 decoding", () => {
  assert.equal(
    decodeKvContent({
      key: "kv:sha256:1",
      project_id: "p1",
      content_type: "text/plain",
      created_at: "2026-12-09T00:00:00Z",
      created_by: "agent",
      size_bytes: 5,
      text: "hello",
      data_base64: Buffer.from("ignored").toString("base64"),
    }),
    "hello",
  );

  assert.equal(
    decodeKvContent({
      key: "kv:sha256:2",
      project_id: "p1",
      content_type: "text/x-diff",
      created_at: "2026-12-09T00:00:00Z",
      created_by: "agent",
      size_bytes: 14,
      data_base64: Buffer.from("+added line ✓\n", "utf8").toString("base64"),
    }),
    "+added line ✓\n",
  );
});

test("isUnifiedDiff detects diff content by headers or content-type", () => {
  assert.equal(
    isUnifiedDiff("--- a/main.go\n+++ b/main.go\n@@ -1,2 +1,2 @@\n-old\n+new"),
    true,
  );
  assert.equal(isUnifiedDiff("plain text", "text/x-patch"), true);
  assert.equal(isUnifiedDiff('{"ok": true}', "application/json"), false);
});
