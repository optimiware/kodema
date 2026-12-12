import assert from "node:assert/strict";
import test from "node:test";
import type { ThreadFrame } from "@kodema/sdk";
import {
  decodeKvContent,
  extractKvRefsFromFrames,
  isUnifiedDiff,
  parseKvUri,
} from "../src/features/inspector/kvUtils.js";

const DIGEST_A =
  "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const DIGEST_B = "a".repeat(64);
const DIGEST_C = "b".repeat(64);
const DIGEST_D = "c".repeat(64);

test("parseKvUri converts kv://sha256:... to API key kv:sha256:...", () => {
  const parsed = parseKvUri(`kv://sha256:${DIGEST_A}`);
  assert.ok(parsed);
  assert.equal(parsed.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(parsed.apiKey, `kv:sha256:${DIGEST_A}`);
  assert.equal(parsed.algorithm, "sha256");
  assert.equal(parsed.digest, DIGEST_A);
  assert.equal(parsed.shortLabel, "sha256:0123456789ab…");
});

test("parseKvUri accepts kv:, bare sha256:, archive prefix, and normalizes double-prefixed kv://kv:sha256:...", () => {
  const fromApiKey = parseKvUri(`kv:sha256:${DIGEST_A}`);
  assert.ok(fromApiKey);
  assert.equal(fromApiKey.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(fromApiKey.apiKey, `kv:sha256:${DIGEST_A}`);

  const fromBare = parseKvUri(`sha256:${DIGEST_A}`);
  assert.ok(fromBare);
  assert.equal(fromBare.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(fromBare.apiKey, `kv:sha256:${DIGEST_A}`);

  const fromDoublePrefixed = parseKvUri(`kv://kv:sha256:${DIGEST_A}`);
  assert.ok(fromDoublePrefixed);
  assert.equal(fromDoublePrefixed.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(fromDoublePrefixed.apiKey, `kv:sha256:${DIGEST_A}`);

  const fromArchivePrefix = parseKvUri(`thread-archive:kv://sha256:${DIGEST_A}`);
  assert.ok(fromArchivePrefix);
  assert.equal(fromArchivePrefix.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(fromArchivePrefix.apiKey, `kv:sha256:${DIGEST_A}`);

  const fromArchiveDoublePrefix = parseKvUri(
    `thread-archive:kv://kv:sha256:${DIGEST_A}`,
  );
  assert.ok(fromArchiveDoublePrefix);
  assert.equal(fromArchiveDoublePrefix.uri, `kv://sha256:${DIGEST_A}`);
  assert.equal(fromArchiveDoublePrefix.apiKey, `kv:sha256:${DIGEST_A}`);
});

test("parseKvUri rejects non-KV refs such as commit:, artifact:, short hex, and uppercase hex", () => {
  assert.equal(parseKvUri("   "), null);
  assert.equal(parseKvUri("https://example.com"), null);
  assert.equal(parseKvUri("commit:0123456789abcdef"), null);
  assert.equal(parseKvUri(`commit:${DIGEST_A}`), null);
  assert.equal(parseKvUri("artifact:build-output.tar.gz"), null);
  assert.equal(parseKvUri("git:def456"), null);
  assert.equal(parseKvUri("sha256:deadbeef"), null);
  assert.equal(parseKvUri(`kv://sha256:${"A".repeat(64)}`), null);
  assert.equal(parseKvUri(`kv://md5:${"a".repeat(32)}`), null);
});

test("extractKvRefsFromFrames deduplicates valid SHA-256 refs and ignores commit/artifact refs", () => {
  const frames: ThreadFrame[] = [
    {
      id: "f1",
      seq: 1,
      ts: "2026-12-09T12:00:00Z",
      author: "agent-1",
      kind: "diff",
      body: `Uploaded patch at kv://sha256:${DIGEST_B}, raw key kv:sha256:${DIGEST_A}, and log kv://kv:sha256:${DIGEST_C}`,
      refs: [
        `kv://sha256:${DIGEST_B}`,
        "commit:deadbeef1234",
        "artifact:test-report.xml",
        "https://not-a-kv-ref.example",
      ],
    },
    {
      id: "f2",
      seq: 2,
      ts: "2026-12-09T12:01:00Z",
      author: "ci-bot",
      kind: "ci",
      refs: [`kv://sha256:${DIGEST_C}`, `kv://sha256:${DIGEST_D}`],
    },
  ];

  const refs = extractKvRefsFromFrames(frames);
  assert.equal(refs.length, 4);
  assert.deepEqual(
    refs.map((r) => r.apiKey),
    [`kv:sha256:${DIGEST_B}`, `kv:sha256:${DIGEST_A}`, `kv:sha256:${DIGEST_C}`, `kv:sha256:${DIGEST_D}`],
  );
  assert.equal(refs[0]?.sourceFrameKind, "diff");
  assert.equal(refs[3]?.sourceFrameKind, "ci");
});

test("decodeKvContent prefers text and falls back to UTF-8 base64 decoding", () => {
  assert.equal(
    decodeKvContent({
      key: `kv:sha256:${DIGEST_A}`,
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
      key: `kv:sha256:${DIGEST_B}`,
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
