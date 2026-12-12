import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";
import {
  assertHttpUrl,
  isAllowedRendererUrl,
  isTokenAllowedForOrigin,
  normalizeOrigin,
  resolveDevServerUrl,
  timingSafeEqualStrings,
  validateAndReadCAFile,
  verifyIdTokenClaims,
  writeFileAtomicPrivate,
} from "../electron/security.js";

function makeFakeJwt(payload: Record<string, unknown>): string {
  const header = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  return `${header}.${body}.signature`;
}

test("assertHttpUrl validates scheme, loopback-only HTTP, credentials, and control chars", () => {
  assert.equal(
    assertHttpUrl("https://kodema.example.com:8443/api", {
      allowHttpLoopbackOnly: true,
    }).origin,
    "https://kodema.example.com:8443",
  );
  assert.equal(
    assertHttpUrl("http://127.0.0.1:8443", { allowHttpLoopbackOnly: true })
      .origin,
    "http://127.0.0.1:8443",
  );
  assert.equal(
    assertHttpUrl("http://[::1]:8443", { allowHttpLoopbackOnly: true }).origin,
    "http://[::1]:8443",
  );
  assert.equal(
    assertHttpUrl("http://localhost:8443", { allowHttpLoopbackOnly: true })
      .origin,
    "http://localhost:8443",
  );

  // Reject non-loopback plain HTTP when allowHttpLoopbackOnly is true
  assert.throws(
    () =>
      assertHttpUrl("http://example.com:8443", { allowHttpLoopbackOnly: true }),
    TypeError,
  );

  // Allow plain HTTP when allowHttpLoopbackOnly is false (e.g. external docs link)
  assert.equal(
    assertHttpUrl("http://example.com", { allowHttpLoopbackOnly: false }).origin,
    "http://example.com",
  );

  // Always reject dangerous schemes, credentials, whitespace, and backslashes
  for (const bad of [
    "",
    "javascript:alert(1)",
    "file:///etc/passwd",
    "data:text/html,hi",
    "https://user:pass@kodema.example.com",
    "https://kodema.example.com/foo\r\nbar",
    "https://kodema.example.com\\evil",
  ]) {
    assert.throws(() => assertHttpUrl(bad), TypeError, `expected reject: ${bad}`);
  }
});

test("isAllowedRendererUrl strictly pins dev origin and packaged prod index.html", () => {
  const prodIndex = path.resolve("/opt/kodema/dist/renderer/index.html");
  const devCfg = {
    devServerUrl: "http://127.0.0.1:5173",
    prodIndexFilePath: prodIndex,
  };
  const prodCfg = {
    prodIndexFilePath: prodIndex,
  };

  assert.equal(isAllowedRendererUrl("http://127.0.0.1:5173/", devCfg), true);
  assert.equal(isAllowedRendererUrl("http://127.0.0.1:5173/index.html", devCfg), true);
  assert.equal(isAllowedRendererUrl("http://127.0.0.1:9999/", devCfg), false);
  assert.equal(isAllowedRendererUrl("https://evil.example/", devCfg), false);

  const exactFileUrl = pathToFileURL(prodIndex).toString();
  const siblingFileUrl = pathToFileURL(
    path.resolve("/opt/kodema/dist/renderer/other.html"),
  ).toString();
  assert.equal(isAllowedRendererUrl(exactFileUrl, prodCfg), true);
  assert.equal(isAllowedRendererUrl(siblingFileUrl, prodCfg), false);
  assert.equal(isAllowedRendererUrl("https://127.0.0.1:5173/", prodCfg), false);

  // Packaged asar path with spaces and case-insensitive Windows drive/path comparison
  const asarIndex = path.resolve(
    "/opt/Kodema App/resources/app.asar/dist/renderer/index.html",
  );
  const asarCfg = { prodIndexFilePath: asarIndex };
  assert.equal(
    isAllowedRendererUrl(pathToFileURL(asarIndex).toString(), asarCfg),
    true,
  );
  assert.equal(
    isAllowedRendererUrl(
      pathToFileURL(asarIndex.toUpperCase()).toString(),
      { prodIndexFilePath: asarIndex, platform: "win32" },
    ),
    true,
  );
  assert.equal(
    isAllowedRendererUrl(
      pathToFileURL(asarIndex.toUpperCase()).toString(),
      { prodIndexFilePath: asarIndex, platform: "linux" },
    ),
    false,
  );
});

test("resolveDevServerUrl ignores VITE_DEV_SERVER_URL when packaged", () => {
  assert.equal(
    resolveDevServerUrl(false, " http://127.0.0.1:5173 "),
    "http://127.0.0.1:5173",
  );
  assert.equal(resolveDevServerUrl(false, "   "), undefined);
  assert.equal(
    resolveDevServerUrl(true, "http://127.0.0.1:5173"),
    undefined,
  );
});

test("origin-scoped token helpers prevent cross-server token reuse", () => {
  const originA = normalizeOrigin("https://127.0.0.1:8443/api");
  const originB = normalizeOrigin("https://other.example:8443");
  assert.equal(originA, "https://127.0.0.1:8443");
  assert.equal(isTokenAllowedForOrigin(originA, originA!), true);
  assert.equal(isTokenAllowedForOrigin(originA, originB!), false);
  assert.equal(isTokenAllowedForOrigin(null, originA!), false);
});

test("timingSafeEqualStrings compares equal and unequal strings safely", () => {
  assert.equal(timingSafeEqualStrings("abc123", "abc123"), true);
  assert.equal(timingSafeEqualStrings("abc123", "abc124"), false);
  assert.equal(timingSafeEqualStrings("short", "much-longer"), false);
});

test("verifyIdTokenClaims validates iss, aud/azp, nonce, and exp", () => {
  const nowMs = Date.UTC(2026, 11, 10, 12, 0, 0);
  const validExp = Math.floor(nowMs / 1000) + 300;

  const validSingleAud = makeFakeJwt({
    iss: "https://idp.example",
    aud: "kodema-desktop",
    nonce: "nonce_abc",
    exp: validExp,
  });
  assert.doesNotThrow(() =>
    verifyIdTokenClaims(validSingleAud, {
      issuer: "https://idp.example",
      clientId: "kodema-desktop",
      nonce: "nonce_abc",
      nowMs,
    }),
  );

  const validMultiAud = makeFakeJwt({
    iss: "https://idp.example",
    aud: ["kodema-desktop", "other-api"],
    azp: "kodema-desktop",
    nonce: "nonce_abc",
    exp: validExp,
  });
  assert.doesNotThrow(() =>
    verifyIdTokenClaims(validMultiAud, {
      issuer: "https://idp.example",
      clientId: "kodema-desktop",
      nonce: "nonce_abc",
      nowMs,
    }),
  );

  // Wrong nonce
  assert.throws(
    () =>
      verifyIdTokenClaims(validSingleAud, {
        issuer: "https://idp.example",
        clientId: "kodema-desktop",
        nonce: "wrong_nonce",
        nowMs,
      }),
    /nonce/,
  );

  // Wrong issuer
  assert.throws(
    () =>
      verifyIdTokenClaims(validSingleAud, {
        issuer: "https://evil-idp.example",
        clientId: "kodema-desktop",
        nonce: "nonce_abc",
        nowMs,
      }),
    /issuer/,
  );

  // Multi-aud missing matching azp
  const badMultiAud = makeFakeJwt({
    iss: "https://idp.example",
    aud: ["kodema-desktop", "other-api"],
    azp: "other-client",
    nonce: "nonce_abc",
    exp: validExp,
  });
  assert.throws(
    () =>
      verifyIdTokenClaims(badMultiAud, {
        issuer: "https://idp.example",
        clientId: "kodema-desktop",
        nonce: "nonce_abc",
        nowMs,
      }),
    /azp/,
  );

  // Expired id_token
  const expired = makeFakeJwt({
    iss: "https://idp.example",
    aud: "kodema-desktop",
    nonce: "nonce_abc",
    exp: Math.floor(nowMs / 1000) - 120,
  });
  assert.throws(
    () =>
      verifyIdTokenClaims(expired, {
        issuer: "https://idp.example",
        clientId: "kodema-desktop",
        nonce: "nonce_abc",
        nowMs,
      }),
    /expired/,
  );
});

test("validateAndReadCAFile enforces extension/file checks and sanitizes errors", () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "kodema-ca-test-"));
  try {
    // Reject non-cert extension without touching filesystem
    const badExt = validateAndReadCAFile("/etc/passwd");
    assert.equal(badExt.ok, false);
    assert.ok(!badExt.error.includes("/etc/passwd"));

    // Reject missing .pem file with sanitized message (no ENOENT or path leak)
    const missingPath = path.join(tmpDir, "missing-secret-name.pem");
    const missingRes = validateAndReadCAFile(missingPath);
    assert.equal(missingRes.ok, false);
    assert.ok(!missingRes.error.includes("ENOENT"));
    assert.ok(!missingRes.error.includes("missing-secret-name"));

    // Reject directory ending in .pem
    const dirPath = path.join(tmpDir, "dir.pem");
    fs.mkdirSync(dirPath);
    const dirRes = validateAndReadCAFile(dirPath);
    assert.equal(dirRes.ok, false);

    // Reject non-PEM contents in .pem file
    const bogusPath = path.join(tmpDir, "bogus.pem");
    fs.writeFileSync(bogusPath, "not a certificate\n");
    const bogusRes = validateAndReadCAFile(bogusPath);
    assert.equal(bogusRes.ok, false);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test("writeFileAtomicPrivate writes content atomically with 0600 permissions", () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "kodema-state-test-"));
  try {
    const target = path.join(tmpDir, "nested", "state.json");
    writeFileAtomicPrivate(target, '{"ok":true}\n');
    assert.equal(fs.readFileSync(target, "utf8"), '{"ok":true}\n');
    if (process.platform !== "win32") {
      const mode = fs.statSync(target).mode & 0o777;
      assert.equal(mode, 0o600);
    }
    const leftovers = fs
      .readdirSync(path.dirname(target))
      .filter((f) => f.endsWith(".tmp"));
    assert.deepEqual(leftovers, []);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
