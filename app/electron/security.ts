import { randomBytes, timingSafeEqual, X509Certificate } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ALLOWED_CA_EXTENSIONS = new Set([".pem", ".crt", ".cer"]);
const DEFAULT_MAX_CA_FILE_BYTES = 1024 * 1024; // 1 MiB
const ID_TOKEN_CLOCK_SKEW_MS = 60 * 1000;

export interface AssertHttpUrlOptions {
  /**
   * When true, only `https:` is accepted except `http:` on loopback hosts
   * (`127.0.0.1`, `::1`, `localhost`). Defaults to `false` (accepts `https:` and `http:`).
   */
  allowHttpLoopbackOnly?: boolean;
}

export function isLoopbackHostname(hostname: string): boolean {
  const normalized = hostname.trim().toLowerCase();
  return (
    normalized === "127.0.0.1" ||
    normalized === "::1" ||
    normalized === "[::1]" ||
    normalized === "localhost"
  );
}

/**
 * Strictly validates that `rawUrl` is an HTTP(S) URL with no whitespace/control characters,
 * no embedded userinfo (`user:pass@`), and (when `allowHttpLoopbackOnly` is true) uses HTTPS
 * outside loopback hosts.
 */
export function assertHttpUrl(
  rawUrl: string,
  options: AssertHttpUrlOptions = {},
): URL {
  if (typeof rawUrl !== "string") {
    throw new TypeError("URL must be a string");
  }
  const trimmed = rawUrl.trim();
  if (trimmed.length === 0) {
    throw new TypeError("URL must not be empty");
  }
  if (/[\s\r\n\t\\]/.test(trimmed)) {
    throw new TypeError("URL must not contain whitespace, control characters, or backslashes");
  }

  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    throw new TypeError(`Invalid URL: ${trimmed}`);
  }

  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new TypeError(`Refusing non-HTTP URL scheme: ${parsed.protocol}`);
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw new TypeError("URL must not contain embedded credentials");
  }
  if (!parsed.hostname) {
    throw new TypeError("URL must specify a host");
  }
  if (
    options.allowHttpLoopbackOnly &&
    parsed.protocol === "http:" &&
    !isLoopbackHostname(parsed.hostname)
  ) {
    throw new TypeError(
      `Plain HTTP URLs are only permitted on loopback hosts (got ${parsed.hostname})`,
    );
  }
  return parsed;
}

export function normalizeOrigin(rawUrl: string | undefined): string | null {
  if (!rawUrl || rawUrl.trim().length === 0) {
    return null;
  }
  try {
    return new URL(rawUrl.trim()).origin;
  } catch {
    return null;
  }
}

export function isTokenAllowedForOrigin(
  tokenOrigin: string | null | undefined,
  targetOrigin: string,
): boolean {
  if (!tokenOrigin || !targetOrigin) {
    return false;
  }
  return tokenOrigin === targetOrigin;
}

export interface AllowedRendererConfig {
  devServerUrl?: string;
  prodIndexFilePath: string;
  platform?: NodeJS.Platform;
}

/**
 * Returns the Vite dev server URL only when running unpackaged in development.
 * Packaged desktop builds must never honor `VITE_DEV_SERVER_URL`.
 */
export function resolveDevServerUrl(
  isPackaged: boolean,
  rawDevServerUrl: string | undefined,
): string | undefined {
  if (isPackaged) {
    return undefined;
  }
  const trimmed = rawDevServerUrl?.trim();
  return trimmed && trimmed.length > 0 ? trimmed : undefined;
}

/**
 * Checks whether a navigation/redirect/IPC-sender URL strictly matches the Electron
 * main window's allowed renderer origin (dev Vite server origin in dev mode, or the
 * exact packaged `dist/renderer/index.html` file in production mode).
 */
export function isAllowedRendererUrl(
  targetUrl: string,
  allowed: AllowedRendererConfig,
): boolean {
  if (!targetUrl) {
    return false;
  }
  let parsed: URL;
  try {
    parsed = new URL(targetUrl);
  } catch {
    return false;
  }

  if (allowed.devServerUrl) {
    try {
      const devOrigin = new URL(allowed.devServerUrl).origin;
      return parsed.origin === devOrigin;
    } catch {
      return false;
    }
  }

  if (parsed.protocol !== "file:") {
    return false;
  }
  try {
    const platform = allowed.platform ?? process.platform;
    const targetPath = path.resolve(fileURLToPath(parsed));
    const expectedPath = path.resolve(allowed.prodIndexFilePath);
    if (platform === "win32") {
      return targetPath.toLowerCase() === expectedPath.toLowerCase();
    }
    return targetPath === expectedPath;
  } catch {
    return false;
  }
}

/**
 * Constant-time UTF-8 string comparison using `crypto.timingSafeEqual`.
 */
export function timingSafeEqualStrings(a: string, b: string): boolean {
  const bufA = Buffer.from(a, "utf8");
  const bufB = Buffer.from(b, "utf8");
  if (bufA.length !== bufB.length) {
    return false;
  }
  return timingSafeEqual(bufA, bufB);
}

export interface ExpectedIdTokenClaims {
  nonce: string;
  issuer: string;
  clientId: string;
  nowMs?: number;
}

function decodeBase64UrlJson(segment: string): Record<string, unknown> {
  const padded = segment
    .replace(/-/g, "+")
    .replace(/_/g, "/")
    .padEnd(Math.ceil(segment.length / 4) * 4, "=");
  const decoded = Buffer.from(padded, "base64").toString("utf8");
  const parsed = JSON.parse(decoded) as unknown;
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new Error("ID token payload must be a JSON object");
  }
  return parsed as Record<string, unknown>;
}

/**
 * Validates OIDC `id_token` claims (`iss`, `aud`/`azp`, `nonce`, and `exp` if present)
 * returned from the token endpoint over TLS.
 */
export function verifyIdTokenClaims(
  idToken: string,
  expected: ExpectedIdTokenClaims,
): void {
  const parts = idToken.split(".");
  if (parts.length !== 3 || !parts[0] || !parts[1]) {
    throw new Error("Malformed OIDC id_token JWT");
  }

  let claims: Record<string, unknown>;
  try {
    claims = decodeBase64UrlJson(parts[1]);
  } catch {
    throw new Error("Unable to decode OIDC id_token payload");
  }

  if (typeof claims.iss !== "string" || claims.iss !== expected.issuer) {
    throw new Error("OIDC id_token issuer mismatch");
  }

  const aud = claims.aud;
  if (typeof aud === "string") {
    if (aud !== expected.clientId) {
      throw new Error("OIDC id_token audience mismatch");
    }
  } else if (Array.isArray(aud)) {
    const audiences = aud.filter((item): item is string => typeof item === "string");
    if (!audiences.includes(expected.clientId)) {
      throw new Error("OIDC id_token audience does not include client_id");
    }
    if (audiences.length > 1 && claims.azp !== expected.clientId) {
      throw new Error("OIDC id_token azp mismatch for multi-audience token");
    }
  } else {
    throw new Error("OIDC id_token missing valid audience claim");
  }

  if (
    typeof claims.nonce !== "string" ||
    !timingSafeEqualStrings(claims.nonce, expected.nonce)
  ) {
    throw new Error("OIDC id_token nonce mismatch");
  }

  if (claims.exp !== undefined) {
    const nowMs = expected.nowMs ?? Date.now();
    if (
      typeof claims.exp !== "number" ||
      !Number.isFinite(claims.exp) ||
      claims.exp * 1000 <= nowMs - ID_TOKEN_CLOCK_SKEW_MS
    ) {
      throw new Error("OIDC id_token is expired");
    }
  }
}

export function parsePemCertificates(pem: string): X509Certificate[] {
  const blocks = pem.match(
    /-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g,
  );
  if (!blocks) {
    return [];
  }
  const certs: X509Certificate[] = [];
  for (const block of blocks) {
    try {
      certs.push(new X509Certificate(block));
    } catch {
      // Ignore malformed blocks
    }
  }
  return certs;
}

export type LoadCAFileResult =
  | { ok: true; pem: string; certs: X509Certificate[] }
  | { ok: false; error: string };

/**
 * Validates and loads a PEM CA certificate bundle while refusing unsupported file types,
 * directories/special files, oversized files, and never leaking raw OS filesystem errors.
 */
export function validateAndReadCAFile(
  caFilePath: string,
  options: { maxBytes?: number } = {},
): LoadCAFileResult {
  const trimmed = caFilePath.trim();
  if (trimmed.length === 0) {
    return { ok: false, error: "CA certificate path is empty" };
  }
  if (/[\r\n\0]/.test(trimmed)) {
    return { ok: false, error: "Invalid CA certificate file path" };
  }

  const ext = path.extname(trimmed).toLowerCase();
  if (!ALLOWED_CA_EXTENSIONS.has(ext)) {
    return {
      ok: false,
      error: "CA certificate file must have a .pem, .crt, or .cer extension",
    };
  }

  const maxBytes = options.maxBytes ?? DEFAULT_MAX_CA_FILE_BYTES;
  let stat: fs.Stats;
  try {
    stat = fs.statSync(trimmed);
  } catch {
    return { ok: false, error: "Unable to read CA certificate file" };
  }

  if (!stat.isFile()) {
    return { ok: false, error: "CA certificate path must be a regular file" };
  }
  if (stat.size <= 0 || stat.size > maxBytes) {
    return {
      ok: false,
      error: "CA certificate file is empty or exceeds size limit",
    };
  }

  let pem: string;
  try {
    pem = fs.readFileSync(trimmed, "utf8");
  } catch {
    return { ok: false, error: "Unable to read CA certificate file" };
  }

  const certs = parsePemCertificates(pem);
  if (certs.length === 0) {
    return {
      ok: false,
      error: "No valid PEM X.509 certificates found in selected CA file",
    };
  }
  return { ok: true, pem, certs };
}

/**
 * Atomically writes a private file (`0o600`) via temp file + rename + chmod.
 */
export function writeFileAtomicPrivate(filePath: string, content: string): void {
  const dir = path.dirname(filePath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  const tmpFile = path.join(
    dir,
    `.${path.basename(filePath)}.${process.pid}.${randomBytes(6).toString("hex")}.tmp`,
  );
  try {
    fs.writeFileSync(tmpFile, content, { mode: 0o600 });
    fs.chmodSync(tmpFile, 0o600);
    fs.renameSync(tmpFile, filePath);
    fs.chmodSync(filePath, 0o600);
  } catch (err) {
    try {
      fs.unlinkSync(tmpFile);
    } catch {
      // Best-effort temp cleanup
    }
    throw err;
  }
}
