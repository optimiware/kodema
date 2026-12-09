import {
  app,
  BrowserWindow,
  dialog,
  ipcMain,
  safeStorage,
  shell,
} from "electron";
import {
  createHash,
  randomBytes,
  randomUUID,
  X509Certificate,
} from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaDeviceAuthPrompt,
  KodemaDiscoveryDocument,
  KodemaMainRequest,
  KodemaMainResponse,
  KodemaOidcLoginOptions,
  KodemaOidcLoginResult,
  KodemaTokenSource,
} from "./types";

const DEFAULT_BASE_URL = "https://127.0.0.1:8443";
const PKCE_TIMEOUT_MS = 3 * 60 * 1000;

interface PersistedOidcMeta {
  issuer?: string;
  clientId?: string;
  tokenEndpoint?: string;
  revocationEndpoint?: string;
  expiresAt?: string;
}

interface PersistedDesktopState {
  config?: Partial<KodemaConnectionConfig>;
  encryptedTokenBase64?: string;
  encryptedRefreshTokenBase64?: string;
  oidc?: PersistedOidcMeta;
  signedOutExplicitly?: boolean;
}

interface PendingDeviceAuth {
  deviceCode: string;
  tokenEndpoint: string;
  clientId: string;
  issuer: string;
  revocationEndpoint?: string;
  intervalSec: number;
  expiresAtMs: number;
  cancelled: boolean;
}

let currentConfig: KodemaConnectionConfig = {
  baseUrl: DEFAULT_BASE_URL,
};
let inMemoryToken: string | null = null;
let inMemoryRefreshToken: string | null = null;
let currentOidcMeta: PersistedOidcMeta = {};
let signedOutExplicitly = false;

let cachedCAPem: string | undefined;
let cachedCACerts: X509Certificate[] = [];
let cachedCAError: string | undefined;

let refreshInFlight: Promise<string | null> | null = null;
const pendingDeviceAuths = new Map<string, PendingDeviceAuth>();

function trimTrailingSlash(url: string): string {
  return url.replace(/\/+$/, "");
}

function stateFilePath(): string {
  return path.join(app.getPath("userData"), "kodema-desktop-state.json");
}

function readPersistedState(): PersistedDesktopState {
  try {
    const raw = fs.readFileSync(stateFilePath(), "utf8");
    return JSON.parse(raw) as PersistedDesktopState;
  } catch {
    return {};
  }
}

function writePersistedState(state: PersistedDesktopState): void {
  const file = stateFilePath();
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, JSON.stringify(state, null, 2) + "\n", {
    mode: 0o600,
  });
}

function defaultCliSessionPath(): string {
  const envSession = process.env.KODEMA_SESSION?.trim();
  if (envSession) {
    return envSession;
  }
  const xdg = process.env.XDG_CONFIG_HOME?.trim();
  const baseDir =
    xdg && xdg.length > 0 ? xdg : path.join(os.homedir(), ".config");
  return path.join(baseDir, "kodema", "session.json");
}

function defaultEnvShPath(): string {
  const envFile = process.env.KODEMA_ENV_FILE?.trim();
  if (envFile) {
    return envFile;
  }
  return path.join(os.homedir(), ".kodema", "instances", "default", "env.sh");
}

interface CliSessionData {
  path?: string;
  apiUrl?: string;
  accessToken?: string;
  refreshToken?: string;
  caFile?: string;
  issuer?: string;
  clientId?: string;
  tokenEndpoint?: string;
  revocationEndpoint?: string;
  expiresAt?: string;
}

function readCliSession(): CliSessionData {
  const sessionPath = defaultCliSessionPath();
  try {
    const raw = fs.readFileSync(sessionPath, "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const token =
      typeof parsed.token === "string" && parsed.token.trim().length > 0
        ? parsed.token.trim()
        : typeof parsed.access_token === "string" &&
            parsed.access_token.trim().length > 0
          ? parsed.access_token.trim()
          : undefined;
    return {
      path: sessionPath,
      apiUrl:
        typeof parsed.api_url === "string"
          ? parsed.api_url
          : typeof parsed.server_url === "string"
            ? parsed.server_url
            : undefined,
      accessToken: token,
      refreshToken:
        typeof parsed.refresh_token === "string" &&
        parsed.refresh_token.trim().length > 0
          ? parsed.refresh_token.trim()
          : undefined,
      caFile: typeof parsed.ca_file === "string" ? parsed.ca_file : undefined,
      issuer: typeof parsed.issuer === "string" ? parsed.issuer : undefined,
      clientId:
        typeof parsed.client_id === "string" ? parsed.client_id : undefined,
      tokenEndpoint:
        typeof parsed.token_endpoint === "string"
          ? parsed.token_endpoint
          : undefined,
      revocationEndpoint:
        typeof parsed.revocation_endpoint === "string"
          ? parsed.revocation_endpoint
          : undefined,
      expiresAt:
        typeof parsed.expires_at === "string" ? parsed.expires_at : undefined,
    };
  } catch {
    return {};
  }
}

interface EnvShData {
  path?: string;
  apiUrl?: string;
  caFile?: string;
  token?: string;
  credentialFile?: string;
  defaultProjectId?: string;
}

/**
 * Safely parses `export KEY='value'` lines from `~/.kodema/instances/default/env.sh`
 * without ever spawning a shell.
 */
function readDefaultEnvSh(): EnvShData {
  const envPath = defaultEnvShPath();
  try {
    const raw = fs.readFileSync(envPath, "utf8");
    const values: Record<string, string> = {};
    for (const line of raw.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith("#")) {
        continue;
      }
      const match = /^export\s+([A-Z0-9_]+)=(.*)$/.exec(trimmed);
      if (!match) {
        continue;
      }
      const key = match[1];
      let val = match[2].trim();
      if (val.startsWith("'") && val.endsWith("'") && val.length >= 2) {
        val = val.slice(1, -1).replace(/'\\''/g, "'");
      } else if (val.startsWith('"') && val.endsWith('"') && val.length >= 2) {
        val = val.slice(1, -1).replace(/\\"/g, '"');
      }
      values[key] = val;
    }

    let token = values.KODEMA_TOKEN?.trim();
    if (!token && values.KODEMA_CREDENTIAL_FILE?.trim()) {
      try {
        token = fs.readFileSync(values.KODEMA_CREDENTIAL_FILE.trim(), "utf8").trim();
      } catch {
        // Ignore unreadable token file
      }
    }

    return {
      path: envPath,
      apiUrl: values.KODEMA_URL?.trim() || values.KODEMA_SERVER?.trim(),
      caFile: values.KODEMA_CA_FILE?.trim(),
      token: token || undefined,
      credentialFile: values.KODEMA_CREDENTIAL_FILE?.trim(),
      defaultProjectId: values.KODEMA_DEFAULT_PROJECT?.trim(),
    };
  } catch {
    return {};
  }
}

function parsePemCertificates(pem: string): X509Certificate[] {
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

function reloadCABundle(caFilePath?: string): void {
  cachedCAPem = undefined;
  cachedCACerts = [];
  cachedCAError = undefined;
  if (!caFilePath || caFilePath.trim().length === 0) {
    return;
  }
  try {
    const pem = fs.readFileSync(caFilePath, "utf8");
    const certs = parsePemCertificates(pem);
    if (certs.length === 0) {
      cachedCAError = `No valid PEM X.509 certificates found in ${caFilePath}`;
      return;
    }
    cachedCAPem = pem;
    cachedCACerts = certs;
  } catch (err) {
    cachedCAError =
      err instanceof Error
        ? `Unable to read CA file: ${err.message}`
        : `Unable to read CA file: ${caFilePath}`;
  }
}

function isTrustedByConfiguredCA(certPem: string): boolean {
  if (cachedCACerts.length === 0) {
    return false;
  }
  try {
    const leaf = new X509Certificate(certPem);
    for (const ca of cachedCACerts) {
      if (leaf.fingerprint256 === ca.fingerprint256) {
        return true;
      }
      if (leaf.checkIssued(ca) && leaf.verify(ca.publicKey)) {
        return true;
      }
    }
  } catch {
    return false;
  }
  return false;
}

function decryptStoredString(b64?: string): string | null {
  if (!b64 || !safeStorage.isEncryptionAvailable()) {
    return null;
  }
  try {
    const decrypted = safeStorage.decryptString(Buffer.from(b64, "base64"));
    return decrypted.trim().length > 0 ? decrypted.trim() : null;
  } catch {
    return null;
  }
}

function persistCredentials(update: {
  accessToken?: string | null;
  refreshToken?: string | null;
  oidc?: PersistedOidcMeta;
  signedOut?: boolean;
}): void {
  const persisted = readPersistedState();

  if (update.accessToken !== undefined) {
    inMemoryToken =
      update.accessToken && update.accessToken.trim().length > 0
        ? update.accessToken.trim()
        : null;
    if (inMemoryToken && safeStorage.isEncryptionAvailable()) {
      persisted.encryptedTokenBase64 = safeStorage
        .encryptString(inMemoryToken)
        .toString("base64");
    } else {
      delete persisted.encryptedTokenBase64;
    }
  }

  if (update.refreshToken !== undefined) {
    inMemoryRefreshToken =
      update.refreshToken && update.refreshToken.trim().length > 0
        ? update.refreshToken.trim()
        : null;
    if (inMemoryRefreshToken && safeStorage.isEncryptionAvailable()) {
      persisted.encryptedRefreshTokenBase64 = safeStorage
        .encryptString(inMemoryRefreshToken)
        .toString("base64");
    } else {
      delete persisted.encryptedRefreshTokenBase64;
    }
  }

  if (update.oidc !== undefined) {
    currentOidcMeta = { ...update.oidc };
    persisted.oidc = currentOidcMeta;
  }

  if (update.signedOut !== undefined) {
    signedOutExplicitly = update.signedOut;
    persisted.signedOutExplicitly = update.signedOut;
  }

  persisted.config = currentConfig;
  writePersistedState(persisted);
}

function bootstrapConfigAndToken(): void {
  const persisted = readPersistedState();
  const cliSession = readCliSession();
  const envSh = readDefaultEnvSh();

  const envUrl =
    process.env.KODEMA_URL?.trim() || process.env.KODEMA_SERVER?.trim();
  const envCA = process.env.KODEMA_CA_FILE?.trim();
  const envProject = process.env.KODEMA_DEFAULT_PROJECT?.trim();

  currentConfig = {
    baseUrl: trimTrailingSlash(
      persisted.config?.baseUrl ||
        envUrl ||
        cliSession.apiUrl ||
        envSh.apiUrl ||
        DEFAULT_BASE_URL,
    ),
    caFilePath:
      persisted.config?.caFilePath ||
      envCA ||
      cliSession.caFile ||
      envSh.caFile ||
      undefined,
    defaultProjectId:
      persisted.config?.defaultProjectId ||
      envProject ||
      envSh.defaultProjectId ||
      undefined,
  };
  reloadCABundle(currentConfig.caFilePath);

  signedOutExplicitly = Boolean(persisted.signedOutExplicitly);
  inMemoryToken = decryptStoredString(persisted.encryptedTokenBase64);
  inMemoryRefreshToken = decryptStoredString(
    persisted.encryptedRefreshTokenBase64,
  );
  currentOidcMeta = persisted.oidc ? { ...persisted.oidc } : {};
}

function resolveAccessToken(): {
  token: string | null;
  source: KodemaTokenSource;
} {
  if (inMemoryToken && inMemoryToken.trim().length > 0) {
    return { token: inMemoryToken.trim(), source: "stored" };
  }
  if (signedOutExplicitly) {
    return { token: null, source: "none" };
  }
  const envToken = process.env.KODEMA_TOKEN?.trim();
  if (envToken) {
    return { token: envToken, source: "env" };
  }
  const credFile = process.env.KODEMA_CREDENTIAL_FILE?.trim();
  if (credFile) {
    try {
      const fileToken = fs.readFileSync(credFile, "utf8").trim();
      if (fileToken) {
        return { token: fileToken, source: "env" };
      }
    } catch {
      // Ignore unreadable credential file
    }
  }
  const cliSession = readCliSession();
  if (cliSession.accessToken) {
    return { token: cliSession.accessToken, source: "session" };
  }
  const envSh = readDefaultEnvSh();
  if (envSh.token) {
    return { token: envSh.token, source: "env.sh" };
  }
  return { token: null, source: "none" };
}

function resolveRefreshToken(): {
  refreshToken: string | null;
  tokenEndpoint?: string;
  clientId?: string;
  issuer?: string;
  revocationEndpoint?: string;
} {
  if (inMemoryRefreshToken) {
    return {
      refreshToken: inMemoryRefreshToken,
      tokenEndpoint: currentOidcMeta.tokenEndpoint,
      clientId: currentOidcMeta.clientId,
      issuer: currentOidcMeta.issuer,
      revocationEndpoint: currentOidcMeta.revocationEndpoint,
    };
  }
  if (!signedOutExplicitly) {
    const cliSession = readCliSession();
    if (cliSession.refreshToken) {
      return {
        refreshToken: cliSession.refreshToken,
        tokenEndpoint: cliSession.tokenEndpoint ?? currentOidcMeta.tokenEndpoint,
        clientId: cliSession.clientId ?? currentOidcMeta.clientId,
        issuer: cliSession.issuer ?? currentOidcMeta.issuer,
        revocationEndpoint:
          cliSession.revocationEndpoint ?? currentOidcMeta.revocationEndpoint,
      };
    }
  }
  return { refreshToken: null };
}

function buildBootstrapState(): KodemaBootstrapState {
  const { token, source } = resolveAccessToken();
  const { refreshToken } = resolveRefreshToken();
  const cliSession = readCliSession();
  const envSh = readDefaultEnvSh();

  return {
    config: { ...currentConfig },
    hasToken: token !== null,
    hasRefreshToken: refreshToken !== null,
    tokenSource: source,
    caLoaded: cachedCACerts.length > 0,
    caCertCount: cachedCACerts.length,
    ...(cachedCAError ? { caError: cachedCAError } : {}),
    ...(currentOidcMeta.issuer ? { oidcIssuer: currentOidcMeta.issuer } : {}),
    ...(currentOidcMeta.expiresAt
      ? { tokenExpiresAt: currentOidcMeta.expiresAt }
      : {}),
    ...(envSh.path ? { detectedEnvShPath: envSh.path } : {}),
    ...(cliSession.path ? { detectedSessionPath: cliSession.path } : {}),
  };
}

/**
 * Performs an HTTP/HTTPS request from the Electron main process using system CAs
 * plus the user-configured PEM CA file (strictly verified, never disabling TLS).
 */
function performNodeHttpRequest(options: {
  url: URL;
  method: string;
  headers?: Record<string, string>;
  body?: string;
}): Promise<KodemaMainResponse> {
  return new Promise((resolve, reject) => {
    const headers: Record<string, string> = { ...(options.headers ?? {}) };
    const bodyBuffer =
      options.body !== undefined ? Buffer.from(options.body, "utf8") : undefined;
    if (bodyBuffer) {
      headers["Content-Length"] = String(bodyBuffer.byteLength);
    }

    const isHttps = options.url.protocol === "https:";
    const transport = isHttps ? https : http;
    const caBundle =
      isHttps && cachedCAPem
        ? [...tls.rootCertificates, cachedCAPem]
        : undefined;

    const nodeReq = transport.request(
      options.url,
      {
        method: options.method.toUpperCase(),
        headers,
        ...(caBundle ? { ca: caBundle } : {}),
      },
      (res) => {
        const chunks: Buffer[] = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => {
          const responseHeaders: Record<string, string> = {};
          for (const [key, value] of Object.entries(res.headers)) {
            if (Array.isArray(value)) {
              responseHeaders[key] = value.join(", ");
            } else if (typeof value === "string") {
              responseHeaders[key] = value;
            }
          }
          resolve({
            status: res.statusCode ?? 0,
            statusText: res.statusMessage ?? "",
            headers: responseHeaders,
            body: Buffer.concat(chunks).toString("utf8"),
          });
        });
      },
    );

    nodeReq.on("error", reject);
    if (bodyBuffer) {
      nodeReq.write(bodyBuffer);
    }
    nodeReq.end();
  });
}

function performMainRequest(
  req: KodemaMainRequest,
): Promise<KodemaMainResponse> {
  const configuredOrigin = new URL(currentConfig.baseUrl).origin;
  const targetUrl = /^https?:\/\//i.test(req.path)
    ? new URL(req.path)
    : new URL(
        req.path.startsWith("/") ? req.path : `/${req.path}`,
        currentConfig.baseUrl,
      );

  if (targetUrl.origin !== configuredOrigin) {
    return Promise.reject(
      new Error(
        `Refusing cross-origin desktop bridge request to ${targetUrl.origin} (configured: ${configuredOrigin})`,
      ),
    );
  }

  const headers: Record<string, string> = { ...(req.headers ?? {}) };
  const { token } = resolveAccessToken();
  const hasAuth = Object.keys(headers).some(
    (k) => k.toLowerCase() === "authorization",
  );
  if (token && !hasAuth) {
    headers.Authorization = `Bearer ${token}`;
  }

  if (req.body !== undefined) {
    const hasCT = Object.keys(headers).some(
      (k) => k.toLowerCase() === "content-type",
    );
    if (!hasCT) {
      headers["Content-Type"] = "application/json";
    }
  }

  return performNodeHttpRequest({
    url: targetUrl,
    method: req.method,
    headers,
    body: req.body,
  });
}

async function discoverOidcConfiguration(): Promise<KodemaDiscoveryDocument | null> {
  const url = new URL(
    "/.well-known/kodema-configuration",
    currentConfig.baseUrl,
  );
  const res = await performNodeHttpRequest({
    url,
    method: "GET",
    headers: { Accept: "application/json" },
  });
  if (res.status < 200 || res.status >= 300) {
    return null;
  }
  const parsed = JSON.parse(res.body) as KodemaDiscoveryDocument;
  if (!parsed || typeof parsed.token_endpoint !== "string") {
    return null;
  }
  return parsed;
}

interface OAuthTokenResponse {
  access_token?: string;
  refresh_token?: string;
  expires_in?: number;
  token_type?: string;
  error?: string;
  error_description?: string;
}

async function postOAuthForm(
  endpoint: string,
  params: Record<string, string>,
): Promise<{ status: number; data: Record<string, unknown> }> {
  const formBody = new URLSearchParams(params).toString();
  const res = await performNodeHttpRequest({
    url: new URL(endpoint),
    method: "POST",
    headers: {
      "Content-Type": "application/x-www-form-urlencoded",
      Accept: "application/json",
    },
    body: formBody,
  });
  let data: Record<string, unknown> = {};
  try {
    const parsed = JSON.parse(res.body) as unknown;
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      data = parsed as Record<string, unknown>;
    }
  } catch {
    // Non-JSON response
  }
  return { status: res.status, data };
}

function saveOAuthTokenResponse(
  tokenResp: OAuthTokenResponse,
  meta: {
    issuer?: string;
    clientId?: string;
    tokenEndpoint?: string;
    revocationEndpoint?: string;
  },
): { accessToken: string; hasRefreshToken: boolean; expiresAt?: string } {
  if (!tokenResp.access_token || tokenResp.access_token.trim().length === 0) {
    throw new Error("OIDC token endpoint did not return an access_token");
  }
  const expiresAt =
    typeof tokenResp.expires_in === "number" &&
    Number.isFinite(tokenResp.expires_in) &&
    tokenResp.expires_in > 0
      ? new Date(Date.now() + tokenResp.expires_in * 1000).toISOString()
      : undefined;

  persistCredentials({
    accessToken: tokenResp.access_token,
    ...(tokenResp.refresh_token
      ? { refreshToken: tokenResp.refresh_token }
      : {}),
    oidc: {
      issuer: meta.issuer ?? currentOidcMeta.issuer,
      clientId: meta.clientId ?? currentOidcMeta.clientId,
      tokenEndpoint: meta.tokenEndpoint ?? currentOidcMeta.tokenEndpoint,
      revocationEndpoint:
        meta.revocationEndpoint ?? currentOidcMeta.revocationEndpoint,
      expiresAt,
    },
    signedOut: false,
  });

  return {
    accessToken: tokenResp.access_token.trim(),
    hasRefreshToken: Boolean(inMemoryRefreshToken),
    expiresAt,
  };
}

/**
 * Single-flight OIDC refresh_token exchange. Coalesces concurrent 401s onto one request.
 */
async function refreshAccessTokenSingleFlight(): Promise<string | null> {
  if (refreshInFlight) {
    return refreshInFlight;
  }

  const run = (async (): Promise<string | null> => {
    const resolved = resolveRefreshToken();
    if (!resolved.refreshToken) {
      return null;
    }

    let tokenEndpoint = resolved.tokenEndpoint;
    let clientId = resolved.clientId;
    let issuer = resolved.issuer;
    let revocationEndpoint = resolved.revocationEndpoint;

    if (!tokenEndpoint || !clientId) {
      try {
        const doc = await discoverOidcConfiguration();
        if (doc) {
          tokenEndpoint = tokenEndpoint ?? doc.token_endpoint;
          clientId = clientId ?? doc.client_id;
          issuer = issuer ?? doc.issuer;
          revocationEndpoint = revocationEndpoint ?? doc.revocation_endpoint;
        }
      } catch {
        return null;
      }
    }

    if (!tokenEndpoint || !clientId) {
      return null;
    }

    try {
      const { status, data } = await postOAuthForm(tokenEndpoint, {
        grant_type: "refresh_token",
        refresh_token: resolved.refreshToken,
        client_id: clientId,
      });

      const tokenResp = data as unknown as OAuthTokenResponse;
      if (status < 200 || status >= 300 || !tokenResp.access_token) {
        // Clear invalid refresh token so subsequent calls don't keep failing with invalid_grant
        if (tokenResp.error === "invalid_grant") {
          persistCredentials({ refreshToken: null });
        }
        return null;
      }

      const saved = saveOAuthTokenResponse(tokenResp, {
        issuer,
        clientId,
        tokenEndpoint,
        revocationEndpoint,
      });
      return saved.accessToken;
    } catch {
      return null;
    }
  })();

  refreshInFlight = run.finally(() => {
    refreshInFlight = null;
  });
  return refreshInFlight;
}

function base64UrlEncode(buf: Buffer): string {
  return buf
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function escapeHtml(text: string): string {
  return text
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function renderCallbackHtml(title: string, message: string, ok: boolean): string {
  return `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>${escapeHtml(title)}</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; background: #09090b; color: #fafafa; display: grid; place-items: center; min-height: 100vh; margin: 0; }
  .card { max-width: 420px; padding: 28px 32px; border-radius: 12px; border: 1px solid ${ok ? "#10b98155" : "#ef444455"}; background: #18181b; text-align: center; }
  h1 { font-size: 18px; margin: 0 0 8px; }
  p { font-size: 13px; color: #a1a1aa; margin: 0; line-height: 1.5; }
</style></head>
<body><div class="card"><h1>${escapeHtml(title)}</h1><p>${escapeHtml(message)}</p></div></body>
</html>`;
}

async function runOidcPkceLogin(
  options: KodemaOidcLoginOptions = {},
): Promise<KodemaOidcLoginResult> {
  const discovery = await discoverOidcConfiguration();
  if (!discovery) {
    return {
      ok: false,
      hasRefreshToken: Boolean(inMemoryRefreshToken),
      error: `OIDC discovery failed at ${currentConfig.baseUrl}/.well-known/kodema-configuration`,
    };
  }
  if (!discovery.authorization_endpoint || !discovery.token_endpoint) {
    return {
      ok: false,
      hasRefreshToken: Boolean(inMemoryRefreshToken),
      error: "OIDC discovery document is missing authorization_endpoint or token_endpoint",
    };
  }

  const codeVerifier = base64UrlEncode(randomBytes(32));
  const codeChallenge = base64UrlEncode(
    createHash("sha256").update(codeVerifier).digest(),
  );
  const expectedState = base64UrlEncode(randomBytes(24));
  const nonce = base64UrlEncode(randomBytes(24));

  const scopes =
    Array.isArray(discovery.scopes) && discovery.scopes.length > 0
      ? Array.from(new Set([...discovery.scopes, "offline_access"]))
      : ["openid", "profile", "email", "offline_access"];

  const serverRef: { current: http.Server | null } = { current: null };
  try {
    const callbackResult = await new Promise<{
      code: string;
      redirectUri: string;
    }>((resolve, reject) => {
      let settled = false;
      const finish = (fn: () => void) => {
        if (settled) return;
        settled = true;
        clearTimeout(timeout);
        serverRef.current?.close();
        fn();
      };

      const timeout = setTimeout(() => {
        finish(() =>
          reject(new Error("Sign-in timed out waiting for browser callback")),
        );
      }, PKCE_TIMEOUT_MS);

      const server = http.createServer((req, res) => {
        const reqUrl = new URL(req.url ?? "/", "http://127.0.0.1");
        if (reqUrl.pathname !== "/callback") {
          res.writeHead(404, { "Content-Type": "text/plain" });
          res.end("Not found");
          return;
        }

        const error = reqUrl.searchParams.get("error");
        const errorDesc = reqUrl.searchParams.get("error_description");
        const state = reqUrl.searchParams.get("state");
        const code = reqUrl.searchParams.get("code");

        if (error) {
          res.writeHead(400, { "Content-Type": "text/html; charset=utf-8" });
          res.end(
            renderCallbackHtml(
              "Sign-In Failed",
              errorDesc || error,
              false,
            ),
          );
          finish(() => reject(new Error(errorDesc || `OAuth error: ${error}`)));
          return;
        }

        if (!code || state !== expectedState) {
          res.writeHead(400, { "Content-Type": "text/html; charset=utf-8" });
          res.end(
            renderCallbackHtml(
              "Invalid Callback",
              "State mismatch or missing authorization code.",
              false,
            ),
          );
          finish(() =>
            reject(new Error("OAuth callback state mismatch or missing code")),
          );
          return;
        }

        const addr = server.address() as AddressInfo | null;
        const redirectUri = `http://127.0.0.1:${addr?.port ?? 0}/callback`;

        res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
        res.end(
          renderCallbackHtml(
            "Signed in to Kodema",
            "Authentication succeeded. You may close this browser tab and return to Kodema Desktop.",
            true,
          ),
        );
        finish(() => resolve({ code, redirectUri }));
      });
      serverRef.current = server;

      server.on("error", (err) => {
        finish(() => reject(err));
      });

      server.listen(0, "127.0.0.1", () => {
        const addr = server.address() as AddressInfo;
        const redirectUri = `http://127.0.0.1:${addr.port}/callback`;

        const authUrl = new URL(discovery.authorization_endpoint);
        authUrl.searchParams.set("response_type", "code");
        authUrl.searchParams.set("client_id", discovery.client_id);
        authUrl.searchParams.set("redirect_uri", redirectUri);
        authUrl.searchParams.set("scope", scopes.join(" "));
        authUrl.searchParams.set("code_challenge", codeChallenge);
        authUrl.searchParams.set("code_challenge_method", "S256");
        authUrl.searchParams.set("state", expectedState);
        authUrl.searchParams.set("nonce", nonce);
        if (options.promptSelectAccount) {
          authUrl.searchParams.set("prompt", "select_account");
        }
        if (options.persona && options.persona.trim().length > 0) {
          authUrl.searchParams.set("persona", options.persona.trim());
        }

        void shell.openExternal(authUrl.toString()).catch((err) => {
          finish(() => reject(err));
        });
      });
    });

    const { status, data } = await postOAuthForm(discovery.token_endpoint, {
      grant_type: "authorization_code",
      code: callbackResult.code,
      redirect_uri: callbackResult.redirectUri,
      client_id: discovery.client_id,
      code_verifier: codeVerifier,
    });

    const tokenResp = data as unknown as OAuthTokenResponse;
    if (status < 200 || status >= 300 || !tokenResp.access_token) {
      return {
        ok: false,
        hasRefreshToken: Boolean(inMemoryRefreshToken),
        error:
          tokenResp.error_description ||
          tokenResp.error ||
          `Token exchange failed (HTTP ${status})`,
      };
    }

    const saved = saveOAuthTokenResponse(tokenResp, {
      issuer: discovery.issuer,
      clientId: discovery.client_id,
      tokenEndpoint: discovery.token_endpoint,
      revocationEndpoint: discovery.revocation_endpoint,
    });

    const mainWindow = BrowserWindow.getAllWindows()[0];
    if (mainWindow) {
      mainWindow.show();
      mainWindow.focus();
    }

    return {
      ok: true,
      hasRefreshToken: saved.hasRefreshToken,
      expiresAt: saved.expiresAt,
      issuer: discovery.issuer,
    };
  } catch (err) {
    serverRef.current?.close();
    return {
      ok: false,
      hasRefreshToken: Boolean(inMemoryRefreshToken),
      error: err instanceof Error ? err.message : "OIDC PKCE login failed",
    };
  }
}

async function startDeviceAuthFlow(): Promise<KodemaDeviceAuthPrompt> {
  const discovery = await discoverOidcConfiguration();
  if (!discovery || !discovery.device_authorization_endpoint) {
    throw new Error(
      "Control plane does not advertise a device_authorization_endpoint",
    );
  }
  const scopes =
    Array.isArray(discovery.scopes) && discovery.scopes.length > 0
      ? Array.from(new Set([...discovery.scopes, "offline_access"]))
      : ["openid", "profile", "email", "offline_access"];

  const { status, data } = await postOAuthForm(
    discovery.device_authorization_endpoint,
    {
      client_id: discovery.client_id,
      scope: scopes.join(" "),
    },
  );

  if (status < 200 || status >= 300) {
    throw new Error(
      typeof data.error_description === "string"
        ? data.error_description
        : typeof data.error === "string"
          ? data.error
          : `Device authorization failed (HTTP ${status})`,
    );
  }

  const deviceCode = String(data.device_code ?? "");
  const userCode = String(data.user_code ?? "");
  const verificationUri = String(data.verification_uri ?? "");
  const verificationUriComplete =
    typeof data.verification_uri_complete === "string"
      ? data.verification_uri_complete
      : undefined;
  const expiresIn =
    typeof data.expires_in === "number" && data.expires_in > 0
      ? data.expires_in
      : 300;
  const interval =
    typeof data.interval === "number" && data.interval > 0 ? data.interval : 2;

  if (!deviceCode || !userCode || !verificationUri) {
    throw new Error("Incomplete device authorization response from issuer");
  }

  const pollId = randomUUID();
  pendingDeviceAuths.set(pollId, {
    deviceCode,
    tokenEndpoint: discovery.token_endpoint,
    clientId: discovery.client_id,
    issuer: discovery.issuer,
    revocationEndpoint: discovery.revocation_endpoint,
    intervalSec: interval,
    expiresAtMs: Date.now() + expiresIn * 1000,
    cancelled: false,
  });

  return {
    pollId,
    userCode,
    verificationUri,
    ...(verificationUriComplete ? { verificationUriComplete } : {}),
    expiresIn,
    interval,
  };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function pollDeviceAuthFlow(
  pollId: string,
): Promise<KodemaOidcLoginResult> {
  const pending = pendingDeviceAuths.get(pollId);
  if (!pending) {
    return {
      ok: false,
      hasRefreshToken: Boolean(inMemoryRefreshToken),
      error: "Device login session not found or already completed",
    };
  }

  try {
    let intervalMs = Math.max(1000, pending.intervalSec * 1000);
    while (!pending.cancelled && Date.now() < pending.expiresAtMs) {
      await delay(intervalMs);
      if (pending.cancelled) {
        return {
          ok: false,
          hasRefreshToken: Boolean(inMemoryRefreshToken),
          error: "Device sign-in cancelled",
        };
      }

      const { status, data } = await postOAuthForm(pending.tokenEndpoint, {
        grant_type: "urn:ietf:params:oauth:grant-type:device_code",
        device_code: pending.deviceCode,
        client_id: pending.clientId,
      });
      const tokenResp = data as unknown as OAuthTokenResponse;

      if (status >= 200 && status < 300 && tokenResp.access_token) {
        const saved = saveOAuthTokenResponse(tokenResp, {
          issuer: pending.issuer,
          clientId: pending.clientId,
          tokenEndpoint: pending.tokenEndpoint,
          revocationEndpoint: pending.revocationEndpoint,
        });
        return {
          ok: true,
          hasRefreshToken: saved.hasRefreshToken,
          expiresAt: saved.expiresAt,
          issuer: pending.issuer,
        };
      }

      if (tokenResp.error === "authorization_pending") {
        continue;
      }
      if (tokenResp.error === "slow_down") {
        intervalMs += 2000;
        continue;
      }

      return {
        ok: false,
        hasRefreshToken: Boolean(inMemoryRefreshToken),
        error:
          tokenResp.error_description ||
          tokenResp.error ||
          `Device token exchange failed (HTTP ${status})`,
      };
    }

    return {
      ok: false,
      hasRefreshToken: Boolean(inMemoryRefreshToken),
      error: pending.cancelled
        ? "Device sign-in cancelled"
        : "Device code expired before approval",
    };
  } finally {
    pendingDeviceAuths.delete(pollId);
  }
}

async function signOutSession(): Promise<KodemaBootstrapState> {
  const { refreshToken, revocationEndpoint, clientId } = resolveRefreshToken();
  if (refreshToken && revocationEndpoint) {
    try {
      await postOAuthForm(revocationEndpoint, {
        token: refreshToken,
        token_type_hint: "refresh_token",
        ...(clientId ? { client_id: clientId } : {}),
      });
    } catch {
      // Best-effort revocation; still clear local session.
    }
  }

  persistCredentials({
    accessToken: null,
    refreshToken: null,
    oidc: {},
    signedOut: true,
  });
  return buildBootstrapState();
}

function registerIpcHandlers(): void {
  ipcMain.handle("kodema:get-bootstrap", (): KodemaBootstrapState => {
    return buildBootstrapState();
  });

  ipcMain.handle(
    "kodema:set-config",
    (_event, patch: Partial<KodemaConnectionConfig>): KodemaBootstrapState => {
      const nextCaPath =
        patch.caFilePath !== undefined
          ? patch.caFilePath.trim() || undefined
          : currentConfig.caFilePath;
      const nextProject =
        patch.defaultProjectId !== undefined
          ? patch.defaultProjectId.trim() || undefined
          : currentConfig.defaultProjectId;

      currentConfig = {
        ...currentConfig,
        ...patch,
        baseUrl: trimTrailingSlash(patch.baseUrl ?? currentConfig.baseUrl),
        caFilePath: nextCaPath,
        defaultProjectId: nextProject,
      };
      reloadCABundle(currentConfig.caFilePath);
      const persisted = readPersistedState();
      writePersistedState({
        ...persisted,
        config: currentConfig,
      });
      return buildBootstrapState();
    },
  );

  ipcMain.handle("kodema:pick-ca-file", async (): Promise<string | null> => {
    const win = BrowserWindow.getFocusedWindow() ?? BrowserWindow.getAllWindows()[0];
    const result = win
      ? await dialog.showOpenDialog(win, {
          title: "Select Kodema CA Certificate (PEM)",
          properties: ["openFile"],
          filters: [
            { name: "PEM Certificates", extensions: ["pem", "crt", "cer"] },
            { name: "All Files", extensions: ["*"] },
          ],
        })
      : await dialog.showOpenDialog({
          title: "Select Kodema CA Certificate (PEM)",
          properties: ["openFile"],
        });
    if (result.canceled || result.filePaths.length === 0) {
      return null;
    }
    return result.filePaths[0] ?? null;
  });

  ipcMain.handle("kodema:get-token", (): string | null => {
    return resolveAccessToken().token;
  });

  ipcMain.handle(
    "kodema:set-token",
    (_event, token: string | null): KodemaBootstrapState => {
      const cleaned = token && token.trim().length > 0 ? token.trim() : null;
      persistCredentials({
        accessToken: cleaned,
        signedOut: cleaned === null,
      });
      return buildBootstrapState();
    },
  );

  ipcMain.handle("kodema:refresh-token", (): Promise<string | null> => {
    return refreshAccessTokenSingleFlight();
  });

  ipcMain.handle(
    "kodema:discover-oidc",
    (): Promise<KodemaDiscoveryDocument | null> => {
      return discoverOidcConfiguration();
    },
  );

  ipcMain.handle(
    "kodema:login-oidc-pkce",
    (_event, options?: KodemaOidcLoginOptions): Promise<KodemaOidcLoginResult> => {
      return runOidcPkceLogin(options);
    },
  );

  ipcMain.handle("kodema:start-device-auth", (): Promise<KodemaDeviceAuthPrompt> => {
    return startDeviceAuthFlow();
  });

  ipcMain.handle(
    "kodema:poll-device-auth",
    (_event, pollId: string): Promise<KodemaOidcLoginResult> => {
      return pollDeviceAuthFlow(pollId);
    },
  );

  ipcMain.handle("kodema:cancel-device-auth", (_event, pollId: string): void => {
    const pending = pendingDeviceAuths.get(pollId);
    if (pending) {
      pending.cancelled = true;
    }
  });

  ipcMain.handle("kodema:sign-out", (): Promise<KodemaBootstrapState> => {
    return signOutSession();
  });

  ipcMain.handle(
    "kodema:request",
    (_event, req: KodemaMainRequest): Promise<KodemaMainResponse> => {
      return performMainRequest(req);
    },
  );

  ipcMain.handle("kodema:open-external", async (_event, url: string) => {
    const parsed = new URL(url);
    if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
      throw new Error(`Refusing to open non-HTTP URL: ${parsed.protocol}`);
    }
    await shell.openExternal(parsed.toString());
  });
}

function createMainWindow(): BrowserWindow {
  const win = new BrowserWindow({
    width: 1420,
    height: 880,
    minWidth: 1024,
    minHeight: 640,
    title: "Kodema",
    backgroundColor: "#09090b",
    titleBarStyle: process.platform === "darwin" ? "hiddenInset" : "default",
    webPreferences: {
      preload: path.join(__dirname, "preload.js"),
      contextIsolation: true,
      nodeIntegration: false,
      sandbox: true,
    },
  });

  const devServerUrl = process.env.VITE_DEV_SERVER_URL;
  if (devServerUrl) {
    void win.loadURL(devServerUrl);
  } else {
    void win.loadFile(path.join(__dirname, "..", "renderer", "index.html"));
  }

  return win;
}

app.on(
  "certificate-error",
  (event, _webContents, url, _error, certificate, callback) => {
    try {
      const target = new URL(url);
      const configured = new URL(currentConfig.baseUrl);
      if (
        target.origin === configured.origin &&
        isTrustedByConfiguredCA(certificate.data)
      ) {
        event.preventDefault();
        callback(true);
        return;
      }
    } catch {
      // Fall through to reject
    }
    callback(false);
  },
);

void app.whenReady().then(() => {
  bootstrapConfigAndToken();
  registerIpcHandlers();
  createMainWindow();

  app.on("activate", () => {
    if (BrowserWindow.getAllWindows().length === 0) {
      createMainWindow();
    }
  });
});

app.on("window-all-closed", () => {
  if (process.platform !== "darwin") {
    app.quit();
  }
});
