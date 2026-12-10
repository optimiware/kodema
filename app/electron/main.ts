import {
  app,
  BrowserWindow,
  dialog,
  ipcMain,
  safeStorage,
  session,
  shell,
  type IpcMainInvokeEvent,
} from "electron";
import { createHash, randomUUID, randomBytes, type X509Certificate } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import tls from "node:tls";
import {
  assertHttpUrl,
  isAllowedRendererUrl,
  isTokenAllowedForOrigin,
  normalizeOrigin,
  timingSafeEqualStrings,
  validateAndReadCAFile,
  verifyIdTokenClaims,
  writeFileAtomicPrivate,
  type AllowedRendererConfig,
} from "./security";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaDeviceAuthPrompt,
  KodemaDiscoveryDocument,
  KodemaMainRequest,
  KodemaMainResponse,
  KodemaOidcLoginOptions,
  KodemaOidcLoginResult,
  KodemaProbeResult,
  KodemaStreamOpenResult,
  KodemaTokenSource,
  KodemaTokenStorageBackend,
} from "./types";

const DEFAULT_BASE_URL = "https://127.0.0.1:8443";
const PKCE_TIMEOUT_MS = 3 * 60 * 1000;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const DEFAULT_MAX_RESPONSE_BYTES = 16 * 1024 * 1024; // 16 MiB

const PROD_CSP =
  "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; connect-src 'self'; object-src 'none'; base-uri 'self'; form-action 'self';";

interface PersistedOidcMeta {
  issuer?: string;
  clientId?: string;
  tokenEndpoint?: string;
  revocationEndpoint?: string;
  expiresAt?: string;
}

interface PersistedDesktopState {
  config?: Partial<KodemaConnectionConfig>;
  tokenOrigin?: string;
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
  origin: string;
  intervalSec: number;
  expiresAtMs: number;
  cancelled: boolean;
}

interface ActiveStreamEntry {
  req: http.ClientRequest;
  res?: http.IncomingMessage;
  webContentsId: number;
  cleanup: () => void;
}

let currentConfig: KodemaConnectionConfig = {
  baseUrl: DEFAULT_BASE_URL,
};
let inMemoryToken: string | null = null;
let inMemoryRefreshToken: string | null = null;
let inMemoryTokenOrigin: string | null = null;
let currentOidcMeta: PersistedOidcMeta = {};
let signedOutExplicitly = false;

let cachedCAPem: string | undefined;
let cachedCACerts: X509Certificate[] = [];
let cachedCAError: string | undefined;
const approvedCAPaths = new Set<string>();

let refreshInFlight: Promise<boolean> | null = null;
let pkceLoginInFlight: Promise<KodemaOidcLoginResult> | null = null;
const pendingDeviceAuths = new Map<string, PendingDeviceAuth>();
const activeStreams = new Map<string, ActiveStreamEntry>();
const hookedWebContents = new Set<number>();

function trimTrailingSlash(url: string): string {
  return url.replace(/\/+$/, "");
}

function allowedRendererConfig(): AllowedRendererConfig {
  return {
    devServerUrl: process.env.VITE_DEV_SERVER_URL?.trim() || undefined,
    prodIndexFilePath: path.join(__dirname, "..", "renderer", "index.html"),
  };
}

function assertTrustedSender(event: IpcMainInvokeEvent): void {
  const frame = event.senderFrame;
  if (!frame) {
    throw new Error("Refusing IPC call from missing senderFrame");
  }
  if (frame !== event.sender.mainFrame) {
    throw new Error("Refusing IPC call from non-main frame");
  }
  if (!isAllowedRendererUrl(frame.url, allowedRendererConfig())) {
    throw new Error("Refusing IPC call from untrusted renderer origin");
  }
}

function getTokenStorageBackend(): KodemaTokenStorageBackend {
  if (!safeStorage.isEncryptionAvailable()) {
    return "memory_only";
  }
  if (
    process.platform === "linux" &&
    typeof safeStorage.getSelectedStorageBackend === "function"
  ) {
    const backend = safeStorage.getSelectedStorageBackend();
    if (backend === "basic_text") {
      return "basic_text";
    }
  }
  return "keychain";
}

function canPersistEncryptedTokens(): boolean {
  return getTokenStorageBackend() === "keychain";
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
  writeFileAtomicPrivate(stateFilePath(), JSON.stringify(state, null, 2) + "\n");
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
        token = fs
          .readFileSync(values.KODEMA_CREDENTIAL_FILE.trim(), "utf8")
          .trim();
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

function reloadCABundle(caFilePath?: string): void {
  cachedCAPem = undefined;
  cachedCACerts = [];
  cachedCAError = undefined;
  if (!caFilePath || caFilePath.trim().length === 0) {
    return;
  }
  const result = validateAndReadCAFile(caFilePath);
  if (!result.ok) {
    cachedCAError = result.error;
    return;
  }
  cachedCAPem = result.pem;
  cachedCACerts = result.certs;
}

function decryptStoredString(b64?: string): string | null {
  if (!b64 || !canPersistEncryptedTokens()) {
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
  tokenOrigin?: string | null;
  oidc?: PersistedOidcMeta;
  signedOut?: boolean;
}): void {
  const persisted = readPersistedState();
  const canEncrypt = canPersistEncryptedTokens();

  if (update.tokenOrigin !== undefined) {
    inMemoryTokenOrigin = update.tokenOrigin;
    if (inMemoryTokenOrigin) {
      persisted.tokenOrigin = inMemoryTokenOrigin;
    } else {
      delete persisted.tokenOrigin;
    }
  }

  if (update.accessToken !== undefined) {
    inMemoryToken =
      update.accessToken && update.accessToken.trim().length > 0
        ? update.accessToken.trim()
        : null;
    if (inMemoryToken && canEncrypt) {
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
    if (inMemoryRefreshToken && canEncrypt) {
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

  const candidateBaseUrl =
    persisted.config?.baseUrl ||
    envUrl ||
    cliSession.apiUrl ||
    envSh.apiUrl ||
    DEFAULT_BASE_URL;

  let validatedBaseUrl = DEFAULT_BASE_URL;
  try {
    validatedBaseUrl = trimTrailingSlash(
      assertHttpUrl(candidateBaseUrl, { allowHttpLoopbackOnly: true }).toString(),
    );
  } catch {
    validatedBaseUrl = DEFAULT_BASE_URL;
  }

  const candidateCA =
    persisted.config?.caFilePath ||
    envCA ||
    cliSession.caFile ||
    envSh.caFile ||
    undefined;
  if (candidateCA) {
    approvedCAPaths.add(path.resolve(candidateCA));
  }

  currentConfig = {
    baseUrl: validatedBaseUrl,
    caFilePath: candidateCA,
    defaultProjectId:
      persisted.config?.defaultProjectId ||
      envProject ||
      envSh.defaultProjectId ||
      undefined,
  };
  reloadCABundle(currentConfig.caFilePath);

  const configuredOrigin = normalizeOrigin(currentConfig.baseUrl);
  const persistedOrigin =
    normalizeOrigin(persisted.tokenOrigin) ??
    normalizeOrigin(persisted.config?.baseUrl);

  signedOutExplicitly = Boolean(persisted.signedOutExplicitly);
  if (
    configuredOrigin &&
    isTokenAllowedForOrigin(persistedOrigin, configuredOrigin)
  ) {
    inMemoryToken = decryptStoredString(persisted.encryptedTokenBase64);
    inMemoryRefreshToken = decryptStoredString(
      persisted.encryptedRefreshTokenBase64,
    );
    inMemoryTokenOrigin =
      inMemoryToken || inMemoryRefreshToken ? configuredOrigin : null;
    currentOidcMeta = persisted.oidc ? { ...persisted.oidc } : {};
  } else {
    inMemoryToken = null;
    inMemoryRefreshToken = null;
    inMemoryTokenOrigin = null;
    currentOidcMeta = {};
  }
}

function resolveAccessTokenForOrigin(targetOrigin: string): {
  token: string | null;
  source: KodemaTokenSource;
} {
  if (
    inMemoryToken &&
    inMemoryToken.trim().length > 0 &&
    isTokenAllowedForOrigin(inMemoryTokenOrigin, targetOrigin)
  ) {
    return { token: inMemoryToken.trim(), source: "stored" };
  }
  if (signedOutExplicitly) {
    return { token: null, source: "none" };
  }

  const envOrigin = normalizeOrigin(
    process.env.KODEMA_URL?.trim() ||
      process.env.KODEMA_SERVER?.trim() ||
      DEFAULT_BASE_URL,
  );
  const envToken = process.env.KODEMA_TOKEN?.trim();
  if (envToken && isTokenAllowedForOrigin(envOrigin, targetOrigin)) {
    return { token: envToken, source: "env" };
  }
  const credFile = process.env.KODEMA_CREDENTIAL_FILE?.trim();
  if (credFile && isTokenAllowedForOrigin(envOrigin, targetOrigin)) {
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
  const cliOrigin = normalizeOrigin(cliSession.apiUrl);
  if (
    cliSession.accessToken &&
    isTokenAllowedForOrigin(cliOrigin, targetOrigin)
  ) {
    return { token: cliSession.accessToken, source: "session" };
  }

  const envSh = readDefaultEnvSh();
  const envShOrigin = normalizeOrigin(envSh.apiUrl);
  if (envSh.token && isTokenAllowedForOrigin(envShOrigin, targetOrigin)) {
    return { token: envSh.token, source: "env.sh" };
  }

  return { token: null, source: "none" };
}

function resolveRefreshTokenForOrigin(targetOrigin: string): {
  refreshToken: string | null;
  tokenEndpoint?: string;
  clientId?: string;
  issuer?: string;
  revocationEndpoint?: string;
} {
  if (
    inMemoryRefreshToken &&
    isTokenAllowedForOrigin(inMemoryTokenOrigin, targetOrigin)
  ) {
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
    const cliOrigin = normalizeOrigin(cliSession.apiUrl);
    if (
      cliSession.refreshToken &&
      isTokenAllowedForOrigin(cliOrigin, targetOrigin)
    ) {
      return {
        refreshToken: cliSession.refreshToken,
        tokenEndpoint:
          cliSession.tokenEndpoint ?? currentOidcMeta.tokenEndpoint,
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
  const configuredOrigin = normalizeOrigin(currentConfig.baseUrl) ?? "";
  const { token, source } = resolveAccessTokenForOrigin(configuredOrigin);
  const { refreshToken } = resolveRefreshTokenForOrigin(configuredOrigin);
  const cliSession = readCliSession();
  const envSh = readDefaultEnvSh();

  return {
    config: { ...currentConfig },
    hasToken: token !== null,
    hasRefreshToken: refreshToken !== null,
    tokenSource: source,
    tokenStorageBackend: getTokenStorageBackend(),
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

function flattenResponseHeaders(
  rawHeaders: http.IncomingHttpHeaders,
): Record<string, string> {
  const responseHeaders: Record<string, string> = {};
  for (const [key, value] of Object.entries(rawHeaders)) {
    if (Array.isArray(value)) {
      responseHeaders[key] = value.join(", ");
    } else if (typeof value === "string") {
      responseHeaders[key] = value;
    }
  }
  return responseHeaders;
}

function buildNodeTlsOptions(url: URL): { ca?: string[] } {
  if (url.protocol === "https:" && cachedCAPem) {
    return { ca: [...tls.rootCertificates, cachedCAPem] };
  }
  return {};
}

/**
 * Performs a bounded HTTP/HTTPS request from the Electron main process using system CAs
 * plus the user-configured PEM CA file (strictly verified, never disabling TLS).
 */
function performNodeHttpRequest(options: {
  url: URL;
  method: string;
  headers?: Record<string, string>;
  body?: string;
  timeoutMs?: number;
  maxResponseBytes?: number;
}): Promise<KodemaMainResponse> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
  const maxResponseBytes =
    options.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;

  return new Promise((resolve, reject) => {
    let settled = false;
    const finishResolve = (res: KodemaMainResponse) => {
      if (settled) return;
      settled = true;
      resolve(res);
    };
    const finishReject = (err: unknown) => {
      if (settled) return;
      settled = true;
      reject(err instanceof Error ? err : new Error(String(err)));
    };

    const headers: Record<string, string> = { ...(options.headers ?? {}) };
    const bodyBuffer =
      options.body !== undefined ? Buffer.from(options.body, "utf8") : undefined;
    if (bodyBuffer) {
      headers["Content-Length"] = String(bodyBuffer.byteLength);
    }

    const transport = options.url.protocol === "https:" ? https : http;
    const nodeReq = transport.request(
      options.url,
      {
        method: options.method.toUpperCase(),
        headers,
        ...buildNodeTlsOptions(options.url),
      },
      (res) => {
        const chunks: Buffer[] = [];
        let totalBytes = 0;

        res.on("data", (chunk: Buffer) => {
          totalBytes += chunk.byteLength;
          if (totalBytes > maxResponseBytes) {
            res.destroy();
            nodeReq.destroy();
            finishReject(
              new Error(
                `Response exceeded maximum size of ${maxResponseBytes} bytes`,
              ),
            );
            return;
          }
          chunks.push(chunk);
        });

        res.on("error", finishReject);
        res.on("aborted", () => {
          finishReject(new Error("Upstream HTTP response aborted"));
        });
        res.on("end", () => {
          finishResolve({
            status: res.statusCode ?? 0,
            statusText: res.statusMessage ?? "",
            headers: flattenResponseHeaders(res.headers),
            body: Buffer.concat(chunks).toString("utf8"),
          });
        });
      },
    );

    nodeReq.setTimeout(timeoutMs, () => {
      nodeReq.destroy(
        new Error(`HTTP request timed out after ${timeoutMs}ms`),
      );
    });
    nodeReq.on("error", finishReject);

    if (bodyBuffer) {
      nodeReq.write(bodyBuffer);
    }
    nodeReq.end();
  });
}

function resolveConfiguredTargetUrl(reqPath: string): URL {
  const configured = assertHttpUrl(currentConfig.baseUrl, {
    allowHttpLoopbackOnly: true,
  });
  let targetUrl: URL;
  if (/^https?:\/\//i.test(reqPath)) {
    targetUrl = assertHttpUrl(reqPath, { allowHttpLoopbackOnly: true });
  } else {
    if (
      reqPath.startsWith("//") ||
      reqPath.startsWith("/\\") ||
      reqPath.startsWith("\\") ||
      /[\s\r\n]/.test(reqPath)
    ) {
      throw new TypeError(`Invalid desktop request path: ${reqPath}`);
    }
    targetUrl = new URL(
      reqPath.startsWith("/") ? reqPath : `/${reqPath}`,
      configured,
    );
  }

  if (targetUrl.origin !== configured.origin) {
    throw new Error(
      `Refusing cross-origin desktop bridge request to ${targetUrl.origin} (configured: ${configured.origin})`,
    );
  }
  return targetUrl;
}

function buildAuthenticatedHeaders(
  targetOrigin: string,
  req: KodemaMainRequest,
): Record<string, string> {
  const headers: Record<string, string> = { ...(req.headers ?? {}) };
  const hasAuth = Object.keys(headers).some(
    (k) => k.toLowerCase() === "authorization",
  );
  if (!hasAuth) {
    const { token } = resolveAccessTokenForOrigin(targetOrigin);
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
  }

  if (req.body !== undefined) {
    const hasCT = Object.keys(headers).some(
      (k) => k.toLowerCase() === "content-type",
    );
    if (!hasCT) {
      headers["Content-Type"] = "application/json";
    }
  }
  return headers;
}

function performMainRequest(
  req: KodemaMainRequest,
): Promise<KodemaMainResponse> {
  const targetUrl = resolveConfiguredTargetUrl(req.path);
  const headers = buildAuthenticatedHeaders(targetUrl.origin, req);

  return performNodeHttpRequest({
    url: targetUrl,
    method: req.method,
    headers,
    body: req.body,
  });
}

function abortStreamsForWebContents(webContentsId: number): void {
  for (const [streamId, entry] of activeStreams.entries()) {
    if (entry.webContentsId === webContentsId) {
      entry.cleanup();
      activeStreams.delete(streamId);
    }
  }
}

function ensureWebContentsStreamCleanupHook(sender: Electron.WebContents): void {
  const id = sender.id;
  if (hookedWebContents.has(id)) {
    return;
  }
  hookedWebContents.add(id);
  const cleanupAll = () => {
    abortStreamsForWebContents(id);
  };
  sender.once("destroyed", () => {
    hookedWebContents.delete(id);
    cleanupAll();
  });
  sender.on("render-process-gone", cleanupAll);
  sender.on("did-start-navigation", (_e, _url, isInPlace) => {
    if (!isInPlace) {
      cleanupAll();
    }
  });
}

function openMainStream(
  event: IpcMainInvokeEvent,
  streamId: string,
  req: KodemaMainRequest,
): Promise<KodemaStreamOpenResult> {
  if (typeof streamId !== "string" || streamId.trim().length === 0) {
    return Promise.reject(new TypeError("streamId must be a non-empty string"));
  }
  if (activeStreams.has(streamId)) {
    return Promise.reject(new Error(`Stream ${streamId} is already open`));
  }

  const targetUrl = resolveConfiguredTargetUrl(req.path);
  const headers = buildAuthenticatedHeaders(targetUrl.origin, req);
  const bodyBuffer =
    req.body !== undefined ? Buffer.from(req.body, "utf8") : undefined;
  if (bodyBuffer) {
    headers["Content-Length"] = String(bodyBuffer.byteLength);
  }

  const sender = event.sender;
  ensureWebContentsStreamCleanupHook(sender);

  return new Promise<KodemaStreamOpenResult>((resolve, reject) => {
    let headersResolved = false;
    let closed = false;

    const transport = targetUrl.protocol === "https:" ? https : http;
    const nodeReq = transport.request(
      targetUrl,
      {
        method: req.method.toUpperCase(),
        headers,
        ...buildNodeTlsOptions(targetUrl),
      },
      (res) => {
        if (closed) {
          res.destroy();
          return;
        }
        const entry = activeStreams.get(streamId);
        if (entry) {
          entry.res = res;
        }

        const chunkChannel = `kodema:stream:chunk:${streamId}`;
        const endChannel = `kodema:stream:end:${streamId}`;
        const errorChannel = `kodema:stream:error:${streamId}`;

        res.on("data", (chunk: Buffer) => {
          if (closed || sender.isDestroyed()) {
            return;
          }
          sender.send(
            chunkChannel,
            new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength),
          );
        });

        res.on("end", () => {
          if (closed) {
            return;
          }
          closed = true;
          activeStreams.delete(streamId);
          if (!sender.isDestroyed()) {
            sender.send(endChannel);
          }
        });

        res.on("error", (err) => {
          if (closed) {
            return;
          }
          closed = true;
          activeStreams.delete(streamId);
          if (!sender.isDestroyed()) {
            sender.send(
              errorChannel,
              err instanceof Error ? err.message : String(err),
            );
          }
        });

        res.on("close", () => {
          if (closed) {
            return;
          }
          closed = true;
          activeStreams.delete(streamId);
          if (!sender.isDestroyed()) {
            sender.send(endChannel);
          }
        });

        headersResolved = true;
        resolve({
          status: res.statusCode ?? 0,
          statusText: res.statusMessage ?? "",
          headers: flattenResponseHeaders(res.headers),
        });
      },
    );

    const cleanup = () => {
      if (closed) {
        return;
      }
      closed = true;
      const entry = activeStreams.get(streamId);
      activeStreams.delete(streamId);
      try {
        entry?.res?.destroy();
      } catch {
        // ignore
      }
      try {
        nodeReq.destroy();
      } catch {
        // ignore
      }
    };

    activeStreams.set(streamId, {
      req: nodeReq,
      webContentsId: sender.id,
      cleanup,
    });

    // Enforce connect/header timeout only until headers arrive; once open, SSE stays alive.
    const connectTimer = setTimeout(() => {
      if (!headersResolved && !closed) {
        const err = new Error(
          `SSE connection timed out after ${DEFAULT_REQUEST_TIMEOUT_MS}ms`,
        );
        cleanup();
        reject(err);
      }
    }, DEFAULT_REQUEST_TIMEOUT_MS);

    nodeReq.once("response", () => {
      clearTimeout(connectTimer);
    });

    nodeReq.on("error", (err) => {
      clearTimeout(connectTimer);
      if (closed) {
        return;
      }
      closed = true;
      activeStreams.delete(streamId);
      if (!headersResolved) {
        reject(err);
      } else if (!sender.isDestroyed()) {
        sender.send(
          `kodema:stream:error:${streamId}`,
          err instanceof Error ? err.message : String(err),
        );
      }
    });

    if (bodyBuffer) {
      nodeReq.write(bodyBuffer);
    }
    nodeReq.end();
  });
}

function abortMainStream(streamId: string): void {
  const entry = activeStreams.get(streamId);
  if (entry) {
    entry.cleanup();
    activeStreams.delete(streamId);
  }
}

async function discoverOidcConfiguration(
  baseUrlOverride?: string,
): Promise<KodemaDiscoveryDocument | null> {
  const base = assertHttpUrl(baseUrlOverride ?? currentConfig.baseUrl, {
    allowHttpLoopbackOnly: true,
  });
  const url = new URL("/.well-known/kodema-configuration", base);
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

async function probeTargetConnection(
  targetUrlOverride?: string,
): Promise<KodemaProbeResult> {
  const base = assertHttpUrl(targetUrlOverride ?? currentConfig.baseUrl, {
    allowHttpLoopbackOnly: true,
  });
  const configuredOrigin = normalizeOrigin(currentConfig.baseUrl);
  const headers: Record<string, string> = { Accept: "application/json" };

  // Never send stored credentials when probing a different origin than the active session.
  if (configuredOrigin && base.origin === configuredOrigin) {
    const { token } = resolveAccessTokenForOrigin(base.origin);
    if (token) {
      headers.Authorization = `Bearer ${token}`;
    }
  }

  let discovery: KodemaDiscoveryDocument | null = null;
  const discoveryPromise = discoverOidcConfiguration(base.toString()).catch(
    () => null,
  );

  try {
    const whoamiUrl = new URL("/api/v1/whoami", base);
    const res = await performNodeHttpRequest({
      url: whoamiUrl,
      method: "GET",
      headers,
    });
    discovery = await discoveryPromise;

    if (res.status >= 200 && res.status < 300) {
      const parsed = JSON.parse(res.body) as { body?: unknown };
      const whoami =
        parsed && typeof parsed === "object" && "body" in parsed
          ? parsed.body
          : parsed;
      return { ok: true, status: res.status, whoami, discovery };
    }

    let message = res.statusText || `HTTP ${res.status}`;
    try {
      const errBody = JSON.parse(res.body) as {
        code?: string;
        message?: string;
      };
      if (errBody && typeof errBody === "object") {
        const code = typeof errBody.code === "string" ? errBody.code : "";
        const msg = typeof errBody.message === "string" ? errBody.message : "";
        if (code && msg) {
          message = `${res.status} ${code}: ${msg}`;
        } else if (msg) {
          message = `${res.status}: ${msg}`;
        }
      }
    } catch {
      if (res.body.trim().length > 0) {
        message = `${res.status}: ${res.body.trim()}`;
      }
    }
    return { ok: false, status: res.status, discovery, error: message };
  } catch (err) {
    discovery = await discoveryPromise;
    return {
      ok: false,
      status: 0,
      discovery,
      error:
        err instanceof Error
          ? err.message
          : "Failed to reach Kodema control plane",
    };
  }
}

interface OAuthTokenResponse {
  access_token?: string;
  refresh_token?: string;
  id_token?: string;
  expires_in?: number;
  token_type?: string;
  error?: string;
  error_description?: string;
}

async function postOAuthForm(
  endpoint: string,
  params: Record<string, string>,
): Promise<{ status: number; data: Record<string, unknown> }> {
  const validatedUrl = assertHttpUrl(endpoint, {
    allowHttpLoopbackOnly: true,
  });
  const formBody = new URLSearchParams(params).toString();
  const res = await performNodeHttpRequest({
    url: validatedUrl,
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
    origin: string;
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
    tokenOrigin: meta.origin,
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
 * Returns `true` when refreshed, keeping raw tokens isolated in Electron main.
 */
async function refreshAccessTokenSingleFlight(): Promise<boolean> {
  if (refreshInFlight) {
    return refreshInFlight;
  }

  let run: Promise<boolean> | null = null;
  run = (async (): Promise<boolean> => {
    try {
      await Promise.resolve();
      const targetOrigin = normalizeOrigin(currentConfig.baseUrl);
      if (!targetOrigin) {
        return false;
      }
      const resolved = resolveRefreshTokenForOrigin(targetOrigin);
      if (!resolved.refreshToken) {
        return false;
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
          return false;
        }
      }

      if (!tokenEndpoint || !clientId) {
        return false;
      }

      const { status, data } = await postOAuthForm(tokenEndpoint, {
        grant_type: "refresh_token",
        refresh_token: resolved.refreshToken,
        client_id: clientId,
      });

      const tokenResp = data as unknown as OAuthTokenResponse;
      if (status < 200 || status >= 300 || !tokenResp.access_token) {
        if (tokenResp.error === "invalid_grant") {
          persistCredentials({ refreshToken: null });
        }
        return false;
      }

      // Guard against config changing while refresh was in flight.
      if (normalizeOrigin(currentConfig.baseUrl) !== targetOrigin) {
        return false;
      }

      saveOAuthTokenResponse(tokenResp, {
        origin: targetOrigin,
        issuer,
        clientId,
        tokenEndpoint,
        revocationEndpoint,
      });
      return true;
    } catch {
      return false;
    } finally {
      if (refreshInFlight === run) {
        refreshInFlight = null;
      }
    }
  })();

  refreshInFlight = run;
  return run;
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
  if (pkceLoginInFlight) {
    return pkceLoginInFlight;
  }

  let run: Promise<KodemaOidcLoginResult> | null = null;
  run = (async (): Promise<KodemaOidcLoginResult> => {
    try {
      await Promise.resolve();
      const targetOrigin = normalizeOrigin(currentConfig.baseUrl);
      if (!targetOrigin) {
        return {
          ok: false,
          hasRefreshToken: Boolean(inMemoryRefreshToken),
          error: "Configured control-plane baseUrl is invalid",
        };
      }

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
          error:
            "OIDC discovery document is missing authorization_endpoint or token_endpoint",
        };
      }

      const authEndpointUrl = assertHttpUrl(discovery.authorization_endpoint, {
        allowHttpLoopbackOnly: true,
      });
      assertHttpUrl(discovery.token_endpoint, { allowHttpLoopbackOnly: true });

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
      const closeServer = () => {
        const srv = serverRef.current;
        if (!srv) return;
        serverRef.current = null;
        try {
          srv.close();
          srv.closeAllConnections?.();
        } catch {
          // ignore
        }
      };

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
            closeServer();
            fn();
          };

          const timeout = setTimeout(() => {
            finish(() =>
              reject(
                new Error("Sign-in timed out waiting for browser callback"),
              ),
            );
          }, PKCE_TIMEOUT_MS);

          const server = http.createServer((req, res) => {
            const reqUrl = new URL(req.url ?? "/", "http://127.0.0.1");
            if (reqUrl.pathname !== "/callback") {
              res.writeHead(404, {
                "Content-Type": "text/plain",
                Connection: "close",
              });
              res.end("Not found");
              return;
            }

            const error = reqUrl.searchParams.get("error");
            const errorDesc = reqUrl.searchParams.get("error_description");
            const state = reqUrl.searchParams.get("state");
            const code = reqUrl.searchParams.get("code");

            const stateValid =
              typeof state === "string" &&
              timingSafeEqualStrings(state, expectedState);

            // Ignore invalid/spoofed requests without aborting the active login session.
            if (!stateValid) {
              res.writeHead(400, {
                "Content-Type": "text/html; charset=utf-8",
                Connection: "close",
              });
              res.end(
                renderCallbackHtml(
                  "Invalid Callback",
                  "State mismatch. Please complete sign-in from the browser tab opened by Kodema.",
                  false,
                ),
              );
              return;
            }

            if (error) {
              res.writeHead(400, {
                "Content-Type": "text/html; charset=utf-8",
                Connection: "close",
              });
              res.end(
                renderCallbackHtml(
                  "Sign-In Failed",
                  errorDesc || error,
                  false,
                ),
              );
              finish(() =>
                reject(new Error(errorDesc || `OAuth error: ${error}`)),
              );
              return;
            }

            if (!code) {
              res.writeHead(400, {
                "Content-Type": "text/html; charset=utf-8",
                Connection: "close",
              });
              res.end(
                renderCallbackHtml(
                  "Invalid Callback",
                  "Missing authorization code.",
                  false,
                ),
              );
              return;
            }

            const addr = server.address() as AddressInfo | null;
            const redirectUri = `http://127.0.0.1:${addr?.port ?? 0}/callback`;

            res.writeHead(200, {
              "Content-Type": "text/html; charset=utf-8",
              Connection: "close",
            });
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

            const authUrl = new URL(authEndpointUrl.toString());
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

        if (typeof tokenResp.id_token === "string" && tokenResp.id_token.length > 0) {
          verifyIdTokenClaims(tokenResp.id_token, {
            nonce,
            issuer: discovery.issuer,
            clientId: discovery.client_id,
          });
        }

        const saved = saveOAuthTokenResponse(tokenResp, {
          origin: targetOrigin,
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
        closeServer();
        return {
          ok: false,
          hasRefreshToken: Boolean(inMemoryRefreshToken),
          error:
            err instanceof Error ? err.message : "OIDC PKCE login failed",
        };
      }
    } finally {
      if (pkceLoginInFlight === run) {
        pkceLoginInFlight = null;
      }
    }
  })();

  pkceLoginInFlight = run;
  return run;
}

async function startDeviceAuthFlow(): Promise<KodemaDeviceAuthPrompt> {
  const targetOrigin = normalizeOrigin(currentConfig.baseUrl);
  if (!targetOrigin) {
    throw new Error("Configured control-plane baseUrl is invalid");
  }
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

  const validatedVerificationUri = assertHttpUrl(verificationUri, {
    allowHttpLoopbackOnly: true,
  }).toString();
  const validatedVerificationUriComplete = verificationUriComplete
    ? assertHttpUrl(verificationUriComplete, {
        allowHttpLoopbackOnly: true,
      }).toString()
    : undefined;

  const pollId = randomUUID();
  pendingDeviceAuths.set(pollId, {
    deviceCode,
    tokenEndpoint: discovery.token_endpoint,
    clientId: discovery.client_id,
    issuer: discovery.issuer,
    revocationEndpoint: discovery.revocation_endpoint,
    origin: targetOrigin,
    intervalSec: interval,
    expiresAtMs: Date.now() + expiresIn * 1000,
    cancelled: false,
  });

  return {
    pollId,
    userCode,
    verificationUri: validatedVerificationUri,
    ...(validatedVerificationUriComplete
      ? { verificationUriComplete: validatedVerificationUriComplete }
      : {}),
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
          origin: pending.origin,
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
  const configuredOrigin = normalizeOrigin(currentConfig.baseUrl) ?? "";
  const { refreshToken, revocationEndpoint, clientId } =
    resolveRefreshTokenForOrigin(configuredOrigin);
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
    tokenOrigin: null,
    accessToken: null,
    refreshToken: null,
    oidc: {},
    signedOut: true,
  });
  return buildBootstrapState();
}

function registerIpcHandlers(): void {
  ipcMain.handle("kodema:get-bootstrap", (event): KodemaBootstrapState => {
    assertTrustedSender(event);
    return buildBootstrapState();
  });

  ipcMain.handle(
    "kodema:set-config",
    (event, patch: Partial<KodemaConnectionConfig>): KodemaBootstrapState => {
      assertTrustedSender(event);

      const prevOrigin = normalizeOrigin(currentConfig.baseUrl);
      const nextBaseUrl =
        patch.baseUrl !== undefined
          ? trimTrailingSlash(
              assertHttpUrl(patch.baseUrl, {
                allowHttpLoopbackOnly: true,
              }).toString(),
            )
          : currentConfig.baseUrl;
      const nextOrigin = normalizeOrigin(nextBaseUrl);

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
        baseUrl: nextBaseUrl,
        caFilePath: nextCaPath,
        defaultProjectId: nextProject,
      };
      reloadCABundle(currentConfig.caFilePath);

      if (prevOrigin && nextOrigin && prevOrigin !== nextOrigin) {
        // Prevent cross-server token leakage when switching to a different control-plane origin.
        persistCredentials({
          tokenOrigin: null,
          accessToken: null,
          refreshToken: null,
          oidc: {},
        });
      } else {
        const persisted = readPersistedState();
        writePersistedState({
          ...persisted,
          config: currentConfig,
        });
      }
      return buildBootstrapState();
    },
  );

  ipcMain.handle(
    "kodema:pick-ca-file",
    async (event): Promise<string | null> => {
      assertTrustedSender(event);
      const win =
        BrowserWindow.fromWebContents(event.sender) ??
        BrowserWindow.getFocusedWindow() ??
        BrowserWindow.getAllWindows()[0];
      const result = win
        ? await dialog.showOpenDialog(win, {
            title: "Select Kodema CA Certificate (PEM)",
            properties: ["openFile"],
            filters: [
              { name: "PEM Certificates", extensions: ["pem", "crt", "cer"] },
            ],
          })
        : await dialog.showOpenDialog({
            title: "Select Kodema CA Certificate (PEM)",
            properties: ["openFile"],
            filters: [
              { name: "PEM Certificates", extensions: ["pem", "crt", "cer"] },
            ],
          });
      if (result.canceled || result.filePaths.length === 0) {
        return null;
      }
      const chosen = result.filePaths[0] ?? null;
      if (chosen) {
        approvedCAPaths.add(path.resolve(chosen));
      }
      return chosen;
    },
  );

  ipcMain.handle(
    "kodema:set-token",
    (event, token: string | null): KodemaBootstrapState => {
      assertTrustedSender(event);
      const cleaned = token && token.trim().length > 0 ? token.trim() : null;
      const configuredOrigin = normalizeOrigin(currentConfig.baseUrl);
      persistCredentials({
        tokenOrigin: cleaned ? configuredOrigin : null,
        accessToken: cleaned,
        signedOut: cleaned === null,
      });
      return buildBootstrapState();
    },
  );

  ipcMain.handle("kodema:refresh-token", (event): Promise<boolean> => {
    assertTrustedSender(event);
    return refreshAccessTokenSingleFlight();
  });

  ipcMain.handle(
    "kodema:discover-oidc",
    (event): Promise<KodemaDiscoveryDocument | null> => {
      assertTrustedSender(event);
      return discoverOidcConfiguration();
    },
  );

  ipcMain.handle(
    "kodema:probe-connection",
    (event, targetUrl?: string): Promise<KodemaProbeResult> => {
      assertTrustedSender(event);
      return probeTargetConnection(targetUrl);
    },
  );

  ipcMain.handle(
    "kodema:login-oidc-pkce",
    (
      event,
      options?: KodemaOidcLoginOptions,
    ): Promise<KodemaOidcLoginResult> => {
      assertTrustedSender(event);
      return runOidcPkceLogin(options);
    },
  );

  ipcMain.handle(
    "kodema:start-device-auth",
    (event): Promise<KodemaDeviceAuthPrompt> => {
      assertTrustedSender(event);
      return startDeviceAuthFlow();
    },
  );

  ipcMain.handle(
    "kodema:poll-device-auth",
    (event, pollId: string): Promise<KodemaOidcLoginResult> => {
      assertTrustedSender(event);
      return pollDeviceAuthFlow(pollId);
    },
  );

  ipcMain.handle("kodema:cancel-device-auth", (event, pollId: string): void => {
    assertTrustedSender(event);
    const pending = pendingDeviceAuths.get(pollId);
    if (pending) {
      pending.cancelled = true;
    }
  });

  ipcMain.handle("kodema:sign-out", (event): Promise<KodemaBootstrapState> => {
    assertTrustedSender(event);
    return signOutSession();
  });

  ipcMain.handle(
    "kodema:request",
    (event, req: KodemaMainRequest): Promise<KodemaMainResponse> => {
      assertTrustedSender(event);
      return performMainRequest(req);
    },
  );

  ipcMain.handle(
    "kodema:stream-open",
    (
      event,
      streamId: string,
      req: KodemaMainRequest,
    ): Promise<KodemaStreamOpenResult> => {
      assertTrustedSender(event);
      return openMainStream(event, streamId, req);
    },
  );

  ipcMain.handle("kodema:stream-abort", (event, streamId: string): void => {
    assertTrustedSender(event);
    abortMainStream(streamId);
  });

  ipcMain.handle("kodema:open-external", async (event, url: string) => {
    assertTrustedSender(event);
    const parsed = assertHttpUrl(url, { allowHttpLoopbackOnly: false });
    await shell.openExternal(parsed.toString());
  });
}

function configureSessionSecurity(): void {
  session.defaultSession.setPermissionRequestHandler((_wc, _perm, cb) => {
    cb(false);
  });
  session.defaultSession.setPermissionCheckHandler(() => false);

  const devServerUrl = process.env.VITE_DEV_SERVER_URL?.trim();
  const cspHeader = devServerUrl
    ? "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: https:; connect-src 'self' ws://127.0.0.1:* ws://localhost:* http://127.0.0.1:* http://localhost:*; object-src 'none'; base-uri 'self'; form-action 'self';"
    : PROD_CSP;

  session.defaultSession.webRequest.onHeadersReceived((details, callback) => {
    const headers = { ...(details.responseHeaders ?? {}) };
    headers["Content-Security-Policy"] = [cspHeader];
    callback({ responseHeaders: headers });
  });
}

function createMainWindow(): BrowserWindow {
  const allowed = allowedRendererConfig();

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

  win.webContents.setWindowOpenHandler(({ url }) => {
    try {
      const parsed = assertHttpUrl(url, { allowHttpLoopbackOnly: false });
      void shell.openExternal(parsed.toString());
    } catch {
      // Ignore disallowed URLs
    }
    return { action: "deny" };
  });

  win.webContents.on("will-navigate", (event, url) => {
    if (!isAllowedRendererUrl(url, allowed)) {
      event.preventDefault();
    }
  });

  win.webContents.on("will-redirect", (event, url) => {
    if (!isAllowedRendererUrl(url, allowed)) {
      event.preventDefault();
    }
  });

  if (allowed.devServerUrl) {
    void win.loadURL(allowed.devServerUrl);
  } else {
    void win.loadFile(allowed.prodIndexFilePath);
  }

  return win;
}

void app.whenReady().then(() => {
  bootstrapConfigAndToken();
  configureSessionSecurity();
  registerIpcHandlers();
  createMainWindow();

  app.on("activate", () => {
    if (BrowserWindow.getAllWindows().length === 0) {
      createMainWindow();
    }
  });
});

app.on("window-all-closed", () => {
  for (const entry of activeStreams.values()) {
    entry.cleanup();
  }
  activeStreams.clear();
  if (process.platform !== "darwin") {
    app.quit();
  }
});
