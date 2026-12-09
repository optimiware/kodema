import {
  app,
  BrowserWindow,
  ipcMain,
  safeStorage,
  shell,
} from "electron";
import { X509Certificate } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import https from "node:https";
import os from "node:os";
import path from "node:path";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaMainRequest,
  KodemaMainResponse,
} from "./types";

const DEFAULT_BASE_URL = "https://127.0.0.1:8443";

interface PersistedDesktopState {
  config?: Partial<KodemaConnectionConfig>;
  encryptedTokenBase64?: string;
}

let currentConfig: KodemaConnectionConfig = {
  baseUrl: DEFAULT_BASE_URL,
};
let inMemoryToken: string | null = null;
let cachedCAPem: string | undefined;
let cachedCACerts: X509Certificate[] = [];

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

function readCliSession(): {
  apiUrl?: string;
  accessToken?: string;
  caFile?: string;
} {
  try {
    const raw = fs.readFileSync(defaultCliSessionPath(), "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    return {
      apiUrl:
        typeof parsed.api_url === "string"
          ? parsed.api_url
          : typeof parsed.server_url === "string"
            ? parsed.server_url
            : undefined,
      accessToken:
        typeof parsed.access_token === "string"
          ? parsed.access_token
          : undefined,
      caFile:
        typeof parsed.ca_file === "string" ? parsed.ca_file : undefined,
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
  if (!caFilePath) {
    return;
  }
  try {
    const pem = fs.readFileSync(caFilePath, "utf8");
    cachedCAPem = pem;
    cachedCACerts = parsePemCertificates(pem);
  } catch {
    // Missing or unreadable CA path; fall back to system root CAs.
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

function bootstrapConfigAndToken(): void {
  const persisted = readPersistedState();
  const cliSession = readCliSession();

  const envUrl =
    process.env.KODEMA_URL?.trim() || process.env.KODEMA_SERVER?.trim();
  const envCA = process.env.KODEMA_CA_FILE?.trim();
  const envProject = process.env.KODEMA_DEFAULT_PROJECT?.trim();

  currentConfig = {
    baseUrl: trimTrailingSlash(
      persisted.config?.baseUrl ||
        envUrl ||
        cliSession.apiUrl ||
        DEFAULT_BASE_URL,
    ),
    caFilePath:
      persisted.config?.caFilePath || envCA || cliSession.caFile || undefined,
    defaultProjectId:
      persisted.config?.defaultProjectId || envProject || undefined,
  };
  reloadCABundle(currentConfig.caFilePath);

  if (persisted.encryptedTokenBase64 && safeStorage.isEncryptionAvailable()) {
    try {
      inMemoryToken = safeStorage.decryptString(
        Buffer.from(persisted.encryptedTokenBase64, "base64"),
      );
    } catch {
      inMemoryToken = null;
    }
  }
}

function resolveAccessToken(): {
  token: string | null;
  source: KodemaBootstrapState["tokenSource"];
} {
  if (inMemoryToken && inMemoryToken.trim().length > 0) {
    return { token: inMemoryToken.trim(), source: "stored" };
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
  if (cliSession.accessToken && cliSession.accessToken.trim().length > 0) {
    return { token: cliSession.accessToken.trim(), source: "session" };
  }
  return { token: null, source: "none" };
}

function performMainRequest(
  req: KodemaMainRequest,
): Promise<KodemaMainResponse> {
  return new Promise((resolve, reject) => {
    const configuredOrigin = new URL(currentConfig.baseUrl).origin;
    const targetUrl = /^https?:\/\//i.test(req.path)
      ? new URL(req.path)
      : new URL(
          req.path.startsWith("/") ? req.path : `/${req.path}`,
          currentConfig.baseUrl,
        );

    if (targetUrl.origin !== configuredOrigin) {
      reject(
        new Error(
          `Refusing cross-origin desktop bridge request to ${targetUrl.origin} (configured: ${configuredOrigin})`,
        ),
      );
      return;
    }

    const headers: Record<string, string> = { ...(req.headers ?? {}) };
    const { token } = resolveAccessToken();
    const hasAuth = Object.keys(headers).some(
      (k) => k.toLowerCase() === "authorization",
    );
    if (token && !hasAuth) {
      headers.Authorization = `Bearer ${token}`;
    }

    const bodyBuffer =
      req.body !== undefined ? Buffer.from(req.body, "utf8") : undefined;
    if (bodyBuffer) {
      headers["Content-Length"] = String(bodyBuffer.byteLength);
      const hasCT = Object.keys(headers).some(
        (k) => k.toLowerCase() === "content-type",
      );
      if (!hasCT) {
        headers["Content-Type"] = "application/json";
      }
    }

    const transport = targetUrl.protocol === "https:" ? https : http;
    const nodeReq = transport.request(
      targetUrl,
      {
        method: req.method.toUpperCase(),
        headers,
        ...(targetUrl.protocol === "https:" && cachedCAPem
          ? { ca: cachedCAPem }
          : {}),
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

function registerIpcHandlers(): void {
  ipcMain.handle("kodema:get-bootstrap", (): KodemaBootstrapState => {
    const { token, source } = resolveAccessToken();
    return {
      config: { ...currentConfig },
      hasToken: token !== null,
      tokenSource: source,
    };
  });

  ipcMain.handle(
    "kodema:set-config",
    (_event, patch: Partial<KodemaConnectionConfig>): KodemaConnectionConfig => {
      currentConfig = {
        ...currentConfig,
        ...patch,
        baseUrl: trimTrailingSlash(patch.baseUrl ?? currentConfig.baseUrl),
      };
      reloadCABundle(currentConfig.caFilePath);
      const persisted = readPersistedState();
      writePersistedState({
        ...persisted,
        config: currentConfig,
      });
      return { ...currentConfig };
    },
  );

  ipcMain.handle("kodema:get-token", (): string | null => {
    return resolveAccessToken().token;
  });

  ipcMain.handle(
    "kodema:set-token",
    (_event, token: string | null): void => {
      inMemoryToken = token && token.trim().length > 0 ? token.trim() : null;
      const persisted = readPersistedState();
      if (inMemoryToken && safeStorage.isEncryptionAvailable()) {
        persisted.encryptedTokenBase64 = safeStorage
          .encryptString(inMemoryToken)
          .toString("base64");
      } else {
        delete persisted.encryptedTokenBase64;
      }
      writePersistedState(persisted);
    },
  );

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
    width: 1360,
    height: 860,
    minWidth: 960,
    minHeight: 620,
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

app.on("certificate-error", (event, _webContents, url, _error, certificate, callback) => {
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
});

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
