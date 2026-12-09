export interface KodemaConnectionConfig {
  /** Control-plane base URL, e.g. "https://127.0.0.1:8443". */
  baseUrl: string;
  /** Optional path to a PEM CA certificate bundle (e.g. KODEMA_CA_FILE from `kodema up`). */
  caFilePath?: string;
  /** Optional default project ID bootstrapped from KODEMA_DEFAULT_PROJECT or session. */
  defaultProjectId?: string;
}

export interface KodemaBootstrapState {
  config: KodemaConnectionConfig;
  hasToken: boolean;
  tokenSource: "stored" | "env" | "session" | "none";
}

export interface KodemaMainRequest {
  method: string;
  /** Relative path (e.g. "/api/v1/projects") or absolute URL matching configured origin. */
  path: string;
  headers?: Record<string, string>;
  /** Raw JSON/text body (also permitted on GET for Kodema registry envelopes). */
  body?: string;
}

export interface KodemaMainResponse {
  status: number;
  statusText: string;
  headers: Record<string, string>;
  body: string;
}

export interface KodemaDesktopBridge {
  readonly isElectron: true;
  getBootstrap(): Promise<KodemaBootstrapState>;
  setConfig(patch: Partial<KodemaConnectionConfig>): Promise<KodemaConnectionConfig>;
  getAccessToken(): Promise<string | null>;
  setAccessToken(token: string | null): Promise<void>;
  /**
   * Executes a single HTTP(S) request in the Electron main process using the configured
   * CA bundle and Bearer token. Supports GET requests with JSON envelopes (e.g.
   * `execution.logs.read`, filtered `task.list`) that Chromium `fetch()` forbids.
   */
  request(req: KodemaMainRequest): Promise<KodemaMainResponse>;
  openExternal(url: string): Promise<void>;
}
