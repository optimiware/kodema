export interface KodemaConnectionConfig {
  /** Control-plane base URL, e.g. "https://127.0.0.1:8443". */
  baseUrl: string;
  /** Optional path to a PEM CA certificate bundle (e.g. KODEMA_CA_FILE from `kodema up`). */
  caFilePath?: string;
  /** Optional default project ID bootstrapped from KODEMA_DEFAULT_PROJECT or session. */
  defaultProjectId?: string;
}

export type KodemaTokenSource = "stored" | "env" | "session" | "env.sh" | "none";

export type KodemaTokenStorageBackend =
  | "keychain"
  | "basic_text"
  | "memory_only";

export interface KodemaDiscoveryDocument {
  api_url: string;
  audience: string;
  authorization_endpoint: string;
  client_id: string;
  device_authorization_endpoint: string;
  issuer: string;
  revocation_endpoint: string;
  scopes: string[];
  token_endpoint: string;
}

export interface KodemaBootstrapState {
  config: KodemaConnectionConfig;
  hasToken: boolean;
  hasRefreshToken: boolean;
  tokenSource: KodemaTokenSource;
  tokenStorageBackend: KodemaTokenStorageBackend;
  caLoaded: boolean;
  caCertCount: number;
  caError?: string;
  oidcIssuer?: string;
  tokenExpiresAt?: string;
  detectedEnvShPath?: string;
  detectedSessionPath?: string;
}

export interface KodemaOidcLoginOptions {
  /** Optional persona hint for local `kodema up` DevIssuer (e.g. "admin", "engineer"). */
  persona?: string;
  /** Pass prompt=select_account so the local DevIssuer shows its persona picker. */
  promptSelectAccount?: boolean;
}

export interface KodemaOidcLoginResult {
  ok: boolean;
  hasRefreshToken: boolean;
  expiresAt?: string;
  issuer?: string;
  error?: string;
}

export interface KodemaDeviceAuthPrompt {
  pollId: string;
  userCode: string;
  verificationUri: string;
  verificationUriComplete?: string;
  expiresIn: number;
  interval: number;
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

export interface KodemaStreamOpenResult {
  status: number;
  statusText: string;
  headers: Record<string, string>;
}

export interface KodemaStreamHandlers {
  onChunk: (chunk: Uint8Array) => void;
  onEnd: () => void;
  onError: (message: string) => void;
}

export interface KodemaProbeResult {
  ok: boolean;
  status: number;
  whoami?: unknown;
  discovery?: KodemaDiscoveryDocument | null;
  error?: string;
}

export interface KodemaDesktopBridge {
  readonly isElectron: true;
  getBootstrap(): Promise<KodemaBootstrapState>;
  setConfig(patch: Partial<KodemaConnectionConfig>): Promise<KodemaBootstrapState>;
  pickCAFile(): Promise<string | null>;
  setAccessToken(token: string | null): Promise<KodemaBootstrapState>;
  /**
   * Single-flight OIDC refresh token exchange in the Electron main process.
   * Returns `true` if a refreshed access token is now stored in main, or `false` otherwise.
   * Raw tokens remain isolated in Electron main and are never returned to the renderer.
   */
  refreshAccessToken(): Promise<boolean>;
  /** Discovers OIDC endpoints from `GET /.well-known/kodema-configuration`. */
  discoverOidc(): Promise<KodemaDiscoveryDocument | null>;
  /**
   * Probes `/api/v1/whoami` and `/.well-known/kodema-configuration` against `targetUrl`
   * (or the configured `baseUrl`). Never attaches stored Bearer tokens when probing a
   * different origin than the active session origin.
   */
  probeConnection(targetUrl?: string): Promise<KodemaProbeResult>;
  /** Runs OAuth2 Authorization Code + PKCE (S256) login via system browser + loopback callback. */
  loginOidcPkce(options?: KodemaOidcLoginOptions): Promise<KodemaOidcLoginResult>;
  /** Starts OAuth2 Device Authorization Grant and returns the user code & verification URI. */
  startDeviceAuth(): Promise<KodemaDeviceAuthPrompt>;
  /** Polls a pending Device Authorization flow until approved, expired, or cancelled. */
  pollDeviceAuth(pollId: string): Promise<KodemaOidcLoginResult>;
  /** Cancels a pending Device Authorization poll loop. */
  cancelDeviceAuth(pollId: string): Promise<void>;
  /** Revokes refresh token if supported and clears stored credentials. */
  signOut(): Promise<KodemaBootstrapState>;
  /**
   * Executes a single buffered HTTP(S) request in the Electron main process using the configured
   * CA bundle and origin-scoped Bearer token. Supports GET requests with JSON envelopes (e.g.
   * `execution.logs.read`, filtered `thread.list`) and avoids cross-origin CORS restrictions.
   */
  request(req: KodemaMainRequest): Promise<KodemaMainResponse>;
  /**
   * Opens a streaming HTTP(S) connection (e.g. SSE) in the Electron main process using the
   * configured CA bundle and origin-scoped Bearer token, forwarding chunks via IPC.
   */
  openStream(
    streamId: string,
    req: KodemaMainRequest,
    handlers: KodemaStreamHandlers,
  ): Promise<KodemaStreamOpenResult>;
  /** Aborts an active or connecting streaming HTTP(S) request and cleans up IPC listeners. */
  abortStream(streamId: string): Promise<void>;
  openExternal(url: string): Promise<void>;
}
