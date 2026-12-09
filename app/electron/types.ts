export interface KodemaConnectionConfig {
  /** Control-plane base URL, e.g. "https://127.0.0.1:8443". */
  baseUrl: string;
  /** Optional path to a PEM CA certificate bundle (e.g. KODEMA_CA_FILE from `kodema up`). */
  caFilePath?: string;
  /** Optional default project ID bootstrapped from KODEMA_DEFAULT_PROJECT or session. */
  defaultProjectId?: string;
}

export type KodemaTokenSource = "stored" | "env" | "session" | "env.sh" | "none";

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

export interface KodemaDesktopBridge {
  readonly isElectron: true;
  getBootstrap(): Promise<KodemaBootstrapState>;
  setConfig(patch: Partial<KodemaConnectionConfig>): Promise<KodemaBootstrapState>;
  pickCAFile(): Promise<string | null>;
  getAccessToken(): Promise<string | null>;
  setAccessToken(token: string | null): Promise<KodemaBootstrapState>;
  /**
   * Single-flight OIDC refresh token exchange in the Electron main process.
   * Returns the refreshed access token, or `null` if no refresh token is available or refresh failed.
   */
  refreshAccessToken(): Promise<string | null>;
  /** Discovers OIDC endpoints from `GET /.well-known/kodema-configuration`. */
  discoverOidc(): Promise<KodemaDiscoveryDocument | null>;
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
   * Executes a single HTTP(S) request in the Electron main process using the configured
   * CA bundle and Bearer token. Supports GET requests with JSON envelopes (e.g.
   * `execution.logs.read`, filtered `task.list`) that Chromium `fetch()` forbids.
   */
  request(req: KodemaMainRequest): Promise<KodemaMainResponse>;
  openExternal(url: string): Promise<void>;
}
