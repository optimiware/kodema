import { KodemaApiError, type KodemaClient, type components } from "@kodema/sdk";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaDeviceAuthPrompt,
  KodemaDiscoveryDocument,
  KodemaOidcLoginOptions,
} from "../../../electron/types";
import { createAppKodemaClient } from "@/lib/kodema";

export type WhoamiResult = components["schemas"]["PrincipalWhoamiResult"];

export type ConnectionStatus = "idle" | "connecting" | "connected" | "error";

export interface AuthSessionState {
  isElectron: boolean;
  config: KodemaConnectionConfig;
  bootstrap: KodemaBootstrapState | null;
  discovery: KodemaDiscoveryDocument | null;
  whoami: WhoamiResult | null;
  status: ConnectionStatus;
  errorText: string | null;
  client: KodemaClient;
  authBusy: boolean;
  devicePrompt: KodemaDeviceAuthPrompt | null;
  probeConnection: (overrideUrl?: string) => Promise<boolean>;
  saveConfig: (patch: Partial<KodemaConnectionConfig>) => Promise<void>;
  pickCAFile: () => Promise<string | null>;
  setManualToken: (token: string | null) => Promise<void>;
  loginWithPkce: (options?: KodemaOidcLoginOptions) => Promise<boolean>;
  startDeviceLogin: () => Promise<void>;
  cancelDeviceLogin: () => Promise<void>;
  signOut: () => Promise<void>;
  openExternalUrl: (url: string) => Promise<void>;
}

const DEFAULT_CONFIG: KodemaConnectionConfig = {
  baseUrl: "https://127.0.0.1:8443",
};

function formatApiError(err: unknown): string {
  if (err instanceof KodemaApiError) {
    return `${err.status} ${err.code}: ${err.message}`;
  }
  if (err instanceof Error) {
    return err.message;
  }
  return "Failed to reach Kodema control plane";
}

function validateExternalHttpUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim();
  if (!trimmed || /[\s\r\n\t\\]/.test(trimmed)) {
    throw new TypeError("Invalid external URL");
  }
  const parsed = new URL(trimmed);
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new TypeError(`Refusing to open non-HTTP URL: ${parsed.protocol}`);
  }
  if (parsed.username || parsed.password) {
    throw new TypeError("Refusing to open URL containing embedded credentials");
  }
  return parsed.toString();
}

function originOf(rawUrl: string): string | null {
  try {
    return new URL(rawUrl).origin;
  } catch {
    return null;
  }
}

export function useAuthSession(): AuthSessionState {
  const isElectron = Boolean(window.kodemaDesktop?.isElectron);

  const [config, setConfig] = useState<KodemaConnectionConfig>(DEFAULT_CONFIG);
  const [bootstrap, setBootstrap] = useState<KodemaBootstrapState | null>(null);
  const [discovery, setDiscovery] = useState<KodemaDiscoveryDocument | null>(null);
  const [whoami, setWhoami] = useState<WhoamiResult | null>(null);
  const [status, setStatus] = useState<ConnectionStatus>("idle");
  const [errorText, setErrorText] = useState<string | null>(null);
  const [authBusy, setAuthBusy] = useState(false);
  const [devicePrompt, setDevicePrompt] = useState<KodemaDeviceAuthPrompt | null>(
    null,
  );

  // In non-Electron web dev mode, keep manually entered token in memory only (never localStorage or URL).
  const webTokenRef = useRef<string | null>(null);
  const activeDevicePollIdRef = useRef<string | null>(null);
  const probeRequestIdRef = useRef(0);

  const client = useMemo(() => {
    return createAppKodemaClient({
      baseUrl: config.baseUrl,
      getAccessToken: isElectron ? undefined : () => webTokenRef.current,
      onUnauthorized: isElectron
        ? async () => {
            const refreshed = await window.kodemaDesktop!.refreshAccessToken();
            if (refreshed) {
              const updatedBoot = await window.kodemaDesktop!.getBootstrap();
              setBootstrap(updatedBoot);
              return true;
            }
            return false;
          }
        : undefined,
    });
  }, [config.baseUrl, isElectron]);

  const refreshDiscovery = useCallback(async (targetClient: KodemaClient) => {
    try {
      if (window.kodemaDesktop) {
        const doc = await window.kodemaDesktop.discoverOidc();
        setDiscovery(doc);
      } else {
        const doc = await targetClient.get("/.well-known/kodema-configuration");
        setDiscovery(doc);
      }
    } catch {
      setDiscovery(null);
    }
  }, []);

  const probeConnection = useCallback(
    async (overrideUrl?: string): Promise<boolean> => {
      const requestId = ++probeRequestIdRef.current;
      const targetUrl = overrideUrl?.trim() || config.baseUrl;
      setStatus("connecting");
      setErrorText(null);

      if (window.kodemaDesktop) {
        try {
          const result = await window.kodemaDesktop.probeConnection(targetUrl);
          if (requestId !== probeRequestIdRef.current) return false;
          setDiscovery(result.discovery ?? null);
          if (result.ok && result.whoami) {
            setWhoami(result.whoami as WhoamiResult);
            setStatus("connected");
            return true;
          }
          setWhoami(null);
          setStatus("error");
          setErrorText(result.error ?? "Failed to reach Kodema control plane");
          return false;
        } catch (err) {
          if (requestId !== probeRequestIdRef.current) return false;
          setWhoami(null);
          setStatus("error");
          setErrorText(formatApiError(err));
          return false;
        }
      }

      const sameOrigin =
        originOf(targetUrl) !== null &&
        originOf(targetUrl) === originOf(config.baseUrl);
      const probeClient =
        overrideUrl && overrideUrl !== config.baseUrl
          ? createAppKodemaClient({
              baseUrl: targetUrl,
              // Never send an existing token when probing a different origin.
              getAccessToken: sameOrigin ? () => webTokenRef.current : undefined,
            })
          : client;

      try {
        const identity = await probeClient.get("/api/v1/whoami");
        if (requestId !== probeRequestIdRef.current) return false;
        setWhoami(identity);
        setStatus("connected");
        void refreshDiscovery(probeClient);
        return true;
      } catch (err) {
        if (requestId !== probeRequestIdRef.current) return false;
        setWhoami(null);
        setStatus("error");
        setErrorText(formatApiError(err));
        void refreshDiscovery(probeClient);
        return false;
      }
    },
    [client, config.baseUrl, refreshDiscovery],
  );

  useEffect(() => {
    const requestId = ++probeRequestIdRef.current;
    const init = async () => {
      const desktop = window.kodemaDesktop;
      if (desktop) {
        const boot = await desktop.getBootstrap();
        if (requestId !== probeRequestIdRef.current) return;
        setBootstrap(boot);
        setConfig(boot.config);
        const initClient = createAppKodemaClient({
          baseUrl: boot.config.baseUrl,
        });
        void refreshDiscovery(initClient);
        if (boot.hasToken) {
          setStatus("connecting");
          try {
            const identity = await initClient.get("/api/v1/whoami");
            if (requestId !== probeRequestIdRef.current) return;
            setWhoami(identity);
            setStatus("connected");
          } catch (err) {
            if (requestId !== probeRequestIdRef.current) return;
            setWhoami(null);
            setStatus("error");
            setErrorText(formatApiError(err));
          }
        }
      } else {
        // Browser dev mode: try single-origin cookie session silently
        const initClient = createAppKodemaClient({});
        void refreshDiscovery(initClient);
        try {
          const identity = await initClient.get("/api/v1/whoami");
          if (requestId !== probeRequestIdRef.current) return;
          setWhoami(identity);
          setStatus("connected");
        } catch {
          if (requestId !== probeRequestIdRef.current) return;
          setStatus("idle");
        }
      }
    };
    void init();
    return () => {
      probeRequestIdRef.current++;
    };
  }, [refreshDiscovery]);

  const saveConfig = useCallback(
    async (patch: Partial<KodemaConnectionConfig>) => {
      const desktop = window.kodemaDesktop;
      if (desktop) {
        try {
          const updated = await desktop.setConfig(patch);
          setBootstrap(updated);
          setConfig(updated.config);
          await probeConnection(updated.config.baseUrl);
        } catch (err) {
          setErrorText(formatApiError(err));
        }
      } else {
        const prevOrigin = originOf(config.baseUrl);
        const nextBaseUrl = (patch.baseUrl ?? config.baseUrl).replace(/\/+$/, "");
        const nextOrigin = originOf(nextBaseUrl);
        if (prevOrigin && nextOrigin && prevOrigin !== nextOrigin) {
          webTokenRef.current = null;
        }
        const next: KodemaConnectionConfig = {
          ...config,
          ...patch,
          baseUrl: nextBaseUrl,
        };
        setConfig(next);
        await probeConnection(next.baseUrl);
      }
    },
    [config, probeConnection],
  );

  const pickCAFile = useCallback(async (): Promise<string | null> => {
    if (!window.kodemaDesktop) return null;
    return window.kodemaDesktop.pickCAFile();
  }, []);

  const setManualToken = useCallback(
    async (token: string | null) => {
      const cleaned = token && token.trim().length > 0 ? token.trim() : null;
      if (window.kodemaDesktop) {
        const updated = await window.kodemaDesktop.setAccessToken(cleaned);
        setBootstrap(updated);
      } else {
        webTokenRef.current = cleaned;
      }
      if (cleaned) {
        await probeConnection();
      } else {
        setWhoami(null);
        setStatus("idle");
        setErrorText(null);
      }
    },
    [probeConnection],
  );

  const loginWithPkce = useCallback(
    async (options?: KodemaOidcLoginOptions): Promise<boolean> => {
      if (!window.kodemaDesktop) {
        setErrorText("Browser PKCE login requires the Electron desktop app.");
        return false;
      }
      setAuthBusy(true);
      setErrorText(null);
      try {
        const result = await window.kodemaDesktop.loginOidcPkce(options);
        const boot = await window.kodemaDesktop.getBootstrap();
        setBootstrap(boot);
        if (!result.ok) {
          setErrorText(result.error ?? "OIDC sign-in failed");
          return false;
        }
        return await probeConnection(boot.config.baseUrl);
      } catch (err) {
        setErrorText(formatApiError(err));
        return false;
      } finally {
        setAuthBusy(false);
      }
    },
    [probeConnection],
  );

  const cancelDeviceLogin = useCallback(async () => {
    const pollId = activeDevicePollIdRef.current;
    activeDevicePollIdRef.current = null;
    setDevicePrompt(null);
    setAuthBusy(false);
    if (pollId && window.kodemaDesktop) {
      await window.kodemaDesktop.cancelDeviceAuth(pollId);
    }
  }, []);

  const startDeviceLogin = useCallback(async () => {
    if (!window.kodemaDesktop) {
      setErrorText("Device authorization requires the Electron desktop app.");
      return;
    }
    setAuthBusy(true);
    setErrorText(null);
    let currentPollId: string | null = null;
    try {
      const prompt = await window.kodemaDesktop.startDeviceAuth();
      currentPollId = prompt.pollId;
      activeDevicePollIdRef.current = prompt.pollId;
      setDevicePrompt(prompt);

      const result = await window.kodemaDesktop.pollDeviceAuth(prompt.pollId);
      // If the user cancelled or started a newer device login while polling, ignore this stale resolution.
      if (activeDevicePollIdRef.current !== prompt.pollId) {
        return;
      }

      activeDevicePollIdRef.current = null;
      setDevicePrompt(null);

      const boot = await window.kodemaDesktop.getBootstrap();
      setBootstrap(boot);
      if (!result.ok) {
        setErrorText(result.error ?? "Device sign-in failed");
      } else {
        await probeConnection(boot.config.baseUrl);
      }
    } catch (err) {
      if (
        currentPollId === null ||
        activeDevicePollIdRef.current === currentPollId
      ) {
        activeDevicePollIdRef.current = null;
        setDevicePrompt(null);
        setErrorText(formatApiError(err));
      }
    } finally {
      if (
        currentPollId === null ||
        activeDevicePollIdRef.current === null ||
        activeDevicePollIdRef.current === currentPollId
      ) {
        setAuthBusy(false);
      }
    }
  }, [probeConnection]);

  const signOut = useCallback(async () => {
    await cancelDeviceLogin();
    if (window.kodemaDesktop) {
      const updated = await window.kodemaDesktop.signOut();
      setBootstrap(updated);
    } else {
      webTokenRef.current = null;
    }
    // Discard any pending identity probe from before sign-out.
    probeRequestIdRef.current++;
    setWhoami(null);
    setStatus("idle");
    setErrorText(null);
  }, [cancelDeviceLogin]);

  const openExternalUrl = useCallback(async (url: string) => {
    const validated = validateExternalHttpUrl(url);
    if (window.kodemaDesktop) {
      await window.kodemaDesktop.openExternal(validated);
    } else {
      window.open(validated, "_blank", "noopener,noreferrer");
    }
  }, []);

  return {
    isElectron,
    config,
    bootstrap,
    discovery,
    whoami,
    status,
    errorText,
    client,
    authBusy,
    devicePrompt,
    probeConnection,
    saveConfig,
    pickCAFile,
    setManualToken,
    loginWithPkce,
    startDeviceLogin,
    cancelDeviceLogin,
    signOut,
    openExternalUrl,
  };
}
