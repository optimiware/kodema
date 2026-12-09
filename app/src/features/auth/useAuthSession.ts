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

  const client = useMemo(() => {
    return createAppKodemaClient({
      baseUrl: config.baseUrl,
      getAccessToken: isElectron
        ? () => window.kodemaDesktop!.getAccessToken()
        : () => webTokenRef.current,
      onUnauthorized: isElectron
        ? async () => {
            const refreshed = await window.kodemaDesktop!.refreshAccessToken();
            if (refreshed) {
              const updatedBoot = await window.kodemaDesktop!.getBootstrap();
              setBootstrap(updatedBoot);
              return refreshed;
            }
            return false;
          }
        : undefined,
    });
  }, [config.baseUrl, isElectron]);

  const refreshDiscovery = useCallback(
    async (targetClient: KodemaClient) => {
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
    },
    [],
  );

  const probeConnection = useCallback(
    async (overrideUrl?: string): Promise<boolean> => {
      const targetUrl = overrideUrl ?? config.baseUrl;
      setStatus("connecting");
      setErrorText(null);
      const probeClient =
        overrideUrl && overrideUrl !== config.baseUrl
          ? createAppKodemaClient({
              baseUrl: targetUrl,
              getAccessToken: isElectron
                ? () => window.kodemaDesktop!.getAccessToken()
                : () => webTokenRef.current,
            })
          : client;

      try {
        const identity = await probeClient.get("/api/v1/whoami");
        setWhoami(identity);
        setStatus("connected");
        void refreshDiscovery(probeClient);
        return true;
      } catch (err) {
        setWhoami(null);
        setStatus("error");
        setErrorText(formatApiError(err));
        void refreshDiscovery(probeClient);
        return false;
      }
    },
    [client, config.baseUrl, isElectron, refreshDiscovery],
  );

  useEffect(() => {
    let active = true;
    const init = async () => {
      const desktop = window.kodemaDesktop;
      if (desktop) {
        const boot = await desktop.getBootstrap();
        if (!active) return;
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
            if (!active) return;
            setWhoami(identity);
            setStatus("connected");
          } catch (err) {
            if (!active) return;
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
          if (!active) return;
          setWhoami(identity);
          setStatus("connected");
        } catch {
          if (!active) return;
          setStatus("idle");
        }
      }
    };
    void init();
    return () => {
      active = false;
    };
  }, [refreshDiscovery]);

  const saveConfig = useCallback(
    async (patch: Partial<KodemaConnectionConfig>) => {
      const desktop = window.kodemaDesktop;
      if (desktop) {
        const updated = await desktop.setConfig(patch);
        setBootstrap(updated);
        setConfig(updated.config);
        await probeConnection(updated.config.baseUrl);
      } else {
        const next: KodemaConnectionConfig = {
          ...config,
          ...patch,
          baseUrl: (patch.baseUrl ?? config.baseUrl).replace(/\/+$/, ""),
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
    try {
      const prompt = await window.kodemaDesktop.startDeviceAuth();
      activeDevicePollIdRef.current = prompt.pollId;
      setDevicePrompt(prompt);

      const result = await window.kodemaDesktop.pollDeviceAuth(prompt.pollId);
      if (activeDevicePollIdRef.current === prompt.pollId) {
        activeDevicePollIdRef.current = null;
        setDevicePrompt(null);
      }

      const boot = await window.kodemaDesktop.getBootstrap();
      setBootstrap(boot);
      if (!result.ok) {
        setErrorText(result.error ?? "Device sign-in failed");
      } else {
        await probeConnection(boot.config.baseUrl);
      }
    } catch (err) {
      activeDevicePollIdRef.current = null;
      setDevicePrompt(null);
      setErrorText(formatApiError(err));
    } finally {
      setAuthBusy(false);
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
    setWhoami(null);
    setStatus("idle");
    setErrorText(null);
  }, [cancelDeviceLogin]);

  const openExternalUrl = useCallback(async (url: string) => {
    if (window.kodemaDesktop) {
      await window.kodemaDesktop.openExternal(url);
    } else {
      window.open(url, "_blank", "noopener,noreferrer");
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
