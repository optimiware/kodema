import { contextBridge, ipcRenderer } from "electron";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaDesktopBridge,
  KodemaDeviceAuthPrompt,
  KodemaDiscoveryDocument,
  KodemaMainRequest,
  KodemaMainResponse,
  KodemaOidcLoginOptions,
  KodemaOidcLoginResult,
  KodemaProbeResult,
  KodemaStreamHandlers,
  KodemaStreamOpenResult,
} from "./types";

const streamCleanups = new Map<string, () => void>();

function cleanupStreamListeners(streamId: string): void {
  const fn = streamCleanups.get(streamId);
  if (fn) {
    streamCleanups.delete(streamId);
    fn();
  }
}

const bridge: KodemaDesktopBridge = {
  isElectron: true,
  getBootstrap(): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:get-bootstrap");
  },
  setConfig(
    patch: Partial<KodemaConnectionConfig>,
  ): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:set-config", patch);
  },
  pickCAFile(): Promise<string | null> {
    return ipcRenderer.invoke("kodema:pick-ca-file");
  },
  setAccessToken(token: string | null): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:set-token", token);
  },
  refreshAccessToken(): Promise<boolean> {
    return ipcRenderer.invoke("kodema:refresh-token");
  },
  discoverOidc(): Promise<KodemaDiscoveryDocument | null> {
    return ipcRenderer.invoke("kodema:discover-oidc");
  },
  probeConnection(targetUrl?: string): Promise<KodemaProbeResult> {
    return ipcRenderer.invoke("kodema:probe-connection", targetUrl);
  },
  loginOidcPkce(
    options?: KodemaOidcLoginOptions,
  ): Promise<KodemaOidcLoginResult> {
    return ipcRenderer.invoke("kodema:login-oidc-pkce", options);
  },
  startDeviceAuth(): Promise<KodemaDeviceAuthPrompt> {
    return ipcRenderer.invoke("kodema:start-device-auth");
  },
  pollDeviceAuth(pollId: string): Promise<KodemaOidcLoginResult> {
    return ipcRenderer.invoke("kodema:poll-device-auth", pollId);
  },
  cancelDeviceAuth(pollId: string): Promise<void> {
    return ipcRenderer.invoke("kodema:cancel-device-auth", pollId);
  },
  signOut(): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:sign-out");
  },
  request(req: KodemaMainRequest): Promise<KodemaMainResponse> {
    return ipcRenderer.invoke("kodema:request", req);
  },
  async openStream(
    streamId: string,
    req: KodemaMainRequest,
    handlers: KodemaStreamHandlers,
  ): Promise<KodemaStreamOpenResult> {
    cleanupStreamListeners(streamId);

    const chunkChannel = `kodema:stream:chunk:${streamId}`;
    const endChannel = `kodema:stream:end:${streamId}`;
    const errorChannel = `kodema:stream:error:${streamId}`;

    const onChunkListener = (
      _event: Electron.IpcRendererEvent,
      chunk: Uint8Array,
    ) => {
      handlers.onChunk(chunk);
    };
    const onEndListener = () => {
      cleanupStreamListeners(streamId);
      handlers.onEnd();
    };
    const onErrorListener = (
      _event: Electron.IpcRendererEvent,
      message: string,
    ) => {
      cleanupStreamListeners(streamId);
      handlers.onError(message);
    };

    const detach = () => {
      ipcRenderer.removeListener(chunkChannel, onChunkListener);
      ipcRenderer.removeListener(endChannel, onEndListener);
      ipcRenderer.removeListener(errorChannel, onErrorListener);
    };

    streamCleanups.set(streamId, detach);
    ipcRenderer.on(chunkChannel, onChunkListener);
    ipcRenderer.once(endChannel, onEndListener);
    ipcRenderer.once(errorChannel, onErrorListener);

    try {
      return (await ipcRenderer.invoke(
        "kodema:stream-open",
        streamId,
        req,
      )) as KodemaStreamOpenResult;
    } catch (err) {
      cleanupStreamListeners(streamId);
      throw err;
    }
  },
  async abortStream(streamId: string): Promise<void> {
    cleanupStreamListeners(streamId);
    await ipcRenderer.invoke("kodema:stream-abort", streamId);
  },
  openExternal(url: string): Promise<void> {
    return ipcRenderer.invoke("kodema:open-external", url);
  },
};

contextBridge.exposeInMainWorld("kodemaDesktop", bridge);
