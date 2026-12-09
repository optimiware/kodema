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
} from "./types";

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
  getAccessToken(): Promise<string | null> {
    return ipcRenderer.invoke("kodema:get-token");
  },
  setAccessToken(token: string | null): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:set-token", token);
  },
  refreshAccessToken(): Promise<string | null> {
    return ipcRenderer.invoke("kodema:refresh-token");
  },
  discoverOidc(): Promise<KodemaDiscoveryDocument | null> {
    return ipcRenderer.invoke("kodema:discover-oidc");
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
  openExternal(url: string): Promise<void> {
    return ipcRenderer.invoke("kodema:open-external", url);
  },
};

contextBridge.exposeInMainWorld("kodemaDesktop", bridge);
