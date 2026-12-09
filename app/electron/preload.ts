import { contextBridge, ipcRenderer } from "electron";
import type {
  KodemaBootstrapState,
  KodemaConnectionConfig,
  KodemaDesktopBridge,
  KodemaMainRequest,
  KodemaMainResponse,
} from "./types";

const bridge: KodemaDesktopBridge = {
  isElectron: true,
  getBootstrap(): Promise<KodemaBootstrapState> {
    return ipcRenderer.invoke("kodema:get-bootstrap");
  },
  setConfig(
    patch: Partial<KodemaConnectionConfig>,
  ): Promise<KodemaConnectionConfig> {
    return ipcRenderer.invoke("kodema:set-config", patch);
  },
  getAccessToken(): Promise<string | null> {
    return ipcRenderer.invoke("kodema:get-token");
  },
  setAccessToken(token: string | null): Promise<void> {
    return ipcRenderer.invoke("kodema:set-token", token);
  },
  request(req: KodemaMainRequest): Promise<KodemaMainResponse> {
    return ipcRenderer.invoke("kodema:request", req);
  },
  openExternal(url: string): Promise<void> {
    return ipcRenderer.invoke("kodema:open-external", url);
  },
};

contextBridge.exposeInMainWorld("kodemaDesktop", bridge);
