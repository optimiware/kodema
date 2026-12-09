import type { KodemaDesktopBridge } from "../../electron/types";

declare global {
  interface Window {
    kodemaDesktop?: KodemaDesktopBridge;
  }
}

export {};
