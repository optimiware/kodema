import type { KodemaDesktopBridge } from "../../electron/types.js";

declare global {
  interface Window {
    kodemaDesktop?: KodemaDesktopBridge;
  }
}

export {};
