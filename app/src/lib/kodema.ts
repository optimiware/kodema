import { KodemaApiError, KodemaClient } from "@kodema/sdk";
import type { KodemaConnectionConfig } from "../../electron/types";

export interface DesktopClientContext {
  client: KodemaClient;
  config: KodemaConnectionConfig;
  isElectron: boolean;
}

/**
 * Builds a `KodemaClient` connected either directly to the Electron-configured
 * control plane (with CA trust, secure token storage, and single-flight refresh
 * via `window.kodemaDesktop`) or via relative single-origin URLs when running
 * in pure Vite browser dev mode.
 */
export function createAppKodemaClient(options: {
  baseUrl?: string;
  getAccessToken?: () => string | null | Promise<string | null>;
  onUnauthorized?: () => Promise<boolean | string | null | void>;
}): KodemaClient {
  const desktop = window.kodemaDesktop;
  const resolvedBaseUrl = desktop
    ? (options.baseUrl ?? "https://127.0.0.1:8443")
    : "";

  return new KodemaClient({
    baseUrl: resolvedBaseUrl,
    credentials: desktop ? "same-origin" : "include",
    getAccessToken:
      options.getAccessToken ??
      (desktop ? () => desktop.getAccessToken() : undefined),
    onUnauthorized:
      options.onUnauthorized ??
      (desktop
        ? async () => {
            const refreshed = await desktop.refreshAccessToken();
            return refreshed ?? false;
          }
        : undefined),
  });
}

/**
 * Invokes a Kodema registry `GET` route that requires a JSON envelope body
 * (such as `execution.logs.read`, filtered `task.list`, or `execution.list`)
 * through Electron's main-process HTTPS bridge, bypassing Chromium `fetch()`'s
 * GET-body restriction. Retries once after single-flight token refresh on 401.
 */
export async function desktopGetWithEnvelope<TBody>(
  path: string,
  input: Record<string, unknown>,
  operation?: string,
): Promise<TBody> {
  const desktop = window.kodemaDesktop;
  if (!desktop) {
    throw new TypeError(
      `desktopGetWithEnvelope(${path}) requires the Electron desktop bridge; browser fetch() forbids bodies on GET.`,
    );
  }

  const executeOnce = async (tokenOverride?: string) => {
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
    };
    if (tokenOverride) {
      headers.Authorization = `Bearer ${tokenOverride}`;
    }
    return desktop.request({
      method: "GET",
      path,
      headers,
      body: JSON.stringify({ input }),
    });
  };

  let res = await executeOnce();
  if (res.status === 401) {
    const refreshed = await desktop.refreshAccessToken();
    if (refreshed) {
      res = await executeOnce(refreshed);
    }
  }

  if (res.status < 200 || res.status >= 300) {
    let parsed: unknown = res.body;
    try {
      parsed = JSON.parse(res.body);
    } catch {
      // Keep raw text
    }
    const errObj =
      typeof parsed === "object" && parsed !== null
        ? (parsed as Record<string, unknown>)
        : {};
    throw new KodemaApiError({
      status: res.status,
      code:
        typeof errObj.code === "string" ? errObj.code : "internal_failure",
      message:
        typeof errObj.message === "string"
          ? errObj.message
          : res.statusText || `HTTP ${res.status}`,
      operation,
      rawBody: parsed,
    });
  }

  const parsed = JSON.parse(res.body) as { operation?: string; body?: TBody };
  if (parsed && typeof parsed === "object" && "body" in parsed) {
    return parsed.body as TBody;
  }
  return parsed as unknown as TBody;
}
