import { KodemaApiError, KodemaClient } from "@kodema/sdk";
import type { KodemaConnectionConfig } from "../../electron/types";

export interface DesktopClientContext {
  client: KodemaClient;
  config: KodemaConnectionConfig;
  isElectron: boolean;
}

/**
 * Builds a `KodemaClient` connected either directly to the Electron-configured
 * control plane (with CA trust + secure token storage via `window.kodemaDesktop`)
 * or via relative single-origin URLs when running in pure Vite browser dev mode.
 */
export function createAppKodemaClient(options: {
  baseUrl?: string;
  getAccessToken?: () => string | null | Promise<string | null>;
  onUnauthorized?: () => Promise<boolean | string | null | void>;
}): KodemaClient {
  const desktop = window.kodemaDesktop;
  const resolvedBaseUrl = desktop ? (options.baseUrl ?? "https://127.0.0.1:8443") : "";

  return new KodemaClient({
    baseUrl: resolvedBaseUrl,
    credentials: desktop ? "same-origin" : "include",
    getAccessToken:
      options.getAccessToken ??
      (desktop ? () => desktop.getAccessToken() : undefined),
    onUnauthorized: options.onUnauthorized,
  });
}

/**
 * Invokes a Kodema registry `GET` route that requires a JSON envelope body
 * (such as `execution.logs.read` or filtered `task.list`) through Electron's
 * main-process HTTPS bridge, bypassing Chromium `fetch()`'s GET-body restriction.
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

  const res = await desktop.request({
    method: "GET",
    path,
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ input }),
  });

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
