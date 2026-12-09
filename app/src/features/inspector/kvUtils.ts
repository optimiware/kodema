import type { ThreadFrame, components } from "@kodema/sdk";

export type KVGetResult = components["schemas"]["KVGetResult"];

export interface ParsedKvUri {
  /** Canonical display URI, e.g. `kv://sha256:abcd...`. */
  uri: string;
  /** API path key parameter, e.g. `kv:sha256:abcd...`. */
  apiKey: string;
  /** Digest algorithm if present (e.g. `sha256`). */
  algorithm?: string;
  /** Digest hex/value if present. */
  digest?: string;
  /** Compact UI label, e.g. `sha256:abcd1234…`. */
  shortLabel: string;
}

export interface DiscoveredKvRef extends ParsedKvUri {
  sourceFrameId: string;
  sourceFrameSeq: number;
  sourceFrameKind: ThreadFrame["kind"];
  sourceAuthor: string;
  sourceTs: string;
}

const KV_URI_INLINE_REGEX = /\bkv:\/\/[a-zA-Z0-9._:/-]+\b/g;

/**
 * Parses and normalizes a Kodema KV reference (`kv://sha256:<hex>`, `kv:sha256:<hex>`,
 * or bare `sha256:<hex>`) into its canonical URI and REST path parameter (`kv:sha256:...`).
 */
export function parseKvUri(raw: string): ParsedKvUri | null {
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }

  let remainder: string;
  const embeddedKvIdx = trimmed.indexOf("kv://");
  if (embeddedKvIdx >= 0) {
    remainder = trimmed.slice(embeddedKvIdx + "kv://".length);
  } else if (trimmed.startsWith("kv:")) {
    remainder = trimmed.slice("kv:".length);
  } else if (
    !trimmed.includes("://") &&
    /^[a-z0-9_-]+:[a-zA-Z0-9._-]+$/.test(trimmed)
  ) {
    remainder = trimmed;
  } else {
    return null;
  }

  remainder = remainder.replace(/^\/+/, "");
  if (!remainder) {
    return null;
  }

  const colonIdx = remainder.indexOf(":");
  const algorithm = colonIdx > 0 ? remainder.slice(0, colonIdx) : undefined;
  const digest = colonIdx > 0 ? remainder.slice(colonIdx + 1) : undefined;

  const shortLabel =
    algorithm && digest
      ? `${algorithm}:${digest.length > 12 ? `${digest.slice(0, 12)}…` : digest}`
      : remainder.length > 20
        ? `${remainder.slice(0, 20)}…`
        : remainder;

  return {
    uri: `kv://${remainder}`,
    apiKey: `kv:${remainder}`,
    ...(algorithm ? { algorithm } : {}),
    ...(digest ? { digest } : {}),
    shortLabel,
  };
}

/**
 * Extracts all unique `kv://...` artifact references from a list of thread frames
 * (checking both `frame.refs` and inline `kv://...` occurrences in `frame.body`).
 */
export function extractKvRefsFromFrames(
  frames: readonly ThreadFrame[],
): DiscoveredKvRef[] {
  const byUri = new Map<string, DiscoveredKvRef>();

  const addCandidate = (raw: string, frame: ThreadFrame) => {
    const parsed = parseKvUri(raw);
    if (!parsed) return;
    if (!byUri.has(parsed.uri)) {
      byUri.set(parsed.uri, {
        ...parsed,
        sourceFrameId: frame.id,
        sourceFrameSeq: frame.seq,
        sourceFrameKind: frame.kind,
        sourceAuthor: frame.author,
        sourceTs: frame.ts,
      });
    }
  };

  for (const frame of frames) {
    if (frame.refs) {
      for (const ref of frame.refs) {
        addCandidate(ref, frame);
      }
    }
    if (frame.body) {
      const matches = frame.body.match(KV_URI_INLINE_REGEX);
      if (matches) {
        for (const match of matches) {
          addCandidate(match, frame);
        }
      }
    }
  }

  return Array.from(byUri.values());
}

/**
 * Decodes base64 string to UTF-8 text safely in both browser and Node runtimes.
 */
export function decodeBase64Utf8(b64: string): string {
  if (!b64) return "";
  if (typeof globalThis.atob === "function") {
    const binary = globalThis.atob(b64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      bytes[i] = binary.charCodeAt(i);
    }
    return new TextDecoder("utf-8", { fatal: false }).decode(bytes);
  }
  return Buffer.from(b64, "base64").toString("utf8");
}

/**
 * Extracts displayable UTF-8 text from a `KVGetResult`, preferring `result.text`
 * and falling back to decoding `result.data_base64`.
 */
export function decodeKvContent(result: KVGetResult): string {
  if (typeof result.text === "string") {
    return result.text;
  }
  if (typeof result.data_base64 === "string" && result.data_base64.length > 0) {
    return decodeBase64Utf8(result.data_base64);
  }
  return "";
}

/**
 * Heuristic check for unified diff content to enable diff syntax highlighting.
 */
export function isUnifiedDiff(content: string, contentType?: string): boolean {
  if (contentType && /diff|patch/i.test(contentType)) {
    return true;
  }
  return (
    /(^|\n)diff --git /.test(content) ||
    (/(^|\n)--- /.test(content) && /(^|\n)\+\+\+ /.test(content)) ||
    /(^|\n)@@ -\d+/.test(content)
  );
}
