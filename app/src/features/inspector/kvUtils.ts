import type { ThreadFrame, components } from "@kodema/sdk";

export type KVGetResult = components["schemas"]["KVGetResult"];

export interface ParsedKvUri {
  /** Canonical display URI, e.g. `kv://sha256:abcd...`. */
  uri: string;
  /** API path key parameter, e.g. `kv:sha256:abcd...`. */
  apiKey: string;
  /** Digest algorithm (`sha256`). */
  algorithm: "sha256";
  /** 64-character lowercase hex SHA-256 digest. */
  digest: string;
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

const KV_SHA256_EXACT_REGEX =
  /^(?:thread-archive:)?(?:kv:\/\/(?:kv:)?|kv:)?(sha256:([0-9a-f]{64}))$/;

const KV_URI_INLINE_REGEX =
  /\b(?:thread-archive:)?(?:kv:\/\/(?:kv:)?|kv:)sha256:[0-9a-f]{64}\b/g;

/**
 * Strictly parses and normalizes a Kodema SHA-256 KV reference (`kv://sha256:<64-hex>`,
 * `kv://kv:sha256:<64-hex>`, `kv:sha256:<64-hex>`, `sha256:<64-hex>`, or
 * `thread-archive:kv://sha256:<64-hex>`) into its canonical display URI and REST path
 * parameter (`kv:sha256:<64-hex>`).
 *
 * Non-KV refs such as `commit:<sha>` or `artifact:<name>` return `null`.
 */
export function parseKvUri(raw: string): ParsedKvUri | null {
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }

  const match = KV_SHA256_EXACT_REGEX.exec(trimmed);
  if (!match) {
    return null;
  }

  const remainder = match[1]!;
  const digest = match[2]!;

  return {
    uri: `kv://${remainder}`,
    apiKey: `kv:${remainder}`,
    algorithm: "sha256",
    digest,
    shortLabel: `sha256:${digest.slice(0, 12)}…`,
  };
}

/**
 * Extracts all unique `kv://sha256:...` artifact references from a list of thread frames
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
