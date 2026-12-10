import type { PostThreadFrameInput, ThreadFrameKind } from "@kodema/sdk";

export interface SlashCommandSpec {
  command: "/chat" | "/steer" | "/pause";
  label: string;
  description: string;
  kind: ThreadFrameKind;
  defaultBody?: string;
}

export const SLASH_COMMANDS: readonly SlashCommandSpec[] = [
  {
    command: "/chat",
    label: "/chat",
    description: "Send a standard team chat message in this thread",
    kind: "chat",
  },
  {
    command: "/steer",
    label: "/steer",
    description: "Send a high-priority steering prompt to active agents",
    kind: "prompt",
  },
  {
    command: "/pause",
    label: "/pause",
    description: "Request agents to pause and await reviewer guidance",
    kind: "prompt",
    defaultBody: "Pause execution and wait for reviewer instructions.",
  },
];

export interface ParsedComposerSubmission {
  kind: ThreadFrameKind;
  body: string;
  mentions: string[];
  meta?: Record<string, string>;
}

const MENTION_REGEX = /(?:^|[\s(])@([a-zA-Z0-9][a-zA-Z0-9._:/-]{0,63})/g;

/**
 * Extracts unique `@mention` handles from a message body (preserving first-seen order).
 */
export function extractMentions(text: string): string[] {
  const seen = new Set<string>();
  const mentions: string[] = [];
  let match: RegExpExecArray | null;
  const re = new RegExp(MENTION_REGEX.source, "g");
  while ((match = re.exec(text)) !== null) {
    const handle = match[1]?.trim();
    if (handle && !seen.has(handle)) {
      seen.add(handle);
      mentions.push(handle);
    }
  }
  return mentions;
}

/**
 * Parses composer input, interpreting `/chat`, `/steer`, and `/pause` slash commands
 * and extracting `@mentions`. Returns `null` when the submission is empty.
 */
export function parseComposerInput(raw: string): ParsedComposerSubmission | null {
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }

  let kind: ThreadFrameKind = "chat";
  let body = trimmed;
  let meta: Record<string, string> | undefined;

  if (trimmed === "/pause" || trimmed.startsWith("/pause ")) {
    kind = "prompt";
    const arg = trimmed.slice("/pause".length).trim();
    body = arg || "Pause execution and wait for reviewer instructions.";
    meta = { intent: "pause" };
  } else if (trimmed.startsWith("/steer ")) {
    const arg = trimmed.slice("/steer".length).trim();
    if (!arg) return null;
    kind = "prompt";
    body = arg;
    meta = { intent: "steer" };
  } else if (trimmed === "/steer") {
    return null;
  } else if (trimmed.startsWith("/chat ")) {
    const arg = trimmed.slice("/chat".length).trim();
    if (!arg) return null;
    kind = "chat";
    body = arg;
  } else if (trimmed === "/chat") {
    return null;
  }

  const mentions = extractMentions(body);
  return {
    kind,
    body,
    mentions,
    ...(meta ? { meta } : {}),
  };
}

/**
 * Converts a parsed composer submission into a strict `#148` `PostThreadFrameInput`
 * (never includes `author` or `ts`, and keeps `meta` strictly `Record<string, string>`).
 */
export function buildThreadPublishInput(
  id: string,
  parsed: ParsedComposerSubmission,
): PostThreadFrameInput {
  return {
    id,
    kind: parsed.kind,
    body: parsed.body,
    ...(parsed.mentions.length > 0 ? { mentions: parsed.mentions } : {}),
    ...(parsed.meta ? { meta: parsed.meta } : {}),
  };
}

export interface MentionTriggerMatch {
  query: string;
  startIndex: number;
  endIndex: number;
}

/**
 * Detects an active `@query` mention token immediately preceding the caret.
 */
export function detectMentionTrigger(
  text: string,
  cursorPos: number,
): MentionTriggerMatch | null {
  const safeCursor = Math.max(0, Math.min(cursorPos, text.length));
  const before = text.slice(0, safeCursor);
  const match = /(?:^|[\s(])@([a-zA-Z0-9._:/-]*)$/.exec(before);
  if (!match) {
    return null;
  }
  const query = match[1] ?? "";
  const atOffset = before.lastIndexOf("@");
  if (atOffset < 0) return null;
  return {
    query,
    startIndex: atOffset,
    endIndex: safeCursor,
  };
}

/**
 * Detects an active `/` slash command trigger at the very start of the composer input.
 */
export function detectSlashTrigger(
  text: string,
  cursorPos: number,
): string | null {
  const safeCursor = Math.max(0, Math.min(cursorPos, text.length));
  const before = text.slice(0, safeCursor);
  const match = /^\/([a-z]*)$/.exec(before);
  if (!match) {
    return null;
  }
  return `/${match[1] ?? ""}`;
}
