import type { PostThreadFrameInput, ThreadFrameKind } from "@kodema/sdk";

export type SlashCommandName =
  | "/chat"
  | "/plan"
  | "/implement"
  | "/fix"
  | "/ask"
  | "/steer"
  | "/pause";

export interface SlashCommandSpec {
  command: SlashCommandName;
  label: string;
  description: string;
  kind: ThreadFrameKind | "ask";
  activeRunOnly?: boolean;
}

export const SLASH_COMMANDS: readonly SlashCommandSpec[] = [
  {
    command: "/chat",
    label: "/chat",
    description: "Send a standard team chat message in this thread",
    kind: "chat",
  },
  {
    command: "/plan",
    label: "/plan",
    description: "Prompt an agent in planning mode",
    kind: "prompt",
  },
  {
    command: "/implement",
    label: "/implement",
    description: "Prompt an agent in implementation mode",
    kind: "prompt",
  },
  {
    command: "/fix",
    label: "/fix",
    description: "Prompt an agent in bug-fix mode",
    kind: "prompt",
  },
  {
    command: "/ask",
    label: "/ask @assignee <question>",
    description: "Ask a blocking question assigned to a role or service",
    kind: "ask",
  },
  {
    command: "/steer",
    label: "/steer",
    description: "Send a high-priority steering prompt to active agents",
    kind: "prompt",
    activeRunOnly: true,
  },
  {
    command: "/pause",
    label: "/pause",
    description: "Request agents to pause and await reviewer guidance",
    kind: "prompt",
    activeRunOnly: true,
  },
];

export const STANDARD_ROLE_MENTIONS = [
  "role/reviewer",
  "role/operator",
  "role/engineer",
] as const;

export type MentionCategory = "agents" | "people" | "roles";

export interface MentionOption {
  handle: string;
  label: string;
  category: MentionCategory;
}

export interface MentionGroup {
  category: MentionCategory;
  title: "Agents" | "People" | "Roles";
  options: MentionOption[];
}

export function classifyMentionHandle(handle: string): MentionCategory {
  const lower = handle.trim().toLowerCase();
  if (lower.startsWith("service/") || lower.startsWith("agent/")) {
    return "agents";
  }
  if (lower.startsWith("role/")) {
    return "roles";
  }
  return "people";
}

function normalizeMentionOption(item: string | MentionOption): MentionOption | null {
  if (typeof item === "string") {
    const handle = item.trim();
    if (!handle) return null;
    return {
      handle,
      label: handle,
      category: classifyMentionHandle(handle),
    };
  }
  const handle = item.handle.trim();
  if (!handle) return null;
  return {
    handle,
    label: item.label.trim() || handle,
    category: item.category,
  };
}

/**
 * Filters, deduplicates, and groups `@` mention candidates into Agents, People,
 * and Roles in deterministic display order.
 */
export function groupMentionOptions(
  candidates: readonly (string | MentionOption)[],
  query: string,
  maxPerGroup = 6,
): MentionGroup[] {
  const q = query.trim().toLowerCase();
  const seen = new Set<string>();
  const buckets: Record<MentionCategory, MentionOption[]> = {
    agents: [],
    people: [],
    roles: [],
  };

  for (const raw of candidates) {
    const option = normalizeMentionOption(raw);
    if (!option) continue;
    const key = option.handle.toLowerCase();
    if (seen.has(key)) continue;
    if (
      q.length > 0 &&
      !key.includes(q) &&
      !option.label.toLowerCase().includes(q)
    ) {
      continue;
    }
    seen.add(key);
    if (buckets[option.category].length < maxPerGroup) {
      buckets[option.category].push(option);
    }
  }

  const ordered: MentionGroup[] = [
    { category: "agents", title: "Agents", options: buckets.agents },
    { category: "people", title: "People", options: buckets.people },
    { category: "roles", title: "Roles", options: buckets.roles },
  ];

  return ordered.filter((group) => group.options.length > 0);
}

export interface ParsedAskCommand {
  assignment: string;
  question: string;
}

export interface ParsedComposerSubmission {
  kind: ThreadFrameKind;
  body: string;
  mentions: string[];
  meta?: Record<string, string>;
  ask?: ParsedAskCommand;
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

const MODE_SLASH_COMMANDS: ReadonlyArray<{
  prefix: "/plan" | "/implement" | "/fix";
  mode: "plan" | "implement" | "fix";
}> = [
  { prefix: "/plan", mode: "plan" },
  { prefix: "/implement", mode: "implement" },
  { prefix: "/fix", mode: "fix" },
];

/**
 * Parses composer input, interpreting `/chat`, `/plan`, `/implement`, `/fix`,
 * `/ask @<assignee> <question>`, `/steer`, and `/pause` slash commands and
 * extracting `@mentions`. Returns `null` when the submission is empty or incomplete.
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
  } else if (trimmed === "/ask" || trimmed.startsWith("/ask ")) {
    const match =
      /^\/ask\s+@?([a-zA-Z0-9][a-zA-Z0-9._:/-]{0,63})\s+([\s\S]+)$/.exec(
        trimmed,
      );
    if (!match) {
      return null;
    }
    const assignment = match[1]!.trim();
    const question = match[2]!.trim();
    if (!assignment || !question) {
      return null;
    }
    return {
      kind: "chat",
      body: question,
      mentions: extractMentions(`@${assignment} ${question}`),
      ask: { assignment, question },
    };
  } else {
    for (const spec of MODE_SLASH_COMMANDS) {
      if (trimmed === spec.prefix) {
        return null;
      }
      if (trimmed.startsWith(`${spec.prefix} `)) {
        const arg = trimmed.slice(spec.prefix.length).trim();
        if (!arg) return null;
        kind = "prompt";
        body = arg;
        meta = { mode: spec.mode };
        break;
      }
    }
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

/** Only structured service mentions wake a Turn. Keep Discuss mentions literal. */
export function conversationSubmission(raw: string, explore: boolean) {
  const parsed = parseComposerInput(raw);
  if (!parsed) return null;
  if (explore) {
    if (
      parsed.ask ||
      parsed.meta?.intent ||
      (parsed.meta?.mode && parsed.meta.mode !== "plan") ||
      !parsed.mentions.some((m) => m.startsWith("service/"))
    )
      return null;
    return {
      ...parsed,
      kind: "prompt" as const,
      meta: { mode: parsed.meta?.mode ?? "chat", session: "fresh" },
    };
  }
  if (parsed.meta?.intent || parsed.ask) return parsed;
  return {
    ...parsed,
    kind: "chat" as const,
    mentions: parsed.mentions.filter((m) => !m.startsWith("service/")),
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

export interface ProjectServiceLike {
  service_id: string;
  state?: string;
  capabilities?: readonly string[];
}

/**
 * Returns true only for enabled services that explicitly advertise the
 * `"agent"` capability, keeping non-agent infrastructure services (such as
 * `git` or `engineer`) out of the `@` Agents autocomplete group.
 */
export function isAgentCapableService(svc: ProjectServiceLike): boolean {
  return (
    svc.state === "enabled" &&
    Array.isArray(svc.capabilities) &&
    svc.capabilities.includes("agent")
  );
}

/**
 * Filters project services to enabled agent-capable `service/<id>` handles.
 */
export function filterAgentServiceHandles(
  services: readonly ProjectServiceLike[],
): string[] {
  return services
    .filter(isAgentCapableService)
    .map((svc) => `service/${svc.service_id}`);
}

export interface ComposerActiveRunInfo {
  agentLabel: string;
  mode?: string;
  canPause?: boolean;
}

export interface ComposerWaitingGateInfo {
  assignment?: string;
  actionName?: string;
}

export interface ComposerPipelineRunInfo {
  pipelineName?: string;
  activeStep?: string;
}

export interface ComposerIdleRunInfo {
  lastRunFailed?: boolean;
  canQuickRun?: boolean;
}

export interface DeriveComposerStripInput {
  isArchived: boolean;
  effectiveState: string;
  activeTurnCount: number;
  runningTurnCount: number;
  activeAgentPresenceCount: number;
  liveAgentStreamCount: number;
  activeAgentLabel?: string;
  activeAgentMode?: string;
  isWaitingGate: boolean;
  waitingAssignment?: string;
  waitingActionName?: string;
  isCurrentExecutionActive: boolean;
  pipelineName?: string;
  activePipelineStep?: string;
  lastRunFailed: boolean;
  canQuickRun: boolean;
}

export interface DerivedComposerStrip {
  hasActiveAgentTurn: boolean;
  activeRun: ComposerActiveRunInfo | null;
  waitingGate: ComposerWaitingGateInfo | null;
  pipelineRun: ComposerPipelineRunInfo | null;
  idleRun: ComposerIdleRunInfo | null;
}

/**
 * Derives the mutually exclusive 1-line composer strip state:
 * - `activeRun`: ONLY when an agent turn, agent presence, or live agent stream is active
 * - `waitingGate`: non-agent pipeline execution paused on a human approval request
 * - `pipelineRun`: non-agent pipeline execution actively running
 * - `idleRun`: open thread with no active agent or pipeline execution
 */
export function deriveComposerStrip(
  input: DeriveComposerStripInput,
): DerivedComposerStrip {
  if (input.isArchived) {
    return {
      hasActiveAgentTurn: false,
      activeRun: null,
      waitingGate: null,
      pipelineRun: null,
      idleRun: null,
    };
  }

  const hasActiveAgent =
    input.activeTurnCount > 0 ||
    input.activeAgentPresenceCount > 0 ||
    input.liveAgentStreamCount > 0;

  if (hasActiveAgent) {
    const canPause =
      input.runningTurnCount > 0 || input.activeAgentPresenceCount > 0;
    return {
      hasActiveAgentTurn: true,
      activeRun: {
        agentLabel: input.activeAgentLabel?.trim() || "agent",
        ...(input.activeAgentMode ? { mode: input.activeAgentMode } : {}),
        canPause,
      },
      waitingGate: null,
      pipelineRun: null,
      idleRun: null,
    };
  }

  if (input.isWaitingGate) {
    return {
      hasActiveAgentTurn: false,
      activeRun: null,
      waitingGate: {
        ...(input.waitingAssignment?.trim()
          ? { assignment: input.waitingAssignment.trim() }
          : {}),
        ...(input.waitingActionName?.trim()
          ? { actionName: input.waitingActionName.trim() }
          : {}),
      },
      pipelineRun: null,
      idleRun: null,
    };
  }

  if (input.isCurrentExecutionActive) {
    return {
      hasActiveAgentTurn: false,
      activeRun: null,
      waitingGate: null,
      pipelineRun: {
        ...(input.pipelineName?.trim()
          ? { pipelineName: input.pipelineName.trim() }
          : {}),
        ...(input.activePipelineStep?.trim()
          ? { activeStep: input.activePipelineStep.trim() }
          : {}),
      },
      idleRun: null,
    };
  }

  if (input.effectiveState.trim().toLowerCase() === "open") {
    return {
      hasActiveAgentTurn: false,
      activeRun: null,
      waitingGate: null,
      pipelineRun: null,
      idleRun: {
        lastRunFailed: input.lastRunFailed,
        canQuickRun: input.canQuickRun,
      },
    };
  }

  return {
    hasActiveAgentTurn: false,
    activeRun: null,
    waitingGate: null,
    pipelineRun: null,
    idleRun: null,
  };
}
