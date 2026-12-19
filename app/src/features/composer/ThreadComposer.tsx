import { BuildPanel, type BuildPanelProps } from "./BuildPanel";
import {
  Archive,
  AtSign,
  Clock,
  Loader2,
  Pause,
  Play,
  RotateCcw,
  Send,
  Slash,
} from "lucide-react";
import { useMemo, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";
import {
  SLASH_COMMANDS,
  detectMentionTrigger,
  detectSlashTrigger,
  groupMentionOptions,
  conversationSubmission,
  type ComposerActiveRunInfo,
  type ComposerIdleRunInfo,
  type ComposerPipelineRunInfo,
  type ComposerWaitingGateInfo,
  type MentionOption,
  type ParsedComposerSubmission,
} from "./composerHelpers";

export type {
  ComposerActiveRunInfo,
  ComposerIdleRunInfo,
  ComposerPipelineRunInfo,
  ComposerWaitingGateInfo,
};

export interface ThreadComposerProps {
  build?: BuildPanelProps;
  canExplore?: boolean;
  disabled?: boolean;
  archivedReason?: string | null;
  participants: readonly (string | MentionOption)[];
  hasActiveExecution?: boolean;
  hasActiveAgentTurn?: boolean;
  activeRun?: ComposerActiveRunInfo | null;
  waitingGate?: ComposerWaitingGateInfo | null;
  pipelineRun?: ComposerPipelineRunInfo | null;
  idleRun?: ComposerIdleRunInfo | null;
  quickActionBusy?: boolean;
  onQuickPause?: () => void;
  onQuickRun?: () => void;
  placeholder?: string;
  submitLabel?: string;
  onSend: (
    submission: ParsedComposerSubmission,
  ) => Promise<boolean | void> | boolean | void;
  onTypingPulse: () => void;
}

export function ThreadComposer({
  build,
  canExplore,
  disabled = false,
  archivedReason = null,
  participants,
  hasActiveExecution = false,
  hasActiveAgentTurn,
  activeRun = null,
  waitingGate = null,
  pipelineRun = null,
  idleRun = null,
  quickActionBusy = false,
  onQuickPause,
  onQuickRun,
  placeholder,
  submitLabel = "Send",
  onSend,
  onTypingPulse,
}: ThreadComposerProps) {
  const [mode, setMode] = useState<"Discuss" | "Explore" | "Build">("Discuss");
  const [buildOpen, setBuildOpen] = useState(false);
  const [text, setText] = useState("");
  const [cursorPos, setCursorPos] = useState(0);
  const [activeIndex, setActiveIndex] = useState(0);
  const [submitting, setSubmitting] = useState(false);
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);

  const action = submitLabel === "Send" ? mode : "Discuss";
  const submission = conversationSubmission(text, action === "Explore");
  const hasActiveAgent = hasActiveAgentTurn ?? hasActiveExecution;

  const mentionMatch = useMemo(
    () => detectMentionTrigger(text, cursorPos),
    [text, cursorPos],
  );
  const slashQuery = useMemo(
    () => (mentionMatch ? null : detectSlashTrigger(text, cursorPos)),
    [mentionMatch, text, cursorPos],
  );

  const mentionGroups = useMemo(() => {
    if (!mentionMatch) return [];
    return groupMentionOptions(participants, mentionMatch.query, 5);
  }, [mentionMatch, participants]);

  const flatMentionOptions = useMemo(
    () => mentionGroups.flatMap((group) => group.options),
    [mentionGroups],
  );

  const slashSuggestions = useMemo(() => {
    if (!slashQuery) return [];
    return SLASH_COMMANDS.filter((c) => c.command.startsWith(slashQuery));
  }, [slashQuery]);

  const showMentionPopover =
    action !== "Build" && !disabled && flatMentionOptions.length > 0;
  const showSlashPopover =
    action !== "Build" &&
    !disabled &&
    !showMentionPopover &&
    slashSuggestions.length > 0;

  const applyMention = (handle: string) => {
    if (!mentionMatch) return;
    const before = text.slice(0, mentionMatch.startIndex);
    const after = text.slice(mentionMatch.endIndex);
    const inserted = `@${handle} `;
    const nextText = `${before}${inserted}${after}`;
    const nextCursor = before.length + inserted.length;
    setText(nextText);
    setCursorPos(nextCursor);
    setActiveIndex(0);
    requestAnimationFrame(() => {
      textareaRef.current?.focus();
      textareaRef.current?.setSelectionRange(nextCursor, nextCursor);
    });
  };

  const applySlashCommand = (command: string) => {
    const nextText = `${command} `;
    setText(nextText);
    setCursorPos(nextText.length);
    setActiveIndex(0);
    requestAnimationFrame(() => {
      textareaRef.current?.focus();
      textareaRef.current?.setSelectionRange(nextText.length, nextText.length);
    });
  };

  const submitCurrent = async () => {
    if (disabled || submitting) return;
    const parsed = submission;
    if (!parsed) return;
    setSubmitting(true);
    try {
      const result = await onSend(parsed);
      if (result !== false) {
        setText("");
        setCursorPos(0);
        setActiveIndex(0);
      }
    } finally {
      setSubmitting(false);
    }
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (showMentionPopover) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setActiveIndex((i) => (i + 1) % flatMentionOptions.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setActiveIndex(
          (i) =>
            (i - 1 + flatMentionOptions.length) % flatMentionOptions.length,
        );
        return;
      }
      if (e.key === "Enter" || e.key === "Tab") {
        e.preventDefault();
        const chosen =
          flatMentionOptions[activeIndex % flatMentionOptions.length];
        if (chosen) applyMention(chosen.handle);
        return;
      }
      if (e.key === "Escape") {
        setCursorPos(0);
        return;
      }
    }

    if (showSlashPopover) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setActiveIndex((i) => (i + 1) % slashSuggestions.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setActiveIndex(
          (i) => (i - 1 + slashSuggestions.length) % slashSuggestions.length,
        );
        return;
      }
      if (e.key === "Tab") {
        e.preventDefault();
        const chosen = slashSuggestions[activeIndex % slashSuggestions.length];
        if (chosen) applySlashCommand(chosen.command);
        return;
      }
      if (e.key === "Enter" && !e.shiftKey) {
        const chosen = slashSuggestions[activeIndex % slashSuggestions.length];
        if (chosen && text.trim() !== "/pause") {
          e.preventDefault();
          applySlashCommand(chosen.command);
          return;
        }
      }
    }

    if (e.key === "Enter" && (!e.shiftKey || e.metaKey || e.ctrlKey)) {
      e.preventDefault();
      void submitCurrent();
    }
  };

  const buildForm = buildOpen && build && (
    <div hidden={action !== "Build"} className="max-h-[43vh] overflow-auto">
      <BuildPanel
        {...build}
        onSuccess={(id) => {
          setBuildOpen(false);
          setMode("Discuss");
          build.onSuccess(id);
        }}
      />
    </div>
  );

  if (archivedReason) {
    return (
      <div className="shrink-0 border-t border-border bg-card/60 px-4 py-2.5 text-xs">
        <div className="flex items-center gap-2">
          <Archive className="size-3.5 shrink-0 text-amber-400" />
          <span>{archivedReason}</span>
          {build && (
            <Button
              type="button"
              size="sm"
              aria-expanded={action === "Build"}
              onClick={() => {
                setMode(action === "Build" ? "Discuss" : "Build");
                setBuildOpen(true);
              }}
            >
              Build
            </Button>
          )}
        </div>
        {buildForm}
      </div>
    );
  }

  let flatMentionCursor = 0;

  return (
    <div className="relative shrink-0 border-t border-border bg-background">
      {/* Mention autocomplete popover (grouped: Agents, People, Roles) */}
      {showMentionPopover && (
        <div
          role="listbox"
          aria-label="Mention participants"
          className="absolute right-4 bottom-full left-4 z-30 mb-1.5 max-h-64 max-w-sm overflow-auto rounded-[3px] border border-border bg-popover p-1 shadow-lg"
        >
          <div className="flex items-center gap-1.5 px-2 py-1 text-[10px] font-semibold tracking-wider text-muted-foreground uppercase">
            <AtSign className="size-3" />
            Mention
          </div>
          {mentionGroups.map((group) => (
            <div key={group.category} className="mb-1 last:mb-0">
              <div className="px-2 py-0.5 text-[10px] font-semibold tracking-wider text-muted-foreground/80 uppercase">
                {group.title}
              </div>
              {group.options.map((opt) => {
                const idx = flatMentionCursor++;
                const isActive =
                  idx === activeIndex % flatMentionOptions.length;
                return (
                  <button
                    key={opt.handle}
                    type="button"
                    role="option"
                    aria-selected={isActive}
                    onMouseDown={(e) => {
                      e.preventDefault();
                      applyMention(opt.handle);
                    }}
                    className={cn(
                      "flex w-full items-center justify-between gap-2 rounded-md px-2.5 py-1 text-left text-xs transition-colors cursor-pointer",
                      isActive
                        ? "bg-accent text-accent-foreground"
                        : "text-popover-foreground hover:bg-accent/50",
                    )}
                  >
                    <span className="truncate font-mono">@{opt.handle}</span>
                    {opt.label !== opt.handle && (
                      <span className="shrink-0 text-[10px] text-muted-foreground">
                        {opt.label}
                      </span>
                    )}
                  </button>
                );
              })}
            </div>
          ))}
        </div>
      )}

      {/* Slash command popover */}
      {showSlashPopover && (
        <div
          role="listbox"
          aria-label="Slash commands"
          className="absolute right-4 bottom-full left-4 z-30 mb-1.5 max-h-72 max-w-md overflow-auto rounded-[3px] border border-border bg-popover p-1 shadow-lg"
        >
          <div className="flex items-center gap-1.5 px-2 py-1 text-[10px] font-semibold tracking-wider text-muted-foreground uppercase">
            <Slash className="size-3" />
            Thread commands
          </div>
          {slashSuggestions.map((cmd, idx) => (
            <button
              key={cmd.command}
              type="button"
              role="option"
              aria-selected={idx === activeIndex % slashSuggestions.length}
              onMouseDown={(e) => {
                e.preventDefault();
                applySlashCommand(cmd.command);
              }}
              className={cn(
                "flex w-full flex-col rounded-md px-2.5 py-1.5 text-left transition-colors cursor-pointer",
                idx === activeIndex % slashSuggestions.length
                  ? "bg-accent text-accent-foreground"
                  : "text-popover-foreground hover:bg-accent/50",
              )}
            >
              <div className="flex items-center gap-1.5">
                <span className="font-mono text-xs font-semibold">
                  {cmd.label}
                </span>
                {cmd.activeRunOnly && !hasActiveAgent && (
                  <span className="text-[10px] text-muted-foreground italic">
                    (active run only)
                  </span>
                )}
              </div>
              <span className="text-[11px] text-muted-foreground">
                {cmd.description}
              </span>
            </button>
          ))}
        </div>
      )}

      {/* Slim 1-line Composer State Strip */}
      {activeRun ? (
        <div
          data-testid="composer-strip-active-agent"
          className="flex h-7 items-center justify-between gap-2 border-b border-border/60 bg-card/60 px-3 text-[11px]"
        >
          <div className="flex min-w-0 items-center gap-1.5 truncate font-mono text-muted-foreground">
            <span className="size-1.5 shrink-0 animate-pulse rounded-full bg-emerald-400" />
            <span className="truncate text-foreground/90">
              {activeRun.agentLabel}
            </span>
            <span>
              running
              {activeRun.mode && activeRun.mode !== "running"
                ? ` (${activeRun.mode})`
                : ""}
            </span>
          </div>
          <div className="flex shrink-0 items-center gap-1">
            <button
              type="button"
              disabled={disabled}
              onClick={() => applySlashCommand("/steer")}
              className="rounded-[2px] border border-border/80 bg-background/60 px-1.5 py-0.5 font-mono text-[10px] text-foreground transition-colors hover:bg-accent cursor-pointer disabled:opacity-50"
            >
              Steer
            </button>
            {onQuickPause && activeRun.canPause !== false && (
              <button
                type="button"
                disabled={disabled || quickActionBusy}
                onClick={onQuickPause}
                className="inline-flex items-center gap-1 rounded-[2px] border border-border/80 bg-background/60 px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground transition-colors hover:bg-accent hover:text-foreground cursor-pointer disabled:opacity-50"
              >
                <Pause className="size-2.5" />
                Pause
              </button>
            )}
          </div>
        </div>
      ) : waitingGate ? (
        <div
          data-testid="composer-strip-waiting-gate"
          className="flex h-7 items-center justify-between gap-2 border-b border-amber-500/25 bg-amber-500/5 px-3 text-[11px]"
        >
          <div className="flex min-w-0 items-center gap-1.5 truncate font-mono text-amber-200/90">
            <Clock className="size-3 shrink-0 text-amber-400" />
            <span className="truncate">
              {waitingGate.assignment
                ? `Waiting on ${waitingGate.assignment} approval`
                : "Waiting on human approval"}
              {waitingGate.actionName ? ` · ${waitingGate.actionName}` : ""}
            </span>
          </div>
        </div>
      ) : pipelineRun ? (
        <div
          data-testid="composer-strip-pipeline-run"
          className="flex h-7 items-center justify-between gap-2 border-b border-border/60 bg-card/50 px-3 text-[11px]"
        >
          <div className="flex min-w-0 items-center gap-1.5 truncate font-mono text-muted-foreground">
            <Loader2 className="size-3 shrink-0 animate-spin text-muted-foreground" />
            <span className="truncate text-foreground/85">
              Pipeline running
              {pipelineRun.pipelineName ? ` · ${pipelineRun.pipelineName}` : ""}
              {pipelineRun.activeStep ? ` (${pipelineRun.activeStep})` : ""}
            </span>
          </div>
        </div>
      ) : idleRun ? (
        <div
          data-testid="composer-strip-idle"
          className="flex h-7 items-center justify-between gap-2 border-b border-border/60 bg-card/40 px-3 text-[11px]"
        >
          <span
            className={cn(
              "truncate text-[11px]",
              idleRun.lastRunFailed ? "text-rose-300" : "text-muted-foreground",
            )}
          >
            {idleRun.lastRunFailed
              ? "Last run failed · inspect before retrying"
              : "Idle · Discuss, Explore with an agent, or Build"}
          </span>
          {onQuickRun && idleRun.canQuickRun !== false && (
            <button
              type="button"
              disabled={disabled || quickActionBusy}
              onClick={onQuickRun}
              className={cn(
                "inline-flex shrink-0 items-center gap-1 rounded-[2px] border px-1.5 py-0.5 font-mono text-[10px] transition-colors cursor-pointer disabled:opacity-50",
                idleRun.lastRunFailed
                  ? "border-rose-500/40 bg-rose-500/10 text-rose-200 hover:bg-rose-500/20"
                  : "border-border/80 bg-background/60 text-foreground hover:bg-accent",
              )}
            >
              {idleRun.lastRunFailed ? (
                <>
                  <RotateCcw className="size-2.5" />
                  Retry
                </>
              ) : (
                <>
                  <Play className="size-2.5" />
                  Run…
                </>
              )}
            </button>
          )}
        </div>
      ) : null}

      {submitLabel === "Send" && (
        <div
          role="group"
          aria-label="Composer action"
          className="flex flex-wrap gap-2 px-3 pt-2"
        >
          {(["Discuss", "Explore", "Build"] as const).map((name) => (
            <Button
              key={name}
              type="button"
              size="sm"
              variant={action === name ? "default" : "outline"}
              aria-pressed={action === name}
              disabled={
                disabled ||
                submitting ||
                (name === "Build" && !build) ||
                (name === "Explore" && !canExplore)
              }
              onClick={() => {
                setMode(name);
                if (name === "Build") setBuildOpen(true);
                setCursorPos(0);
              }}
            >
              {name}
            </Button>
          ))}
        </div>
      )}
      {buildForm}
      {action !== "Build" && (
        <div className="bg-card/40">
          {action === "Explore" && (
            <p className="px-3 text-xs">
              Read-only · mention @service/id for each agent. Use /plan for
              planning.
            </p>
          )}
          <textarea
            ref={textareaRef}
            aria-label="Message thread"
            value={text}
            disabled={disabled || submitting}
            rows={2}
            placeholder={
              placeholder ??
              "Message thread… (@mention, /plan, /implement, /fix, /ask, /steer)"
            }
            onChange={(e) => {
              setText(e.target.value);
              setCursorPos(e.target.selectionStart ?? e.target.value.length);
              setActiveIndex(0);
              if (e.target.value.trim().length > 0) {
                onTypingPulse();
              }
            }}
            onClick={(e) => {
              const target = e.currentTarget;
              setCursorPos(target.selectionStart ?? text.length);
            }}
            onKeyUp={(e) => {
              const target = e.currentTarget;
              setCursorPos(target.selectionStart ?? text.length);
            }}
            onKeyDown={handleKeyDown}
            className="block max-h-40 w-full resize-none bg-transparent px-4 pt-3 pb-2 text-sm text-foreground placeholder:text-muted-foreground focus:outline-none disabled:opacity-50"
          />

          <div className="flex items-center justify-between gap-2 border-t border-border/60 px-3 py-1.5">
            <div className="flex flex-wrap items-center gap-1 text-[11px] text-muted-foreground">
              {SLASH_COMMANDS.map((cmd) => (
                <button
                  key={cmd.command}
                  type="button"
                  disabled={disabled}
                  title={
                    cmd.activeRunOnly && !hasActiveAgent
                      ? `${cmd.description} (active run only)`
                      : cmd.description
                  }
                  onClick={() => applySlashCommand(cmd.command)}
                  className={cn(
                    "rounded-[2px] px-1.5 py-0.5 font-mono text-[10px] hover:bg-accent hover:text-foreground cursor-pointer disabled:opacity-50",
                    cmd.activeRunOnly && !hasActiveAgent && "opacity-55",
                  )}
                >
                  {cmd.command}
                </button>
              ))}
              <span className="hidden pl-2 text-[10px] text-muted-foreground/60 md:inline">
                Enter to send · Shift+Enter newline
              </span>
            </div>

            <Button
              type="button"
              size="sm"
              className="h-6 shrink-0 px-2.5"
              disabled={disabled || submitting || !submission}
              onClick={() => void submitCurrent()}
            >
              <Send className="size-3" />
              {submitLabel === "Send"
                ? action === "Discuss"
                  ? "Send message"
                  : "Start Explore"
                : submitLabel}
            </Button>
          </div>
        </div>
      )}
    </div>
  );
}
