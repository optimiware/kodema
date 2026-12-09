import { Archive, AtSign, Send, Slash } from "lucide-react";
import { useMemo, useRef, useState } from "react";
import { Button } from "@/components/ui/button";
import { cn } from "@/lib/utils";
import {
  SLASH_COMMANDS,
  detectMentionTrigger,
  detectSlashTrigger,
  parseComposerInput,
  type ParsedComposerSubmission,
} from "./composerHelpers";

export interface ThreadComposerProps {
  disabled?: boolean;
  archivedReason?: string | null;
  participants: readonly string[];
  onSend: (submission: ParsedComposerSubmission) => Promise<void> | void;
  onTypingPulse: () => void;
}

export function ThreadComposer({
  disabled = false,
  archivedReason = null,
  participants,
  onSend,
  onTypingPulse,
}: ThreadComposerProps) {
  const [text, setText] = useState("");
  const [cursorPos, setCursorPos] = useState(0);
  const [activeIndex, setActiveIndex] = useState(0);
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const lastPulseAtRef = useRef<number>(0);

  const mentionMatch = useMemo(
    () => detectMentionTrigger(text, cursorPos),
    [text, cursorPos],
  );
  const slashQuery = useMemo(
    () => (mentionMatch ? null : detectSlashTrigger(text, cursorPos)),
    [mentionMatch, text, cursorPos],
  );

  const mentionSuggestions = useMemo(() => {
    if (!mentionMatch) return [];
    const q = mentionMatch.query.toLowerCase();
    return participants
      .filter((p) => p.toLowerCase().includes(q))
      .slice(0, 6);
  }, [mentionMatch, participants]);

  const slashSuggestions = useMemo(() => {
    if (!slashQuery) return [];
    return SLASH_COMMANDS.filter((c) => c.command.startsWith(slashQuery));
  }, [slashQuery]);

  const showMentionPopover = !disabled && mentionSuggestions.length > 0;
  const showSlashPopover =
    !disabled && !showMentionPopover && slashSuggestions.length > 0;

  const maybeEmitTypingPulse = () => {
    const now = Date.now();
    if (now - lastPulseAtRef.current >= 3000) {
      lastPulseAtRef.current = now;
      onTypingPulse();
    }
  };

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

  const submitCurrent = () => {
    if (disabled) return;
    const parsed = parseComposerInput(text);
    if (!parsed) return;
    setText("");
    setCursorPos(0);
    setActiveIndex(0);
    void onSend(parsed);
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (showMentionPopover) {
      if (e.key === "ArrowDown") {
        e.preventDefault();
        setActiveIndex((i) => (i + 1) % mentionSuggestions.length);
        return;
      }
      if (e.key === "ArrowUp") {
        e.preventDefault();
        setActiveIndex(
          (i) => (i - 1 + mentionSuggestions.length) % mentionSuggestions.length,
        );
        return;
      }
      if (e.key === "Enter" || e.key === "Tab") {
        e.preventDefault();
        const chosen = mentionSuggestions[activeIndex % mentionSuggestions.length];
        if (chosen) applyMention(chosen);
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
      submitCurrent();
    }
  };

  if (archivedReason) {
    return (
      <div className="border-t border-border bg-muted/30 px-4 py-3">
        <div className="flex items-center gap-2 rounded-lg border border-border bg-background/60 px-3 py-2.5 text-xs text-muted-foreground">
          <Archive className="size-4 shrink-0 text-amber-400" />
          <span>{archivedReason}</span>
        </div>
      </div>
    );
  }

  return (
    <div className="relative border-t border-border bg-card/40 px-4 py-3">
      {/* Mention autocomplete popover */}
      {showMentionPopover && (
        <div
          role="listbox"
          aria-label="Mention participants"
          className="absolute right-4 bottom-full left-4 z-30 mb-1.5 max-w-sm rounded-lg border border-border bg-popover p-1 shadow-xl"
        >
          <div className="flex items-center gap-1.5 px-2 py-1 text-[10px] font-semibold tracking-wider text-muted-foreground uppercase">
            <AtSign className="size-3" />
            Mention participant
          </div>
          {mentionSuggestions.map((handle, idx) => (
            <button
              key={handle}
              type="button"
              role="option"
              aria-selected={idx === activeIndex % mentionSuggestions.length}
              onMouseDown={(e) => {
                e.preventDefault();
                applyMention(handle);
              }}
              className={cn(
                "flex w-full items-center justify-between rounded-md px-2.5 py-1.5 text-left text-xs transition-colors cursor-pointer",
                idx === activeIndex % mentionSuggestions.length
                  ? "bg-accent text-accent-foreground"
                  : "text-popover-foreground hover:bg-accent/50",
              )}
            >
              <span className="font-mono">@{handle}</span>
            </button>
          ))}
        </div>
      )}

      {/* Slash command popover */}
      {showSlashPopover && (
        <div
          role="listbox"
          aria-label="Slash commands"
          className="absolute right-4 bottom-full left-4 z-30 mb-1.5 max-w-md rounded-lg border border-border bg-popover p-1 shadow-xl"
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
              <span className="font-mono text-xs font-semibold">
                {cmd.label}
              </span>
              <span className="text-[11px] text-muted-foreground">
                {cmd.description}
              </span>
            </button>
          ))}
        </div>
      )}

      <div className="rounded-lg border border-input bg-background/80 focus-within:ring-2 focus-within:ring-ring">
        <textarea
          ref={textareaRef}
          aria-label="Message task thread"
          value={text}
          disabled={disabled}
          rows={2}
          placeholder="Message thread… Type @ to mention or /steer, /pause, /chat"
          onChange={(e) => {
            setText(e.target.value);
            setCursorPos(e.target.selectionStart ?? e.target.value.length);
            setActiveIndex(0);
            if (e.target.value.trim().length > 0) {
              maybeEmitTypingPulse();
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
          className="block max-h-40 w-full resize-none bg-transparent px-3 pt-2.5 pb-1.5 text-sm text-foreground placeholder:text-muted-foreground focus:outline-none disabled:opacity-50"
        />

        <div className="flex items-center justify-between border-t border-border/50 px-2.5 py-1.5">
          <div className="flex items-center gap-1 text-[11px] text-muted-foreground">
            {SLASH_COMMANDS.map((cmd) => (
              <button
                key={cmd.command}
                type="button"
                disabled={disabled}
                onClick={() => applySlashCommand(cmd.command)}
                className="rounded px-1.5 py-0.5 font-mono text-[10px] hover:bg-accent hover:text-foreground cursor-pointer disabled:opacity-50"
              >
                {cmd.command}
              </button>
            ))}
            <span className="hidden pl-2 text-[10px] text-muted-foreground/70 sm:inline">
              Enter to send · Shift+Enter newline
            </span>
          </div>

          <Button
            type="button"
            size="sm"
            className="h-7 px-2.5"
            disabled={disabled || !parseComposerInput(text)}
            onClick={submitCurrent}
          >
            <Send className="size-3.5" />
            Send
          </Button>
        </div>
      </div>
    </div>
  );
}
