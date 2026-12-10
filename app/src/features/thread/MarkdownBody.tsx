import { Check, Copy, FileCode2 } from "lucide-react";
import { Fragment, useState, type ReactNode } from "react";
import { parseKvUri } from "@/features/inspector/kvUtils";
import { cn } from "@/lib/utils";

export interface MarkdownBodyProps {
  text: string;
  onSelectKvRef?: (kvUri: string) => void;
  className?: string;
}

type BlockSegment =
  | { type: "code"; lang: string; code: string }
  | { type: "text"; content: string };

function splitFencedCodeBlocks(input: string): BlockSegment[] {
  const segments: BlockSegment[] = [];
  const fenceRegex = /```([a-zA-Z0-9_+-]*)\n([\s\S]*?)```/g;
  let lastIdx = 0;
  let match: RegExpExecArray | null;

  while ((match = fenceRegex.exec(input)) !== null) {
    if (match.index > lastIdx) {
      segments.push({
        type: "text",
        content: input.slice(lastIdx, match.index),
      });
    }
    segments.push({
      type: "code",
      lang: match[1] ?? "",
      code: (match[2] ?? "").replace(/\n$/, ""),
    });
    lastIdx = fenceRegex.lastIndex;
  }

  if (lastIdx < input.length) {
    segments.push({ type: "text", content: input.slice(lastIdx) });
  }
  return segments;
}

function CodeBlock({ lang, code }: { lang: string; code: string }) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(code);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      // Clipboard may be unavailable
    }
  };

  return (
    <div className="my-2 overflow-hidden rounded-lg border border-border bg-zinc-950/90">
      <div className="flex items-center justify-between border-b border-border/70 bg-muted/30 px-3 py-1 text-[11px] text-muted-foreground">
        <span className="font-mono">{lang || "code"}</span>
        <button
          type="button"
          onClick={() => void handleCopy()}
          className="inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[10px] hover:bg-accent hover:text-foreground cursor-pointer"
        >
          {copied ? (
            <>
              <Check className="size-3 text-emerald-400" />
              Copied
            </>
          ) : (
            <>
              <Copy className="size-3" />
              Copy
            </>
          )}
        </button>
      </div>
      <pre className="overflow-x-auto p-3 font-mono text-xs leading-relaxed text-zinc-100">
        <code>{code}</code>
      </pre>
    </div>
  );
}

/**
 * Renders inline tokens: inline code (`...`), bold (**...**), italic (*...*),
 * `@mentions`, and clickable `kv://sha256:...` artifact links.
 */
function renderInline(
  line: string,
  onSelectKvRef?: (kvUri: string) => void,
): ReactNode[] {
  const tokenRegex =
    /(`[^`\n]+`|\*\*[^*\n]+\*\*|\*[^*\n]+\*|\b(?:thread-archive:)?(?:kv:\/\/[a-zA-Z0-9._:/-]+|kv:sha256:[0-9a-f]{64})\b|(?:^|[\s(])@[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,63})/g;
  const parts: ReactNode[] = [];
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let keyIdx = 0;

  while ((match = tokenRegex.exec(line)) !== null) {
    if (match.index > lastIndex) {
      parts.push(line.slice(lastIndex, match.index));
    }
    const token = match[0];

    if (token.startsWith("`") && token.endsWith("`")) {
      parts.push(
        <code
          key={keyIdx++}
          className="rounded bg-muted px-1.5 py-0.5 font-mono text-[12px] text-foreground"
        >
          {token.slice(1, -1)}
        </code>,
      );
    } else if (token.startsWith("**") && token.endsWith("**")) {
      parts.push(
        <strong key={keyIdx++} className="font-semibold text-foreground">
          {token.slice(2, -2)}
        </strong>,
      );
    } else if (token.startsWith("*") && token.endsWith("*")) {
      parts.push(
        <em key={keyIdx++} className="italic">
          {token.slice(1, -1)}
        </em>,
      );
    } else if (
      token.startsWith("kv://") ||
      token.startsWith("kv:") ||
      token.startsWith("thread-archive:")
    ) {
      const parsed = parseKvUri(token);
      if (parsed && onSelectKvRef) {
        parts.push(
          <button
            key={keyIdx++}
            type="button"
            onClick={() => onSelectKvRef(parsed.uri)}
            className="inline-flex items-center gap-1 rounded border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 font-mono text-[11px] text-sky-300 transition-colors hover:bg-sky-500/20 cursor-pointer"
          >
            <FileCode2 className="size-3" />
            {parsed.shortLabel}
          </button>,
        );
      } else {
        parts.push(
          <code key={keyIdx++} className="font-mono text-xs text-sky-300">
            {token}
          </code>,
        );
      }
    } else {
      const atIdx = token.indexOf("@");
      const prefix = atIdx > 0 ? token.slice(0, atIdx) : "";
      const mention = token.slice(atIdx);
      parts.push(
        <Fragment key={keyIdx++}>
          {prefix}
          <span className="rounded bg-indigo-500/20 px-1 py-0.5 font-medium text-indigo-300">
            {mention}
          </span>
        </Fragment>,
      );
    }

    lastIndex = tokenRegex.lastIndex;
  }

  if (lastIndex < line.length) {
    parts.push(line.slice(lastIndex));
  }
  return parts;
}

function renderTextBlock(
  content: string,
  onSelectKvRef?: (kvUri: string) => void,
): ReactNode {
  const lines = content.split("\n");
  return (
    <div className="space-y-1">
      {lines.map((line, idx) => {
        if (line.trim().length === 0) {
          return <div key={idx} className="h-1.5" />;
        }
        const headingMatch = /^(#{1,3})\s+(.*)$/.exec(line);
        if (headingMatch) {
          const level = headingMatch[1]!.length;
          return (
            <div
              key={idx}
              className={cn(
                "font-semibold tracking-tight text-foreground",
                level === 1
                  ? "text-sm pt-1"
                  : level === 2
                    ? "text-[13px] pt-0.5"
                    : "text-xs uppercase tracking-wider text-muted-foreground",
              )}
            >
              {renderInline(headingMatch[2] ?? "", onSelectKvRef)}
            </div>
          );
        }
        if (line.startsWith("> ")) {
          return (
            <blockquote
              key={idx}
              className="border-l-2 border-border pl-3 text-muted-foreground italic"
            >
              {renderInline(line.slice(2), onSelectKvRef)}
            </blockquote>
          );
        }
        const bulletMatch = /^\s*[-*]\s+(.*)$/.exec(line);
        if (bulletMatch) {
          return (
            <div key={idx} className="flex gap-2 pl-1">
              <span className="text-muted-foreground">•</span>
              <span className="min-w-0 flex-1">
                {renderInline(bulletMatch[1] ?? "", onSelectKvRef)}
              </span>
            </div>
          );
        }
        return (
          <p key={idx} className="leading-relaxed break-words">
            {renderInline(line, onSelectKvRef)}
          </p>
        );
      })}
    </div>
  );
}

export function MarkdownBody({
  text,
  onSelectKvRef,
  className,
}: MarkdownBodyProps) {
  const segments = splitFencedCodeBlocks(text);
  return (
    <div className={cn("text-[13px] text-foreground/95", className)}>
      {segments.map((seg, idx) =>
        seg.type === "code" ? (
          <CodeBlock key={idx} lang={seg.lang} code={seg.code} />
        ) : (
          <Fragment key={idx}>
            {renderTextBlock(seg.content, onSelectKvRef)}
          </Fragment>
        ),
      )}
    </div>
  );
}
