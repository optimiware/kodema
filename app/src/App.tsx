import {
  KodemaApiError,
  type components,
} from "@kodema/sdk";
import {
  FolderKanban,
  MessageSquareText,
  PanelRight,
  RefreshCw,
  ShieldCheck,
  Terminal,
} from "lucide-react";
import { useCallback, useEffect, useState } from "react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";
import { Separator } from "@/components/ui/separator";
import { createAppKodemaClient } from "@/lib/kodema";

type WhoamiResult = components["schemas"]["PrincipalWhoamiResult"];

export function App() {
  const [baseUrl, setBaseUrl] = useState("https://127.0.0.1:8443");
  const [tokenSource, setTokenSource] = useState<string>("none");
  const [whoami, setWhoami] = useState<WhoamiResult | null>(null);
  const [status, setStatus] = useState<"idle" | "connecting" | "connected" | "error">("idle");
  const [errorText, setErrorText] = useState<string | null>(null);
  const [showInspector, setShowInspector] = useState(true);

  const probeConnection = useCallback(async (targetUrl: string) => {
    setStatus("connecting");
    setErrorText(null);
    try {
      const client = createAppKodemaClient({ baseUrl: targetUrl });
      const identity = await client.get("/api/v1/whoami");
      setWhoami(identity);
      setStatus("connected");
    } catch (err) {
      setWhoami(null);
      setStatus("error");
      if (err instanceof KodemaApiError) {
        setErrorText(`${err.status} ${err.code}: ${err.message}`);
      } else if (err instanceof Error) {
        setErrorText(err.message);
      } else {
        setErrorText("Failed to reach Kodema control plane");
      }
    }
  }, []);

  useEffect(() => {
    let active = true;
    const init = async () => {
      const desktop = window.kodemaDesktop;
      if (desktop) {
        const boot = await desktop.getBootstrap();
        if (!active) return;
        setBaseUrl(boot.config.baseUrl);
        setTokenSource(boot.tokenSource);
        if (boot.hasToken) {
          await probeConnection(boot.config.baseUrl);
        }
      }
    };
    void init();
    return () => {
      active = false;
    };
  }, [probeConnection]);

  return (
    <div className="flex h-full w-full flex-col bg-background text-foreground">
      {/* Top Bar */}
      <header className="flex h-12 shrink-0 items-center justify-between border-b border-border px-4">
        <div className="flex items-center gap-2.5">
          <div className="flex size-7 items-center justify-center rounded-md bg-primary text-primary-foreground">
            <Terminal className="size-4" />
          </div>
          <span className="text-sm font-semibold tracking-tight">Kodema</span>
          <Badge variant="outline">
            {window.kodemaDesktop ? "Electron" : "Web Dev"}
          </Badge>
          {status === "connected" && whoami ? (
            <Badge variant="success">
              <ShieldCheck className="size-3" />
              {whoami.principal_id}
            </Badge>
          ) : status === "error" ? (
            <Badge variant="destructive">Disconnected</Badge>
          ) : (
            <Badge variant="secondary">Not connected</Badge>
          )}
        </div>

        <div className="flex items-center gap-2">
          <Input
            aria-label="Kodema server URL"
            value={baseUrl}
            onChange={(e) => setBaseUrl(e.target.value)}
            className="h-8 w-64 font-mono text-xs"
            placeholder="https://127.0.0.1:8443"
          />
          <Button
            size="sm"
            variant="secondary"
            onClick={() => void probeConnection(baseUrl)}
            disabled={status === "connecting"}
          >
            <RefreshCw
              className={status === "connecting" ? "animate-spin" : undefined}
            />
            Connect
          </Button>
          <Button
            size="icon"
            variant="ghost"
            aria-label="Toggle inspector"
            onClick={() => setShowInspector((prev) => !prev)}
          >
            <PanelRight />
          </Button>
        </div>
      </header>

      {/* Main 3-Pane Workspace Shell */}
      <div className="flex min-h-0 flex-1">
        {/* Left Sidebar: Projects & Tasks */}
        <aside className="flex w-64 shrink-0 flex-col border-r border-border bg-card/40">
          <div className="flex items-center justify-between px-3 py-2.5">
            <div className="flex items-center gap-2 text-xs font-semibold tracking-wider text-muted-foreground uppercase">
              <FolderKanban className="size-3.5" />
              Projects &amp; Tasks
            </div>
          </div>
          <Separator />
          <ScrollArea className="flex-1 p-3">
            <p className="text-xs leading-relaxed text-muted-foreground">
              Sidebar scaffold ready for Project switcher, Task list, and live{" "}
              <code className="font-mono text-foreground">
                streamProjectEvents
              </code>{" "}
              badges.
            </p>
          </ScrollArea>
        </aside>

        {/* Center Pane: Multiplayer Task Thread Room */}
        <main className="flex min-w-0 flex-1 flex-col">
          <div className="flex h-11 shrink-0 items-center justify-between border-b border-border px-4">
            <div className="flex items-center gap-2 text-sm font-medium">
              <MessageSquareText className="size-4 text-muted-foreground" />
              <span>Task Thread Room</span>
            </div>
            <span className="font-mono text-xs text-muted-foreground">
              token: {tokenSource}
            </span>
          </div>

          <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
            <h1 className="text-lg font-semibold tracking-tight">
              Kodema Desktop Scaffold Ready
            </h1>
            <p className="max-w-md text-sm text-muted-foreground">
              Electron + Vite + React 19 + TypeScript + Tailwind v4 + shadcn
              Base UI wired to{" "}
              <code className="font-mono text-foreground">@kodema/sdk</code>.
            </p>
            {errorText && (
              <div className="max-w-lg rounded-md border border-destructive/40 bg-destructive/10 px-3 py-2 font-mono text-xs text-destructive-foreground">
                {errorText}
              </div>
            )}
          </div>
        </main>

        {/* Right Drawer: Task & Execution Inspector */}
        {showInspector && (
          <aside className="flex w-80 shrink-0 flex-col border-l border-border bg-card/40">
            <div className="flex h-11 shrink-0 items-center px-3 text-xs font-semibold tracking-wider text-muted-foreground uppercase">
              Inspector
            </div>
            <Separator />
            <ScrollArea className="flex-1 p-3">
              <p className="text-xs leading-relaxed text-muted-foreground">
                Inspector scaffold ready for Task details, KV diff viewer (
                <code className="font-mono text-foreground">
                  kv://sha256:...
                </code>
                ), execution logs, and lifecycle actions.
              </p>
            </ScrollArea>
          </aside>
        )}
      </div>
    </div>
  );
}
