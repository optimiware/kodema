import {
  CheckCircle2,
  Copy,
  ExternalLink,
  FileKey2,
  FolderOpen,
  KeyRound,
  LogIn,
  LogOut,
  RefreshCw,
  ShieldAlert,
  ShieldCheck,
  Smartphone,
} from "lucide-react";
import { useEffect, useState } from "react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Separator } from "@/components/ui/separator";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import type { AuthSessionState } from "./useAuthSession";

export interface ConnectionSettingsDialogProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  auth: AuthSessionState;
}

export function ConnectionSettingsDialog({
  open,
  onOpenChange,
  auth,
}: ConnectionSettingsDialogProps) {
  const [baseUrlInput, setBaseUrlInput] = useState(auth.config.baseUrl);
  const [caFileInput, setCaFileInput] = useState(auth.config.caFilePath ?? "");
  const [defaultProjectInput, setDefaultProjectInput] = useState(
    auth.config.defaultProjectId ?? "",
  );
  const [manualTokenInput, setManualTokenInput] = useState("");
  const [copiedCode, setCopiedCode] = useState(false);

  useEffect(() => {
    if (open) {
      setBaseUrlInput(auth.config.baseUrl);
      setCaFileInput(auth.config.caFilePath ?? "");
      setDefaultProjectInput(auth.config.defaultProjectId ?? "");
      setManualTokenInput("");
    }
  }, [open, auth.config]);

  const handleSaveServer = async () => {
    await auth.saveConfig({
      baseUrl: baseUrlInput.trim() || "https://127.0.0.1:8443",
      caFilePath: caFileInput.trim() || undefined,
      defaultProjectId: defaultProjectInput.trim() || undefined,
    });
  };

  const handlePickCa = async () => {
    const chosen = await auth.pickCAFile();
    if (chosen) {
      setCaFileInput(chosen);
    }
  };

  const handleApplyToken = async () => {
    if (!manualTokenInput.trim()) return;
    await auth.setManualToken(manualTokenInput.trim());
    setManualTokenInput("");
  };

  const handleCopyUserCode = async (code: string) => {
    try {
      await navigator.clipboard.writeText(code);
      setCopiedCode(true);
      setTimeout(() => setCopiedCode(false), 1800);
    } catch {
      // Clipboard may be unavailable
    }
  };

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-xl">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <ShieldCheck className="size-4 text-emerald-400" />
            Connection &amp; Authentication
          </DialogTitle>
          <DialogDescription>
            Configure your Kodema control-plane URL, custom PEM CA bundle, and
            OIDC or Bearer session.{" "}
            {auth.isElectron
              ? auth.bootstrap?.tokenStorageBackend === "keychain"
                ? "Tokens are stored via OS keychain encryption in Electron main and sent strictly in Authorization headers."
                : auth.bootstrap?.tokenStorageBackend === "basic_text"
                  ? "OS keyring encryption is unavailable on this Linux session (basic_text fallback detected); tokens are kept in memory only and never persisted in plaintext."
                  : "OS keychain encryption is unavailable; tokens are kept in memory only in Electron main."
              : "Tokens are kept in memory only and sent strictly in Authorization headers."}
          </DialogDescription>
        </DialogHeader>

        {/* Connection & Whoami Summary Card */}
        <div className="rounded-lg border border-border bg-muted/30 p-3 text-xs">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              {auth.status === "connected" && auth.whoami ? (
                <>
                  <Badge variant="success">
                    <CheckCircle2 className="size-3" />
                    Connected
                  </Badge>
                  <span className="font-mono font-medium text-foreground">
                    {auth.whoami.principal_id}
                  </span>
                  <span className="text-muted-foreground">
                    ({auth.whoami.kind})
                  </span>
                </>
              ) : auth.status === "connecting" ? (
                <Badge variant="secondary">
                  <RefreshCw className="size-3 animate-spin" />
                  Connecting…
                </Badge>
              ) : (
                <Badge variant="destructive">
                  <ShieldAlert className="size-3" />
                  Disconnected
                </Badge>
              )}
            </div>

            <div className="flex items-center gap-1.5">
              {auth.bootstrap && (
                <Badge variant="outline" className="font-mono text-[11px]">
                  source: {auth.bootstrap.tokenSource}
                </Badge>
              )}
              {auth.bootstrap?.hasRefreshToken && (
                <Badge variant="outline" className="text-[11px] text-emerald-300">
                  auto-refresh
                </Badge>
              )}
            </div>
          </div>

          {auth.whoami && (
            <div className="mt-2 grid grid-cols-2 gap-x-4 gap-y-1 border-t border-border/60 pt-2 text-[11px] text-muted-foreground">
              <div>
                Tenant:{" "}
                <span className="font-mono text-foreground">
                  {auth.whoami.tenant_id}
                </span>
              </div>
              <div>
                Roles:{" "}
                <span className="font-mono text-foreground">
                  {auth.whoami.roles.join(", ") || "none"}
                </span>
              </div>
              {auth.whoami.project_id && (
                <div className="col-span-2">
                  Scoped Project:{" "}
                  <span className="font-mono text-foreground">
                    {auth.whoami.project_id}
                  </span>
                </div>
              )}
            </div>
          )}

          {auth.errorText && (
            <div className="mt-2 rounded-md border border-destructive/40 bg-destructive/10 px-2.5 py-1.5 font-mono text-[11px] text-destructive-foreground">
              {auth.errorText}
            </div>
          )}
        </div>

        <Tabs defaultValue="server" className="gap-3">
          <TabsList className="w-full">
            <TabsTrigger value="server">Server &amp; TLS</TabsTrigger>
            <TabsTrigger value="oidc">OIDC Sign-In</TabsTrigger>
            <TabsTrigger value="token">Manual Token</TabsTrigger>
          </TabsList>

          {/* Server & CA Tab */}
          <TabsContent value="server" className="space-y-3">
            <div className="space-y-1.5">
              <label
                htmlFor="kodema-server-url"
                className="text-xs font-medium text-foreground"
              >
                Control-Plane URL
              </label>
              <Input
                id="kodema-server-url"
                value={baseUrlInput}
                onChange={(e) => setBaseUrlInput(e.target.value)}
                placeholder="https://127.0.0.1:8443"
                className="h-8 font-mono text-xs"
              />
            </div>

            <div className="space-y-1.5">
              <label
                htmlFor="kodema-ca-file"
                className="flex items-center justify-between text-xs font-medium text-foreground"
              >
                <span>PEM CA Certificate (KODEMA_CA_FILE)</span>
                {auth.bootstrap?.caLoaded ? (
                  <span className="text-[11px] font-normal text-emerald-400">
                    Loaded ({auth.bootstrap.caCertCount} cert
                    {auth.bootstrap.caCertCount === 1 ? "" : "s"})
                  </span>
                ) : auth.bootstrap?.caError ? (
                  <span className="text-[11px] font-normal text-amber-400">
                    {auth.bootstrap.caError}
                  </span>
                ) : (
                  <span className="text-[11px] font-normal text-muted-foreground">
                    System CAs only
                  </span>
                )}
              </label>
              <div className="flex gap-2">
                <Input
                  id="kodema-ca-file"
                  value={caFileInput}
                  onChange={(e) => setCaFileInput(e.target.value)}
                  placeholder="~/.kodema/instances/default/tls/ca.pem"
                  className="h-8 flex-1 font-mono text-xs"
                  disabled={!auth.isElectron}
                />
                {auth.isElectron && (
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => void handlePickCa()}
                  >
                    <FolderOpen className="size-3.5" />
                    Browse
                  </Button>
                )}
              </div>
              <p className="text-[11px] text-muted-foreground">
                Verified strictly with X.509 certificate validation scoped to
                the configured control-plane origin.
              </p>
            </div>

            <div className="space-y-1.5">
              <label
                htmlFor="kodema-default-project"
                className="text-xs font-medium text-foreground"
              >
                Default Project ID (optional)
              </label>
              <Input
                id="kodema-default-project"
                value={defaultProjectInput}
                onChange={(e) => setDefaultProjectInput(e.target.value)}
                placeholder="auto-select first available project"
                className="h-8 font-mono text-xs"
              />
            </div>

            {(auth.bootstrap?.detectedEnvShPath ||
              auth.bootstrap?.detectedSessionPath) && (
              <div className="rounded-md border border-border/70 bg-muted/20 px-2.5 py-2 text-[11px] text-muted-foreground">
                <div className="font-medium text-foreground/80">
                  Auto-detected local CLI bootstrap:
                </div>
                {auth.bootstrap.detectedSessionPath && (
                  <div className="truncate font-mono">
                    session.json: {auth.bootstrap.detectedSessionPath}
                  </div>
                )}
                {auth.bootstrap.detectedEnvShPath && (
                  <div className="truncate font-mono">
                    env.sh: {auth.bootstrap.detectedEnvShPath}
                  </div>
                )}
              </div>
            )}

            <div className="flex justify-end gap-2 pt-1">
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={() => void auth.probeConnection(baseUrlInput)}
                disabled={auth.status === "connecting"}
              >
                <RefreshCw
                  className={
                    auth.status === "connecting"
                      ? "size-3.5 animate-spin"
                      : "size-3.5"
                  }
                />
                Test
              </Button>
              <Button
                type="button"
                size="sm"
                onClick={() => void handleSaveServer()}
                disabled={auth.status === "connecting"}
              >
                Save &amp; Connect
              </Button>
            </div>
          </TabsContent>

          {/* OIDC Login Tab */}
          <TabsContent value="oidc" className="space-y-3">
            {auth.discovery ? (
              <div className="rounded-md border border-border/70 bg-muted/20 p-2.5 text-[11px] text-muted-foreground">
                <div className="flex items-center justify-between">
                  <span className="font-medium text-foreground">
                    OIDC Discovery Active
                  </span>
                  <Badge variant="outline" className="font-mono text-[10px]">
                    client: {auth.discovery.client_id}
                  </Badge>
                </div>
                <div className="mt-1 truncate font-mono">
                  issuer: {auth.discovery.issuer}
                </div>
              </div>
            ) : (
              <div className="rounded-md border border-amber-500/30 bg-amber-500/10 p-2.5 text-xs text-amber-200">
                Could not load{" "}
                <code className="font-mono">
                  /.well-known/kodema-configuration
                </code>{" "}
                from <code className="font-mono">{auth.config.baseUrl}</code>.
                Check the server URL &amp; CA file first.
              </div>
            )}

            {!auth.devicePrompt ? (
              <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                <Button
                  type="button"
                  variant="default"
                  disabled={!auth.isElectron || auth.authBusy}
                  onClick={() =>
                    void auth.loginWithPkce({ promptSelectAccount: true })
                  }
                >
                  <LogIn className="size-4" />
                  {auth.authBusy ? "Waiting for Browser…" : "Sign In (Browser PKCE)"}
                </Button>

                <Button
                  type="button"
                  variant="secondary"
                  disabled={!auth.isElectron || auth.authBusy}
                  onClick={() => void auth.startDeviceLogin()}
                >
                  <Smartphone className="size-4" />
                  Device Code Sign-In
                </Button>
              </div>
            ) : (
              <div className="space-y-3 rounded-lg border border-border bg-muted/30 p-3">
                <div className="flex items-center justify-between">
                  <span className="text-xs font-medium">
                    Approve Device Sign-In
                  </span>
                  <Badge variant="warning">Waiting for approval…</Badge>
                </div>
                <div className="flex items-center justify-between rounded-md border border-border bg-background px-3 py-2">
                  <span className="font-mono text-lg font-bold tracking-widest text-foreground">
                    {auth.devicePrompt.userCode}
                  </span>
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    onClick={() =>
                      void handleCopyUserCode(auth.devicePrompt!.userCode)
                    }
                  >
                    <Copy className="size-3.5" />
                    {copiedCode ? "Copied" : "Copy"}
                  </Button>
                </div>
                <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                  <Button
                    type="button"
                    size="sm"
                    onClick={() =>
                      void auth.openExternalUrl(
                        auth.devicePrompt!.verificationUriComplete ??
                          auth.devicePrompt!.verificationUri,
                      )
                    }
                  >
                    <ExternalLink className="size-3.5" />
                    Open Verification Page
                  </Button>
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    onClick={() => void auth.cancelDeviceLogin()}
                  >
                    Cancel
                  </Button>
                </div>
              </div>
            )}

            {!auth.isElectron && (
              <p className="text-[11px] text-muted-foreground">
                Native PKCE loopback &amp; Device flows run in Electron desktop
                mode. In pure browser dev mode, use same-origin cookies or the
                Manual Token tab.
              </p>
            )}
          </TabsContent>

          {/* Manual Token Tab */}
          <TabsContent value="token" className="space-y-3">
            <div className="space-y-1.5">
              <label
                htmlFor="kodema-manual-token"
                className="flex items-center gap-1.5 text-xs font-medium text-foreground"
              >
                <KeyRound className="size-3.5" />
                Bearer Access Token
              </label>
              <Input
                id="kodema-manual-token"
                type="password"
                value={manualTokenInput}
                onChange={(e) => setManualTokenInput(e.target.value)}
                placeholder="Paste a Kodema JWT or service token…"
                className="h-8 font-mono text-xs"
              />
              <p className="text-[11px] text-muted-foreground">
                {auth.isElectron
                  ? auth.bootstrap?.tokenStorageBackend === "keychain"
                    ? "Stored in Electron main via OS keychain encryption (safeStorage) and scoped to this server origin."
                    : "Kept in Electron main memory only (OS keychain encryption unavailable on this session) and scoped to this server origin."
                  : "Kept in memory only in browser dev mode and scoped to this server origin."}
              </p>
            </div>
            <div className="flex justify-end">
              <Button
                type="button"
                size="sm"
                disabled={!manualTokenInput.trim()}
                onClick={() => void handleApplyToken()}
              >
                <FileKey2 className="size-3.5" />
                Apply Token &amp; Connect
              </Button>
            </div>
          </TabsContent>
        </Tabs>

        <Separator />

        <DialogFooter className="justify-between">
          <Button
            type="button"
            size="sm"
            variant="destructive"
            onClick={() => void auth.signOut()}
            disabled={!auth.whoami && !auth.bootstrap?.hasToken}
          >
            <LogOut className="size-3.5" />
            Sign Out
          </Button>
          <Button
            type="button"
            size="sm"
            variant="outline"
            onClick={() => onOpenChange(false)}
          >
            Close
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
