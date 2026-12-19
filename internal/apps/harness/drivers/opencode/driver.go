package opencode

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
)

const (
	defaultMCPDetachRetries = 3
	defaultMCPDetachBackoff = 25 * time.Millisecond
)

type orphanedMCP struct {
	sessionID  string
	serverName string
}

// DriverConfig configures the OpenCode harness Driver.
type DriverConfig struct {
	Client            Client
	EnableEventStream bool
}

// Driver adapts an OpenCode v2 Client to Kodema's universal harness.Driver.
type Driver struct {
	client            Client
	enableEventStream bool

	mu          sync.Mutex
	orphanedMCP map[orphanedMCP]struct{}
}

var _ harness.Driver = (*Driver)(nil)

// NewDriver validates cfg and returns an OpenCode harness.Driver.
func NewDriver(cfg DriverConfig) (*Driver, error) {
	if cfg.Client == nil {
		return nil, fmt.Errorf("opencode driver requires a Client")
	}
	return &Driver{
		client:            cfg.Client,
		enableEventStream: cfg.EnableEventStream,
		orphanedMCP:       make(map[orphanedMCP]struct{}),
	}, nil
}

// Name reports "opencode".
func (d *Driver) Name() string { return "opencode" }

// Abort interrupts the active OpenCode session via POST /api/session/{id}/interrupt.
func (d *Driver) Abort(ctx context.Context, sessionID string) error {
	if strings.TrimSpace(sessionID) == "" {
		return nil
	}
	return d.client.AbortSession(ctx, sessionID)
}

// RunTurn executes one turn against OpenCode v2: creates/reuses the session,
// attaches/detaches any sandbox or read-only MCP servers, optionally streams
// SSE events, enforces read-only session permissions for chat/plan turns,
// submits the prompt, and returns the assembled response and tool summary.
func (d *Driver) RunTurn(ctx context.Context, req harness.TurnRequest, onEvent func(harness.TurnEvent)) (harness.TurnResult, error) {
	readOnly := req.IsReadOnly()
	workdir := strings.TrimSpace(req.Workdir)
	if readOnly && workdir == "" {
		emptyDir, err := os.MkdirTemp("", "kodema-opencode-ro-*")
		if err != nil {
			return harness.TurnResult{}, fmt.Errorf("create ephemeral opencode read-only dir: %w", err)
		}
		if err := os.Chmod(emptyDir, 0o700); err != nil {
			_ = os.RemoveAll(emptyDir)
			return harness.TurnResult{}, fmt.Errorf("chmod ephemeral opencode read-only dir: %w", err)
		}
		defer func() { _ = os.RemoveAll(emptyDir) }()
		workdir = emptyDir
	}

	mcpServers := req.MCPServers
	var allowedReadOnlyTools []string
	if readOnly {
		// In read-only mode, NEVER attach writer/sandbox/ambient MCP servers;
		// allow ONLY the confined kodema_ro MCP server if supplied.
		mcpServers = nil
		if roCfg, ok := req.MCPServers[harness.ReadOnlyMCPServerName]; ok && roCfg.Enabled && strings.TrimSpace(roCfg.URL) != "" {
			roCfg.Name = harness.ReadOnlyMCPServerName
			if strings.TrimSpace(roCfg.Directory) == "" {
				roCfg.Directory = workdir
			}
			mcpServers = map[string]harness.MCPServerConfig{
				harness.ReadOnlyMCPServerName: roCfg,
			}
			hasGit := true
			if req.ReadOnlyWorkspace != nil {
				hasGit = req.ReadOnlyWorkspace.HasGitRepo()
			}
			for _, tool := range harness.ReadOnlyAllowedToolNames(hasGit) {
				allowedReadOnlyTools = append(allowedReadOnlyTools, harness.ReadOnlyMCPServerName+"_"+tool)
			}
		}
	}

	if req.CheckoutCommit != "" && len(mcpServers) > 0 {
		if _, ok := d.client.(MCPClient); !ok {
			return harness.TurnResult{}, fmt.Errorf("pinned MCP tools unavailable")
		}
	}
	sessionID := strings.TrimSpace(req.SessionID)
	if req.FreshSession || sessionID == "" {
		created, err := d.client.CreateSession(ctx, workdir, req.SessionTitle)
		if err != nil {
			return harness.TurnResult{}, fmt.Errorf("create opencode session: %w", err)
		}
		sessionID = strings.TrimSpace(created.ID)
	}

	if onEvent != nil && sessionID != "" {
		onEvent(harness.TurnEvent{
			Type:      harness.TurnEventSession,
			SessionID: sessionID,
		})
	}

	if len(mcpServers) > 0 {
		if mcpClient, ok := d.client.(MCPClient); ok {
			names := make([]string, 0, len(mcpServers))
			for name := range mcpServers {
				names = append(names, name)
			}
			sort.Strings(names)
			var attached []string
			defer func() {
				for i := len(attached) - 1; i >= 0; i-- {
					d.detachWithRetry(context.WithoutCancel(ctx), mcpClient, sessionID, attached[i])
				}
			}()
			for _, name := range names {
				cfg := mcpServers[name]
				d.detachOrphans(ctx, mcpClient, cfg.Name)
				if err := mcpClient.AttachMCPServer(ctx, sessionID, cfg); err != nil {
					return harness.TurnResult{SessionID: sessionID}, fmt.Errorf("attach MCP server %q: %w", cfg.Name, err)
				}
				attached = append(attached, cfg.Name)
			}
		}
	}

	var streamStop context.CancelFunc
	var streamWG sync.WaitGroup
	var streamedToolsMu sync.Mutex
	streamedTools := false
	if d.enableEventStream && onEvent != nil {
		if streamer, ok := d.client.(EventStreamClient); ok {
			var streamCtx context.Context
			streamCtx, streamStop = context.WithCancel(ctx)
			streamWG.Add(1)
			go func() {
				defer streamWG.Done()
				_ = streamer.StreamSessionEvents(streamCtx, sessionID, func(evt harness.TurnEvent) {
					if evt.Type == harness.TurnEventToolUse {
						streamedToolsMu.Lock()
						streamedTools = true
						streamedToolsMu.Unlock()
					}
					onEvent(evt)
				})
			}()
		}
	}

	msgReq := MessageRequest{
		PinnedSandbox:        req.CheckoutCommit != "" && !readOnly && mcpServers["sandbox"].Enabled,
		Directory:            workdir,
		Prompt:               req.Prompt,
		Mode:                 req.Mode,
		ReadOnly:             readOnly,
		AllowedReadOnlyTools: allowedReadOnlyTools,
		Model:                req.Model,
		Agent:                req.Agent,
		ThreadID:             req.ThreadID,
		DisabledTools:        req.DisabledTools,
		MCPServers:           mcpServers,
	}
	if !readOnly {
		msgReq.ExecutionID = req.ExecutionID
		msgReq.ActionID = req.ActionID
	}
	if req.PerTurnProxyRouting && req.Proxy.TurnPrefix != "" {
		msgReq.ProxyPathPrefix = req.Proxy.TurnPrefix
	}

	resp, err := d.client.SendMessage(ctx, sessionID, msgReq)
	if streamStop != nil {
		streamStop()
		streamWG.Wait()
	}
	if err != nil {
		return harness.TurnResult{SessionID: sessionID}, err
	}

	if onEvent != nil {
		streamedToolsMu.Lock()
		alreadyStreamed := streamedTools
		streamedToolsMu.Unlock()
		if !alreadyStreamed {
			for _, tool := range resp.ToolSummary {
				onEvent(harness.TurnEvent{
					Type:      harness.TurnEventToolUse,
					SessionID: sessionID,
					ToolName:  tool,
				})
			}
		}
		if strings.TrimSpace(resp.Text) != "" {
			onEvent(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: sessionID,
				Text:      resp.Text,
			})
		}
	}

	return harness.TurnResult{
		SessionID:   sessionID,
		Text:        resp.Text,
		MessageID:   resp.MessageID,
		ToolSummary: resp.ToolSummary,
	}, nil
}

func (d *Driver) detachOrphans(ctx context.Context, mcpClient MCPClient, serverName string) {
	d.mu.Lock()
	var orphans []string
	for entry := range d.orphanedMCP {
		if entry.serverName == serverName {
			orphans = append(orphans, entry.sessionID)
		}
	}
	d.mu.Unlock()
	for _, sid := range orphans {
		if err := mcpClient.DetachMCPServer(ctx, sid, serverName); err == nil {
			d.mu.Lock()
			delete(d.orphanedMCP, orphanedMCP{sessionID: sid, serverName: serverName})
			d.mu.Unlock()
		}
	}
}

func (d *Driver) detachWithRetry(ctx context.Context, mcpClient MCPClient, sessionID, serverName string) {
	for attempt := 0; attempt < defaultMCPDetachRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(defaultMCPDetachBackoff * time.Duration(attempt))
		}
		if err := mcpClient.DetachMCPServer(ctx, sessionID, serverName); err == nil {
			d.mu.Lock()
			delete(d.orphanedMCP, orphanedMCP{sessionID: sessionID, serverName: serverName})
			d.mu.Unlock()
			return
		}
	}
	d.mu.Lock()
	d.orphanedMCP[orphanedMCP{sessionID: sessionID, serverName: serverName}] = struct{}{}
	d.mu.Unlock()
}
