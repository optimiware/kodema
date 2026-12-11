// Package codex implements Kodema's headless Codex CLI harness driver.
package codex

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/procutil"
)

// DefaultBinary is the default Codex CLI executable name.
const DefaultBinary = "codex"

// Config configures the Codex CLI harness driver.
type Config struct {
	Binary         string
	CodexHome      string
	ExtraArgs      []string
	Model          string
	GracePeriod    time.Duration
	MaxLineBytes   int
	Environ        func() []string
	CommandBuilder procutil.CommandBuilder
}

// Driver runs Codex headlessly (`codex exec --json` / `codex exec resume --json <id> -`),
// routing all LLM traffic through Kodema's loopback proxy with per-turn
// ephemeral credentials and clean process-group teardown on cancellation/Abort.
type Driver struct {
	binary         string
	codexHome      string
	extraArgs      []string
	model          string
	gracePeriod    time.Duration
	maxLineBytes   int
	environ        func() []string
	commandBuilder procutil.CommandBuilder
	tracker        *procutil.Tracker
}

var _ harness.Driver = (*Driver)(nil)

// New constructs a Codex CLI Driver.
func New(cfg Config) (*Driver, error) {
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = DefaultBinary
	}
	if strings.ContainsAny(bin, "\x00\r\n") {
		return nil, fmt.Errorf("codex binary path contains invalid control characters")
	}
	for _, arg := range cfg.ExtraArgs {
		if strings.ContainsRune(arg, '\x00') {
			return nil, fmt.Errorf("codex extra argument contains NUL byte")
		}
	}
	model := strings.TrimSpace(cfg.Model)
	if err := procutil.ValidateFlagValue("codex model", model); err != nil {
		return nil, err
	}
	var codexHome string
	if rawHome := strings.TrimSpace(cfg.CodexHome); rawHome != "" {
		abs, err := filepath.Abs(filepath.Clean(rawHome))
		if err != nil {
			return nil, fmt.Errorf("resolve codex home directory: %w", err)
		}
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return nil, fmt.Errorf("create codex home directory: %w", err)
		}
		codexHome = abs
	}
	return &Driver{
		binary:         bin,
		codexHome:      codexHome,
		extraArgs:      append([]string(nil), cfg.ExtraArgs...),
		model:          model,
		gracePeriod:    cfg.GracePeriod,
		maxLineBytes:   cfg.MaxLineBytes,
		environ:        cfg.Environ,
		commandBuilder: cfg.CommandBuilder,
		tracker:        procutil.NewTracker(),
	}, nil
}

// Name reports "codex".
func (d *Driver) Name() string { return "codex" }

// Abort kills the child process group for sessionID cleanly.
func (d *Driver) Abort(ctx context.Context, sessionID string) error {
	return d.tracker.Abort(ctx, sessionID)
}

// RunTurn invokes Codex headlessly, parses its JSON-line event stream live,
// and returns the assembled response, thread/session ID, and tool summary.
func (d *Driver) RunTurn(ctx context.Context, req harness.TurnRequest, onEvent func(harness.TurnEvent)) (harness.TurnResult, error) {
	readOnly := req.IsReadOnly()
	var args []string
	var initialSession string
	resuming := !req.FreshSession && strings.TrimSpace(req.SessionID) != ""
	if resuming {
		sid := strings.TrimSpace(req.SessionID)
		if err := validateSessionID(sid); err != nil {
			return harness.TurnResult{}, err
		}
		args = []string{"exec", "resume", "--json"}
		initialSession = sid
	} else {
		args = []string{"exec", "--json"}
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = d.model
	}
	if err := procutil.ValidateFlagValue("codex model", model); err != nil {
		return harness.TurnResult{}, err
	}
	if model != "" {
		args = append(args, "-m", model)
	}

	workdir := strings.TrimSpace(req.Workdir)
	var roMCPToken string
	if readOnly {
		args = append(args, sanitizeReadOnlyExtraArgs(d.extraArgs)...)
		if workdir == "" {
			emptyDir, err := os.MkdirTemp("", "kodema-codex-ro-*")
			if err != nil {
				return harness.TurnResult{}, fmt.Errorf("create ephemeral codex read-only dir: %w", err)
			}
			if err := os.Chmod(emptyDir, 0o700); err != nil {
				_ = os.RemoveAll(emptyDir)
				return harness.TurnResult{}, fmt.Errorf("chmod ephemeral codex read-only dir: %w", err)
			}
			defer func() { _ = os.RemoveAll(emptyDir) }()
			workdir = emptyDir
		}

		args = append(args,
			"--sandbox", "read-only",
			"-c", `approval_policy="never"`,
			"-c", `web_search="disabled"`,
			"-c", `features.shell_tool=false`,
			"-c", `shell_environment_policy.inherit="none"`,
			"-c", `mcp_servers={}`,
		)
		if roCfg, ok := req.MCPServers[harness.ReadOnlyMCPServerName]; ok && roCfg.Enabled && strings.TrimSpace(roCfg.URL) != "" {
			quotedURL, err := json.Marshal(strings.TrimSpace(roCfg.URL))
			if err != nil {
				return harness.TurnResult{}, fmt.Errorf("encode codex read-only mcp url: %w", err)
			}
			args = append(args, "-c", fmt.Sprintf("mcp_servers.%s.url=%s", harness.ReadOnlyMCPServerName, string(quotedURL)))
			if tok := extractBearerToken(roCfg.Headers); tok != "" {
				roMCPToken = tok
				args = append(args, "-c", fmt.Sprintf(`mcp_servers.%s.bearer_token_env_var="KODEMA_RO_MCP_TOKEN"`, harness.ReadOnlyMCPServerName))
			}
		}
	} else {
		args = append(args, d.extraArgs...)
	}
	if resuming {
		args = append(args, initialSession)
	}
	args = append(args, "-")

	var baseEnv []string
	if d.environ != nil {
		baseEnv = d.environ()
	}
	var env []string
	if readOnly {
		env = procutil.BuildReadOnlyCLIEnv(baseEnv, d.Name(), req.Proxy)
	} else {
		env = procutil.BuildCLIEnv(baseEnv, d.Name(), req.Proxy)
	}
	if d.codexHome != "" {
		env = append(env, "CODEX_HOME="+d.codexHome)
	}
	if roMCPToken != "" {
		env = append(env, "KODEMA_RO_MCP_TOKEN="+roMCPToken)
	}

	state := &streamState{
		sessionID:   initialSession,
		seenToolIDs: make(map[string]bool),
		onEvent:     onEvent,
	}

	outcome, runErr := d.tracker.Run(ctx, procutil.RunSpec{
		Binary:         d.binary,
		Args:           args,
		Workdir:        workdir,
		Env:            env,
		Stdin:          strings.NewReader(req.Prompt),
		InitialSession: initialSession,
		GracePeriod:    d.gracePeriod,
		MaxLineBytes:   d.maxLineBytes,
		CommandBuilder: d.commandBuilder,
	}, func(runID uint64, line []byte) {
		state.handleLine(line, func(sid string) {
			d.tracker.BindSession(runID, sid)
		})
	})

	result := harness.TurnResult{
		SessionID:   state.sessionID,
		Text:        strings.Join(state.texts, "\n\n"),
		ToolSummary: state.toolSummary,
	}

	if runErr != nil {
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(outcome.Stderr) || procutil.HasBudgetExceededMarker(runErr.Error()) {
			return result, fmt.Errorf("%w: %v", harness.ErrBudgetExceeded, runErr)
		}
		if ctx.Err() == nil && !outcome.Aborted {
			if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
				return result, fmt.Errorf("%w: %v (%s)", harness.ErrNonTransientTurn, runErr, proxyDetail)
			}
			if harness.IsNonTransientProviderErrorText(outcome.Stderr) || harness.IsNonTransientProviderErrorText(runErr.Error()) {
				return result, fmt.Errorf("%w: %v", harness.ErrNonTransientTurn, runErr)
			}
		}
		return result, runErr
	}

	if state.turnErr != "" {
		detail := harness.RedactSecrets(state.turnErr)
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(state.turnErr) || procutil.HasBudgetExceededMarker(outcome.Stderr) {
			return result, fmt.Errorf("%w: codex turn failed: %s", harness.ErrBudgetExceeded, detail)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			return result, fmt.Errorf("%w: codex turn failed: %s (%s)", harness.ErrNonTransientTurn, detail, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(state.turnErr) || harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: codex turn failed: %s", harness.ErrNonTransientTurn, detail)
		}
		return result, fmt.Errorf("codex turn failed: %s", detail)
	}

	if outcome.ExitCode != 0 {
		stderrDiag := harness.RedactSecrets(outcome.Stderr)
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(outcome.Stderr) {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: codex exited with code %d: %s", harness.ErrBudgetExceeded, outcome.ExitCode, stderrDiag)
			}
			return result, fmt.Errorf("%w: codex exited with code %d", harness.ErrBudgetExceeded, outcome.ExitCode)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: codex exited with code %d: %s (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag, proxyDetail)
			}
			return result, fmt.Errorf("%w: codex exited with code %d (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: codex exited with code %d: %s", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag)
		}
		if stderrDiag != "" {
			return result, fmt.Errorf("codex exited with code %d: %s", outcome.ExitCode, stderrDiag)
		}
		return result, fmt.Errorf("codex exited with code %d", outcome.ExitCode)
	}

	return result, nil
}

type streamState struct {
	sessionID      string
	emittedSession string
	texts          []string
	toolSummary    []string
	seenToolIDs    map[string]bool
	turnErr        string
	onEvent        func(harness.TurnEvent)
}

type codexEvent struct {
	Type      string          `json:"type"`
	ThreadID  string          `json:"thread_id,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	Message   string          `json:"message,omitempty"`
	Error     json.RawMessage `json:"error,omitempty"`
	Item      *codexItem      `json:"item,omitempty"`
}

type codexItem struct {
	ID       string             `json:"id,omitempty"`
	Type     string             `json:"type"`
	Text     string             `json:"text,omitempty"`
	Command  string             `json:"command,omitempty"`
	Tool     string             `json:"tool,omitempty"`
	Name     string             `json:"name,omitempty"`
	Server   string             `json:"server,omitempty"`
	Status   string             `json:"status,omitempty"`
	ExitCode *int               `json:"exit_code,omitempty"`
	Message  string             `json:"message,omitempty"`
	Content  []codexContentPart `json:"content,omitempty"`
}

type codexContentPart struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

func (s *streamState) emit(evt harness.TurnEvent) {
	if s.onEvent != nil {
		s.onEvent(evt)
	}
}

func (s *streamState) updateSession(sid string, bind func(string)) {
	sid = strings.TrimSpace(sid)
	if sid == "" {
		return
	}
	s.sessionID = sid
	if s.emittedSession != sid {
		s.emittedSession = sid
		if bind != nil {
			bind(sid)
		}
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventSession,
			SessionID: sid,
		})
	}
}

func (s *streamState) recordTool(id, toolName string) bool {
	toolName = strings.TrimSpace(toolName)
	if toolName == "" {
		return false
	}
	if id != "" {
		if s.seenToolIDs[id] {
			return false
		}
		s.seenToolIDs[id] = true
	}
	s.toolSummary = append(s.toolSummary, toolName)
	return true
}

func (s *streamState) handleLine(line []byte, bindSession func(string)) {
	var evt codexEvent
	if err := json.Unmarshal(line, &evt); err != nil {
		return
	}

	if evt.ThreadID != "" {
		s.updateSession(evt.ThreadID, bindSession)
	} else if evt.SessionID != "" {
		s.updateSession(evt.SessionID, bindSession)
	}

	switch evt.Type {
	case "thread.started":
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventProgress,
			SessionID: s.sessionID,
			Message:   "thread started",
		})
	case "turn.started":
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventProgress,
			SessionID: s.sessionID,
			Message:   "turn started",
		})
	case "item.started":
		if evt.Item == nil {
			return
		}
		toolName, detail := classifyToolItem(evt.Item)
		if toolName != "" {
			s.recordTool(evt.Item.ID, toolName)
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventToolUse,
				SessionID: s.sessionID,
				ToolName:  toolName,
				ToolID:    evt.Item.ID,
				Message:   detail,
			})
		}
	case "item.completed":
		if evt.Item == nil {
			return
		}
		switch evt.Item.Type {
		case "agent_message", "assistant_message", "message":
			text := extractItemText(evt.Item)
			if text != "" {
				s.texts = append(s.texts, text)
				s.emit(harness.TurnEvent{
					Type:      harness.TurnEventText,
					SessionID: s.sessionID,
					Text:      text,
				})
			}
		case "error":
			msg := strings.TrimSpace(evt.Item.Message)
			if msg == "" {
				msg = strings.TrimSpace(evt.Item.Text)
			}
			if msg != "" {
				s.turnErr = msg
				s.emit(harness.TurnEvent{
					Type:      harness.TurnEventError,
					SessionID: s.sessionID,
					Message:   msg,
					IsError:   true,
				})
			}
		default:
			toolName, _ := classifyToolItem(evt.Item)
			if toolName != "" {
				s.recordTool(evt.Item.ID, toolName)
				isErr := evt.Item.Status == "failed" || (evt.Item.ExitCode != nil && *evt.Item.ExitCode != 0)
				s.emit(harness.TurnEvent{
					Type:      harness.TurnEventToolResult,
					SessionID: s.sessionID,
					ToolName:  toolName,
					ToolID:    evt.Item.ID,
					IsError:   isErr,
				})
			}
		}
	case "turn.completed":
		s.turnErr = ""
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventProgress,
			SessionID: s.sessionID,
			Message:   "turn completed",
		})
	case "turn.failed", "error":
		msg := extractCodexError(evt.Error, evt.Message)
		if msg == "" {
			msg = "codex turn failed"
		}
		s.turnErr = msg
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventError,
			SessionID: s.sessionID,
			Message:   msg,
			IsError:   true,
		})
	}
}

func classifyToolItem(item *codexItem) (toolName, detail string) {
	switch item.Type {
	case "command_execution":
		return "command_execution", strings.TrimSpace(item.Command)
	case "mcp_tool_call", "tool_call", "function_call":
		name := strings.TrimSpace(item.Tool)
		if name == "" {
			name = strings.TrimSpace(item.Name)
		}
		if name == "" {
			name = item.Type
		}
		if item.Server != "" && !strings.Contains(name, ".") {
			name = item.Server + "." + name
		}
		return name, ""
	case "file_change":
		return "file_change", ""
	case "web_search":
		return "web_search", ""
	default:
		return "", ""
	}
}

func extractItemText(item *codexItem) string {
	if trimmed := strings.TrimSpace(item.Text); trimmed != "" {
		return trimmed
	}
	var parts []string
	for _, p := range item.Content {
		if t := strings.TrimSpace(p.Text); t != "" {
			parts = append(parts, t)
		}
	}
	return strings.Join(parts, "\n\n")
}

func extractCodexError(raw json.RawMessage, fallback string) string {
	if len(raw) > 0 {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
		var obj struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		}
		if err := json.Unmarshal(raw, &obj); err == nil && strings.TrimSpace(obj.Message) != "" {
			if obj.Code != "" {
				return obj.Code + ": " + obj.Message
			}
			return obj.Message
		}
	}
	return strings.TrimSpace(fallback)
}

func validateSessionID(sid string) error {
	if sid == "" || strings.HasPrefix(sid, "-") || strings.ContainsAny(sid, " \t\r\n\x00") {
		return fmt.Errorf("codex session id %q is invalid", sid)
	}
	return nil
}

func sanitizeReadOnlyExtraArgs(extra []string) []string {
	if len(extra) == 0 {
		return nil
	}
	out := make([]string, 0, len(extra))
	for i := 0; i < len(extra); i++ {
		arg := extra[i]
		name, hasEq := arg, false
		if idx := strings.IndexByte(arg, '='); idx >= 0 {
			name = arg[:idx]
			hasEq = true
		}
		switch name {
		case "--full-auto",
			"--dangerously-bypass-approvals-and-sandbox",
			"--yolo",
			"--search",
			"--oss":
			continue
		case "--sandbox", "-s",
			"--ask-for-approval", "-a",
			"--add-dir",
			"--cd", "-C",
			"--config", "-c",
			"--enable",
			"--profile", "-p":
			if !hasEq && i+1 < len(extra) {
				i++
			}
			continue
		}
		out = append(out, arg)
	}
	return out
}

func extractBearerToken(headers map[string]string) string {
	for k, v := range headers {
		if strings.EqualFold(strings.TrimSpace(k), "Authorization") {
			trimmed := strings.TrimSpace(v)
			if len(trimmed) >= len("Bearer ") && strings.EqualFold(trimmed[:len("Bearer ")], "Bearer ") {
				return strings.TrimSpace(trimmed[len("Bearer "):])
			}
		}
	}
	return ""
}
