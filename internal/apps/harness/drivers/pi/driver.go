// Package pi implements Kodema's headless Pi coding agent CLI harness driver.
package pi

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/procutil"
)

// DefaultBinary is the default Pi CLI executable name.
const DefaultBinary = "pi"

// Config configures the Pi CLI harness driver.
type Config struct {
	Binary         string
	SessionDir     string
	ExtraArgs      []string
	Model          string
	Provider       string
	GracePeriod    time.Duration
	MaxLineBytes   int
	Environ        func() []string
	CommandBuilder procutil.CommandBuilder
}

// Driver runs Pi headlessly (`pi -p --mode json --session <file>`), persisting
// per-task session files under SessionDir for deterministic reuse/fresh
// behavior, routing LLM traffic through Kodema's loopback proxy with per-turn
// ephemeral credentials, and killing child process groups cleanly on
// cancellation/Abort.
type Driver struct {
	binary         string
	sessionDir     string
	extraArgs      []string
	model          string
	provider       string
	gracePeriod    time.Duration
	maxLineBytes   int
	environ        func() []string
	commandBuilder procutil.CommandBuilder
	tracker        *procutil.Tracker
}

var _ harness.Driver = (*Driver)(nil)

// New constructs a Pi CLI Driver.
func New(cfg Config) (*Driver, error) {
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = DefaultBinary
	}
	if strings.ContainsAny(bin, "\x00\r\n") {
		return nil, fmt.Errorf("pi binary path contains invalid control characters")
	}
	for _, arg := range cfg.ExtraArgs {
		if strings.ContainsRune(arg, '\x00') {
			return nil, fmt.Errorf("pi extra argument contains NUL byte")
		}
	}
	model := strings.TrimSpace(cfg.Model)
	provider := strings.TrimSpace(cfg.Provider)
	if err := procutil.ValidateFlagValue("pi model", model); err != nil {
		return nil, err
	}
	if err := procutil.ValidateFlagValue("pi provider", provider); err != nil {
		return nil, err
	}
	if provider != "" && model == "" {
		return nil, fmt.Errorf("pi --provider requires --model")
	}
	var sessionDir string
	if rawDir := strings.TrimSpace(cfg.SessionDir); rawDir != "" {
		abs, err := filepath.Abs(filepath.Clean(rawDir))
		if err != nil {
			return nil, fmt.Errorf("resolve pi session directory: %w", err)
		}
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return nil, fmt.Errorf("create pi session directory: %w", err)
		}
		sessionDir = abs
	}
	return &Driver{
		binary:         bin,
		sessionDir:     sessionDir,
		extraArgs:      append([]string(nil), cfg.ExtraArgs...),
		model:          model,
		provider:       provider,
		gracePeriod:    cfg.GracePeriod,
		maxLineBytes:   cfg.MaxLineBytes,
		environ:        cfg.Environ,
		commandBuilder: cfg.CommandBuilder,
		tracker:        procutil.NewTracker(),
	}, nil
}

// Name reports "pi".
func (d *Driver) Name() string { return "pi" }

// Abort kills the child process group for sessionID cleanly.
func (d *Driver) Abort(ctx context.Context, sessionID string) error {
	return d.tracker.Abort(ctx, sessionID)
}

// RunTurn invokes Pi headlessly, parses its JSON-line event stream live, and
// returns the assembled response, session ID, and tool summary.
func (d *Driver) RunTurn(ctx context.Context, req harness.TurnRequest, onEvent func(harness.TurnEvent)) (harness.TurnResult, error) {
	readOnly := req.IsReadOnly()
	var sessionID string
	if !req.FreshSession && strings.TrimSpace(req.SessionID) != "" {
		sid := strings.TrimSpace(req.SessionID)
		if !harness.ValidSafePathSlug(sid) {
			return harness.TurnResult{}, fmt.Errorf("pi session id %q is invalid", sid)
		}
		sessionID = sid
	} else {
		generated, err := generateSessionID()
		if err != nil {
			return harness.TurnResult{}, err
		}
		sessionID = generated
	}

	args := []string{"-p", "--mode", "json"}
	if d.sessionDir != "" {
		sessionFile := filepath.Join(d.sessionDir, sessionID+".jsonl")
		if !isContainedPath(d.sessionDir, sessionFile) {
			return harness.TurnResult{}, fmt.Errorf("pi session file escapes session directory")
		}
		args = append(args, "--session", sessionFile)
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = d.model
	}
	if err := procutil.ValidateFlagValue("pi model", model); err != nil {
		return harness.TurnResult{}, err
	}
	if err := procutil.ValidateFlagValue("pi provider", d.provider); err != nil {
		return harness.TurnResult{}, err
	}
	if d.provider != "" && model == "" {
		return harness.TurnResult{}, fmt.Errorf("pi --provider requires --model")
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	if d.provider != "" {
		args = append(args, "--provider", d.provider)
	}
	if req.Proxy.BaseURL != "" && req.Proxy.Token != "" {
		agentDir, err := createEphemeralAgentDir(req.Proxy, d.provider)
		if err != nil {
			return harness.TurnResult{}, err
		}
		defer func() { _ = os.RemoveAll(agentDir) }()
		args = append(args, "--agent-dir", agentDir, "--offline")
	}

	workdir := strings.TrimSpace(req.Workdir)
	if readOnly {
		args = append(args, sanitizeReadOnlyExtraArgs(d.extraArgs)...)
		args = append(args, "--no-tools", "--no-extensions", "--no-skills")
		if workdir == "" {
			emptyDir, err := os.MkdirTemp("", "kodema-pi-ro-*")
			if err != nil {
				return harness.TurnResult{}, fmt.Errorf("create ephemeral pi read-only dir: %w", err)
			}
			if err := os.Chmod(emptyDir, 0o700); err != nil {
				_ = os.RemoveAll(emptyDir)
				return harness.TurnResult{}, fmt.Errorf("chmod ephemeral pi read-only dir: %w", err)
			}
			defer func() { _ = os.RemoveAll(emptyDir) }()
			workdir = emptyDir
		}
	} else {
		args = append(args, d.extraArgs...)
	}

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

	state := &streamState{
		sessionID:   sessionID,
		seenToolIDs: make(map[string]bool),
		onEvent:     onEvent,
	}
	// Emit deterministic session ID immediately so the runtime records it.
	if onEvent != nil {
		state.emittedSession = sessionID
		onEvent(harness.TurnEvent{
			Type:      harness.TurnEventSession,
			SessionID: sessionID,
		})
	}

	outcome, runErr := d.tracker.Run(ctx, procutil.RunSpec{
		Binary:         d.binary,
		Args:           args,
		Workdir:        workdir,
		Env:            env,
		Stdin:          strings.NewReader(req.Prompt),
		InitialSession: sessionID,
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
		Text:        state.finalText(),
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
			return result, fmt.Errorf("%w: pi turn failed: %s", harness.ErrBudgetExceeded, detail)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			return result, fmt.Errorf("%w: pi turn failed: %s (%s)", harness.ErrNonTransientTurn, detail, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(state.turnErr) || harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: pi turn failed: %s", harness.ErrNonTransientTurn, detail)
		}
		return result, fmt.Errorf("pi turn failed: %s", detail)
	}

	if outcome.ExitCode != 0 {
		stderrDiag := harness.RedactSecrets(outcome.Stderr)
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(outcome.Stderr) {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: pi exited with code %d: %s", harness.ErrBudgetExceeded, outcome.ExitCode, stderrDiag)
			}
			return result, fmt.Errorf("%w: pi exited with code %d", harness.ErrBudgetExceeded, outcome.ExitCode)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: pi exited with code %d: %s (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag, proxyDetail)
			}
			return result, fmt.Errorf("%w: pi exited with code %d (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: pi exited with code %d: %s", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag)
		}
		if stderrDiag != "" {
			return result, fmt.Errorf("pi exited with code %d: %s", outcome.ExitCode, stderrDiag)
		}
		return result, fmt.Errorf("pi exited with code %d", outcome.ExitCode)
	}

	return result, nil
}

type streamState struct {
	sessionID      string
	emittedSession string
	deltaText      strings.Builder
	messageTexts   []string
	agentEndText   string
	resultText     string
	toolSummary    []string
	seenToolIDs    map[string]bool
	turnErr        string
	onEvent        func(harness.TurnEvent)
}

type piEvent struct {
	Type                  string            `json:"type"`
	ID                    string            `json:"id,omitempty"`
	SessionID             string            `json:"session_id,omitempty"`
	SessionIDCamel        string            `json:"sessionId,omitempty"`
	ToolName              string            `json:"toolName,omitempty"`
	ToolCallID            string            `json:"toolCallId,omitempty"`
	Name                  string            `json:"name,omitempty"`
	Tool                  string            `json:"tool,omitempty"`
	IsError               bool              `json:"isError,omitempty"`
	IsErrorSnake          bool              `json:"is_error,omitempty"`
	Result                string            `json:"result,omitempty"`
	Text                  string            `json:"text,omitempty"`
	Error                 json.RawMessage   `json:"error,omitempty"`
	ErrorMessage          string            `json:"errorMessage,omitempty"`
	AssistantMessageEvent *piAssistantDelta `json:"assistantMessageEvent,omitempty"`
	Message               json.RawMessage   `json:"message,omitempty"`
	Messages              []piMessage       `json:"messages,omitempty"`
}

type piAssistantDelta struct {
	Type  string `json:"type"`
	Delta string `json:"delta,omitempty"`
}

type piMessage struct {
	Role         string           `json:"role"`
	StopReason   string           `json:"stopReason,omitempty"`
	ErrorMessage string           `json:"errorMessage,omitempty"`
	Content      []piContentBlock `json:"content,omitempty"`
}

type piContentBlock struct {
	Type string `json:"type"`
	ID   string `json:"id,omitempty"`
	Name string `json:"name,omitempty"`
	Text string `json:"text,omitempty"`
}

func (s *streamState) emit(evt harness.TurnEvent) {
	if s.onEvent != nil {
		s.onEvent(evt)
	}
}

func (s *streamState) updateSession(sid string, bind func(string)) {
	sid = strings.TrimSpace(sid)
	if sid == "" || !harness.ValidSafePathSlug(sid) {
		return
	}
	// Preserve file-backed session ID unless Pi explicitly emits a valid ID
	// when we had none, or bind the emitted ID alongside our tracker.
	if bind != nil {
		bind(sid)
	}
	if s.sessionID == "" {
		s.sessionID = sid
	}
	if s.emittedSession != s.sessionID {
		s.emittedSession = s.sessionID
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventSession,
			SessionID: s.sessionID,
		})
	}
}

func (s *streamState) recordTool(id, name string) {
	name = strings.TrimSpace(name)
	if name == "" {
		return
	}
	if id != "" {
		if s.seenToolIDs[id] {
			return
		}
		s.seenToolIDs[id] = true
	}
	s.toolSummary = append(s.toolSummary, name)
	s.emit(harness.TurnEvent{
		Type:      harness.TurnEventToolUse,
		SessionID: s.sessionID,
		ToolName:  name,
		ToolID:    id,
	})
}

func (s *streamState) handleLine(line []byte, bindSession func(string)) {
	var evt piEvent
	if err := json.Unmarshal(line, &evt); err != nil {
		return
	}

	if evt.SessionID != "" {
		s.updateSession(evt.SessionID, bindSession)
	} else if evt.SessionIDCamel != "" {
		s.updateSession(evt.SessionIDCamel, bindSession)
	}

	switch evt.Type {
	case "session", "session_start":
		if evt.ID != "" {
			s.updateSession(evt.ID, bindSession)
		}
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventProgress,
			SessionID: s.sessionID,
			Message:   "session started",
		})
	case "message_update":
		if evt.AssistantMessageEvent != nil && evt.AssistantMessageEvent.Type == "text_delta" && evt.AssistantMessageEvent.Delta != "" {
			s.deltaText.WriteString(evt.AssistantMessageEvent.Delta)
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: s.sessionID,
				Text:      evt.AssistantMessageEvent.Delta,
			})
		}
	case "message_end":
		var msg piMessage
		if len(evt.Message) > 0 && json.Unmarshal(evt.Message, &msg) == nil {
			if msg.Role == "assistant" {
				if msg.StopReason == "error" || msg.StopReason == "aborted" {
					errMsg := strings.TrimSpace(msg.ErrorMessage)
					if errMsg == "" {
						errMsg = "pi turn stopped with reason: " + msg.StopReason
					}
					s.turnErr = errMsg
					s.emit(harness.TurnEvent{
						Type:      harness.TurnEventError,
						SessionID: s.sessionID,
						Message:   s.turnErr,
						IsError:   true,
					})
				}
				var parts []string
				for _, blk := range msg.Content {
					switch blk.Type {
					case "text":
						if t := strings.TrimSpace(blk.Text); t != "" {
							parts = append(parts, t)
						}
					case "toolCall", "tool_call", "tool_use":
						s.recordTool(blk.ID, blk.Name)
					}
				}
				if len(parts) > 0 {
					s.messageTexts = append(s.messageTexts, strings.Join(parts, "\n\n"))
				}
			}
		}
	case "tool_execution_start", "tool_call", "tool_use":
		name := firstNonEmpty(evt.ToolName, evt.Name, evt.Tool)
		id := firstNonEmpty(evt.ToolCallID, evt.ID)
		s.recordTool(id, name)
	case "tool_execution_end", "tool_result":
		name := firstNonEmpty(evt.ToolName, evt.Name, evt.Tool)
		id := firstNonEmpty(evt.ToolCallID, evt.ID)
		s.emit(harness.TurnEvent{
			Type:      harness.TurnEventToolResult,
			SessionID: s.sessionID,
			ToolName:  name,
			ToolID:    id,
			IsError:   evt.IsError || evt.IsErrorSnake,
		})
	case "agent_end":
		for i := len(evt.Messages) - 1; i >= 0; i-- {
			m := evt.Messages[i]
			if m.Role != "assistant" {
				continue
			}
			if (m.StopReason == "error" || m.StopReason == "aborted") && s.turnErr == "" {
				errMsg := strings.TrimSpace(m.ErrorMessage)
				if errMsg == "" {
					errMsg = "pi turn stopped with reason: " + m.StopReason
				}
				s.turnErr = errMsg
			}
			var parts []string
			for _, blk := range m.Content {
				if blk.Type == "text" {
					if t := strings.TrimSpace(blk.Text); t != "" {
						parts = append(parts, t)
					}
				}
			}
			if len(parts) > 0 {
				s.agentEndText = strings.Join(parts, "\n\n")
				break
			}
		}
	case "result":
		if evt.IsError || evt.IsErrorSnake {
			msg := extractPiError(evt.Error, firstNonEmpty(evt.ErrorMessage, evt.Result, decodeJSONString(evt.Message)))
			if msg == "" {
				msg = "pi turn failed"
			}
			s.turnErr = msg
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventError,
				SessionID: s.sessionID,
				Message:   msg,
				IsError:   true,
			})
		} else if t := firstNonEmpty(evt.Result, evt.Text); t != "" {
			s.resultText = t
		}
	case "error", "turn_error":
		msg := extractPiError(evt.Error, firstNonEmpty(evt.ErrorMessage, decodeJSONString(evt.Message)))
		if msg == "" {
			msg = "pi turn error"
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

func (s *streamState) finalText() string {
	if strings.TrimSpace(s.resultText) != "" {
		return strings.TrimSpace(s.resultText)
	}
	if len(s.messageTexts) > 0 {
		return strings.Join(s.messageTexts, "\n\n")
	}
	if strings.TrimSpace(s.agentEndText) != "" {
		return strings.TrimSpace(s.agentEndText)
	}
	return strings.TrimSpace(s.deltaText.String())
}

func extractPiError(raw json.RawMessage, fallback string) string {
	if len(raw) > 0 {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil && strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
		var obj struct {
			Message string `json:"message"`
			Error   string `json:"error"`
		}
		if err := json.Unmarshal(raw, &obj); err == nil {
			if strings.TrimSpace(obj.Message) != "" {
				return strings.TrimSpace(obj.Message)
			}
			if strings.TrimSpace(obj.Error) != "" {
				return strings.TrimSpace(obj.Error)
			}
		}
	}
	return strings.TrimSpace(fallback)
}

func decodeJSONString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func generateSessionID() (string, error) {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate pi session id: %w", err)
	}
	return "pi-" + hex.EncodeToString(raw[:]), nil
}

func isContainedPath(baseDir, candidate string) bool {
	rel, err := filepath.Rel(baseDir, candidate)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

type piModelsConfig struct {
	Providers map[string]piProviderOverride `json:"providers"`
}

type piProviderOverride struct {
	BaseURL string `json:"baseUrl"`
}

// createEphemeralAgentDir creates an isolated 0o700 per-turn Pi agent config
// directory containing models.json pointing built-in providers (and any
// configured custom provider) to the turn-scoped loopback proxy URLs without
// embedding apiKey so Pi resolves per-turn hturn.* tokens from environment
// variables and never reads host ~/.pi/agent/auth.json or models.json.
func createEphemeralAgentDir(proxy harness.TurnProxyBinding, provider string) (string, error) {
	agentDir, err := os.MkdirTemp("", "kodema-pi-agent-*")
	if err != nil {
		return "", fmt.Errorf("create ephemeral pi agent dir: %w", err)
	}
	if err := os.Chmod(agentDir, 0o700); err != nil {
		_ = os.RemoveAll(agentDir)
		return "", fmt.Errorf("chmod ephemeral pi agent dir: %w", err)
	}

	baseOrigin := strings.TrimRight(proxy.BaseURL, "/")
	anthropicURL := proxy.AnthropicBaseURL
	if anthropicURL == "" {
		anthropicURL = baseOrigin + proxy.TurnPrefix + "/llm/anthropic"
	}
	openAIURL := proxy.OpenAIBaseURL
	if openAIURL == "" {
		openAIURL = baseOrigin + proxy.TurnPrefix + "/llm/openai/v1"
	}
	googleURL := baseOrigin + proxy.TurnPrefix + "/llm/google/v1beta"

	providers := map[string]piProviderOverride{
		"anthropic": {BaseURL: anthropicURL},
		"openai":    {BaseURL: openAIURL},
		"google":    {BaseURL: googleURL},
	}
	if provider != "" {
		if _, exists := providers[provider]; !exists {
			providers[provider] = piProviderOverride{
				BaseURL: baseOrigin + proxy.TurnPrefix + "/llm/" + provider,
			}
		}
	}

	raw, err := json.MarshalIndent(piModelsConfig{Providers: providers}, "", "  ")
	if err != nil {
		_ = os.RemoveAll(agentDir)
		return "", fmt.Errorf("marshal ephemeral pi models.json: %w", err)
	}
	modelsPath := filepath.Join(agentDir, "models.json")
	if err := os.WriteFile(modelsPath, raw, 0o600); err != nil {
		_ = os.RemoveAll(agentDir)
		return "", fmt.Errorf("write ephemeral pi models.json: %w", err)
	}
	return agentDir, nil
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
		case "--no-tools",
			"--no-extensions",
			"--no-skills":
			continue
		case "--tools",
			"--extension", "-e",
			"--skill",
			"--agent-dir",
			"--session",
			"--session-dir":
			if !hasEq && i+1 < len(extra) {
				i++
			}
			continue
		}
		out = append(out, arg)
	}
	return out
}
