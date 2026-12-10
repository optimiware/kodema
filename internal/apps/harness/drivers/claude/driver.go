// Package claude implements Kodema's headless Claude Code CLI harness driver.
package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/procutil"
)

// DefaultBinary is the default Claude Code CLI executable name.
const DefaultBinary = "claude"

// Config configures the Claude Code CLI harness driver.
type Config struct {
	Binary         string
	ExtraArgs      []string
	Model          string
	GracePeriod    time.Duration
	MaxLineBytes   int
	Environ        func() []string
	CommandBuilder procutil.CommandBuilder
}

// Driver runs Claude Code headlessly (`claude -p --output-format stream-json --verbose`),
// routing all LLM traffic through Kodema's loopback proxy with per-turn
// ephemeral credentials and clean process-group teardown on cancellation/Abort.
type Driver struct {
	binary         string
	extraArgs      []string
	model          string
	gracePeriod    time.Duration
	maxLineBytes   int
	environ        func() []string
	commandBuilder procutil.CommandBuilder
	tracker        *procutil.Tracker
}

var _ harness.Driver = (*Driver)(nil)

// New constructs a Claude Code CLI Driver.
func New(cfg Config) (*Driver, error) {
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = DefaultBinary
	}
	if strings.ContainsAny(bin, "\x00\r\n") {
		return nil, fmt.Errorf("claude binary path contains invalid control characters")
	}
	for _, arg := range cfg.ExtraArgs {
		if strings.ContainsRune(arg, '\x00') {
			return nil, fmt.Errorf("claude extra argument contains NUL byte")
		}
	}
	model := strings.TrimSpace(cfg.Model)
	if err := procutil.ValidateFlagValue("claude model", model); err != nil {
		return nil, err
	}
	return &Driver{
		binary:         bin,
		extraArgs:      append([]string(nil), cfg.ExtraArgs...),
		model:          model,
		gracePeriod:    cfg.GracePeriod,
		maxLineBytes:   cfg.MaxLineBytes,
		environ:        cfg.Environ,
		commandBuilder: cfg.CommandBuilder,
		tracker:        procutil.NewTracker(),
	}, nil
}

// Name reports "claude".
func (d *Driver) Name() string { return "claude" }

// Abort kills the child process group for sessionID cleanly.
func (d *Driver) Abort(ctx context.Context, sessionID string) error {
	return d.tracker.Abort(ctx, sessionID)
}

// RunTurn invokes Claude Code headlessly, parses stream-json events live, and
// returns the assembled response, session ID, and tool summary.
func (d *Driver) RunTurn(ctx context.Context, req harness.TurnRequest, onEvent func(harness.TurnEvent)) (harness.TurnResult, error) {
	args := []string{"-p", "--output-format", "stream-json", "--verbose"}
	var initialSession string
	if !req.FreshSession && strings.TrimSpace(req.SessionID) != "" {
		sid := strings.TrimSpace(req.SessionID)
		if err := validateCLISessionID(sid); err != nil {
			return harness.TurnResult{}, err
		}
		args = append(args, "--resume", sid)
		initialSession = sid
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		model = d.model
	}
	if err := procutil.ValidateFlagValue("claude model", model); err != nil {
		return harness.TurnResult{}, err
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	args = append(args, d.extraArgs...)

	var baseEnv []string
	if d.environ != nil {
		baseEnv = d.environ()
	}
	env := procutil.BuildCLIEnv(baseEnv, d.Name(), req.Proxy)

	state := &streamState{
		sessionID:   initialSession,
		seenToolIDs: make(map[string]bool),
		onEvent:     onEvent,
	}

	outcome, runErr := d.tracker.Run(ctx, procutil.RunSpec{
		Binary:         d.binary,
		Args:           args,
		Workdir:        req.Workdir,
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

	if state.resultErr != "" {
		detail := harness.RedactSecrets(state.resultErr)
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(state.resultErr) || procutil.HasBudgetExceededMarker(outcome.Stderr) {
			return result, fmt.Errorf("%w: claude turn error: %s", harness.ErrBudgetExceeded, detail)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			return result, fmt.Errorf("%w: claude turn error: %s (%s)", harness.ErrNonTransientTurn, detail, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(state.resultErr) || harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: claude turn error: %s", harness.ErrNonTransientTurn, detail)
		}
		return result, fmt.Errorf("claude turn error: %s", detail)
	}

	if outcome.ExitCode != 0 {
		stderrDiag := harness.RedactSecrets(outcome.Stderr)
		if req.Proxy.IsBudgetExceeded() || procutil.HasBudgetExceededMarker(outcome.Stderr) {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: claude exited with code %d: %s", harness.ErrBudgetExceeded, outcome.ExitCode, stderrDiag)
			}
			return result, fmt.Errorf("%w: claude exited with code %d", harness.ErrBudgetExceeded, outcome.ExitCode)
		}
		if proxyDetail, ok := req.Proxy.LastNonTransientError(); ok {
			if stderrDiag != "" {
				return result, fmt.Errorf("%w: claude exited with code %d: %s (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag, proxyDetail)
			}
			return result, fmt.Errorf("%w: claude exited with code %d (%s)", harness.ErrNonTransientTurn, outcome.ExitCode, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(outcome.Stderr) {
			return result, fmt.Errorf("%w: claude exited with code %d: %s", harness.ErrNonTransientTurn, outcome.ExitCode, stderrDiag)
		}
		if stderrDiag != "" {
			return result, fmt.Errorf("claude exited with code %d: %s", outcome.ExitCode, stderrDiag)
		}
		return result, fmt.Errorf("claude exited with code %d", outcome.ExitCode)
	}

	return result, nil
}

type streamState struct {
	sessionID       string
	emittedSession  string
	assistantTexts  []string
	deltaText       strings.Builder
	finalResultText string
	resultErr       string
	toolSummary     []string
	seenToolIDs     map[string]bool
	onEvent         func(harness.TurnEvent)
}

type claudeStreamEnvelope struct {
	Type      string               `json:"type"`
	Subtype   string               `json:"subtype,omitempty"`
	SessionID string               `json:"session_id,omitempty"`
	IsError   bool                 `json:"is_error,omitempty"`
	Result    json.RawMessage      `json:"result,omitempty"`
	Error     json.RawMessage      `json:"error,omitempty"`
	Errors    []string             `json:"errors,omitempty"`
	Text      string               `json:"text,omitempty"`
	Message   *claudeMessageBody   `json:"message,omitempty"`
	Content   []claudeContentBlock `json:"content,omitempty"`
	Delta     *claudeDelta         `json:"delta,omitempty"`
	Event     *claudeStreamEvent   `json:"event,omitempty"`
}

type claudeMessageBody struct {
	ID      string               `json:"id,omitempty"`
	Role    string               `json:"role,omitempty"`
	Content []claudeContentBlock `json:"content,omitempty"`
}

type claudeContentBlock struct {
	Type    string `json:"type"`
	ID      string `json:"id,omitempty"`
	Name    string `json:"name,omitempty"`
	Text    string `json:"text,omitempty"`
	ToolUse string `json:"tool_use_id,omitempty"`
	IsError bool   `json:"is_error,omitempty"`
}

type claudeDelta struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

type claudeStreamEvent struct {
	Type  string       `json:"type"`
	Delta *claudeDelta `json:"delta,omitempty"`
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
	var env claudeStreamEnvelope
	if err := json.Unmarshal(line, &env); err != nil {
		// Gracefully ignore non-JSON / partial diagnostic lines.
		return
	}

	if env.SessionID != "" {
		s.updateSession(env.SessionID, bindSession)
	}

	switch env.Type {
	case "system":
		if env.Subtype == "init" {
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventProgress,
				SessionID: s.sessionID,
				Message:   "session initialized",
			})
		}
	case "assistant":
		blocks := env.Content
		if env.Message != nil && len(env.Message.Content) > 0 {
			blocks = env.Message.Content
		}
		for _, block := range blocks {
			switch block.Type {
			case "text":
				if trimmed := strings.TrimSpace(block.Text); trimmed != "" {
					s.assistantTexts = append(s.assistantTexts, trimmed)
					s.emit(harness.TurnEvent{
						Type:      harness.TurnEventText,
						SessionID: s.sessionID,
						Text:      block.Text,
					})
				}
			case "tool_use":
				s.recordTool(block.ID, block.Name)
			}
		}
		if len(blocks) == 0 && strings.TrimSpace(env.Text) != "" {
			s.assistantTexts = append(s.assistantTexts, strings.TrimSpace(env.Text))
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: s.sessionID,
				Text:      env.Text,
			})
		}
	case "user":
		if env.Message != nil {
			for _, block := range env.Message.Content {
				if block.Type == "tool_result" {
					s.emit(harness.TurnEvent{
						Type:      harness.TurnEventToolResult,
						SessionID: s.sessionID,
						ToolID:    block.ToolUse,
						IsError:   block.IsError,
					})
				}
			}
		}
	case "content_block_delta":
		if env.Delta != nil && env.Delta.Type == "text_delta" && env.Delta.Text != "" {
			s.deltaText.WriteString(env.Delta.Text)
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: s.sessionID,
				Text:      env.Delta.Text,
			})
		}
	case "stream_event":
		if env.Event != nil && env.Event.Delta != nil && env.Event.Delta.Type == "text_delta" && env.Event.Delta.Text != "" {
			s.deltaText.WriteString(env.Event.Delta.Text)
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: s.sessionID,
				Text:      env.Event.Delta.Text,
			})
		}
	case "result":
		resultText := decodeStringOrMessage(env.Result)
		errText := decodeStringOrMessage(env.Error)
		if env.IsError || strings.HasPrefix(env.Subtype, "error") {
			msg := errText
			if msg == "" {
				msg = resultText
			}
			if msg == "" && len(env.Errors) > 0 {
				var nonEmpty []string
				for _, e := range env.Errors {
					if trimmed := strings.TrimSpace(e); trimmed != "" {
						nonEmpty = append(nonEmpty, trimmed)
					}
				}
				msg = strings.Join(nonEmpty, "; ")
			}
			if msg == "" {
				msg = env.Subtype
			}
			if msg == "" {
				msg = "unknown error"
			}
			s.resultErr = msg
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventError,
				SessionID: s.sessionID,
				Message:   msg,
				IsError:   true,
			})
		} else if resultText != "" {
			s.finalResultText = resultText
		}
	case "error":
		msg := decodeStringOrMessage(env.Error)
		if msg == "" {
			msg = strings.TrimSpace(env.Text)
		}
		if msg != "" {
			s.resultErr = msg
			s.emit(harness.TurnEvent{
				Type:      harness.TurnEventError,
				SessionID: s.sessionID,
				Message:   msg,
				IsError:   true,
			})
		}
	}
}

func (s *streamState) finalText() string {
	if strings.TrimSpace(s.finalResultText) != "" {
		return strings.TrimSpace(s.finalResultText)
	}
	if len(s.assistantTexts) > 0 {
		return strings.Join(s.assistantTexts, "\n\n")
	}
	return strings.TrimSpace(s.deltaText.String())
}

func decodeStringOrMessage(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return strings.TrimSpace(s)
	}
	var obj struct {
		Message string `json:"message"`
		Error   string `json:"error"`
		Type    string `json:"type"`
	}
	if err := json.Unmarshal(raw, &obj); err == nil {
		if obj.Message != "" {
			if obj.Type != "" {
				return obj.Type + ": " + obj.Message
			}
			return obj.Message
		}
		if obj.Error != "" {
			return obj.Error
		}
	}
	return ""
}

func validateCLISessionID(sid string) error {
	if sid == "" || strings.HasPrefix(sid, "-") || strings.ContainsAny(sid, " \t\r\n\x00") {
		return fmt.Errorf("claude session id %q is invalid", sid)
	}
	return nil
}
