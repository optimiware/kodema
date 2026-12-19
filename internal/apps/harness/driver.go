// Package harness implements Kodema's universal agentic harness runtime.
//
// It factors out all harness-agnostic service concerns—task inbox scanning,
// live SSE event cancellation, per-task worktree & ephemeral MCP sandbox
// lifecycles, per-task mutex serialization, session reuse/fresh policies,
// loopback LLM proxy with per-turn attribution and credential isolation,
// live progress event streaming, secret-redacted KV transcript persistence,
// and best-effort thread.comment write-back—behind the minimal Driver interface.
package harness

import (
	"context"
	"errors"
	"strings"
)

// Driver is the minimal boundary implemented by each coding-agent harness
// backend (OpenCode, Claude Code, Codex, Pi).
type Driver interface {
	Name() string
	RunTurn(ctx context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error)
	Abort(ctx context.Context, sessionID string) error
}

// Sentinel errors shared by all harness drivers and the universal runtime.
var (
	// ErrBudgetExceeded signals that the LLM proxy rejected a turn call with
	// HTTP 429 / budget_exceeded.
	ErrBudgetExceeded = errors.New("harness turn exceeded LLM budget")
	// ErrSandboxTerminated signals that an ephemeral task sandbox crashed,
	// was killed, or OOM-terminated mid-turn while the harness service stayed healthy.
	ErrSandboxTerminated = errors.New("harness ephemeral sandbox terminated")
	// ErrBaseRefUnborn signals that a repository's requested base_ref does not
	// resolve to any commit (for example an empty repository with an unborn
	// default branch or a nonexistent ref).
	ErrBaseRefUnborn = errors.New("harness base_ref is unborn or missing")
	// ErrNonTransientTurn signals a terminal configuration, credential,
	// authentication, authorization, or provider error (for example missing
	// model provider credentials or HTTP 401/403/404 from the LLM gateway or
	// provider) that will not succeed on retry.
	ErrNonTransientTurn = errors.New("harness turn failed with non-transient error")
)

// TurnEventType classifies one live event emitted by a Driver during RunTurn.
type TurnEventType string

const (
	// TurnEventSession reports the active driver session/thread ID as soon as
	// it is known so the runtime can bind proxy routing and abort handles.
	TurnEventSession TurnEventType = "session"
	// TurnEventProgress reports a human-readable phase or status update.
	TurnEventProgress TurnEventType = "progress"
	// TurnEventToolUse reports the start of a tool invocation.
	TurnEventToolUse TurnEventType = "tool_use"
	// TurnEventToolResult reports the completion of a tool invocation.
	TurnEventToolResult TurnEventType = "tool_result"
	// TurnEventText reports assistant text output or a text delta.
	TurnEventText TurnEventType = "text"
	// TurnEventError reports a non-fatal or terminal error observed in-stream.
	TurnEventError TurnEventType = "error"
)

// TurnEvent is one live observation emitted by a Driver via onEvent.
type TurnEvent struct {
	Type      TurnEventType
	SessionID string
	ToolName  string
	ToolID    string
	Text      string
	Message   string
	IsError   bool
}

// MCPServerConfig describes one remote MCP server attached dynamically during
// a sandbox-mode turn (such as an ephemeral `kodema sandbox serve` instance).
type MCPServerConfig struct {
	Name      string            `json:"name"`
	Type      string            `json:"type"`
	URL       string            `json:"url"`
	Headers   map[string]string `json:"headers,omitempty"`
	Enabled   bool              `json:"enabled"`
	Directory string            `json:"directory,omitempty"`
}

// TurnProxyBinding carries the per-turn loopback LLM proxy coordinates and
// ephemeral per-turn credential bound strictly to one active (execution, action)
// turn. CLI drivers inject these endpoints and the ephemeral Token into child
// process environments while stripping real upstream provider credentials.
type TurnProxyBinding struct {
	// BaseURL is the loopback proxy origin (e.g. http://127.0.0.1:43210).
	BaseURL string
	// TurnPrefix is the explicit turn path prefix (/turn/<exec>/<action>).
	TurnPrefix string
	// AnthropicBaseURL is the per-turn Anthropic proxy base URL
	// (<BaseURL>/turn/<exec>/<action>/llm/anthropic).
	AnthropicBaseURL string
	// OpenAIBaseURL is the per-turn OpenAI-compatible proxy base URL
	// (<BaseURL>/turn/<exec>/<action>/llm/openai/v1).
	OpenAIBaseURL string
	// OpenCodeBaseURL is the per-turn OpenCode proxy base URL
	// (<BaseURL>/turn/<exec>/<action>/llm/opencode/v1).
	OpenCodeBaseURL string
	// Token is the unique per-turn ephemeral secret accepted by the loopback
	// proxy and stripped before forwarding upstream with live kodsvc. auth.
	Token string
	// BudgetExceeded reports whether the loopback proxy observed an upstream
	// HTTP 429 / budget_exceeded response for this exact turn.
	BudgetExceeded func() bool
	// NonTransientError reports the last non-transient upstream LLM gateway or
	// provider error observed for this turn (for example missing provider
	// credential or HTTP 401/403/404), cleared if a subsequent upstream call
	// succeeds.
	NonTransientError func() string
}

// IsBudgetExceeded reports whether the proxy recorded a budget_exceeded
// rejection for this turn.
func (b TurnProxyBinding) IsBudgetExceeded() bool {
	return b.BudgetExceeded != nil && b.BudgetExceeded()
}

// LastNonTransientError returns the redacted diagnostic of a non-transient
// upstream LLM gateway/provider error recorded for this turn, if any.
func (b TurnProxyBinding) LastNonTransientError() (string, bool) {
	if b.NonTransientError == nil {
		return "", false
	}
	detail := strings.TrimSpace(b.NonTransientError())
	return detail, detail != ""
}

// TurnRequest is the complete input passed to Driver.RunTurn for one turn.
type TurnRequest struct {
	CheckoutCommit      string // effective coding pin; never a branch or a provider result
	ExecutionID         string
	ActionID            string
	ThreadID            string
	Mode                Mode
	ReadOnly            bool
	ReadOnlyWorkspace   *ReadOnlyWorkspace
	Prompt              string
	SessionID           string
	FreshSession        bool
	SessionTitle        string
	Workdir             string
	Model               string
	Agent               string
	DisabledTools       []string
	MCPServers          map[string]MCPServerConfig
	PerTurnProxyRouting bool
	Proxy               TurnProxyBinding
}

// IsReadOnly reports whether this turn must be strictly enforced as read-only
// at the driver boundary. Explicit ReadOnly always enforces the boundary; for
// disposable turns (ExecutionID == ""), chat and plan modes are also always
// read-only. Governed pipeline request actions (ExecutionID != "") in mode:
// plan/chat keep their governed worktree/sandbox inspection tools unless
// ReadOnly is explicitly requested.
func (req TurnRequest) IsReadOnly() bool {
	if req.ReadOnly {
		return true
	}
	return req.ExecutionID == "" && (req.Mode == ModeChat || req.Mode == ModePlan)
}

// TurnResult is the final output returned by Driver.RunTurn.
type TurnResult struct {
	SessionID   string
	Text        string
	MessageID   string
	ToolSummary []string
}
