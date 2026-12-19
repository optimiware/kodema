// Package opencode implements Kodema's OpenCode v2 HTTP/SSE harness driver.
package opencode

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/procutil"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

const (
	maxResponseBytes     int64 = 16 << 20
	maxControlBytes      int64 = 64 << 10
	maxPasswordFileBytes int64 = 64 << 10
	defaultAbortTimeout        = 10 * time.Second
	basicAuthUsername          = "opencode"
	messagePageLimit           = 50
	maxMessagePages            = 10
)

// Session represents one durable OpenCode server session.
type Session struct {
	ID string `json:"id"`
}

// MessageRequest is one prompt turn submitted to an OpenCode session.
type MessageRequest struct {
	PinnedSandbox        bool
	Directory            string
	Prompt               string
	Mode                 harness.Mode
	ReadOnly             bool
	AllowedReadOnlyTools []string
	Model                string
	Agent                string
	ExecutionID          string
	ActionID             string
	ThreadID             string
	DisabledTools        []string
	MCPServers           map[string]harness.MCPServerConfig
	ProxyPathPrefix      string
}

// MessageResponse is the assistant output returned by OpenCode for one turn.
type MessageResponse struct {
	Text        string
	MessageID   string
	ToolSummary []string
}

// Client is the consumer-owned HTTP boundary to `opencode serve`.
type Client interface {
	Health(ctx context.Context) error
	CreateSession(ctx context.Context, directory string, title string) (Session, error)
	SendMessage(ctx context.Context, sessionID string, req MessageRequest) (MessageResponse, error)
	AbortSession(ctx context.Context, sessionID string) error
}

// MCPClient is the optional sandbox-mode extension of Client for dynamically
// attaching and detaching remote sandbox MCP servers per session.
type MCPClient interface {
	AttachMCPServer(ctx context.Context, sessionID string, cfg harness.MCPServerConfig) error
	DetachMCPServer(ctx context.Context, sessionID string, serverName string) error
}

// EventStreamClient is the optional SSE extension of Client for streaming live
// OpenCode session events during SendMessage.
type EventStreamClient interface {
	StreamSessionEvents(ctx context.Context, sessionID string, onEvent func(harness.TurnEvent)) error
}

// HTTPClientConfig configures the concrete HTTP OpenCode v2 client.
type HTTPClientConfig struct {
	BaseURL      string
	Password     string
	PasswordFile string
	RoundTripper http.RoundTripper
	AbortTimeout time.Duration
}

type mcpAttachmentKey struct {
	dir  string
	name string
}

type mcpSessionServerKey struct {
	sessionID string
	name      string
}

// HTTPClient talks to an OpenCode v2 `opencode serve` instance over HTTP/SSE.
type HTTPClient struct {
	baseURL      *url.URL
	client       *http.Client
	abortTimeout time.Duration
	password     string
	passwordFile string

	mcpMu        sync.Mutex
	mcpOwners    map[mcpAttachmentKey]string
	mcpPending   map[mcpAttachmentKey]string
	mcpBySession map[mcpSessionServerKey]string
}

var (
	_ Client            = (*HTTPClient)(nil)
	_ MCPClient         = (*HTTPClient)(nil)
	_ EventStreamClient = (*HTTPClient)(nil)
)

var errRedirectRefused = errors.New("opencode client refuses HTTP redirects")

// ValidatePassword validates an OpenCode Basic Auth password.
func ValidatePassword(password string) error {
	if strings.ContainsAny(password, "\x00\r\n") {
		return fmt.Errorf("opencode password must not contain NUL or newline characters")
	}
	return nil
}

// ValidatePasswordFile verifies that path can be read, is bounded and non-empty.
func ValidatePasswordFile(path string) error {
	_, err := readPasswordFile(path)
	return err
}

func readPasswordFile(path string) (string, error) {
	cleaned := strings.TrimSpace(path)
	if cleaned == "" {
		return "", fmt.Errorf("opencode password file path is empty")
	}
	f, err := os.Open(cleaned)
	if err != nil {
		return "", fmt.Errorf("read opencode password file: %w", err)
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxPasswordFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("read opencode password file: %w", err)
	}
	if int64(len(data)) > maxPasswordFileBytes {
		return "", fmt.Errorf("opencode password file exceeds maximum size")
	}
	pw := strings.TrimRight(string(data), "\r\n")
	if strings.TrimSpace(pw) == "" {
		return "", fmt.Errorf("opencode password file is empty")
	}
	if err := ValidatePassword(pw); err != nil {
		return "", err
	}
	return pw, nil
}

func validatePathSegment(kind, value string) error {
	if value == "" || value == "." || value == ".." || strings.ContainsAny(value, "/\\ \r\n\x00") {
		return fmt.Errorf("opencode %s %q is invalid", kind, value)
	}
	return nil
}

func normalizeMCPDir(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return filepath.Clean(trimmed)
}

// NewHTTPClient validates config and returns an HTTP OpenCode v2 client.
func NewHTTPClient(config HTTPClientConfig) (*HTTPClient, error) {
	raw := strings.TrimSpace(config.BaseURL)
	if raw == "" {
		return nil, fmt.Errorf("opencode server URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse opencode server URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("opencode server URL must use http or https")
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("opencode server URL has no host")
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("opencode server URL must not embed credentials")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, fmt.Errorf("opencode server URL must not include a query or fragment")
	}

	password := config.Password
	passwordFile := strings.TrimSpace(config.PasswordFile)
	if password != "" && passwordFile != "" {
		return nil, fmt.Errorf("opencode client cannot configure both Password and PasswordFile")
	}
	if password != "" {
		if err := ValidatePassword(password); err != nil {
			return nil, err
		}
	}
	if passwordFile != "" {
		if err := ValidatePasswordFile(passwordFile); err != nil {
			return nil, err
		}
	}

	rt := config.RoundTripper
	if rt == nil {
		rt = harness.DefaultNoProxyTransport()
	}
	abortTimeout := config.AbortTimeout
	if abortTimeout <= 0 {
		abortTimeout = defaultAbortTimeout
	}
	return &HTTPClient{
		baseURL: parsed,
		client: &http.Client{
			Transport: rt,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errRedirectRefused
			},
		},
		abortTimeout: abortTimeout,
		password:     password,
		passwordFile: passwordFile,
		mcpOwners:    make(map[mcpAttachmentKey]string),
		mcpPending:   make(map[mcpAttachmentKey]string),
		mcpBySession: make(map[mcpSessionServerKey]string),
	}, nil
}

// Health verifies `opencode serve` v2 is reachable and serving JSON (`GET /api/info`).
func (c *HTTPClient) Health(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	status, body, err := c.doRequest(ctx, http.MethodGet, []string{"api", "info"}, nil, nil, nil, maxControlBytes, "health")
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return classifyHTTPError("health", status, body)
	}
	var info struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return fmt.Errorf("opencode health returned non-JSON response (status %d): %w", status, err)
	}
	if strings.TrimSpace(info.Version) == "" {
		return fmt.Errorf("opencode health response missing server version")
	}
	return nil
}

// CreateSession creates a new durable OpenCode v2 session bound to directory.
func (c *HTTPClient) CreateSession(ctx context.Context, directory string, title string) (Session, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	payload := map[string]any{}
	if t := strings.TrimSpace(title); t != "" {
		payload["title"] = t
	}
	if d := strings.TrimSpace(directory); d != "" {
		payload["location"] = map[string]string{"directory": d}
	}

	status, body, err := c.doRequest(ctx, http.MethodPost, []string{"api", "session"}, nil, payload, nil, maxResponseBytes, "create session")
	if err != nil {
		return Session{}, err
	}
	if status < 200 || status > 299 {
		return Session{}, classifyHTTPError("create session", status, body)
	}
	var envelope struct {
		Data Session `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Session{}, fmt.Errorf("decode opencode session: %w", err)
	}
	if strings.TrimSpace(envelope.Data.ID) == "" {
		return Session{}, fmt.Errorf("opencode create session returned an empty session id")
	}
	return envelope.Data, nil
}

type modelRef struct {
	ProviderID string `json:"providerID"`
	ID         string `json:"id"`
	Variant    string `json:"variant,omitempty"`
}

func parseModelRef(raw string) (modelRef, error) {
	trimmed := strings.TrimSpace(raw)
	providerID, rest, ok := strings.Cut(trimmed, "/")
	providerID = strings.TrimSpace(providerID)
	rest = strings.TrimSpace(rest)
	if !ok || providerID == "" || rest == "" {
		return modelRef{}, fmt.Errorf("%w: opencode model %q must be formatted as providerID/modelID[#variant]", harness.ErrNonTransientTurn, raw)
	}
	modelID, variant, hasVariant := strings.Cut(rest, "#")
	modelID = strings.TrimSpace(modelID)
	variant = strings.TrimSpace(variant)
	if modelID == "" {
		return modelRef{}, fmt.Errorf("%w: opencode model %q has an empty model ID", harness.ErrNonTransientTurn, raw)
	}
	if hasVariant && variant == "" {
		return modelRef{}, fmt.Errorf("%w: opencode model %q has an empty variant after '#'", harness.ErrNonTransientTurn, raw)
	}
	return modelRef{ProviderID: providerID, ID: modelID, Variant: variant}, nil
}

type permissionRule struct {
	Action   string `json:"action"`
	Resource string `json:"resource"`
	Effect   string `json:"effect"`
}

func mapDisabledToolsToPermissions(disabled []string) []permissionRule {
	if len(disabled) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(disabled))
	actions := make([]string, 0, len(disabled))
	for _, raw := range disabled {
		tool := strings.TrimSpace(raw)
		if tool == "" {
			continue
		}
		var mapped string
		switch tool {
		case "bash":
			mapped = "shell"
		case "write", "patch":
			mapped = "edit"
		default:
			mapped = tool
		}
		if _, exists := seen[mapped]; exists {
			continue
		}
		seen[mapped] = struct{}{}
		actions = append(actions, mapped)
	}
	if len(actions) == 0 {
		return nil
	}
	sort.Strings(actions)
	rules := make([]permissionRule, 0, len(actions))
	for _, action := range actions {
		rules = append(rules, permissionRule{Action: action, Resource: "*", Effect: "deny"})
	}
	return rules
}

func buildReadOnlyPermissions(allowedTools []string) []permissionRule {
	rules := []permissionRule{
		{Action: "*", Resource: "*", Effect: "deny"},
	}
	if len(allowedTools) == 0 {
		return rules
	}
	seen := make(map[string]struct{}, len(allowedTools))
	cleaned := make([]string, 0, len(allowedTools))
	for _, raw := range allowedTools {
		tool := strings.TrimSpace(raw)
		if tool == "" || tool == "*" {
			continue
		}
		if _, exists := seen[tool]; exists {
			continue
		}
		seen[tool] = struct{}{}
		cleaned = append(cleaned, tool)
	}
	sort.Strings(cleaned)
	for _, tool := range cleaned {
		rules = append(rules, permissionRule{Action: tool, Resource: "*", Effect: "allow"})
	}
	return rules
}

// SendMessage submits one prompt turn to an existing OpenCode v2 session,
// waits for the session to reach idle, and returns the assembled assistant response.
func (c *HTTPClient) SendMessage(ctx context.Context, sessionID string, msg MessageRequest) (MessageResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID = strings.TrimSpace(sessionID)
	if err := validatePathSegment("session id", sessionID); err != nil {
		return MessageResponse{}, err
	}

	var parsedModel modelRef
	var hasModel bool
	if strings.TrimSpace(msg.Model) != "" {
		parsed, err := parseModelRef(msg.Model)
		if err != nil {
			return MessageResponse{}, err
		}
		parsedModel = parsed
		hasModel = true
	}

	if dir := strings.TrimSpace(msg.Directory); dir != "" {
		status, body, err := c.doRequest(ctx, http.MethodPost, []string{"api", "session", sessionID, "move"}, nil, map[string]string{"directory": dir}, nil, maxControlBytes, "move session")
		if err != nil {
			return MessageResponse{}, err
		}
		if status < 200 || status > 299 {
			return MessageResponse{}, classifyHTTPError("move session", status, body)
		}
	}
	if agent := strings.TrimSpace(msg.Agent); agent != "" {
		status, body, err := c.doRequest(ctx, http.MethodPost, []string{"api", "session", sessionID, "agent"}, nil, map[string]string{"agent": agent}, nil, maxControlBytes, "switch agent")
		if err != nil {
			return MessageResponse{}, err
		}
		if status < 200 || status > 299 {
			return MessageResponse{}, classifyHTTPError("switch agent", status, body)
		}
	}
	if hasModel {
		status, body, err := c.doRequest(ctx, http.MethodPost, []string{"api", "session", sessionID, "model"}, nil, map[string]modelRef{"model": parsedModel}, nil, maxControlBytes, "switch model")
		if err != nil {
			return MessageResponse{}, err
		}
		if status < 200 || status > 299 {
			return MessageResponse{}, classifyHTTPError("switch model", status, body)
		}
	}
	var perms []permissionRule
	if msg.ReadOnly {
		perms = buildReadOnlyPermissions(msg.AllowedReadOnlyTools)
	} else if msg.PinnedSandbox {
		perms = buildReadOnlyPermissions([]string{"sandbox_read_file", "sandbox_write_file", "sandbox_edit_file", "sandbox_glob", "sandbox_grep", "sandbox_bash"})
	} else {
		perms = mapDisabledToolsToPermissions(msg.DisabledTools)
	}
	if len(perms) > 0 {
		status, body, err := c.doRequest(ctx, http.MethodPatch, []string{"api", "session", sessionID}, nil, map[string][]permissionRule{"permissions": perms}, nil, maxControlBytes, "update session permissions")
		if err != nil {
			return MessageResponse{}, err
		}
		if status < 200 || status > 299 {
			return MessageResponse{}, classifyHTTPError("update session permissions", status, body)
		}
	}

	extraHeaders := map[string]string{}
	if !msg.ReadOnly {
		if msg.ExecutionID != "" {
			extraHeaders["X-Kodema-Execution"] = msg.ExecutionID
		}
		if msg.ActionID != "" {
			extraHeaders["X-Kodema-Action"] = msg.ActionID
		}
	}
	if msg.ProxyPathPrefix != "" {
		extraHeaders["X-Kodema-Proxy-Turn-Path"] = msg.ProxyPathPrefix
	}

	status, body, err := c.doRequest(ctx, http.MethodPost, []string{"api", "session", sessionID, "prompt"}, nil, struct {
		Text string `json:"text"`
	}{Text: msg.Prompt}, extraHeaders, maxResponseBytes, "send prompt")
	if err != nil {
		return MessageResponse{}, err
	}
	if status < 200 || status > 299 {
		return MessageResponse{}, classifyHTTPError("send prompt", status, body)
	}
	var promptResp struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &promptResp); err != nil {
		return MessageResponse{}, fmt.Errorf("decode opencode prompt response: %w", err)
	}
	userMsgID := strings.TrimSpace(promptResp.Data.ID)
	if userMsgID == "" {
		return MessageResponse{}, fmt.Errorf("opencode send prompt returned an empty message id")
	}

	status, body, err = c.doRequest(ctx, http.MethodPost, []string{"api", "experimental", "session", sessionID, "wait"}, nil, nil, nil, maxControlBytes, "wait session")
	if err != nil {
		return MessageResponse{}, err
	}
	if status < 200 || status > 299 {
		return MessageResponse{}, classifyHTTPError("wait session", status, body)
	}

	var turnDesc []sessionMessage
	seenCursors := make(map[string]struct{})
	cursor := ""
	reachedUser := false
	dupCursor := false
	exhausted := false

	for page := 0; page < maxMessagePages && !reachedUser; page++ {
		query := url.Values{}
		query.Set("limit", strconv.Itoa(messagePageLimit))
		if cursor == "" {
			query.Set("order", "desc")
		} else {
			query.Set("cursor", cursor)
		}
		status, body, err = c.doRequest(ctx, http.MethodGet, []string{"api", "session", sessionID, "message"}, query, nil, nil, maxResponseBytes, "list messages")
		if err != nil {
			return MessageResponse{}, err
		}
		if status < 200 || status > 299 {
			return MessageResponse{}, classifyHTTPError("list messages", status, body)
		}
		var listResp messageListResponse
		if err := json.Unmarshal(body, &listResp); err != nil {
			return MessageResponse{}, fmt.Errorf("decode opencode message list: %w", err)
		}
		for _, m := range listResp.Data {
			if m.ID == userMsgID {
				reachedUser = true
				break
			}
			turnDesc = append(turnDesc, m)
		}
		if reachedUser {
			break
		}
		if listResp.Cursor.Next == nil {
			exhausted = true
			break
		}
		next := strings.TrimSpace(*listResp.Cursor.Next)
		if next == "" {
			exhausted = true
			break
		}
		if _, dup := seenCursors[next]; dup {
			dupCursor = true
			break
		}
		seenCursors[next] = struct{}{}
		cursor = next
	}

	if !reachedUser {
		switch {
		case dupCursor:
			return MessageResponse{}, fmt.Errorf("opencode message pagination returned duplicate cursor before reaching user message %q", userMsgID)
		case exhausted:
			return MessageResponse{}, fmt.Errorf("opencode message history exhausted without finding user message %q", userMsgID)
		default:
			return MessageResponse{}, fmt.Errorf("opencode message pagination exceeded %d pages without finding user message %q", maxMessagePages, userMsgID)
		}
	}

	slices.Reverse(turnDesc)
	return assembleTurnResponse(turnDesc)
}

// StreamSessionEvents subscribes to OpenCode's SSE event endpoint (`GET /api/event`)
// and emits tool/progress events matching sessionID until ctx is cancelled or
// the stream closes.
func (c *HTTPClient) StreamSessionEvents(ctx context.Context, sessionID string, onEvent func(harness.TurnEvent)) error {
	if ctx == nil || onEvent == nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpointSegments(nil, "api", "event"), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if err := c.applyAuth(req); err != nil {
		return err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("opencode SSE event stream status %d", resp.StatusCode)
	}

	br := bufio.NewReaderSize(resp.Body, 64*1024)
	maxSSEBytes := procutil.DefaultMaxLineBytes
	var dataBuf bytes.Buffer
	var lineBuf bytes.Buffer
	lineOversized := false
	eventOversized := false
	flush := func() {
		if eventOversized {
			eventOversized = false
			dataBuf.Reset()
			return
		}
		if dataBuf.Len() == 0 {
			return
		}
		raw := bytes.TrimSpace(dataBuf.Bytes())
		dataBuf.Reset()
		if len(raw) == 0 {
			return
		}
		var evt struct {
			Type       string `json:"type"`
			SessionID  string `json:"sessionID"`
			Properties struct {
				SessionID string `json:"sessionID"`
				Tool      string `json:"tool"`
				Part      struct {
					Type string `json:"type"`
					Tool string `json:"tool"`
					Name string `json:"name"`
					Text string `json:"text"`
				} `json:"part"`
			} `json:"properties"`
		}
		if json.Unmarshal(raw, &evt) != nil {
			return
		}
		sid := evt.SessionID
		if sid == "" {
			sid = evt.Properties.SessionID
		}
		if sid != "" && sid != sessionID {
			return
		}
		switch {
		case evt.Properties.Part.Type == "tool_use" || evt.Properties.Part.Type == "tool" || evt.Properties.Tool != "":
			toolName := evt.Properties.Part.Name
			if toolName == "" {
				toolName = evt.Properties.Part.Tool
			}
			if toolName == "" {
				toolName = evt.Properties.Tool
			}
			if toolName != "" {
				onEvent(harness.TurnEvent{
					Type:      harness.TurnEventToolUse,
					SessionID: sessionID,
					ToolName:  toolName,
				})
			}
		case evt.Properties.Part.Type == "text" && strings.TrimSpace(evt.Properties.Part.Text) != "":
			onEvent(harness.TurnEvent{
				Type:      harness.TurnEventText,
				SessionID: sessionID,
				Text:      evt.Properties.Part.Text,
			})
		}
	}

	processLine := func(line []byte) {
		trimmed := bytes.TrimRight(line, "\r\n")
		if len(trimmed) == 0 {
			flush()
			return
		}
		if eventOversized {
			return
		}
		if after, ok := bytes.CutPrefix(trimmed, []byte("data:")); ok {
			payload := bytes.TrimSpace(after)
			extra := len(payload)
			if dataBuf.Len() > 0 {
				extra++
			}
			if dataBuf.Len()+extra > maxSSEBytes {
				eventOversized = true
				dataBuf.Reset()
				return
			}
			if dataBuf.Len() > 0 {
				dataBuf.WriteByte('\n')
			}
			dataBuf.Write(payload)
		}
	}

	for {
		chunk, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !lineOversized {
				if lineBuf.Len()+len(chunk) > maxSSEBytes {
					lineOversized = true
					eventOversized = true
					lineBuf.Reset()
					dataBuf.Reset()
				} else {
					lineBuf.Write(chunk)
				}
			}
			continue
		}

		if !lineOversized {
			if lineBuf.Len() > 0 {
				if lineBuf.Len()+len(chunk) > maxSSEBytes {
					eventOversized = true
					dataBuf.Reset()
				} else {
					lineBuf.Write(chunk)
					processLine(lineBuf.Bytes())
				}
			} else if len(chunk) > 0 {
				if len(chunk) > maxSSEBytes {
					eventOversized = true
					dataBuf.Reset()
				} else {
					processLine(chunk)
				}
			}
		}
		lineBuf.Reset()
		lineOversized = false

		if err != nil {
			flush()
			if errors.Is(err, io.EOF) || ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

type messageListResponse struct {
	Data   []sessionMessage `json:"data"`
	Cursor struct {
		Previous *string `json:"previous"`
		Next     *string `json:"next"`
	} `json:"cursor"`
}

type sessionMessage struct {
	ID      string             `json:"id"`
	Type    string             `json:"type"`
	Outcome string             `json:"outcome,omitempty"`
	Content []assistantContent `json:"content,omitempty"`
	Error   *structuredError   `json:"error,omitempty"`
}

type assistantContent struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
	Name string `json:"name,omitempty"`
	Tool string `json:"tool,omitempty"`
}

type structuredError struct {
	Type     string `json:"type"`
	Message  string `json:"message"`
	Status   int    `json:"status,omitempty"`
	Response *struct {
		Body string `json:"body"`
	} `json:"response,omitempty"`
}

func assembleTurnResponse(messages []sessionMessage) (MessageResponse, error) {
	if len(messages) == 0 {
		return MessageResponse{}, fmt.Errorf("opencode turn completed without an assistant or idle message")
	}
	var (
		textParts       []string
		toolSummary     []string
		lastAssistantID string
		sawAssistant    bool
		sawIdle         bool
	)
	for _, m := range messages {
		switch m.Type {
		case "assistant":
			sawAssistant = true
			if strings.TrimSpace(m.ID) != "" {
				lastAssistantID = strings.TrimSpace(m.ID)
			}
			if m.Error != nil {
				return MessageResponse{}, classifyStructuredError(m.Error)
			}
			for _, part := range m.Content {
				switch part.Type {
				case "text":
					if trimmed := strings.TrimSpace(part.Text); trimmed != "" {
						textParts = append(textParts, trimmed)
					}
				case "tool_use", "tool", "tool-invocation":
					toolName := strings.TrimSpace(part.Name)
					if toolName == "" {
						toolName = strings.TrimSpace(part.Tool)
					}
					if toolName != "" {
						toolSummary = append(toolSummary, toolName)
					}
				}
			}
		case "idle":
			sawIdle = true
			switch m.Outcome {
			case "failed":
				if m.Error != nil {
					return MessageResponse{}, classifyStructuredError(m.Error)
				}
				return MessageResponse{}, fmt.Errorf("opencode session turn failed")
			case "interrupted":
				if m.Error != nil {
					return MessageResponse{}, fmt.Errorf("opencode session turn interrupted: %w", classifyStructuredError(m.Error))
				}
				return MessageResponse{}, fmt.Errorf("opencode session turn interrupted")
			}
		}
	}
	if !sawAssistant && !sawIdle {
		return MessageResponse{}, fmt.Errorf("opencode turn completed without an assistant or idle message")
	}
	return MessageResponse{
		Text:        strings.Join(textParts, "\n\n"),
		MessageID:   lastAssistantID,
		ToolSummary: toolSummary,
	}, nil
}

func classifyStructuredError(errObj *structuredError) error {
	if errObj == nil {
		return fmt.Errorf("opencode message error")
	}
	errType := strings.TrimSpace(errObj.Type)
	msg := strings.TrimSpace(errObj.Message)
	var respBody string
	if errObj.Response != nil {
		respBody = strings.TrimSpace(errObj.Response.Body)
	}
	detail := msg
	if errType != "" && detail != "" {
		detail = errType + ": " + detail
	} else if errType != "" {
		detail = errType
	} else if errObj.Status >= 400 {
		detail = fmt.Sprintf("status %d", errObj.Status)
	}
	if detail == "" {
		detail = "unknown error"
	}
	isBudgetExceeded := errObj.Status == http.StatusTooManyRequests ||
		procutil.HasBudgetExceededMarker(detail) ||
		procutil.HasBudgetExceededMarker(respBody)
	if isBudgetExceeded {
		return fmt.Errorf("%w: opencode message error: %s", harness.ErrBudgetExceeded, detail)
	}
	isNonTransient := errObj.Status == http.StatusUnauthorized ||
		errObj.Status == http.StatusForbidden ||
		errObj.Status == http.StatusNotFound ||
		harness.IsNonTransientProviderErrorText(detail) ||
		harness.IsNonTransientProviderErrorText(respBody)
	if isNonTransient {
		return fmt.Errorf("%w: opencode message error: %s", harness.ErrNonTransientTurn, detail)
	}
	return fmt.Errorf("opencode message error: %s", detail)
}

// AbortSession invokes POST /api/session/{id}/interrupt.
func (c *HTTPClient) AbortSession(ctx context.Context, sessionID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID = strings.TrimSpace(sessionID)
	if err := validatePathSegment("session id", sessionID); err != nil {
		return err
	}
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.abortTimeout)
	defer cancel()

	status, body, err := c.doRequest(abortCtx, http.MethodPost, []string{"api", "session", sessionID, "interrupt"}, nil, nil, nil, maxControlBytes, "abort session")
	if err != nil {
		return err
	}
	if status >= 200 && status <= 299 {
		return nil
	}
	return classifyHTTPError("abort session", status, body)
}

// AttachMCPServer attaches a remote MCP server via PUT /api/experimental/mcp/{server}.
func (c *HTTPClient) AttachMCPServer(ctx context.Context, sessionID string, cfg harness.MCPServerConfig) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID = strings.TrimSpace(sessionID)
	if err := validatePathSegment("session id", sessionID); err != nil {
		return err
	}
	name := strings.TrimSpace(cfg.Name)
	if err := validatePathSegment("MCP server name", name); err != nil {
		return err
	}
	serverURL := strings.TrimSpace(cfg.URL)
	if serverURL == "" {
		return fmt.Errorf("opencode MCP server URL is required")
	}
	serverType := strings.TrimSpace(cfg.Type)
	if serverType == "" {
		serverType = "remote"
	}

	mcpConfig := map[string]any{
		"type":     serverType,
		"url":      serverURL,
		"disabled": !cfg.Enabled,
		"oauth":    false,
	}
	if len(cfg.Headers) > 0 {
		mcpConfig["headers"] = cfg.Headers
	}
	payload := map[string]any{"config": mcpConfig}

	var query url.Values
	dir := normalizeMCPDir(cfg.Directory)
	if dir != "" {
		query = url.Values{}
		query.Set("location[directory]", dir)
	}

	attKey := mcpAttachmentKey{dir: dir, name: name}
	c.mcpMu.Lock()
	if owner, exists := c.mcpOwners[attKey]; exists && owner != sessionID {
		c.mcpMu.Unlock()
		return fmt.Errorf("opencode v2 MCP server %q is already attached to session %q in location %q", name, owner, dir)
	}
	if owner, exists := c.mcpPending[attKey]; exists && owner != sessionID {
		c.mcpMu.Unlock()
		return fmt.Errorf("opencode v2 MCP server %q is already attached to session %q in location %q", name, owner, dir)
	}
	c.mcpPending[attKey] = sessionID
	c.mcpMu.Unlock()

	defer func() {
		c.mcpMu.Lock()
		if c.mcpPending[attKey] == sessionID {
			delete(c.mcpPending, attKey)
		}
		c.mcpMu.Unlock()
	}()

	status, body, err := c.doRequest(ctx, http.MethodPut, []string{"api", "experimental", "mcp", name}, query, payload, nil, maxControlBytes, "attach MCP server")
	if err != nil {
		return err
	}
	if status >= 200 && status <= 299 {
		sessKey := mcpSessionServerKey{sessionID: sessionID, name: name}
		c.mcpMu.Lock()
		if prevDir, hadPrev := c.mcpBySession[sessKey]; hadPrev && prevDir != dir {
			prevKey := mcpAttachmentKey{dir: prevDir, name: name}
			if c.mcpOwners[prevKey] == sessionID {
				delete(c.mcpOwners, prevKey)
			}
		}
		c.mcpOwners[attKey] = sessionID
		c.mcpBySession[sessKey] = dir
		c.mcpMu.Unlock()
		return nil
	}
	return classifyHTTPError("attach MCP server", status, body)
}

// DetachMCPServer removes a previously attached MCP server via DELETE /api/experimental/mcp/{server}.
func (c *HTTPClient) DetachMCPServer(ctx context.Context, sessionID string, serverName string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sessionID = strings.TrimSpace(sessionID)
	serverName = strings.TrimSpace(serverName)
	if err := validatePathSegment("session id", sessionID); err != nil {
		return err
	}
	if err := validatePathSegment("MCP server name", serverName); err != nil {
		return err
	}
	detachCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.abortTimeout)
	defer cancel()

	sessKey := mcpSessionServerKey{sessionID: sessionID, name: serverName}
	c.mcpMu.Lock()
	dir, ownedBySelf := c.mcpBySession[sessKey]
	if !ownedBySelf {
		for k, owner := range c.mcpOwners {
			if k.name == serverName && owner != sessionID {
				c.mcpMu.Unlock()
				return fmt.Errorf("opencode v2 MCP server %q is attached to session %q in location %q; refusing detach from session %q", serverName, owner, k.dir, sessionID)
			}
		}
		for k, owner := range c.mcpPending {
			if k.name == serverName && owner != sessionID {
				c.mcpMu.Unlock()
				return fmt.Errorf("opencode v2 MCP server %q is attached to session %q in location %q; refusing detach from session %q", serverName, owner, k.dir, sessionID)
			}
		}
	}
	c.mcpMu.Unlock()

	var query url.Values
	if dir != "" {
		query = url.Values{}
		query.Set("location[directory]", dir)
	}

	status, body, err := c.doRequest(detachCtx, http.MethodDelete, []string{"api", "experimental", "mcp", serverName}, query, nil, nil, maxControlBytes, "detach MCP server")
	if err != nil {
		return err
	}
	if (status >= 200 && status <= 299) || status == http.StatusNotFound {
		c.mcpMu.Lock()
		if ownedDir, ok := c.mcpBySession[sessKey]; ok && ownedDir == dir {
			delete(c.mcpBySession, sessKey)
			attKey := mcpAttachmentKey{dir: dir, name: serverName}
			if c.mcpOwners[attKey] == sessionID {
				delete(c.mcpOwners, attKey)
			}
		}
		c.mcpMu.Unlock()
		return nil
	}
	return classifyHTTPError("detach MCP server", status, body)
}

func (c *HTTPClient) doRequest(
	ctx context.Context,
	method string,
	segments []string,
	query url.Values,
	payload any,
	extraHeaders map[string]string,
	maxBytes int64,
	op string,
) (int, []byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("encode opencode %s request: %w", op, err)
		}
		bodyReader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpointSegments(query, segments...), bodyReader)
	if err != nil {
		return 0, nil, fmt.Errorf("build opencode %s request: %w", op, err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	if err := c.applyAuth(req); err != nil {
		return 0, nil, err
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("opencode %s: %w", op, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return 0, nil, fmt.Errorf("read opencode %s response: %w", op, err)
	}
	if int64(len(body)) > maxBytes {
		return 0, nil, fmt.Errorf("opencode %s response exceeds bound", op)
	}
	return resp.StatusCode, body, nil
}

func (c *HTTPClient) applyAuth(req *http.Request) error {
	if c.passwordFile != "" {
		pw, err := readPasswordFile(c.passwordFile)
		if err != nil {
			return err
		}
		req.SetBasicAuth(basicAuthUsername, pw)
		return nil
	}
	if c.password != "" {
		req.SetBasicAuth(basicAuthUsername, c.password)
	}
	return nil
}

func (c *HTTPClient) endpointSegments(query url.Values, segments ...string) string {
	basePath := strings.TrimRight(c.baseURL.Path, "/")
	baseRawPath := strings.TrimRight(c.baseURL.EscapedPath(), "/")
	decodedParts := make([]string, len(segments))
	escapedParts := make([]string, len(segments))
	for i, seg := range segments {
		decodedParts[i] = seg
		escapedParts[i] = url.PathEscape(seg)
	}
	decodedPath := basePath
	rawPath := baseRawPath
	if len(segments) > 0 {
		decodedPath += "/" + strings.Join(decodedParts, "/")
		rawPath += "/" + strings.Join(escapedParts, "/")
	}
	target := *c.baseURL
	target.Path = decodedPath
	if rawPath != decodedPath {
		target.RawPath = rawPath
	} else {
		target.RawPath = ""
	}
	if len(query) > 0 {
		target.RawQuery = query.Encode()
	} else {
		target.RawQuery = ""
	}
	return target.String()
}

func classifyHTTPError(op string, status int, body []byte) error {
	snippet := servicekit.TruncateString(strings.TrimSpace(string(body)), 512)
	if status == http.StatusTooManyRequests || procutil.HasBudgetExceededMarker(snippet) {
		return fmt.Errorf("%w: opencode %s returned %d: %s", harness.ErrBudgetExceeded, op, status, snippet)
	}
	if status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound || harness.IsNonTransientProviderErrorText(snippet) {
		return fmt.Errorf("%w: opencode %s returned status %d: %s", harness.ErrNonTransientTurn, op, status, snippet)
	}
	return fmt.Errorf("opencode %s returned status %d: %s", op, status, snippet)
}
