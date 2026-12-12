package harness

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultWriteBackTimeout = 15 * time.Second
	maxCommentBodyBytes     = 4096

	// MaxTranscriptSteps caps the number of structured tool/progress steps
	// retained in a persisted TurnTranscript.
	MaxTranscriptSteps = 200

	// Turn status values recorded in TurnTranscript.
	TurnStatusCompleted      = "completed"
	TurnStatusFailed         = "failed"
	TurnStatusBudgetExceeded = "budget_exceeded"
)

// TranscriptStep records one secret-redacted tool or progress step observed
// during a harness turn.
type TranscriptStep struct {
	Seq    int    `json:"seq"`
	Phase  string `json:"phase"` // "tool_use" | "tool_result" | "progress" | "error"
	Tool   string `json:"tool,omitempty"`
	ToolID string `json:"tool_id,omitempty"`
	Detail string `json:"detail,omitempty"`
	Status string `json:"status,omitempty"` // "running" | "ok" | "error"
	TS     string `json:"ts,omitempty"`     // RFC3339 timestamp
}

// TurnTranscript is the structured, secret-redacted JSON transcript artifact
// persisted in project KV after every harness turn finishes.
type TurnTranscript struct {
	Driver       string           `json:"driver,omitempty"`
	Mode         string           `json:"mode"`
	SessionID    string           `json:"session_id,omitempty"`
	ExecutionID  string           `json:"execution_id,omitempty"`
	ActionID     string           `json:"action_id,omitempty"`
	ThreadID     string           `json:"thread_id,omitempty"`
	Prompt       string           `json:"prompt"`
	Response     string           `json:"response,omitempty"`
	ToolSummary  []string         `json:"tool_summary,omitempty"`
	Branch       string           `json:"branch,omitempty"`
	Candidate    string           `json:"candidate,omitempty"`
	Status       string           `json:"status"`
	Error        string           `json:"error,omitempty"`
	DurationMs   int64            `json:"duration_ms,omitempty"`
	ToolCount    int              `json:"tool_count,omitempty"`
	CommandCount int              `json:"command_count,omitempty"`
	Steps        []TranscriptStep `json:"steps,omitempty"`
	RecordedAt   string           `json:"recorded_at,omitempty"`
}

type transcriptInput struct {
	ExecutionID  string
	ActionID     string
	ThreadID     string
	Mode         Mode
	SessionID    string
	Prompt       string
	Response     string
	ToolSummary  []string
	Branch       string
	Candidate    string
	Status       string
	ErrorText    string
	DurationMs   int64
	ToolCount    int
	CommandCount int
	Steps        []TranscriptStep
}

const (
	redactEscapedDoubleQuoted = `\\"(?:[^"\\\r\n]|\\\\\\\\|\\\\\\"|\\\\[^"\\\r\n]|\\[^"\\\r\n])*\\"`
	redactDoubleQuoted        = `"(?:[^"\\\r\n]|\\.)*"`
	redactEscapedSingleQuoted = `\\'(?:[^'\\\r\n]|\\\\\\\\|\\\\\\'|\\\\[^'\\\r\n]|\\[^'\\\r\n])*\\'`
	redactSingleQuoted        = `'(?:[^'\\\r\n]|\\.|'')*'`
	redactAnyQuoted           = redactEscapedDoubleQuoted + `|` + redactDoubleQuoted + `|` + redactEscapedSingleQuoted + `|` + redactSingleQuoted
)

var secretRedactionPatterns = []struct {
	pattern     *regexp.Regexp
	replacement string
}{
	// PEM private key blocks.
	{regexp.MustCompile(`(?is)-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?(?:-----END [A-Z0-9 ]*PRIVATE KEY-----|$)`), `[REDACTED_PRIVATE_KEY]`},
	// Kodema derived execution, service, and per-turn proxy tokens.
	{regexp.MustCompile(`\b(?:kodex|kodsvc)\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`), `[REDACTED]`},
	{regexp.MustCompile(`\b(?:hturn|hproxy|ocproxy)\.[A-Za-z0-9_-]{16,}\b`), `[REDACTED]`},
	// URL userinfo credentials.
	{regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)[^\s:/@]+:@`), `${1}[REDACTED]@`},
	{regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://[^\s:/@]*:)[^\s/]*@`), `${1}[REDACTED]@`},
	{regexp.MustCompile(`(?i)\b([a-z][a-z0-9+.-]*://)[^\s:/@]+@`), `${1}[REDACTED]@`},
	// Authorization, Proxy-Authorization, X-Api-Key, and X-Goog-Api-Key headers (plain, JSON, and escaped JSON).
	{regexp.MustCompile(`(?i)\b((?:proxy-)?authorization|x-api-key|x-goog-api-key)(?:\\?["'])?[ \t]*[=:][ \t]*(?:(?:bearer|basic|token|apikey|api[-_]key|oauth|digest)[ \t]+)?(` + redactAnyQuoted + `|[^\s,;'"]+)`), `${1}: [REDACTED]`},
	// Cookie and Set-Cookie headers.
	{regexp.MustCompile(`(?i)\b((?:set-)?cookie)(?:\\?["'])?[ \t]*[=:][ \t]*(?:` + redactAnyQuoted + `|[^\r\n]+)`), `${1}: [REDACTED]`},
	// Unlabelled auth schemes ("Bearer <tok>", "ApiKey <tok>").
	{regexp.MustCompile(`(?i)\b(bearer|apikey|api[_-]key)[ \t]+[A-Za-z0-9._~+/=-]{8,}`), `${1} [REDACTED]`},
	// Common provider API key and PAT prefixes.
	{regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{16,}\b`), `[REDACTED]`},
	{regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{20,}\b`), `[REDACTED]`},
	{regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{20,}\b`), `[REDACTED]`},
	{regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`), `[REDACTED]`},
	{regexp.MustCompile(`\bxox[baprs]-[A-Za-z0-9-]{10,}\b`), `[REDACTED]`},
	{regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`), `[REDACTED]`},
	// Compact JWTs.
	{regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b`), `[REDACTED_JWT]`},
	// Labelled secret/token/password/api_key assignments.
	{regexp.MustCompile(`(?i)((?:^|[^A-Za-z0-9_])(?:[A-Za-z0-9_-]*(?:api[_-]?key|access[_-]?key|secret[_-]?key|private[_-]?key|signing[_-]?key|client[_-]?secret|secret|password|passwd|passphrase|credential)[A-Za-z0-9_-]*|[A-Za-z0-9_-]*token)(?:\\?["'])?[ \t]*[=:][ \t]*)(` + redactAnyQuoted + `|[^\s,;]+)`), `${1}[REDACTED]`},
}

var unlabelledBasicAuthPattern = regexp.MustCompile(`(?i)\b(basic)([ \t]+)([A-Za-z0-9+/=]{8,})`)

// RedactSecrets sanitizes secrets, bearer tokens, API keys, authorization
// headers, private keys, and URL credentials from text while preserving
// ordinary identifiers, KV keys, and Git commit SHAs.
func RedactSecrets(text string) string {
	if text == "" {
		return ""
	}
	for _, rule := range secretRedactionPatterns {
		text = rule.pattern.ReplaceAllString(text, rule.replacement)
	}
	text = redactUnlabelledBasicAuth(text)
	return text
}

func redactUnlabelledBasicAuth(text string) string {
	return unlabelledBasicAuthPattern.ReplaceAllStringFunc(text, func(match string) string {
		parts := unlabelledBasicAuthPattern.FindStringSubmatch(match)
		if len(parts) != 4 {
			return match
		}
		if looksLikeBase64BasicToken(parts[3]) {
			return parts[1] + parts[2] + "[REDACTED]"
		}
		return match
	})
}

func looksLikeBase64BasicToken(tok string) bool {
	if eq := strings.IndexByte(tok, '='); eq >= 0 {
		if eq < len(tok)-2 || strings.Trim(tok[eq:], "=") != "" {
			return false
		}
	}
	if decoded, err := base64.StdEncoding.DecodeString(tok); err == nil && isBasicCredentialPayload(decoded) {
		return true
	}
	if !strings.Contains(tok, "=") {
		if decoded, err := base64.RawStdEncoding.DecodeString(tok); err == nil && isBasicCredentialPayload(decoded) {
			return true
		}
	}
	return strings.ContainsAny(tok, "0123456789+/=")
}

func isBasicCredentialPayload(b []byte) bool {
	if !utf8.Valid(b) || !strings.ContainsRune(string(b), ':') {
		return false
	}
	for _, r := range string(b) {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

// RedactSlice redacts secrets from every element of items.
func RedactSlice(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = RedactSecrets(item)
	}
	return out
}

func redactTranscriptSteps(steps []TranscriptStep) []TranscriptStep {
	if len(steps) == 0 {
		return nil
	}
	n := min(len(steps), MaxTranscriptSteps)
	out := make([]TranscriptStep, n)
	for i := 0; i < n; i++ {
		s := steps[i]
		out[i] = TranscriptStep{
			Seq:    s.Seq,
			Phase:  strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.Phase))),
			Tool:   strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.Tool))),
			ToolID: strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.ToolID))),
			Detail: truncateUTF8WithEllipsis(
				strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.Detail))),
				MaxActivityBodyBytes,
				threadMemoryEllipsisSuffix,
			),
			Status: strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.Status))),
			TS:     strings.TrimSpace(RedactSecrets(sanitizeThreadText(s.TS))),
		}
	}
	return out
}

func buildTranscript(driver string, recordedAt time.Time, in transcriptInput) TurnTranscript {
	return TurnTranscript{
		Driver:       driver,
		Mode:         string(in.Mode),
		SessionID:    RedactSecrets(in.SessionID),
		ExecutionID:  RedactSecrets(in.ExecutionID),
		ActionID:     RedactSecrets(in.ActionID),
		ThreadID:     RedactSecrets(in.ThreadID),
		Prompt:       RedactSecrets(in.Prompt),
		Response:     RedactSecrets(in.Response),
		ToolSummary:  RedactSlice(in.ToolSummary),
		Branch:       RedactSecrets(in.Branch),
		Candidate:    RedactSecrets(in.Candidate),
		Status:       in.Status,
		Error:        RedactSecrets(in.ErrorText),
		DurationMs:   max(int64(0), in.DurationMs),
		ToolCount:    max(0, in.ToolCount),
		CommandCount: max(0, in.CommandCount),
		Steps:        redactTranscriptSteps(in.Steps),
		RecordedAt:   recordedAt.UTC().Format(time.RFC3339),
	}
}

// recordTurnTranscript stores the secret-redacted JSON transcript artifact in
// project KV and returns its canonical KV key. Conversation visibility is
// published exclusively through #140 live thread frames (no duplicate
// thread.comment dual-writing).
func (a *Adapter) recordTurnTranscript(ctx context.Context, in transcriptInput) string {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultWriteBackTimeout)
	defer cancel()

	transcript := buildTranscript(a.driver.Name(), a.clock.Now(), in)

	var transcriptKey string
	encoded, err := json.Marshal(transcript)
	if err != nil {
		a.logger.Warn("harness best-effort transcript marshal failed",
			"driver", a.driver.Name(),
			"execution_id", in.ExecutionID,
			"action_id", in.ActionID,
			"thread_id", in.ThreadID,
			"status", in.Status,
			"error", err,
		)
	} else {
		kvRes, kvErr := a.kvPut(writeCtx, encoded, "application/json")
		if kvErr != nil {
			a.logger.Warn("harness best-effort transcript kv.put failed",
				"driver", a.driver.Name(),
				"execution_id", in.ExecutionID,
				"action_id", in.ActionID,
				"thread_id", in.ThreadID,
				"status", in.Status,
				"error", kvErr,
			)
		} else {
			transcriptKey = kvRes.Key
		}
	}

	return transcriptKey
}

func formatTurnComment(mode Mode, status, redactedErr string) string {
	prefix := ""
	if strings.TrimSpace(string(mode)) != "" {
		prefix = fmt.Sprintf("[%s] ", mode)
	}
	var body string
	switch status {
	case TurnStatusBudgetExceeded:
		detail := strings.TrimSpace(redactedErr)
		if detail == "" {
			detail = "LLM budget exceeded"
		}
		body = fmt.Sprintf("%sTurn stopped (budget_exceeded): %s", prefix, detail)
	default:
		detail := strings.TrimSpace(redactedErr)
		if detail == "" {
			detail = "unknown error"
		}
		body = fmt.Sprintf("%sTurn failed: %s", prefix, detail)
	}
	return truncateString(body, maxCommentBodyBytes)
}
