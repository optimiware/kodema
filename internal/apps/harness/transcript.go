package harness

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	defaultWriteBackTimeout   = 15 * time.Second
	maxCommentBodyBytes       = 4096
	maxCommentConflictRetries = 3

	// Turn status values recorded in TurnTranscript.
	TurnStatusCompleted      = "completed"
	TurnStatusFailed         = "failed"
	TurnStatusBudgetExceeded = "budget_exceeded"
)

// TurnTranscript is the structured, secret-redacted JSON transcript artifact
// persisted in project KV after every harness turn finishes.
type TurnTranscript struct {
	Driver      string   `json:"driver,omitempty"`
	Mode        string   `json:"mode"`
	SessionID   string   `json:"session_id,omitempty"`
	ExecutionID string   `json:"execution_id,omitempty"`
	ActionID    string   `json:"action_id,omitempty"`
	TaskID      string   `json:"task_id,omitempty"`
	Prompt      string   `json:"prompt"`
	Response    string   `json:"response,omitempty"`
	ToolSummary []string `json:"tool_summary,omitempty"`
	Branch      string   `json:"branch,omitempty"`
	Candidate   string   `json:"candidate,omitempty"`
	Status      string   `json:"status"`
	Error       string   `json:"error,omitempty"`
	RecordedAt  string   `json:"recorded_at,omitempty"`
}

type transcriptInput struct {
	ExecutionID string
	ActionID    string
	TaskID      string
	Mode        Mode
	SessionID   string
	Prompt      string
	Response    string
	ToolSummary []string
	Branch      string
	Candidate   string
	Status      string
	ErrorText   string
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

func (a *Adapter) recordTurnTranscriptAndComment(ctx context.Context, in transcriptInput) string {
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultWriteBackTimeout)
	defer cancel()

	transcript := TurnTranscript{
		Driver:      a.driver.Name(),
		Mode:        string(in.Mode),
		SessionID:   RedactSecrets(in.SessionID),
		ExecutionID: in.ExecutionID,
		ActionID:    in.ActionID,
		TaskID:      in.TaskID,
		Prompt:      RedactSecrets(in.Prompt),
		Response:    RedactSecrets(in.Response),
		ToolSummary: RedactSlice(in.ToolSummary),
		Branch:      RedactSecrets(in.Branch),
		Candidate:   RedactSecrets(in.Candidate),
		Status:      in.Status,
		Error:       RedactSecrets(in.ErrorText),
		RecordedAt:  a.clock.Now().UTC().Format(time.RFC3339),
	}

	var transcriptKey string
	encoded, err := json.Marshal(transcript)
	if err != nil {
		a.logger.Warn("harness best-effort transcript marshal failed",
			"driver", a.driver.Name(),
			"execution_id", in.ExecutionID,
			"action_id", in.ActionID,
			"task_id", in.TaskID,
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
				"task_id", in.TaskID,
				"status", in.Status,
				"error", kvErr,
			)
		} else {
			transcriptKey = kvRes.Key
		}
	}

	if strings.TrimSpace(in.TaskID) == "" {
		return transcriptKey
	}

	commentBody := formatTurnComment(in.Mode, in.Status, transcript.Response, transcript.Error)
	var refs []string
	if transcriptKey != "" {
		refs = append(refs, api.NormalizeKVURI(transcriptKey))
	}
	if transcript.Branch != "" {
		refs = append(refs, "branch://"+transcript.Branch)
	}
	if transcript.Candidate != "" {
		refs = append(refs, "commit://"+transcript.Candidate)
	}

	a.postTaskCommentBestEffort(writeCtx, in.TaskID, in.ExecutionID, in.ActionID, in.Status, commentBody, refs)
	return transcriptKey
}

func formatTurnComment(mode Mode, status, redactedResponse, redactedErr string) string {
	var body string
	switch status {
	case TurnStatusBudgetExceeded:
		detail := strings.TrimSpace(redactedErr)
		if detail == "" {
			detail = "LLM budget exceeded"
		}
		body = fmt.Sprintf("[%s] Turn stopped (budget_exceeded): %s", mode, detail)
	case TurnStatusFailed:
		detail := strings.TrimSpace(redactedErr)
		if detail == "" {
			detail = "unknown error"
		}
		body = fmt.Sprintf("[%s] Turn failed: %s", mode, detail)
	default:
		resp := strings.TrimSpace(redactedResponse)
		if mode == ModeChat {
			if resp == "" {
				resp = "(no textual response returned)"
			}
			body = resp
		} else {
			if resp == "" {
				body = fmt.Sprintf("[%s] Turn completed.", mode)
			} else {
				body = fmt.Sprintf("[%s] %s", mode, resp)
			}
		}
	}
	return truncateString(body, maxCommentBodyBytes)
}

func (a *Adapter) postTaskCommentBestEffort(
	ctx context.Context,
	taskID, executionID, actionID, status, body string,
	references []string,
) {
	if strings.TrimSpace(taskID) == "" || strings.TrimSpace(body) == "" {
		return
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-comment:%s:%s:%s", a.driver.Name(), executionID, actionID, status)))
	idemKey := "harness-comment:" + hex.EncodeToString(sum[:])[:32]

	for attempt := 0; attempt <= maxCommentConflictRetries; attempt++ {
		taskView, readErr := a.readTask(ctx, taskID)
		if readErr != nil {
			a.logger.Warn("harness best-effort task.read for comment failed",
				"driver", a.driver.Name(),
				"execution_id", executionID,
				"action_id", actionID,
				"task_id", taskID,
				"attempt", attempt+1,
				"error", readErr,
			)
			return
		}
		var expected *uint64
		if taskView.ContentVersion > 0 {
			v := taskView.ContentVersion
			expected = &v
		}
		_, commentErr := servicekit.InvokePublicOperation(ctx, a.handler, OperationTaskComment, api.TaskCommentRequest{
			TaskID:     taskID,
			Body:       body,
			References: references,
		}, expected, idemKey)
		if commentErr == nil {
			return
		}
		if attempt < maxCommentConflictRetries && isVersionConflict(commentErr) {
			continue
		}
		a.logger.Warn("harness best-effort task.comment failed",
			"driver", a.driver.Name(),
			"execution_id", executionID,
			"action_id", actionID,
			"task_id", taskID,
			"attempt", attempt+1,
			"error", commentErr,
		)
		return
	}
}

func isVersionConflict(err error) bool {
	var publicErr *api.Error
	if errors.As(err, &publicErr) && publicErr.Code == api.CodeVersionConflict {
		return true
	}
	if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
		return true
	}
	return false
}
