package harness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

var nonTransientHTTPStatusPattern = regexp.MustCompile(
	`(?i)(?:\b(?:status(?:\s+code)?|status_code|http(?:\s+status)?|returned(?:\s+status)?|error(?:\s+code)?|code)\s*[:=]?\s*(?:401|403|404)\b|\b(?:401\s+unauthorized|403\s+forbidden|404\s+not\s+found)\b)`,
)

var nonTransientProviderMarkers = []string{
	// OpenCode v2 / Kodema LLM gateway provider configuration & credential errors.
	"provider.internal",
	"provider.auth",
	"configured model provider credential",
	"provider credential is unavailable",
	"provider credential is unusable",
	"provider credential was resolved outside its scope",
	"missing provider credential",
	"requested model provider is not configured",
	"optional llm proxy is not enabled",
	"does not hold the configured_models grant",
	"service account is disabled",
	"provider is not configured",
	"unknown provider",
	"unsupported provider",
	"must be formatted as providerid/modelid",
	// Upstream LLM provider authentication / authorization / model-not-found errors.
	"invalid_api_key",
	"invalid api key",
	"incorrect api key",
	"missing api key",
	"no api key",
	"api_key_invalid",
	"api key is invalid",
	"api key not valid",
	"authentication_error",
	"authentication failed",
	"invalid x-api-key",
	"permission_error",
	"permission_denied",
	"model_not_found",
	"model not found",
	"not_found_error",
}

// IsNonTransientTurnError reports whether err represents a terminal
// configuration, credential, authentication, authorization, or provider error
// that will not succeed if retried.
func IsNonTransientTurnError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, ErrNonTransientTurn) {
		return true
	}
	return IsNonTransientProviderErrorText(err.Error())
}

// IsNonTransientProviderErrorText reports whether an error message or upstream
// LLM gateway/provider response body indicates a non-transient configuration,
// credential, authentication, authorization, or missing-model error.
func IsNonTransientProviderErrorText(text string) bool {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range nonTransientProviderMarkers {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	if strings.Contains(lower, "provider credential") &&
		(strings.Contains(lower, "unavailable") ||
			strings.Contains(lower, "missing") ||
			strings.Contains(lower, "unusable") ||
			strings.Contains(lower, "invalid") ||
			strings.Contains(lower, "not found")) {
		return true
	}
	return nonTransientHTTPStatusPattern.MatchString(trimmed)
}

func shouldInspectUpstreamErrorStatus(status int) bool {
	return status == http.StatusUnauthorized ||
		status == http.StatusForbidden ||
		status == http.StatusNotFound ||
		status == http.StatusBadRequest ||
		status >= 500
}

// classifyUpstreamNonTransientError inspects an upstream HTTP error response
// observed by the local loopback LLMProxy and returns a concise, secret-redacted
// diagnostic string when the error is non-transient (e.g. HTTP 401/403/404 or
// Kodema's HTTP 503 missing provider credential error).
func classifyUpstreamNonTransientError(status int, bodyPrefix []byte) (string, bool) {
	detail := extractUpstreamErrorDetail(bodyPrefix)
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound:
		if detail != "" {
			return fmt.Sprintf("HTTP %d: %s", status, detail), true
		}
		return fmt.Sprintf("HTTP %d", status), true
	case status == http.StatusBadRequest || status >= 500:
		if IsNonTransientProviderErrorText(detail) || IsNonTransientProviderErrorText(string(bodyPrefix)) {
			if detail != "" {
				return fmt.Sprintf("HTTP %d: %s", status, detail), true
			}
			return fmt.Sprintf("HTTP %d", status), true
		}
		return "", false
	default:
		return "", false
	}
}

func extractUpstreamErrorDetail(bodyPrefix []byte) string {
	trimmed := strings.TrimSpace(string(bodyPrefix))
	if trimmed == "" {
		return ""
	}
	var env struct {
		Code    string          `json:"code"`
		Message string          `json:"message"`
		Error   json.RawMessage `json:"error"`
	}
	if json.Unmarshal(bodyPrefix, &env) == nil {
		var parts []string
		if code := strings.TrimSpace(env.Code); code != "" {
			parts = append(parts, code)
		}
		if msg := strings.TrimSpace(env.Message); msg != "" {
			parts = append(parts, msg)
		}
		if len(parts) == 0 && len(env.Error) > 0 {
			var errStr string
			if json.Unmarshal(env.Error, &errStr) == nil && strings.TrimSpace(errStr) != "" {
				parts = append(parts, strings.TrimSpace(errStr))
			} else {
				var errObj struct {
					Type    string `json:"type"`
					Code    string `json:"code"`
					Message string `json:"message"`
				}
				if json.Unmarshal(env.Error, &errObj) == nil {
					if c := strings.TrimSpace(errObj.Code); c != "" {
						parts = append(parts, c)
					} else if t := strings.TrimSpace(errObj.Type); t != "" {
						parts = append(parts, t)
					}
					if m := strings.TrimSpace(errObj.Message); m != "" {
						parts = append(parts, m)
					}
				}
			}
		}
		if len(parts) > 0 {
			return truncateString(RedactSecrets(strings.Join(parts, ": ")), 512)
		}
	}
	return truncateString(RedactSecrets(trimmed), 512)
}
