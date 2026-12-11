package thread

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// DefaultTurnMode is the default interactive harness turn mode.
	DefaultTurnMode = "chat"

	// DefaultTurnSession is the default interactive harness session policy.
	DefaultTurnSession = "reuse"

	// TurnPipelinePrefix namespaces deterministic single-turn harness pipelines.
	TurnPipelinePrefix = "_kodema-turn-"

	// WakeStatusStarted reports that mention-to-wake started (or replayed
	// idempotently) one turn execution.
	WakeStatusStarted = "started"
	// WakeStatusBusy reports that mention-to-wake skipped starting a turn
	// because the thread already has an active execution or hit a lifecycle
	// concurrency conflict.
	WakeStatusBusy = "busy"
	// WakeStatusDenied reports that the caller lacked permission to start a
	// turn (the durable frame publish itself still succeeded).
	WakeStatusDenied = "denied"
	// WakeStatusError reports a non-fatal wake failure after durable publish.
	WakeStatusError = "error"
)

var (
	validTurnModes    = [...]string{"chat", "plan", "implement", "fix"}
	validTurnSessions = [...]string{"reuse", "fresh"}
)

// ParseServiceMentions extracts valid service IDs from durable frame mentions,
// accepting both "service/<id>" and "@service/<id>" forms. It deduplicates
// targets while preserving first-seen order and ignores invalid or non-service
// mentions.
func ParseServiceMentions(mentions []string) []service.ServiceID {
	if len(mentions) == 0 {
		return nil
	}
	var (
		out  []service.ServiceID
		seen map[service.ServiceID]struct{}
	)
	for _, raw := range mentions {
		token := strings.TrimSpace(raw)
		token = strings.TrimPrefix(token, "@")
		candidate, ok := strings.CutPrefix(token, "service/")
		if !ok || candidate == "" {
			continue
		}
		parsed, err := service.ParseServiceID(candidate)
		if err != nil {
			continue
		}
		if seen == nil {
			seen = make(map[service.ServiceID]struct{})
		}
		if _, dup := seen[parsed]; dup {
			continue
		}
		seen[parsed] = struct{}{}
		out = append(out, parsed)
	}
	return out
}

// ParseTurnMode validates and normalizes a turn mode, defaulting empty input
// to DefaultTurnMode ("chat").
func ParseTurnMode(raw string) (string, error) {
	mode := strings.TrimSpace(raw)
	if mode == "" {
		return DefaultTurnMode, nil
	}
	for _, candidate := range validTurnModes {
		if mode == candidate {
			return mode, nil
		}
	}
	return "", fault.New(fault.InvalidInput, fmt.Sprintf("unknown turn mode %q (allowed: chat, plan, implement, fix)", mode))
}

// ParseTurnSession validates and normalizes a turn session policy, defaulting
// empty input to DefaultTurnSession ("reuse").
func ParseTurnSession(raw string) (string, error) {
	session := strings.TrimSpace(raw)
	if session == "" {
		return DefaultTurnSession, nil
	}
	for _, candidate := range validTurnSessions {
		if session == candidate {
			return session, nil
		}
	}
	return "", fault.New(fault.InvalidInput, fmt.Sprintf("unknown turn session %q (allowed: reuse, fresh)", session))
}

// TurnPipelineName returns the deterministic single-turn harness pipeline name
// ("_kodema-turn-<serviceID>"), bounded to id.MaxIDLength with a SHA-256 suffix
// when needed. It matches the CLI convention verbatim.
func TurnPipelineName(serviceID service.ServiceID) (string, error) {
	parsed, err := service.ParseServiceID(string(serviceID))
	if err != nil {
		return "", err
	}
	raw := string(parsed)
	candidate := TurnPipelinePrefix + raw
	if len(candidate) <= id.MaxIDLength {
		return candidate, nil
	}
	sum := sha256.Sum256([]byte(raw))
	suffix := "-" + hex.EncodeToString(sum[:])[:8]
	prefixLen := id.MaxIDLength - len(TurnPipelinePrefix) - len(suffix)
	return TurnPipelinePrefix + raw[:prefixLen] + suffix, nil
}

// BuildTurnPipelineYAML constructs the deterministic single-turn harness
// pipeline definition with completes_thread: false and one request action
// targeting service/<serviceID>. It matches the CLI definition byte-for-byte.
func BuildTurnPipelineYAML(serviceID service.ServiceID) ([]byte, error) {
	parsed, err := service.ParseServiceID(string(serviceID))
	if err != nil {
		return nil, err
	}
	return []byte(fmt.Sprintf(`completes_thread: false
inputs:
  - key: mode
    kind: string
    required: true
  - key: repository
    kind: string
    required: false
  - key: base_ref
    kind: string
    required: false
  - key: session
    kind: string
    required: false
actions:
  - name: turn
    request: service/%s
    timeout: 30m
    subject:
      mode:
        from: inputs.mode
      repository:
        from: inputs.repository
      base_ref:
        from: inputs.base_ref
      session:
        from: inputs.session
    outputs:
      - branch
      - candidate
      - summary_key
      - plan_key
      - session_id
`, parsed)), nil
}
