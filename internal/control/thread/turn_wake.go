package thread

import (
	"fmt"
	"strings"

	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	// DefaultTurnMode is the default interactive read-only turn mode.
	DefaultTurnMode = "chat"

	// DefaultTurnSession is the default interactive turn session policy.
	DefaultTurnSession = "reuse"
)

var (
	validChatTurnModes = [...]string{"chat", "plan"}
	validTurnSessions  = [...]string{"reuse", "fresh"}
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

// ParseTurnMode validates and normalizes a disposable chat turn mode,
// defaulting empty input to DefaultTurnMode ("chat"). Only read-only modes
// ("chat" and "plan") are permitted on the chat invocation path; "implement"
// and "fix" require explicit human admission of a real pipeline execution.
func ParseTurnMode(raw string) (string, error) {
	mode := strings.TrimSpace(raw)
	if mode == "" {
		return DefaultTurnMode, nil
	}
	for _, candidate := range validChatTurnModes {
		if mode == candidate {
			return mode, nil
		}
	}
	if mode == "implement" || mode == "fix" {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("turn mode %q is not allowed on chat invocation; use explicit pipeline admission (thread.start / thread.create_and_start)", mode))
	}
	return "", fault.New(fault.InvalidInput, fmt.Sprintf("unknown turn mode %q (allowed: chat, plan)", mode))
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
