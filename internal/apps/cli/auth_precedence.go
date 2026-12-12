package cli

import (
	"context"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
)

// AuthSourceKind classifies which credential source won precedence resolution.
type AuthSourceKind string

const (
	AuthExplicitCredentialFile AuthSourceKind = "explicit_credential_file"
	AuthExplicitSession        AuthSourceKind = "explicit_session"
	AuthMountedCredential      AuthSourceKind = "mounted_credential"
	AuthEnvToken               AuthSourceKind = "env_token"
	AuthEnvCredentialFile      AuthSourceKind = "env_credential_file"
	AuthDefaultSession         AuthSourceKind = "default_session"
)

// AuthPrecedenceInput captures all candidate credential inputs for one CLI or
// MCP invocation without ever logging or returning raw token values.
type AuthPrecedenceInput struct {
	ExplicitCredentialFile        bool
	ExplicitSessionFile           bool
	CredentialFile                string
	SessionFile                   string
	MountedCredentialFile         string
	EnvToken                      string
	EnvCredentialFile             string
	EnvTokenMatchesCredentialFile bool
	HasReadableSession            bool
	// RejectBothExplicitFlags causes ResolveAuthPrecedence to return an error
	// when both --credential-file and --session are set explicitly (used by
	// `mcp install`; regular CLI commands let explicit --credential-file win).
	RejectBothExplicitFlags bool
	// PreferHumanSessionOverEnvFile is set by `mcp install`, which prefers an
	// already-logged-in human session over an ambient KODEMA_CREDENTIAL_FILE.
	PreferHumanSessionOverEnvFile bool
}

// AuthPrecedenceDecision is the resolved credential source plus any non-secret
// shadowing warning to print to stderr.
type AuthPrecedenceDecision struct {
	Kind           AuthSourceKind
	CredentialFile string
	SessionFile    string
	Warning        string
}

// ResolveAuthPrecedence applies the unified Kodema CLI credential precedence:
//  1. Explicit CLI flags (--credential-file or --session / --session-file)
//  2. Mounted container execution credential (/kodema/secrets/KODEMA_TOKEN)
//  3. Explicit KODEMA_TOKEN environment variable
//  4. Ambient KODEMA_CREDENTIAL_FILE vs active human session
//
// Whenever a higher-precedence ambient credential shadows another configured
// ambient credential, Decision.Warning carries a non-secret diagnostic message.
func ResolveAuthPrecedence(in AuthPrecedenceInput) (AuthPrecedenceDecision, error) {
	if in.RejectBothExplicitFlags && in.ExplicitCredentialFile && in.ExplicitSessionFile {
		return AuthPrecedenceDecision{}, fmt.Errorf("cannot specify both --credential-file and --session")
	}
	credFile := strings.TrimSpace(in.CredentialFile)
	sessFile := strings.TrimSpace(in.SessionFile)
	mounted := strings.TrimSpace(in.MountedCredentialFile)
	envToken := strings.TrimSpace(in.EnvToken)
	envCred := strings.TrimSpace(in.EnvCredentialFile)

	// 1. Explicit CLI flags always win.
	if in.ExplicitCredentialFile {
		return AuthPrecedenceDecision{
			Kind:           AuthExplicitCredentialFile,
			CredentialFile: credFile,
		}, nil
	}
	if in.ExplicitSessionFile {
		return AuthPrecedenceDecision{
			Kind:        AuthExplicitSession,
			SessionFile: sessFile,
		}, nil
	}

	// 2. Mounted workload execution credential inside a container action.
	if mounted != "" {
		return AuthPrecedenceDecision{
			Kind:           AuthMountedCredential,
			CredentialFile: mounted,
		}, nil
	}

	// 3. Explicit KODEMA_TOKEN env var.
	if envToken != "" {
		shadowsCredFile := envCred != "" && !in.EnvTokenMatchesCredentialFile
		var warn string
		switch {
		case shadowsCredFile && in.HasReadableSession:
			warn = fmt.Sprintf("warning: KODEMA_TOKEN is set and takes precedence over KODEMA_CREDENTIAL_FILE (%s) and the saved human session; unset KODEMA_TOKEN to use them", envCred)
		case shadowsCredFile:
			warn = fmt.Sprintf("warning: KODEMA_TOKEN is set and takes precedence over KODEMA_CREDENTIAL_FILE (%s); unset KODEMA_TOKEN to use the credential file", envCred)
		case in.HasReadableSession:
			warn = "warning: KODEMA_TOKEN is set and takes precedence over the saved human session; unset KODEMA_TOKEN to use your human session"
		}
		return AuthPrecedenceDecision{
			Kind:    AuthEnvToken,
			Warning: warn,
		}, nil
	}

	// 4. Ambient KODEMA_CREDENTIAL_FILE vs saved human session.
	effectiveCredFile := credFile
	if effectiveCredFile == "" {
		effectiveCredFile = envCred
	}
	if effectiveCredFile != "" {
		if in.PreferHumanSessionOverEnvFile && in.HasReadableSession {
			return AuthPrecedenceDecision{
				Kind:        AuthDefaultSession,
				SessionFile: sessFile,
			}, nil
		}
		var warn string
		if in.HasReadableSession {
			warn = fmt.Sprintf("warning: KODEMA_CREDENTIAL_FILE (%s) is set and takes precedence over the saved human session; pass --session or unset KODEMA_CREDENTIAL_FILE to use your human session", effectiveCredFile)
		}
		return AuthPrecedenceDecision{
			Kind:           AuthEnvCredentialFile,
			CredentialFile: effectiveCredFile,
			Warning:        warn,
		}, nil
	}

	return AuthPrecedenceDecision{
		Kind:        AuthDefaultSession,
		SessionFile: sessFile,
	}, nil
}

// StaticTokenCredentialSource supplies an explicit bearer token (such as
// KODEMA_TOKEN) without exposing token material in diagnostics.
type StaticTokenCredentialSource struct {
	Token string
}

var _ client.CredentialSource = StaticTokenCredentialSource{}

// Credential returns the trimmed bearer token as an opaque credential (matching
// client.FileCredentialSource so client.Bearer validates unknown-expiry tokens)
// or an unauthenticated fault.
func (s StaticTokenCredentialSource) Credential(ctx context.Context) (client.Credential, error) {
	if ctx != nil && ctx.Err() != nil {
		return client.Credential{}, fault.Wrap(fault.Unauthenticated, "credential read canceled", ctx.Err())
	}
	token := strings.TrimSpace(s.Token)
	if token == "" {
		return client.Credential{}, fault.New(fault.Unauthenticated, "KODEMA_TOKEN is empty")
	}
	if len(token) > api.MaxCredentialBytes {
		return client.Credential{}, fault.New(fault.Unauthenticated, "KODEMA_TOKEN exceeds the public bound")
	}
	return client.Credential{Kind: client.KindExecution, Token: token}, nil
}
