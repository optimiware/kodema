// Package app composes Kodema's universal multi-harness service runtime
// (`kodema services --kind <opencode|claude|codex|pi>`).
package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/harness"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/claude"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/codex"
	opencodedrv "github.com/optimiware/kodema/internal/apps/harness/drivers/opencode"
	"github.com/optimiware/kodema/internal/apps/harness/drivers/pi"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

// Config is the complete composition input for one per-project multi-harness
// service adapter process (`kodema services --kind <opencode|claude|codex|pi>`).
type Config struct {
	Kind                 servicekit.ServiceKind
	ServiceID            id.PrincipalID
	TenantID             id.TenantID
	ProjectID            id.ProjectID
	ExecutionMode        harness.ExecutionMode
	Sandbox              harness.SandboxConfig
	StateDirectory       string
	BaseURL              string
	CAFile               string
	GitURL               string
	CredentialFile       string
	CredentialHelper     string
	OpenCodeURL          string
	OpenCodePassword     string
	OpenCodePasswordFile string
	Binary               string
	ExtraArgs            []string
	Provider             string
	ProxyListen          string
	ProxyAPIKey          string
	PerTurnProxyRouting  bool
	Model                string
	Agent                string
	RescanInterval       time.Duration
	MaxConcurrentTurns   int

	// Injectable boundaries for tests and custom composition.
	Transport    client.Transport
	Handler      api.Handler
	Stream       client.EventStreamer
	Thread       client.ThreadClient
	Events       servicekit.EventSource
	Driver       harness.Driver
	Worktrees    harness.WorktreeManager
	Sandboxes    harness.SandboxManager
	Store        harness.StateStore
	Executor     servicekit.GitCommandExecutor
	GitPath      string
	RoundTripper http.RoundTripper
	Credentials  client.CredentialSource
	Clock        servicekit.Clock
	Logger       *slog.Logger
}

// IsHarnessKind reports whether kind is one of the supported agentic harness
// service kinds (`opencode`, `claude`, `codex`, `pi`).
func IsHarnessKind(kind servicekit.ServiceKind) bool {
	switch kind {
	case servicekit.KindOpenCode, servicekit.KindClaude, servicekit.KindCodex, servicekit.KindPi:
		return true
	default:
		return false
	}
}

// IsCLIKind reports whether kind is a headless CLI harness (`claude`, `codex`, `pi`).
func IsCLIKind(kind servicekit.ServiceKind) bool {
	switch kind {
	case servicekit.KindClaude, servicekit.KindCodex, servicekit.KindPi:
		return true
	default:
		return false
	}
}

// Run composes and runs one strictly project-scoped agentic harness service
// until ctx is cancelled.
func Run(ctx context.Context, config Config) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !IsHarnessKind(config.Kind) {
		return fmt.Errorf("harness service kind %q is unsupported (want opencode, claude, codex, or pi)", config.Kind)
	}
	execMode := config.ExecutionMode
	if execMode == "" {
		execMode = harness.ExecutionModeWorktree
	}
	if !execMode.Valid() {
		return fmt.Errorf("%s service execution mode %q is unsupported (want worktree or sandbox)", config.Kind, execMode)
	}
	if IsCLIKind(config.Kind) && execMode != harness.ExecutionModeWorktree {
		return fmt.Errorf("%s service currently supports worktree execution mode only (got %q)", config.Kind, execMode)
	}
	if config.Kind == servicekit.KindPi && strings.TrimSpace(config.Provider) != "" && strings.TrimSpace(config.Model) == "" {
		return fmt.Errorf("pi service --provider requires --model")
	}
	if strings.TrimSpace(config.StateDirectory) == "" && config.Store == nil {
		return fmt.Errorf("%s service state directory is required", config.Kind)
	}
	if config.Kind == servicekit.KindOpenCode {
		if execMode == harness.ExecutionModeWorktree && strings.TrimSpace(config.GitURL) == "" && config.Worktrees == nil {
			return fmt.Errorf("opencode service Git URL is required")
		}
		if strings.TrimSpace(config.OpenCodeURL) == "" && config.Driver == nil {
			return fmt.Errorf("opencode service server URL is required")
		}
	}

	handler := config.Handler
	if handler == nil {
		if config.Transport == nil {
			return fmt.Errorf("%s service requires a public transport or handler", config.Kind)
		}
		handler = config.Transport
	}
	stream := config.Stream
	if stream == nil && config.Transport != nil {
		if streamer, ok := config.Transport.(client.EventStreamer); ok {
			stream = streamer
		}
	}
	thread := config.Thread
	if thread == nil && config.Transport != nil {
		if tc, ok := config.Transport.(client.ThreadClient); ok {
			thread = tc
		}
	}
	events := config.Events
	if events == nil && stream == nil && config.Transport != nil {
		built, err := servicekit.NewPublicEventSource(config.Transport, config.ProjectID)
		if err != nil {
			return err
		}
		events = built
	}
	clock := config.Clock
	if clock == nil {
		clock = servicekit.SystemClock{}
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}

	var stateDir string
	if strings.TrimSpace(config.StateDirectory) != "" {
		abs, err := filepath.Abs(filepath.Clean(config.StateDirectory))
		if err != nil {
			return fmt.Errorf("resolve %s state directory: %w", config.Kind, err)
		}
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return fmt.Errorf("create %s state directory: %w", config.Kind, err)
		}
		stateDir = abs
	}

	store := config.Store
	if store == nil {
		built, err := harness.NewFileStateStore(filepath.Join(stateDir, string(config.Kind)))
		if err != nil {
			return err
		}
		store = built
	}

	var worktrees harness.WorktreeManager
	var sandboxes harness.SandboxManager
	var sandboxRT http.RoundTripper

	if execMode == harness.ExecutionModeSandbox {
		sandboxes = config.Sandboxes
		sandboxRT = config.RoundTripper
		if sandboxes == nil {
			if sandboxRT == nil {
				var err error
				sandboxRT, err = httpRoundTripperWithCA(config.CAFile)
				if err != nil {
					return err
				}
			}
			built, err := harness.NewKodemaExecutionSandboxManager(harness.KodemaExecutionSandboxConfig{
				TenantID:     config.TenantID,
				ProjectID:    config.ProjectID,
				Handler:      handler,
				Clock:        clock,
				RoundTripper: sandboxRT,
			})
			if err != nil {
				return err
			}
			sandboxes = built
		}
	}
	// Confined readers use local detached checkouts even when writers
	// run in an inline sandbox.
	worktrees = config.Worktrees
	if worktrees == nil && strings.TrimSpace(config.GitURL) != "" {
		executor := config.Executor
		if executor == nil {
			built, err := servicekit.NewOSGitExecutor(servicekit.OSGitExecutorConfig{GitPath: config.GitPath})
			if err != nil {
				return err
			}
			executor = built
		}
		built, err := harness.NewGitWorktreeManager(harness.GitWorktreeConfig{
			RemoteBaseURL:    config.GitURL,
			StateDirectory:   stateDir,
			CredentialFile:   config.CredentialFile,
			CredentialHelper: config.CredentialHelper,
			CAFile:           config.CAFile,
			AuthorName:       fmt.Sprintf("Kodema %s Service", config.Kind),
			AuthorEmail:      fmt.Sprintf("%s@kodema.invalid", config.Kind),
			Executor:         executor,
		})
		if err != nil {
			return err
		}
		worktrees = built
	}
	effectiveMaxConc := config.MaxConcurrentTurns
	if config.Kind == servicekit.KindOpenCode && execMode == harness.ExecutionModeSandbox && config.Driver == nil {
		if effectiveMaxConc > 1 {
			return fmt.Errorf("opencode sandbox mode with OpenCode v2 HTTP client requires --max-concurrency 1")
		}
		if effectiveMaxConc <= 0 {
			effectiveMaxConc = 1
		}
	}

	// Build or use injected driver.
	driver := config.Driver
	if driver == nil {
		var err error
		switch config.Kind {
		case servicekit.KindOpenCode:
			ocRT := config.RoundTripper
			if ocRT == nil && strings.TrimSpace(config.CAFile) != "" &&
				strings.HasPrefix(strings.ToLower(strings.TrimSpace(config.OpenCodeURL)), "https://") {
				ocRT, err = httpRoundTripperWithCA(config.CAFile)
				if err != nil {
					return err
				}
			}
			ocClient, err := opencodedrv.NewHTTPClient(opencodedrv.HTTPClientConfig{
				BaseURL:      config.OpenCodeURL,
				Password:     config.OpenCodePassword,
				PasswordFile: config.OpenCodePasswordFile,
				RoundTripper: ocRT,
			})
			if err != nil {
				return err
			}
			driver, err = opencodedrv.NewDriver(opencodedrv.DriverConfig{
				Client:            ocClient,
				EnableEventStream: true,
			})
			if err != nil {
				return err
			}
		case servicekit.KindClaude:
			driver, err = claude.New(claude.Config{
				Binary:    config.Binary,
				ExtraArgs: config.ExtraArgs,
				Model:     config.Model,
			})
			if err != nil {
				return err
			}
		case servicekit.KindCodex:
			codexHome := ""
			if stateDir != "" {
				codexHome = filepath.Join(stateDir, "codex", "home")
			}
			driver, err = codex.New(codex.Config{
				Binary:    config.Binary,
				CodexHome: codexHome,
				ExtraArgs: config.ExtraArgs,
				Model:     config.Model,
			})
			if err != nil {
				return err
			}
		case servicekit.KindPi:
			sessionDir := ""
			if stateDir != "" {
				sessionDir = filepath.Join(stateDir, "pi", "sessions")
			}
			driver, err = pi.New(pi.Config{
				Binary:     config.Binary,
				SessionDir: sessionDir,
				ExtraArgs:  config.ExtraArgs,
				Model:      config.Model,
				Provider:   config.Provider,
			})
			if err != nil {
				return err
			}
		}
	}

	// All CLI harnesses (claude, codex, pi) ALWAYS run behind Kodema's loopback
	// attribution proxy with per-turn ephemeral tokens so upstream credentials
	// never enter child process environments and every turn is attributed and
	// budget-enforced identically across harnesses.
	proxyListen := strings.TrimSpace(config.ProxyListen)
	perTurnRouting := config.PerTurnProxyRouting
	if IsCLIKind(config.Kind) {
		if proxyListen == "" {
			proxyListen = "127.0.0.1:0"
		}
		perTurnRouting = true
	}

	var proxy *harness.LLMProxy
	var boundProxyURL string
	if proxyListen != "" {
		if strings.TrimSpace(config.BaseURL) == "" {
			return fmt.Errorf("%s LLM proxy requires Kodema --base-url", config.Kind)
		}
		creds := config.Credentials
		if creds == nil {
			if strings.TrimSpace(config.CredentialFile) == "" {
				return fmt.Errorf("%s LLM proxy requires --credential-file", config.Kind)
			}
			creds = client.FileCredentialSource{Path: config.CredentialFile}
		}
		rt := config.RoundTripper
		if rt == nil {
			var err error
			rt, err = httpRoundTripperWithCA(config.CAFile)
			if err != nil {
				return err
			}
		}
		built, err := harness.NewLLMProxy(harness.LLMProxyConfig{
			ListenAddr:          proxyListen,
			KodemaURL:           config.BaseURL,
			Credentials:         creds,
			LocalAPIKey:         config.ProxyAPIKey,
			RequirePerTurnToken: IsCLIKind(config.Kind),
			RoundTripper:        rt,
			Clock:               clock,
		})
		if err != nil {
			return err
		}
		boundURL, err := built.Start(proxyListen)
		if err != nil {
			return err
		}
		proxy = built
		boundProxyURL = boundURL
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = proxy.Close(shutdownCtx)
		}()
	}

	adapter, err := harness.NewAdapter(harness.AdapterConfig{
		Kind:                config.Kind,
		ServiceID:           config.ServiceID,
		TenantID:            config.TenantID,
		ProjectID:           config.ProjectID,
		ExecutionMode:       execMode,
		Sandbox:             config.Sandbox,
		Handler:             handler,
		Stream:              stream,
		Thread:              thread,
		Events:              events,
		Driver:              driver,
		Store:               store,
		Worktrees:           worktrees,
		Sandboxes:           sandboxes,
		Proxy:               proxy,
		PerTurnProxyRouting: perTurnRouting,
		SandboxRoundTripper: sandboxRT,
		Clock:               clock,
		RescanInterval:      config.RescanInterval,
		MaxConcurrentTurns:  effectiveMaxConc,
		Model:               config.Model,
		Agent:               config.Agent,
		Logger:              logger,
	})
	if err != nil {
		return err
	}
	logger.Info("harness service starting",
		"kind", string(config.Kind),
		"driver", driver.Name(),
		"service_id", string(config.ServiceID),
		"tenant_id", string(config.TenantID),
		"project_id", string(config.ProjectID),
		"execution_mode", string(execMode),
		"proxy_url", boundProxyURL,
		"max_concurrency", effectiveMaxConc,
	)
	return adapter.Run(ctx)
}

func httpRoundTripperWithCA(caFile string) (http.RoundTripper, error) {
	base, ok := http.DefaultTransport.(*http.Transport)
	var tr *http.Transport
	if ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	tr.Proxy = nil

	caFile = strings.TrimSpace(caFile)
	if caFile == "" {
		return tr, nil
	}
	pemBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read CA bundle %q: %w", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("CA bundle %q contains no valid PEM certificates", caFile)
	}
	tr.TLSClientConfig = &tls.Config{
		RootCAs:    pool,
		MinVersion: tls.VersionTLS12,
	}
	return tr, nil
}
