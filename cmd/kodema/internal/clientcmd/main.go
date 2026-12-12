// Package clientcmd is the thin Userland CLI entrypoint of the kodema binary:
// the client commands on a workstation and the toolbox commands inside a
// container action. It starts no server and no background process: it parses
// its own connection flags, constructs the real login runtime and delegates
// every command to the injected Userland CLI command logic.
package clientcmd

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/apps/cli/sessionlock"
	"github.com/optimiware/kodema/internal/apps/cli/userlandfs"
	"github.com/optimiware/kodema/internal/apps/up"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
)

// defaultSessionLockTimeout bounds one acquisition of the cross-process session
// lock when the caller's context carries no deadline. The lock itself waits
// indefinitely, so every production Acquire is bounded here.
const defaultSessionLockTimeout = 30 * time.Second

// cliDeps are the injectable CLI collaborators. The zero-value LoginRuntime is
// never used: run always constructs the real runtime unless a test injects a
// specific port.
type cliDeps struct {
	runCLI        func(context.Context, cli.Config, []string, cli.Ports, cli.CommandDeps) int
	printVersion  func(io.Writer)
	oidc          cli.OIDCClient
	httpTransport http.RoundTripper
	browser       cli.BrowserOpener
	loopback      cli.LoopbackListener
	sessionLock   cli.SessionLock
	clock         cli.Clock
	random        cli.Random
	environment   func(string) string
	homeDir       func() (string, error)
	stdin         io.Reader
	lockTimeout   time.Duration
	agent         *cli.AgentRuntime
}

func defaultCLIDeps() cliDeps {
	return cliDeps{
		runCLI: cli.RunWithDeps,
		stdin:  os.Stdin,
	}
}

// Run executes one client command and returns its exit code. printVersion
// writes the build identity of the binary that links this package.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, printVersion func(io.Writer)) int {
	deps := defaultCLIDeps()
	deps.printVersion = printVersion
	return run(ctx, args, stdout, stderr, deps)
}

// run parses the leading connection flags, constructs the real login runtime
// and delegates every command to the Userland CLI. It never starts a server.
func run(ctx context.Context, args []string, stdout, stderr io.Writer, deps cliDeps) int {
	if deps.runCLI == nil {
		deps.runCLI = cli.RunWithDeps
	}
	flags := flag.NewFlagSet("kodema", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configFile := flags.String("config", envOr("KODEMA_CONFIG", defaultConfigFile()), "client configuration file")
	serverDefault := firstEnv("KODEMA_SERVER", "KODEMA_SERVER_URL", "KODEMA_URL")
	serverURL := serverDefault
	flags.StringVar(&serverURL, "server", serverDefault, "public server base URL")
	flags.StringVar(&serverURL, "server-url", serverDefault, "alias for --server")
	flags.StringVar(&serverURL, "url", serverDefault, "alias for --server")
	caFile := flags.String("ca-file", envOr("KODEMA_CA_FILE", ""), "PEM CA certificate bundle file")
	credentialFile := flags.String("credential-file", envOr("KODEMA_CREDENTIAL_FILE", ""), "mounted execution credential file")
	output := flags.String("output", envOr("KODEMA_OUTPUT", ""), "output format (table|json)")
	project := flags.String("project", envOr("KODEMA_PROJECT", ""), "project identity")
	sessionDefault := firstEnv("KODEMA_SESSION", "KODEMA_SESSION_FILE")
	if sessionDefault == "" {
		sessionDefault = defaultSessionFile()
	}
	sessionFile := sessionDefault
	flags.StringVar(&sessionFile, "session", sessionDefault, "human session file")
	flags.StringVar(&sessionFile, "session-file", sessionDefault, "alias for --session")
	lockDefault := envDuration("KODEMA_SESSION_LOCK_TIMEOUT", defaultSessionLockTimeout)
	lockTimeout := lockDefault
	flags.DurationVar(&lockTimeout, "session-lock-timeout", lockDefault, "maximum wait for the human-session lock")
	trustedOrigins := stringList{}
	flags.Var(&trustedOrigins, "trusted-origin", "registered trusted Git origin (repeatable)")
	showVersion := flags.Bool("version", false, "print the version and source revision, then exit")
	showHelp := false
	flags.BoolVar(&showHelp, "help", false, "show usage help and exit")
	flags.BoolVar(&showHelp, "h", false, "alias for --help")
	args = hoistGlobalFlags(args)
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if showHelp {
		return deps.runCLI(ctx, cli.Config{}, append([]string{"help"}, flags.Args()...), cli.Ports{Out: stdout, Err: stderr}, cli.CommandDeps{})
	}
	// The version needs no configuration, session or server.
	if *showVersion || flags.Arg(0) == "version" {
		if !*showVersion && containsHelpArg(flags.Args()[1:]) {
			return deps.runCLI(ctx, cli.Config{}, []string{"help", "version"}, cli.Ports{Out: stdout, Err: stderr}, cli.CommandDeps{})
		}
		if deps.printVersion != nil {
			deps.printVersion(stdout)
		}
		return 0
	}
	if isHelpInvocation(flags.Args()) {
		return deps.runCLI(ctx, cli.Config{}, flags.Args(), cli.Ports{Out: stdout, Err: stderr}, cli.CommandDeps{})
	}
	if flags.Arg(0) == "sandbox" {
		return deps.runCLI(ctx, cli.Config{}, flags.Args(), cli.Ports{
			Out: stdout,
			Err: stderr,
		}, cli.CommandDeps{Env: deps.environment})
	}
	if isOfflineCommand(flags.Args()) && !flagSet(flags, "ca-file") && !flagSet(flags, "config") {
		environment := deps.environment
		if environment == nil {
			environment = os.Getenv
		}
		homeDir := deps.homeDir
		if homeDir == nil {
			homeDir = os.UserHomeDir
		}
		offlineConfig := cli.Config{Output: cli.OutputFormat(*output)}
		explicitConfig := strings.TrimSpace(environment("KODEMA_CONFIG")) != ""
		explicitConfigProject := false
		projectExplicit := flagSet(flags, "project") || strings.TrimSpace(environment("KODEMA_PROJECT")) != ""
		if flagSet(flags, "project") {
			offlineConfig.Project = *project
		}
		if cfgPath := strings.TrimSpace(*configFile); cfgPath != "" {
			if data, err := os.ReadFile(cfgPath); err == nil {
				if loaded, parseErr := cli.ParseConfig(data); parseErr == nil {
					if offlineConfig.Output == "" && !flagSet(flags, "output") && !envSet("KODEMA_OUTPUT") {
						offlineConfig.Output = loaded.Output
					}
					if offlineConfig.Project == "" && !projectExplicit {
						offlineConfig.Project = loaded.Project
						explicitConfigProject = explicitConfig && strings.TrimSpace(loaded.Project) != ""
					}
				}
			}
		}
		if !projectExplicit && strings.TrimSpace(offlineConfig.Project) == "" && isOfflineAgentCommand(flags.Args()) {
			if home, err := homeDir(); err == nil && strings.TrimSpace(home) != "" {
				if desc, ok := up.DiscoverDefaultInstance(home); ok && strings.TrimSpace(desc.ProjectID) != "" {
					offlineConfig.Project = desc.ProjectID
				}
			}
		}
		var nowFn func() time.Time
		if deps.clock != nil {
			nowFn = deps.clock.Now
		}
		return deps.runCLI(ctx, offlineConfig, flags.Args(), cli.Ports{
			Files: userlandfs.FileSystem{},
			Out:   stdout,
			Err:   stderr,
			Now:   nowFn,
		}, cli.CommandDeps{
			HomeDir:               homeDir,
			Env:                   environment,
			ExplicitProject:       flagSet(flags, "project"),
			ExplicitConfigProject: explicitConfigProject,
			ContextFile:           defaultContextFile(environment, deps.homeDir),
			RenderPipelineYAML:    renderPipelineYAMLPort,
			PreparePipelineYAML:   preparePipelineYAMLPort,
			ListPipelineTemplates: listPipelineTemplatesPort,
			ShowPipelineTemplate:  showPipelineTemplatePort,
			Agent:                 deps.agent,
		})
	}

	homeDir := deps.homeDir
	if homeDir == nil {
		homeDir = os.UserHomeDir
	}

	loadedCfg, code := loadConfig(flags, *configFile, serverURL, *caFile, *credentialFile, sessionFile, *output, *project, trustedOrigins, homeDir, stderr)
	if code != 0 {
		return code
	}
	config := loadedCfg.config
	rootCAs := loadedCfg.rootCAs
	serverExplicit := loadedCfg.serverExplicit
	explicitConfigProject := loadedCfg.explicitConfigProject
	if strings.TrimSpace(config.SessionFile) != "" {
		sessionFile = config.SessionFile
	}
	if trimmedSession := strings.TrimSpace(sessionFile); trimmedSession != "" {
		absSession, err := filepath.Abs(trimmedSession)
		if err != nil {
			fmt.Fprintf(stderr, "kodema: cannot resolve session path: %v\n", err)
			return cli.ExitFailure
		}
		sessionFile = absSession
		if strings.TrimSpace(config.SessionFile) != "" {
			config.SessionFile = absSession
		}
	}
	if deps.lockTimeout > 0 {
		lockTimeout = deps.lockTimeout
	}

	now := time.Now
	clock := deps.clock
	if clock == nil {
		clock = systemClock{}
	} else {
		now = clock.Now
	}
	files := userlandfs.FileSystem{}
	store := cli.FileSessionStore{Path: sessionFile, Files: files, Now: now}
	oidc := deps.oidc
	if oidc == nil {
		oidc = newHTTPOIDCClientWithRootCAs(rootCAs)
	}
	lock := newBoundedSessionLock(sessionLockFor(sessionFile, deps.sessionLock), lockTimeout)
	browser := deps.browser
	if browser == nil {
		browser = systemBrowser{}
	}
	loopback := deps.loopback
	if loopback == nil {
		loopback = cli.NewLoopbackListener()
	}
	random := deps.random
	if random == nil {
		random = cryptorand.Reader
	}
	environment := deps.environment
	if environment == nil {
		environment = os.Getenv
	}
	runtimeDeps := cli.LoginRuntime{
		OIDC:        oidc,
		Browser:     browser,
		Loopback:    loopback,
		Random:      random,
		Clock:       clock,
		Lock:        lock,
		Store:       store,
		Environment: environment,
	}
	explicitCredFlag := flagSet(flags, "credential-file")
	explicitSessFlag := flagSet(flags, "session") || flagSet(flags, "session-file")
	mountedPath := ""
	if mountedCredentialPresent() {
		mountedPath = mountedCredentialFile
	}
	// Determine whether a readable human session file exists (only for shadowing
	// diagnostics; full permission checks run when reading the session).
	hasReadableSession := readSessionAPIURL(sessionFile) != ""
	envToken := environment("KODEMA_TOKEN")
	envCredFile := environment("KODEMA_CREDENTIAL_FILE")
	authDecision, authErr := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
		ExplicitCredentialFile:        explicitCredFlag,
		ExplicitSessionFile:           explicitSessFlag,
		CredentialFile:                config.CredentialFile,
		SessionFile:                   sessionFile,
		MountedCredentialFile:         mountedPath,
		EnvToken:                      envToken,
		EnvCredentialFile:             envCredFile,
		EnvTokenMatchesCredentialFile: envTokenMatchesCredentialFile(envToken, envCredFile),
		HasReadableSession:            hasReadableSession,
	})
	if authErr != nil {
		return usage(stderr, authErr.Error())
	}
	// Never emit auth shadowing warnings during login/logout/mcp install (those
	// commands manage their own session/credential diagnostics).
	if authDecision.Warning != "" && !isAuthManagementArgs(flags.Args()) {
		fmt.Fprintln(stderr, authDecision.Warning)
	}
	credentialAPIURL := config.ServerURL
	if isGitCredentialArgs(flags.Args()) && !serverExplicit &&
		(authDecision.Kind == cli.AuthDefaultSession || authDecision.Kind == cli.AuthExplicitSession) {
		if sessionAPIURL := readSessionAPIURL(sessionFile); sessionAPIURL != "" {
			credentialAPIURL = sessionAPIURL
		}
	}
	source := credentialSourceForDecision(authDecision, environment("KODEMA_TOKEN"), sessionFile, store, lock, oidc, credentialAPIURL, clock, now, homeDir)
	ports := cli.Ports{
		Files:      files,
		Session:    store,
		Credential: source,
		In:         deps.stdin,
		Out:        stdout,
		Err:        stderr,
		Now:        now,
		Sleep:      time.Sleep,
	}
	apiTransport := deps.httpTransport
	if apiTransport == nil {
		apiTransport = newAPITransport(rootCAs)
	}
	if strings.TrimSpace(config.ServerURL) != "" {
		retry := client.RetryPolicy{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}
		ports.Client = &client.HTTPTransport{
			BaseURL:      config.ServerURL,
			RoundTripper: apiTransport,
			Source:       source,
			Retry:        retry,
			Now:          now,
		}
	}
	// Empty when unknown: `mcp install` then falls back to the bare name.
	commandPath, _ := os.Executable()
	return deps.runCLI(ctx, config, flags.Args(), ports, cli.CommandDeps{
		Login:                  runtimeDeps,
		HTTP:                   apiTransport,
		HomeDir:                homeDir,
		CommandPath:            commandPath,
		ExplicitCredentialFile: flagSet(flags, "credential-file"),
		ExplicitSessionFile:    flagSet(flags, "session") || flagSet(flags, "session-file"),
		ExplicitProject:        flagSet(flags, "project"),
		ExplicitConfigProject:  explicitConfigProject,
		ContextFile:            defaultContextFile(environment, deps.homeDir),
		GitConfig:              runSystemGitConfig,
		GitRun:                 runSystemGit,
		Env:                    environment,
		RenderPipelineYAML:     renderPipelineYAMLPort,
		PreparePipelineYAML:    preparePipelineYAMLPort,
		ListPipelineTemplates:  listPipelineTemplatesPort,
		ShowPipelineTemplate:   showPipelineTemplatePort,
		Agent:                  deps.agent,
	})
}

func renderPipelineYAMLPort(data []byte, localBaseDir string) ([]byte, error) {
	return pipeline.RenderPipelineYAML(data, pipeline.RenderOptions{
		LocalBaseDir: localBaseDir,
	})
}

func preparePipelineYAMLPort(data []byte, localBaseDir string) ([]byte, bool, error) {
	return pipeline.PreparePipelineYAML(data, pipeline.RenderOptions{
		LocalBaseDir: localBaseDir,
	})
}

func convertTemplateParams(params []pipeline.TemplateParam) []cli.PipelineTemplateParam {
	if len(params) == 0 {
		return nil
	}
	out := make([]cli.PipelineTemplateParam, len(params))
	for i, p := range params {
		out[i] = cli.PipelineTemplateParam{
			Name:        p.Name,
			Type:        p.Type,
			Required:    p.Required,
			Default:     p.Default,
			Description: p.Description,
		}
	}
	return out
}

func listPipelineTemplatesPort() []cli.PipelineTemplateSummary {
	builtins := pipeline.BuiltinTemplates()
	out := make([]cli.PipelineTemplateSummary, len(builtins))
	for i, tpl := range builtins {
		out[i] = cli.PipelineTemplateSummary{
			Ref:         tpl.Ref,
			Name:        tpl.Name,
			Description: tpl.Description,
			Kind:        tpl.Kind,
			Params:      convertTemplateParams(tpl.Params),
		}
	}
	return out
}

func showPipelineTemplatePort(ref string) (cli.PipelineTemplateDetail, bool) {
	spec, ok := pipeline.LookupBuiltinTemplate(ref)
	if !ok {
		return cli.PipelineTemplateDetail{}, false
	}
	return cli.PipelineTemplateDetail{
		Ref:         spec.Ref,
		Name:        spec.Name,
		Description: spec.Description,
		Kind:        spec.Kind,
		Params:      convertTemplateParams(spec.Params),
		RawYAML:     spec.RawYAML,
	}, true
}

func isOfflineCommand(args []string) bool {
	if len(args) == 0 {
		return false
	}
	if args[0] == "docs" || args[0] == "use" {
		return true
	}
	if args[0] == "context" && len(args) >= 2 && (args[1] == "list" || args[1] == "show") {
		return true
	}
	if args[0] == "pipeline" && len(args) >= 2 && (args[1] == "init" || args[1] == "templates" || args[1] == "template") {
		return true
	}
	return args[0] == "agent" && len(args) >= 2 && (args[1] == "status" || args[1] == "logs" || args[1] == "down" || args[1] == "help")
}

func isOfflineAgentCommand(args []string) bool {
	return len(args) >= 2 && args[0] == "agent" && (args[1] == "status" || args[1] == "logs" || args[1] == "down")
}

// runSystemGit invokes `git <args...>` without a shell in dir (when non-empty)
// with GIT_TERMINAL_PROMPT=0 and returns stdout on success (keeping stderr
// warnings out of stdout while surfacing stderr diagnostics on failure).
func runSystemGit(ctx context.Context, dir string, args []string) (string, error) {
	command := exec.CommandContext(ctx, "git", args...)
	if strings.TrimSpace(dir) != "" {
		command.Dir = dir
	}
	command.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	if err := command.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return "", fmt.Errorf("%s", msg)
		}
		if msg := strings.TrimSpace(stdout.String()); msg != "" {
			return "", fmt.Errorf("%s", msg)
		}
		return "", err
	}
	return stdout.String(), nil
}

// runSystemGitConfig invokes `git <args...>` without a shell to apply local or
// global Git configuration entries for `kodema git configure`.
func runSystemGitConfig(ctx context.Context, args []string) error {
	command := exec.CommandContext(ctx, "git", args...)
	output, err := command.CombinedOutput()
	if err != nil {
		trimmed := strings.TrimSpace(string(output))
		if trimmed != "" {
			return fmt.Errorf("%s", trimmed)
		}
		return err
	}
	return nil
}

// hoistGlobalFlags moves known global double-dash client flags (such as
// --output, --project, --session, --server, --ca-file) that appear after the
// subcommand to the front of args so Go's flag.FlagSet parses them regardless
// of position. Unknown flags, help/version flags, "--output k=v" response
// pairs on approve/reject, and anything after "--" are left untouched.
func hoistGlobalFlags(args []string) []string {
	if len(args) == 0 {
		return args
	}
	isGlobalValueFlag := func(name string) bool {
		switch name {
		case "--config", "--server", "--server-url", "--url",
			"--ca-file", "--credential-file", "--output", "--project",
			"--session", "--session-file", "--session-lock-timeout",
			"--trusted-origin":
			return true
		}
		return false
	}
	isLeadingBoolFlag := func(name string) bool {
		switch name {
		case "-h", "--help", "-help", "--version", "-version":
			return true
		}
		return false
	}
	isLeadingValueFlag := func(name string) bool {
		if isGlobalValueFlag(name) {
			return true
		}
		if strings.HasPrefix(name, "-") && !strings.HasPrefix(name, "--") {
			return isGlobalValueFlag("-" + name)
		}
		return false
	}

	// Scan leading flags before the first positional subcommand.
	subcmdIdx := -1
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return args
		}
		if arg == "-" || !strings.HasPrefix(arg, "-") {
			subcmdIdx = i
			break
		}
		name, _, hasEq := strings.Cut(arg, "=")
		if isLeadingBoolFlag(name) {
			continue
		}
		if isLeadingValueFlag(name) {
			if !hasEq && i+1 < len(args) {
				i++
			}
			continue
		}
		// Unknown leading flag: let flags.Parse refuse it cleanly.
		return args
	}
	if subcmdIdx < 0 {
		return args
	}
	subcmd := args[subcmdIdx]
	if subcmd == "help" || subcmd == "version" || subcmd == "harness" || subcmd == "sandbox" || subcmd == "step" {
		return args
	}
	isGitConfigure := subcmd == "git" && subcmdIdx+1 < len(args) && args[subcmdIdx+1] == "configure"
	isRepoCreate := (subcmd == "repo" || subcmd == "repository") && subcmdIdx+1 < len(args) && args[subcmdIdx+1] == "create"
	isDecisionCmd := subcmd == "approve" || subcmd == "reject" || subcmd == "revise"

	leading := make([]string, 0, len(args))
	leading = append(leading, args[:subcmdIdx]...)
	trailing := make([]string, 0, len(args)-subcmdIdx)
	trailing = append(trailing, args[subcmdIdx])

	for i := subcmdIdx + 1; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			trailing = append(trailing, args[i:]...)
			break
		}
		if !strings.HasPrefix(arg, "--") {
			trailing = append(trailing, arg)
			continue
		}
		name, inlineVal, hasEq := strings.Cut(arg, "=")
		// Never hoist values belonging to `agent up --harness-arg <val>`.
		if subcmd == "agent" && name == "--harness-arg" {
			trailing = append(trailing, arg)
			if !hasEq && i+1 < len(args) {
				i++
				trailing = append(trailing, args[i])
			}
			continue
		}
		if !isGlobalValueFlag(name) {
			trailing = append(trailing, arg)
			continue
		}
		// Let `git configure` own its own --ca-file, --credential-file, and --session
		// flags so `--print` works even before those files exist on disk.
		if isGitConfigure && (name == "--ca-file" || name == "--credential-file" || name == "--session" || name == "--session-file") {
			trailing = append(trailing, arg)
			if !hasEq && i+1 < len(args) {
				i++
				trailing = append(trailing, args[i])
			}
			continue
		}
		// Let `repo create` own its own --trusted-origin flags so they stay
		// separate from git-credential global trusted origins.
		if isRepoCreate && name == "--trusted-origin" {
			trailing = append(trailing, arg)
			if !hasEq && i+1 < len(args) {
				i++
				trailing = append(trailing, args[i])
			}
			continue
		}
		// On approve/reject, `--output k=v` is a request response output pair,
		// not the global `--output <table|json>` format flag.
		if isDecisionCmd && name == "--output" {
			val := inlineVal
			if !hasEq && i+1 < len(args) {
				val = args[i+1]
			}
			if strings.Contains(val, "=") {
				trailing = append(trailing, arg)
				if !hasEq && i+1 < len(args) {
					i++
					trailing = append(trailing, args[i])
				}
				continue
			}
		}
		if hasEq {
			leading = append(leading, arg)
			continue
		}
		if i+1 < len(args) {
			leading = append(leading, arg, args[i+1])
			i++
			continue
		}
		leading = append(leading, arg)
	}
	return append(leading, trailing...)
}

func isAuthManagementArgs(args []string) bool {
	if len(args) == 0 {
		return true
	}
	switch args[0] {
	case "login", "logout", "refresh", "session", "help", "--help", "-h", "version", "--version":
		return true
	case "mcp":
		return len(args) >= 2 && args[1] == "install"
	}
	return false
}

// credentialSourceForDecision builds the client.CredentialSource selected by
// the shared cli.ResolveAuthPrecedence resolver.
func credentialSourceForDecision(
	decision cli.AuthPrecedenceDecision,
	envToken, sessionFile string,
	store cli.SessionRecordStore,
	lock cli.SessionLock,
	oidc cli.OIDCClient,
	apiURL string,
	clock cli.Clock,
	now func() time.Time,
	homeDir func() (string, error),
) client.CredentialSource {
	switch decision.Kind {
	case cli.AuthExplicitCredentialFile, cli.AuthMountedCredential, cli.AuthEnvCredentialFile:
		return client.FileCredentialSource{Path: decision.CredentialFile}
	case cli.AuthEnvToken:
		return cli.StaticTokenCredentialSource{Token: envToken}
	default:
		return sessionCredentialSource{
			path:    sessionFile,
			homeDir: homeDir,
			inner: cli.SessionCredentialSource{
				Store:  store,
				Lock:   lock,
				OIDC:   oidc,
				APIURL: apiURL,
				Now:    now,
				Clock:  clock,
			},
		}
	}
}

// sessionCredentialSource enforces the restrictive session file mode and the
// owner-only session directory mode before delegating to the renewing version 2
// session credential source.
type sessionCredentialSource struct {
	inner   client.CredentialSource
	path    string
	homeDir func() (string, error)
}

var _ client.CredentialSource = sessionCredentialSource{}

// Credential returns the current human session credential.
func (source sessionCredentialSource) Credential(ctx context.Context) (client.Credential, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return client.Credential{}, fault.Wrap(fault.Unauthenticated, "human session read canceled", err)
	}
	if source.inner == nil || strings.TrimSpace(source.path) == "" {
		return client.Credential{}, fault.New(fault.Unauthenticated, "the human session store is not configured")
	}
	if err := checkSessionPermissions(source.path, source.homeDir); err != nil {
		return client.Credential{}, err
	}
	return source.inner.Credential(ctx)
}

// checkSessionPermissions enforces the restrictive session file mode and the
// owner-only session directory mode. When the session file is missing or
// unreadable, it includes an actionable remediation hint.
func checkSessionPermissions(path string, homeDir func() (string, error)) error {
	fileInfo, err := os.Lstat(path)
	if err != nil {
		hint := "run 'kodema login'"
		if homeDir != nil {
			if home, homeErr := homeDir(); homeErr == nil && strings.TrimSpace(home) != "" {
				envScript := filepath.Join(home, ".kodema", "instances", "default", "env.sh")
				if isRegularFile(envScript) {
					hint = "run 'kodema login' or 'source ~/.kodema/instances/default/env.sh'"
				}
			}
		}
		return fault.New(fault.Unauthenticated, fmt.Sprintf("the human session file is unreadable (%s)", hint))
	}
	if !fileInfo.Mode().IsRegular() {
		return fault.New(fault.Unauthenticated, "the human session file is not a regular file")
	}
	if fileInfo.Mode().Perm() != 0o600 {
		return fault.New(fault.Unauthenticated, "the human session file permissions are not 0600")
	}
	directoryInfo, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return fault.New(fault.Unauthenticated, "the human session directory is unreadable")
	}
	if !directoryInfo.IsDir() {
		return fault.New(fault.Unauthenticated, "the human session directory is not a directory")
	}
	if directoryInfo.Mode().Perm() != 0o700 {
		return fault.New(fault.Unauthenticated, "the human session directory permissions are not 0700")
	}
	return nil
}

// sessionLockFor returns the injected lock or the real cross-process lock bound
// to the session file. A path the lock refuses is reported on every Acquire
// instead of blocking the whole entrypoint.
func sessionLockFor(sessionFile string, injected cli.SessionLock) cli.SessionLock {
	if injected != nil {
		return injected
	}
	lock, err := sessionlock.NewSessionLock(sessionFile)
	if err != nil {
		return unavailableSessionLock{err: err}
	}
	return lock
}

// unavailableSessionLock reports a lock that could not be constructed.
type unavailableSessionLock struct {
	err error
}

var _ cli.SessionLock = unavailableSessionLock{}

// Acquire always refuses with the construction failure.
func (lock unavailableSessionLock) Acquire(context.Context) (func() error, error) {
	if lock.err == nil {
		return nil, errors.New("the session lock is unavailable")
	}
	return nil, lock.err
}

// boundedSessionLock bounds every Acquire that arrives without a deadline. The
// underlying flock has no maximum wait, so an unbounded caller would otherwise
// hang forever behind a live holder. A caller deadline is preserved unchanged.
type boundedSessionLock struct {
	lock    cli.SessionLock
	timeout time.Duration
}

var _ cli.SessionLock = (*boundedSessionLock)(nil)

// newBoundedSessionLock wraps one lock with the default or supplied bound.
func newBoundedSessionLock(lock cli.SessionLock, timeout time.Duration) cli.SessionLock {
	if timeout <= 0 {
		timeout = defaultSessionLockTimeout
	}
	return &boundedSessionLock{lock: lock, timeout: timeout}
}

// Acquire acquires the underlying lock under a deadline-bearing context.
func (bounded *boundedSessionLock) Acquire(ctx context.Context) (func() error, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if bounded == nil || bounded.lock == nil {
		return nil, errors.New("the session lock is not configured")
	}
	timeout := bounded.timeout
	if timeout <= 0 {
		timeout = defaultSessionLockTimeout
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return bounded.lock.Acquire(ctx)
	}
	boundedCtx, cancel := context.WithTimeout(ctx, timeout)
	release, err := bounded.lock.Acquire(boundedCtx)
	if err != nil {
		cancel()
		return nil, err
	}
	return func() error {
		defer cancel()
		if release == nil {
			return nil
		}
		return release()
	}, nil
}

// systemClock is the production time and cancellable sleep boundary.
type systemClock struct{}

// Now returns the wall clock.
func (systemClock) Now() time.Time { return time.Now() }

// Sleep waits for duration or the context, whichever comes first.
func (systemClock) Sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// newHTTPOIDCClientWithRootCAs builds the production OAuth/OIDC adapter with
// optional custom root CAs.
func newHTTPOIDCClientWithRootCAs(rootCAs *x509.CertPool) cli.OIDCClient {
	return &cli.HTTPOIDCClient{RoundTripper: newOIDCTransportWithRootCAs(rootCAs)}
}

// newVerifiedTransport clones the default HTTP transport, keeps certificate
// verification enabled (InsecureSkipVerify is never set), and optionally wires
// custom root CAs and a proxy function.
func newVerifiedTransport(rootCAs *x509.CertPool, proxy func(*http.Request) (*url.URL, error)) *http.Transport {
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	if proxy != nil {
		transport.Proxy = proxy
	}
	configuration := transport.TLSClientConfig
	if configuration == nil {
		configuration = &tls.Config{}
	} else {
		configuration = configuration.Clone()
	}
	// The adapter never disables certificate verification.
	configuration.InsecureSkipVerify = false
	if rootCAs != nil {
		configuration.RootCAs = rootCAs
	}
	transport.TLSClientConfig = configuration
	return transport
}

// newOIDCTransportWithRootCAs builds the OIDC transport with optional custom
// root CAs while always keeping certificate verification enabled.
func newOIDCTransportWithRootCAs(rootCAs *x509.CertPool) http.RoundTripper {
	return newVerifiedTransport(rootCAs, oidcProxy)
}

// newAPITransport clones the default HTTP transport for REST and MCP calls,
// wiring optional custom root CAs while never disabling certificate verification.
func newAPITransport(rootCAs *x509.CertPool) http.RoundTripper {
	return newVerifiedTransport(rootCAs, nil)
}

// oidcProxy never proxies a loopback or localhost request.
func oidcProxy(request *http.Request) (*url.URL, error) {
	if request == nil || request.URL == nil {
		return nil, nil
	}
	host := request.URL.Hostname()
	if host == "localhost" {
		return nil, nil
	}
	if address := net.ParseIP(host); address != nil && address.IsLoopback() {
		return nil, nil
	}
	return http.ProxyFromEnvironment(request)
}

// systemBrowser opens one authorization URL with the platform browser launcher.
// It never runs a shell and always passes the URL as exactly one argument.
type systemBrowser struct{}

var _ cli.BrowserOpener = systemBrowser{}

// Open starts the platform launcher without a shell and a non-nil environment.
func (systemBrowser) Open(ctx context.Context, target string) error {
	if err := validateBrowserTarget(target); err != nil {
		return err
	}
	name, argv := browserInvocation(runtime.GOOS, target)
	command := exec.CommandContext(ctx, name, argv...)
	command.Env = browserEnvironment()
	command.Stdout = io.Discard
	command.Stderr = io.Discard
	return command.Run()
}

// browserEnvironment returns the explicit, never-nil launcher environment.
func browserEnvironment() []string {
	environment := os.Environ()
	if environment == nil {
		environment = []string{}
	}
	return environment
}

// browserInvocation returns the platform launcher and its argv. The target URL
// is one argv element, never a shell command fragment.
func browserInvocation(goos, target string) (string, []string) {
	switch goos {
	case "darwin":
		return "open", []string{target}
	case "windows":
		return "rundll32", []string{"url.dll,FileProtocolHandler", target}
	default:
		return "xdg-open", []string{target}
	}
}

// validateBrowserTarget refuses anything but an absolute http(s) URL.
func validateBrowserTarget(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() || parsed.Host == "" || parsed.User != nil || parsed.Opaque != "" {
		return errors.New("the browser URL is not an absolute URL")
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
		return nil
	default:
		return errors.New("the browser URL scheme is not supported")
	}
}

type loadedConfig struct {
	config                cli.Config
	rootCAs               *x509.CertPool
	serverExplicit        bool
	explicitConfigProject bool
}

// loadConfig merges the configuration file with the explicit flags and
// environment values. Explicit flags and environment values win over the file.
// When no server is configured and a local default `kodema up` instance is
// alive under $HOME/.kodema/instances/default, its public URL, CA certificate
// and project are used as defaults unless overridden by flags or environment
// variables. A missing default file is not an error; an explicitly requested
// unreadable file, an unreadable/invalid --ca-file and an invalid configuration
// are usage refusals.
func loadConfig(flags *flag.FlagSet, configFile, serverURL, caFile, credentialFile, sessionFile, output, project string, trustedOrigins stringList, homeDir func() (string, error), stderr io.Writer) (loadedConfig, int) {
	explicitConfig := flagSet(flags, "config") || envSet("KODEMA_CONFIG")
	config := cli.Config{}
	explicitConfigProject := false
	if configPath := strings.TrimSpace(configFile); configPath != "" {
		data, err := os.ReadFile(configPath)
		switch {
		case err == nil:
			loaded, parseErr := cli.ParseConfig(data)
			if parseErr != nil {
				return loadedConfig{}, usage(stderr, parseErr.Error())
			}
			config = loaded
			explicitConfigProject = explicitConfig && strings.TrimSpace(loaded.Project) != ""
		case errors.Is(err, fs.ErrNotExist) && !explicitConfig:
			// No default configuration file is a normal workstation state.
		default:
			return loadedConfig{}, usage(stderr, fmt.Sprintf("config %q is unreadable", configPath))
		}
	}
	serverFlag := flagSet(flags, "server") || flagSet(flags, "server-url") || flagSet(flags, "url")
	if serverFlag || envSet("KODEMA_SERVER") || envSet("KODEMA_SERVER_URL") || envSet("KODEMA_URL") {
		// A saved Git origin belongs to the configured installation. Sourcing
		// another stack's env.sh must not bind its credentials to that origin.
		if strings.TrimSuffix(config.ServerURL, "/") != strings.TrimSuffix(serverURL, "/") {
			config.TrustedOrigins = nil
		}
		config.ServerURL = serverURL
	}
	caExplicit := flagSet(flags, "ca-file") || envSet("KODEMA_CA_FILE")
	if caExplicit {
		trimmedCA := strings.TrimSpace(caFile)
		if trimmedCA == "" && flagSet(flags, "ca-file") {
			return loadedConfig{}, usage(stderr, "--ca-file requires a path")
		}
		config.CAFile = trimmedCA
	}
	if flagSet(flags, "credential-file") || envSet("KODEMA_CREDENTIAL_FILE") {
		config.CredentialFile = credentialFile
	}
	sessionFlag := flagSet(flags, "session") || flagSet(flags, "session-file")
	sessionEnvVal := strings.TrimSpace(firstEnv("KODEMA_SESSION", "KODEMA_SESSION_FILE"))
	if sessionFlag || sessionEnvVal != "" {
		trimmedSession := strings.TrimSpace(sessionFile)
		if trimmedSession == "" && sessionFlag {
			return loadedConfig{}, usage(stderr, "--session requires a path")
		}
		config.SessionFile = trimmedSession
	}
	mounted := mountedCredentialPresent()
	if mounted {
		// A workload image may have workstation defaults baked into it. Use
		// the installation and identity supplied by the runtime unless the
		// caller explicitly selected other ones on the command line.
		if !serverFlag && os.Getenv("KODEMA_URL") != "" {
			config.ServerURL = os.Getenv("KODEMA_URL")
		}
		if !flagSet(flags, "credential-file") {
			config.CredentialFile = mountedCredentialFile
		}
	}
	if flagSet(flags, "output") || envSet("KODEMA_OUTPUT") {
		config.Output = cli.OutputFormat(output)
	}
	projectExplicit := flagSet(flags, "project") || strings.TrimSpace(os.Getenv("KODEMA_PROJECT")) != ""
	if projectExplicit {
		config.Project = project
		explicitConfigProject = false
	}
	serverExplicit := strings.TrimSpace(config.ServerURL) != ""
	if !mounted && !serverExplicit {
		if home, err := homeDir(); err == nil && strings.TrimSpace(home) != "" {
			if desc, ok := up.DiscoverDefaultInstance(home); ok {
				config.ServerURL = desc.PublicURL
				if !caExplicit && strings.TrimSpace(config.CAFile) == "" && isRegularFile(desc.CACertPath) {
					config.CAFile = desc.CACertPath
				}
				if !projectExplicit && strings.TrimSpace(config.Project) == "" && strings.TrimSpace(desc.ProjectID) != "" {
					config.Project = desc.ProjectID
				}
			}
		}
	}
	if config.Output == "" {
		config.Output = cli.OutputTable
	}
	if len(trustedOrigins) > 0 {
		// Generated Git helpers pass their exact scope. Do not widen it with
		// origins from the user's current configuration file.
		config.TrustedOrigins = trustedOrigins
	}
	var rootCAs *x509.CertPool
	if caPath := strings.TrimSpace(config.CAFile); caPath != "" {
		pool, err := loadCABundleFile(caPath)
		if err != nil {
			return loadedConfig{serverExplicit: serverExplicit}, usage(stderr, err.Error())
		}
		rootCAs = pool
	}
	return loadedConfig{
		config:                config,
		rootCAs:               rootCAs,
		serverExplicit:        serverExplicit,
		explicitConfigProject: explicitConfigProject,
	}, 0
}

// isGitCredentialArgs reports whether the positional arguments dispatch the
// Git credential helper (`kodema git credential ...`).
func isGitCredentialArgs(args []string) bool {
	return len(args) >= 2 && args[0] == "git" && args[1] == "credential"
}

// readSessionAPIURL returns the api_url stored in a readable version 2 session
// file, or "" when unavailable. It never returns or logs token material, and
// callers still enforce full session permission and discovery checks.
func readSessionAPIURL(sessionPath string) string {
	trimmed := strings.TrimSpace(sessionPath)
	if trimmed == "" {
		return ""
	}
	data, err := (userlandfs.FileSystem{}).ReadRegularFile(trimmed, cli.MaxSessionFileBytes+1)
	if err != nil {
		return ""
	}
	record, err := cli.ParseSessionRecord(data)
	if err != nil || record.Legacy() {
		return ""
	}
	return strings.TrimSpace(record.APIURL)
}

func isRegularFile(path string) bool {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return false
	}
	info, err := os.Stat(trimmed)
	return err == nil && info.Mode().IsRegular()
}

// mountedCredentialFile is where a container runtime mounts the execution
// credential. Inside a container action it is the credential of every
// command, with no flag: the toolbox authenticates as the execution. It is a
// variable so a test can point it at a temporary file.
var mountedCredentialFile = "/kodema/secrets/KODEMA_TOKEN"

// mountedCredentialPresent reports whether this process runs where a runtime
// mounted an execution credential.
func mountedCredentialPresent() bool {
	info, err := os.Stat(mountedCredentialFile)
	return err == nil && info.Mode().IsRegular()
}

// loadCABundleFile reads and validates one PEM CA certificate bundle file. It
// never includes file contents in a diagnostic.
func loadCABundleFile(path string) (*x509.CertPool, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("CA file %q is unreadable", path)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("CA file %q is a directory", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("CA file %q is unreadable", path)
	}
	pool, err := cli.ParseCABundle(data)
	if err != nil {
		return nil, fmt.Errorf("CA file %q is invalid: %w", path, err)
	}
	return pool, nil
}

// containsHelpArg reports whether args contains -h or --help before "--".
func containsHelpArg(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "--harness-arg" && i+1 < len(args) {
			i++
			continue
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
	}
	return false
}

// isHelpInvocation reports whether args asks for top-level or subcommand help
// (`help ...`, `<cmd> help ...`, or `-h` / `--help` before `--`). Help
// invocations never load config, touch session files, or emit auth precedence
// warnings.
func isHelpInvocation(args []string) bool {
	if len(args) == 0 {
		return false
	}
	if args[0] == "help" {
		return true
	}
	if len(args) >= 2 && args[1] == "help" {
		switch args[0] {
		case "thread", "execution", "pipeline", "repo", "repository", "project",
			"member", "membership", "secret", "kv", "service", "agent",
			"mcp", "git", "context", "docs", "harness", "sandbox", "output":
			return true
		}
	}
	return containsHelpArg(args)
}

// envTokenMatchesCredentialFile reports whether KODEMA_TOKEN and
// KODEMA_CREDENTIAL_FILE carry the exact same trimmed bearer token value.
// It performs a bounded regular-file read and constant-time comparison so
// sourcing a legacy env.sh that exported both does not emit a spurious
// shadowing warning, while never exposing token material.
func envTokenMatchesCredentialFile(envToken, credPath string) bool {
	token := strings.TrimSpace(envToken)
	path := strings.TrimSpace(credPath)
	if token == "" || path == "" {
		return false
	}
	data, err := (userlandfs.FileSystem{}).ReadRegularFile(path, api.MaxCredentialBytes+64)
	if err != nil {
		return false
	}
	fileToken := strings.TrimSpace(string(data))
	if fileToken == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(fileToken)) == 1
}

// stringList is a repeatable flag value.
type stringList []string

// String renders the collected values.
func (list *stringList) String() string { return strings.Join(*list, ",") }

// Set appends one value.
func (list *stringList) Set(value string) error {
	*list = append(*list, value)
	return nil
}

// usage writes one usage diagnostic and returns the usage exit code.
func usage(stderr io.Writer, message string) int {
	fmt.Fprintf(stderr, "usage error: %s\n", message)
	return 2
}

// flagSet reports whether one flag was set on the command line.
func flagSet(flags *flag.FlagSet, name string) bool {
	found := false
	flags.Visit(func(candidate *flag.Flag) {
		if candidate.Name == name {
			found = true
		}
	})
	return found
}

// envSet reports whether one environment variable is present.
func envSet(name string) bool {
	_, ok := os.LookupEnv(name)
	return ok
}

// envOr reads one environment value or returns its fallback.
func envOr(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

// firstEnv returns the first present environment value.
func firstEnv(names ...string) string {
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			return value
		}
	}
	return ""
}

// envDuration reads one duration environment value or returns its fallback.
func envDuration(name string, fallback time.Duration) time.Duration {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}

// defaultSessionFile returns the human-session path under the user config
// directory.
func defaultSessionFile() string {
	directory, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(directory, "kodema", "session.json")
}

// defaultConfigFile returns the client configuration path under the user
// config directory.
func defaultConfigFile() string {
	directory, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(directory, "kodema", "config.json")
}

// defaultContextFile returns the CLI active-project context path, honoring
// KODEMA_CONTEXT_FILE, KODEMA_CONFIG_DIR, XDG_CONFIG_HOME, an injected custom
// homeDir (when non-nil), and finally the user config directory alongside
// config.json and session.json.
func defaultContextFile(getenv func(string) string, customHomeDir func() (string, error)) string {
	if getenv == nil {
		getenv = os.Getenv
	}
	if v := strings.TrimSpace(getenv("KODEMA_CONTEXT_FILE")); v != "" {
		return v
	}
	if dir := strings.TrimSpace(getenv("KODEMA_CONFIG_DIR")); dir != "" {
		return filepath.Join(dir, "context.json")
	}
	if xdg := strings.TrimSpace(getenv("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(xdg, "kodema", "context.json")
	}
	if customHomeDir != nil {
		if home, err := customHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			return filepath.Join(strings.TrimSpace(home), ".config", "kodema", "context.json")
		}
		return ""
	}
	directory, err := os.UserConfigDir()
	if err != nil {
		return ""
	}
	return filepath.Join(directory, "kodema", "context.json")
}
