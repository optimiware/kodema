package cli

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	agentKindOpenCode             = "opencode"
	agentKindClaude               = "claude"
	agentKindCodex                = "codex"
	agentKindPi                   = "pi"
	defaultAgentKind              = agentKindOpenCode
	defaultAgentOpenCodeBin       = "opencode"
	defaultAgentReadyAttempts     = 50
	defaultAgentReadyInterval     = 200 * time.Millisecond
	defaultAgentCLIStartupChecks  = 5
	defaultAgentEarlyExitLogLines = 20
	maxAgentEarlyExitLogBytes     = 4096
	defaultAgentLogLines          = 100
	defaultAgentLogFollowInterval = 200 * time.Millisecond
	agentStateFileVersion         = 1
	maxAgentStateFileBytes        = 64 * 1024
)

// AgentProcessSpec describes one detached local agent child process to launch.
// Args must never contain credentials, passwords, or API keys.
type AgentProcessSpec struct {
	Name    string
	Binary  string
	Args    []string
	Env     []string
	WorkDir string
	LogPath string
}

// AgentRuntime is the injectable OS process and network collaborator for
// `kodema agent up/status/logs/down`. Nil fields fall back to the real local
// OS implementation.
type AgentRuntime struct {
	LookPath           func(file string) (string, error)
	AllocLoopbackPort  func() (int, error)
	EnsureDir          func(path string) error
	StartProcess       func(ctx context.Context, spec AgentProcessSpec) (int, error)
	ProcessAlive       func(pid int, expectedMarker string) bool
	StopProcess        func(ctx context.Context, pid int, expectedMarker string) error
	CheckOpenCodeReady func(ctx context.Context, baseURL, password string) error
	CheckProxyReady    func(ctx context.Context, addr string) error
	ReadLog            func(path string) ([]byte, error)
	ReadyAttempts      int
	ReadyInterval      time.Duration
	StartupChecks      int
}

// agentState is the non-secret runtime metadata persisted at
// <agents-root>/<name>/state.json (mode 0600). It NEVER contains tokens,
// passwords, or proxy API keys.
type agentState struct {
	Version        int        `json:"version"`
	Name           string     `json:"name"`
	Kind           string     `json:"kind"`
	TenantID       string     `json:"tenant_id"`
	ProjectID      string     `json:"project_id"`
	Repo           string     `json:"repo"`
	Model          string     `json:"model,omitempty"`
	Agent          string     `json:"agent,omitempty"`
	Provider       string     `json:"provider,omitempty"`
	HarnessBin     string     `json:"harness_bin,omitempty"`
	HarnessArgs    []string   `json:"harness_args,omitempty"`
	MaxConcurrency int        `json:"max_concurrency,omitempty"`
	ServerURL      string     `json:"server_url"`
	GitURL         string     `json:"git_url"`
	StateDir       string     `json:"state_dir"`
	OpenCodeURL    string     `json:"opencode_url,omitempty"`
	OpenCodePort   int        `json:"opencode_port,omitempty"`
	ProxyAddr      string     `json:"proxy_addr,omitempty"`
	ProxyPort      int        `json:"proxy_port,omitempty"`
	OpenCodePID    int        `json:"opencode_pid,omitempty"`
	ServicePID     int        `json:"service_pid"`
	OpenCodeLog    string     `json:"opencode_log,omitempty"`
	ServiceLog     string     `json:"service_log"`
	StartedAt      time.Time  `json:"started_at"`
	StoppedAt      *time.Time `json:"stopped_at,omitempty"`
}

type agentStatusView struct {
	Service        string     `json:"service"`
	Kind           string     `json:"kind"`
	TenantID       string     `json:"tenant_id,omitempty"`
	Project        string     `json:"project"`
	Repo           string     `json:"repo"`
	Model          string     `json:"model,omitempty"`
	Agent          string     `json:"agent,omitempty"`
	Provider       string     `json:"provider,omitempty"`
	HarnessBin     string     `json:"harness_bin,omitempty"`
	MaxConcurrency int        `json:"max_concurrency,omitempty"`
	Status         string     `json:"status"`
	AlreadyRunning bool       `json:"already_running,omitempty"`
	ServiceCreated bool       `json:"service_created,omitempty"`
	OpenCodeAlive  *bool      `json:"opencode_alive,omitempty"`
	ServiceAlive   bool       `json:"service_alive"`
	OpenCodePID    int        `json:"opencode_pid,omitempty"`
	ServicePID     int        `json:"service_pid,omitempty"`
	OpenCodeURL    string     `json:"opencode_url,omitempty"`
	ProxyAddr      string     `json:"proxy_addr,omitempty"`
	StateDir       string     `json:"state_dir,omitempty"`
	OpenCodeLog    string     `json:"opencode_log,omitempty"`
	ServiceLog     string     `json:"service_log,omitempty"`
	StartedAt      time.Time  `json:"started_at,omitempty"`
	StoppedAt      *time.Time `json:"stopped_at,omitempty"`
	Warnings       []string   `json:"warnings,omitempty"`
}

type agentListStatusView struct {
	Agents []agentStatusView `json:"agents"`
}

type agentDownView struct {
	Service         string `json:"service"`
	Kind            string `json:"kind,omitempty"`
	Project         string `json:"project,omitempty"`
	Status          string `json:"status"`
	AlreadyStopped  bool   `json:"already_stopped,omitempty"`
	OpenCodeStopped bool   `json:"opencode_stopped,omitempty"`
	ServiceStopped  bool   `json:"service_stopped,omitempty"`
}

// runAgent dispatches `kodema agent <up|status|logs|down>`.
func runAgent(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "agent requires a subcommand (up|status|logs|down)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"agent"}, args[1:]...))
	}
	switch args[0] {
	case "up":
		return runAgentUp(ctx, config, args[1:], ports, deps)
	case "status":
		return runAgentStatus(ctx, config, args[1:], ports, deps)
	case "logs":
		return runAgentLogs(ctx, config, args[1:], ports, deps)
	case "down":
		return runAgentDown(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown agent subcommand %q (expected up|status|logs|down)", args[0]))
	}
}

func resolveAgentRuntime(ports Ports, deps CommandDeps) AgentRuntime {
	var rt AgentRuntime
	if deps.Agent != nil {
		rt = *deps.Agent
	}
	if rt.LookPath == nil {
		rt.LookPath = exec.LookPath
	}
	if rt.AllocLoopbackPort == nil {
		rt.AllocLoopbackPort = allocLoopbackTCPPort
	}
	if rt.EnsureDir == nil {
		rt.EnsureDir = ensurePrivateAgentDir
	}
	if rt.StartProcess == nil {
		rt.StartProcess = startDetachedAgentProcess
	}
	if rt.ProcessAlive == nil {
		rt.ProcessAlive = agentProcessAlive
	}
	if rt.StopProcess == nil {
		rt.StopProcess = stopAgentProcess
	}
	if rt.CheckOpenCodeReady == nil {
		rt.CheckOpenCodeReady = checkOpenCodeServeReady
	}
	if rt.CheckProxyReady == nil {
		rt.CheckProxyReady = checkAgentProxyReady
	}
	if rt.ReadLog == nil {
		rt.ReadLog = func(path string) ([]byte, error) {
			if ports.Files != nil {
				return ports.Files.ReadFile(path)
			}
			return os.ReadFile(path)
		}
	}
	if rt.ReadyAttempts <= 0 {
		rt.ReadyAttempts = defaultAgentReadyAttempts
	}
	if rt.ReadyInterval <= 0 {
		rt.ReadyInterval = defaultAgentReadyInterval
	}
	if rt.StartupChecks <= 0 {
		rt.StartupChecks = defaultAgentCLIStartupChecks
	}
	return rt
}

func resolveAgentRootDir(explicitStateDir string, deps CommandDeps) (string, error) {
	var raw string
	switch {
	case strings.TrimSpace(explicitStateDir) != "":
		raw = filepath.Clean(strings.TrimSpace(explicitStateDir))
	default:
		env := resolveEnv(deps)
		if v := strings.TrimSpace(env("KODEMA_AGENT_STATE_DIR")); v != "" {
			raw = filepath.Clean(v)
		} else if v := strings.TrimSpace(env("KODEMA_STATE_DIR")); v != "" {
			raw = filepath.Join(filepath.Clean(v), "agents")
		} else if v := strings.TrimSpace(env("XDG_STATE_HOME")); v != "" {
			raw = filepath.Join(filepath.Clean(v), "kodema", "agents")
		} else if deps.HomeDir != nil {
			home, err := deps.HomeDir()
			if err != nil || strings.TrimSpace(home) == "" {
				return "", errors.New("cannot determine local agent state directory (set KODEMA_STATE_DIR or XDG_STATE_HOME)")
			}
			raw = filepath.Join(filepath.Clean(home), ".local", "state", "kodema", "agents")
		} else if home := strings.TrimSpace(env("HOME")); home != "" {
			raw = filepath.Join(filepath.Clean(home), ".local", "state", "kodema", "agents")
		} else if home, err := os.UserHomeDir(); err == nil && strings.TrimSpace(home) != "" {
			raw = filepath.Join(filepath.Clean(home), ".local", "state", "kodema", "agents")
		} else {
			return "", errors.New("cannot determine local agent state directory (set KODEMA_STATE_DIR or XDG_STATE_HOME)")
		}
	}
	abs, err := filepath.Abs(raw)
	if err != nil {
		return "", fmt.Errorf("resolve local agent state directory %q: %w", raw, err)
	}
	return abs, nil
}

func resolveAbsBinaryPath(bin string) (string, error) {
	trimmed := strings.TrimSpace(bin)
	if trimmed == "" || filepath.IsAbs(trimmed) {
		return trimmed, nil
	}
	if strings.ContainsRune(trimmed, filepath.Separator) || strings.ContainsRune(trimmed, '/') || strings.HasPrefix(trimmed, ".") {
		abs, err := filepath.Abs(trimmed)
		if err != nil {
			return "", fmt.Errorf("resolve binary path %q: %w", trimmed, err)
		}
		return abs, nil
	}
	return trimmed, nil
}

func validTenantID(tenantID string) bool {
	trimmed := strings.TrimSpace(tenantID)
	if trimmed == "" {
		return false
	}
	return (api.TenantCreateRequest{TenantID: trimmed, Name: "tenant"}).Validate() == nil
}

func normalizeAgentKind(raw string) string {
	k := strings.ToLower(strings.TrimSpace(raw))
	if k == "" {
		return defaultAgentKind
	}
	return k
}

func isValidAgentKind(kind string) bool {
	switch kind {
	case agentKindOpenCode, agentKindClaude, agentKindCodex, agentKindPi:
		return true
	default:
		return false
	}
}

func isCLIAgentKind(kind string) bool {
	switch kind {
	case agentKindClaude, agentKindCodex, agentKindPi:
		return true
	default:
		return false
	}
}

func effectiveAgentKind(st agentState) string {
	return normalizeAgentKind(st.Kind)
}

func defaultHarnessBinForKind(kind string) string {
	switch kind {
	case agentKindClaude, agentKindCodex, agentKindPi:
		return kind
	default:
		return defaultAgentOpenCodeBin
	}
}

func defaultAgentServiceName(kind, projectID string) string {
	return normalizeAgentKind(kind) + "-" + projectID
}

func validateAgentName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return errors.New("agent name is empty")
	}
	if err := (api.ServiceEnableRequest{ServiceID: trimmed}).Validate(); err != nil {
		return fmt.Errorf("agent service name %q is invalid: %s", trimmed, publicMessage(err))
	}
	return nil
}

func validateAgentRepo(repo string) error {
	trimmed := strings.TrimSpace(repo)
	if !api.ValidRepositoryName(trimmed) {
		return fmt.Errorf("repository %q is invalid", repo)
	}
	if trimmed == "admin" || strings.HasPrefix(trimmed, "admin/") {
		return fmt.Errorf("repository %q is reserved", repo)
	}
	return nil
}

func validateAgentModel(model string) error {
	for i := 0; i < len(model); i++ {
		if model[i] < 0x20 || model[i] == 0x7f {
			return fmt.Errorf("model %q contains invalid control characters", model)
		}
	}
	return nil
}

func validateAgentCLIFlagValue(label, value string) error {
	if value == "" {
		return nil
	}
	if strings.HasPrefix(value, "-") {
		return fmt.Errorf("%s %q must not start with '-'", label, value)
	}
	for _, r := range value {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%s %q contains invalid whitespace or control characters", label, value)
		}
	}
	return nil
}

func validateAgentHarnessBin(bin string) error {
	if strings.ContainsAny(bin, "\x00\r\n") {
		return fmt.Errorf("harness binary path %q contains invalid control characters", bin)
	}
	return nil
}

func validateAgentHarnessArgs(args []string) error {
	for _, arg := range args {
		if strings.ContainsRune(arg, '\x00') {
			return errors.New("--harness-arg must not contain NUL bytes")
		}
	}
	return nil
}

func parseAgentPortFlag(raw, flagName string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil
	}
	port, err := strconv.Atoi(trimmed)
	if err != nil || port < 1024 || port > 65535 {
		return 0, fmt.Errorf("%s %q must be an integer TCP port between 1024 and 65535", flagName, raw)
	}
	return port, nil
}

func validateAgentGitURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("git URL is empty")
	}
	if strings.HasPrefix(trimmed, "-") {
		return "", fmt.Errorf("git URL %q must not start with '-'", trimmed)
	}
	for i := 0; i < len(trimmed); i++ {
		if trimmed[i] < 0x20 || trimmed[i] == 0x7f {
			return "", fmt.Errorf("git URL contains control characters")
		}
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid git URL %q: %w", trimmed, err)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "ssh":
		if parsed.Host == "" {
			return "", fmt.Errorf("git URL %q requires a host", trimmed)
		}
	case "file":
		if parsed.Path == "" {
			return "", fmt.Errorf("git URL %q requires a path", trimmed)
		}
	default:
		return "", fmt.Errorf("git URL %q has unsupported scheme %q", trimmed, parsed.Scheme)
	}
	if parsed.User != nil {
		return "", errors.New("git URL must not embed credentials")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("git URL must not include a query or fragment")
	}
	return strings.TrimRight(trimmed, "/"), nil
}

func allocLoopbackTCPPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("allocate loopback TCP port: %w", err)
	}
	defer func() { _ = ln.Close() }()
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || addr.IP == nil || !addr.IP.IsLoopback() || addr.Port <= 0 {
		return 0, fmt.Errorf("unexpected loopback listener address %q", ln.Addr().String())
	}
	return addr.Port, nil
}

func generateRandomHex(random io.Reader, numBytes int) (string, error) {
	if random == nil {
		random = cryptorand.Reader
	}
	buf := make([]byte, numBytes)
	if _, err := io.ReadFull(random, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func checkOpenCodeServeReady(ctx context.Context, baseURL, password string) error {
	target := strings.TrimRight(baseURL, "/") + "/api/info"
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	if password != "" {
		req.SetBasicAuth("opencode", password)
	}
	var rt http.RoundTripper
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.Proxy = nil
		rt = cloned
	} else {
		rt = &http.Transport{Proxy: nil}
	}
	client := &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("opencode health returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return err
	}
	var info struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(body, &info); err != nil {
		return fmt.Errorf("opencode health returned non-JSON body: %w", err)
	}
	if strings.TrimSpace(info.Version) == "" {
		return errors.New("opencode health response missing version")
	}
	return nil
}

// checkAgentProxyReady verifies that the loopback LLM attribution proxy is
// serving HTTP on addr by probing GET /llm/probe without credentials and
// confirming the proxy's JSON 401 unauthenticated response (preventing an
// unrelated TCP/HTTP listener on the port from spoofing readiness).
func checkAgentProxyReady(ctx context.Context, addr string) error {
	target := "http://" + strings.TrimSpace(addr) + "/llm/probe"
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	var rt http.RoundTripper
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		cloned := base.Clone()
		cloned.Proxy = nil
		rt = cloned
	} else {
		rt = &http.Transport{Proxy: nil}
	}
	httpClient := &http.Client{
		Transport: rt,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusUnauthorized {
		return fmt.Errorf("LLM proxy probe returned HTTP %d (expected 401 unauthenticated)", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return err
	}
	var pubErr api.Error
	if err := json.Unmarshal(body, &pubErr); err != nil {
		return fmt.Errorf("LLM proxy probe returned non-JSON body: %w", err)
	}
	if pubErr.Code != api.CodeUnauthenticated {
		return fmt.Errorf("LLM proxy probe returned error code %q (expected %q)", pubErr.Code, api.CodeUnauthenticated)
	}
	return nil
}

type agentOpenCodeConfigDoc struct {
	Schema    string                              `json:"$schema"`
	Model     string                              `json:"model,omitempty"`
	Providers map[string]agentOpenCodeProviderDoc `json:"providers"`
}

type agentOpenCodeProviderDoc struct {
	Settings agentOpenCodeProviderSettings `json:"settings"`
	Headers  map[string]string             `json:"headers,omitempty"`
}

type agentOpenCodeProviderSettings struct {
	BaseURL string `json:"baseURL"`
	APIKey  string `json:"apiKey"`
}

// buildAgentOpenCodeConfig generates the OpenCode v2 `opencode.json` routed
// strictly through the local loopback LLM attribution proxy on 127.0.0.1.
// Secrets are referenced solely via `{env:KODEMA_OPENCODE_LLM_PROXY_API_KEY}`,
// never embedded as plaintext.
func buildAgentOpenCodeConfig(proxyAddr, model string) ([]byte, error) {
	origin := "http://" + proxyAddr
	const envKeyRef = "{env:KODEMA_OPENCODE_LLM_PROXY_API_KEY}"

	providers := map[string]agentOpenCodeProviderDoc{
		"opencode": {
			Settings: agentOpenCodeProviderSettings{
				BaseURL: origin + "/llm/opencode/v1",
				APIKey:  envKeyRef,
			},
			Headers: map[string]string{
				"Authorization": "Bearer " + envKeyRef,
			},
		},
		"openai": {
			Settings: agentOpenCodeProviderSettings{
				BaseURL: origin + "/llm/openai/v1",
				APIKey:  envKeyRef,
			},
			Headers: map[string]string{
				"Authorization": "Bearer " + envKeyRef,
			},
		},
		"anthropic": {
			Settings: agentOpenCodeProviderSettings{
				BaseURL: origin + "/llm/anthropic/v1",
				APIKey:  envKeyRef,
			},
			Headers: map[string]string{
				"x-api-key": envKeyRef,
			},
		},
	}

	var rootModel string
	trimmedModel := strings.TrimSpace(model)
	if trimmedModel != "" {
		// OpenCode v2 honors #variant on the session model API (passed via
		// `kodema services --model`), not on top-level `model` in opencode.json.
		baseModel, _, _ := strings.Cut(trimmedModel, "#")
		rootModel = strings.TrimSpace(baseModel)
		if providerSlug, rest, ok := strings.Cut(rootModel, "/"); ok && rest != "" {
			slug := strings.ToLower(strings.TrimSpace(providerSlug))
			if isValidAgentProviderSlug(slug) {
				if _, exists := providers[slug]; !exists {
					providers[slug] = agentOpenCodeProviderDoc{
						Settings: agentOpenCodeProviderSettings{
							BaseURL: origin + "/llm/" + slug + "/v1",
							APIKey:  envKeyRef,
						},
						Headers: map[string]string{
							"Authorization": "Bearer " + envKeyRef,
						},
					}
				}
			}
		}
	}

	doc := agentOpenCodeConfigDoc{
		Schema:    "https://opencode.ai/config.json",
		Model:     rootModel,
		Providers: providers,
	}
	encoded, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(encoded, '\n'), nil
}

func isValidAgentProviderSlug(slug string) bool {
	if slug == "" || len(slug) > 64 {
		return false
	}
	for i := 0; i < len(slug); i++ {
		c := slug[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func collectAgentParentEnv(deps CommandDeps) []string {
	if deps.Environ != nil {
		return deps.Environ()
	}
	return os.Environ()
}

func extractAgentModelProviderSlug(model string) string {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return ""
	}
	baseModel, _, _ := strings.Cut(trimmed, "#")
	providerSlug, rest, ok := strings.Cut(strings.TrimSpace(baseModel), "/")
	if !ok || strings.TrimSpace(rest) == "" {
		return ""
	}
	slug := strings.ToLower(strings.TrimSpace(providerSlug))
	if !isValidAgentProviderSlug(slug) {
		return ""
	}
	return slug
}

var openCodeStrippedEnvPrefixes = []string{
	"KODEMA_",
	"OPENAI_",
	"ANTHROPIC_",
	"OPENROUTER_",
	"GEMINI_",
	"GOOGLE_GENERATIVE_AI_",
	"GOOGLE_",
	"XAI_",
	"GROQ_",
	"MISTRAL_",
	"DEEPSEEK_",
	"TOGETHER_",
	"FIREWORKS_",
	"AZURE_OPENAI_",
}

func customProviderStrippedEnvKeys(model string) map[string]struct{} {
	slug := extractAgentModelProviderSlug(model)
	if slug == "" {
		return nil
	}
	keys := make(map[string]struct{}, 6)
	upper := strings.ToUpper(slug)
	underscored := strings.ReplaceAll(upper, "-", "_")
	for _, prefix := range []string{upper, underscored} {
		keys[prefix+"_API_KEY"] = struct{}{}
		keys[prefix+"_BASE_URL"] = struct{}{}
		keys[prefix+"_AUTH_TOKEN"] = struct{}{}
	}
	return keys
}

func shouldStripOpenCodeEnvKey(key string, customKeys map[string]struct{}) bool {
	switch key {
	case "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME",
		"OPENCODE_PASSWORD", "OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR",
		"OPENCODE_CONFIG_CONTENT", "OPENCODE_API_KEY", "OPENCODE_BASE_URL":
		return true
	}
	for _, prefix := range openCodeStrippedEnvPrefixes {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	if _, ok := customKeys[key]; ok {
		return true
	}
	return false
}

func buildOpenCodeServeEnv(parentEnv []string, xdgConfig, xdgData, xdgState, xdgCache, password, proxyKey, model string) []string {
	customKeys := customProviderStrippedEnvKeys(model)
	filtered := make([]string, 0, len(parentEnv)+6)
	for _, entry := range parentEnv {
		key, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if shouldStripOpenCodeEnvKey(key, customKeys) {
			continue
		}
		filtered = append(filtered, entry)
	}
	filtered = append(filtered,
		"XDG_CONFIG_HOME="+xdgConfig,
		"XDG_DATA_HOME="+xdgData,
		"XDG_STATE_HOME="+xdgState,
		"XDG_CACHE_HOME="+xdgCache,
		"OPENCODE_PASSWORD="+password,
		"KODEMA_OPENCODE_LLM_PROXY_API_KEY="+proxyKey,
	)
	return filtered
}

func shouldStripAgentServiceEnvKey(key string) bool {
	switch key {
	case "OPENCODE_PASSWORD",
		"KODEMA_CA_FILE", "KODEMA_CREDENTIAL_FILE", "KODEMA_BASE_URL",
		"KODEMA_URL", "KODEMA_SERVER", "KODEMA_SERVER_URL",
		"KODEMA_TOKEN", "KODEMA_SESSION", "KODEMA_SESSION_FILE",
		"KODEMA_GIT_URL", "KODEMA_PROJECT", "KODEMA_DEFAULT_PROJECT", "KODEMA_TENANT":
		return true
	}
	for _, prefix := range []string{"KODEMA_SERVICE_", "KODEMA_OPENCODE_", "KODEMA_HARNESS_", "KODEMA_EMAIL_"} {
		if strings.HasPrefix(key, prefix) {
			return true
		}
	}
	return false
}

func buildAgentServiceEnv(parentEnv []string, proxyKey string) []string {
	filtered := make([]string, 0, len(parentEnv)+1)
	for _, entry := range parentEnv {
		key, _, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		if shouldStripAgentServiceEnvKey(key) {
			continue
		}
		filtered = append(filtered, entry)
	}
	if proxyKey != "" {
		filtered = append(filtered, "KODEMA_OPENCODE_LLM_PROXY_API_KEY="+proxyKey)
	}
	return filtered
}

func agentStatePath(agentsRoot, name string) string {
	return filepath.Join(agentsRoot, name, "state.json")
}

func readAgentState(files FileSystem, path string) (agentState, bool, error) {
	if files == nil {
		return agentState{}, false, errors.New("no filesystem is configured")
	}
	data, err := files.ReadRegularFile(path, maxAgentStateFileBytes+1)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return agentState{}, false, nil
		}
		return agentState{}, false, err
	}
	if int64(len(data)) > maxAgentStateFileBytes {
		return agentState{}, false, fmt.Errorf("agent state file %q exceeds maximum size", path)
	}
	var st agentState
	if err := json.Unmarshal(data, &st); err != nil {
		return agentState{}, false, fmt.Errorf("parse agent state %q: %w", path, err)
	}
	return st, true, nil
}

func writeAgentState(files FileSystem, path string, st agentState) error {
	if files == nil {
		return errors.New("no filesystem is configured")
	}
	encoded, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("encode agent state: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := files.ReplaceFile(path, encoded, 0o600); err != nil {
		return fmt.Errorf("write agent state %q: %w", path, err)
	}
	return nil
}

func opencodeProcessMarker(port int) string {
	if port > 0 {
		return fmt.Sprintf("--hostname 127.0.0.1 --port %d", port)
	}
	return "opencode serve"
}

func serviceProcessMarker(kind, serviceID string) string {
	k := normalizeAgentKind(kind)
	if serviceID != "" {
		return fmt.Sprintf("--kind %s --service %s", k, serviceID)
	}
	return fmt.Sprintf("services --kind %s", k)
}

func evaluateAgentStatus(st agentState, rt AgentRuntime) agentStatusView {
	kind := effectiveAgentKind(st)
	serviceAlive := st.ServicePID > 0 && rt.ProcessAlive(st.ServicePID, serviceProcessMarker(kind, st.Name))
	var (
		opencodeAlive bool
		opencodePtr   *bool
		status        = "stopped"
	)
	if kind == agentKindOpenCode {
		opencodeAlive = st.OpenCodePID > 0 && rt.ProcessAlive(st.OpenCodePID, opencodeProcessMarker(st.OpenCodePort))
		opencodePtr = &opencodeAlive
		switch {
		case opencodeAlive && serviceAlive:
			status = "running"
		case opencodeAlive || serviceAlive:
			status = "degraded"
		}
	} else if serviceAlive {
		status = "running"
	}
	view := agentStatusView{
		Service:        st.Name,
		Kind:           kind,
		TenantID:       st.TenantID,
		Project:        st.ProjectID,
		Repo:           st.Repo,
		Model:          st.Model,
		Agent:          st.Agent,
		Provider:       st.Provider,
		HarnessBin:     st.HarnessBin,
		MaxConcurrency: st.MaxConcurrency,
		Status:         status,
		OpenCodeAlive:  opencodePtr,
		ServiceAlive:   serviceAlive,
		OpenCodeURL:    st.OpenCodeURL,
		ProxyAddr:      st.ProxyAddr,
		StateDir:       st.StateDir,
		OpenCodeLog:    st.OpenCodeLog,
		ServiceLog:     st.ServiceLog,
		StartedAt:      st.StartedAt,
		StoppedAt:      st.StoppedAt,
	}
	if opencodeAlive {
		view.OpenCodePID = st.OpenCodePID
	}
	if serviceAlive {
		view.ServicePID = st.ServicePID
	}
	return view
}

func fetchCallerTenantID(ctx context.Context, ports Ports) (string, error) {
	inv := api.Invocation{
		Operation: "principal.whoami",
		Request:   api.Request{Input: json.RawMessage(`{}`)},
	}
	if err := inv.Validate(); err != nil {
		return "", err
	}
	res, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		return "", err
	}
	var whoami struct {
		TenantID string `json:"tenant_id"`
		Scope    *struct {
			TenantID string `json:"tenant_id"`
		} `json:"scope"`
	}
	if err := json.Unmarshal(res.Body, &whoami); err != nil {
		return "", fmt.Errorf("principal.whoami returned an unreadable response: %w", err)
	}
	tenantID := strings.TrimSpace(whoami.TenantID)
	if tenantID == "" && whoami.Scope != nil {
		tenantID = strings.TrimSpace(whoami.Scope.TenantID)
	}
	if tenantID == "" {
		return "", errors.New("principal.whoami returned no tenant_id; pass --tenant <id>")
	}
	return tenantID, nil
}

func diagnoseExistingAgentServiceCapability(projectID string, svc api.ServiceSummaryView) string {
	if slices.Contains(svc.Capabilities, api.ServiceCapabilityAgent) {
		return ""
	}
	return fmt.Sprintf("existing service %q in project %q is missing the %q capability; conversational @%s invocations will be refused until granted (run 'kodema service update %s --project %s --capability %s' to grant it while preserving existing roles)",
		svc.ServiceID, projectID, api.ServiceCapabilityAgent, svc.ServiceID, svc.ServiceID, projectID, api.ServiceCapabilityAgent)
}

func ensureProjectAgentService(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	projectID, serviceID, kind string,
) (version uint64, created bool, warnings []string, err error) {
	services, _, _, err := fetchAllServices(ctx, ports, projectID)
	if err != nil {
		return 0, false, nil, err
	}
	for _, svc := range services {
		if svc.ServiceID == serviceID {
			if svc.State != "" && svc.State != "enabled" {
				return 0, false, nil, fmt.Errorf("service %q in project %q is %s; run 'kodema service enable %s --project %s' first",
					serviceID, projectID, svc.State, serviceID, projectID)
			}
			if svc.Version == 0 {
				return 0, false, nil, fmt.Errorf("service %q returned no version", serviceID)
			}
			if warn := diagnoseExistingAgentServiceCapability(projectID, svc); warn != "" {
				warnings = append(warnings, warn)
			}
			return svc.Version, false, warnings, nil
		}
	}

	// Create the project-scoped harness service with minimal privileges
	// (roles: []) and explicit "agent" capability so conversational mentions
	// are admitted without granting admin/engineer roles.
	req := api.ServiceCreateRequest{
		ProjectID:    projectID,
		ServiceID:    serviceID,
		Roles:        []string{},
		Capabilities: []string{api.ServiceCapabilityAgent},
	}
	if err := req.Validate(); err != nil {
		return 0, false, nil, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return 0, false, nil, err
	}
	key, err := makeIdempotencyKey("", "service.create", deps.Login.Random)
	if err != nil {
		return 0, false, nil, err
	}
	inv := api.Invocation{
		Operation: "service.create",
		Request: api.Request{
			Input:          input,
			IdempotencyKey: key,
		},
	}
	if err := inv.Validate(); err != nil {
		return 0, false, nil, err
	}
	res, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		if isVersionConflictError(err) {
			// Distinguish a concurrent creation in the same project from a
			// cross-project service_id collision.
			refetched, _, _, listErr := fetchAllServices(ctx, ports, projectID)
			if listErr == nil {
				for _, svc := range refetched {
					if svc.ServiceID == serviceID {
						if svc.State != "" && svc.State != "enabled" {
							return 0, false, nil, fmt.Errorf("service %q in project %q is %s; run 'kodema service enable %s --project %s' first",
								serviceID, projectID, svc.State, serviceID, projectID)
						}
						if svc.Version > 0 {
							if warn := diagnoseExistingAgentServiceCapability(projectID, svc); warn != "" {
								warnings = append(warnings, warn)
							}
							return svc.Version, false, warnings, nil
						}
					}
				}
			}
			return 0, false, nil, &hintedError{
				err:  fmt.Errorf("service %q already exists in another scope: %w", serviceID, err),
				hint: fmt.Sprintf("choose a distinct agent name (for example 'kodema agent up %s')", defaultAgentServiceName(kind, projectID)),
			}
		}
		return 0, false, nil, err
	}
	var out api.ServiceCreateResult
	if err := json.Unmarshal(res.Body, &out); err != nil || out.Version == 0 {
		return 0, false, nil, fmt.Errorf("service.create returned an unreadable response")
	}
	return out.Version, true, nil, nil
}

type privateFileReader interface {
	ReadPrivateFile(name string, limit int64) ([]byte, error)
}

type logReaderFrom interface {
	ReadFileFrom(name string, offset int64) ([]byte, int64, error)
}

func isForbiddenError(err error) bool {
	if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeForbidden {
		return true
	}
	class, ok := fault.ClassOf(err)
	return ok && class == fault.Forbidden
}

func readReusableAgentServiceToken(files FileSystem, tokenPath string) (string, bool) {
	if files == nil || strings.TrimSpace(tokenPath) == "" {
		return "", false
	}
	const maxTokenBytes = api.MaxCredentialBytes + 64
	var (
		data []byte
		err  error
	)
	if pr, ok := files.(privateFileReader); ok {
		data, err = pr.ReadPrivateFile(tokenPath, maxTokenBytes+1)
	} else {
		data, err = files.ReadRegularFile(tokenPath, maxTokenBytes+1)
	}
	if err != nil || int64(len(data)) > maxTokenBytes {
		return "", false
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" || !strings.HasPrefix(tok, "kodsvc.") || strings.ContainsAny(tok, "\r\n\t ") {
		return "", false
	}
	return tok, true
}

func issueOrRotateAgentServiceCredential(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	projectID string,
	serviceID string,
	expectedVersion uint64,
	ttlSeconds int,
	explicitTTL bool,
	tokenPath string,
) (string, error) {
	req := api.ServiceCredentialIssueRequest{
		ServiceID:  serviceID,
		TTLSeconds: ttlSeconds,
	}
	if err := req.Validate(); err != nil {
		return "", err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	invoke := func(operation string) (api.Result, error) {
		key, err := makeIdempotencyKey("", operation, deps.Login.Random)
		if err != nil {
			return api.Result{}, err
		}
		ver := expectedVersion
		inv := api.Invocation{
			Operation: operation,
			Request: api.Request{
				Input:           input,
				ExpectedVersion: &ver,
				IdempotencyKey:  key,
			},
		}
		if err := inv.Validate(); err != nil {
			return api.Result{}, err
		}
		return ports.Client.Invoke(ctx, inv)
	}
	res, err := invoke("service.credential.issue")
	if err != nil && isCredentialAlreadyPresent(err) {
		res, err = invoke("service.credential.rotate")
		if err != nil && isForbiddenError(err) {
			if !explicitTTL {
				if existingToken, ok := readReusableAgentServiceToken(ports.Files, tokenPath); ok {
					return existingToken, nil
				}
			}
			hint := fmt.Sprintf("ask a project admin to rotate or revoke service %q ('kodema service credential revoke %s --project %s'), wait for the existing credential to expire, or start an agent with a distinct name",
				serviceID, serviceID, projectID)
			if explicitTTL {
				hint = fmt.Sprintf("omit --ttl to reuse an existing local service.token if present, ask a project admin to rotate or revoke service %q ('kodema service credential rotate %s --project %s'), wait for expiry, or use a distinct agent name",
					serviceID, serviceID, projectID)
			}
			return "", &hintedError{
				err:  fmt.Errorf("service %q already has an active credential and rotation requires project admin permissions: %w", serviceID, err),
				hint: hint,
			}
		}
	}
	if err != nil {
		return "", err
	}
	var issued api.ServiceCredentialIssueResult
	if err := json.Unmarshal(res.Body, &issued); err != nil {
		return "", errors.New("service credential issuance returned an unreadable response")
	}
	if issued.Token == nil || strings.TrimSpace(*issued.Token) == "" {
		return "", errors.New("service credential issuance returned no token")
	}
	return *issued.Token, nil
}

func waitUntilReady(
	ctx context.Context,
	attempts int,
	interval time.Duration,
	sleep func(time.Duration),
	check func() (done bool, fatalErr error),
) error {
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, fatalErr := check()
		if fatalErr != nil {
			return fatalErr
		}
		if done {
			return nil
		}
		if i+1 == attempts {
			break
		}
		sleep(interval)
	}
	return errors.New("timed out waiting for readiness")
}

func readAgentLogTail(readLog func(string) ([]byte, error), logPath string, lines, maxBytes int) string {
	if readLog == nil || strings.TrimSpace(logPath) == "" {
		return ""
	}
	data, err := readLog(logPath)
	if err != nil || len(data) == 0 {
		return ""
	}
	tail := bytes.TrimSpace(tailLinesBytes(data, lines))
	if len(tail) == 0 {
		return ""
	}
	if maxBytes > 0 && len(tail) > maxBytes {
		tail = tail[len(tail)-maxBytes:]
	}
	return string(tail)
}

func formatAgentEarlyExitError(kind string, pid int, logPath string, readLog func(string) ([]byte, error)) error {
	base := fmt.Sprintf("kodema %s service (pid %d) exited before becoming ready (see %s)", kind, pid, logPath)
	if tail := readAgentLogTail(readLog, logPath, defaultAgentEarlyExitLogLines, maxAgentEarlyExitLogBytes); tail != "" {
		return fmt.Errorf("%s:\n%s", base, tail)
	}
	return errors.New(base)
}

// runAgentUp implements `kodema agent up [name]`.
func runAgentUp(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"agent", "up"})
	}
	var (
		projectFlag        string
		repoFlag           string
		modelFlag          string
		agentFlag          string
		kindFlag           string
		providerFlag       string
		harnessBinFlag     string
		harnessArgFlags    []string
		maxConcurrencyFlag string
		tenantFlag         string
		gitURLFlag         string
		ttlFlag            string
		opencodePortFlag   string
		proxyPortFlag      string
		opencodeBinFlag    string
		stateDirFlag       string
		outputFlag         string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&repoFlag, "--repo", "--repository")
	spec.stringFlag(&modelFlag, "--model", "-m")
	spec.stringFlag(&agentFlag, "--agent")
	spec.stringFlag(&kindFlag, "--kind")
	spec.stringFlag(&providerFlag, "--provider")
	spec.stringFlag(&harnessBinFlag, "--harness-bin")
	spec.listFlag(&harnessArgFlags, "--harness-arg")
	spec.stringFlag(&maxConcurrencyFlag, "--max-concurrency")
	spec.stringFlag(&tenantFlag, "--tenant")
	spec.stringFlag(&gitURLFlag, "--git-url")
	spec.stringFlag(&ttlFlag, "--ttl")
	spec.stringFlag(&opencodePortFlag, "--opencode-port")
	spec.stringFlag(&proxyPortFlag, "--proxy-port")
	spec.stringFlag(&opencodeBinFlag, "--opencode-bin")
	spec.stringFlag(&stateDirFlag, "--state-dir")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	kind := normalizeAgentKind(kindFlag)
	if !isValidAgentKind(kind) {
		return usage(ports.Err, fmt.Sprintf("unsupported agent kind %q (supported: opencode, claude, codex, pi)", kind))
	}

	// Enforce kind-specific flag compatibility up front.
	if kind == agentKindOpenCode {
		if seen["--provider"] {
			return usage(ports.Err, "--provider is only supported with CLI harness kinds (claude, codex, pi)")
		}
		if seen["--harness-bin"] {
			return usage(ports.Err, "--harness-bin is only supported with CLI harness kinds (claude, codex, pi); use --opencode-bin for opencode")
		}
		if seen["--harness-arg"] {
			return usage(ports.Err, "--harness-arg is only supported with CLI harness kinds (claude, codex, pi)")
		}
	} else {
		if seen["--opencode-port"] {
			return usage(ports.Err, fmt.Sprintf("--opencode-port is only supported with --kind opencode (got --kind %s)", kind))
		}
		if seen["--opencode-bin"] {
			return usage(ports.Err, fmt.Sprintf("--opencode-bin is only supported with --kind opencode (got --kind %s); use --harness-bin instead", kind))
		}
		if seen["--agent"] {
			return usage(ports.Err, fmt.Sprintf("--agent is only supported with --kind opencode (got --kind %s)", kind))
		}
	}

	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "agent up requires a project (--project <id>, KODEMA_PROJECT, or 'kodema use <project>')")
	}
	if !validProjectID(projectID) {
		return usage(ports.Err, fmt.Sprintf("project_id %q is invalid", projectID))
	}

	serviceID := ""
	if len(positionals) == 1 {
		serviceID = strings.TrimSpace(positionals[0])
	}
	if serviceID == "" {
		serviceID = defaultAgentServiceName(kind, projectID)
	}
	if err := (api.ServiceCreateRequest{
		ProjectID:    projectID,
		ServiceID:    serviceID,
		Roles:        []string{},
		Capabilities: []string{api.ServiceCapabilityAgent},
	}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}

	repo := strings.TrimSpace(repoFlag)
	if repo == "" {
		repo = projectID
	}
	if err := validateAgentRepo(repo); err != nil {
		return usage(ports.Err, err.Error())
	}

	model := strings.TrimSpace(modelFlag)
	if kind == agentKindOpenCode {
		if err := validateAgentModel(model); err != nil {
			return usage(ports.Err, err.Error())
		}
	} else {
		if err := validateAgentCLIFlagValue("--model", model); err != nil {
			return usage(ports.Err, err.Error())
		}
	}
	agentName := strings.TrimSpace(agentFlag)
	if err := validateAgentModel(agentName); err != nil {
		return usage(ports.Err, err.Error())
	}

	provider := strings.TrimSpace(providerFlag)
	if seen["--provider"] && provider == "" {
		return usage(ports.Err, "--provider requires a non-empty value")
	}
	if err := validateAgentCLIFlagValue("--provider", provider); err != nil {
		return usage(ports.Err, err.Error())
	}
	if kind == agentKindPi && provider != "" && model == "" {
		return usage(ports.Err, "--provider requires --model when using --kind pi")
	}

	if seen["--harness-bin"] && strings.TrimSpace(harnessBinFlag) == "" {
		return usage(ports.Err, "--harness-bin requires a non-empty path")
	}
	if err := validateAgentHarnessBin(harnessBinFlag); err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := validateAgentHarnessArgs(harnessArgFlags); err != nil {
		return usage(ports.Err, err.Error())
	}

	maxConcurrency := 0
	if seen["--max-concurrency"] {
		parsed, parseErr := strconv.Atoi(strings.TrimSpace(maxConcurrencyFlag))
		if parseErr != nil || parsed <= 0 {
			return usage(ports.Err, fmt.Sprintf("--max-concurrency %q must be a positive integer", maxConcurrencyFlag))
		}
		if kind == agentKindOpenCode && parsed > 1 {
			return usage(ports.Err, "--max-concurrency greater than 1 is not supported with --kind opencode (stock opencode proxy requires 1)")
		}
		maxConcurrency = parsed
	}

	tenantID := strings.TrimSpace(tenantFlag)
	if tenantID != "" && !validTenantID(tenantID) {
		return usage(ports.Err, fmt.Sprintf("tenant_id %q is invalid", tenantID))
	}

	explicitTTL := strings.TrimSpace(ttlFlag) != ""
	ttlSeconds, err := parseTTLSeconds(ttlFlag, "")
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	opencodePort, err := parseAgentPortFlag(opencodePortFlag, "--opencode-port")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	proxyPort, err := parseAgentPortFlag(proxyPortFlag, "--proxy-port")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if opencodePort > 0 && proxyPort > 0 && opencodePort == proxyPort {
		return usage(ports.Err, "--opencode-port and --proxy-port must be different ports")
	}

	env := resolveEnv(deps)
	serverURL := strings.TrimRight(strings.TrimSpace(config.ServerURL), "/")
	gitURLRaw := strings.TrimSpace(gitURLFlag)
	if gitURLRaw == "" {
		gitURLRaw = strings.TrimSpace(env("KODEMA_GIT_URL"))
	}
	if gitURLRaw == "" {
		gitURLRaw = serverURL + "/git"
	}
	gitURL, err := validateAgentGitURL(gitURLRaw)
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	if ports.Client == nil {
		return failure(ports.Err, errors.New("no public client is configured"))
	}
	if ports.Files == nil {
		return failure(ports.Err, errors.New("no filesystem is configured"))
	}

	caFile := strings.TrimSpace(config.CAFile)
	if caFile != "" {
		absCA, absErr := filepath.Abs(caFile)
		if absErr != nil {
			return failure(ports.Err, fmt.Errorf("resolve --ca-file %q: %w", caFile, absErr))
		}
		caFile = absCA
	}

	agentsRoot, err := resolveAgentRootDir(stateDirFlag, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	rt := resolveAgentRuntime(ports, deps)

	var (
		opencodeBin        string
		harnessBin         string
		explicitHarnessBin bool
	)
	if kind == agentKindOpenCode {
		opencodeBinName := strings.TrimSpace(opencodeBinFlag)
		if opencodeBinName == "" {
			opencodeBinName = strings.TrimSpace(env("KODEMA_OPENCODE_BIN"))
		}
		if opencodeBinName == "" {
			opencodeBinName = defaultAgentOpenCodeBin
		}
		opencodeBin, err = rt.LookPath(opencodeBinName)
		if err != nil {
			return failure(ports.Err, &hintedError{
				err:  fmt.Errorf("opencode binary %q not found: %w", opencodeBinName, err),
				hint: "install OpenCode (opencode serve) and ensure it is on PATH, or pass --opencode-bin <path>",
			})
		}
		opencodeBin, err = resolveAbsBinaryPath(opencodeBin)
		if err != nil {
			return failure(ports.Err, err)
		}
	} else {
		harnessBinName := strings.TrimSpace(harnessBinFlag)
		if harnessBinName != "" {
			explicitHarnessBin = true
		} else if envBin := strings.TrimSpace(env("KODEMA_HARNESS_BIN")); envBin != "" {
			harnessBinName = envBin
			explicitHarnessBin = true
		} else {
			harnessBinName = defaultHarnessBinForKind(kind)
		}
		if err := validateAgentHarnessBin(harnessBinName); err != nil {
			return usage(ports.Err, err.Error())
		}
		harnessBin, err = rt.LookPath(harnessBinName)
		if err != nil {
			return failure(ports.Err, &hintedError{
				err:  fmt.Errorf("%s binary %q not found: %w", kind, harnessBinName, err),
				hint: fmt.Sprintf("install %s and ensure it is on PATH, or pass --harness-bin <path>", harnessBinName),
			})
		}
		harnessBin, err = resolveAbsBinaryPath(harnessBin)
		if err != nil {
			return failure(ports.Err, err)
		}
	}

	kodemaBin := strings.TrimSpace(deps.CommandPath)
	if kodemaBin == "" {
		if exe, exeErr := os.Executable(); exeErr == nil && strings.TrimSpace(exe) != "" {
			kodemaBin = exe
		} else {
			kodemaBin = "kodema"
		}
	}
	kodemaBin, err = resolveAbsBinaryPath(kodemaBin)
	if err != nil {
		return failure(ports.Err, err)
	}

	agentDir := filepath.Join(agentsRoot, serviceID)
	statePath := agentStatePath(agentsRoot, serviceID)
	tokenPath := filepath.Join(agentDir, "service.token")

	// Check existing local state for already-running or half-running instances.
	if existing, found, loadErr := readAgentState(ports.Files, statePath); loadErr == nil && found {
		cur := evaluateAgentStatus(existing, rt)
		existingKind := effectiveAgentKind(existing)
		switch cur.Status {
		case "running":
			if existingKind != kind {
				return failure(ports.Err, fmt.Errorf("agent %q is already running with kind %q (requested %q); stop it first with 'kodema agent down %s' or choose a different agent name",
					serviceID, existingKind, kind, serviceID))
			}
			if existing.ProjectID != projectID {
				return failure(ports.Err, fmt.Errorf("agent %q is already running for project %q; stop it first with 'kodema agent down %s'",
					serviceID, existing.ProjectID, serviceID))
			}
			var drifted []string
			if existingServer := strings.TrimRight(strings.TrimSpace(existing.ServerURL), "/"); existingServer != "" && existingServer != serverURL {
				drifted = append(drifted, fmt.Sprintf("server_url (%s != %s)", existingServer, serverURL))
			}
			if tenantID != "" && existing.TenantID != "" && existing.TenantID != tenantID {
				drifted = append(drifted, fmt.Sprintf("tenant (%s != %s)", existing.TenantID, tenantID))
			}
			if existing.GitURL != "" && existing.GitURL != gitURL {
				drifted = append(drifted, fmt.Sprintf("git_url (%s != %s)", existing.GitURL, gitURL))
			}
			if strings.TrimSpace(opencodePortFlag) != "" && existing.OpenCodePort != opencodePort {
				drifted = append(drifted, fmt.Sprintf("opencode_port (%d != %d)", existing.OpenCodePort, opencodePort))
			}
			if strings.TrimSpace(proxyPortFlag) != "" && existing.ProxyPort != proxyPort {
				drifted = append(drifted, fmt.Sprintf("proxy_port (%d != %d)", existing.ProxyPort, proxyPort))
			}
			if strings.TrimSpace(repoFlag) != "" && existing.Repo != repo {
				drifted = append(drifted, fmt.Sprintf("repo (%s != %s)", existing.Repo, repo))
			}
			if strings.TrimSpace(modelFlag) != "" && existing.Model != model {
				drifted = append(drifted, fmt.Sprintf("model (%s != %s)", existing.Model, model))
			}
			if strings.TrimSpace(agentFlag) != "" && existing.Agent != agentName {
				drifted = append(drifted, fmt.Sprintf("agent (%s != %s)", existing.Agent, agentName))
			}
			if seen["--provider"] && existing.Provider != provider {
				drifted = append(drifted, fmt.Sprintf("provider (%s != %s)", existing.Provider, provider))
			}
			if (seen["--harness-bin"] || explicitHarnessBin) && existing.HarnessBin != harnessBin {
				drifted = append(drifted, fmt.Sprintf("harness_bin (%s != %s)", existing.HarnessBin, harnessBin))
			}
			if seen["--harness-arg"] && !slices.Equal(existing.HarnessArgs, harnessArgFlags) {
				drifted = append(drifted, fmt.Sprintf("harness_arg (%v != %v)", existing.HarnessArgs, harnessArgFlags))
			}
			if seen["--max-concurrency"] && existing.MaxConcurrency != maxConcurrency {
				drifted = append(drifted, fmt.Sprintf("max_concurrency (%d != %d)", existing.MaxConcurrency, maxConcurrency))
			}
			if len(drifted) > 0 {
				return failure(ports.Err, fmt.Errorf("agent %q is already running with different settings (%s); stop it first with 'kodema agent down %s'",
					serviceID, strings.Join(drifted, ", "), serviceID))
			}
			cur.AlreadyRunning = true
			return writeAgentStatusOutput(ports, format, cur)
		case "degraded":
			// Clean up any surviving orphan before doing a fresh start.
			var stopErrs []error
			if cur.ServiceAlive {
				if stopErr := rt.StopProcess(ctx, existing.ServicePID, serviceProcessMarker(existingKind, existing.Name)); stopErr != nil {
					stopErrs = append(stopErrs, fmt.Errorf("stop surviving kodema service (pid %d): %w", existing.ServicePID, stopErr))
				}
			}
			if cur.OpenCodeAlive != nil && *cur.OpenCodeAlive {
				if stopErr := rt.StopProcess(ctx, existing.OpenCodePID, opencodeProcessMarker(existing.OpenCodePort)); stopErr != nil {
					stopErrs = append(stopErrs, fmt.Errorf("stop surviving opencode serve (pid %d): %w", existing.OpenCodePID, stopErr))
				}
			}
			if len(stopErrs) > 0 {
				return failure(ports.Err, fmt.Errorf("failed to clean up degraded agent %q before restart: %w", serviceID, errors.Join(stopErrs...)))
			}
		}
	}

	// Resolve tenant ID from --tenant or live principal.whoami.
	if tenantID == "" {
		fetched, whoamiErr := fetchCallerTenantID(ctx, ports)
		if whoamiErr != nil {
			return failure(ports.Err, whoamiErr)
		}
		if !validTenantID(fetched) {
			return failure(ports.Err, fmt.Errorf("principal.whoami returned invalid tenant_id %q", fetched))
		}
		tenantID = fetched
	}

	// 1. Create or reuse project-scoped service (minimal roles: [], explicit "agent"
	// capability for new services; diagnose missing capability on existing ones
	// without modifying their roles or permissions).
	serviceVer, serviceCreated, serviceWarnings, err := ensureProjectAgentService(ctx, ports, deps, projectID, serviceID, kind)
	if err != nil {
		return failure(ports.Err, err)
	}
	for _, warn := range serviceWarnings {
		fmt.Fprintf(ports.Err, "warning: %s\n", warn)
	}

	// 2. Issue, rotate, or reuse (for non-admin engineer restart) the service credential.
	serviceToken, err := issueOrRotateAgentServiceCredential(ctx, ports, deps, projectID, serviceID, serviceVer, ttlSeconds, explicitTTL, tokenPath)
	if err != nil {
		return failure(ports.Err, err)
	}

	serviceStateDir := filepath.Join(agentDir, "service-state")
	logsDir := filepath.Join(agentDir, "logs")
	serviceLogPath := filepath.Join(logsDir, "service.log")
	parentEnv := collectAgentParentEnv(deps)
	svcMarker := serviceProcessMarker(kind, serviceID)

	if isCLIAgentKind(kind) {
		// 3. Prepare minimal isolated 0700 directory tree (NO XDG/OpenCode dirs or files).
		for _, dir := range []string{agentsRoot, agentDir, serviceStateDir, logsDir} {
			if err := rt.EnsureDir(dir); err != nil {
				return failure(ports.Err, err)
			}
		}

		// 4. Write 0600 service token file atomically (no OpenCode password or opencode.json).
		if err := ports.Files.ReplaceFile(tokenPath, []byte(serviceToken+"\n"), 0o600); err != nil {
			return failure(ports.Err, fmt.Errorf("write service token file: %w", err))
		}

		// 5. Launch ONLY `kodema services --kind <kind>` (no secrets in argv!).
		serviceArgs := []string{
			"services",
			"--kind", kind,
			"--service", serviceID,
			"--tenant", tenantID,
			"--project", projectID,
			"--base-url", serverURL,
		}
		if caFile != "" {
			serviceArgs = append(serviceArgs, "--ca-file", caFile)
		}
		serviceArgs = append(serviceArgs,
			"--credential-file", tokenPath,
			"--state-dir", serviceStateDir,
		)
		if gitURL != "" {
			serviceArgs = append(serviceArgs, "--git-url", gitURL)
		}
		proxyAddr := ""
		if proxyPort > 0 {
			proxyAddr = fmt.Sprintf("127.0.0.1:%d", proxyPort)
			serviceArgs = append(serviceArgs, "--llm-proxy-listen", proxyAddr)
		}
		if model != "" {
			serviceArgs = append(serviceArgs, "--model", model)
		}
		if provider != "" {
			serviceArgs = append(serviceArgs, "--provider", provider)
		}
		if explicitHarnessBin {
			serviceArgs = append(serviceArgs, "--harness-bin", harnessBin)
		}
		for _, extraArg := range harnessArgFlags {
			serviceArgs = append(serviceArgs, "--harness-arg", extraArg)
		}
		if maxConcurrency > 0 {
			serviceArgs = append(serviceArgs, "--max-concurrency", strconv.Itoa(maxConcurrency))
		}

		serviceSpec := AgentProcessSpec{
			Name:    "service",
			Binary:  kodemaBin,
			Args:    serviceArgs,
			Env:     buildAgentServiceEnv(parentEnv, ""),
			WorkDir: agentDir,
			LogPath: serviceLogPath,
		}
		servicePID, err := rt.StartProcess(ctx, serviceSpec)
		if err != nil {
			return failure(ports.Err, fmt.Errorf("start kodema %s service: %w", kind, err))
		}

		cleanupCLI := func() {
			if servicePID > 0 {
				_ = rt.StopProcess(context.Background(), servicePID, svcMarker)
			}
		}

		// 6. Wait for CLI harness service readiness (explicit proxy probe when
		// --proxy-port is set, or startup grace window liveness polling otherwise).
		if proxyAddr != "" {
			var lastProxyErr error
			if err := waitUntilReady(ctx, rt.ReadyAttempts, rt.ReadyInterval, ports.Sleep, func() (bool, error) {
				if !rt.ProcessAlive(servicePID, svcMarker) {
					return false, formatAgentEarlyExitError(kind, servicePID, serviceLogPath, rt.ReadLog)
				}
				if probeErr := rt.CheckProxyReady(ctx, proxyAddr); probeErr != nil {
					lastProxyErr = probeErr
					return false, nil
				}
				if !rt.ProcessAlive(servicePID, svcMarker) {
					return false, formatAgentEarlyExitError(kind, servicePID, serviceLogPath, rt.ReadLog)
				}
				return true, nil
			}); err != nil {
				cleanupCLI()
				if lastProxyErr != nil && !strings.Contains(err.Error(), "exited") {
					return failure(ports.Err, fmt.Errorf("kodema %s service did not become ready on %s (%v; see %s)", kind, proxyAddr, lastProxyErr, serviceLogPath))
				}
				return failure(ports.Err, err)
			}
		} else {
			for i := 0; i < rt.StartupChecks; i++ {
				if err := ctx.Err(); err != nil {
					cleanupCLI()
					return failure(ports.Err, err)
				}
				if !rt.ProcessAlive(servicePID, svcMarker) {
					cleanupCLI()
					return failure(ports.Err, formatAgentEarlyExitError(kind, servicePID, serviceLogPath, rt.ReadLog))
				}
				if i+1 < rt.StartupChecks {
					ports.Sleep(rt.ReadyInterval)
				}
			}
		}

		// 7. Persist non-secret agent state atomically (0600).
		now := ports.Now().UTC()
		st := agentState{
			Version:        agentStateFileVersion,
			Name:           serviceID,
			Kind:           kind,
			TenantID:       tenantID,
			ProjectID:      projectID,
			Repo:           repo,
			Model:          model,
			Provider:       provider,
			HarnessBin:     harnessBin,
			HarnessArgs:    append([]string(nil), harnessArgFlags...),
			MaxConcurrency: maxConcurrency,
			ServerURL:      serverURL,
			GitURL:         gitURL,
			StateDir:       agentDir,
			ProxyAddr:      proxyAddr,
			ProxyPort:      proxyPort,
			ServicePID:     servicePID,
			ServiceLog:     serviceLogPath,
			StartedAt:      now,
		}
		if err := writeAgentState(ports.Files, statePath, st); err != nil {
			cleanupCLI()
			return failure(ports.Err, err)
		}

		view := evaluateAgentStatus(st, rt)
		view.ServiceCreated = serviceCreated
		view.Warnings = serviceWarnings
		return writeAgentStatusOutput(ports, format, view)
	}

	// 3. Prepare isolated 0700 directory tree for OpenCode.
	xdgConfigDir := filepath.Join(agentDir, "xdg-config")
	xdgOpenCodeConfigDir := filepath.Join(xdgConfigDir, "opencode")
	xdgDataDir := filepath.Join(agentDir, "xdg-data")
	xdgStateDir := filepath.Join(agentDir, "xdg-state")
	xdgCacheDir := filepath.Join(agentDir, "xdg-cache")
	for _, dir := range []string{
		agentsRoot,
		agentDir,
		serviceStateDir,
		xdgConfigDir,
		xdgOpenCodeConfigDir,
		xdgDataDir,
		xdgStateDir,
		xdgCacheDir,
		logsDir,
	} {
		if err := rt.EnsureDir(dir); err != nil {
			return failure(ports.Err, err)
		}
	}

	// 4. Allocate free loopback ports on 127.0.0.1.
	if opencodePort == 0 {
		allocated, allocErr := rt.AllocLoopbackPort()
		if allocErr != nil {
			return failure(ports.Err, allocErr)
		}
		opencodePort = allocated
	}
	if proxyPort == 0 {
		for attempt := 0; attempt < 5; attempt++ {
			allocated, allocErr := rt.AllocLoopbackPort()
			if allocErr != nil {
				return failure(ports.Err, allocErr)
			}
			if allocated != opencodePort {
				proxyPort = allocated
				break
			}
		}
		if proxyPort == 0 {
			return failure(ports.Err, errors.New("failed to allocate distinct loopback port for LLM proxy"))
		}
	}

	opencodeURL := fmt.Sprintf("http://127.0.0.1:%d", opencodePort)
	proxyAddr := fmt.Sprintf("127.0.0.1:%d", proxyPort)

	// 5. Generate random Basic Auth password and loopback LLM proxy API key.
	opencodePassword, err := generateRandomHex(deps.Login.Random, 32)
	if err != nil {
		return failure(ports.Err, fmt.Errorf("generate opencode password: %w", err))
	}
	proxyKeyHex, err := generateRandomHex(deps.Login.Random, 32)
	if err != nil {
		return failure(ports.Err, fmt.Errorf("generate LLM proxy key: %w", err))
	}
	proxyAPIKey := "ocproxy." + proxyKeyHex

	// 6. Write 0600 credential, password, and opencode.json files atomically.
	passwordPath := filepath.Join(agentDir, "opencode.password")
	opencodeConfigPath := filepath.Join(xdgOpenCodeConfigDir, "opencode.json")
	opencodeLogPath := filepath.Join(logsDir, "opencode.log")

	if err := ports.Files.ReplaceFile(tokenPath, []byte(serviceToken+"\n"), 0o600); err != nil {
		return failure(ports.Err, fmt.Errorf("write service token file: %w", err))
	}
	if err := ports.Files.ReplaceFile(passwordPath, []byte(opencodePassword+"\n"), 0o600); err != nil {
		return failure(ports.Err, fmt.Errorf("write opencode password file: %w", err))
	}
	opencodeCfgBytes, err := buildAgentOpenCodeConfig(proxyAddr, model)
	if err != nil {
		return failure(ports.Err, fmt.Errorf("build opencode.json: %w", err))
	}
	if err := ports.Files.ReplaceFile(opencodeConfigPath, opencodeCfgBytes, 0o600); err != nil {
		return failure(ports.Err, fmt.Errorf("write opencode.json: %w", err))
	}

	// 7. Launch `opencode serve` strictly on 127.0.0.1 (no secrets in argv!).
	opencodeSpec := AgentProcessSpec{
		Name:   "opencode",
		Binary: opencodeBin,
		Args: []string{
			"serve",
			"--hostname", "127.0.0.1",
			"--port", strconv.Itoa(opencodePort),
		},
		Env:     buildOpenCodeServeEnv(parentEnv, xdgConfigDir, xdgDataDir, xdgStateDir, xdgCacheDir, opencodePassword, proxyAPIKey, model),
		WorkDir: agentDir,
		LogPath: opencodeLogPath,
	}
	opencodePID, err := rt.StartProcess(ctx, opencodeSpec)
	if err != nil {
		return failure(ports.Err, fmt.Errorf("start opencode serve: %w", err))
	}

	ocMarker := opencodeProcessMarker(opencodePort)

	cleanupOnFail := func(svcPID int) {
		if svcPID > 0 {
			_ = rt.StopProcess(context.Background(), svcPID, svcMarker)
		}
		if opencodePID > 0 {
			_ = rt.StopProcess(context.Background(), opencodePID, ocMarker)
		}
	}

	// 8. Wait for opencode serve readiness.
	var lastOpenCodeErr error
	if err := waitUntilReady(ctx, rt.ReadyAttempts, rt.ReadyInterval, ports.Sleep, func() (bool, error) {
		if !rt.ProcessAlive(opencodePID, ocMarker) {
			return false, fmt.Errorf("opencode serve (pid %d) exited before becoming ready (see %s)", opencodePID, opencodeLogPath)
		}
		if probeErr := rt.CheckOpenCodeReady(ctx, opencodeURL, opencodePassword); probeErr != nil {
			lastOpenCodeErr = probeErr
			return false, nil
		}
		return true, nil
	}); err != nil {
		cleanupOnFail(0)
		if lastOpenCodeErr != nil && !strings.Contains(err.Error(), "exited") {
			return failure(ports.Err, fmt.Errorf("opencode serve did not become ready at %s (%v; see %s)", opencodeURL, lastOpenCodeErr, opencodeLogPath))
		}
		return failure(ports.Err, err)
	}

	// 9. Launch `kodema services --kind opencode` (no secrets in argv!).
	serviceArgs := []string{
		"services",
		"--kind", "opencode",
		"--service", serviceID,
		"--mode", "worktree",
		"--tenant", tenantID,
		"--project", projectID,
		"--base-url", serverURL,
	}
	if caFile != "" {
		serviceArgs = append(serviceArgs, "--ca-file", caFile)
	}
	serviceArgs = append(serviceArgs,
		"--credential-file", tokenPath,
		"--state-dir", serviceStateDir,
		"--git-url", gitURL,
		"--opencode-url", opencodeURL,
		"--opencode-password-file", passwordPath,
		"--llm-proxy-listen", proxyAddr,
		"--max-concurrency", "1",
	)
	if model != "" {
		serviceArgs = append(serviceArgs, "--model", model)
	}
	if agentName != "" {
		serviceArgs = append(serviceArgs, "--agent", agentName)
	}
	serviceSpec := AgentProcessSpec{
		Name:    "service",
		Binary:  kodemaBin,
		Args:    serviceArgs,
		Env:     buildAgentServiceEnv(parentEnv, proxyAPIKey),
		WorkDir: agentDir,
		LogPath: serviceLogPath,
	}
	servicePID, err := rt.StartProcess(ctx, serviceSpec)
	if err != nil {
		cleanupOnFail(0)
		return failure(ports.Err, fmt.Errorf("start kodema opencode service: %w", err))
	}

	// 10. Wait for kodema services loopback proxy readiness & liveness.
	var lastProxyErr error
	if err := waitUntilReady(ctx, rt.ReadyAttempts, rt.ReadyInterval, ports.Sleep, func() (bool, error) {
		if !rt.ProcessAlive(servicePID, svcMarker) {
			return false, formatAgentEarlyExitError(kind, servicePID, serviceLogPath, rt.ReadLog)
		}
		if !rt.ProcessAlive(opencodePID, ocMarker) {
			return false, fmt.Errorf("opencode serve (pid %d) exited during service startup (see %s)", opencodePID, opencodeLogPath)
		}
		if probeErr := rt.CheckProxyReady(ctx, proxyAddr); probeErr != nil {
			lastProxyErr = probeErr
			return false, nil
		}
		if !rt.ProcessAlive(servicePID, svcMarker) {
			return false, formatAgentEarlyExitError(kind, servicePID, serviceLogPath, rt.ReadLog)
		}
		return true, nil
	}); err != nil {
		cleanupOnFail(servicePID)
		if lastProxyErr != nil && !strings.Contains(err.Error(), "exited") {
			return failure(ports.Err, fmt.Errorf("kodema opencode service did not become ready on %s (%v; see %s)", proxyAddr, lastProxyErr, serviceLogPath))
		}
		return failure(ports.Err, err)
	}

	// 11. Persist non-secret agent state atomically (0600).
	now := ports.Now().UTC()
	st := agentState{
		Version:        agentStateFileVersion,
		Name:           serviceID,
		Kind:           kind,
		TenantID:       tenantID,
		ProjectID:      projectID,
		Repo:           repo,
		Model:          model,
		Agent:          agentName,
		MaxConcurrency: maxConcurrency,
		ServerURL:      serverURL,
		GitURL:         gitURL,
		StateDir:       agentDir,
		OpenCodeURL:    opencodeURL,
		OpenCodePort:   opencodePort,
		ProxyAddr:      proxyAddr,
		ProxyPort:      proxyPort,
		OpenCodePID:    opencodePID,
		ServicePID:     servicePID,
		OpenCodeLog:    opencodeLogPath,
		ServiceLog:     serviceLogPath,
		StartedAt:      now,
	}
	if err := writeAgentState(ports.Files, statePath, st); err != nil {
		cleanupOnFail(servicePID)
		return failure(ports.Err, err)
	}

	view := evaluateAgentStatus(st, rt)
	view.ServiceCreated = serviceCreated
	view.Warnings = serviceWarnings
	return writeAgentStatusOutput(ports, format, view)
}

func writeAgentStatusOutput(ports Ports, format OutputFormat, view agentStatusView) int {
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(view); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "service\t%s\n", view.Service)
	fmt.Fprintf(ports.Out, "kind\t%s\n", view.Kind)
	fmt.Fprintf(ports.Out, "project\t%s\n", view.Project)
	if view.Repo != "" {
		fmt.Fprintf(ports.Out, "repo\t%s\n", view.Repo)
	}
	if view.Provider != "" {
		fmt.Fprintf(ports.Out, "provider\t%s\n", view.Provider)
	}
	if view.Model != "" {
		fmt.Fprintf(ports.Out, "model\t%s\n", view.Model)
	}
	if view.Agent != "" {
		fmt.Fprintf(ports.Out, "agent\t%s\n", view.Agent)
	}
	if view.HarnessBin != "" {
		fmt.Fprintf(ports.Out, "harness_bin\t%s\n", view.HarnessBin)
	}
	if view.MaxConcurrency > 0 {
		fmt.Fprintf(ports.Out, "max_concurrency\t%d\n", view.MaxConcurrency)
	}
	statusText := view.Status
	if view.AlreadyRunning {
		statusText += " (already running)"
	}
	fmt.Fprintf(ports.Out, "status\t%s\n", statusText)
	if view.OpenCodePID > 0 {
		fmt.Fprintf(ports.Out, "opencode_pid\t%d\n", view.OpenCodePID)
	}
	if view.ServicePID > 0 {
		fmt.Fprintf(ports.Out, "service_pid\t%d\n", view.ServicePID)
	}
	if view.OpenCodeURL != "" {
		fmt.Fprintf(ports.Out, "opencode_url\t%s\n", view.OpenCodeURL)
	}
	if view.ProxyAddr != "" {
		fmt.Fprintf(ports.Out, "proxy_addr\t%s\n", view.ProxyAddr)
	}
	if view.OpenCodeLog != "" {
		fmt.Fprintf(ports.Out, "opencode_log\t%s\n", view.OpenCodeLog)
	}
	if view.ServiceLog != "" {
		fmt.Fprintf(ports.Out, "service_log\t%s\n", view.ServiceLog)
	}
	return ExitSuccess
}

func loadAllAgentStates(files FileSystem, agentsRoot string) ([]agentState, error) {
	if files == nil {
		return nil, errors.New("no filesystem is configured")
	}
	entries, err := files.ReadDir(agentsRoot)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
	var states []agentState
	for _, entry := range entries {
		if !entry.IsDir {
			continue
		}
		st, found, readErr := readAgentState(files, agentStatePath(agentsRoot, entry.Name))
		if readErr != nil || !found {
			continue
		}
		states = append(states, st)
	}
	return states, nil
}

func resolveAgentTargetFromProject(
	projectID string,
	explicitKind string,
	agentsRoot string,
	ports Ports,
) (string, int) {
	if !validProjectID(projectID) {
		return "", usage(ports.Err, fmt.Sprintf("project_id %q is invalid", projectID))
	}
	if explicitKind != "" {
		name := defaultAgentServiceName(explicitKind, projectID)
		if err := validateAgentName(name); err != nil {
			return "", usage(ports.Err, err.Error())
		}
		return name, ExitSuccess
	}
	defaultName := defaultAgentServiceName(defaultAgentKind, projectID)
	if err := validateAgentName(defaultName); err != nil {
		return "", usage(ports.Err, err.Error())
	}
	if _, found, err := readAgentState(ports.Files, agentStatePath(agentsRoot, defaultName)); err == nil && found {
		return defaultName, ExitSuccess
	}
	states, err := loadAllAgentStates(ports.Files, agentsRoot)
	if err != nil {
		return "", failure(ports.Err, err)
	}
	var matches []string
	for _, st := range states {
		if st.ProjectID == projectID {
			matches = append(matches, st.Name)
		}
	}
	if len(matches) == 1 {
		return matches[0], ExitSuccess
	}
	if len(matches) > 1 {
		return "", failure(ports.Err, fmt.Errorf("multiple local agents exist for project %q (%s); specify [name] or --kind <opencode|claude|codex|pi>",
			projectID, strings.Join(matches, ", ")))
	}
	return defaultName, ExitSuccess
}

// runAgentStatus implements `kodema agent status [name]` (offline).
func runAgentStatus(_ context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"agent", "status"})
	}
	var (
		projectFlag  string
		kindFlag     string
		allFlag      bool
		stateDirFlag string
		outputFlag   string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&kindFlag, "--kind")
	spec.boolFlag(&allFlag, "--all", "-a")
	spec.stringFlag(&stateDirFlag, "--state-dir")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	if allFlag && len(positionals) > 0 {
		return usage(ports.Err, "--all cannot be combined with a positional agent name")
	}
	explicitKind := ""
	if seen["--kind"] {
		if len(positionals) > 0 {
			return usage(ports.Err, "--kind cannot be combined with a positional agent name")
		}
		if allFlag {
			return usage(ports.Err, "--all cannot be combined with --kind")
		}
		k := strings.ToLower(strings.TrimSpace(kindFlag))
		if !isValidAgentKind(k) {
			return usage(ports.Err, fmt.Sprintf("unsupported agent kind %q (supported: opencode, claude, codex, pi)", kindFlag))
		}
		explicitKind = k
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if ports.Files == nil {
		return failure(ports.Err, errors.New("no filesystem is configured"))
	}
	agentsRoot, err := resolveAgentRootDir(stateDirFlag, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	rt := resolveAgentRuntime(ports, deps)

	// Target name if explicitly provided or resolved from an active project.
	targetName := ""
	if len(positionals) == 1 {
		targetName = strings.TrimSpace(positionals[0])
		if err := validateAgentName(targetName); err != nil {
			return usage(ports.Err, err.Error())
		}
	} else if !allFlag {
		projectID := resolveProject(projectFlag, config, ports, deps)
		if projectID == "" && explicitKind != "" {
			return usage(ports.Err, "agent status --kind requires an active project (--project <id>, KODEMA_PROJECT, or 'kodema use <project>')")
		}
		if projectID != "" {
			var code int
			targetName, code = resolveAgentTargetFromProject(projectID, explicitKind, agentsRoot, ports)
			if code != ExitSuccess {
				return code
			}
		}
	}

	// Single-agent status mode.
	if targetName != "" {
		st, found, readErr := readAgentState(ports.Files, agentStatePath(agentsRoot, targetName))
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if !found {
			return failure(ports.Err, fmt.Errorf("agent %q not found (run 'kodema agent up' to start it)", targetName))
		}
		view := evaluateAgentStatus(st, rt)
		return writeAgentStatusOutput(ports, format, view)
	}

	// List mode (`--all`, or no positional name and no active project).
	states, err := loadAllAgentStates(ports.Files, agentsRoot)
	if err != nil {
		return failure(ports.Err, err)
	}
	views := make([]agentStatusView, 0, len(states))
	for _, st := range states {
		views = append(views, evaluateAgentStatus(st, rt))
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(agentListStatusView{Agents: views}); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if len(views) == 0 {
		fmt.Fprintln(ports.Out, "no local agents configured")
		return ExitSuccess
	}
	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SERVICE\tKIND\tPROJECT\tREPO\tMODEL\tSTATUS\tOPENCODE_PID\tSERVICE_PID")
	for _, v := range views {
		ocPID := "-"
		if v.OpenCodePID > 0 {
			ocPID = strconv.Itoa(v.OpenCodePID)
		}
		svcPID := "-"
		if v.ServicePID > 0 {
			svcPID = strconv.Itoa(v.ServicePID)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			v.Service, orDash(v.Kind), orDash(v.Project), orDash(v.Repo), orDash(v.Model), v.Status, ocPID, svcPID)
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func resolveAgentTargetName(positionals []string, projectFlag, explicitKind, agentsRoot string, config Config, ports Ports, deps CommandDeps, cmdName string) (string, int) {
	if len(positionals) == 1 {
		name := strings.TrimSpace(positionals[0])
		if err := validateAgentName(name); err != nil {
			return "", usage(ports.Err, err.Error())
		}
		return name, ExitSuccess
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return "", usage(ports.Err, fmt.Sprintf("agent %s requires [name] or an active project (--project <id>, KODEMA_PROJECT, or 'kodema use <project>')", cmdName))
	}
	return resolveAgentTargetFromProject(projectID, explicitKind, agentsRoot, ports)
}

func tailLinesBytes(data []byte, lines int) []byte {
	if lines <= 0 || len(data) == 0 {
		return data
	}
	// Trim one trailing newline while counting lines, preserving it in output.
	trimmed := bytes.TrimSuffix(data, []byte("\n"))
	parts := bytes.Split(trimmed, []byte("\n"))
	if len(parts) <= lines {
		return data
	}
	start := len(parts) - lines
	joined := bytes.Join(parts[start:], []byte("\n"))
	if bytes.HasSuffix(data, []byte("\n")) {
		joined = append(joined, '\n')
	}
	return joined
}

// runAgentLogs implements `kodema agent logs [name]` (offline).
func runAgentLogs(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"agent", "logs"})
	}
	var (
		projectFlag   string
		kindFlag      string
		componentFlag string
		opencodeFlag  bool
		linesFlag     string
		followFlag    bool
		stateDirFlag  string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&kindFlag, "--kind")
	spec.stringFlag(&componentFlag, "--component", "-c")
	spec.boolFlag(&opencodeFlag, "--opencode")
	spec.stringFlag(&linesFlag, "--lines", "--tail", "-n")
	spec.boolFlag(&followFlag, "--follow", "-f")
	spec.stringFlag(&stateDirFlag, "--state-dir")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	explicitKind := ""
	if seen["--kind"] {
		if len(positionals) > 0 {
			return usage(ports.Err, "--kind cannot be combined with a positional agent name")
		}
		k := strings.ToLower(strings.TrimSpace(kindFlag))
		if !isValidAgentKind(k) {
			return usage(ports.Err, fmt.Sprintf("unsupported agent kind %q (supported: opencode, claude, codex, pi)", kindFlag))
		}
		explicitKind = k
	}
	if opencodeFlag && seen["--component"] {
		return usage(ports.Err, "--opencode cannot be combined with --component")
	}
	component := strings.TrimSpace(componentFlag)
	if opencodeFlag {
		component = "opencode"
	} else if component == "" {
		component = "all"
	}
	switch component {
	case "all", "opencode", "service":
	default:
		return usage(ports.Err, fmt.Sprintf("unknown --component %q (expected all|opencode|service)", component))
	}
	lines := defaultAgentLogLines
	if strings.TrimSpace(linesFlag) != "" {
		parsed, parseErr := strconv.Atoi(strings.TrimSpace(linesFlag))
		if parseErr != nil || parsed < 0 {
			return usage(ports.Err, fmt.Sprintf("--lines %q must be a non-negative integer", linesFlag))
		}
		lines = parsed
	}
	if ports.Files == nil {
		return failure(ports.Err, errors.New("no filesystem is configured"))
	}
	agentsRoot, err := resolveAgentRootDir(stateDirFlag, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	targetName, code := resolveAgentTargetName(positionals, projectFlag, explicitKind, agentsRoot, config, ports, deps, "logs")
	if code != ExitSuccess {
		return code
	}
	st, found, err := readAgentState(ports.Files, agentStatePath(agentsRoot, targetName))
	if err != nil {
		return failure(ports.Err, err)
	}
	if !found {
		return failure(ports.Err, fmt.Errorf("agent %q not found (run 'kodema agent up' first)", targetName))
	}
	rt := resolveAgentRuntime(ports, deps)
	kind := effectiveAgentKind(st)

	type logSource struct {
		name   string
		path   string
		offset int64
	}
	var sources []logSource
	switch component {
	case "opencode":
		if kind != agentKindOpenCode {
			return failure(ports.Err, fmt.Errorf("agent %q has kind %q and does not run opencode serve; omit --opencode or use --component service", targetName, kind))
		}
		sources = []logSource{{name: "opencode", path: st.OpenCodeLog}}
	case "service":
		sources = []logSource{{name: "service", path: st.ServiceLog}}
	default:
		if kind == agentKindOpenCode {
			sources = []logSource{
				{name: "opencode", path: st.OpenCodeLog},
				{name: "service", path: st.ServiceLog},
			}
		} else {
			sources = []logSource{{name: "service", path: st.ServiceLog}}
		}
	}

	readOne := func(path string) ([]byte, bool, error) {
		data, readErr := rt.ReadLog(path)
		if readErr != nil {
			if errors.Is(readErr, fs.ErrNotExist) {
				return nil, false, nil
			}
			return nil, false, readErr
		}
		return data, true, nil
	}

	var incReader logReaderFrom
	if deps.Agent == nil || deps.Agent.ReadLog == nil {
		if lr, ok := ports.Files.(logReaderFrom); ok {
			incReader = lr
		}
	}
	readDelta := func(path string, offset int64) ([]byte, int64, bool, error) {
		if incReader != nil {
			delta, nextOffset, readErr := incReader.ReadFileFrom(path, offset)
			if readErr != nil {
				if errors.Is(readErr, fs.ErrNotExist) {
					return nil, offset, false, nil
				}
				return nil, offset, false, readErr
			}
			return delta, nextOffset, true, nil
		}
		data, exists, readErr := readOne(path)
		if readErr != nil || !exists {
			return nil, offset, exists, readErr
		}
		if int64(len(data)) < offset {
			offset = 0
		}
		if int64(len(data)) == offset {
			return nil, offset, true, nil
		}
		return data[offset:], int64(len(data)), true, nil
	}

	multi := len(sources) > 1
	anyFound := false
	for i := range sources {
		data, exists, readErr := readOne(sources[i].path)
		if readErr != nil {
			return failure(ports.Err, fmt.Errorf("read %s log: %w", sources[i].name, readErr))
		}
		if !exists {
			continue
		}
		anyFound = true
		sources[i].offset = int64(len(data))
		chunk := tailLinesBytes(data, lines)
		if multi {
			fmt.Fprintf(ports.Out, "==> %s (%s) <==\n", sources[i].name, sources[i].path)
		}
		if len(chunk) > 0 {
			if _, err := ports.Out.Write(chunk); err != nil {
				return failure(ports.Err, err)
			}
			if chunk[len(chunk)-1] != '\n' {
				fmt.Fprintln(ports.Out)
			}
		}
	}

	if !followFlag {
		if !anyFound {
			fmt.Fprintf(ports.Out, "no logs written yet for agent %s\n", targetName)
		}
		return ExitSuccess
	}

	lastPrintedSource := ""
	for {
		if ctx.Err() != nil {
			return ExitSuccess
		}
		ports.Sleep(defaultAgentLogFollowInterval)
		if ctx.Err() != nil {
			return ExitSuccess
		}
		for i := range sources {
			delta, nextOffset, exists, readErr := readDelta(sources[i].path, sources[i].offset)
			if readErr != nil || !exists {
				continue
			}
			sources[i].offset = nextOffset
			if len(delta) == 0 {
				continue
			}
			if multi && lastPrintedSource != sources[i].name {
				fmt.Fprintf(ports.Out, "==> %s <==\n", sources[i].name)
				lastPrintedSource = sources[i].name
			}
			if _, err := ports.Out.Write(delta); err != nil {
				return failure(ports.Err, err)
			}
		}
	}
}

// runAgentDown implements `kodema agent down [name]` (offline, idempotent).
func runAgentDown(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"agent", "down"})
	}
	var (
		projectFlag  string
		kindFlag     string
		stateDirFlag string
		outputFlag   string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&kindFlag, "--kind")
	spec.stringFlag(&stateDirFlag, "--state-dir")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	explicitKind := ""
	if seen["--kind"] {
		if len(positionals) > 0 {
			return usage(ports.Err, "--kind cannot be combined with a positional agent name")
		}
		k := strings.ToLower(strings.TrimSpace(kindFlag))
		if !isValidAgentKind(k) {
			return usage(ports.Err, fmt.Sprintf("unsupported agent kind %q (supported: opencode, claude, codex, pi)", kindFlag))
		}
		explicitKind = k
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if ports.Files == nil {
		return failure(ports.Err, errors.New("no filesystem is configured"))
	}
	agentsRoot, err := resolveAgentRootDir(stateDirFlag, deps)
	if err != nil {
		return failure(ports.Err, err)
	}
	targetName, code := resolveAgentTargetName(positionals, projectFlag, explicitKind, agentsRoot, config, ports, deps, "down")
	if code != ExitSuccess {
		return code
	}
	statePath := agentStatePath(agentsRoot, targetName)
	st, found, err := readAgentState(ports.Files, statePath)
	if err != nil {
		return failure(ports.Err, err)
	}
	if !found {
		view := agentDownView{
			Service:        targetName,
			Kind:           explicitKind,
			Status:         "stopped",
			AlreadyStopped: true,
		}
		return writeAgentDownOutput(ports, format, view)
	}

	rt := resolveAgentRuntime(ports, deps)
	kind := effectiveAgentKind(st)
	svcMarker := serviceProcessMarker(kind, st.Name)
	serviceWasAlive := st.ServicePID > 0 && rt.ProcessAlive(st.ServicePID, svcMarker)
	opencodeWasAlive := false
	ocMarker := ""
	if kind == agentKindOpenCode && st.OpenCodePID > 0 {
		ocMarker = opencodeProcessMarker(st.OpenCodePort)
		opencodeWasAlive = rt.ProcessAlive(st.OpenCodePID, ocMarker)
	}

	// Stop the Kodema service adapter first so it drains/closes its proxy before
	// opencode serve shuts down (when applicable).
	var stopErrs []error
	if serviceWasAlive {
		if err := rt.StopProcess(ctx, st.ServicePID, svcMarker); err != nil {
			stopErrs = append(stopErrs, fmt.Errorf("stop kodema service (pid %d): %w", st.ServicePID, err))
		}
	}
	if opencodeWasAlive {
		if err := rt.StopProcess(ctx, st.OpenCodePID, ocMarker); err != nil {
			stopErrs = append(stopErrs, fmt.Errorf("stop opencode serve (pid %d): %w", st.OpenCodePID, err))
		}
	}
	if len(stopErrs) > 0 {
		return failure(ports.Err, errors.Join(stopErrs...))
	}

	now := ports.Now().UTC()
	st.ServicePID = 0
	st.OpenCodePID = 0
	st.StoppedAt = &now
	if err := writeAgentState(ports.Files, statePath, st); err != nil {
		return failure(ports.Err, err)
	}

	view := agentDownView{
		Service:         st.Name,
		Kind:            kind,
		Project:         st.ProjectID,
		Status:          "stopped",
		AlreadyStopped:  !serviceWasAlive && !opencodeWasAlive,
		ServiceStopped:  serviceWasAlive,
		OpenCodeStopped: opencodeWasAlive,
	}
	return writeAgentDownOutput(ports, format, view)
}

func writeAgentDownOutput(ports Ports, format OutputFormat, view agentDownView) int {
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(view); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "service\t%s\n", view.Service)
	if view.Kind != "" {
		fmt.Fprintf(ports.Out, "kind\t%s\n", view.Kind)
	}
	if view.Project != "" {
		fmt.Fprintf(ports.Out, "project\t%s\n", view.Project)
	}
	statusText := view.Status
	if view.AlreadyStopped {
		statusText += " (already stopped)"
	}
	fmt.Fprintf(ports.Out, "status\t%s\n", statusText)
	return ExitSuccess
}
