// Package procutil provides process-group-isolated CLI execution, arbitrarily
// long JSON-line stream reading, and strict per-turn proxy environment
// isolation shared by Kodema's CLI harness drivers (Claude Code, Codex, Pi).
package procutil

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode"

	"github.com/optimiware/kodema/internal/apps/harness"
)

const (
	// DefaultGracePeriod is the wait between SIGTERM and SIGKILL sent to the
	// child process group (-pgid) on cancellation or Abort.
	DefaultGracePeriod = 3 * time.Second
	// DefaultMaxLineBytes bounds a single JSONL line (16 MiB, well above
	// bufio.Scanner's 64 KiB cap so large tool outputs never blow up parsing).
	DefaultMaxLineBytes = 16 << 20
	// DefaultMaxStderrBytes bounds retained stderr diagnostics.
	DefaultMaxStderrBytes = 256 << 10
)

// CommandBuilder constructs an *exec.Cmd for tests or custom runners.
type CommandBuilder func(name string, args ...string) *exec.Cmd

// RunSpec configures one CLI subprocess execution.
type RunSpec struct {
	Binary         string
	Args           []string
	Workdir        string
	Env            []string
	Stdin          io.Reader
	InitialSession string
	GracePeriod    time.Duration
	MaxLineBytes   int
	CommandBuilder CommandBuilder
}

// RunOutcome summarizes a finished CLI subprocess run.
type RunOutcome struct {
	ExitCode int
	Stderr   string
	Aborted  bool
}

type trackedProcess struct {
	pgid      int
	abortOnce sync.Once
	abortCh   chan struct{}
	doneCh    chan struct{}
}

func (p *trackedProcess) triggerAbort() {
	p.abortOnce.Do(func() {
		close(p.abortCh)
	})
}

// Tracker tracks active CLI subprocesses by run ID and dynamically bound
// session ID so Abort(ctx, sessionID) kills the entire child process group
// cleanly even when a session ID is discovered mid-stream.
type Tracker struct {
	seq atomic.Uint64

	mu        sync.Mutex
	byRun     map[uint64]*trackedProcess
	bySession map[string]*trackedProcess
}

// NewTracker constructs an empty Tracker.
func NewTracker() *Tracker {
	return &Tracker{
		byRun:     make(map[uint64]*trackedProcess),
		bySession: make(map[string]*trackedProcess),
	}
}

// BindSession associates an active run with a discovered session/thread ID so
// Abort(ctx, sessionID) can target its process group immediately.
func (t *Tracker) BindSession(runID uint64, sessionID string) {
	if t == nil {
		return
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return
	}
	t.mu.Lock()
	if proc, ok := t.byRun[runID]; ok {
		t.bySession[sessionID] = proc
	}
	t.mu.Unlock()
}

// Abort terminates the active process group associated with sessionID
// (SIGTERM -> grace period -> SIGKILL to -pgid) and waits until it exits or
// ctx expires.
func (t *Tracker) Abort(ctx context.Context, sessionID string) error {
	if t == nil {
		return nil
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return nil
	}
	t.mu.Lock()
	proc := t.bySession[sessionID]
	t.mu.Unlock()
	if proc == nil {
		return nil
	}
	proc.triggerAbort()
	if ctx == nil {
		<-proc.doneCh
		return nil
	}
	select {
	case <-proc.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Run spawns the CLI subprocess in its own Unix process group (Setpgid: true),
// streams stdout JSON lines (arbitrarily long up to MaxLineBytes) to onLine,
// captures bounded stderr, and guarantees clean process-group teardown
// (SIGTERM -> grace -> SIGKILL to -pgid) on ctx.Done() or Abort.
func (t *Tracker) Run(ctx context.Context, spec RunSpec, onLine func(runID uint64, line []byte)) (RunOutcome, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RunOutcome{}, err
	}
	binary := strings.TrimSpace(spec.Binary)
	if binary == "" {
		return RunOutcome{}, errors.New("cli harness binary path is empty")
	}
	for _, arg := range spec.Args {
		if strings.ContainsRune(arg, '\x00') {
			return RunOutcome{}, errors.New("cli harness argument contains NUL byte")
		}
	}

	grace := spec.GracePeriod
	if grace <= 0 {
		grace = DefaultGracePeriod
	}
	maxLine := spec.MaxLineBytes
	if maxLine <= 0 {
		maxLine = DefaultMaxLineBytes
	}

	builder := spec.CommandBuilder
	if builder == nil {
		builder = exec.Command
	}
	cmd := builder(binary, spec.Args...)
	if spec.Workdir != "" {
		cmd.Dir = spec.Workdir
	}
	if spec.Env != nil {
		cmd.Env = spec.Env
	}
	cmd.Stdin = spec.Stdin
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return RunOutcome{}, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return RunOutcome{}, fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return RunOutcome{}, fmt.Errorf("start %s: %w", binary, err)
	}

	pgid := cmd.Process.Pid
	runID := t.seq.Add(1)
	proc := &trackedProcess{
		pgid:    pgid,
		abortCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	t.register(runID, spec.InitialSession, proc)
	defer func() {
		t.unregister(runID, proc)
		close(proc.doneCh)
	}()

	var aborted atomic.Bool
	waitDone := make(chan struct{})
	watcherDone := make(chan struct{})
	var killMu sync.Mutex
	reaped := false

	go func() {
		defer close(watcherDone)
		select {
		case <-waitDone:
			return
		case <-ctx.Done():
			aborted.Store(true)
			killProcessGroup(pgid, grace, waitDone, &killMu, &reaped)
		case <-proc.abortCh:
			aborted.Store(true)
			killProcessGroup(pgid, grace, waitDone, &killMu, &reaped)
		}
	}()

	stderrBuf := newBoundedBuffer(DefaultMaxStderrBytes)
	var ioWG sync.WaitGroup
	ioWG.Add(1)
	go func() {
		defer ioWG.Done()
		_, _ = io.Copy(stderrBuf, stderrPipe)
	}()

	readErr := ReadJSONLines(stdoutPipe, maxLine, func(line []byte) {
		if onLine != nil {
			onLine(runID, line)
		}
	})
	ioWG.Wait()

	waitErr := waitAndSweepProcessGroup(cmd, pgid, waitDone, watcherDone, &killMu, &reaped)

	outcome := RunOutcome{
		Stderr:  strings.TrimSpace(string(stderrBuf.bytes())),
		Aborted: aborted.Load(),
	}

	if ctx.Err() != nil {
		return outcome, ctx.Err()
	}
	if outcome.Aborted {
		return outcome, errors.New("harness process aborted")
	}
	if waitErr != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
			outcome.ExitCode = exitErr.ExitCode()
			if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
				return outcome, fmt.Errorf("%s terminated by signal %s", binary, ws.Signal())
			}
			return outcome, nil
		}
		return outcome, fmt.Errorf("wait %s: %w", binary, waitErr)
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return outcome, fmt.Errorf("read %s stdout: %w", binary, readErr)
	}
	return outcome, nil
}

func (t *Tracker) register(runID uint64, initialSession string, proc *trackedProcess) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.byRun[runID] = proc
	if s := strings.TrimSpace(initialSession); s != "" {
		t.bySession[s] = proc
	}
	t.mu.Unlock()
}

func (t *Tracker) unregister(runID uint64, proc *trackedProcess) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.byRun, runID)
	for sid, existing := range t.bySession {
		if existing == proc {
			delete(t.bySession, sid)
		}
	}
	t.mu.Unlock()
}

// ValidateFlagValue rejects CLI flag values (such as model or provider names)
// that begin with '-' (option injection) or contain whitespace or control
// characters (NUL, CR, LF, spaces, etc.). An empty value is allowed.
func ValidateFlagValue(label, value string) error {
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

// ReadJSONLines reads arbitrarily long newline-delimited lines from r using
// bufio.Reader (no 64 KiB scanner limit). Lines exceeding maxLineBytes are
// safely drained and skipped without crashing or OOMing the caller.
func ReadJSONLines(r io.Reader, maxLineBytes int, onLine func(line []byte)) error {
	if maxLineBytes <= 0 {
		maxLineBytes = DefaultMaxLineBytes
	}
	br := bufio.NewReaderSize(r, 64*1024)
	var accum bytes.Buffer
	oversized := false

	for {
		chunk, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !oversized {
				if accum.Len()+len(chunk) > maxLineBytes {
					oversized = true
					accum.Reset()
				} else {
					accum.Write(chunk)
				}
			}
			continue
		}

		if !oversized {
			var line []byte
			if accum.Len() > 0 {
				if accum.Len()+len(chunk) <= maxLineBytes {
					accum.Write(chunk)
					line = accum.Bytes()
				} else {
					oversized = true
				}
			} else if len(chunk) <= maxLineBytes {
				line = chunk
			} else {
				oversized = true
			}
			if !oversized && len(line) > 0 {
				trimmed := bytes.TrimRight(line, "\r\n")
				if len(trimmed) > 0 && onLine != nil {
					onLine(trimmed)
				}
			}
		}
		accum.Reset()
		oversized = false

		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

// strippedEnvKeys lists upstream LLM credentials, cloud/provider credentials,
// routing overrides, Kodema secrets, and ambient proxy variables that MUST be
// stripped from CLI harness child environments so real upstream keys never leak
// and loopback proxying cannot be hijacked. In addition, ALL `KODEMA_*`
// (case-insensitive prefix) variables are stripped unconditionally before
// injecting `KODEMA_HARNESS_PROXY_URL`.
var strippedEnvKeys = map[string]bool{
	"ANTHROPIC_API_KEY":                 true,
	"ANTHROPIC_AUTH_TOKEN":              true,
	"ANTHROPIC_OAUTH_TOKEN":             true,
	"ANTHROPIC_BASE_URL":                true,
	"ANTHROPIC_BEDROCK_BASE_URL":        true,
	"ANTHROPIC_VERTEX_BASE_URL":         true,
	"ANTHROPIC_FOUNDRY_API_KEY":         true,
	"ANTHROPIC_CUSTOM_HEADERS":          true,
	"CLAUDE_CODE_OAUTH_TOKEN":           true,
	"CLAUDE_CODE_USE_BEDROCK":           true,
	"CLAUDE_CODE_USE_VERTEX":            true,
	"CLAUDE_CODE_USE_FOUNDRY":           true,
	"OPENAI_API_KEY":                    true,
	"OPENAI_BASE_URL":                   true,
	"OPENAI_API_BASE":                   true,
	"OPENAI_ORG_ID":                     true,
	"OPENAI_PROJECT_ID":                 true,
	"AZURE_OPENAI_API_KEY":              true,
	"AZURE_OPENAI_BASE_URL":             true,
	"CODEX_API_KEY":                     true,
	"CODEX_HOME":                        true,
	"GEMINI_API_KEY":                    true,
	"GOOGLE_API_KEY":                    true,
	"GOOGLE_APPLICATION_CREDENTIALS":    true,
	"VERTEX_API_KEY":                    true,
	"AWS_ACCESS_KEY_ID":                 true,
	"AWS_SECRET_ACCESS_KEY":             true,
	"AWS_SESSION_TOKEN":                 true,
	"AWS_BEARER_TOKEN_BEDROCK":          true,
	"AWS_PROFILE":                       true,
	"OPENROUTER_API_KEY":                true,
	"OPENCODE_API_KEY":                  true,
	"OPENCODE_BASE_URL":                 true,
	"OPENCODE_PASSWORD":                 true,
	"PI_API_KEY":                        true,
	"PI_BASE_URL":                       true,
	"PI_CODING_AGENT_API_KEY":           true,
	"PI_CODING_AGENT_DIR":               true,
	"PI_CODING_AGENT_SESSION_DIR":       true,
	"DEEPSEEK_API_KEY":                  true,
	"MISTRAL_API_KEY":                   true,
	"GROQ_API_KEY":                      true,
	"XAI_API_KEY":                       true,
	"CEREBRAS_API_KEY":                  true,
	"TOGETHER_API_KEY":                  true,
	"FIREWORKS_API_KEY":                 true,
	"NVIDIA_API_KEY":                    true,
	"MOONSHOT_API_KEY":                  true,
	"MINIMAX_API_KEY":                   true,
	"KIMI_API_KEY":                      true,
	"AI_GATEWAY_API_KEY":                true,
	"CLOUDFLARE_API_KEY":                true,
	"HF_TOKEN":                          true,
	"KODEMA_TOKEN":                      true,
	"KODEMA_CREDENTIAL_FILE":            true,
	"KODEMA_OPENCODE_PASSWORD":          true,
	"KODEMA_OPENCODE_PASSWORD_FILE":     true,
	"KODEMA_OPENCODE_LLM_PROXY_API_KEY": true,
	"HTTP_PROXY":                        true,
	"HTTPS_PROXY":                       true,
	"ALL_PROXY":                         true,
	"http_proxy":                        true,
	"https_proxy":                       true,
	"all_proxy":                         true,
	"NO_PROXY":                          true,
	"no_proxy":                          true,
}

func isStrippedEnvKey(key string) bool {
	upper := strings.ToUpper(key)
	if strings.HasPrefix(upper, "KODEMA_") {
		return true
	}
	return strippedEnvKeys[key] || strippedEnvKeys[upper]
}

// BuildCLIEnv constructs an isolated child environment for one CLI harness
// turn: strips conflicting upstream credentials, all KODEMA_* variables,
// routing overrides, and ambient proxy vars, and wires the per-turn loopback
// proxy URLs and ephemeral turn token.
func BuildCLIEnv(baseEnv []string, driverName string, proxy harness.TurnProxyBinding) []string {
	if baseEnv == nil {
		baseEnv = os.Environ()
	}
	out := make([]string, 0, len(baseEnv)+12)
	for _, entry := range baseEnv {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || isStrippedEnvKey(key) {
			continue
		}
		out = append(out, entry)
	}

	out = append(out, "NO_PROXY=127.0.0.1,localhost,::1")

	if proxy.BaseURL != "" && proxy.Token != "" {
		out = append(out, "KODEMA_HARNESS_PROXY_URL="+proxy.BaseURL)
		switch driverName {
		case "claude":
			out = append(out,
				"ANTHROPIC_BASE_URL="+proxy.AnthropicBaseURL,
				"ANTHROPIC_API_KEY="+proxy.Token,
			)
		case "codex":
			out = append(out,
				"OPENAI_BASE_URL="+proxy.OpenAIBaseURL,
				"OPENAI_API_KEY="+proxy.Token,
				"CODEX_API_KEY="+proxy.Token,
			)
		case "pi":
			out = append(out,
				"ANTHROPIC_BASE_URL="+proxy.AnthropicBaseURL,
				"ANTHROPIC_API_KEY="+proxy.Token,
				"OPENAI_BASE_URL="+proxy.OpenAIBaseURL,
				"OPENAI_API_KEY="+proxy.Token,
				"GEMINI_API_KEY="+proxy.Token,
				"PI_BASE_URL="+proxy.BaseURL,
				"PI_API_KEY="+proxy.Token,
			)
		}
	}
	return out
}

// readOnlyStrippedEnvKeys lists VCS/Git/SSH push credentials and registry
// publish tokens stripped from read-only CLI turns in addition to BuildCLIEnv's
// LLM/Kodema/proxy stripping. All GIT_* and SSH_* variables are also stripped
// unconditionally before injecting safe non-interactive Git defaults.
var readOnlyStrippedEnvKeys = map[string]bool{
	"GITHUB_TOKEN":         true,
	"GH_TOKEN":             true,
	"GH_ENTERPRISE_TOKEN":  true,
	"GITLAB_TOKEN":         true,
	"GL_TOKEN":             true,
	"BITBUCKET_TOKEN":      true,
	"GITEA_TOKEN":          true,
	"NPM_TOKEN":            true,
	"NODE_AUTH_TOKEN":      true,
	"PYPI_TOKEN":           true,
	"TWINE_PASSWORD":       true,
	"CARGO_REGISTRY_TOKEN": true,
	"DOCKER_AUTH_CONFIG":   true,
	"NETRC":                true,
	"KUBECONFIG":           true,
}

func isReadOnlyStrippedEnvKey(key string) bool {
	upper := strings.ToUpper(key)
	if strings.HasPrefix(upper, "GIT_") || strings.HasPrefix(upper, "SSH_") {
		return true
	}
	return readOnlyStrippedEnvKeys[key] || readOnlyStrippedEnvKeys[upper]
}

// BuildReadOnlyCLIEnv constructs a strictly sanitized child environment for
// read-only chat/plan turns: strips all LLM/Kodema/proxy vars (via BuildCLIEnv)
// plus Git/SSH/VCS push credentials and registry tokens, and pins Git to
// non-interactive, hook-free, SSH-disabled settings.
func BuildReadOnlyCLIEnv(baseEnv []string, driverName string, proxy harness.TurnProxyBinding) []string {
	cliEnv := BuildCLIEnv(baseEnv, driverName, proxy)
	out := make([]string, 0, len(cliEnv)+4)
	for _, entry := range cliEnv {
		key, _, ok := strings.Cut(entry, "=")
		if !ok || isReadOnlyStrippedEnvKey(key) {
			continue
		}
		out = append(out, entry)
	}
	out = append(out,
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_SSH_COMMAND=/bin/false",
	)
	return out
}

// HasBudgetExceededMarker reports whether an error message or stderr text
// explicitly indicates a Kodema budget_exceeded rejection (without matching
// bare transient upstream HTTP 429 rate-limit messages).
func HasBudgetExceededMarker(text string) bool {
	lower := strings.ToLower(text)
	return strings.Contains(lower, "budget_exceeded") ||
		strings.Contains(lower, "budget exceeded")
}

// ClassifyRunError maps a CLI subprocess outcome, optional stream-level error,
// and runner error into a redacted, budget/non-transient-classified error.
func ClassifyRunError(ctx context.Context, driverName, turnErrPrefix string, proxy harness.TurnProxyBinding, outcome RunOutcome, streamErr string, runErr error) error {
	if runErr != nil {
		if proxy.IsBudgetExceeded() || HasBudgetExceededMarker(outcome.Stderr) || HasBudgetExceededMarker(runErr.Error()) {
			return fmt.Errorf("%w: %v", harness.ErrBudgetExceeded, runErr)
		}
		if ctx.Err() == nil && !outcome.Aborted {
			if proxyDetail, ok := proxy.LastNonTransientError(); ok {
				return fmt.Errorf("%w: %v (%s)", harness.ErrNonTransientTurn, runErr, proxyDetail)
			}
			if harness.IsNonTransientProviderErrorText(outcome.Stderr) || harness.IsNonTransientProviderErrorText(runErr.Error()) {
				return fmt.Errorf("%w: %v", harness.ErrNonTransientTurn, runErr)
			}
		}
		return runErr
	}
	classify := func(msg, rawPrimary, rawSecondary string) error {
		if proxy.IsBudgetExceeded() || HasBudgetExceededMarker(rawPrimary) || HasBudgetExceededMarker(rawSecondary) {
			return fmt.Errorf("%w: %s", harness.ErrBudgetExceeded, msg)
		}
		if proxyDetail, ok := proxy.LastNonTransientError(); ok {
			return fmt.Errorf("%w: %s (%s)", harness.ErrNonTransientTurn, msg, proxyDetail)
		}
		if harness.IsNonTransientProviderErrorText(rawPrimary) || harness.IsNonTransientProviderErrorText(rawSecondary) {
			return fmt.Errorf("%w: %s", harness.ErrNonTransientTurn, msg)
		}
		return errors.New(msg)
	}
	if streamErr != "" {
		return classify(fmt.Sprintf("%s: %s", turnErrPrefix, harness.RedactSecrets(streamErr)), streamErr, outcome.Stderr)
	}
	if outcome.ExitCode != 0 {
		stderrDiag := harness.RedactSecrets(outcome.Stderr)
		base := fmt.Sprintf("%s exited with code %d", driverName, outcome.ExitCode)
		if stderrDiag != "" {
			base += ": " + stderrDiag
		}
		return classify(base, outcome.Stderr, "")
	}
	return nil
}

type boundedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rem := b.limit - b.buf.Len()
	if rem > 0 {
		if len(p) > rem {
			_, _ = b.buf.Write(p[:rem])
		} else {
			_, _ = b.buf.Write(p)
		}
	}
	return len(p), nil
}

func (b *boundedBuffer) bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}
