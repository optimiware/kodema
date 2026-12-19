package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultStepRoot               = "/kodema"
	defaultStepCaptureMaxBytes    = 4 * 1024 * 1024
	defaultStepKVContentType      = "text/plain; charset=utf-8"
	stepCaptureGracefulStopWindow = 5 * time.Second
)

// stepDirCreator is an optional FileSystem extension (implemented by
// userlandfs.FileSystem) that creates parent directories with a specific mode
// before writing step outputs.
type stepDirCreator interface {
	MkdirAll(name string, perm fs.FileMode) error
}

// runStep dispatches `kodema step <in|out|checkout|capture|push-work|merge>`.
func runStep(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "step requires a subcommand (in, out, checkout, capture, push-work, merge)")
	}
	switch args[0] {
	case "help", "--help", "-h":
		return runHelp(ports.Out, ports.Err, append([]string{"step"}, args[1:]...))
	case "in":
		if hasStepHelpFlag("in", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "in"})
		}
		return runStepIn(ctx, args[1:], ports)
	case "out":
		if hasStepHelpFlag("out", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "out"})
		}
		return runStepOut(ctx, config, args[1:], ports, deps)
	case "checkout":
		if hasStepHelpFlag("checkout", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "checkout"})
		}
		return runStepCheckout(ctx, args[1:], ports, deps)
	case "capture":
		if hasStepHelpFlag("capture", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "capture"})
		}
		return runStepCapture(ctx, config, args[1:], ports, deps)
	case "push-work":
		if hasStepHelpFlag("push-work", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "push-work"})
		}
		return runStepPushWork(ctx, args[1:], ports, deps)
	case "merge":
		if hasStepHelpFlag("merge", args[1:]) {
			return runHelp(ports.Out, ports.Err, []string{"step", "merge"})
		}
		return runStepMerge(ctx, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown step subcommand %q (want in, out, checkout, capture, push-work, or merge)", args[0]))
	}
}

// hasStepHelpFlag checks for -h or --help before "--", skipping values of
// subcommand value flags so values such as `--default --help` are not treated
// as a help request.
func hasStepHelpFlag(subcmd string, args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			continue
		}
		if !strings.Contains(arg, "=") && isStepValueFlag(subcmd, arg) {
			i++
		}
	}
	return false
}

func isStepValueFlag(subcmd, flagName string) bool {
	switch subcmd {
	case "in":
		return flagName == "--default" || flagName == "--root"
	case "out":
		return flagName == "--from-file" || flagName == "--content-type" || flagName == "--project" || flagName == "-p" || flagName == "--root"
	case "checkout":
		return flagName == "--repo" || flagName == "--from" || flagName == "--branch" || flagName == "--commit" || flagName == "--ref" || flagName == "--depth" || flagName == "--root"
	case "capture":
		return flagName == "--workdir" || flagName == "--content-type" || flagName == "--max-bytes" || flagName == "--project" || flagName == "-p" || flagName == "--root"
	case "push-work":
		return flagName == "--repo" || flagName == "--branch" || flagName == "--root" || flagName == "--summary-ref"
	case "merge":
		return flagName == "--repo" || flagName == "--target-ref" || flagName == "--from" || flagName == "--branch" || flagName == "--commit" || flagName == "--decision-id" || flagName == "--root"
	default:
		return false
	}
}

// runStepIn reads `<root>/inputs/<key>` or `<root>/outputs/<action>/<key>`,
// strips at most one trailing newline, and writes the value to ports.Out.
func runStepIn(_ context.Context, args []string, ports Ports) int {
	var (
		defaultVal string
		rootFlag   string
	)
	spec := newArgSpec()
	spec.stringFlag(&defaultVal, "--default")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 {
		return usage(ports.Err, "step in requires exactly one <key|action.key> argument")
	}
	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	target := positionals[0]
	filePath, err := resolveStepInPath(root, target)
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	data, err := stepReadFile(ports.Files, filePath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			if seen["--default"] {
				if _, werr := io.WriteString(ports.Out, defaultVal); werr != nil {
					return failure(ports.Err, werr)
				}
				return ExitSuccess
			}
			return failure(ports.Err, fmt.Errorf("step in %q: value not found (%s)", target, filePath))
		}
		return failure(ports.Err, fmt.Errorf("step in %q: %w", target, err))
	}

	value := stripOneTrailingNewline(data)
	if _, err := io.WriteString(ports.Out, value); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

// runStepOut writes `<root>/outputs/$KODEMA_ACTION/<key>` from a literal
// argument, file, or standard input, optionally uploading bytes to KV first.
func runStepOut(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	var (
		fromFile    string
		useStdin    bool
		useKV       bool
		contentType string
		projectFlag string
		rootFlag    string
	)
	spec := newArgSpec()
	spec.stringFlag(&fromFile, "--from-file")
	spec.boolFlag(&useStdin, "--stdin")
	spec.boolFlag(&useKV, "--kv")
	spec.stringFlag(&contentType, "--content-type")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) == 0 {
		return usage(ports.Err, "step out requires a <key> argument")
	}
	if len(positionals) > 2 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[2]))
	}
	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	key := positionals[0]
	if _, err := id.ParseOutputKey(key); err != nil {
		return usage(ports.Err, fmt.Sprintf("invalid output key %q: %v", key, err))
	}
	action, err := resolveStepAction(deps)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if seen["--content-type"] && strings.TrimSpace(contentType) == "" {
		return usage(ports.Err, "--content-type requires a non-empty value")
	}

	hasLiteral := len(positionals) == 2
	hasFromFile := seen["--from-file"]
	sources := 0
	if hasLiteral {
		sources++
	}
	if hasFromFile {
		sources++
	}
	if useStdin {
		sources++
	}
	if sources == 0 {
		return usage(ports.Err, "step out requires a [value] argument, --from-file <path>, or --stdin")
	}
	if sources > 1 {
		return usage(ports.Err, "step out accepts only one of [value], --from-file, or --stdin")
	}

	var data []byte
	switch {
	case hasLiteral:
		data = []byte(positionals[1])
	case hasFromFile:
		if strings.TrimSpace(fromFile) == "" || strings.ContainsRune(fromFile, '\x00') || hasControlRune(fromFile) {
			return usage(ports.Err, "--from-file requires a valid path")
		}
		if useKV {
			data, err = stepReadRegularFile(ports.Files, fromFile, api.MaxKVValueBytes+1)
		} else {
			data, err = stepReadFile(ports.Files, fromFile)
		}
		if err != nil {
			return failure(ports.Err, fmt.Errorf("read %q: %w", fromFile, err))
		}
	case useStdin:
		if ports.In == nil {
			return usage(ports.Err, "step out --stdin requires standard input")
		}
		if useKV {
			data, err = io.ReadAll(io.LimitReader(ports.In, api.MaxKVValueBytes+1))
		} else {
			data, err = io.ReadAll(ports.In)
		}
		if err != nil {
			return failure(ports.Err, fmt.Errorf("read standard input: %w", err))
		}
	}

	outBytes := data
	if useKV {
		kvKey, kvErr := stepKVPut(ctx, config, ports, deps, projectFlag, data, strings.TrimSpace(contentType))
		if kvErr != nil {
			return failure(ports.Err, kvErr)
		}
		outBytes = []byte(kvKey)
	}

	if err := stepWriteOutput(ports.Files, root, action, key, outBytes); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

// runStepCapture runs `<cmd...>`, tees stdout/stderr live while capturing a
// bounded combined buffer, uploads the capture to KV, writes the KV key to
// `<root>/outputs/$KODEMA_ACTION/<output-key>` even on non-zero child exit,
// and preserves the child's exact exit code.
func runStepCapture(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	leftArgs, cmdArgs, hasDashDash := splitStepCaptureArgs(args)

	var (
		workdir     string
		contentType string
		maxBytesRaw string
		projectFlag string
		rootFlag    string
	)
	spec := newArgSpec()
	spec.stringFlag(&workdir, "--workdir")
	spec.stringFlag(&contentType, "--content-type")
	spec.stringFlag(&maxBytesRaw, "--max-bytes")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(leftArgs)
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	if !hasDashDash {
		if len(positionals) < 2 {
			return usage(ports.Err, "step capture requires <output-key> -- <cmd...>")
		}
		cmdArgs = positionals[1:]
		positionals = positionals[:1]
	}
	if len(positionals) != 1 {
		if len(positionals) == 0 {
			return usage(ports.Err, "step capture requires an <output-key> argument")
		}
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q before --", positionals[1]))
	}
	if len(cmdArgs) == 0 {
		return usage(ports.Err, "step capture requires a command after --")
	}

	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	outputKey := positionals[0]
	if _, err := id.ParseOutputKey(outputKey); err != nil {
		return usage(ports.Err, fmt.Sprintf("invalid output key %q: %v", outputKey, err))
	}
	action, err := resolveStepAction(deps)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if seen["--workdir"] && (strings.TrimSpace(workdir) == "" || strings.ContainsRune(workdir, '\x00') || hasControlRune(workdir)) {
		return usage(ports.Err, "--workdir requires a valid non-empty path")
	}
	if seen["--content-type"] && strings.TrimSpace(contentType) == "" {
		return usage(ports.Err, "--content-type requires a non-empty value")
	}
	maxBytes := defaultStepCaptureMaxBytes
	if seen["--max-bytes"] {
		parsed, parseErr := strconv.Atoi(strings.TrimSpace(maxBytesRaw))
		if parseErr != nil || parsed <= 0 {
			return usage(ports.Err, fmt.Sprintf("--max-bytes %q must be a positive integer", maxBytesRaw))
		}
		if parsed > api.MaxKVValueBytes {
			return usage(ports.Err, fmt.Sprintf("--max-bytes %d exceeds maximum KV object size (%d bytes)", parsed, api.MaxKVValueBytes))
		}
		maxBytes = parsed
	}
	if ports.Client == nil {
		if cfgErr := config.Validate(); cfgErr != nil {
			return usage(ports.Err, cfgErr.Error())
		}
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	if strings.TrimSpace(config.ServerURL) != "" {
		if cfgErr := config.Validate(); cfgErr != nil {
			return usage(ports.Err, cfgErr.Error())
		}
	}
	if resolveProject(projectFlag, config, ports, deps) == "" && strings.TrimSpace(resolveEnv(deps)("KODEMA_EXECUTION")) == "" {
		return failure(ports.Err, fmt.Errorf("kv upload requires --project <id>, KODEMA_PROJECT, or an active Kodema execution (KODEMA_EXECUTION)"))
	}

	captureBuf := newBoundedCaptureBuffer(maxBytes)
	stdoutWriter := io.MultiWriter(ports.Out, captureBuf)
	stderrWriter := io.MultiWriter(ports.Err, captureBuf)

	execFn := deps.StepExec
	if execFn == nil {
		execFn = func(runCtx context.Context, dir string, argv []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
			return runDefaultStepExec(runCtx, dir, argv, deps, stdin, stdout, stderr)
		}
	}

	exitCode, execErr := execFn(ctx, workdir, cmdArgs, ports.In, stdoutWriter, stderrWriter)
	if execErr != nil {
		return failure(ports.Err, fmt.Errorf("step capture failed to run %q: %w", cmdArgs[0], execErr))
	}

	captured := captureBuf.Bytes(api.MaxKVValueBytes)
	saveErr := func() error {
		kvKey, kvErr := stepKVPut(ctx, config, ports, deps, projectFlag, captured, strings.TrimSpace(contentType))
		if kvErr != nil {
			return kvErr
		}
		return stepWriteOutput(ports.Files, root, action, outputKey, []byte(kvKey))
	}()

	if exitCode != ExitSuccess {
		if saveErr != nil {
			fmt.Fprintf(ports.Err, "warning: step capture failed to save output %q: %v\n", outputKey, saveErr)
		}
		return exitCode
	}
	if saveErr != nil {
		return failure(ports.Err, saveErr)
	}
	return ExitSuccess
}

// splitStepCaptureArgs splits args at the first standalone "--" separator,
// skipping values of step capture's own flags so a flag value cannot be
// misread as the command separator.
func splitStepCaptureArgs(args []string) ([]string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return args[:i], args[i+1:], true
		}
		if strings.HasPrefix(arg, "-") && arg != "-" && !strings.Contains(arg, "=") && isStepValueFlag("capture", arg) {
			i++
		}
	}
	return args, nil, false
}

// runDefaultStepExec runs cmdArgs via os/exec without a shell, streaming
// stdout/stderr to the given writers and preserving the child's exact exit
// code. Launch errors return (-1, err); normal or non-zero child exits return
// (exitCode, nil).
func runDefaultStepExec(ctx context.Context, dir string, cmdArgs []string, deps CommandDeps, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	cmd := exec.Command(cmdArgs[0], cmdArgs[1:]...)
	if dir != "" {
		cmd.Dir = dir
	}
	if deps.Environ != nil {
		cmd.Env = deps.Environ()
	}
	cmd.Stdin = stdin
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		return -1, err
	}

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	var waitErr error
	select {
	case waitErr = <-waitDone:
	case <-ctx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		timer := time.NewTimer(stepCaptureGracefulStopWindow)
		select {
		case waitErr = <-waitDone:
			timer.Stop()
		case <-timer.C:
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			waitErr = <-waitDone
		}
	}

	if waitErr == nil {
		return ExitSuccess, nil
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return childExitCode(waitErr, nil), nil
	}
	return -1, waitErr
}

// boundedCaptureBuffer stores at most limit bytes concurrently across stdout
// and stderr writers while always returning (len(p), nil) so downstream live
// streaming via io.MultiWriter is never interrupted.
type boundedCaptureBuffer struct {
	mu        sync.Mutex
	limit     int
	buf       bytes.Buffer
	truncated bool
}

func newBoundedCaptureBuffer(limit int) *boundedCaptureBuffer {
	return &boundedCaptureBuffer{limit: limit}
}

func (b *boundedCaptureBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.truncated {
		remaining := b.limit - b.buf.Len()
		if len(p) <= remaining {
			_, _ = b.buf.Write(p)
		} else {
			if remaining > 0 {
				_, _ = b.buf.Write(p[:remaining])
			}
			b.truncated = true
		}
	}
	return len(p), nil
}

// Bytes returns a copy of the captured output, appending a truncation notice
// when output exceeded the configured bound. maxTotal bounds the returned
// slice (including notice) so KV uploads remain within server payload limits.
func (b *boundedCaptureBuffer) Bytes(maxTotal int) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.truncated {
		out := make([]byte, b.buf.Len())
		copy(out, b.buf.Bytes())
		return out
	}
	notice := fmt.Sprintf("\n[kodema step capture: output truncated after %d bytes]\n", b.limit)
	body := b.buf.Bytes()
	if maxTotal > 0 && len(body)+len(notice) > maxTotal {
		keep := maxTotal - len(notice)
		if keep < 0 {
			keep = 0
		}
		body = body[:keep]
	}
	out := make([]byte, 0, len(body)+len(notice))
	out = append(out, body...)
	out = append(out, notice...)
	return out
}

func resolveStepRoot(rootFlag string, seen bool) (string, error) {
	if !seen {
		return defaultStepRoot, nil
	}
	if strings.TrimSpace(rootFlag) == "" || strings.ContainsRune(rootFlag, '\x00') || hasControlRune(rootFlag) {
		return "", fmt.Errorf("invalid --root %q", rootFlag)
	}
	return filepath.Clean(rootFlag), nil
}

func resolveStepAction(deps CommandDeps) (string, error) {
	action := resolveEnv(deps)("KODEMA_ACTION")
	if action == "" {
		return "", fmt.Errorf("KODEMA_ACTION is not set")
	}
	if _, err := id.ParseActionName(action); err != nil {
		return "", fmt.Errorf("invalid KODEMA_ACTION %q: %v", action, err)
	}
	return action, nil
}

func resolveStepInPath(root, target string) (string, error) {
	if target == "" {
		return "", fmt.Errorf("step in key must not be empty")
	}
	if strings.ContainsRune(target, '\x00') || hasControlRune(target) {
		return "", fmt.Errorf("invalid step in key %q", target)
	}
	if action, key, hasDot := strings.Cut(target, "."); hasDot {
		if _, err := id.ParseActionName(action); err != nil {
			return "", fmt.Errorf("invalid action name in %q: %v", target, err)
		}
		if _, err := id.ParseOutputKey(key); err != nil {
			return "", fmt.Errorf("invalid output key in %q: %v", target, err)
		}
		return stepActionOutputPath(root, action, key)
	}
	if _, err := id.ParseInputKey(target); err != nil {
		return "", fmt.Errorf("invalid input key %q: %v", target, err)
	}
	return stepInputPath(root, target)
}

func stepInputPath(root, key string) (string, error) {
	if _, err := id.ParseInputKey(key); err != nil {
		return "", fmt.Errorf("invalid input key %q: %v", key, err)
	}
	target := filepath.Join(root, "inputs", key)
	if err := ensureStepPathWithinRoot(root, target); err != nil {
		return "", err
	}
	return target, nil
}

func stepActionOutputPath(root, action, key string) (string, error) {
	if _, err := id.ParseActionName(action); err != nil {
		return "", fmt.Errorf("invalid action name %q: %v", action, err)
	}
	if _, err := id.ParseOutputKey(key); err != nil {
		return "", fmt.Errorf("invalid output key %q: %v", key, err)
	}
	target := filepath.Join(root, "outputs", action, key)
	if err := ensureStepPathWithinRoot(root, target); err != nil {
		return "", err
	}
	return target, nil
}

func ensureStepPathWithinRoot(root, target string) error {
	cleanRoot := filepath.Clean(root)
	cleanTarget := filepath.Clean(target)
	rel, err := filepath.Rel(cleanRoot, cleanTarget)
	if err != nil {
		return fmt.Errorf("path %q escapes root %q", target, root)
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("path %q escapes root %q", target, root)
	}
	return nil
}

func stripOneTrailingNewline(data []byte) string {
	s := string(data)
	if strings.HasSuffix(s, "\r\n") {
		return s[:len(s)-2]
	}
	if strings.HasSuffix(s, "\n") {
		return s[:len(s)-1]
	}
	return s
}

func stepReadFile(files FileSystem, path string) ([]byte, error) {
	if files != nil {
		return files.ReadFile(path)
	}
	return os.ReadFile(path)
}

func stepReadRegularFile(files FileSystem, path string, limit int64) ([]byte, error) {
	if files != nil {
		return files.ReadRegularFile(path, limit)
	}
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	return io.ReadAll(io.LimitReader(file, limit))
}

func stepReadOptionalValue(files FileSystem, path string) (string, bool, error) {
	data, err := stepReadFile(files, path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", false, nil
		}
		return "", false, err
	}
	return stripOneTrailingNewline(data), true, nil
}

func stepWriteOutput(files FileSystem, root, action, key string, data []byte) error {
	target, err := stepActionOutputPath(root, action, key)
	if err != nil {
		return err
	}
	dir := filepath.Dir(target)
	if files != nil {
		if creator, ok := files.(stepDirCreator); ok {
			if err := creator.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("create output directory %q: %w", dir, err)
			}
		}
		if err := files.ReplaceFile(target, data, 0o644); err != nil {
			return fmt.Errorf("write output %q: %w", target, err)
		}
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create output directory %q: %w", dir, err)
	}
	if err := os.WriteFile(target, data, 0o644); err != nil {
		return fmt.Errorf("write output %q: %w", target, err)
	}
	return nil
}

func stepKVPut(ctx context.Context, config Config, ports Ports, deps CommandDeps, projectFlag string, data []byte, contentType string) (string, error) {
	if len(data) > api.MaxKVValueBytes {
		return "", fmt.Errorf("kv value exceeds maximum allowed size of %d bytes", api.MaxKVValueBytes)
	}
	if ports.Client == nil {
		if err := config.Validate(); err != nil {
			return "", err
		}
		return "", fmt.Errorf("no public client is configured")
	}
	if strings.TrimSpace(config.ServerURL) != "" {
		if err := config.Validate(); err != nil {
			return "", err
		}
	}
	projectID, err := resolveKVProject(ctx, projectFlag, config, ports, deps)
	if err != nil {
		return "", err
	}
	if projectID == "" {
		return "", fmt.Errorf("kv upload requires --project <id>, KODEMA_PROJECT, or an active Kodema execution (KODEMA_EXECUTION)")
	}
	if contentType == "" {
		contentType = defaultStepKVContentType
	}
	res, err := client.KVPut(ctx, ports.Client, projectID, data, contentType)
	if err != nil {
		return "", err
	}
	return res.Key, nil
}
