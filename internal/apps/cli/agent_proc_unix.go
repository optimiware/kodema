//go:build unix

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
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultAgentStopGrace = 5 * time.Second
	defaultAgentStopPoll  = 50 * time.Millisecond
	defaultAgentKillWait  = time.Second
	maxProcFileBytes      = 128 * 1024
)

type processInspectState int

const (
	processInspectUnavailable processInspectState = iota
	processInspectNotFound
	processInspectZombie
	processInspectRunning
)

type processInspection struct {
	state processInspectState
	pgid  int
	argv  []string
}

// Package-level hooks for deterministic unit tests; production uses the real OS.
var (
	inspectProcessHook = inspectProcess
	pidExistsHook      = pidExists
	signalProcessHook  = signalAgentTarget
	agentStopGrace     = defaultAgentStopGrace
	agentStopPoll      = defaultAgentStopPoll
	agentKillWait      = defaultAgentKillWait
)

func checkPrivateAgentDir(cleaned string) error {
	info, err := os.Lstat(cleaned)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat agent directory %q: %w", cleaned, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("agent path %q is not a directory", cleaned)
	}
	if info.Mode().Perm() == 0o700 {
		return nil
	}
	return validatePrivateAgentDirMutable(cleaned, info)
}

func validatePrivateAgentDirMutable(cleaned string, info fs.FileInfo) error {
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && stat.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf(
			"agent directory %q has mode %04o and is owned by another user, so it cannot be restricted to 0700; use a dedicated 0700 subdirectory",
			cleaned, info.Mode().Perm(),
		)
	}
	if isSharedAgentDir(cleaned, info) {
		return fmt.Errorf(
			"agent directory %q has mode %04o and cannot be restricted to 0700; use a dedicated 0700 subdirectory",
			cleaned, info.Mode().Perm(),
		)
	}
	return nil
}

func isSharedAgentDir(dir string, info fs.FileInfo) bool {
	if info.Mode()&os.ModeSticky != 0 {
		return true
	}
	canonical := canonicalAgentDirPath(dir)
	if canonical == string(filepath.Separator) {
		return true
	}
	var shared []string
	if tmp := os.TempDir(); tmp != "" {
		shared = append(shared, tmp)
	}
	shared = append(shared, "/tmp", "/var/tmp")
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		shared = append(shared, home)
	}
	if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
		shared = append(shared, cfgDir)
	}
	for _, candidate := range shared {
		if canonical == canonicalAgentDirPath(candidate) {
			return true
		}
	}
	return false
}

func canonicalAgentDirPath(path string) string {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = filepath.Clean(path)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(abs)
}

func ensurePrivateAgentDir(dir string) error {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." || cleaned == string(filepath.Separator) {
		return fmt.Errorf("agent directory %q is invalid", dir)
	}
	if err := checkPrivateAgentDir(cleaned); err != nil {
		return err
	}
	if err := os.MkdirAll(cleaned, 0o700); err != nil {
		return fmt.Errorf("create agent directory %q: %w", cleaned, err)
	}
	f, err := os.OpenFile(cleaned, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Errorf("agent path %q is not a directory", cleaned)
		}
		return fmt.Errorf("open agent directory %q: %w", cleaned, err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat agent directory %q: %w", cleaned, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("agent path %q is not a directory", cleaned)
	}
	if info.Mode().Perm() != 0o700 {
		if err := validatePrivateAgentDirMutable(cleaned, info); err != nil {
			return err
		}
		if err := f.Chmod(0o700); err != nil {
			return fmt.Errorf("restrict agent directory %q to 0700: %w", cleaned, err)
		}
		info, err = f.Stat()
		if err != nil {
			return fmt.Errorf("stat agent directory %q after chmod: %w", cleaned, err)
		}
		if info.Mode().Perm() != 0o700 {
			return fmt.Errorf("agent directory %q has mode %04o and could not be restricted to 0700", cleaned, info.Mode().Perm())
		}
	}
	return nil
}

func startDetachedAgentProcess(_ context.Context, spec AgentProcessSpec) (int, error) {
	if strings.TrimSpace(spec.Binary) == "" {
		return 0, fmt.Errorf("agent process %q binary is empty", spec.Name)
	}
	if strings.TrimSpace(spec.LogPath) == "" {
		return 0, fmt.Errorf("agent process %q log path is empty", spec.Name)
	}
	if err := ensurePrivateAgentDir(filepath.Dir(spec.LogPath)); err != nil {
		return 0, err
	}
	logFile, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o600)
	if err != nil {
		return 0, fmt.Errorf("open agent log %q: %w", spec.LogPath, err)
	}
	defer func() { _ = logFile.Close() }()
	info, err := logFile.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat agent log %q: %w", spec.LogPath, err)
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("agent log %q is not a regular file", spec.LogPath)
	}
	if info.Mode().Perm() != 0o600 {
		if err := logFile.Chmod(0o600); err != nil {
			return 0, fmt.Errorf("restrict agent log %q to 0600: %w", spec.LogPath, err)
		}
	}
	if rawConn, connErr := logFile.SyscallConn(); connErr == nil {
		var setErr error
		if ctrlErr := rawConn.Control(func(fd uintptr) {
			setErr = syscall.SetNonblock(int(fd), false)
		}); ctrlErr != nil {
			return 0, fmt.Errorf("configure agent log %q: %w", spec.LogPath, ctrlErr)
		}
		if setErr != nil {
			return 0, fmt.Errorf("clear non-blocking mode on agent log %q: %w", spec.LogPath, setErr)
		}
	}

	cmd := exec.Command(spec.Binary, spec.Args...)
	if spec.Env != nil {
		cmd.Env = spec.Env
	}
	if strings.TrimSpace(spec.WorkDir) != "" {
		cmd.Dir = spec.WorkDir
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.Stdin = nil
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("start %s (%s): %w", spec.Name, spec.Binary, err)
	}
	pid := cmd.Process.Pid
	// Reap the detached child in the background so an early startup crash does
	// not linger as a zombie during readiness polling; once the parent CLI
	// exits normally the detached daemon continues under init/subreaper.
	go func() { _ = cmd.Wait() }()
	return pid, nil
}

func readBoundedProcFile(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(io.LimitReader(f, limit))
}

// parseLinuxProcStat extracts the process state character and process group ID
// from /proc/<pid>/stat. Because the comm field inside parentheses may contain
// spaces or parentheses, parsing starts after the last ')' byte.
func parseLinuxProcStat(raw []byte) (state string, pgid int, ok bool) {
	s := strings.TrimSpace(string(raw))
	closeParen := strings.LastIndexByte(s, ')')
	if closeParen < 0 || closeParen+1 >= len(s) {
		return "", 0, false
	}
	fields := strings.Fields(s[closeParen+1:])
	if len(fields) < 3 {
		return "", 0, false
	}
	state = fields[0]
	pgid, _ = strconv.Atoi(fields[2])
	return state, pgid, true
}

// parseLinuxProcCmdline splits a NUL-separated /proc/<pid>/cmdline byte slice
// into argv tokens.
func parseLinuxProcCmdline(raw []byte) []string {
	trimmed := bytes.TrimRight(raw, "\x00")
	if len(trimmed) == 0 {
		return nil
	}
	parts := bytes.Split(trimmed, []byte{0})
	argv := make([]string, len(parts))
	for i, part := range parts {
		argv[i] = string(part)
	}
	return argv
}

func inspectProcessProc(pid int) processInspection {
	statPath := fmt.Sprintf("/proc/%d/stat", pid)
	cmdPath := fmt.Sprintf("/proc/%d/cmdline", pid)
	exePath := fmt.Sprintf("/proc/%d/exe", pid)

	const maxEmptyCmdlineRetries = 10
	for attempt := 0; attempt <= maxEmptyCmdlineRetries; attempt++ {
		statRaw, err := readBoundedProcFile(statPath, maxProcFileBytes)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
				if _, selfErr := os.Stat("/proc/self/stat"); selfErr == nil {
					return processInspection{state: processInspectNotFound}
				}
			}
			return processInspection{state: processInspectUnavailable}
		}
		state, pgid, ok := parseLinuxProcStat(statRaw)
		if !ok {
			return processInspection{state: processInspectUnavailable}
		}
		if strings.HasPrefix(state, "Z") || strings.HasPrefix(state, "X") {
			return processInspection{state: processInspectZombie, pgid: pgid}
		}
		cmdRaw, err := readBoundedProcFile(cmdPath, maxProcFileBytes)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
				return processInspection{state: processInspectNotFound}
			}
			return processInspection{state: processInspectUnavailable}
		}
		argv := parseLinuxProcCmdline(cmdRaw)
		if len(argv) > 0 {
			return processInspection{
				state: processInspectRunning,
				pgid:  pgid,
				argv:  argv,
			}
		}
		// On Linux, /proc/<pid>/cmdline is momentarily empty during both
		// begin_new_exec() (before load_elf_binary populates arg_start..arg_end)
		// and do_exit() (between exit_mm and exit_notify). Wait briefly for the
		// kernel transition to settle before classifying the process.
		if attempt < maxEmptyCmdlineRetries {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		if _, exeErr := os.Readlink(exePath); errors.Is(exeErr, fs.ErrNotExist) || errors.Is(exeErr, syscall.ESRCH) {
			return processInspection{state: processInspectZombie, pgid: pgid}
		}
		return processInspection{
			state: processInspectRunning,
			pgid:  pgid,
			argv:  nil,
		}
	}
	return processInspection{state: processInspectUnavailable}
}

func inspectProcessPS(pid int) processInspection {
	out, err := exec.Command("ps", "-ww", "-o", "stat=,pgid=,command=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		if !pidExistsHook(pid) {
			return processInspection{state: processInspectNotFound}
		}
		return processInspection{state: processInspectUnavailable}
	}
	line := strings.TrimSpace(string(out))
	if line == "" {
		if !pidExistsHook(pid) {
			return processInspection{state: processInspectNotFound}
		}
		return processInspection{state: processInspectUnavailable}
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return processInspection{state: processInspectUnavailable}
	}
	stat := fields[0]
	pgid, _ := strconv.Atoi(fields[1])
	if strings.HasPrefix(stat, "Z") || strings.HasPrefix(stat, "X") {
		return processInspection{state: processInspectZombie, pgid: pgid}
	}
	return processInspection{
		state: processInspectRunning,
		pgid:  pgid,
		argv:  fields[2:],
	}
}

func inspectProcess(pid int) processInspection {
	if runtime.GOOS == "linux" {
		if insp := inspectProcessProc(pid); insp.state != processInspectUnavailable {
			return insp
		}
	}
	return inspectProcessPS(pid)
}

func pidExists(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// matchProcessArgs verifies that argv contains every token / flag-value pair
// required by expectedMarker using exact argv token boundaries.
//
// Flag-value pairs such as "--port 4096" or "--service opencode-app" match
// either adjacent tokens ["--port", "4096"] or "--port=4096", and never match
// prefixes such as "--port 40960" or "--service opencode-app-2". Standalone
// tokens match an exact argv element or filepath.Base(argv[0]).
func matchProcessArgs(argv []string, expectedMarker string) bool {
	tokens := strings.Fields(expectedMarker)
	if len(tokens) == 0 {
		return true
	}
	if len(argv) == 0 {
		return false
	}
	for i := 0; i < len(tokens); {
		tok := tokens[i]
		if strings.HasPrefix(tok, "--") && !strings.Contains(tok, "=") && i+1 < len(tokens) && !strings.HasPrefix(tokens[i+1], "-") {
			if !hasFlagValueArg(argv, tok, tokens[i+1]) {
				return false
			}
			i += 2
			continue
		}
		if !hasExactTokenArg(argv, tok) {
			return false
		}
		i++
	}
	return true
}

func hasFlagValueArg(argv []string, flag, value string) bool {
	inline := flag + "=" + value
	for i := 0; i < len(argv); i++ {
		if argv[i] == inline {
			return true
		}
		if argv[i] == flag && i+1 < len(argv) && argv[i+1] == value {
			return true
		}
	}
	return false
}

func hasExactTokenArg(argv []string, token string) bool {
	for i, arg := range argv {
		if arg == token {
			return true
		}
		if i == 0 && filepath.Base(arg) == token {
			return true
		}
	}
	return false
}

func agentProcessAlive(pid int, expectedMarker string) bool {
	if pid <= 0 || !pidExistsHook(pid) {
		return false
	}
	insp := inspectProcessHook(pid)
	switch insp.state {
	case processInspectNotFound, processInspectZombie:
		return false
	case processInspectRunning:
		if strings.TrimSpace(expectedMarker) != "" && !matchProcessArgs(insp.argv, expectedMarker) {
			return false
		}
		return true
	default:
		// Inspection unavailable while kill(pid, 0) succeeded: report alive so
		// status/down fail closed instead of assuming the process exited.
		return true
	}
}

func agentProcessConfirmed(pid int, expectedMarker string) bool {
	_, ok := confirmAgentProcess(pid, expectedMarker)
	return ok
}

func confirmAgentProcess(pid int, expectedMarker string) (int, bool) {
	if pid <= 0 || strings.TrimSpace(expectedMarker) == "" {
		return 0, false
	}
	insp := inspectProcessHook(pid)
	if insp.state != processInspectRunning {
		return 0, false
	}
	if !matchProcessArgs(insp.argv, expectedMarker) {
		return 0, false
	}
	return insp.pgid, true
}

func signalAgentTarget(pid, pgid int, sig syscall.Signal) error {
	// When the child was started with Setsid: true and is confirmed as its own
	// process group leader (pgid == pid), signal the entire process group (-pid)
	// so wrapper scripts (e.g. npm/bun shims) do not leave child processes
	// holding loopback ports.
	if pgid == pid && pid > 1 {
		if myPgid, err := syscall.Getpgid(0); err == nil && myPgid != pgid {
			err = syscall.Kill(-pid, sig)
			if err == nil || errors.Is(err, syscall.ESRCH) {
				return err
			}
			if !errors.Is(err, syscall.EPERM) {
				return err
			}
		}
	}
	return syscall.Kill(pid, sig)
}

func stopAgentProcess(ctx context.Context, pid int, expectedMarker string) error {
	if pid <= 0 || pid == os.Getpid() {
		return nil
	}
	if !pidExistsHook(pid) {
		return nil
	}
	insp := inspectProcessHook(pid)
	switch insp.state {
	case processInspectNotFound, processInspectZombie:
		return nil
	case processInspectUnavailable:
		return fmt.Errorf("refusing to signal pid %d: unable to verify process identity", pid)
	case processInspectRunning:
		if strings.TrimSpace(expectedMarker) == "" || !matchProcessArgs(insp.argv, expectedMarker) {
			return fmt.Errorf("refusing to signal pid %d: process identity does not match expected marker %q", pid, expectedMarker)
		}
	}

	pgid := insp.pgid
	if err := signalProcessHook(pid, pgid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return fmt.Errorf("signal pid %d: %w", pid, err)
	}

	deadline := time.Now().Add(agentStopGrace)
	for agentProcessAlive(pid, expectedMarker) && time.Now().Before(deadline) {
		if ctx != nil && ctx.Err() != nil {
			return fmt.Errorf("stop pid %d interrupted: %w", pid, ctx.Err())
		}
		time.Sleep(agentStopPoll)
	}

	if agentProcessAlive(pid, expectedMarker) {
		// Re-confirm process identity immediately before SIGKILL.
		recheck := inspectProcessHook(pid)
		switch recheck.state {
		case processInspectNotFound, processInspectZombie:
			return nil
		case processInspectUnavailable:
			return fmt.Errorf("pid %d is still alive after SIGTERM and identity could not be confirmed before SIGKILL", pid)
		case processInspectRunning:
			if !matchProcessArgs(recheck.argv, expectedMarker) {
				// Original process exited and PID was recycled.
				return nil
			}
			pgid = recheck.pgid
		}

		if err := signalProcessHook(pid, pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("force-stop pid %d: %w", pid, err)
		}
		killDeadline := time.Now().Add(agentKillWait)
		for agentProcessAlive(pid, expectedMarker) && time.Now().Before(killDeadline) {
			time.Sleep(agentStopPoll)
		}
		if pidExistsHook(pid) {
			final := inspectProcessHook(pid)
			switch final.state {
			case processInspectUnavailable:
				return fmt.Errorf("pid %d is still alive after SIGKILL and identity could not be confirmed", pid)
			case processInspectRunning:
				if matchProcessArgs(final.argv, expectedMarker) {
					return fmt.Errorf("pid %d did not exit after SIGKILL", pid)
				}
			}
		}
	}
	return nil
}
