//go:build unix

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	defaultAgentStopGrace = 5 * time.Second
	defaultAgentStopPoll  = 50 * time.Millisecond
	defaultAgentKillWait  = time.Second
)

func ensurePrivateAgentDir(dir string) error {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." || cleaned == string(filepath.Separator) {
		return fmt.Errorf("agent directory %q is invalid", dir)
	}
	if err := os.MkdirAll(cleaned, 0o700); err != nil {
		return fmt.Errorf("create agent directory %q: %w", cleaned, err)
	}
	f, err := os.OpenFile(cleaned, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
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
		if err := f.Chmod(0o700); err != nil {
			return fmt.Errorf("restrict agent directory %q to 0700: %w", cleaned, err)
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
	logFile, err := os.OpenFile(spec.LogPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return 0, fmt.Errorf("open agent log %q: %w", spec.LogPath, err)
	}
	defer func() { _ = logFile.Close() }()
	if info, statErr := logFile.Stat(); statErr == nil && info.Mode().Perm() != 0o600 {
		_ = logFile.Chmod(0o600)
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

func inspectProcessPS(pid int) (stat string, command string, ok bool) {
	out, err := exec.Command("ps", "-ww", "-o", "stat=,command=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return "", "", false
	}
	line := strings.TrimSpace(string(out))
	if line == "" {
		return "", "", true
	}
	fields := strings.Fields(line)
	if len(fields) == 0 {
		return "", "", true
	}
	stat = fields[0]
	idx := strings.Index(line, stat)
	if idx >= 0 {
		command = strings.TrimSpace(line[idx+len(stat):])
	}
	return stat, command, true
}

func agentProcessAlive(pid int, expectedMarker string) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	if err != nil && !errors.Is(err, syscall.EPERM) {
		return false
	}
	if stat, command, ok := inspectProcessPS(pid); ok {
		if stat == "" || strings.HasPrefix(stat, "Z") {
			return false
		}
		if expectedMarker != "" && !strings.Contains(command, expectedMarker) {
			return false
		}
		return true
	}
	// ps is unavailable; trust kill(pid, 0) for liveness.
	return true
}

func agentProcessConfirmed(pid int, expectedMarker string) bool {
	if pid <= 0 || expectedMarker == "" {
		return false
	}
	stat, command, ok := inspectProcessPS(pid)
	if !ok || stat == "" || strings.HasPrefix(stat, "Z") {
		return false
	}
	return strings.Contains(command, expectedMarker)
}

func stopAgentProcess(ctx context.Context, pid int, expectedMarker string) error {
	if pid <= 0 || pid == os.Getpid() {
		return nil
	}
	if !agentProcessAlive(pid, expectedMarker) {
		return nil
	}
	if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return fmt.Errorf("signal pid %d: %w", pid, err)
	}
	deadline := time.Now().Add(defaultAgentStopGrace)
	for agentProcessAlive(pid, expectedMarker) && time.Now().Before(deadline) {
		if ctx != nil && ctx.Err() != nil {
			break
		}
		time.Sleep(defaultAgentStopPoll)
	}
	if agentProcessAlive(pid, expectedMarker) && agentProcessConfirmed(pid, expectedMarker) {
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return fmt.Errorf("force-stop pid %d: %w", pid, err)
		}
		killDeadline := time.Now().Add(defaultAgentKillWait)
		for agentProcessAlive(pid, expectedMarker) && time.Now().Before(killDeadline) {
			time.Sleep(defaultAgentStopPoll)
		}
	}
	return nil
}
