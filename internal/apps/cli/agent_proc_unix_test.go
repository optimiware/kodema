//go:build unix

package cli

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
)

func TestCheckOpenCodeServeReady(t *testing.T) {
	const wantPW = "test-opencode-pw"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/info" {
			http.NotFound(w, r)
			return
		}
		user, pass, ok := r.BasicAuth()
		if !ok || user != "opencode" || pass != wantPW {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":"2.3.2"}`))
	}))
	defer srv.Close()

	if err := checkOpenCodeServeReady(context.Background(), srv.URL, wantPW); err != nil {
		t.Fatalf("checkOpenCodeServeReady valid: %v", err)
	}
	if err := checkOpenCodeServeReady(context.Background(), srv.URL, "wrong-pw"); err == nil {
		t.Fatal("checkOpenCodeServeReady accepted wrong password")
	}
}

func TestCheckAgentProxyReadyAndAllocPort(t *testing.T) {
	port, err := allocLoopbackTCPPort()
	if err != nil {
		t.Fatalf("allocLoopbackTCPPort: %v", err)
	}
	if port < 1024 || port > 65535 {
		t.Fatalf("allocated port %d out of range", port)
	}

	// Real LLM proxy returns 401 JSON with code=unauthenticated on /llm/probe.
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/llm/probe" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", api.MediaType)
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(api.Error{Code: api.CodeUnauthenticated, Message: "missing local proxy API key"})
	}))
	defer proxySrv.Close()

	proxyAddr := strings.TrimPrefix(proxySrv.URL, "http://")
	if err := checkAgentProxyReady(context.Background(), proxyAddr); err != nil {
		t.Fatalf("checkAgentProxyReady valid proxy: %v", err)
	}

	// Unrelated HTTP 200 listener must be rejected.
	unrelatedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer unrelatedSrv.Close()
	if err := checkAgentProxyReady(context.Background(), strings.TrimPrefix(unrelatedSrv.URL, "http://")); err == nil {
		t.Fatal("checkAgentProxyReady accepted unrelated HTTP 200 listener")
	}

	// Unrelated HTTP 401 returning non-JSON or different error code must be rejected.
	wrongCodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", api.MediaType)
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(api.Error{Code: api.CodeForbidden, Message: "not proxy"})
	}))
	defer wrongCodeSrv.Close()
	if err := checkAgentProxyReady(context.Background(), strings.TrimPrefix(wrongCodeSrv.URL, "http://")); err == nil {
		t.Fatal("checkAgentProxyReady accepted wrong API error code")
	}

	// Closed listener must be rejected.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()
	if err := checkAgentProxyReady(context.Background(), closedAddr); err == nil {
		t.Fatal("checkAgentProxyReady succeeded after listener closed")
	}
}

func TestMatchProcessArgsTokenBoundaries(t *testing.T) {
	ocMarker := opencodeProcessMarker(4096)
	svcMarker := serviceProcessMarker("opencode", "opencode-app")
	claudeMarker := serviceProcessMarker("claude", "claude-app")
	codexMarker := serviceProcessMarker("codex", "codex-app")
	piMarker := serviceProcessMarker("pi", "pi-app")
	emptyKindMarker := serviceProcessMarker("", "opencode-app")

	cases := []struct {
		name   string
		argv   []string
		marker string
		want   bool
	}{
		{
			name:   "opencode exact match",
			argv:   []string{"/usr/local/bin/opencode", "serve", "--hostname", "127.0.0.1", "--port", "4096"},
			marker: ocMarker,
			want:   true,
		},
		{
			name:   "opencode inline equals match",
			argv:   []string{"/usr/local/bin/opencode", "serve", "--hostname=127.0.0.1", "--port=4096"},
			marker: ocMarker,
			want:   true,
		},
		{
			name:   "opencode port prefix 40960 must NOT match 4096",
			argv:   []string{"/usr/local/bin/opencode", "serve", "--hostname", "127.0.0.1", "--port", "40960"},
			marker: ocMarker,
			want:   false,
		},
		{
			name:   "opencode wrong hostname 0.0.0.0 must NOT match",
			argv:   []string{"/usr/local/bin/opencode", "serve", "--hostname", "0.0.0.0", "--port", "4096"},
			marker: ocMarker,
			want:   false,
		},
		{
			name:   "service exact match with intervening flags",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "opencode", "--mode", "worktree", "--service", "opencode-app"},
			marker: svcMarker,
			want:   true,
		},
		{
			name:   "v1 empty kind defaults to opencode marker",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "opencode", "--service", "opencode-app"},
			marker: emptyKindMarker,
			want:   true,
		},
		{
			name:   "claude service marker matches claude process",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "claude", "--service", "claude-app"},
			marker: claudeMarker,
			want:   true,
		},
		{
			name:   "claude service marker does NOT match codex process",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "codex", "--service", "claude-app"},
			marker: claudeMarker,
			want:   false,
		},
		{
			name:   "codex service marker matches codex process",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "codex", "--service", "codex-app"},
			marker: codexMarker,
			want:   true,
		},
		{
			name:   "pi service marker matches pi process",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "pi", "--service", "pi-app"},
			marker: piMarker,
			want:   true,
		},
		{
			name:   "service prefix opencode-app-2 must NOT match opencode-app",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "opencode", "--mode", "worktree", "--service", "opencode-app-2"},
			marker: svcMarker,
			want:   false,
		},
		{
			name:   "service wrong kind must NOT match",
			argv:   []string{"/usr/local/bin/kodema", "services", "--kind", "other", "--service", "opencode-app"},
			marker: svcMarker,
			want:   false,
		},
		{
			name:   "basename token matches argv[0] exactly",
			argv:   []string{"/usr/bin/sleep", "30"},
			marker: "sleep",
			want:   true,
		},
		{
			name:   "basename substring must NOT match",
			argv:   []string{"/usr/bin/sleep2", "30"},
			marker: "sleep",
			want:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchProcessArgs(tc.argv, tc.marker); got != tc.want {
				t.Fatalf("matchProcessArgs(%q, %q) = %v; want %v", tc.argv, tc.marker, got, tc.want)
			}
		})
	}
}

func TestParseLinuxProcStatAndCmdline(t *testing.T) {
	state, pgid, ok := parseLinuxProcStat([]byte("1234 (opencode (v2)) S 1 1234 1234 0 -1 4194304\n"))
	if !ok || state != "S" || pgid != 1234 {
		t.Fatalf("parseLinuxProcStat(running) = (%q, %d, %v); want (S, 1234, true)", state, pgid, ok)
	}

	zState, zPgid, zOk := parseLinuxProcStat([]byte("5678 (opencode) Z 1 5678 5678 0 -1 4194304\n"))
	if !zOk || zState != "Z" || zPgid != 5678 {
		t.Fatalf("parseLinuxProcStat(zombie) = (%q, %d, %v); want (Z, 5678, true)", zState, zPgid, zOk)
	}

	argv := parseLinuxProcCmdline([]byte("/usr/bin/opencode\x00serve\x00--hostname\x00127.0.0.1\x00--port\x004096\x00"))
	want := []string{"/usr/bin/opencode", "serve", "--hostname", "127.0.0.1", "--port", "4096"}
	if len(argv) != len(want) {
		t.Fatalf("argv = %q; want %q", argv, want)
	}
	for i := range want {
		if argv[i] != want[i] {
			t.Fatalf("argv[%d] = %q; want %q", i, argv[i], want[i])
		}
	}
}

func TestStartAndStopDetachedAgentProcess(t *testing.T) {
	sleepBin, err := exec.LookPath("sleep")
	if err != nil {
		t.Skip("sleep binary not found")
	}
	dir := filepath.Join(t.TempDir(), "agent-proc")
	if err := ensurePrivateAgentDir(dir); err != nil {
		t.Fatalf("ensurePrivateAgentDir: %v", err)
	}
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("dir perm = %v (err=%v); want 0700", info.Mode().Perm(), err)
	}

	logPath := filepath.Join(dir, "logs", "sleep.log")
	pid, err := startDetachedAgentProcess(context.Background(), AgentProcessSpec{
		Name:    "sleep",
		Binary:  sleepBin,
		Args:    []string{"30"},
		WorkDir: dir,
		LogPath: logPath,
	})
	if err != nil {
		t.Fatalf("startDetachedAgentProcess: %v", err)
	}
	t.Cleanup(func() {
		_ = stopAgentProcess(context.Background(), pid, "sleep")
	})

	logInfo, err := os.Stat(logPath)
	if err != nil || logInfo.Mode().Perm() != 0o600 {
		t.Fatalf("log perm = %v (err=%v); want 0600", logInfo.Mode().Perm(), err)
	}

	// Process inspection can briefly show the parent's argv during exec.
	if err := waitUntilReady(t.Context(), 100, 10*time.Millisecond, time.Sleep, func() (bool, error) {
		return agentProcessConfirmed(pid, "sleep"), nil
	}); err != nil {
		t.Fatalf("confirm pid %d: %v (inspection=%+v)", pid, err, inspectProcess(pid))
	}
	if !agentProcessAlive(pid, "sleep") {
		t.Fatalf("expected confirmed pid %d to be alive", pid)
	}
	if agentProcessAlive(pid, "definitely-wrong-marker-xyz") {
		t.Fatalf("agentProcessAlive matched wrong marker for pid %d", pid)
	}

	// Fail closed: stopAgentProcess MUST refuse to signal an unverified / mismatched PID
	// and leave the process alive!
	if err := stopAgentProcess(context.Background(), pid, "definitely-wrong-marker-xyz"); err == nil {
		t.Fatal("stopAgentProcess accepted mismatched marker")
	}
	if !agentProcessAlive(pid, "sleep") {
		t.Fatalf("mismatched stopAgentProcess killed pid %d", pid)
	}
	if err := stopAgentProcess(context.Background(), pid, ""); err == nil {
		t.Fatal("stopAgentProcess accepted empty marker")
	}
	if !agentProcessAlive(pid, "sleep") {
		t.Fatalf("empty-marker stopAgentProcess killed pid %d", pid)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stopAgentProcess(ctx, pid, "sleep"); err != nil {
		t.Fatalf("stopAgentProcess: %v", err)
	}
	if agentProcessAlive(pid, "sleep") {
		t.Fatalf("expected pid %d to be stopped", pid)
	}
	// Idempotent stop of already-exited PID.
	if err := stopAgentProcess(ctx, pid, "sleep"); err != nil {
		t.Fatalf("second stopAgentProcess: %v", err)
	}
}

func TestStopAgentProcessGroupCleansUpWrapperChild(t *testing.T) {
	shBin, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh binary not found")
	}
	dir := filepath.Join(t.TempDir(), "pgrp-test")
	logPath := filepath.Join(dir, "logs", "wrapper.log")
	childPIDFile := filepath.Join(dir, "child.pid")

	pid, err := startDetachedAgentProcess(context.Background(), AgentProcessSpec{
		Name:   "wrapper",
		Binary: shBin,
		Args: []string{
			"-c",
			"sleep 30 & echo $! > " + childPIDFile + "; wait",
			"--",
			"--hostname", "127.0.0.1",
			"--port", "49123",
		},
		WorkDir: dir,
		LogPath: logPath,
	})
	if err != nil {
		t.Fatalf("startDetachedAgentProcess wrapper: %v", err)
	}
	marker := opencodeProcessMarker(49123)
	t.Cleanup(func() {
		_ = stopAgentProcess(context.Background(), pid, marker)
	})

	// Wait briefly for child.pid to be written.
	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		raw, readErr := os.ReadFile(childPIDFile)
		if readErr == nil {
			if parsed, convErr := strconv.Atoi(strings.TrimSpace(string(raw))); convErr == nil && parsed > 0 {
				childPID = parsed
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if childPID == 0 {
		t.Fatal("wrapper child did not write child.pid")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := stopAgentProcess(ctx, pid, marker); err != nil {
		t.Fatalf("stopAgentProcess wrapper: %v", err)
	}

	// Both the wrapper shell AND its background sleep child must be stopped via -pid!
	waitDead := time.Now().Add(2 * time.Second)
	for pidExists(childPID) && time.Now().Before(waitDead) {
		time.Sleep(20 * time.Millisecond)
	}
	if pidExists(childPID) {
		_ = syscall.Kill(childPID, syscall.SIGKILL)
		t.Fatalf("wrapper child pid %d survived process-group SIGTERM/SIGKILL", childPID)
	}
}

func TestStopAgentProcessFailClosedAndZombie(t *testing.T) {
	origInspect := inspectProcessHook
	origExists := pidExistsHook
	origSignal := signalProcessHook
	origGrace := agentStopGrace
	origPoll := agentStopPoll
	origKillWait := agentKillWait
	t.Cleanup(func() {
		inspectProcessHook = origInspect
		pidExistsHook = origExists
		signalProcessHook = origSignal
		agentStopGrace = origGrace
		agentStopPoll = origPoll
		agentKillWait = origKillWait
	})

	agentStopGrace = 30 * time.Millisecond
	agentStopPoll = 5 * time.Millisecond
	agentKillWait = 30 * time.Millisecond

	t.Run("refuses to signal when process identity is unavailable", func(t *testing.T) {
		var signaled []syscall.Signal
		pidExistsHook = func(int) bool { return true }
		inspectProcessHook = func(int) processInspection {
			return processInspection{state: processInspectUnavailable}
		}
		signalProcessHook = func(_, _ int, sig syscall.Signal) error {
			signaled = append(signaled, sig)
			return nil
		}

		err := stopAgentProcess(context.Background(), 999999, opencodeProcessMarker(4096))
		if err == nil || !strings.Contains(err.Error(), "unable to verify process identity") {
			t.Fatalf("err = %v; want unable to verify process identity error", err)
		}
		if len(signaled) != 0 {
			t.Fatalf("sent signals %v to unverified pid; want none", signaled)
		}
	})

	t.Run("treats zombie process as already exited without signaling", func(t *testing.T) {
		var signaled []syscall.Signal
		pidExistsHook = func(int) bool { return true }
		inspectProcessHook = func(int) processInspection {
			return processInspection{state: processInspectZombie, pgid: 999999}
		}
		signalProcessHook = func(_, _ int, sig syscall.Signal) error {
			signaled = append(signaled, sig)
			return nil
		}

		if agentProcessAlive(999999, opencodeProcessMarker(4096)) {
			t.Fatal("zombie process reported alive")
		}
		if err := stopAgentProcess(context.Background(), 999999, opencodeProcessMarker(4096)); err != nil {
			t.Fatalf("stopAgentProcess(zombie) = %v; want nil", err)
		}
		if len(signaled) != 0 {
			t.Fatalf("sent signals %v to zombie pid; want none", signaled)
		}
	})

	t.Run("returns error when process remains alive after SIGKILL", func(t *testing.T) {
		var signaled []syscall.Signal
		pidExistsHook = func(int) bool { return true }
		inspectProcessHook = func(int) processInspection {
			return processInspection{
				state: processInspectRunning,
				pgid:  888888,
				argv:  []string{"/usr/bin/opencode", "serve", "--hostname", "127.0.0.1", "--port", "4096"},
			}
		}
		signalProcessHook = func(_, _ int, sig syscall.Signal) error {
			signaled = append(signaled, sig)
			return nil
		}

		err := stopAgentProcess(context.Background(), 888888, opencodeProcessMarker(4096))
		if err == nil || !strings.Contains(err.Error(), "did not exit after SIGKILL") {
			t.Fatalf("err = %v; want did not exit after SIGKILL", err)
		}
		if len(signaled) != 2 || signaled[0] != syscall.SIGTERM || signaled[1] != syscall.SIGKILL {
			t.Fatalf("signals = %v; want [SIGTERM, SIGKILL]", signaled)
		}
	})
}

func TestEnsurePrivateAgentDirAndLogFileHardening(t *testing.T) {
	root := t.TempDir()

	// Sticky-bit dir must be refused without mutating its mode.
	sticky := filepath.Join(root, "sticky")
	if err := os.Mkdir(sticky, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sticky, 0o755|os.ModeSticky); err != nil {
		t.Fatal(err)
	}
	if err := ensurePrivateAgentDir(sticky); err == nil {
		t.Fatal("ensurePrivateAgentDir accepted sticky-bit directory")
	}
	if info, err := os.Lstat(sticky); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("sticky dir mode mutated to %04o (err=%v); want 0755", info.Mode().Perm(), err)
	}

	// Symlink dir must be refused.
	target := filepath.Join(root, "real")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if err := ensurePrivateAgentDir(link); err == nil {
		t.Fatal("ensurePrivateAgentDir accepted symlink")
	}

	// /tmp (shared dir) must be refused.
	if err := ensurePrivateAgentDir("/tmp"); err == nil {
		t.Fatal("ensurePrivateAgentDir accepted /tmp")
	}

	// FIFO at LogPath must be rejected without blocking!
	logsDir := filepath.Join(root, "agent-logs")
	if err := ensurePrivateAgentDir(logsDir); err != nil {
		t.Fatal(err)
	}
	fifoPath := filepath.Join(logsDir, "fifo.log")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if _, err := startDetachedAgentProcess(context.Background(), AgentProcessSpec{
		Name:    "fifo-test",
		Binary:  "/bin/true",
		WorkDir: root,
		LogPath: fifoPath,
	}); err == nil {
		t.Fatal("startDetachedAgentProcess accepted FIFO log path")
	}

	// Symlink at LogPath must be rejected.
	realLog := filepath.Join(logsDir, "real.log")
	if err := os.WriteFile(realLog, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	symlinkLog := filepath.Join(logsDir, "symlink.log")
	if err := os.Symlink(realLog, symlinkLog); err != nil {
		t.Fatal(err)
	}
	if _, err := startDetachedAgentProcess(context.Background(), AgentProcessSpec{
		Name:    "symlink-test",
		Binary:  "/bin/true",
		WorkDir: root,
		LogPath: symlinkLog,
	}); err == nil {
		t.Fatal("startDetachedAgentProcess accepted symlink log path")
	}
}
