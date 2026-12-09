//go:build unix

package cli

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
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

func TestCheckLoopbackTCPReadyAndAllocPort(t *testing.T) {
	port, err := allocLoopbackTCPPort()
	if err != nil {
		t.Fatalf("allocLoopbackTCPPort: %v", err)
	}
	if port < 1024 || port > 65535 {
		t.Fatalf("allocated port %d out of range", port)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := checkLoopbackTCPReady(context.Background(), addr); err != nil {
		_ = ln.Close()
		t.Fatalf("checkLoopbackTCPReady open listener: %v", err)
	}
	_ = ln.Close()
	if err := checkLoopbackTCPReady(context.Background(), addr); err == nil {
		t.Fatal("checkLoopbackTCPReady succeeded after listener closed")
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

	if !agentProcessAlive(pid, "sleep") {
		t.Fatalf("expected pid %d to be alive", pid)
	}
	if agentProcessAlive(pid, "definitely-wrong-marker-xyz") {
		t.Fatalf("agentProcessAlive matched wrong marker for pid %d", pid)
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
