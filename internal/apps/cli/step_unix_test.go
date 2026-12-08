//go:build linux || darwin

package cli_test

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/apps/cli/userlandfs"
)

func TestStepCapturePreservesSignalExitCodeUnix(t *testing.T) {
	root := t.TempDir()
	rec := &stepKVRecorder{}
	transport := newStepKVTransport(t, rec)
	cfg := testConfig()
	cfg.Project = ""

	var out, errOut bytes.Buffer
	ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
	deps := cli.CommandDeps{
		Env: stepEnvMap(map[string]string{
			"KODEMA_ACTION":    "signal-test",
			"KODEMA_EXECUTION": "exec-1",
		}),
	}

	code := cli.RunWithDeps(context.Background(), cfg, []string{
		"step", "capture", "sig_log", "--root", root, "--",
		"sh", "-c", "echo before-signal; kill -KILL $$",
	}, ports, deps)

	wantCode := 128 + int(syscall.SIGKILL)
	if code != wantCode {
		t.Fatalf("signal exit code = %d; want %d (stdout=%q stderr=%q)", code, wantCode, out.String(), errOut.String())
	}
	kvKey := mustReadStepFile(t, filepath.Join(root, "outputs", "signal-test", "sig_log"))
	if !api.ValidKVKey(kvKey) {
		t.Fatalf("sig_log = %q; want valid kv key", kvKey)
	}
	if !strings.Contains(string(rec.stored[kvKey]), "before-signal") {
		t.Fatalf("captured KV = %q; want before-signal", string(rec.stored[kvKey]))
	}
}

func TestStepOutFromFileKVRejectsFIFOUnix(t *testing.T) {
	root := t.TempDir()
	fifoPath := filepath.Join(t.TempDir(), "pipe.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	rec := &stepKVRecorder{}
	transport := newStepKVTransport(t, rec)
	cfg := testConfig()
	cfg.Project = ""
	deps := cli.CommandDeps{
		Env: stepEnvMap(map[string]string{
			"KODEMA_ACTION":    "implement",
			"KODEMA_EXECUTION": "exec-1",
		}),
	}

	for _, tc := range []struct {
		name  string
		files cli.FileSystem
	}{
		{"with userlandfs", userlandfs.FileSystem{}},
		{"with nil files fallback", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errOut bytes.Buffer
			ports := cli.Ports{Files: tc.files, Client: transport, Out: &out, Err: &errOut}
			code := cli.RunWithDeps(context.Background(), cfg, []string{
				"step", "out", "fifo_key", "--from-file", fifoPath, "--kv", "--root", root,
			}, ports, deps)
			if code != cli.ExitFailure {
				t.Fatalf("FIFO --from-file --kv exit=%d want %d (err=%q)", code, cli.ExitFailure, errOut.String())
			}
			if !strings.Contains(errOut.String(), "not a regular file") {
				t.Fatalf("stderr = %q; want 'not a regular file'", errOut.String())
			}
		})
	}

	rec.mu.Lock()
	putCalls := rec.putCalls
	rec.mu.Unlock()
	if putCalls != 0 {
		t.Fatalf("kv.put calls = %d; want 0 for rejected FIFOs", putCalls)
	}
}
