package procutil

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/apps/harness"
)

func TestReadJSONLinesHandlesLargeAndPartialLines(t *testing.T) {
	// Line > 128 KiB (well beyond bufio.Scanner's 64 KiB default limit).
	bigPayload := strings.Repeat("x", 150*1024)
	input := `{"type":"small"}` + "\n" +
		`{"type":"huge","data":"` + bigPayload + `"}` + "\n" +
		`{"type":"trailing-no-newline"}`

	var lines []string
	err := ReadJSONLines(strings.NewReader(input), 1<<20, func(line []byte) {
		lines = append(lines, string(line))
	})
	if err != nil {
		t.Fatalf("ReadJSONLines: %v", err)
	}
	if len(lines) != 3 {
		t.Fatalf("got %d lines; want 3", len(lines))
	}
	if len(lines[1]) < 150*1024 {
		t.Fatalf("huge line len = %d; want >= 150KB", len(lines[1]))
	}
	if lines[2] != `{"type":"trailing-no-newline"}` {
		t.Fatalf("trailing line = %q", lines[2])
	}
}

func TestReadJSONLinesSkipsOversizedLineGracefully(t *testing.T) {
	input := "line1\n" + strings.Repeat("a", 2048) + "\nline3\n"
	var lines []string
	err := ReadJSONLines(strings.NewReader(input), 512, func(line []byte) {
		lines = append(lines, string(line))
	})
	if err != nil {
		t.Fatalf("ReadJSONLines: %v", err)
	}
	if len(lines) != 2 || lines[0] != "line1" || lines[1] != "line3" {
		t.Fatalf("lines = %v; want [line1 line3]", lines)
	}
}

func TestBuildCLIEnvStripsUpstreamCredentialsAndWiresProxy(t *testing.T) {
	baseEnv := []string{
		"PATH=/usr/bin",
		"HOME=/tmp/home",
		"ANTHROPIC_API_KEY=sk-ant-real-secret-key-12345",
		"ANTHROPIC_BASE_URL=https://api.anthropic.com",
		"OPENAI_API_KEY=sk-openai-real-secret-key-12345",
		"OPENAI_BASE_URL=https://api.openai.com/v1",
		"CODEX_API_KEY=sk-codex-real-secret",
		"GEMINI_API_KEY=AIzaRealSecretKey",
		"KODEMA_TOKEN=kodsvc.svc.realsecret",
		"HTTP_PROXY=http://evil-proxy:8080",
	}
	binding := harness.TurnProxyBinding{
		BaseURL:          "http://127.0.0.1:43210",
		TurnPrefix:       "/turn/exec-1/act-1",
		AnthropicBaseURL: "http://127.0.0.1:43210/turn/exec-1/act-1/llm/anthropic",
		OpenAIBaseURL:    "http://127.0.0.1:43210/turn/exec-1/act-1/llm/openai/v1",
		Token:            "hturn.ephemeral0123456789",
	}

	for _, drv := range []string{"claude", "codex", "pi"} {
		t.Run(drv, func(t *testing.T) {
			env := BuildCLIEnv(baseEnv, drv, binding)
			envMap := make(map[string]string, len(env))
			for _, kv := range env {
				k, v, ok := strings.Cut(kv, "=")
				if ok {
					envMap[k] = v
				}
			}
			for _, forbidden := range []string{"sk-ant-real", "sk-openai-real", "sk-codex-real", "AIzaRealSecretKey", "kodsvc.svc.realsecret", "evil-proxy"} {
				for k, v := range envMap {
					if strings.Contains(v, forbidden) {
						t.Fatalf("%s env var %s leaked forbidden secret %q", drv, k, forbidden)
					}
				}
			}
			if envMap["KODEMA_HARNESS_PROXY_URL"] != binding.BaseURL {
				t.Fatalf("KODEMA_HARNESS_PROXY_URL = %q", envMap["KODEMA_HARNESS_PROXY_URL"])
			}
			switch drv {
			case "claude":
				if envMap["ANTHROPIC_BASE_URL"] != binding.AnthropicBaseURL || envMap["ANTHROPIC_API_KEY"] != binding.Token {
					t.Fatalf("claude proxy env mismatch: %+v", envMap)
				}
			case "codex":
				if envMap["OPENAI_BASE_URL"] != binding.OpenAIBaseURL || envMap["OPENAI_API_KEY"] != binding.Token || envMap["CODEX_API_KEY"] != binding.Token {
					t.Fatalf("codex proxy env mismatch: %+v", envMap)
				}
			case "pi":
				if envMap["ANTHROPIC_API_KEY"] != binding.Token || envMap["OPENAI_API_KEY"] != binding.Token || envMap["PI_API_KEY"] != binding.Token {
					t.Fatalf("pi proxy env mismatch: %+v", envMap)
				}
			}
		})
	}
}

// TestHelperProcutilSubprocess acts as a hermetic child/grandchild binary for
// verifying Unix process-group kill (SIGTERM -> grace -> SIGKILL to -pgid).
func TestHelperProcutilSubprocess(t *testing.T) {
	mode := os.Getenv("GO_PROCUTIL_HELPER_MODE")
	if mode == "" {
		return
	}
	switch mode {
	case "grandchild":
		// Sleep forever until killed by parent's process-group SIGKILL.
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(60 * time.Second)
		os.Exit(0)
	case "parent-ignore-term":
		// Ignore SIGTERM so we prove SIGKILL escalates to -pgid, and spawn a
		// grandchild that ALSO ignores SIGTERM and record its PID to file.
		signal.Ignore(syscall.SIGTERM)
		pidFile := os.Getenv("GO_PROCUTIL_GRANDCHILD_PID_FILE")
		gc := exec.Command(os.Args[0], "-test.run=^TestHelperProcutilSubprocess$")
		gc.Env = append(os.Environ(), "GO_PROCUTIL_HELPER_MODE=grandchild")
		if err := gc.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "spawn grandchild: %v\n", err)
			os.Exit(2)
		}
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(gc.Process.Pid)), 0o600)
		fmt.Println("READY")
		_ = gc.Wait()
		os.Exit(0)
	}
}

func waitPIDDead(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("grandchild PID %d is still alive after process-group kill (orphan leaked!)", pid)
}

func TestTrackerKillsProcessGroupIncludingGrandchild(t *testing.T) {
	for _, mode := range []string{"ctx_timeout", "abort_by_session"} {
		t.Run(mode, func(t *testing.T) {
			tracker := NewTracker()
			pidFile := filepath.Join(t.TempDir(), "grandchild.pid")
			readyCh := make(chan struct{}, 1)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			done := make(chan error, 1)
			go func() {
				_, err := tracker.Run(ctx, RunSpec{
					Binary:         os.Args[0],
					Args:           []string{"-test.run=^TestHelperProcutilSubprocess$"},
					Env:            append(os.Environ(), "GO_PROCUTIL_HELPER_MODE=parent-ignore-term", "GO_PROCUTIL_GRANDCHILD_PID_FILE="+pidFile),
					InitialSession: "sess-kill-1",
					GracePeriod:    80 * time.Millisecond,
				}, func(runID uint64, line []byte) {
					if string(line) == "READY" {
						tracker.BindSession(runID, "sess-kill-1")
						select {
						case readyCh <- struct{}{}:
						default:
						}
					}
				})
				done <- err
			}()

			select {
			case <-readyCh:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for helper process READY")
			}

			rawPID, err := os.ReadFile(pidFile)
			if err != nil {
				t.Fatalf("read grandchild pid file: %v", err)
			}
			grandchildPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
			if err != nil || grandchildPID <= 0 {
				t.Fatalf("invalid grandchild PID %q", string(rawPID))
			}

			if mode == "ctx_timeout" {
				cancel()
			} else {
				if err := tracker.Abort(context.Background(), "sess-kill-1"); err != nil {
					t.Fatalf("Abort: %v", err)
				}
			}

			select {
			case err := <-done:
				if err == nil {
					t.Fatal("expected non-nil error after kill/abort")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for Run to exit after kill")
			}

			waitPIDDead(t, grandchildPID, 2*time.Second)
		})
	}
}
