package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	harnessapp "github.com/optimiware/kodema/internal/apps/harness/app"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

func TestServicesMultiHarnessCLIFlagsAndDispatch(t *testing.T) {
	credential := filepath.Join(t.TempDir(), "credential")
	if err := os.WriteFile(credential, []byte("kodsvc.harness-proj.tok"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	t.Run("dispatches claude, codex, and pi with isolated config", func(t *testing.T) {
		t.Setenv("KODEMA_OPENCODE_MODEL", "should-not-leak-to-cli-harness")
		t.Setenv("KODEMA_HARNESS_MODEL", "default-harness-model")
		t.Setenv("KODEMA_HARNESS_LLM_PROXY_API_KEY", "env-proxy-key")

		for _, kind := range []servicekit.ServiceKind{servicekit.KindClaude, servicekit.KindCodex, servicekit.KindPi} {
			t.Run(string(kind), func(t *testing.T) {
				var captured harnessapp.Config
				orig := runHarnessApp
				runHarnessApp = func(_ context.Context, cfg harnessapp.Config) error {
					captured = cfg
					return nil
				}
				t.Cleanup(func() { runHarnessApp = orig })

				stateDir := t.TempDir()
				args := []string{
					"--kind", string(kind),
					"--service", "svc-" + string(kind),
					"--tenant", "tenant-1",
					"--project", "project-1",
					"--base-url", "http://127.0.0.1:8080",
					"--credential-file", credential,
					"--state-dir", stateDir,
					"--git-url", "http://127.0.0.1:8081",
					"--harness-bin", "/usr/local/bin/" + string(kind),
					"--harness-arg", "--foo",
					"--harness-arg", "bar",
					"--provider", "anthropic",
					"--max-concurrency", "3",
				}
				var stderr lockedBuffer
				code := runServicesEntry(context.Background(), args, &lockedBuffer{}, &stderr)
				if code != 0 {
					t.Fatalf("exit code = %d; want 0 (stderr=%q)", code, stderr.String())
				}
				if captured.Kind != kind {
					t.Fatalf("Kind = %q; want %q", captured.Kind, kind)
				}
				if captured.Binary != "/usr/local/bin/"+string(kind) {
					t.Fatalf("Binary = %q", captured.Binary)
				}
				if !slices.Equal(captured.ExtraArgs, []string{"--foo", "bar"}) {
					t.Fatalf("ExtraArgs = %v", captured.ExtraArgs)
				}
				if captured.Model != "default-harness-model" {
					t.Fatalf("Model = %q; want default-harness-model (must not inherit KODEMA_OPENCODE_MODEL)", captured.Model)
				}
				if captured.Provider != "anthropic" {
					t.Fatalf("Provider = %q", captured.Provider)
				}
				if captured.ProxyListen != "127.0.0.1:0" {
					t.Fatalf("ProxyListen = %q; want 127.0.0.1:0", captured.ProxyListen)
				}
				if captured.ProxyAPIKey != "env-proxy-key" {
					t.Fatalf("ProxyAPIKey = %q", captured.ProxyAPIKey)
				}
				if !captured.PerTurnProxyRouting {
					t.Fatal("expected PerTurnProxyRouting == true for CLI harness")
				}
				if captured.MaxConcurrentTurns != 3 {
					t.Fatalf("MaxConcurrentTurns = %d; want 3", captured.MaxConcurrentTurns)
				}
			})
		}
	})

	t.Run("requires state-dir", func(t *testing.T) {
		var stderr lockedBuffer
		code := runServicesEntry(context.Background(), []string{
			"--kind", "claude",
			"--service", "svc-claude",
			"--tenant", "tenant-1",
			"--project", "project-1",
			"--base-url", "http://127.0.0.1:8080",
			"--credential-file", credential,
		}, &lockedBuffer{}, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), "claude service requires --state-dir") {
			t.Fatalf("code=%d stderr=%q; want exit 2 missing state-dir", code, stderr.String())
		}
	})

	t.Run("rejects sandbox mode for CLI harness kinds", func(t *testing.T) {
		var stderr lockedBuffer
		code := runServicesEntry(context.Background(), []string{
			"--kind", "codex",
			"--mode", "sandbox",
			"--service", "svc-codex",
			"--tenant", "tenant-1",
			"--project", "project-1",
			"--base-url", "http://127.0.0.1:8080",
			"--credential-file", credential,
			"--state-dir", t.TempDir(),
		}, &lockedBuffer{}, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), "worktree only") {
			t.Fatalf("code=%d stderr=%q; want exit 2 worktree only", code, stderr.String())
		}
	})

	t.Run("rejects negative max-concurrency", func(t *testing.T) {
		var stderr lockedBuffer
		code := runServicesEntry(context.Background(), []string{
			"--kind", "pi",
			"--service", "svc-pi",
			"--tenant", "tenant-1",
			"--project", "project-1",
			"--base-url", "http://127.0.0.1:8080",
			"--credential-file", credential,
			"--state-dir", t.TempDir(),
			"--max-concurrency", "-1",
		}, &lockedBuffer{}, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), "negative") {
			t.Fatalf("code=%d stderr=%q; want exit 2 negative max-concurrency", code, stderr.String())
		}
	})

	t.Run("rejects pi --provider without --model", func(t *testing.T) {
		t.Setenv("KODEMA_HARNESS_MODEL", "")
		var stderr lockedBuffer
		code := runServicesEntry(context.Background(), []string{
			"--kind", "pi",
			"--service", "svc-pi",
			"--tenant", "tenant-1",
			"--project", "project-1",
			"--base-url", "http://127.0.0.1:8080",
			"--credential-file", credential,
			"--state-dir", t.TempDir(),
			"--provider", "anthropic",
		}, &lockedBuffer{}, &stderr)
		if code != 2 || !strings.Contains(stderr.String(), "--provider requires --model") {
			t.Fatalf("code=%d stderr=%q; want exit 2 --provider requires --model", code, stderr.String())
		}
	})

	t.Run("help never leaks KODEMA_HARNESS_LLM_PROXY_API_KEY", func(t *testing.T) {
		t.Setenv("KODEMA_HARNESS_LLM_PROXY_API_KEY", "super-secret-harness-proxy-key")
		var stdout, stderr lockedBuffer
		code := runServicesEntry(context.Background(), []string{"--help"}, &stdout, &stderr)
		if code != 2 {
			t.Fatalf("exit code = %d; want 2", code)
		}
		if strings.Contains(stdout.String()+stderr.String(), "super-secret-harness-proxy-key") {
			t.Fatal("--help leaked KODEMA_HARNESS_LLM_PROXY_API_KEY")
		}
	})
}
