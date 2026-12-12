package procutil

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/apps/harness"
)

func TestClassifyRunError(t *testing.T) {
	t.Run("success returns nil", func(t *testing.T) {
		if err := ClassifyRunError(context.Background(), "claude", "claude turn error", harness.TurnProxyBinding{}, RunOutcome{ExitCode: 0}, "", nil); err != nil {
			t.Fatalf("got %v; want nil", err)
		}
	})

	t.Run("runErr preserves cancellation and abort without non-transient misclassification", func(t *testing.T) {
		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		rawErr := errors.New("killed: invalid_api_key")
		err := ClassifyRunError(cancelledCtx, "codex", "codex turn failed", harness.TurnProxyBinding{}, RunOutcome{Stderr: "authentication_error"}, "", rawErr)
		if errors.Is(err, harness.ErrNonTransientTurn) {
			t.Fatalf("cancelled ctx misclassified as non-transient: %v", err)
		}
		if !errors.Is(err, rawErr) {
			t.Fatalf("err = %v; want rawErr", err)
		}

		abortedErr := ClassifyRunError(context.Background(), "codex", "codex turn failed", harness.TurnProxyBinding{}, RunOutcome{Aborted: true, Stderr: "invalid_api_key"}, "", rawErr)
		if errors.Is(abortedErr, harness.ErrNonTransientTurn) {
			t.Fatalf("aborted outcome misclassified as non-transient: %v", abortedErr)
		}
	})

	t.Run("runErr budget exceeded wins over abort and non-transient", func(t *testing.T) {
		rawErr := errors.New("process failed")
		err := ClassifyRunError(context.Background(), "pi", "pi turn failed", harness.TurnProxyBinding{}, RunOutcome{Aborted: true, Stderr: "budget_exceeded and invalid_api_key"}, "", rawErr)
		if !errors.Is(err, harness.ErrBudgetExceeded) {
			t.Fatalf("err = %v; want ErrBudgetExceeded", err)
		}
	})

	t.Run("runErr non-transient stderr when active", func(t *testing.T) {
		rawErr := errors.New("exit 1")
		err := ClassifyRunError(context.Background(), "pi", "pi turn failed", harness.TurnProxyBinding{}, RunOutcome{Stderr: "HTTP 401 unauthorized: invalid_api_key"}, "", rawErr)
		if !errors.Is(err, harness.ErrNonTransientTurn) {
			t.Fatalf("err = %v; want ErrNonTransientTurn", err)
		}
	})

	t.Run("streamErr redacts secrets and preserves driver prefix", func(t *testing.T) {
		err := ClassifyRunError(context.Background(), "claude", "claude turn error", harness.TurnProxyBinding{}, RunOutcome{}, "failed with Bearer kodsvc.secret-token-value", nil)
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.HasPrefix(err.Error(), "claude turn error: ") {
			t.Fatalf("err = %q; want claude turn error prefix", err.Error())
		}
		if strings.Contains(err.Error(), "secret-token-value") {
			t.Fatalf("secret leaked in error: %q", err.Error())
		}
	})

	t.Run("streamErr classifies budget exceeded", func(t *testing.T) {
		err := ClassifyRunError(context.Background(), "codex", "codex turn failed", harness.TurnProxyBinding{}, RunOutcome{}, "budget exceeded for thread", nil)
		if !errors.Is(err, harness.ErrBudgetExceeded) || !strings.Contains(err.Error(), "codex turn failed:") {
			t.Fatalf("err = %v; want ErrBudgetExceeded with codex turn failed prefix", err)
		}
	})

	t.Run("exit code without stderr omits trailing colon", func(t *testing.T) {
		err := ClassifyRunError(context.Background(), "pi", "pi turn failed", harness.TurnProxyBinding{}, RunOutcome{ExitCode: 42}, "", nil)
		if err == nil || err.Error() != "pi exited with code 42" {
			t.Fatalf("err = %v; want 'pi exited with code 42'", err)
		}
	})

	t.Run("exit code with redacted stderr and non-transient marker", func(t *testing.T) {
		err := ClassifyRunError(context.Background(), "codex", "codex turn failed", harness.TurnProxyBinding{}, RunOutcome{
			ExitCode: 1,
			Stderr:   "invalid_api_key for Bearer kodsvc.leaked-token",
		}, "", nil)
		if !errors.Is(err, harness.ErrNonTransientTurn) {
			t.Fatalf("err = %v; want ErrNonTransientTurn", err)
		}
		if strings.Contains(err.Error(), "leaked-token") {
			t.Fatalf("secret leaked in stderr diagnostic: %q", err.Error())
		}
		if !strings.Contains(err.Error(), "codex exited with code 1:") {
			t.Fatalf("err = %q; want 'codex exited with code 1:'", err.Error())
		}
	})

	t.Run("proxy budget and non-transient details format identically across branches", func(t *testing.T) {
		proxyNT := harness.TurnProxyBinding{NonTransientError: func() string { return "HTTP 401 unauthorized" }}
		proxyBudget := harness.TurnProxyBinding{BudgetExceeded: func() bool { return true }, NonTransientError: func() string { return "HTTP 401" }}

		if err := ClassifyRunError(context.Background(), "claude", "claude turn error", proxyBudget, RunOutcome{ExitCode: 2}, "", nil); !errors.Is(err, harness.ErrBudgetExceeded) || !strings.HasSuffix(err.Error(), "claude exited with code 2") {
			t.Fatalf("budget exit err = %v", err)
		}
		if err := ClassifyRunError(context.Background(), "claude", "claude turn error", proxyNT, RunOutcome{ExitCode: 2}, "", nil); !errors.Is(err, harness.ErrNonTransientTurn) || !strings.HasSuffix(err.Error(), "claude exited with code 2 (HTTP 401 unauthorized)") {
			t.Fatalf("non-transient empty stderr exit err = %v", err)
		}
		if err := ClassifyRunError(context.Background(), "codex", "codex turn failed", proxyNT, RunOutcome{ExitCode: 1, Stderr: "boom"}, "", nil); !errors.Is(err, harness.ErrNonTransientTurn) || !strings.HasSuffix(err.Error(), "codex exited with code 1: boom (HTTP 401 unauthorized)") {
			t.Fatalf("non-transient stderr exit err = %v", err)
		}
		if err := ClassifyRunError(context.Background(), "pi", "pi turn failed", proxyNT, RunOutcome{}, "stream oops", nil); !errors.Is(err, harness.ErrNonTransientTurn) || !strings.HasSuffix(err.Error(), "pi turn failed: stream oops (HTTP 401 unauthorized)") {
			t.Fatalf("non-transient stream err = %v", err)
		}
		if err := ClassifyRunError(context.Background(), "pi", "pi turn failed", proxyNT, RunOutcome{}, "", errors.New("wait failed")); !errors.Is(err, harness.ErrNonTransientTurn) || !strings.HasSuffix(err.Error(), "wait failed (HTTP 401 unauthorized)") {
			t.Fatalf("non-transient runErr = %v", err)
		}
	})
}
