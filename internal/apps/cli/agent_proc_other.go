//go:build !unix

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func ensurePrivateAgentDir(dir string) error {
	cleaned := filepath.Clean(strings.TrimSpace(dir))
	if cleaned == "" || cleaned == "." || cleaned == string(filepath.Separator) {
		return fmt.Errorf("agent directory %q is invalid", dir)
	}
	return os.MkdirAll(cleaned, 0o700)
}

func startDetachedAgentProcess(_ context.Context, _ AgentProcessSpec) (int, error) {
	return 0, errors.New("local background agent processes are only supported on Unix platforms")
}

func agentProcessAlive(_ int, _ string) bool {
	return false
}

func stopAgentProcess(_ context.Context, _ int, _ string) error {
	return nil
}
