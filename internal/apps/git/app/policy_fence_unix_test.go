//go:build unix

package app

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/apps/git/app/native"
)

// Kill the real provisioner while Git has prepared, but not committed,
// the trusted ref update. Only the surviving Git process can own the flock.
func TestRepairWaitsForOrphanedPolicyUpdate(t *testing.T) {
	const helper = "KODEMA_TEST_ORPHAN_POLICY_ROOT"
	if root := os.Getenv(helper); root != "" {
		mustProvisionRepository(t, repositoryProvisionConfig(provisionLayout{
			storageRoot: filepath.Join(root, "repos"), home: filepath.Join(root, "home"),
		}, repositoryProvisionName))
		return
	}
	layout := newProvisionLayout(t)
	mustProvisionTenant(t, layout.config())
	admin := layout.repositoryPath()
	pipe := func(name string) *os.File {
		t.Helper()
		path := filepath.Join(admin, name)
		if err := syscall.Mkfifo(path, 0600); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_RDWR|syscall.O_NONBLOCK, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}
	ready, resume := pipe("prepared"), pipe("resume")
	// Close the hook's copy explicitly so it cannot mask a missing lock in
	// update-ref. Never let the helper Git process inherit the test's pipes.
	const hook = `#!/bin/sh
exec 3>&-
if test "$1" = prepared; then
  printf x >"$GIT_DIR/prepared"
  read -r reply <"$GIT_DIR/resume" && test "$reply" = commit || exit 1
fi
`
	if err := os.WriteFile(filepath.Join(admin, "hooks", "reference-transaction"), []byte(hook), 0700); err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRepairWaitsForOrphanedPolicyUpdate$", "-test.count=1")
	child.Env = append(os.Environ(), helper+"="+layout.root)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
		_, _ = resume.WriteString("abort\n")
	}()
	if err := ready.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(ready, make([]byte, 1)); err != nil {
		t.Fatalf("waiting for prepared update-ref: %v", err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("provisioner returned normally")
	}

	tenant := layout.tenantDirectory()
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	if err := native.BeginPolicyFence(ctx, tenant, "repair"); !errors.Is(err, context.DeadlineExceeded) || native.PolicyFenced(tenant) {
		t.Fatalf("repair raced the orphaned update: %v", err)
	}
	if _, err := resume.WriteString("commit\n"); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	if err := native.BeginPolicyFence(ctx, tenant, "repair"); err != nil {
		t.Fatal(err)
	}
	defer native.EndPolicyFence(tenant, "repair")
	if got := repositoryProvisionPolicy(t, layout.config().Environment, admin); !strings.Contains(got, "repo "+repositoryProvisionName+"\n") {
		t.Fatalf("fence acquired before native policy publication: %s", got)
	}
}
