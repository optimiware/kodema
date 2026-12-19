package app

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/apps/git/app/native"
	"github.com/optimiware/kodema/internal/id"
)

type ReconcileManagedConfig struct {
	TenantID                                                       id.TenantID
	StorageRoot, JournalDirectory                                  string
	Repository, Ref, SourceEventID, VerificationID, ObservedCommit string
	ConfirmedStopped                                               bool
}

// ReconcileManagedReceive is deliberately offline. This closes the journal
// barrier only: an observed candidate is not proof of the producing receive.
func ReconcileManagedReceive(ctx context.Context, q ReconcileManagedConfig) error {
	return reconcileManagedReceive(ctx, q, syncGuardDir)
}

func reconcileManagedReceive(ctx context.Context, q ReconcileManagedConfig, syncDir func(string) error) error {
	if !q.ConfirmedStopped || !id.Valid(string(q.TenantID)) || !id.Valid(q.SourceEventID) || !id.Valid(q.VerificationID) ||
		!filepath.IsAbs(q.StorageRoot) || !filepath.IsAbs(q.JournalDirectory) || !api.ValidRepositoryName(q.Repository) ||
		!strings.HasPrefix(q.Ref, "refs/heads/work/") || !api.ValidBranchName(strings.TrimPrefix(q.Ref, "refs/heads/")) ||
		(len(q.ObservedCommit) != 40 && len(q.ObservedCommit) != 64) || strings.Trim(q.ObservedCommit, "0123456789abcdef") != "" {
		return fmt.Errorf("require stopped worker, absolute storage and journal paths, and exact managed receive identity")
	}
	// Match newServer and FileJournal before opening anything. In particular,
	// letting the OS follow "symlink/.." first can lock a different inode.
	q.JournalDirectory = filepath.Clean(q.JournalDirectory)
	release, err := lockJournal(q.JournalDirectory, true)
	if err != nil {
		return err
	}
	defer release()
	gate := Server{tenant: q.TenantID, journalDirectory: q.JournalDirectory}
	if busy, err := gate.hasGuard(q.Repository, false); err != nil || busy {
		return fmt.Errorf("repository has unresolved native or decision guards")
	}
	journal, err := git.NewFileJournal(q.JournalDirectory)
	if err != nil {
		return err
	}
	entry, found, err := journal.Load(ctx, q.SourceEventID)
	if err != nil {
		return err
	}
	if !found || !entry.Managed || entry.ManagedTenant != string(q.TenantID) || entry.Repository != q.Repository ||
		entry.Ref != q.Ref || entry.VerificationID != q.VerificationID || entry.Candidate != q.ObservedCommit ||
		entry.Evidence != nil || entry.ExpectedBase == entry.Candidate {
		return fmt.Errorf("managed receive identity mismatch")
	}
	switch entry.State {
	case git.JournalUnproven:
		// A previous Record may have renamed the entry successfully but
		// failed its directory sync. Visibility alone isn't durable success.
		return syncDir(q.JournalDirectory)
	case git.JournalUncertain, git.JournalIntended:
	default:
		return fmt.Errorf("cannot discard a settled receive")
	}
	local, err := git.NewLocalStorage(q.StorageRoot)
	if err != nil {
		return err
	}
	storage, err := native.NewSafeStorage(local, q.StorageRoot, q.TenantID)
	if err != nil {
		return err
	}
	path, err := storage.RepositoryPath(q.TenantID, q.Repository)
	if err != nil {
		return err
	}
	executor, err := NewExecutor(ExecutorConfig{Env: provisionGitEnvironment(nil)})
	if err != nil {
		return err
	}
	check := func(code int, want string, args ...string) bool {
		r, err := executor.Run(ctx, git.Command{Name: "git", Args: append([]string{"--no-replace-objects", "--git-dir", path}, args...)})
		return err == nil && r.ExitCode == code && len(r.Stderr) == 0 && strings.TrimSpace(string(r.Stdout)) == want
	}
	if !check(0, "true", "rev-parse", "--is-bare-repository") ||
		!check(1, "", "symbolic-ref", "-q", q.Ref) ||
		!check(0, q.ObservedCommit, "show-ref", "--hash", "--verify", q.Ref) ||
		!check(0, "commit", "cat-file", "-t", q.ObservedCommit) {
		return fmt.Errorf("direct work ref does not match the observed commit")
	}
	entry.State, entry.At = git.JournalUnproven, time.Now().UTC()
	return journal.Record(ctx, entry)
}
