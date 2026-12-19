//go:build unix

package app

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/apps/git"
)

func TestReconcileManagedReceiveLocksAndSyncsWorkerDirectory(t *testing.T) {
	dir := t.TempDir()
	// Do not use filepath.Join for the final "..": the kernel would follow
	// this symlink to the decoy before resolving the parent component.
	if err := os.Symlink(t.TempDir(), filepath.Join(dir, "jump")); err != nil {
		t.Fatal(err)
	}
	q := ReconcileManagedConfig{
		TenantID: provisionTenantID, StorageRoot: t.TempDir(), JournalDirectory: dir + "/jump/..",
		Repository: "shop/cart", Ref: "refs/heads/work/t1", SourceEventID: "lost-post",
		VerificationID: "verification-1", ObservedCommit: strings.Repeat("a", 40), ConfirmedStopped: true,
	}
	entry := recoveryEntry(q.SourceEventID)
	entry.Managed, entry.ManagedTenant, entry.State = true, string(q.TenantID), git.JournalUnproven
	entry.Repository, entry.Ref, entry.Candidate = q.Repository, q.Ref, q.ObservedCommit
	seedJournalEntry(t, dir, entry)

	release, err := lockJournal(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if err := ReconcileManagedReceive(t.Context(), q); err == nil {
		t.Fatal("symlink/.. bypassed worker lock")
	}
	release()
	gate := Server{tenant: q.TenantID, journalDirectory: dir}
	if err := gate.installGuard(q.Repository, "receive-orphan"); err != nil {
		t.Fatal(err)
	}
	if err := ReconcileManagedReceive(t.Context(), q); err == nil {
		t.Fatal("symlink/.. bypassed native guard")
	}
	if err := os.Remove(filepath.Join(gate.guardDir(q.Repository), "receive-orphan")); err != nil {
		t.Fatal(err)
	}

	// The terminal rename is already visible. An unsuccessful sync must
	// still surface, and a retry must sync again under the same lock.
	failure := errors.New("directory sync failed")
	calls := 0
	syncDir := func(path string) error {
		calls++
		if path != dir {
			t.Fatalf("sync of %q, want %q", path, dir)
		}
		if unlock, err := lockJournal(dir, false); err == nil {
			unlock()
			t.Fatal("released exclusive lock before directory sync")
		}
		if calls == 1 {
			return failure
		}
		return syncGuardDir(path)
	}
	if err := reconcileManagedReceive(t.Context(), q, syncDir); !errors.Is(err, failure) {
		t.Fatalf("lost sync failure: %v", err)
	}
	if err := reconcileManagedReceive(t.Context(), q, syncDir); err != nil || calls != 2 {
		t.Fatalf("retry: %v, sync calls %d", err, calls)
	}
	if got := loadJournalEntry(t, dir, q.SourceEventID); got.State != entry.State || !got.At.Equal(entry.At) {
		t.Fatalf("retry rewrote terminal entry: %+v", got)
	}
	entry.SourceEventID, entry.State = "accepted", git.JournalAccepted
	q.SourceEventID = entry.SourceEventID
	seedJournalEntry(t, dir, entry)
	if err := reconcileManagedReceive(t.Context(), q, syncDir); err == nil || calls != 2 ||
		loadJournalEntry(t, dir, q.SourceEventID).State != git.JournalAccepted {
		t.Fatal("maintenance touched an accepted receive")
	}
}
