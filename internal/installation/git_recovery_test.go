package installation

import (
	"context"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/fault"
)

type gitInventory struct {
	evidence GitRecoveryEvidence
	resets   int
	confirm  bool
}

func (g *gitInventory) ObserveGitRecovery(context.Context, BackupIdentity) (GitRecoveryEvidence, error) {
	return g.evidence, nil
}
func (g *gitInventory) ResetThrough(_ context.Context, _ BackupIdentity, through time.Time) error {
	g.resets++
	g.evidence.CredentialsInvalidatedThrough = through
	if g.confirm {
		g.evidence.ApprovalsInvalidatedThrough = through
	}
	return nil
}

func coordinatedEvidence(identity BackupIdentity) GitRecoveryEvidence {
	now := time.Unix(100, 0)
	return GitRecoveryEvidence{Backup: identity, Database: now, Refs: now, Journal: now, Through: now, RevocationsThrough: now, Updates: []RecoveredUpdate{}}
}

func TestGitAheadOfDatabaseRequiresObservedReconciliation(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		missing, partial, allow bool
	}{
		{"verification lost", true, false, false}, {"old decisions still usable", false, true, false}, {"invalidation and both links confirmed", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := BackupIdentity{ID: "before-push"}
			log, backup, restore, fence, dispatch := newFakes()
			restore.evidence = evidence(identity)
			restore.reconcileResult = ReconcileResult{Reconciled: true, Services: []string{"git"}}
			runner := recovery(log, backup, restore, fence, dispatch)
			points := coordinatedEvidence(identity)
			points.Through = points.Database.Add(time.Hour)
			points.Refs, points.Journal = points.Through, points.Through
			effect := RecoveryFact{"effect", "git", "actor", "web", "main", "moved", "applied"}
			review := RecoveryFact{"review", "git", "actor", "web", "main", "base", "reviewed"}
			u := RecoveredUpdate{SourceEventID: "receive-1", ObservedCommit: "applied", Effect: effect, VerifiedEffect: effect, Protected: true, Review: review, VerifiedReview: review, DurableReportID: "receive-1"}
			if tc.missing {
				u.VerifiedReview = RecoveryFact{}
			}
			points.Updates = []RecoveredUpdate{u}
			g := &gitInventory{evidence: points, confirm: !tc.partial}
			runner.Git, runner.Reset = g, g
			result, err := runner.RunRestore(t.Context(), identity, RestorePlan{Scope: DefaultBackupScope()})
			if g.resets != 1 {
				t.Fatalf("uncertain authority not invalidated: %d", g.resets)
			}
			if tc.allow {
				if err != nil || dispatch.calls != 1 || !result.Reconciled {
					t.Fatalf("reconciled result: %+v %v", result, err)
				}
			} else {
				assertFaultClass(t, err, fault.UncertainExternalEffect)
				if dispatch.calls != 0 || result.Reconciled {
					t.Fatal("unsafe dispatch")
				}
			}
		})
	}
}
