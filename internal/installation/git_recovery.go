package installation

import (
	"context"
	"time"

	"github.com/optimiware/kodema/internal/fault"
)

// GitRecoveryObserver reads the restored service and control-plane evidence
// under the fence. The inventory includes every protected update intersecting
// the backup gap, not just reports still visible in PostgreSQL. There is
// deliberately no ref mutation or new approval operation on this port.
type GitRecoveryObserver interface {
	ObserveGitRecovery(context.Context, BackupIdentity) (GitRecoveryEvidence, error)
}

// AuthorityReset invalidates affected credentials and fences approvals made
// before the cut. Completion must be independently observed before dispatch.
type AuthorityReset interface {
	ResetThrough(context.Context, BackupIdentity, time.Time) error
}

type GitRecoveryEvidence struct {
	Backup                  BackupIdentity
	Database, Refs, Journal time.Time
	// Through is the fenced horizon covered by the independent inventory.
	Through, RevocationsThrough                                time.Time
	CredentialsInvalidatedThrough, ApprovalsInvalidatedThrough time.Time
	Updates                                                    []RecoveredUpdate
}

// RecoveryFact is the non-secret identity common to a receive journal and
// its independently read verification record.
type RecoveryFact struct {
	VerificationID, Service, Actor, Resource, Ref, Base, Candidate string
}

type RecoveredUpdate struct {
	SourceEventID          string
	ObservedCommit         string
	Effect, VerifiedEffect RecoveryFact
	Protected              bool
	Review, VerifiedReview RecoveryFact
	// DurableReportID is either the accepted receipt's source ID or the
	// linked, durable report-only retry retained by the service.
	DurableReportID string
}

func (u RecoveredUpdate) linked() bool {
	f := u.Effect
	if u.SourceEventID == "" || u.DurableReportID != u.SourceEventID || f.VerificationID == "" || f.Service == "" || f.Actor == "" || f.Resource == "" || f.Ref == "" || f.Candidate == "" || u.ObservedCommit != f.Candidate || f != u.VerifiedEffect {
		return false
	}
	if !u.Protected {
		return true
	}
	r := u.Review
	return r.VerificationID != "" && r.Candidate != "" && r == u.VerifiedReview && r.Service == f.Service && r.Actor == f.Actor && r.Resource == f.Resource && r.Ref == f.Ref && (r.VerificationID != f.VerificationID || r == f)
}

func (e GitRecoveryEvidence) covers(identity BackupIdentity) bool {
	return e.Backup == identity && e.Updates != nil && !e.Database.IsZero() && !e.Refs.IsZero() && !e.Journal.IsZero() && !e.Through.Before(e.Database) && !e.Through.Before(e.Refs) && !e.Through.Before(e.Journal)
}

func (e GitRecoveryEvidence) authoritySafe() bool {
	return !e.RevocationsThrough.Before(e.Through) || (!e.CredentialsInvalidatedThrough.Before(e.Through) && !e.ApprovalsInvalidatedThrough.Before(e.Through))
}

func (recovery Recovery) reconcileGit(ctx context.Context, identity BackupIdentity) error {
	blocked := func(reason string) error {
		return fault.New(fault.UncertainExternalEffect, reason+"; dispatch stays fenced")
	}
	if recovery.Git == nil {
		return blocked("missing Git recovery inventory")
	}
	e, err := recovery.Git.ObserveGitRecovery(ctx, identity)
	if err != nil {
		return err
	}
	if !e.covers(identity) {
		return blocked("Git recovery points do not cover the restored set")
	}
	if !e.authoritySafe() {
		if recovery.Reset == nil {
			return blocked("revocation history is incomplete")
		}
		if err := recovery.Reset.ResetThrough(ctx, identity, e.Through); err != nil {
			return err
		}
		observed, err := recovery.Git.ObserveGitRecovery(ctx, identity)
		if err != nil {
			return err
		}
		if !observed.covers(identity) || observed.Through.Before(e.Through) || !observed.authoritySafe() {
			return blocked("credential and approval invalidation not confirmed")
		}
		e = observed
	}
	seen := map[string]bool{}
	for _, u := range e.Updates {
		if !u.linked() || seen[u.SourceEventID] {
			return blocked("unresolved Git report " + u.SourceEventID)
		}
		seen[u.SourceEventID] = true
	}
	return ctx.Err()
}
