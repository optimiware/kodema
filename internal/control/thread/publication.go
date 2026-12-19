package thread

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Publisher owns the decision at action success. The adapter supplies a
// complete lifecycle unit, already fenced against the admitted reservation.
type Publisher struct {
	Git       observation.Reader
	Proofs    verify.AppliedWorkReader
	ProofLock func(api.AppliedWorkUpdate) (store.Lock, error)
	Objects   kv.ObjectStore
}

type Publication struct {
	Observation observation.Request
	Lease       api.VerifiedWorkPush
	Pin         *api.CodingPin
	Mapping     api.RevisionMapping
	Outputs     engine.Outputs
	Action      id.ActionName
	Starter     api.Actor
	At          time.Time
	Lifecycle   uint64
	Terminal    bool
}

func (p Publisher) Publish(ctx context.Context, db store.Executor, r Publication, unit store.Unit) (store.UnitResult, error) {
	var result store.UnitResult
	q := r.Observation
	if p.Git == nil || p.Proofs == nil || p.ProofLock == nil || p.Objects == nil {
		return result, fault.New(fault.DependencyUnavailable, "publication unavailable")
	}
	candidate := r.Outputs[id.OutputKey(r.Mapping.Commit)]
	summary, supplied := r.Outputs[id.OutputKey(r.Mapping.Summary)]
	unchanged := candidate == r.Lease.CheckoutCommit
	if !coding.ValidOID(candidate) || len(candidate) != len(r.Lease.CheckoutCommit) ||
		unchanged && (supplied || candidate != r.Lease.OldTip) {
		return result, fault.New(fault.InvalidInput, "invalid publication candidate")
	}
	if supplied {
		key, err := kv.ParseKey(summary)
		if err != nil {
			return result, err
		}
		if _, err := p.Objects.Get(ctx, q.Scope, key); err != nil {
			if class, _ := fault.ClassOf(err); class == fault.NotFound {
				return result, fault.New(fault.InvalidInput, "publication summary unavailable")
			}
			return result, err
		}
	}
	q.FenceReceives, q.RequireDescendant = true, !unchanged
	var attempted, committed bool
	err := p.Git.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
		if attempted || o.Fence.ThreadID != q.ThreadID || !sameWork(r.Pin, Thread{Pin: o.Fence.Pin}.CodingPin()) {
			return observation.RolledBack, fault.New(fault.VersionConflict, "producer reservation changed")
		}
		attempted = true
		if o.WorkTip != candidate {
			return observation.RolledBack, fault.New(fault.InvalidInput, "publication candidate differs from live work tip")
		}
		if err := o.GuardAuthority(&unit); err != nil {
			return observation.RolledBack, err
		}
		if err := o.Fence.Guard(&unit); err != nil {
			return observation.RolledBack, err
		}
		if !unchanged {
			proof, err := p.applied(ctx, r, candidate)
			if err != nil {
				return observation.RolledBack, err
			}
			lock, err := p.ProofLock(proof)
			if err != nil {
				return observation.RolledBack, err
			}
			unit.Locks = append(unit.Locks, lock)
			if err := r.advance(&unit, o.Fence, proof, summary); err != nil {
				return observation.RolledBack, err
			}
		} else {
			// A push followed by external restoration is not a no-op. Look
			// across all candidates while the live receive fence is held.
			query, staged := r.proofQuery("")
			found, err := p.Proofs.HasAppliedWorkUpdate(ctx, query, staged)
			if err != nil {
				return observation.RolledBack, err
			}
			if found {
				return observation.RolledBack, fault.New(fault.InvalidInput, "unchanged result after an applied work push")
			}
			if r.Terminal {
				unit.Writes = append(unit.Writes, store.Write{Table: "threads", ID: string(q.ThreadID),
					Expect: map[string]any{"writer_execution_id": r.Lease.WorkAttempt.ExecutionID},
					Values: map[string]any{"writer_execution_id": nil}})
			}
		}
		var err error
		result, err = db.Execute(ctx, q.Scope, unit)
		switch commitOutcome(err) {
		case WorkspaceCommitted:
			committed = true
			return observation.Committed, nil
		case WorkspaceRolledBack:
			return observation.RolledBack, err
		default:
			return observation.Uncertain, err
		}
	})
	if committed {
		return result, nil
	}
	if err == nil {
		err = fault.New(fault.InternalFailure, "missing publication decision")
	}
	return result, err
}

func (r Publication) proofQuery(candidate string) (verify.AppliedWorkQuery, uint64) {
	q := verify.AppliedWorkQuery{Scope: r.Observation.Scope, Lease: r.Lease,
		ResourceID: r.Pin.RepositoryResourceID, WorkRef: r.Pin.WorkRef, Candidate: candidate}
	if r.Observation.Actor.Kind == identity.KindExecution {
		q.Lease.WorkAttempt.ExpectedActionVersion = 0
		return q, r.Lease.WorkAttempt.ExpectedActionVersion
	}
	return q, 0
}

func (p Publisher) applied(ctx context.Context, r Publication, candidate string) (api.AppliedWorkUpdate, error) {
	q, staged := r.proofQuery(candidate)
	var proof api.AppliedWorkUpdate
	var ok bool
	var err error
	attempt := r.Lease.WorkAttempt
	if staged != 0 {
		proof, ok, err = p.Proofs.RecoverStagedWorkUpdate(ctx, q, staged)
		if err == nil && ok && proof.WorkAttempt.ExpectedActionVersion >= attempt.ExpectedActionVersion {
			return proof, fault.New(fault.InvalidInput, "invalid pre-staging proof version")
		}
		attempt.ExpectedActionVersion = proof.WorkAttempt.ExpectedActionVersion
	} else {
		proof, ok, err = p.Proofs.ReadAppliedWorkUpdate(ctx, q)
	}
	if err != nil {
		return proof, err
	}
	if !ok {
		return proof, fault.New(fault.DependencyUnavailable, "awaiting applied work report")
	}
	if proof.Validate() != nil || proof.WorkAttempt != attempt || proof.RepositoryResourceID != q.ResourceID ||
		proof.WorkRef != q.WorkRef || proof.Candidate != candidate || proof.OldTip != r.Lease.OldTip ||
		proof.RepositoryBindingVersion != r.Lease.RepositoryBindingVersion || proof.WorkRevision != r.Lease.WorkRevision {
		return proof, fault.New(fault.InvalidInput, "mismatched work proof")
	}
	return proof, nil
}

func (r Publication) advance(u *store.Unit, f store.CodingFence, proof api.AppliedWorkUpdate, summary string) error {
	a := proof.WorkAttempt
	actor := api.Actor{Kind: "execution", ID: a.ExecutionID}
	if r.Observation.Actor.Kind == identity.KindService {
		actor = api.Actor{Kind: "service", ID: string(r.Observation.Actor.ID)}
	}
	if actor != proof.Actor {
		if actor.Kind != "service" || proof.Actor.Kind != "execution" {
			return fault.New(fault.InvalidInput, "wrong work producer")
		}
		u.Locks = append(u.Locks, store.Lock{Table: "executions", IDs: []string{a.ExecutionID},
			Expect: map[string]any{"work_child_id": proof.Actor.ID}})
	}
	at := r.At.UTC().Truncate(time.Microsecond)
	if err := f.Publish(u, store.RevisionProducer{ExecutionID: id.ExecutionID(a.ExecutionID), ActionID: id.ActionID(a.ActionID),
		ActionName: r.Action, Actor: coding.Actor(actor), Commit: proof.Candidate, SummaryRef: summary, At: at, ReleaseWriter: r.Terminal}); err != nil {
		return err
	}
	pin := Thread{Pin: f.Pin}.CodingPin()
	change := api.RevisionChange{Kind: "published", ThreadID: string(f.ThreadID), Actor: actor, At: at, LifecycleVersion: r.Lifecycle,
		PreviousWorkRevision: pin.WorkRevision, PreviousWorkCommit: pin.WorkCommit, PreviousWorkRef: pin.WorkRef,
		VerificationID: proof.VerificationID, SourceEventID: proof.SourceEventID}
	pin.WorkRevision++
	pin.WorkCommit, pin.CheckoutCommit, pin.WorkRefUnborn, pin.SummaryRef = proof.Candidate, proof.Candidate, false, summary
	pin.WorkOrigin, pin.WorkActor, pin.WorkAt = coding.Producer, &actor, &at
	pin.WorkExecutionID, pin.WorkActionName = a.ExecutionID, string(r.Action)
	change.Pin = *pin
	if err := change.Validate(); err != nil {
		return fault.Wrap(fault.InternalFailure, "invalid publication event", err)
	}
	data, err := json.Marshal(change)
	if err != nil {
		return err
	}
	detail, err := json.Marshal(struct {
		api.RevisionChange
		Initiator api.Actor             `json:"initiator"`
		Proof     api.AppliedWorkUpdate `json:"proof"`
	}{change, r.Starter, proof})
	if err != nil {
		return err
	}
	key := sha256.Sum256([]byte(a.ExecutionID + "\x00" + a.ActionID))
	suffix := hex.EncodeToString(key[:16])
	scope := r.Observation.Scope
	envelope, err := event.NewEnvelope(id.EventID("published-"+suffix), event.SystemSource, scope, at,
		event.EnvelopeInput{Type: event.TypeThreadRevisionPublished, SubjectID: change.ThreadID, SubjectVersion: r.Lifecycle,
			CorrelationID: a.ExecutionID, CausationID: proof.EventID, Data: data})
	if err != nil {
		return err
	}
	u.Audit = append(u.Audit, event.Audit{ID: id.EventID("publication-" + suffix), Scope: scope, Actor: id.PrincipalID(actor.ID),
		Operation: string(envelope.Type), At: at, Detail: string(detail)})
	u.Events = append(u.Events, envelope)
	return nil
}
