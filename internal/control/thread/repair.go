package thread

import (
	"context"
	"encoding/json"
	"reflect"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type RepairCommand struct {
	Actor     authorize.Principal
	Scope     tenancy.Scope
	Operation authorize.OperationName
	Request   api.RevisionRepairRequest
	Lifecycle uint64
	CallerKey string
	Content   receipt.Content
}

type RepairStore interface {
	NewRecoveryRef() string
	RepairWriters(context.Context, tenancy.Scope, id.ThreadID) ([]ExecutionView, error)
	CommitRepair(context.Context, RepairUnit) (replayed bool, err error)
}

type RepairUnit struct {
	Scope       tenancy.Scope
	Observation observation.GitObservation
	Writers     []store.Lock
	Receipt     receipt.Record
	Audit       event.Audit
	Event       event.Envelope
	Result      api.RevisionRepairResult
}

// RepairReceipt keeps the original binding incarnation private. Public
// resource IDs and versions alone can be reused after delete/recreate.
type RepairReceipt struct {
	Result        api.RevisionRepairResult `json:"result"`
	BindingID     string                   `json:"binding_id"`
	BindingSHA256 [32]byte                 `json:"binding_sha256"`
}

// Repair consults a receipt before applying any first-use predicates. A SQL
// replay (including a concurrent winner) never substitutes for Git authority.
func (s *Service) Repair(ctx context.Context, c RepairCommand) (api.RevisionRepairResult, error) {
	var zero api.RevisionRepairResult
	if err := c.Request.ValidateFor(string(c.Operation)); err != nil {
		return zero, err
	}
	if !id.Valid(c.Request.ThreadID) || c.Lifecycle == 0 || c.Lifecycle > api.MaxSafeRevision || c.CallerKey == "" {
		return zero, fault.New(fault.InvalidInput, "repair requires thread, lifecycle and idempotency key")
	}
	if err := (api.Request{IdempotencyKey: c.CallerKey}).Validate(); err != nil {
		return zero, err
	}
	if c.Actor.Kind != identity.KindHuman {
		return zero, fault.New(fault.Forbidden, "repair requires a human")
	}
	if err := s.authorize(ctx, c.Actor, c.Operation, c.Scope); err != nil {
		return zero, err
	}
	if _, err := s.confirmActor(ctx, c.Actor, c.Operation, c.Scope); err != nil {
		return zero, err
	}
	if s.coding == nil || s.coding.RepairGit == nil || s.coding.Repairs == nil {
		return zero, fault.New(fault.UnsupportedCapability, "coding repair is not enabled")
	}
	lookup := func() (api.RevisionRepairResult, bool, error) {
		record, hit, err := recoverCommand[RepairReceipt](ctx, s, c.Scope, c.Actor, c.Operation, c.CallerKey, c.Content)
		if err != nil || !hit {
			return zero, false, err
		}
		result := record.Result
		if result.Validate() != nil || result.ThreadID != c.Request.ThreadID || !id.Valid(record.BindingID) ||
			result.RepositoryResourceID != c.Request.RepositoryResourceID || result.RepositoryBindingVersion != c.Request.RepositoryBindingVersion {
			return zero, false, fault.New(fault.InternalFailure, "invalid repair receipt")
		}
		q := c.observation()
		q.FenceReceives = false
		if c.Operation == api.OperationResetRevision {
			q.RecoveryRef = result.WorkRef
		}
		err = s.coding.RepairGit.AuthorizeRepairReplay(ctx, q, observation.RepairAccess{
			BindingID: record.BindingID, BindingSHA256: record.BindingSHA256, ResourceID: result.RepositoryResourceID,
			Repository: result.Repository, Version: result.RepositoryBindingVersion, Ref: c.Request.WorkRef,
		})
		if err != nil {
			return zero, false, err
		}
		return result, true, nil
	}
	if result, hit, err := lookup(); hit || err != nil {
		return result, err
	}
	result, replayed, err := s.tryRepair(ctx, c)
	if err == nil && !replayed {
		return result, nil
	}
	if winner, hit, lookupErr := lookup(); hit || lookupErr != nil {
		return winner, lookupErr
	}
	if err == nil {
		err = fault.New(fault.UncertainExternalEffect, "repair receipt unavailable; retry the identical request")
	}
	return zero, err
}

func (c RepairCommand) observation() observation.Request {
	return observation.Request{Scope: c.Scope, Actor: c.Actor, ThreadID: id.ThreadID(c.Request.ThreadID), Repair: true, FenceReceives: true}
}

func (s *Service) tryRepair(ctx context.Context, c RepairCommand) (api.RevisionRepairResult, bool, error) {
	var zero api.RevisionRepairResult
	q := c.observation()
	t, err := s.reader.Get(ctx, c.Scope, q.ThreadID)
	if err != nil {
		return zero, false, err
	}
	if t.Scope != c.Scope || t.ID != q.ThreadID || t.State != StateOpen || t.PurgedAt != nil || t.Question != nil ||
		t.LifecycleVersion != c.Lifecycle || c.Lifecycle >= api.MaxSafeRevision {
		return zero, false, conflict("lifecycle_changed", "Repair requires the current open thread.")
	}
	r := c.Request
	if t.TopicKind != "" || t.TopicKey != "" || !t.Pin.ValidFor(r.ThreadID) || t.RepositoryResourceID != r.RepositoryResourceID ||
		t.RepositoryBindingVersion != r.RepositoryBindingVersion || t.WorkRef != r.WorkRef {
		return zero, false, conflict("binding_changed", "Refresh the bound workspace before repairing.")
	}
	if t.WriterExecutionID != "" {
		return zero, false, writerConflict(t.WriterExecutionID)
	}
	writers, err := s.coding.Repairs.RepairWriters(ctx, c.Scope, t.ID)
	if err != nil {
		return zero, false, err
	}
	var locks []store.Lock
	for _, v := range writers {
		if !v.State.Terminal() || !v.StopEvidence.IsConfirmed() {
			return zero, false, writerConflict(v.ID)
		}
		locks = append(locks, store.Lock{Table: "executions", IDs: []string{string(v.ID)}, ExpectVersion: v.Version,
			Expect: map[string]any{"thread_id": r.ThreadID, "state": string(v.State)}})
	}
	if c.Operation == api.OperationResetRevision {
		q.RecoveryRef = s.coding.Repairs.NewRecoveryRef()
	}
	var result api.RevisionRepairResult
	var called, replayed bool
	err = s.coding.RepairGit.WithObservation(ctx, q, func(o observation.GitObservation) (observation.Outcome, error) {
		if called || len(o.Authority) == 0 || o.Fence.ThreadID != t.ID || !reflect.DeepEqual(o.Fence.Pin, t.Pin) || o.Fence.ValidateBinding() != nil {
			return observation.RolledBack, conflict("binding_changed", "Refresh the bound workspace before repairing.")
		}
		called = true
		if t.WorkRevision != r.ExpectedWorkRevision || t.WorkCommit != r.ExpectedWorkCommit {
			e := conflict("stale_candidate", "Recorded revision changed; inspect it again.")
			e.Details.WorkRevision, e.Details.RecordedWorkCommit = &t.WorkRevision, &t.WorkCommit
			return observation.RolledBack, e
		}
		want := t.WorkCommit
		if t.WorkRefUnborn {
			want = ""
		}
		if o.WorkTip != r.ObservedWorkCommit || o.WorkTip == want {
			return observation.RolledBack, conflict("stale_observation", "Work ref moved or matches the recorded lease; inspect again.")
		}
		unit, err := s.planRepair(c, t, o, q.RecoveryRef)
		if err != nil {
			return observation.RolledBack, err
		}
		unit.Writers = locks
		replayed, err = s.coding.Repairs.CommitRepair(ctx, unit)
		if err != nil {
			if commitOutcome(err) == WorkspaceRolledBack {
				return observation.RolledBack, err
			}
			return observation.Uncertain, err
		}
		result = unit.Result
		return observation.Committed, nil
	})
	if err != nil {
		return zero, false, err
	}
	if result.Validate() != nil {
		return zero, false, fault.New(fault.InternalFailure, "missing repair decision")
	}
	return result, replayed, nil
}

func writerConflict(writer id.ExecutionID) error {
	e := conflict("writer_active", "Stop the writer and confirm predecessor cleanup before repair.")
	e.Details.WriterExecutionID = string(writer)
	return e
}

func (s *Service) planRepair(c RepairCommand, t Thread, o observation.GitObservation, ref string) (RepairUnit, error) {
	at := s.clock.Now().UTC().Truncate(time.Microsecond)
	u := RepairUnit{Scope: c.Scope, Observation: o}
	var err error
	u.Receipt, u.Audit, err = s.operationRecord(c.Scope, c.Actor.ID, string(c.Operation), c.CallerKey, c.Content, at, "", nil)
	if err != nil {
		return u, err
	}
	change := api.RevisionChange{ThreadID: string(t.ID), Actor: api.Actor{Kind: "human", ID: string(c.Actor.ID)}, At: at,
		LifecycleVersion: c.Lifecycle + 1, PreviousWorkRevision: t.WorkRevision, PreviousWorkCommit: t.WorkCommit,
		PreviousWorkRef: t.WorkRef, ObservedWorkCommit: &o.WorkTip, Pin: *t.CodingPin()}
	p := &change.Pin
	typ := event.TypeThreadRevisionReset
	if c.Operation == api.OperationAdoptRevision {
		typ, change.Kind = event.TypeThreadRevisionAdopted, "adopted"
		p.WorkRevision++
		p.WorkCommit, p.CheckoutCommit, p.WorkRefUnborn = o.WorkTip, o.WorkTip, false
		p.WorkActor, p.WorkAt, p.WorkOrigin = &change.Actor, &at, "adoption"
		p.WorkExecutionID, p.WorkActionName, p.SummaryRef = "", "", ""
	} else {
		change.Kind, p.WorkRef, p.WorkRefUnborn = "reset", ref, true
	}
	if err := change.Validate(); err != nil {
		return u, err
	}
	u.Result = api.RevisionRepairResult{ThreadID: change.ThreadID, LifecycleVersion: change.LifecycleVersion, CodingPin: *p}
	u.Event, err = s.newEvent(typ, c.Actor.ID, at, c.Scope, change.ThreadID, change.LifecycleVersion)
	if err != nil {
		return u, err
	}
	u.Event.Data, err = json.Marshal(change)
	if err != nil {
		return u, err
	}
	detail, err := json.Marshal(struct {
		api.RevisionChange
		Operation string         `json:"operation"`
		Reason    string         `json:"reason"`
		Initiator id.PrincipalID `json:"initiator"`
		Previous  *api.CodingPin `json:"previous_pin"`
	}{change, string(c.Operation), c.Request.Reason, t.Initiator, t.CodingPin()})
	u.Audit.Detail = string(detail)
	return u, err
}
