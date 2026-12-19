package thread

import (
	"context"
	"encoding/json"
	"reflect"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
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
	Transaction store.Unit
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
	if _, err := s.authorizedActor(ctx, c.Actor, c.Operation, c.Scope); err != nil {
		return zero, err
	}
	if s.config.Coding == nil || s.config.Coding.RepairGit == nil || s.config.Coding.Repairs == nil {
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
		err = s.config.Coding.RepairGit.AuthorizeRepairReplay(ctx, q, observation.RepairAccess{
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
	t, err := s.config.Reader.Get(ctx, c.Scope, q.ThreadID)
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
	writers, err := s.config.Coding.Repairs.RepairWriters(ctx, c.Scope, t.ID)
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
		q.RecoveryRef = s.config.Coding.Repairs.NewRecoveryRef()
	}
	var result api.RevisionRepairResult
	replayed, err := observation.Transact(ctx, s.config.Coding.RepairGit, q, store.Unit{Locks: locks}, func(o observation.GitObservation, tx *store.Unit) error {
		if !reflect.DeepEqual(o.Fence.Pin, t.Pin) || o.Fence.ValidateBinding() != nil {
			return conflict("binding_changed", "Refresh the bound workspace before repairing.")
		}
		if t.WorkRevision != r.ExpectedWorkRevision || t.WorkCommit != r.ExpectedWorkCommit {
			e := conflict("stale_candidate", "Recorded revision changed; inspect it again.")
			e.Details.WorkRevision, e.Details.RecordedWorkCommit = &t.WorkRevision, &t.WorkCommit
			return e
		}
		if o.WorkTip != r.ObservedWorkCommit || o.WorkTip == t.CodingPin().ExpectedTip() {
			return conflict("stale_observation", "Work ref moved or matches the recorded lease; inspect again.")
		}
		result, err = s.planRepair(c, t, o, q.RecoveryRef, tx)
		return err
	}, func(tx store.Unit) (bool, error) {
		return s.config.Coding.Repairs.CommitRepair(ctx, RepairUnit{Scope: c.Scope, Transaction: tx})
	})
	if err != nil {
		return zero, false, err
	}
	return result, replayed, nil
}

func writerConflict(writer id.ExecutionID) error {
	e := conflict("writer_active", "Stop the writer and confirm predecessor cleanup before repair.")
	e.Details.WriterExecutionID = string(writer)
	return e
}

func (s *Service) planRepair(c RepairCommand, t Thread, o observation.GitObservation, ref string, tx *store.Unit) (api.RevisionRepairResult, error) {
	at := s.config.Clock.Now().UTC().Truncate(time.Microsecond)
	var result api.RevisionRepairResult
	record, audit, err := s.operationRecord(c.Scope, c.Actor.ID, string(c.Operation), c.CallerKey, c.Content, at, "", nil)
	if err != nil {
		return result, err
	}
	var next coding.Pin
	typ, kind := event.TypeThreadRevisionReset, "reset"
	if c.Operation == api.OperationAdoptRevision {
		typ, kind = event.TypeThreadRevisionAdopted, "adopted"
		next, err = o.Fence.Adopt(tx, c.Lifecycle, c.Actor.ID, o.WorkTip, at)
	} else {
		next, err = o.Fence.Reset(tx, c.Lifecycle, ref)
	}
	if err != nil {
		return result, err
	}
	change := revisionChange(o.Fence, next, api.Actor{Kind: "human", ID: string(c.Actor.ID)}, at, c.Lifecycle+1)
	change.Kind, change.ObservedWorkCommit = kind, &o.WorkTip
	if err := change.Validate(); err != nil {
		return result, err
	}
	result = api.RevisionRepairResult{ThreadID: change.ThreadID, LifecycleVersion: change.LifecycleVersion, CodingPin: change.Pin}
	record.Result, err = json.Marshal(RepairReceipt{Result: result, BindingID: next.RepositoryBindingID, BindingSHA256: next.RepositoryBindingSHA256})
	if err != nil {
		return result, err
	}
	envelope, err := s.newEvent(typ, c.Actor.ID, at, c.Scope, change.ThreadID, change.LifecycleVersion)
	if err != nil {
		return result, err
	}
	envelope.Data, err = json.Marshal(change)
	if err != nil {
		return result, err
	}
	detail, err := json.Marshal(struct {
		api.RevisionChange
		Operation string         `json:"operation"`
		Reason    string         `json:"reason"`
		Initiator id.PrincipalID `json:"initiator"`
		Previous  *api.CodingPin `json:"previous_pin"`
	}{change, string(c.Operation), c.Request.Reason, t.Initiator, t.CodingPin()})
	audit.Detail = string(detail)
	tx.Receipt, tx.Audit, tx.Events = &record, []event.Audit{audit}, []event.Envelope{envelope}
	return result, err
}
