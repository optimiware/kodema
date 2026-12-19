package work

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func (*Task) NewRecoveryRef() string {
	var nonce [16]byte
	rand.Read(nonce[:])
	return "refs/heads/work/recovery." + hex.EncodeToString(nonce[:])
}

// Scan the relational owner, not a bounded projection of execution history.
// Admission serializes new writers on the same lifecycle version as repair.
func (a *Task) RepairWriters(ctx context.Context, scope tenancy.Scope, task id.ThreadID) ([]thread.ExecutionView, error) {
	reader, err := readers.NewExecutionReader(a.executor, a.scanner)
	if err != nil {
		return nil, err
	}
	rows, err := scanAll(ctx, a.scanner, scope, store.ScanQuery{Table: "executions", Equals: map[string]any{"thread_id": string(task)}, OrderBy: []store.Order{{Column: "id"}}})
	if err != nil {
		return nil, err
	}
	var writers []thread.ExecutionView
	for _, row := range rows {
		v, err := reader.Get(ctx, scope, id.ExecutionID(textValue(row, "id")))
		if err != nil {
			return nil, err
		}
		if !v.ReadOnly {
			writers = append(writers, v)
		}
	}
	return writers, nil
}

func (a *Task) CommitRepair(ctx context.Context, r thread.RepairUnit) (bool, error) {
	f := r.Observation.Fence
	record, err := withResult(r.Receipt, thread.RepairReceipt{Result: r.Result, BindingID: f.Pin.RepositoryBindingID, BindingSHA256: f.Pin.RepositoryBindingSHA256})
	if err != nil {
		return false, err
	}
	u := store.Unit{Receipt: &record, Locks: r.Writers, Audit: []event.Audit{r.Audit}, Events: []event.Envelope{r.Event}}
	if err := r.Observation.GuardAuthority(&u); err != nil {
		return false, err
	}
	u.Locks = append(u.Locks, store.Lock{Table: "threads", IDs: []string{string(f.ThreadID)}, Expect: map[string]any{"plan_revision": int64(f.Pin.PlanRevision)}})
	version := r.Result.LifecycleVersion - 1
	switch record.Key.Operation {
	case api.OperationAdoptRevision:
		err = f.Adopt(&u, version, record.Key.PrincipalID, r.Observation.WorkTip, record.At)
	case api.OperationResetRevision:
		err = f.Reset(&u, version, r.Result.WorkRef)
	default:
		return false, fault.New(fault.InvalidInput, "unknown repair operation")
	}
	if err != nil {
		return false, err
	}
	result, err := execute(ctx, a.executor, r.Scope, u)
	return result.Replayed, err
}
