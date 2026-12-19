package work

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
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
	result, err := execute(ctx, a.executor, r.Scope, r.Transaction)
	return result.Replayed, err
}
