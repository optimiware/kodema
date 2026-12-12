// Package eventcursor checks retained feed checkpoints for reads and streams.
package eventcursor

import (
	"context"

	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

// Check validates a previously exposed checkpoint, not a guessed watermark.
// Sequence gaps are legal but no such gap is ever exposed as a checkpoint.
func Check(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, sequence uint64) error {
	if sequence == 0 {
		return nil
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{Table: "events", Equals: map[string]any{"publish_sequence": int64(sequence)}, Limit: 1})
	if err != nil {
		return err
	}
	if len(page.Rows) == 0 {
		return fault.New(fault.VersionConflict, "event checkpoint no longer retained; obtain a fresh checkpoint and refresh project state")
	}
	return nil
}
