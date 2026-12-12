package work

import (
	"context"
	"crypto/sha256"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/id"
)

type countingThreadReadExecutor struct {
	store.Executor
	threadReads atomic.Int32
}

func (c *countingThreadReadExecutor) Read(ctx context.Context, scope tenancy.Scope, table, rowID string) (store.Row, error) {
	if table == "threads" {
		c.threadReads.Add(1)
	}
	return c.Executor.Read(ctx, scope, table, rowID)
}

func TestTurnCASHelpersAndSingleThreadSnapshotReads(t *testing.T) {
	t.Run("threadAdmissionExpect handles migrated and legacy rows", func(t *testing.T) {
		legacy := threadAdmissionExpect(store.Row{Values: map[string]any{"content_version": int64(3)}}, 0, 3)
		if got, ok := legacy["content_version"]; !ok || got != int64(3) || len(legacy) != 1 {
			t.Fatalf("legacy expect = %#v; want content_version=3 only", legacy)
		}
		migratedZero := threadAdmissionExpect(store.Row{Values: map[string]any{"next_admission_seq": int64(0)}}, 0, 3)
		if got, ok := migratedZero["next_admission_seq"]; !ok || got != int64(0) || len(migratedZero) != 1 {
			t.Fatalf("migratedZero expect = %#v; want next_admission_seq=0 only", migratedZero)
		}
		migrated := threadAdmissionExpect(store.Row{Values: map[string]any{"next_admission_seq": int64(5)}}, 5, 3)
		if got, ok := migrated["next_admission_seq"]; !ok || got != int64(5) || len(migrated) != 1 {
			t.Fatalf("migrated expect = %#v; want next_admission_seq=5 only", migrated)
		}
	})

	t.Run("CommitSteer and CommitComplete read threads row once per attempt without mutating lifecycle_version", func(t *testing.T) {
		ctx := context.Background()
		now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
		mem := memory.NewWithClock(func() time.Time { return now })
		counting := &countingThreadReadExecutor{Executor: mem}
		turnsAdapter, err := NewTurns(counting, mem, nil)
		if err != nil {
			t.Fatalf("NewTurns: %v", err)
		}

		scope := testScope()
		threadID := id.ThreadID("th-single-read")
		turnID := turn.TurnID("turn-single-read")
		claimHash := sha256.Sum256([]byte("kodturn.secret"))
		lease := now.Add(time.Minute)

		turnVals, err := encodeTurnValues(turn.Turn{
			ID:             turnID,
			Scope:          scope,
			ThreadID:       threadID,
			ServiceID:      "coder",
			InvokedBy:      "human/alice",
			FrameID:        "frm-in-1",
			AdmissionSeq:   2,
			Mode:           "chat",
			SessionPolicy:  "default",
			Prompt:         "hello",
			State:          turn.StateRunning,
			Version:        1,
			Attempt:        1,
			ClaimTokenHash: claimHash[:],
			LeaseExpiresAt: &lease,
			Deadline:       now.Add(10 * time.Minute),
			InputConfirmed: true,
			CreatedAt:      now,
			UpdatedAt:      now,
		})
		if err != nil {
			t.Fatalf("encodeTurnValues: %v", err)
		}

		_, _ = mem.Execute(ctx, tenancy.Scope{TenantID: scope.TenantID}, store.Unit{
			Writes: []store.Write{{Table: "tenants", ID: string(scope.TenantID), Insert: true, Values: map[string]any{"name": "Acme", "created_at": now}}},
		})
		if _, err := mem.Execute(ctx, scope, store.Unit{
			Writes: []store.Write{
				{Table: "projects", ID: string(scope.ProjectID), Insert: true, Values: map[string]any{"name": "Web", "created_at": now}},
				{
					Table:  "threads",
					ID:     string(threadID),
					Insert: true,
					Values: map[string]any{
						"title":              "Single read test",
						"state":              string(thread.StateOpen),
						"content_version":    int64(1),
						"lifecycle_version":  int64(7),
						"next_admission_seq": int64(2),
						"plan_revision":      int64(0),
						"last_activity_at":   now,
						"created_at":         now,
					},
				},
				{
					Table:  store.TurnsTable,
					ID:     string(turnID),
					Insert: true,
					Values: turnVals,
				},
			},
		}); err != nil {
			t.Fatalf("seed store: %v", err)
		}

		counting.threadReads.Store(0)
		if err := turnsAdapter.CommitSteer(ctx, turn.SteerUnit{
			Scope:    scope,
			ThreadID: threadID,
			TurnID:   turnID,
			Directive: turn.ControlDirective{
				Intent: "steer",
				Body:   "focus on tests",
				Actor:  "human/alice",
				Seq:    1,
				At:     now.Add(time.Second),
			},
			Delivery: turn.Delivery{
				ID:        "dlv-steer-1",
				Scope:     scope,
				ThreadID:  threadID,
				FrameID:   "frm-steer-1",
				Kind:      turn.DeliveryKindControl,
				TurnID:    turnID,
				ActorID:   "human/alice",
				State:     turn.DeliveryStatePending,
				Payload:   &thread.Frame{ID: "frm-steer-1", Kind: thread.KindChat, Author: "human/alice", Body: "focus on tests", TS: now.Add(time.Second)},
				CreatedAt: now.Add(time.Second),
			},
			At: now.Add(time.Second),
		}); err != nil {
			t.Fatalf("CommitSteer: %v", err)
		}
		if reads := counting.threadReads.Load(); reads != 1 {
			t.Fatalf("CommitSteer threads reads = %d; want 1", reads)
		}

		counting.threadReads.Store(0)
		if err := turnsAdapter.CommitComplete(ctx, turn.CompleteUnit{
			Scope:             scope,
			ThreadID:          threadID,
			TurnID:            turnID,
			ExpectedAttempt:   1,
			ExpectedClaimHash: claimHash,
			ReplyFrameID:      "frm-reply-1",
			Result:            turn.Result{ReplyFrameID: "frm-reply-1"},
			Delivery: turn.Delivery{
				ID:        "dlv-reply-1",
				Scope:     scope,
				ThreadID:  threadID,
				FrameID:   "frm-reply-1",
				Kind:      turn.DeliveryKindReply,
				TurnID:    turnID,
				ActorID:   "service/coder",
				State:     turn.DeliveryStatePending,
				Payload:   &thread.Frame{ID: "frm-reply-1", Kind: thread.KindChat, Author: "service/coder", Body: "done", TS: now.Add(2 * time.Second)},
				CreatedAt: now.Add(2 * time.Second),
			},
			At: now.Add(2 * time.Second),
		}); err != nil {
			t.Fatalf("CommitComplete: %v", err)
		}
		if reads := counting.threadReads.Load(); reads != 1 {
			t.Fatalf("CommitComplete threads reads = %d; want 1", reads)
		}

		meta, err := turnsAdapter.GetThreadMeta(ctx, scope, threadID)
		if err != nil {
			t.Fatalf("GetThreadMeta: %v", err)
		}
		if meta.LifecycleVersion != 7 || meta.NextAdmissionSeq != 4 {
			t.Fatalf("meta = (lifecycle=%d, next_seq=%d); want (7, 4)", meta.LifecycleVersion, meta.NextAdmissionSeq)
		}
	})
}
