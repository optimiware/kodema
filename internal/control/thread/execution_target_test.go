package thread

import (
	"context"
	"slices"
	"testing"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type stubExecutionReader struct {
	views map[id.ExecutionID]ExecutionView
	calls []id.ExecutionID
}

func (r *stubExecutionReader) Get(_ context.Context, _ tenancy.Scope, execID id.ExecutionID) (ExecutionView, error) {
	r.calls = append(r.calls, execID)
	view, ok := r.views[execID]
	if !ok {
		return ExecutionView{}, fault.New(fault.NotFound, "execution not found")
	}
	return view, nil
}

func TestOtherThreadExecutionIDs(t *testing.T) {
	got := otherThreadExecutionIDs(Thread{
		CurrentExecution:  "exec-current",
		WriterExecutionID: "exec-writer",
		ExecutionHistory: []id.ExecutionID{
			"",
			"exec-current",
			"exec-reader-1",
			"exec-writer",
			"exec-reader-2",
			"exec-reader-1",
		},
	})
	want := []id.ExecutionID{"exec-writer", "exec-reader-1", "exec-reader-2"}
	if !slices.Equal(got, want) {
		t.Fatalf("otherThreadExecutionIDs = %v; want %v", got, want)
	}
}

func TestResolveLifecycleTargetExecution(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "t1", ProjectID: "p1"}

	t.Run("prefers active nonterminal writer without double-reading it", func(t *testing.T) {
		reader := &stubExecutionReader{
			views: map[id.ExecutionID]ExecutionView{
				"exec-writer": {ID: "exec-writer", State: engine.ExecutionRunning},
				"exec-reader": {ID: "exec-reader", State: engine.ExecutionRunning},
			},
		}
		svc := &Service{config: ServiceConfig{Executions: reader}}

		targetID, view, known, err := svc.resolveLifecycleTargetExecution(ctx, scope, Thread{
			CurrentExecution:  "exec-reader",
			WriterExecutionID: "exec-writer",
		})
		if err != nil || !known || targetID != "exec-writer" || view.ID != "exec-writer" {
			t.Fatalf("got (%q, %+v, %v, %v); want exec-writer known", targetID, view, known, err)
		}
		if want := []id.ExecutionID{"exec-writer"}; !slices.Equal(reader.calls, want) {
			t.Fatalf("executions.Get calls = %v; want %v", reader.calls, want)
		}
	})

	t.Run("falls back to current execution when writer is terminal or missing", func(t *testing.T) {
		reader := &stubExecutionReader{
			views: map[id.ExecutionID]ExecutionView{
				"exec-writer":  {ID: "exec-writer", State: engine.ExecutionSucceeded},
				"exec-current": {ID: "exec-current", State: engine.ExecutionRunning},
			},
		}
		svc := &Service{config: ServiceConfig{Executions: reader}}

		targetID, view, known, err := svc.resolveLifecycleTargetExecution(ctx, scope, Thread{
			CurrentExecution:  "exec-current",
			WriterExecutionID: "exec-writer",
		})
		if err != nil || !known || targetID != "exec-current" || view.ID != "exec-current" {
			t.Fatalf("terminal writer: got (%q, %+v, %v, %v); want exec-current known", targetID, view, known, err)
		}

		targetID, view, known, err = svc.resolveLifecycleTargetExecution(ctx, scope, Thread{
			CurrentExecution:  "exec-current",
			WriterExecutionID: "exec-missing",
		})
		if err != nil || !known || targetID != "exec-current" || view.ID != "exec-current" {
			t.Fatalf("missing writer: got (%q, %+v, %v, %v); want exec-current known", targetID, view, known, err)
		}
	})
}
