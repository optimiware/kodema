package turn

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type reapFixture struct {
	Store
	failure error
}

func (f reapFixture) Now() time.Time { return time.Unix(100, 0) }

func (f reapFixture) NewEventID() (id.EventID, error) { return "event-1", nil }

func (f reapFixture) ListAllActiveTurns(context.Context, int) ([]Turn, error) {
	var turns []Turn
	for _, key := range []TurnID{"updated", "unavailable", "expired"} {
		turns = append(turns, Turn{ID: key, State: StateQueued, Deadline: f.Now(),
			Scope: tenancy.Scope{TenantID: "tenant", ProjectID: "project"}})
	}
	return turns, nil
}

func (f reapFixture) CommitExpire(_ context.Context, unit ExpireUnit) error {
	switch unit.TurnID {
	case "updated":
		return fault.New(fault.VersionConflict, "another worker won")
	case "unavailable":
		return f.failure
	}
	return nil
}

func TestReapExpiredReportsWriteFailureAndContinues(t *testing.T) {
	f := reapFixture{failure: errors.New("write failed")}
	s := Service{config: ServiceConfig{Store: f, Clock: f, IDs: f}}
	if count, err := s.ReapExpired(t.Context()); count != 1 || !errors.Is(err, f.failure) {
		t.Fatalf("ReapExpired = (%d, %v), want one committed expiry and the write failure", count, err)
	}
}
