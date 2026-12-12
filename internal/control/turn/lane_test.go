package turn

import (
	"errors"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/id"
)

func TestSelectClaimableLanes_FIFOLaneRules(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	future := now.Add(5 * time.Minute)
	expiredLease := now
	activeLease := now.Add(time.Minute)

	turns := []Turn{
		// Thread A: out-of-order queued turns -> lowest (AdmissionSeq, ID) wins; terminal ignored.
		{ID: "turn-a-done", ThreadID: "th-a", ServiceID: "coder", State: StateDone, AdmissionSeq: 1, InputConfirmed: true, Deadline: future},
		{ID: "turn-a-2", ThreadID: "th-a", ServiceID: "coder", State: StateQueued, AdmissionSeq: 3, InputConfirmed: true, Deadline: future},
		{ID: "turn-a-1b", ThreadID: "th-a", ServiceID: "coder", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future},
		{ID: "turn-a-1a", ThreadID: "th-a", ServiceID: "coder", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future, ClaimTokenHash: []byte("secret-hash")},

		// Thread B: active running turn blocks queued follower for coder, while
		// an independent service lane on the same thread remains claimable.
		{ID: "turn-b-run", ThreadID: "th-b", ServiceID: "coder", State: StateRunning, AdmissionSeq: 1, Attempt: 1, LeaseExpiresAt: &activeLease, Deadline: future},
		{ID: "turn-b-q", ThreadID: "th-b", ServiceID: "coder", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future},
		{ID: "turn-b-rev", ThreadID: "th-b", ServiceID: "reviewer", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future},

		// Thread C: expired lease on running turn -> reclaimable (and still blocks follower).
		{ID: "turn-c-run", ThreadID: "th-c", ServiceID: "coder", State: StateRunning, AdmissionSeq: 1, Attempt: 1, LeaseExpiresAt: &expiredLease, Deadline: future, ClaimTokenHash: []byte("hash-c")},
		{ID: "turn-c-q", ThreadID: "th-c", ServiceID: "coder", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future},

		// Thread D: expired lease at maxAttempts -> NOT reclaimable, still blocks follower.
		{ID: "turn-d-run", ThreadID: "th-d", ServiceID: "coder", State: StateRunning, AdmissionSeq: 1, Attempt: DefaultMaxAttempts, LeaseExpiresAt: &expiredLease, Deadline: future},
		{ID: "turn-d-q", ThreadID: "th-d", ServiceID: "coder", State: StateQueued, AdmissionSeq: 2, InputConfirmed: true, Deadline: future},

		// Thread E: queued head has unconfirmed input -> hidden.
		{ID: "turn-e-q", ThreadID: "th-e", ServiceID: "coder", State: StateQueued, AdmissionSeq: 1, InputConfirmed: false, Deadline: future},

		// Thread F: queued head has elapsed deadline (now == Deadline) -> hidden.
		{ID: "turn-f-q", ThreadID: "th-f", ServiceID: "coder", State: StateQueued, AdmissionSeq: 1, InputConfirmed: true, Deadline: now},

		// Thread G: queued head blocked by pending reply delivery for coder,
		// while reviewer on the same thread is unaffected.
		{ID: "turn-g-q", ThreadID: "th-g", ServiceID: "coder", State: StateQueued, AdmissionSeq: 1, InputConfirmed: true, Deadline: future},
		{ID: "turn-g-rev", ThreadID: "th-g", ServiceID: "reviewer", State: StateQueued, AdmissionSeq: 1, InputConfirmed: true, Deadline: future},
	}

	got, err := SelectClaimableLanes(turns, now, DefaultMaxAttempts, 0, func(tid id.ThreadID, sid service.ServiceID) (bool, error) {
		return tid == "th-g" && sid == "coder", nil
	})
	if err != nil {
		t.Fatalf("SelectClaimableLanes: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("len(claimable) = %d (%+v); want 4", len(got), got)
	}
	if got[0].Turn.ID != "turn-a-1a" || got[0].Reclaim || got[0].Turn.ClaimTokenHash != nil {
		t.Fatalf("got[0] = %+v; want turn-a-1a (reclaim=false, nil ClaimTokenHash)", got[0])
	}
	if got[1].Turn.ID != "turn-b-rev" || got[1].Reclaim || got[1].Turn.ServiceID != "reviewer" {
		t.Fatalf("got[1] = %+v; want turn-b-rev (reclaim=false, service=reviewer)", got[1])
	}
	if got[2].Turn.ID != "turn-c-run" || !got[2].Reclaim || got[2].Turn.ClaimTokenHash != nil {
		t.Fatalf("got[2] = %+v; want turn-c-run (reclaim=true, nil ClaimTokenHash)", got[2])
	}
	if got[3].Turn.ID != "turn-g-rev" || got[3].Reclaim || got[3].Turn.ServiceID != "reviewer" {
		t.Fatalf("got[3] = %+v; want turn-g-rev (reclaim=false, service=reviewer)", got[3])
	}
}

func TestSelectClaimableLanes_LimitStopsEarlyAndPropagatesError(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	future := now.Add(5 * time.Minute)
	expiredLease := now.Add(-time.Second)

	turns := []Turn{
		{ID: "turn-1", ThreadID: "th-1", ServiceID: "coder", State: StateRunning, AdmissionSeq: 1, Attempt: 1, LeaseExpiresAt: &expiredLease, Deadline: future},
		{ID: "turn-2", ThreadID: "th-2", ServiceID: "coder", State: StateQueued, AdmissionSeq: 1, InputConfirmed: true, Deadline: future},
	}

	replyChecks := 0
	got, err := SelectClaimableLanes(turns, now, DefaultMaxAttempts, 1, func(id.ThreadID, service.ServiceID) (bool, error) {
		replyChecks++
		return false, nil
	})
	if err != nil {
		t.Fatalf("SelectClaimableLanes(limit=1): %v", err)
	}
	if len(got) != 1 || got[0].Turn.ID != "turn-1" || !got[0].Reclaim {
		t.Fatalf("got = %+v; want [turn-1 reclaim]", got)
	}
	if replyChecks != 0 {
		t.Fatalf("replyChecks = %d; want 0 when limit reached on reclaimable head", replyChecks)
	}

	wantErr := errors.New("store failure")
	if _, err := SelectClaimableLanes(turns, now, DefaultMaxAttempts, 0, func(id.ThreadID, service.ServiceID) (bool, error) {
		return false, wantErr
	}); !errors.Is(err, wantErr) {
		t.Fatalf("err = %v; want %v", err, wantErr)
	}
}
