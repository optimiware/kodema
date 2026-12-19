package opsapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/transport/ops"
)

type reviewObserver func(observation.Request, func(observation.GitObservation) (observation.Outcome, error)) error

func (observe reviewObserver) WithObservation(_ context.Context, q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	return observe(q, decide)
}

func TestReviewTargetScopedToAuthorizedPage(t *testing.T) {
	at := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	base, tip := strings.Repeat("a", 40), strings.Repeat("b", 40)
	scope := tenancy.Scope{TenantID: "tenant", ProjectID: "project"}
	call := ops.AuthorizedCall{Scope: scope, Principal: identity.Principal{ID: "alice", Kind: "human", Enabled: true, Scope: scope}.WithVerifiedExpiry(at)}
	pin := coding.Pin{RepositoryResourceID: "repo", RepositoryBindingVersion: 1, Repository: "shop/cart", BaseCommit: base, TargetRef: "refs/heads/main",
		WorkRef: "refs/heads/work/t1", WorkRevision: 1, WorkCommit: strings.Repeat("1", 40), WorkAt: &at, WorkOrigin: "adoption", WorkActor: &coding.Actor{Kind: "human", ID: "bob"}}
	public := thread.Thread{Pin: pin}.CodingPin()
	calls := 0
	reader := reviewObserver(func(q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
		calls++
		if q.Actor.ID != call.Principal.ID || !q.Actor.VerifiedExpiry().Equal(at) || q.Scope != scope || !q.ObserveTarget || q.ThreadID != "t1" || q.Source != observation.Authenticated {
			t.Fatal("lost authenticated review scope")
		}
		_, err := decide(observation.GitObservation{Fence: store.CodingFence{ThreadID: q.ThreadID, Pin: pin}, Authority: []store.Lock{{Table: "memberships"}}, TargetTip: tip})
		if calls > 1 {
			return fault.New(fault.Forbidden, "lost authority")
		}
		return err
	})
	page := reviewTargets{}
	if reason, got := page.status(t.Context(), reader, call, "t1", public, base); reason != "target_moved" || got != tip {
		t.Fatalf("moved: %s %s", reason, got)
	}
	if reason, got := page.status(t.Context(), reader, call, "t1", public, tip); reason != "" || got != "" || calls != 1 {
		t.Fatalf("same page: %s %s reads=%d", reason, got, calls)
	}
	if reason, got := (reviewTargets{}).status(t.Context(), reader, call, "t1", public, base); reason != "unavailable" || got != "" || calls != 2 {
		t.Fatalf("disclosure after refusal: %s %s reads=%d", reason, got, calls)
	}
}
