package gateway_test

import (
	"context"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

type stubAuthorityReader struct {
	read func(context.Context, []authorize.AuthorityRead) ([]authorize.AuthorityFact, error)
}

func (s stubAuthorityReader) Read(ctx context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
	return s.read(ctx, reads)
}

type fixedRefreshClock struct{ now time.Time }

func (c fixedRefreshClock) Now() time.Time { return c.now }

func TestRefreshExecutionAuthority(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	scope := tenancy.Scope{TenantID: "t1", ProjectID: "p1"}

	t.Run("fails closed when authority or clock is nil", func(t *testing.T) {
		err := gateway.RefreshExecutionAuthority(context.Background(), nil, fixedRefreshClock{now: now}, "p-1", "exec-1", "act-1", now.Add(time.Minute), scope)
		if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
			t.Fatalf("nil authority err = %v; want internal_failure", err)
		}
		err = gateway.RefreshExecutionAuthority(context.Background(), stubAuthorityReader{}, nil, "p-1", "exec-1", "act-1", now.Add(time.Minute), scope)
		if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
			t.Fatalf("nil clock err = %v; want internal_failure", err)
		}
	})

	t.Run("binds execution and action targets and passes before deadline", func(t *testing.T) {
		var sawExecTarget, sawActionTarget string
		reader := stubAuthorityReader{read: func(_ context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
			facts := make([]authorize.AuthorityFact, len(reads))
			for i, r := range reads {
				switch r.Check {
				case authorize.CheckExecutionRunning:
					sawExecTarget = r.TargetID
				case authorize.CheckActionDeadline:
					sawActionTarget = r.TargetID
				}
				facts[i] = authorize.AuthorityFact{Check: r.Check, Scope: r.Scope, PrincipalID: r.PrincipalID, TargetID: r.TargetID, Allowed: true}
			}
			return facts, nil
		}}

		if err := gateway.RefreshExecutionAuthority(context.Background(), reader, fixedRefreshClock{now: now}, "exec-p", "exec-42", "act-7", now.Add(time.Minute), scope); err != nil {
			t.Fatalf("RefreshExecutionAuthority: %v", err)
		}
		if sawExecTarget != "exec-42" || sawActionTarget != "act-7" {
			t.Fatalf("targets = (exec=%q, action=%q); want (exec-42, act-7)", sawExecTarget, sawActionTarget)
		}
	})

	t.Run("maps CheckActionDeadline refusal and elapsed deadline to DeadlineExpired", func(t *testing.T) {
		reader := stubAuthorityReader{read: func(_ context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
			facts := make([]authorize.AuthorityFact, len(reads))
			for i, r := range reads {
				facts[i] = authorize.AuthorityFact{
					Check: r.Check, Scope: r.Scope, PrincipalID: r.PrincipalID, TargetID: r.TargetID,
					Allowed: r.Check != authorize.CheckActionDeadline,
				}
			}
			return facts, nil
		}}

		err := gateway.RefreshExecutionAuthority(context.Background(), reader, fixedRefreshClock{now: now}, "exec-p", "exec-42", "act-7", now.Add(time.Minute), scope)
		if class, ok := fault.ClassOf(err); !ok || class != fault.DeadlineExpired {
			t.Fatalf("action deadline fact err = %v; want deadline_expired", err)
		}

		allowAll := stubAuthorityReader{read: func(_ context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
			facts := make([]authorize.AuthorityFact, len(reads))
			for i, r := range reads {
				facts[i] = authorize.AuthorityFact{Check: r.Check, Scope: r.Scope, PrincipalID: r.PrincipalID, TargetID: r.TargetID, Allowed: true}
			}
			return facts, nil
		}}
		err = gateway.RefreshExecutionAuthority(context.Background(), allowAll, fixedRefreshClock{now: now}, "exec-p", "exec-42", "act-7", now, scope)
		if class, ok := fault.ClassOf(err); !ok || class != fault.DeadlineExpired {
			t.Fatalf("elapsed deadline err = %v; want deadline_expired", err)
		}
	})
}
