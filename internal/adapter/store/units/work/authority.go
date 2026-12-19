package work

import (
	"context"
	"fmt"
	"slices"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// State strings the enablement guards assert.
const (
	serviceStateEnabled   = "enabled"
	executionStateRunning = "running"
)

// authorityResolver maps the current-authority reads a commit unit carries to
// in-transaction guarded locks. The capability already evaluated the reads; the
// adapter re-evaluates the same current fact inside the transaction and pins
// the exact row and version it observed, so a membership that was revoked or
// demoted, a service that was disabled or a versioned row that changed after
// the unit was built cannot authorize the commit.
type authorityResolver struct {
	executor store.Executor
	scanner  store.Scanner
}

// authorityContext carries the implicit row identity a commit unit supplies to
// its authority reads. The real task service addresses the task it mutates
// through the unit rather than through each thread_version read, and a
// pipeline-apply unit that creates a new pipeline has no row to name yet. Both
// are legitimate service-emitted shapes; any other unresolved target remains
// invalid_input.
type authorityContext struct {
	ThreadID    id.ThreadID
	NewPipeline bool
}

// authorityLocks translates every current-authority read into a read-only
// guarded lock in the same store.Unit. A check that cannot be mapped is
// invalid_input, never a silent skip.
func authorityLocks(ctx context.Context, executor store.Executor, scanner store.Scanner, reads []authorize.AuthorityRead, target authorityContext) ([]store.Lock, error) {
	resolver := authorityResolver{executor: executor, scanner: scanner}
	return resolver.locks(ctx, reads, target)
}

// locks maps every read, merging only compatible locks on the same target so
// differing Expect predicates, ExpectVersion, Deadline or TenantWide flags are
// never silently dropped.
func (resolver authorityResolver) locks(ctx context.Context, reads []authorize.AuthorityRead, target authorityContext) ([]store.Lock, error) {
	locks := make([]store.Lock, 0, len(reads))
	index := make(map[string][]int, len(reads))
	for _, read := range reads {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !read.Check.Valid() {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q is not frozen", read.Check))
		}
		if err := read.Scope.Validate(); err != nil {
			return nil, err
		}
		// Content edits carry a content-version guard instead. A new
		// pipeline's insert is itself the guard on an absent definition.
		if read.Check == authorize.CheckThreadVersion {
			if read.TargetID == "" {
				read.TargetID = string(target.ThreadID)
			}
			if read.ExpectedVersion == 0 && read.TargetID != "" {
				continue
			}
		}
		if read.Check == authorize.CheckPipelineVersion && target.NewPipeline && read.TargetID == "" && read.ExpectedVersion == 0 {
			continue
		}
		var pins []store.Lock
		var err error
		if read.Check == authorize.CheckFailedThreadOperatorStart {
			pins, err = resolver.failedTaskOperatorStartLocks(ctx, read, target)
		} else {
			pins, err = authrow.Locks(ctx, resolver.executor, resolver.scanner, read, authrow.RegistryPermission)
		}
		if err != nil {
			return nil, err
		}
		for _, lock := range pins {
			locks = authrow.AppendLock(locks, index, lock)
		}
	}
	return locks, nil
}

func (resolver authorityResolver) failedTaskOperatorStartLocks(ctx context.Context, read authorize.AuthorityRead, target authorityContext) ([]store.Lock, error) {
	if target.ThreadID == "" {
		return nil, fault.New(fault.InvalidInput, "an operator start read must name its task")
	}
	return authrow.RetryLocks(ctx, resolver.executor, read, string(target.ThreadID))
}

// Even a mixed reply unit must carry the conditional read when its starter
// has only the operator grant. Equal receipt replays skip this fresh-start gate.
func requireOperatorStartCondition(ctx context.Context, executor store.Executor, scanner store.Scanner, scope tenancy.Scope, reads []authorize.AuthorityRead) error {
	declaresStart := false
	hasConditional := false
	actor := id.PrincipalID("")
	for _, read := range reads {
		if read.Operation != "thread.start" {
			continue
		}
		declaresStart = true
		if read.Check == authorize.CheckFailedThreadOperatorStart {
			hasConditional = true
		}
		if read.Check == authorize.CheckMembership && read.PrincipalID != "" {
			actor = read.PrincipalID
		}
	}
	if !declaresStart || hasConditional {
		return nil
	}
	if actor == "" {
		return fault.New(fault.Forbidden, "a thread.start unit carries no initiating principal")
	}
	current, err := authrow.ReadPrincipal(ctx, executor, scanner, scope, actor)
	if err != nil {
		if class, _ := fault.ClassOf(err); class == fault.NotFound {
			return fault.New(fault.Forbidden, "thread starter is no longer in scope")
		}
		return err
	}
	roles := current.Roles
	if slices.Contains(roles, tenancy.RoleOperator) && !slices.Contains(roles, tenancy.RoleEngineer) && !slices.Contains(roles, tenancy.RoleAdmin) {
		return fault.New(fault.Forbidden, "an operator-only thread.start requires the failed_thread_operator_start check")
	}
	return nil
}

// withoutFailedTaskOperatorStart drops the conditional failed-task admission
// read for a receipt replay. The ordinary membership read stays, so the commit
// boundary still re-evaluates the actor's current authority.
func withoutFailedTaskOperatorStart(reads []authorize.AuthorityRead) []authorize.AuthorityRead {
	filtered := make([]authorize.AuthorityRead, 0, len(reads))
	for _, read := range reads {
		if read.Check == authorize.CheckFailedThreadOperatorStart {
			continue
		}
		filtered = append(filtered, read)
	}
	return filtered
}
