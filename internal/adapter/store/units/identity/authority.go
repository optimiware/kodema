package identity

import (
	"context"
	"fmt"

	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
)

func (a *Adapter) authorityLocks(ctx context.Context, reads []authorize.AuthorityRead) ([]store.Lock, error) {
	var locks []store.Lock
	for _, read := range reads {
		var pins []store.Lock
		var err error
		if read.Check == authorize.CheckFailedThreadOperatorStart {
			if err := read.Scope.Validate(); err != nil {
				return nil, err
			}
			pins, err = authrow.RetryLocks(ctx, a.executor, read, "")
		} else {
			pins, err = authrow.Locks(ctx, a.executor, a.scanner, read, authrow.RegistryPermission)
		}
		if err != nil {
			return nil, err
		}
		locks = append(locks, pins...)
	}
	return locks, nil
}

// mustRowID returns the stored identity of one row. A row read through the
// seam always carries it.
func mustRowID(row store.Row) string {
	identity, err := rowString(row, "id")
	if err != nil {
		return ""
	}
	return identity
}

// serviceStateEnabled and executionStateRunning are the declared state strings
// the enablement guards assert.
const (
	serviceStateEnabled   = "enabled"
	executionStateRunning = "running"
)

// Read returns one current-authority fact per supplied read, in input order.
// It always observes committed state through the scoped seams and never caches
// a previous answer.
func (a *Adapter) Read(ctx context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
	facts := make([]authorize.AuthorityFact, 0, len(reads))
	for _, read := range reads {
		fact, err := a.readFact(ctx, read)
		if err != nil {
			return nil, err
		}
		facts = append(facts, fact)
	}
	return facts, nil
}

// readFact evaluates one authority read against committed state.
func (a *Adapter) readFact(ctx context.Context, read authorize.AuthorityRead) (authorize.AuthorityFact, error) {
	if !read.Check.Valid() {
		return authorize.AuthorityFact{}, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q is not frozen", read.Check))
	}
	if err := read.Scope.Validate(); err != nil {
		return authorize.AuthorityFact{}, err
	}
	fact := authrow.Fact(read)
	switch read.Check {
	case authorize.CheckMembership, authorize.CheckPushServiceAdmin, authorize.CheckPrincipalEnabled, authorize.CheckServiceEnabled:
		fact, _, err := authrow.Grant(ctx, a.executor, a.scanner, read, authrow.RegistryPermission)
		return fact, err
	case authorize.CheckFailedThreadOperatorStart:
		fact, _, err := authrow.OperatorRetry(ctx, a.executor, read, "")
		return fact, err
	}
	table, column := authrow.Target(read.Check)
	if table == "" || read.TargetID == "" {
		return fact, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q requires a mapped target", read.Check))
	}
	row, err := a.executor.Read(ctx, read.Scope, table, read.TargetID)
	if err != nil {
		// Only registration creates an absent resource in its transaction.
		if class, _ := fault.ClassOf(err); class == fault.NotFound && read.Check == authorize.CheckResourceOwnership && (read.Operation == registerBindingOperation || read.Operation == "repository.create") {
			fact.Allowed = true
			return fact, nil
		}
		return fact, err
	}
	fact.Version, err = rowUint(row, column)
	if err != nil {
		return fact, err
	}
	switch read.Check {
	case authorize.CheckExecutionRunning:
		state, err := rowString(row, "state")
		fact.Allowed = state == executionStateRunning
		return fact, err
	case authorize.CheckActionDeadline:
		deadline, err := rowNullableTime(row, "deadline")
		fact.Allowed = deadline != nil && deadline.After(a.clock.Now())
		return fact, err
	case authorize.CheckResourceOwnership:
		fact.Allowed = true
	default:
		fact.Allowed = read.ExpectedVersion == 0 || fact.Version == read.ExpectedVersion
	}
	return fact, nil
}

// decodeRolesFromRow decodes the roles JSON column of a membership or service
// row.
func decodeRolesFromRow(row store.Row) ([]tenancy.Role, error) {
	data, err := rowBytes(row, "roles")
	if err != nil {
		return nil, err
	}
	return decodeRoles(data)
}
