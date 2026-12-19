package authrow

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"strings"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

// Target is shared by preflight facts and the commit predicates. Threads
// advance lifecycle_version independently of content and published work.
func Target(check authorize.AuthorityCheck) (table, version string) {
	switch check {
	case authorize.CheckBindingVersion:
		return "resource_bindings", "version"
	case authorize.CheckExecutionVersion, authorize.CheckExecutionRunning:
		return "executions", "version"
	case authorize.CheckActionDeadline:
		return "actions", "version"
	case authorize.CheckPipelineVersion:
		return "pipelines", "version"
	case authorize.CheckThreadVersion:
		return "threads", "lifecycle_version"
	case authorize.CheckResourceOwnership:
		return "resources", "version"
	}
	return "", ""
}

// Locks maps one authority read to its atomic predicates. Callers resolve
// implicit targets and handle operation-specific checks before entering here.
func Locks(ctx context.Context, db store.Executor, scanner store.Scanner, read authorize.AuthorityRead, policy ExecutionPolicy) ([]store.Lock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := read.Scope.Validate(); err != nil {
		return nil, err
	}
	switch read.Check {
	case authorize.CheckMembership, authorize.CheckPushServiceAdmin, authorize.CheckPrincipalEnabled, authorize.CheckServiceEnabled:
		return grantLocks(ctx, db, scanner, read, policy)
	}
	if read.TargetID == "" {
		return nil, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q must name its target row", read.Check))
	}
	table, column := Target(read.Check)
	if table == "" {
		return nil, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q has no store mapping", read.Check))
	}
	lock := store.Lock{Table: table, IDs: []string{read.TargetID}}
	switch read.Check {
	case authorize.CheckExecutionRunning, authorize.CheckActionDeadline:
		if db == nil {
			return nil, fault.New(fault.InternalFailure, "authority read requires an executor")
		}
		row, err := db.Read(ctx, read.Scope, table, read.TargetID)
		if err != nil {
			return nil, err
		}
		if read.Check == authorize.CheckActionDeadline {
			lock.Deadline = &store.DeadlineGuard{Column: "deadline"}
		} else {
			lock.Expect = map[string]any{"state": "running"}
		}
		// Platform actors pin the credential rather than routine progress.
		if policy == SeparateExecutionGuards {
			lock.ExpectVersion = read.ExpectedVersion
			if read.Check == authorize.CheckExecutionRunning {
				lock = RunningLock(read.TargetID, row, read.ExpectedVersion)
			}
			break
		}
		version, _ := row.Values[column].(int64)
		if version <= 0 {
			return nil, fault.New(fault.InternalFailure, "missing authority row version")
		}
		lock.ExpectVersion = uint64(version)
	case authorize.CheckResourceOwnership:
		// Presence alone establishes ownership.
	default:
		if read.ExpectedVersion == 0 {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("authority check %q must carry its expected version", read.Check))
		}
		if read.Check == authorize.CheckThreadVersion {
			lock.Expect = map[string]any{column: read.ExpectedVersion}
		} else {
			lock.ExpectVersion = read.ExpectedVersion
		}
	}
	return []store.Lock{lock}, nil
}

// AppendLock merges lock into an existing compatible lock with the
// same (table, TenantWide, IDs) or absence key, or appends it as a distinct
// lock when any predicate, ExpectVersion, Deadline or TenantWide flag differs
// incompatibly so no guard is ever silently dropped.
func AppendLock(locks []store.Lock, index map[string][]int, lock store.Lock) []store.Lock {
	key := lockIdentity(lock)
	for _, position := range index[key] {
		if merged, ok := mergeCompatibleLock(locks[position], lock); ok {
			locks[position] = merged
			return locks
		}
	}
	index[key] = append(index[key], len(locks))
	return append(locks, lock)
}

// mergeCompatibleLock combines two locks that already share the same
// lockIdentity when their ExpectVersion, Deadline and Expect predicates do not
// conflict. Conflicting locks return false and stay separate so the store
// evaluates both guards.
func mergeCompatibleLock(existing, incoming store.Lock) (store.Lock, bool) {
	if existing.ExpectAbsent != incoming.ExpectAbsent || existing.TenantWide != incoming.TenantWide ||
		existing.ExpectBindingCount != incoming.ExpectBindingCount || existing.ReferenceOnly != incoming.ReferenceOnly {
		return store.Lock{}, false
	}
	if existing.ExpectAbsent {
		return existing, true
	}
	if existing.ExpectVersion != 0 && incoming.ExpectVersion != 0 && existing.ExpectVersion != incoming.ExpectVersion {
		return store.Lock{}, false
	}
	if existing.Deadline != nil && incoming.Deadline != nil && *existing.Deadline != *incoming.Deadline {
		return store.Lock{}, false
	}
	for column, incomingVal := range incoming.Expect {
		if existingVal, present := existing.Expect[column]; present && !reflect.DeepEqual(existingVal, incomingVal) {
			return store.Lock{}, false
		}
	}
	merged := existing
	if merged.ExpectVersion == 0 {
		merged.ExpectVersion = incoming.ExpectVersion
	}
	if merged.Deadline == nil && incoming.Deadline != nil {
		guard := *incoming.Deadline
		merged.Deadline = &guard
	}
	if len(existing.Expect) > 0 || len(incoming.Expect) > 0 {
		combined := make(map[string]any, len(existing.Expect)+len(incoming.Expect))
		maps.Copy(combined, existing.Expect)
		maps.Copy(combined, incoming.Expect)
		merged.Expect = combined
	}
	return merged, true
}

// lockIdentity names one planned lock for compatible merging. An absence guard
// has no row id, so it is keyed by its canonical unique key; a present lock is
// keyed by its table, TenantWide scope flag and row identities so a project
// lock and a tenant-wide lock are never merged.
func lockIdentity(lock store.Lock) string {
	if lock.ExpectAbsent {
		columns, _ := store.AbsenceKeyColumns(lock.Table)
		parts := make([]string, 0, len(columns)+2)
		parts = append(parts, lock.Table, "absent")
		for _, name := range columns {
			if lock.Key[name] == nil {
				parts = append(parts, "null")
				continue
			}
			parts = append(parts, fmt.Sprintf("v:%v", lock.Key[name]))
		}
		return strings.Join(parts, "\x00")
	}
	scopeFlag := "project"
	if lock.TenantWide {
		scopeFlag = "tenant_wide"
	}
	return lock.Table + "\x00" + scopeFlag + "\x00" + strings.Join(lock.IDs, "\x00")
}
