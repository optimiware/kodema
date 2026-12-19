package authrow

import (
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
)

// OperatorRetry resolves the owner from the failed execution for preflight.
// A thread commit supplies the owner and must also match its observed pointer.
func OperatorRetry(ctx context.Context, db store.Executor, read authorize.AuthorityRead, owner string) (authorize.AuthorityFact, []store.Lock, error) {
	fact := Fact(read)
	fact.Detail = "operator retry requires an open thread with a failed current execution"
	var execution store.Row
	var err error
	bound := owner != ""
	if !bound {
		if read.TargetID == "" {
			return fact, nil, nil
		}
		execution, err = db.Read(ctx, read.Scope, "executions", read.TargetID)
		if err != nil {
			return fact, nil, err
		}
		owner, _ = execution.Values["thread_id"].(string)
		if owner == "" {
			return fact, nil, nil
		}
	}
	thread, err := db.Read(ctx, read.Scope, "threads", owner)
	if class, _ := fault.ClassOf(err); bound && class == fault.NotFound {
		return fact, nil, fault.New(fault.VersionConflict, "thread no longer exists")
	}
	if err != nil {
		return fact, nil, err
	}
	current := thread.Values["current_execution_id"] == read.TargetID
	open := thread.Values["state"] == "open"
	if bound {
		if !open || read.TargetID == "" {
			return fact, nil, nil
		}
		if !current {
			return fact, nil, fault.New(fault.VersionConflict, "thread current execution changed")
		}
		execution, err = db.Read(ctx, read.Scope, "executions", read.TargetID)
		if class, _ := fault.ClassOf(err); class == fault.NotFound {
			return fact, nil, nil
		}
		if err != nil {
			return fact, nil, err
		}
	}
	version, _ := execution.Values["version"].(int64)
	lifecycle, _ := thread.Values["lifecycle_version"].(int64)
	if version <= 0 || lifecycle <= 0 {
		return fact, nil, fault.New(fault.InvalidInput, "invalid operator retry version")
	}
	fact.Version = uint64(version)
	if !open || !current || execution.Values["state"] != "failed" || execution.Values["thread_id"] != owner {
		return fact, nil, nil
	}
	fact.Allowed, fact.Detail = true, ""
	return fact, []store.Lock{
		{Table: "threads", IDs: []string{owner}, Expect: map[string]any{"state": "open", "current_execution_id": read.TargetID, "lifecycle_version": uint64(lifecycle)}},
		{Table: "executions", IDs: []string{read.TargetID}, ExpectVersion: fact.Version, Expect: map[string]any{"state": "failed", "thread_id": owner}},
	}, nil
}

func RetryLocks(ctx context.Context, db store.Executor, read authorize.AuthorityRead, owner string) ([]store.Lock, error) {
	fact, pins, err := OperatorRetry(ctx, db, read, owner)
	if err != nil {
		return nil, err
	}
	if !fact.Allowed {
		return nil, fault.New(fault.Forbidden, fact.Detail)
	}
	if owner != "" && read.ExpectedVersion == 0 {
		return nil, fault.New(fault.InvalidInput, "operator retry requires an observed execution version")
	}
	if read.ExpectedVersion != 0 && fact.Version != read.ExpectedVersion {
		return nil, fault.New(fault.VersionConflict, "thread current execution version changed")
	}
	return pins, nil
}
