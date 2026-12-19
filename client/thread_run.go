package client

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// ThreadStart submits exactly one selection. Reuse the same key, lifecycle
// version and input on uncertain delivery; never refresh a guard implicitly.
func ThreadStart(ctx context.Context, transport Transport, req api.ThreadStartRequest, version uint64, key string) (api.ThreadStartResult, error) {
	return threadRun[api.ThreadStartRequest, api.ThreadStartResult](ctx, transport, "thread.start", req, &version, key)
}

func ThreadRestart(ctx context.Context, transport Transport, req api.ThreadRestartRequest, version uint64, key string) (api.ThreadRestartResult, error) {
	return threadRun[api.ThreadRestartRequest, api.ThreadRestartResult](ctx, transport, "thread.restart", req, &version, key)
}

func ThreadAdoptRevision(ctx context.Context, transport Transport, req api.RevisionRepairRequest, version uint64, key string) (api.RevisionRepairResult, error) {
	if err := req.ValidateFor(api.OperationAdoptRevision); err != nil {
		return api.RevisionRepairResult{}, err
	}
	return threadRun[api.RevisionRepairRequest, api.RevisionRepairResult](ctx, transport, api.OperationAdoptRevision, req, &version, key)
}

func ThreadResetRevision(ctx context.Context, transport Transport, req api.RevisionRepairRequest, version uint64, key string) (api.RevisionRepairResult, error) {
	return threadRun[api.RevisionRepairRequest, api.RevisionRepairResult](ctx, transport, api.OperationResetRevision, req, &version, key)
}

func ThreadCreateAndStart(ctx context.Context, transport Transport, req api.ThreadCreateAndStartRequest, key string) (api.ThreadCreateAndStartResult, error) {
	return threadRun[api.ThreadCreateAndStartRequest, api.ThreadCreateAndStartResult](ctx, transport, "thread.create_and_start", req, nil, key)
}

func threadRun[TReq interface{ Validate() error }, TRes interface{ Validate() error }](
	ctx context.Context, transport Transport, operation string, req TReq, version *uint64, key string,
) (TRes, error) {
	if key == "" || version != nil && *version > api.MaxSafeRevision {
		var zero TRes
		return zero, fault.New(fault.InvalidInput, "invalid thread run key or lifecycle version")
	}
	return invokeTyped[TReq, TRes](ctx, transport, operation, req, api.Request{ExpectedVersion: version, IdempotencyKey: key})
}
