package opsapp

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/transport/ops"
)

func repairHandlers(deps Dependencies) map[authorizeOperation]ops.Handler {
	handle := handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
		r, err := decodeRequest[api.RevisionRepairRequest](call)
		if err != nil {
			return api.Result{}, err
		}
		version, err := requiredVersion(call)
		if err != nil {
			return api.Result{}, err
		}
		// Repair owns receipt lookup: even a replay requires live Git grants.
		result, err := deps.Tasks.Repair(ctx, thread.RepairCommand{
			Actor: call.Principal, Scope: call.Scope, Operation: call.Operation.Name,
			Request: r, Lifecycle: version, CallerKey: call.Request.IdempotencyKey, Content: receiptContent(call, r),
		})
		if err != nil {
			return api.Result{}, ops.WireRefusal(err)
		}
		return respond(call, result)
	})
	return map[authorizeOperation]ops.Handler{api.OperationAdoptRevision: handle, api.OperationResetRevision: handle}
}
