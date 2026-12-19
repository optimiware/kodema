package client

import (
	"context"
	"encoding/json"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

func invokeTurnOp[TReq interface{ Validate() error }, TRes interface{ Validate() error }](
	ctx context.Context,
	transport Transport,
	operation string,
	req TReq,
) (TRes, error) {
	return invokeTyped[TReq, TRes](ctx, transport, operation, req, api.Request{})
}

func invokeTyped[TReq interface{ Validate() error }, TRes interface{ Validate() error }](
	ctx context.Context, transport Transport, operation string, req TReq, envelope api.Request,
) (TRes, error) {
	var zero TRes
	if transport == nil {
		return zero, fault.New(fault.InvalidInput, operation+" requires a client transport")
	}
	if err := req.Validate(); err != nil {
		return zero, fault.New(fault.InvalidInput, publicMessage(err))
	}
	rawInput, err := json.Marshal(req)
	if err != nil {
		return zero, fault.New(fault.InvalidInput, operation+" request is not encodable")
	}
	envelope.Input = rawInput
	if err := envelope.Validate(); err != nil {
		return zero, fault.New(fault.InvalidInput, publicMessage(err))
	}
	res, err := transport.Invoke(ctx, api.Invocation{Operation: operation, Request: envelope})
	if err != nil {
		return zero, err
	}
	var out TRes
	if err := json.Unmarshal(res.Body, &out); err != nil {
		return zero, fault.New(fault.InternalFailure, operation+" response is unreadable")
	}
	if err := out.Validate(); err != nil {
		return zero, fault.New(fault.InternalFailure, operation+" response is invalid")
	}
	return out, nil
}

// TurnList lists bounded turns for one thread.
func TurnList(ctx context.Context, transport Transport, req api.TurnListRequest) (api.TurnListResult, error) {
	return invokeTurnOp[api.TurnListRequest, api.TurnListResult](ctx, transport, "turn.list", req)
}

// TurnRead reads one turn by ID.
func TurnRead(ctx context.Context, transport Transport, req api.TurnReadRequest) (api.TurnReadResult, error) {
	return invokeTurnOp[api.TurnReadRequest, api.TurnReadResult](ctx, transport, "turn.read", req)
}

// TurnClaim claims or reclaims one turn as its assigned service.
func TurnClaim(ctx context.Context, transport Transport, req api.TurnClaimRequest) (api.TurnClaimResult, error) {
	return invokeTurnOp[api.TurnClaimRequest, api.TurnClaimResult](ctx, transport, "turn.claim", req)
}

// TurnHeartbeat extends the active claim lease for a running turn.
func TurnHeartbeat(ctx context.Context, transport Transport, req api.TurnHeartbeatRequest) (api.TurnHeartbeatResult, error) {
	return invokeTurnOp[api.TurnHeartbeatRequest, api.TurnHeartbeatResult](ctx, transport, "turn.heartbeat", req)
}

// TurnComplete submits the bounded final reply for an active turn.
func TurnComplete(ctx context.Context, transport Transport, req api.TurnCompleteRequest) (api.TurnCompleteResult, error) {
	return invokeTurnOp[api.TurnCompleteRequest, api.TurnCompleteResult](ctx, transport, "turn.complete", req)
}

// TurnFail reports a failure for an active turn.
func TurnFail(ctx context.Context, transport Transport, req api.TurnFailRequest) (api.TurnFailResult, error) {
	return invokeTurnOp[api.TurnFailRequest, api.TurnFailResult](ctx, transport, "turn.fail", req)
}

// TurnCancel cancels a queued or running turn.
func TurnCancel(ctx context.Context, transport Transport, req api.TurnCancelRequest) (api.TurnCancelResult, error) {
	return invokeTurnOp[api.TurnCancelRequest, api.TurnCancelResult](ctx, transport, "turn.cancel", req)
}

// TurnControl sends an authorized targeted steer or pause directive to a turn.
func TurnControl(ctx context.Context, transport Transport, req api.TurnControlRequest) (api.TurnControlResult, error) {
	return invokeTurnOp[api.TurnControlRequest, api.TurnControlResult](ctx, transport, "turn.control", req)
}
