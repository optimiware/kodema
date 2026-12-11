package opsapp

import (
	"context"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// TurnOperations is the consumer-owned turn capability surface bound by opsapp.
type TurnOperations interface {
	ListForThread(context.Context, tenancy.Scope, id.ThreadID, bool, int) ([]turn.Turn, error)
	Read(context.Context, tenancy.Scope, turn.TurnID) (turn.Turn, error)
	Claim(context.Context, turn.ClaimCommand) (turn.ClaimResult, error)
	Heartbeat(context.Context, turn.HeartbeatCommand) (turn.Turn, error)
	Complete(context.Context, turn.CompleteCommand) (turn.Turn, error)
	Fail(context.Context, turn.FailCommand) (turn.Turn, error)
	Cancel(context.Context, turn.CancelCommand) (turn.Turn, error)
	Control(context.Context, turn.ControlCommand) (turn.Turn, error)
}

func turnHandlers(deps Dependencies) map[authorizeOperation]ops.Handler {
	requireTurns := func() (TurnOperations, error) {
		if deps.Turns == nil {
			return nil, fault.New(fault.UnsupportedCapability, "agent turns are not configured on this server")
		}
		return deps.Turns, nil
	}
	return map[authorizeOperation]ops.Handler{
		"turn.list": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnListRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if err := confirmReadAuthority(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			items, err := svc.ListForThread(ctx, call.Scope, id.ThreadID(request.ThreadID), request.ActiveOnly, request.Limit)
			if err != nil {
				return api.Result{}, err
			}
			views := make([]api.TurnView, 0, len(items))
			for _, item := range items {
				views = append(views, turnViewOf(item))
			}
			return respond(call, api.TurnListResult{Turns: views})
		}),
		"turn.read": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnReadRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if err := confirmReadAuthority(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			item, err := svc.Read(ctx, call.Scope, turn.TurnID(request.TurnID))
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnReadResult{Turn: turnViewOf(item)})
		}),
		"turn.claim": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnClaimRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			var pinned *turn.PinnedContext
			if request.PinnedContext != nil {
				pinned = &turn.PinnedContext{
					RepositoryResourceID: request.PinnedContext.RepositoryResourceID,
					Repository:           request.PinnedContext.Repository,
					WorkRef:              request.PinnedContext.WorkRef,
					WorkCommit:           request.PinnedContext.WorkCommit,
					PlanRef:              request.PinnedContext.PlanRef,
					PlanRevision:         request.PinnedContext.PlanRevision,
				}
			}
			claimed, err := svc.Claim(ctx, turn.ClaimCommand{
				Actor:         call.Principal,
				Scope:         call.Scope,
				TurnID:        turn.TurnID(request.TurnID),
				ClaimNonce:    request.ClaimNonce,
				PinnedContext: pinned,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnClaimResult{
				Turn:       turnViewOf(claimed.Turn),
				ClaimToken: claimed.ClaimToken,
			})
		}),
		"turn.heartbeat": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnHeartbeatRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			updated, err := svc.Heartbeat(ctx, turn.HeartbeatCommand{
				Actor:      call.Principal,
				Scope:      call.Scope,
				TurnID:     turn.TurnID(request.TurnID),
				Attempt:    request.Attempt,
				ClaimToken: request.ClaimToken,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnHeartbeatResult{Turn: turnViewOf(updated)})
		}),
		"turn.complete": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnCompleteRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			completed, err := svc.Complete(ctx, turn.CompleteCommand{
				Actor:                call.Principal,
				Scope:                call.Scope,
				TurnID:               turn.TurnID(request.TurnID),
				Attempt:              request.Attempt,
				ClaimToken:           request.ClaimToken,
				Body:                 request.Body,
				Refs:                 request.Refs,
				ToolSummaries:        request.ToolSummaries,
				PlanRef:              request.PlanRef,
				ExpectedPlanRevision: request.ExpectedPlanRevision,
				SessionID:            request.SessionID,
				DurationMS:           request.DurationMS,
				ToolCount:            request.ToolCount,
				CommandCount:         request.CommandCount,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnCompleteResult{Turn: turnViewOf(completed)})
		}),
		"turn.fail": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnFailRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			failed, err := svc.Fail(ctx, turn.FailCommand{
				Actor:      call.Principal,
				Scope:      call.Scope,
				TurnID:     turn.TurnID(request.TurnID),
				Attempt:    request.Attempt,
				ClaimToken: request.ClaimToken,
				Code:       request.Code,
				Reason:     request.Reason,
				Retryable:  request.Retryable,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnFailResult{Turn: turnViewOf(failed)})
		}),
		"turn.cancel": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnCancelRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			cancelled, err := svc.Cancel(ctx, turn.CancelCommand{
				Actor:  call.Principal,
				Scope:  call.Scope,
				TurnID: turn.TurnID(request.TurnID),
				Reason: request.Reason,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnCancelResult{Turn: turnViewOf(cancelled)})
		}),
		"turn.control": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.TurnControlRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			svc, err := requireTurns()
			if err != nil {
				return api.Result{}, err
			}
			updated, err := svc.Control(ctx, turn.ControlCommand{
				Actor:  call.Principal,
				Scope:  call.Scope,
				TurnID: turn.TurnID(request.TurnID),
				Intent: request.Intent,
				Body:   request.Body,
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.TurnControlResult{Turn: turnViewOf(updated)})
		}),
	}
}

func turnViewOf(item turn.Turn) api.TurnView {
	view := api.TurnView{
		TurnID:         string(item.ID),
		ThreadID:       string(item.ThreadID),
		ServiceID:      string(item.ServiceID),
		InvokedBy:      string(item.InvokedBy),
		FrameID:        item.FrameID,
		AdmissionSeq:   item.AdmissionSeq,
		Mode:           item.Mode,
		SessionPolicy:  item.SessionPolicy,
		Prompt:         item.Prompt,
		State:          string(item.State),
		Version:        item.Version,
		Attempt:        item.Attempt,
		ClaimedAt:      item.ClaimedAt,
		LeaseExpiresAt: item.LeaseExpiresAt,
		Deadline:       item.Deadline,
		ReplyFrameID:   item.ReplyFrameID,
		FailureCode:    item.FailureCode,
		FailureReason:  item.FailureReason,
		InputConfirmed: item.InputConfirmed,
		CreatedAt:      item.CreatedAt,
		UpdatedAt:      item.UpdatedAt,
		CompletedAt:    item.CompletedAt,
	}
	if item.PinnedContext != (turn.PinnedContext{}) {
		p := item.PinnedContext
		view.PinnedContext = &api.TurnPinnedContext{
			RepositoryResourceID: p.RepositoryResourceID,
			Repository:           p.Repository,
			WorkRef:              p.WorkRef,
			WorkCommit:           p.WorkCommit,
			PlanRef:              p.PlanRef,
			PlanRevision:         p.PlanRevision,
		}
	}
	if item.ControlDirective != nil {
		d := item.ControlDirective
		view.ControlDirective = &api.TurnControlDirectiveView{
			Intent: d.Intent,
			Body:   d.Body,
			Actor:  string(d.Actor),
			Seq:    d.Seq,
			At:     d.At,
		}
	}
	if item.Result != nil {
		r := item.Result
		view.Result = &api.TurnResultView{
			ReplyFrameID:  r.ReplyFrameID,
			PlanRef:       r.PlanRef,
			PlanRevision:  r.PlanRevision,
			SessionID:     r.SessionID,
			DurationMS:    r.DurationMS,
			ToolCount:     r.ToolCount,
			CommandCount:  r.CommandCount,
			ToolSummaries: append([]api.ThreadToolSummary(nil), r.ToolSummaries...),
		}
	}
	return view
}
