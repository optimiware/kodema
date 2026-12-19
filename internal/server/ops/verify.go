package opsapp

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	shellrequest "github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// verifyHandlers binds actor verification and verified resource reports.
func verifyHandlers(deps Dependencies) map[authorizeOperation]ops.Handler {
	return map[authorizeOperation]ops.Handler{
		"actor.verify": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.VerifyRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			approval, err := parseApproval(request.Approval)
			if err != nil {
				return api.Result{}, err
			}
			path, err := splitWorkRepository(&request)
			if err != nil {
				return api.Result{}, err
			}
			// The action identity is the actor's CURRENT running container
			// action, resolved server-side from the forwarded credential. It is
			// the deadline authority-read target. The optional work_attempt
			// names the parent, never the authenticated actor's action. A
			// human or service actor resolves to no action, while an execution
			// actor with no running container action is refused here, before any
			// verification record.
			verifyCtx := authorize.WithTargetProject(ctx, call.Scope.ProjectID)
			actionID, err := deps.ActorActions.ResolveActorAction(verifyCtx, request.ActorCredential)
			if err != nil {
				return api.Result{}, err
			}
			var actorWritesWorkRef *bool
			var decisionWritesWorkRef *bool
			if resource.Operation(request.Operation) == resource.OperationGitRefUpdate && deps.Scanner != nil {
				if actionID != "" {
					actorWritesWorkRef, err = resolveActionWritesWorkRef(verifyCtx, deps.Scanner, call.Scope, actionID)
					if err != nil {
						return api.Result{}, err
					}
				}
				if request.DecisionID != "" {
					decisionWritesWorkRef, err = resolveDecisionWritesWorkRef(verifyCtx, deps.Scanner, call.Scope, request.DecisionID)
					if err != nil {
						return api.Result{}, err
					}
				}
			}
			record, err := deps.Verifier.Verify(verifyCtx, verify.Attempt{
				WorkRepository:        path,
				WorkAttempt:           request.WorkAttempt,
				Scope:                 call.Scope,
				Service:               call.Principal,
				Credential:            request.ActorCredential,
				ResourceID:            resource.ResourceID(request.ResourceID),
				Operation:             resource.Operation(request.Operation),
				Subject:               verifySubject(request.Subject),
				Approval:              approval,
				DecisionID:            id.DecisionID(request.DecisionID),
				ActionID:              actionID,
				ActorWritesWorkRef:    actorWritesWorkRef,
				DecisionWritesWorkRef: decisionWritesWorkRef,
			})
			if err != nil {
				return api.Result{}, err
			}
			projectScoped := record.Actor.Kind == identity.KindService &&
				record.Actor.Enabled &&
				record.Actor.Scope.ProjectScoped() &&
				record.Actor.Scope == record.Scope
			return respond(call, api.VerifyResponse{
				WorkPush: record.WorkPush,
				Principal: api.VerifiedPrincipal{
					ID:            string(record.Actor.ID),
					Kind:          string(record.Actor.Kind),
					ProjectScoped: projectScoped,
				},
				Roles:            roleNames(record.Actor.Roles),
				Approval:         record.Approved,
				MatchedRequestID: string(record.MatchedRequestID),
				VerificationID:   string(record.ID),
			})
		}),
		"resource.report": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ReportRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := deps.Reports.Report(ctx, verify.ReportCommand{
				GitEvidence:    request.GitEvidence,
				Scope:          call.Scope,
				Service:        call.Principal,
				SourceEventID:  request.SourceEventID,
				EventType:      event.ReportType(request.EventType),
				VerificationID: verify.VerificationID(request.VerificationID),
				ResourceID:     resource.ResourceID(request.ResourceID),
				Operation:      resource.Operation(request.Operation),
				Subject:        verifySubject(request.Subject),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ReportResponse{
				VerificationID: string(committed.VerificationID),
				EventID:        string(committed.EventID),
				Replayed:       committed.Replayed,
			})
		}),
	}
}

// splitWorkRepository is called only on authenticated service verification.
// Binding authority is checked by the verifier before this fact is consumed.
// Never add transport context to a decision, canonical effect or report.
func splitWorkRepository(req *api.VerifyRequest) (string, error) {
	index := -1
	values := map[string]string{}
	for i, f := range req.Subject.Fields {
		if f.Name == "work_repository" {
			if index >= 0 {
				return "", fault.New(fault.InvalidInput, "duplicate work repository")
			}
			index = i
		}
		if f.Kind == "string" {
			values[f.Name] = f.Value
		}
	}
	if index < 0 {
		return "", nil
	}
	path := values["work_repository"]
	thread, ok := strings.CutPrefix(values["ref"], "refs/heads/work/")
	_, old := values["expected_base"]
	if !ok || !id.Valid(thread) || !coding.ValidRepository(path) || req.WorkAttempt != nil ||
		req.Operation != "git.ref.update" || values["operation"] != req.Operation || values["resource"] != req.ResourceID ||
		!old || values["candidate"] == "" || len(values) != 6 || len(req.Subject.Fields) != 6 {
		return "", fault.New(fault.InvalidInput, "invalid work repository context")
	}
	req.Subject.Fields = append(req.Subject.Fields[:index], req.Subject.Fields[index+1:]...)
	return path, nil
}

// verifySubject maps the public typed subject onto the verification subject.
func verifySubject(subject api.Subject) verify.Subject {
	fields := make([]verify.SubjectField, 0, len(subject.Fields))
	for _, field := range subject.Fields {
		fields = append(fields, verify.SubjectField{
			Name:  field.Name,
			Kind:  verify.ValueKind(field.Kind),
			Value: field.Value,
		})
	}
	return verify.Subject{Fields: fields}
}

// parseApproval parses the optional role assignment of an approval.
func parseApproval(value string) (shellrequest.Assignment, error) {
	if value == "" {
		return shellrequest.Assignment{}, nil
	}
	return shellrequest.ParseAssignment(value)
}

func resolveActionWritesWorkRef(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, actionID id.ActionID) (*bool, error) {
	if scanner == nil || actionID == "" {
		return nil, nil
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{
		Table:   "actions",
		Equals:  map[string]any{"id": string(actionID)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return nil, err
	}
	if len(page.Rows) == 0 {
		return nil, nil
	}
	execID, _ := page.Rows[0].Values["execution_id"].(string)
	if execID == "" {
		return nil, nil
	}
	return resolveExecutionWritesWorkRef(ctx, scanner, scope, execID)
}

func resolveDecisionWritesWorkRef(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, decisionID string) (*bool, error) {
	if scanner == nil || decisionID == "" {
		return nil, nil
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{
		Table:   store.ApprovalDecisionsTable,
		Equals:  map[string]any{"id": decisionID},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return nil, err
	}
	if len(page.Rows) == 0 {
		return nil, nil
	}
	execID, _ := page.Rows[0].Values["execution_id"].(string)
	if execID == "" {
		return nil, nil
	}
	return resolveExecutionWritesWorkRef(ctx, scanner, scope, execID)
}

func resolveExecutionWritesWorkRef(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, executionID string) (*bool, error) {
	if scanner == nil || executionID == "" {
		return nil, nil
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{
		Table:   "executions",
		Equals:  map[string]any{"id": executionID},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   1,
	})
	if err != nil {
		return nil, err
	}
	if len(page.Rows) == 0 {
		return nil, nil
	}
	raw, _ := page.Rows[0].Values["snapshot"].([]byte)
	if len(raw) == 0 {
		allowed := true
		return &allowed, nil
	}
	var doc struct {
		Snapshot struct {
			WritesWorkRef *bool `json:"writes_work_ref"`
		} `json:"snapshot"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "execution snapshot is malformed", err)
	}
	allowed := true
	if doc.Snapshot.WritesWorkRef != nil {
		allowed = *doc.Snapshot.WritesWorkRef
	}
	return &allowed, nil
}
