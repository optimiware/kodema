package opsapp

import (
	"context"
	"sort"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/inbox"
	"github.com/optimiware/kodema/internal/control/pipeline"
	shellrequest "github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// taskHandlers binds task creation, conversation, lifecycle and reads.
func taskHandlers(deps Dependencies) map[authorizeOperation]ops.Handler {
	return map[authorizeOperation]ops.Handler{
		"thread.create": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			return createTask(ctx, deps, call, false)
		}),
		"thread.create_and_start": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			return createTask(ctx, deps, call, true)
		}),
		"thread.read": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadReadRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			current, err := deps.Tasks.Read(ctx, thread.ReadCommand{
				Actor:    call.Principal,
				Scope:    call.Scope,
				ThreadID: id.ThreadID(request.ThreadID),
			})
			if err != nil {
				return api.Result{}, err
			}
			result := taskReadResult(current)
			targets := reviewTargets{}
			for i, c := range result.Checks {
				if c.Kind == "review" && c.Current {
					reason, _ := targets.status(ctx, deps.ReviewGit, call, current.ID, current.CodingPin(), c.ExpectedBase)
					result.Checks[i].Current = reason == ""
					result.Checks[i].StaleReason = reason
				}
			}
			return respond(call, result)
		}),
		"thread.list": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadListRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if err := confirmReadAuthority(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			scanner, err := requireScanner(deps)
			if err != nil {
				return api.Result{}, err
			}
			equals := map[string]any{}
			if request.Status != "" {
				equals["state"] = request.Status
			}
			if request.ParentID != "" {
				equals["parent_id"] = request.ParentID
			}
			page := pageOrDefault(request.Page)
			committed, err := scanner.Query(ctx, call.Scope, store.ScanQuery{
				Table:   "threads",
				Equals:  equals,
				OrderBy: []store.Order{{Column: "id"}},
				After:   page.Cursor,
				Limit:   page.EffectiveLimit(),
			})
			if err != nil {
				return api.Result{}, err
			}
			tasks := make([]api.ThreadSummaryView, 0, len(committed.Rows))
			for _, row := range committed.Rows {
				threadID, err := scanRowString(row, "id")
				if err != nil {
					return api.Result{}, err
				}
				parentID, err := scanRowNullableString(row, "parent_id")
				if err != nil {
					return api.Result{}, err
				}
				title, err := scanRowString(row, "title")
				if err != nil {
					return api.Result{}, err
				}
				state, err := scanRowString(row, "state")
				if err != nil {
					return api.Result{}, err
				}
				selectedPipeline, err := scanRowNullableString(row, "pipeline_id")
				if err != nil {
					return api.Result{}, err
				}
				currentExecution, err := scanRowNullableString(row, "current_execution_id")
				if err != nil {
					return api.Result{}, err
				}
				contentVersion, err := scanRowUint(row, "content_version")
				if err != nil {
					return api.Result{}, err
				}
				lifecycleVersion, err := scanRowUint(row, "lifecycle_version")
				if err != nil {
					return api.Result{}, err
				}
				tasks = append(tasks, api.ThreadSummaryView{
					ThreadID:         threadID,
					ParentID:         parentID,
					Title:            title,
					State:            state,
					SelectedPipeline: selectedPipeline,
					CurrentExecution: currentExecution,
					ContentVersion:   contentVersion,
					LifecycleVersion: lifecycleVersion,
				})
			}
			return respond(call, api.ThreadListResult{
				Threads:    tasks,
				NextCursor: committed.Next,
			})
		}),
		"thread.edit": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadEditRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			metadata, err := metadataBytes(request.Metadata)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Edit, thread.EditCommand{
				Actor:                  call.Principal,
				Scope:                  call.Scope,
				ThreadID:               id.ThreadID(request.ThreadID),
				Kind:                   thread.EditContent,
				ExpectedContentVersion: version,
				Title:                  request.Title,
				Description:            request.Description,
				Metadata:               metadata,
				CallerKey:              call.Request.IdempotencyKey,
				Content:                receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			lifecycle, err := currentLifecycleVersion(ctx, deps, call, request.ThreadID)
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadEditResult{
				ContentVersion:   committed.ContentVersion,
				LifecycleVersion: lifecycle,
			})
		}),
		"thread.comment": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadCommentRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Edit, thread.EditCommand{
				Actor:                  call.Principal,
				Scope:                  call.Scope,
				ThreadID:               id.ThreadID(request.ThreadID),
				Kind:                   thread.EditComment,
				ExpectedContentVersion: version,
				Body:                   request.Body,
				References:             append([]string(nil), request.References...),
				CallerKey:              call.Request.IdempotencyKey,
				Content:                receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			if !committed.Replayed && deps.OnThreadComment != nil {
				deps.OnThreadComment(call.Scope, id.ThreadID(request.ThreadID), committed.ContentVersion, call.Principal, request.Body, append([]string(nil), request.References...))
			}
			lifecycle, err := currentLifecycleVersion(ctx, deps, call, request.ThreadID)
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadCommentResult{
				ContentVersion:   committed.ContentVersion,
				LifecycleVersion: lifecycle,
			})
		}),
		"thread.select_pipeline": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadSelectPipelineRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Edit, thread.EditCommand{
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				Kind:                     thread.EditSelectPipeline,
				ExpectedLifecycleVersion: version,
				PipelineID:               pipelineIDOf(request.PipelineID),
				Inputs:                   inputsOf(request.Inputs),
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadSelectPipelineResult{LifecycleVersion: committed.LifecycleVersion})
		}),
		"thread.start": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadStartRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Start, thread.StartCommand{
				Run:                      request.ThreadRunOptions,
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				PipelineID:               pipelineIDOf(request.PipelineID),
				Inputs:                   inputsOf(request.Inputs),
				CompletesThread:          request.CompletesThread,
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadStartResult{
				ExecutionID:      string(committed.ExecutionID),
				LifecycleVersion: committed.LifecycleVersion,
			})
		}),
		"thread.restart": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadRestartRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Restart, thread.RestartCommand{
				Run:                      request.ThreadRunOptions,
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				Reason:                   request.Reason,
				PipelineID:               pipelineIDOf(request.PipelineID),
				Inputs:                   inputsOf(request.Inputs),
				CompletesThread:          request.CompletesThread,
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadRestartResult{
				ExecutionID:         string(committed.ExecutionID),
				SupersededExecution: string(committed.SupersededExecution),
				LifecycleVersion:    committed.LifecycleVersion,
			})
		}),
		"thread.ask": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadAskRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			assignment, err := shellrequest.ParseAssignment(request.Assignment)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Ask, thread.AskCommand{
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				Question:                 request.Question,
				Assignment:               assignment,
				References:               append([]string(nil), request.References...),
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			// The capability result carries no question identity. Fill it from
			// the committed question when it is still outstanding; a replay
			// after the question was answered omits it (the public field is
			// optional) instead of failing.
			result := api.ThreadAskResult{
				LifecycleVersion: committed.LifecycleVersion,
				QuestionVersion:  committed.QuestionVersion,
			}
			// An execution's own ask cancels that execution and clears its
			// mounted credential in the same commit. Re-reading the task
			// through the stopped execution authority would be refused after a
			// successful handoff, so the optional question identity is omitted
			// for an execution principal. Clients learn it from thread.read.
			if call.Principal.Kind != identity.KindExecution {
				current, err := deps.Tasks.Read(ctx, thread.ReadCommand{
					Actor:    call.Principal,
					Scope:    call.Scope,
					ThreadID: id.ThreadID(request.ThreadID),
				})
				if err != nil {
					return api.Result{}, err
				}
				if current.Question != nil && current.LifecycleVersion == committed.LifecycleVersion {
					result.QuestionID = string(current.Question.ID)
				}
			}
			return respond(call, result)
		}),
		"thread.reply": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadReplyRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Reply, thread.ReplyCommand{
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				QuestionID:               thread.QuestionID(request.QuestionID),
				ExpectedQuestionVersion:  request.ExpectedQuestionVersion,
				Answer:                   request.Answer,
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadReplyResult{
				ExecutionID:      string(committed.ExecutionID),
				LifecycleVersion: committed.LifecycleVersion,
				QuestionVersion:  committed.QuestionVersion,
			})
		}),
		"thread.cancel": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadCancelRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Cancel, thread.CancelCommand{
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadCancelResult{LifecycleVersion: committed.LifecycleVersion})
		}),
		"thread.complete": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadCompleteRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			version, err := requiredVersion(call)
			if err != nil {
				return api.Result{}, err
			}
			committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Complete, thread.CompleteCommand{
				Actor:                    call.Principal,
				Scope:                    call.Scope,
				ThreadID:                 id.ThreadID(request.ThreadID),
				ExpectedLifecycleVersion: version,
				Reason:                   request.Reason,
				CallerKey:                call.Request.IdempotencyKey,
				Content:                  receiptContent(call, request),
			})
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.ThreadCompleteResult{LifecycleVersion: committed.LifecycleVersion})
		}),
		"thread.history": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadHistoryRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			page := pageOrDefault(request.Page)
			committed, err := deps.Tasks.History(ctx, thread.HistoryCommand{
				Actor:    call.Principal,
				Scope:    call.Scope,
				ThreadID: id.ThreadID(request.ThreadID),
				Limit:    page.EffectiveLimit(),
				Cursor:   page.Cursor,
			})
			if err != nil {
				return api.Result{}, err
			}
			result := api.ThreadHistoryResult{NextCursor: committed.NextCursor}
			for _, entry := range committed.Entries {
				result.Entries = append(result.Entries, historyEntry(entry))
			}
			return respond(call, result)
		}),
		"thread.inbox": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.ThreadInboxRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			page := pageOrDefault(request.Page)
			committed, err := deps.Inbox.Query(ctx, inbox.QueryCommand{
				Actor:  call.Principal,
				Scope:  call.Scope,
				Kinds:  inboxKinds(request.Kinds),
				Cursor: page.Cursor,
				Limit:  page.EffectiveLimit(),
			})
			if err != nil {
				return api.Result{}, err
			}
			result := api.ThreadInboxResult{NextCursor: committed.NextCursor}
			targets := reviewTargets{}
			for _, item := range committed.Items {
				if item.ReviewPin != nil && !item.Stale {
					target, _ := shellrequest.ExtractGitRefUpdateSubject(item.Subject)
					item.StaleReason, item.CurrentRefCommit = targets.status(ctx, deps.ReviewGit, call, item.ThreadID, item.ReviewPin, target.ExpectedBase)
					item.Stale = item.StaleReason != ""
				}
				mapped, err := inboxItem(item)
				if err != nil {
					return api.Result{}, err
				}
				result.Items = append(result.Items, mapped)
			}
			return respond(call, result)
		}),
	}
}

// inboxItem maps one inbox observation onto the public wire item. The waiting
// question projection is copied only for a waiting_thread item: a request or
// failed_thread item never carries the question identity, body, references or
// lifecycle version, and Version stays the question version for a waiting item.
func inboxItem(item inbox.Item) (api.InboxItem, error) {
	mapped := api.InboxItem{
		Kind:        string(item.Kind),
		ThreadID:    string(item.ThreadID),
		ExecutionID: string(item.ExecutionID),
		ActionID:    string(item.ActionID),
		Assignment:  item.Assignment.String(),
		Version:     item.Version,
		At:          item.At,
	}
	switch item.Kind {
	case inbox.KindRequest:
		subject, err := publicSubject(item.Subject)
		if err != nil {
			return api.InboxItem{}, err
		}
		mapped.Subject = subject
		mapped.Outputs = publicOutputNames(item.Outputs)
		mapped.Stale = item.Stale
		mapped.CurrentRefCommit = item.CurrentRefCommit
		mapped.StaleReason = item.StaleReason
	case inbox.KindWaitingThread:
		mapped.QuestionID = string(item.QuestionID)
		mapped.Question = item.Question
		mapped.References = item.References
		mapped.LifecycleVersion = item.LifecycleVersion
	case inbox.KindTurn:
		mapped.TurnID = item.TurnID
		mapped.TurnMode = item.TurnMode
		mapped.TurnAttempt = item.TurnAttempt
		mapped.TurnLeaseExpired = item.TurnLeaseExpired
	}
	return mapped, nil
}

// publicSubject maps the immutable resolved subject onto the ordered public
// typed field form. The stored subject is a map, so the fields are sorted by
// name for a deterministic wire projection; only a resolved literal is ever
// exposed. An unresolved runtime lookup is corruption: it fails the read closed
// rather than being dropped, partially projected or fabricated as an empty
// value.
func publicSubject(subject *definition.Subject) (*api.Subject, error) {
	if subject == nil {
		return nil, nil
	}
	fields := subject.Fields()
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	mapped := &api.Subject{Fields: make([]api.SubjectField, 0, len(names))}
	for _, name := range names {
		value := fields[name]
		if value.Kind != definition.SubjectLiteral {
			return nil, fault.New(fault.InternalFailure, "a request subject carries an unresolved lookup")
		}
		mapped.Fields = append(mapped.Fields, api.SubjectField{
			Name:  name,
			Kind:  "string",
			Value: value.Literal,
		})
	}
	if len(mapped.Fields) == 0 {
		return nil, fault.New(fault.InternalFailure, "a request subject is empty")
	}
	return mapped, nil
}

// publicOutputNames maps the declared response output names in declaration
// order.
func publicOutputNames(outputs []id.OutputKey) []string {
	if len(outputs) == 0 {
		return nil
	}
	mapped := make([]string, len(outputs))
	for index, output := range outputs {
		mapped[index] = string(output)
	}
	return mapped
}

// createTask maps thread.create and thread.create_and_start onto one command.
func createTask(ctx context.Context, deps Dependencies, call ops.AuthorizedCall, start bool) (api.Result, error) {
	if start {
		request, err := decodeRequest[api.ThreadCreateAndStartRequest](call)
		if err != nil {
			return api.Result{}, err
		}
		metadata, err := metadataBytes(request.Metadata)
		if err != nil {
			return api.Result{}, err
		}
		committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Create, thread.CreateCommand{
			Run:             request.ThreadRunOptions,
			Actor:           call.Principal,
			Scope:           call.Scope,
			ParentID:        id.ThreadID(request.ParentID),
			Title:           request.Title,
			Description:     request.Description,
			Metadata:        metadata,
			PipelineID:      pipelineIDOf(request.PipelineID),
			Inputs:          inputsOf(request.Inputs),
			Start:           true,
			CompletesThread: request.CompletesThread,
			CallerKey:       call.Request.IdempotencyKey,
			Content:         receiptContent(call, request),
		})
		if err != nil {
			return api.Result{}, err
		}
		return respond(call, api.ThreadCreateAndStartResult{
			ThreadID:         string(committed.ThreadID),
			ExecutionID:      string(committed.ExecutionID),
			LifecycleVersion: committed.LifecycleVersion,
		})
	}
	request, err := decodeRequest[api.ThreadCreateRequest](call)
	if err != nil {
		return api.Result{}, err
	}
	metadata, err := metadataBytes(request.Metadata)
	if err != nil {
		return api.Result{}, err
	}
	committed, err := recordedCommand(ctx, deps, call, receiptContent(call, request), deps.Tasks.Create, thread.CreateCommand{
		Actor:       call.Principal,
		Scope:       call.Scope,
		ParentID:    id.ThreadID(request.ParentID),
		Title:       request.Title,
		Description: request.Description,
		Metadata:    metadata,
		PipelineID:  pipelineIDOf(request.PipelineID),
		Inputs:      inputsOf(request.Inputs),
		Start:       false,
		CallerKey:   call.Request.IdempotencyKey,
		Content:     receiptContent(call, request),
	})
	if err != nil {
		return api.Result{}, err
	}
	return respond(call, api.ThreadCreateResult{
		ThreadID:         string(committed.ThreadID),
		ContentVersion:   committed.ContentVersion,
		LifecycleVersion: committed.LifecycleVersion,
	})
}

// currentLifecycleVersion reads the committed lifecycle version of a task. The
// capability edit result carries only the version the edit changed, while the
// public result carries both.
func currentLifecycleVersion(ctx context.Context, deps Dependencies, call ops.AuthorizedCall, threadID string) (uint64, error) {
	current, err := deps.Tasks.Read(ctx, thread.ReadCommand{
		Actor:    call.Principal,
		Scope:    call.Scope,
		ThreadID: id.ThreadID(threadID),
	})
	if err != nil {
		return 0, err
	}
	return current.LifecycleVersion, nil
}

// taskReadResult maps one committed task onto the public read result.
func taskReadResult(current thread.Thread) api.ThreadReadResult {
	result := api.ThreadReadResult{
		ThreadID:             string(current.ID),
		ParentID:             string(current.ParentID),
		Title:                current.Title,
		Description:          current.Description,
		State:                string(current.State),
		ContentVersion:       current.ContentVersion,
		LifecycleVersion:     current.LifecycleVersion,
		SelectedPipeline:     string(current.SelectedPipeline),
		Inputs:               inputsToWire(current.Inputs),
		Metadata:             cloneMetadata(current.Metadata),
		Initiator:            string(current.Initiator),
		CurrentExecution:     string(current.CurrentExecution),
		WriterExecutionID:    string(current.WriterExecutionID),
		SettledAt:            current.SettledAt,
		SettledReason:        current.SettledReason,
		LastActivityAt:       current.LastActivityAt,
		TopicKind:            current.TopicKind,
		TopicKey:             current.TopicKey,
		RepositoryResourceID: current.RepositoryResourceID,
		WorkRef:              current.WorkRef,
		PlanRef:              current.PlanRef,
		PlanRevision:         current.PlanRevision,
		SummaryRef:           current.SummaryRef,
	}
	if pin := current.CodingPin(); pin != nil {
		evidence := current.ReadEvidence()
		result.Checks, result.Revisions = evidence.Checks, evidence.Revisions
		result.CodingRevision = &pin.CodingRevision
		result.Repository, result.WorkCommit = pin.Repository, pin.WorkCommit
	}
	for _, message := range current.Messages {
		result.Messages = append(result.Messages, api.ThreadMessage{
			Author:     string(message.Author),
			At:         message.At,
			Body:       message.Body,
			References: append([]string(nil), message.References...),
		})
	}
	for _, executionID := range current.ExecutionHistory {
		result.ExecutionHistory = append(result.ExecutionHistory, string(executionID))
	}
	if current.Question != nil {
		result.Question = &api.ThreadQuestion{
			QuestionID: string(current.Question.ID),
			Body:       current.Question.Body,
			Assignment: current.Question.Assignment.String(),
			References: append([]string(nil), current.Question.References...),
			Version:    current.Question.Version,
		}
	}
	return result
}

// historyEntry maps one committed history entry.
func historyEntry(entry thread.HistoryEntry) api.ThreadHistoryEntry {
	converted := api.ThreadHistoryEntry{
		Kind:        string(entry.Kind),
		At:          entry.At,
		ExecutionID: string(entry.ExecutionID),
		State:       string(entry.State),
	}
	if entry.Message != nil {
		converted.Message = &api.ThreadMessage{
			Author:     string(entry.Message.Author),
			At:         entry.Message.At,
			Body:       entry.Message.Body,
			References: append([]string(nil), entry.Message.References...),
		}
	}
	if entry.Question != nil {
		converted.Question = &api.ThreadQuestion{
			QuestionID: string(entry.Question.ID),
			Body:       entry.Question.Body,
			Assignment: entry.Question.Assignment.String(),
			References: append([]string(nil), entry.Question.References...),
			Version:    entry.Question.Version,
		}
	}
	return converted
}

// inboxKinds converts public inbox kind names.
func inboxKinds(names []string) []inbox.Kind {
	if names == nil {
		return nil
	}
	kinds := make([]inbox.Kind, len(names))
	for index, name := range names {
		kinds[index] = inbox.Kind(name)
	}
	return kinds
}

// inputsToWire converts domain inputs to public names.
func inputsToWire(inputs map[id.InputKey]string) map[string]string {
	if inputs == nil {
		return nil
	}
	converted := make(map[string]string, len(inputs))
	for key, value := range inputs {
		converted[string(key)] = value
	}
	return converted
}

// pipelineIDOf converts a public pipeline identity.
func pipelineIDOf(value string) pipeline.PipelineID { return pipeline.PipelineID(value) }
