package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	wakeGitAdminResourceID     = resource.ResourceID("git-admin")
	wakeGitAdminRepositoryName = "admin"
	wakeGitRefUpdatedEvent     = "git.ref.updated"
)

// threadTurnWakeRunner evaluates a durably published thread frame and, when
// eligible, starts a governed single-turn execution under the poster's own
// principal.
type threadTurnWakeRunner interface {
	Wake(context.Context, threadWakeInput) threadWakeResult
}

type threadWakeInput struct {
	Principal identity.Principal
	Scope     tenancy.Scope
	Thread    thread.Thread
	Frame     thread.Frame
	Publish   thread.PublishResult
}

type threadWakeResult struct {
	TriggeredExecutionID string
	WakeStatus           string
	WakeReason           string
}

type wakeServiceReader interface {
	ReadService(context.Context, service.ServiceReadRequest) (service.Service, error)
}

type wakeBindingQuerier interface {
	QueryBindings(context.Context, resource.QueryBindingsCommand) (resource.BindingPage, error)
}

type wakePipelineReader interface {
	ByName(context.Context, tenancy.Scope, string) (pipeline.Definition, error)
}

type wakePipelineApplier interface {
	Apply(context.Context, pipeline.ApplyCommand) (pipeline.ChangeResult, error)
}

type wakeThreadStarter interface {
	Start(context.Context, thread.StartCommand) (thread.StartResult, error)
}

type wakeReceiptLookup interface {
	Lookup(context.Context, receipt.Key) (receipt.Record, bool, error)
}

type threadTurnWakerConfig struct {
	Services       wakeServiceReader
	Bindings       wakeBindingQuerier
	PipelineReader wakePipelineReader
	Pipelines      wakePipelineApplier
	Tasks          threadEntityReader
	Threads        wakeThreadStarter
	Executions     threadExecutionReader
	Receipts       wakeReceiptLookup
	Authority      authorize.AuthorityReader
	IDs            threadFrameIDSource
}

// threadTurnWaker implements server-side mention-to-wake on durable human chat
// and prompt frames. Every mutating admission runs strictly under the human
// poster's own verified principal; non-human callers, non-chat/prompt frames,
// non-open threads, and busy threads never start a turn.
type threadTurnWaker struct {
	services       wakeServiceReader
	bindings       wakeBindingQuerier
	pipelineReader wakePipelineReader
	pipelines      wakePipelineApplier
	tasks          threadEntityReader
	threads        wakeThreadStarter
	executions     threadExecutionReader
	receipts       wakeReceiptLookup
	authority      authorize.AuthorityReader
	ids            threadFrameIDSource
}

var _ threadTurnWakeRunner = (*threadTurnWaker)(nil)

func newThreadTurnWaker(cfg threadTurnWakerConfig) (*threadTurnWaker, error) {
	switch {
	case cfg.Services == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires a service reader")
	case cfg.PipelineReader == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires a pipeline reader")
	case cfg.Pipelines == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires a pipeline applier")
	case cfg.Tasks == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires a thread reader")
	case cfg.Threads == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires a thread starter")
	case cfg.Executions == nil:
		return nil, fault.New(fault.InvalidInput, "thread turn waker requires an execution reader")
	}
	return &threadTurnWaker{
		services:       cfg.Services,
		bindings:       cfg.Bindings,
		pipelineReader: cfg.PipelineReader,
		pipelines:      cfg.Pipelines,
		tasks:          cfg.Tasks,
		threads:        cfg.Threads,
		executions:     cfg.Executions,
		receipts:       cfg.Receipts,
		authority:      cfg.Authority,
		ids:            cfg.IDs,
	}, nil
}

// Wake checks the mention-to-wake gate and, when eligible, ensures the
// deterministic turn pipeline and starts one turn execution under the human
// poster's own principal. It never fails the already-committed chat publish:
// RBAC refusals map to "denied", active-run conflicts map to "busy", and other
// non-fatal wake failures map to "error".
func (w *threadTurnWaker) Wake(ctx context.Context, input threadWakeInput) threadWakeResult {
	if w == nil {
		return threadWakeResult{}
	}
	// 1. Wake gate: only durable chat/prompt frames from a verified human on an
	// open thread mentioning at least one enabled project service. Mid-turn
	// control directives (steer/pause) never wake a fresh turn.
	if input.Frame.Kind != thread.KindChat && input.Frame.Kind != thread.KindPrompt {
		return threadWakeResult{}
	}
	if intent := strings.ToLower(strings.TrimSpace(input.Frame.Meta["intent"])); intent == "steer" || intent == "pause" {
		return threadWakeResult{}
	}
	if input.Principal.Kind != identity.KindHuman {
		return threadWakeResult{}
	}
	if input.Thread.State != thread.StateOpen {
		return threadWakeResult{}
	}
	candidates := thread.ParseServiceMentions(input.Frame.Mentions)
	if len(candidates) == 0 {
		return threadWakeResult{}
	}
	targetService, found, err := w.firstEnabledService(ctx, input.Scope, candidates)
	if err != nil {
		return classifyWakeError(err)
	}
	if !found {
		return threadWakeResult{}
	}

	// 2. Validate turn options from frame metadata.
	mode, err := thread.ParseTurnMode(input.Frame.Meta["mode"])
	if err != nil {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusError,
			WakeReason: conciseWakeReason(err),
		}
	}
	session, err := thread.ParseTurnSession(input.Frame.Meta["session"])
	if err != nil {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusError,
			WakeReason: conciseWakeReason(err),
		}
	}

	pipelineName, err := thread.TurnPipelineName(targetService)
	if err != nil {
		return classifyWakeError(err)
	}
	pipelineYAML, err := thread.BuildTurnPipelineYAML(targetService)
	if err != nil {
		return classifyWakeError(err)
	}

	// 3. Auto-resolve workspace inputs and deterministic wake idempotency key.
	inputs, wireInputs := w.buildTurnInputs(ctx, input.Principal, input.Scope, input.Thread, input.Frame, mode, session)
	frameID := input.Publish.ID
	if frameID == "" {
		frameID = input.Frame.ID
	}
	callerKey := "wake:" + frameID
	startContent, err := wakeStartReceiptContent(input.Thread.ID, frameID, targetService, pipelineName, wireInputs)
	if err != nil {
		return classifyWakeError(err)
	}

	// 4. Receipt-first idempotency replay so duplicate frame posts converge on
	// the original execution even while it is still running or after it finishes.
	if replayed, ok, replayErr := w.tryReplayStartReceipt(ctx, input.Principal, input.Scope, callerKey, startContent); replayErr != nil {
		return classifyWakeError(replayErr)
	} else if ok {
		return replayed
	}

	// 5. Busy gate: never start another turn while a nonterminal execution is active.
	busy, busyExec, err := w.isThreadBusy(ctx, input.Scope, input.Thread)
	if err != nil {
		return classifyWakeError(err)
	}
	if busy {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusBusy,
			WakeReason: fmt.Sprintf("execution %s is already active", busyExec),
		}
	}

	// 6. Governed admission under the caller's own principal.
	pipelineID, err := w.ensureTurnPipeline(ctx, input.Principal, input.Scope, pipelineName, pipelineYAML)
	if err != nil {
		return classifyWakeError(err)
	}

	completes := false
	startOnce := func(lifecycleVersion uint64) (thread.StartResult, error) {
		return w.threads.Start(ctx, thread.StartCommand{
			Actor:                    input.Principal,
			Scope:                    input.Scope,
			ThreadID:                 input.Thread.ID,
			ExpectedLifecycleVersion: lifecycleVersion,
			PipelineID:               pipelineID,
			Inputs:                   inputs,
			CompletesThread:          &completes,
			CallerKey:                callerKey,
			Content:                  startContent,
		})
	}

	started, err := startOnce(input.Thread.LifecycleVersion)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			return w.handleStartConflict(ctx, input.Principal, input.Scope, input.Thread.ID, callerKey, startContent, startOnce)
		}
		return classifyWakeError(err)
	}
	return threadWakeResult{
		TriggeredExecutionID: string(started.ExecutionID),
		WakeStatus:           thread.WakeStatusStarted,
	}
}

func (w *threadTurnWaker) firstEnabledService(
	ctx context.Context,
	scope tenancy.Scope,
	candidates []service.ServiceID,
) (service.ServiceID, bool, error) {
	for _, candidate := range candidates {
		svc, err := w.services.ReadService(ctx, service.ServiceReadRequest{
			Scope:     scope,
			ServiceID: candidate,
		})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
				continue
			}
			return "", false, err
		}
		if svc.Scope == scope && svc.Active() {
			return svc.ID, true, nil
		}
	}
	return "", false, nil
}

func (w *threadTurnWaker) isThreadBusy(
	ctx context.Context,
	scope tenancy.Scope,
	taskView thread.Thread,
) (bool, id.ExecutionID, error) {
	if taskView.CurrentExecution == "" {
		return false, "", nil
	}
	info, err := w.executions.ReadExecutionInfo(ctx, taskView.CurrentExecution)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return false, "", nil
		}
		return false, "", err
	}
	if info.Scope != scope {
		return false, "", nil
	}
	if !info.State.Terminal() {
		return true, taskView.CurrentExecution, nil
	}
	return false, "", nil
}

func (w *threadTurnWaker) buildTurnInputs(
	ctx context.Context,
	principal identity.Principal,
	scope tenancy.Scope,
	taskView thread.Thread,
	frame thread.Frame,
	mode string,
	session string,
) (map[id.InputKey]string, map[string]string) {
	repo := strings.TrimSpace(frame.Meta["repository"])
	if repo == "" {
		repo = strings.TrimSpace(taskView.Metadata["repository"])
	}
	if repo == "" {
		repo = w.resolveDefaultRepository(ctx, principal, scope)
	}
	baseRef := strings.TrimSpace(frame.Meta["base_ref"])
	if baseRef == "" {
		baseRef = strings.TrimSpace(taskView.Metadata["base_ref"])
	}

	inputs := map[id.InputKey]string{
		"mode":    mode,
		"session": session,
	}
	wireInputs := map[string]string{
		"mode":    mode,
		"session": session,
	}
	if repo != "" {
		inputs["repository"] = repo
		wireInputs["repository"] = repo
	}
	if baseRef != "" {
		inputs["base_ref"] = baseRef
		wireInputs["base_ref"] = baseRef
	}
	return inputs, wireInputs
}

func (w *threadTurnWaker) resolveDefaultRepository(
	ctx context.Context,
	principal identity.Principal,
	scope tenancy.Scope,
) string {
	if w.bindings == nil {
		return ""
	}
	var (
		candidates           []resource.Binding
		candidateIndex       = make(map[resource.ResourceID]int)
		excludedResources    = make(map[resource.ResourceID]bool)
		conflictingResources = make(map[resource.ResourceID]bool)
		projectMatchedIDs    = make(map[resource.ResourceID]bool)
		cursor               string
	)
	projectRepo := string(scope.ProjectID)
	for {
		page, err := w.bindings.QueryBindings(ctx, resource.QueryBindingsCommand{
			Actor:  principal,
			Scope:  scope,
			Cursor: cursor,
			Limit:  resource.MaxBindingPageSize,
		})
		if err != nil {
			return ""
		}
		for _, binding := range page.Bindings {
			if binding.Scope != scope || !isWakeGitResourceBinding(binding) {
				continue
			}
			if isWakeReservedAdminGitBinding(binding) {
				excludedResources[binding.ResourceID] = true
				continue
			}
			newRepo := wakeBindingRepositoryName(binding)
			if newRepo == projectRepo {
				projectMatchedIDs[binding.ResourceID] = true
			}
			if idx, seen := candidateIndex[binding.ResourceID]; seen {
				existingRepo := wakeBindingRepositoryName(candidates[idx])
				switch {
				case existingRepo == "" && newRepo != "":
					candidates[idx] = binding
				case existingRepo != "" && newRepo != "" && existingRepo != newRepo:
					conflictingResources[binding.ResourceID] = true
				}
				continue
			}
			candidateIndex[binding.ResourceID] = len(candidates)
			candidates = append(candidates, binding)
		}
		if page.NextCursor == "" || page.NextCursor == cursor || len(page.Bindings) == 0 {
			break
		}
		cursor = page.NextCursor
	}

	if len(excludedResources) > 0 {
		filtered := candidates[:0]
		for _, candidate := range candidates {
			if !excludedResources[candidate.ResourceID] {
				filtered = append(filtered, candidate)
			}
		}
		candidates = filtered
	}

	switch len(candidates) {
	case 0:
		return ""
	case 1:
		if conflictingResources[candidates[0].ResourceID] {
			return ""
		}
		return wakeBindingRepositoryValue(candidates[0])
	default:
		var (
			projectMatch resource.Binding
			matchCount   int
		)
		for _, candidate := range candidates {
			if projectMatchedIDs[candidate.ResourceID] {
				if conflictingResources[candidate.ResourceID] {
					return ""
				}
				projectMatch = candidate
				matchCount++
			}
		}
		if matchCount == 1 {
			return wakeBindingRepositoryValue(projectMatch)
		}
		return ""
	}
}

func (w *threadTurnWaker) ensureTurnPipeline(
	ctx context.Context,
	principal identity.Principal,
	scope tenancy.Scope,
	name string,
	yamlBytes []byte,
) (pipeline.PipelineID, error) {
	existing, err := w.pipelineReader.ByName(ctx, scope, name)
	if err == nil {
		if bytes.Equal(bytes.TrimSpace(existing.YAML), bytes.TrimSpace(yamlBytes)) {
			return existing.ID, nil
		}
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		return "", err
	}

	callerKey, err := w.newPipelineApplyKey()
	if err != nil {
		return "", err
	}
	content, err := wakePipelineApplyContent(name, yamlBytes)
	if err != nil {
		return "", err
	}
	applied, err := w.pipelines.Apply(ctx, pipeline.ApplyCommand{
		Actor:     principal,
		Scope:     scope,
		Name:      name,
		YAML:      append([]byte(nil), yamlBytes...),
		CallerKey: callerKey,
		Content:   content,
	})
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			if latest, readErr := w.pipelineReader.ByName(ctx, scope, name); readErr == nil &&
				bytes.Equal(bytes.TrimSpace(latest.YAML), bytes.TrimSpace(yamlBytes)) {
				return latest.ID, nil
			}
		}
		return "", err
	}
	return applied.PipelineID, nil
}

func (w *threadTurnWaker) handleStartConflict(
	ctx context.Context,
	principal identity.Principal,
	scope tenancy.Scope,
	threadID id.ThreadID,
	callerKey string,
	startContent receipt.Content,
	startOnce func(lifecycleVersion uint64) (thread.StartResult, error),
) threadWakeResult {
	if replayed, ok, replayErr := w.tryReplayStartReceipt(ctx, principal, scope, callerKey, startContent); replayErr != nil {
		return classifyWakeError(replayErr)
	} else if ok {
		return replayed
	}

	fresh, err := w.tasks.Get(ctx, scope, threadID)
	if err != nil {
		return classifyWakeError(err)
	}
	if fresh.Scope != scope {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusError,
			WakeReason: "thread is not present in this scope",
		}
	}
	if fresh.State != thread.StateOpen {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusBusy,
			WakeReason: fmt.Sprintf("thread is %s", fresh.State),
		}
	}
	busy, busyExec, err := w.isThreadBusy(ctx, scope, fresh)
	if err != nil {
		return classifyWakeError(err)
	}
	if busy {
		return threadWakeResult{
			WakeStatus: thread.WakeStatusBusy,
			WakeReason: fmt.Sprintf("execution %s is already active", busyExec),
		}
	}

	started, retryErr := startOnce(fresh.LifecycleVersion)
	if retryErr != nil {
		if class, ok := fault.ClassOf(retryErr); ok && class == fault.VersionConflict {
			if replayed, ok, replayErr := w.tryReplayStartReceipt(ctx, principal, scope, callerKey, startContent); replayErr == nil && ok {
				return replayed
			}
			return threadWakeResult{
				WakeStatus: thread.WakeStatusBusy,
				WakeReason: conciseWakeReason(retryErr),
			}
		}
		return classifyWakeError(retryErr)
	}
	return threadWakeResult{
		TriggeredExecutionID: string(started.ExecutionID),
		WakeStatus:           thread.WakeStatusStarted,
	}
}

func (w *threadTurnWaker) tryReplayStartReceipt(
	ctx context.Context,
	principal identity.Principal,
	scope tenancy.Scope,
	callerKey string,
	content receipt.Content,
) (threadWakeResult, bool, error) {
	if w.receipts == nil {
		return threadWakeResult{}, false, nil
	}
	key := receipt.Key{
		TenantID:    scope.TenantID,
		ProjectID:   scope.ProjectID,
		PrincipalID: principal.ID,
		Operation:   "thread.start",
		CallerKey:   callerKey,
	}
	record, found, err := w.receipts.Lookup(ctx, key)
	if err != nil || !found {
		return threadWakeResult{}, false, err
	}
	if err := w.confirmReplayAuthority(ctx, principal, scope); err != nil {
		return threadWakeResult{}, false, err
	}
	fingerprint, err := receipt.Fingerprint(content)
	if err != nil {
		return threadWakeResult{}, false, err
	}
	outcome, err := receipt.Match(&record, receipt.Record{Key: key, ContentHash: fingerprint})
	if err != nil {
		return threadWakeResult{}, false, err
	}
	if outcome != receipt.OutcomeReplay {
		return threadWakeResult{}, false, fault.New(fault.InternalFailure, "wake receipt identity mismatch")
	}
	var committed thread.StartResult
	if len(record.Result) > 0 {
		if err := json.Unmarshal(record.Result, &committed); err != nil {
			return threadWakeResult{}, false, fault.Wrap(fault.InternalFailure, "replayed wake receipt is malformed", err)
		}
	}
	execID := committed.ExecutionID
	if execID == "" {
		execID = record.ExecutionID
	}
	if execID == "" {
		return threadWakeResult{}, false, fault.New(fault.InternalFailure, "replayed wake receipt has no execution id")
	}
	return threadWakeResult{
		TriggeredExecutionID: string(execID),
		WakeStatus:           thread.WakeStatusStarted,
	}, true, nil
}

func (w *threadTurnWaker) confirmReplayAuthority(ctx context.Context, principal identity.Principal, scope tenancy.Scope) error {
	matrix := authorize.NewMatrix()
	ops := []authorize.OperationName{"thread.start", "thread.select_pipeline"}
	var reads []authorize.AuthorityRead
	for _, opName := range ops {
		decision, err := matrix.Authorize(ctx, principal, opName, scope)
		if err != nil {
			return err
		}
		if decision != authorize.DecisionAllow {
			return fault.New(fault.Forbidden, authorize.DenialMessage(principal, opName, scope))
		}
		if w.authority != nil {
			op, ok := authorize.LookupOperation(opName)
			if !ok {
				return fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", opName))
			}
			reads = append(reads, authorize.AuthorityRead{
				Operation:   opName,
				Required:    op.RequiresForScope(scope),
				Check:       authorize.CheckMembership,
				Scope:       scope,
				PrincipalID: principal.ID,
			})
		}
	}
	if len(reads) > 0 {
		facts, err := w.authority.Read(ctx, reads)
		if err != nil {
			return err
		}
		if err := authorize.Confirm(reads, facts); err != nil {
			return err
		}
	}
	return nil
}

func (w *threadTurnWaker) newPipelineApplyKey() (string, error) {
	if w.ids != nil {
		if evID, err := w.ids.NewEventID(); err == nil && evID != "" {
			return "wake-pipeline:" + string(evID), nil
		}
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fault.Wrap(fault.InternalFailure, "failed to allocate wake pipeline key", err)
	}
	return "wake-pipeline:" + hex.EncodeToString(raw[:]), nil
}

func wakePipelineApplyContent(name string, yamlBytes []byte) (receipt.Content, error) {
	encoded, err := json.Marshal(struct {
		Name string `json:"name"`
		YAML []byte `json:"yaml"`
	}{Name: name, YAML: yamlBytes})
	if err != nil {
		return receipt.Content{}, fault.Wrap(fault.InternalFailure, "failed to encode wake pipeline apply content", err)
	}
	return receipt.Content{MediaType: api.MediaType, Bytes: encoded}, nil
}

func wakeStartReceiptContent(
	threadID id.ThreadID,
	frameID string,
	serviceID service.ServiceID,
	pipelineName string,
	inputs map[string]string,
) (receipt.Content, error) {
	encoded, err := json.Marshal(struct {
		ThreadID        string            `json:"thread_id"`
		FrameID         string            `json:"frame_id"`
		ServiceID       string            `json:"service_id"`
		PipelineName    string            `json:"pipeline_name"`
		Inputs          map[string]string `json:"inputs,omitempty"`
		CompletesThread bool              `json:"completes_thread"`
	}{
		ThreadID:        string(threadID),
		FrameID:         frameID,
		ServiceID:       string(serviceID),
		PipelineName:    pipelineName,
		Inputs:          inputs,
		CompletesThread: false,
	})
	if err != nil {
		return receipt.Content{}, fault.Wrap(fault.InternalFailure, "failed to encode wake start content", err)
	}
	return receipt.Content{MediaType: api.MediaType, Bytes: encoded}, nil
}

func classifyWakeError(err error) threadWakeResult {
	if class, ok := fault.ClassOf(err); ok {
		switch class {
		case fault.Forbidden:
			return threadWakeResult{
				WakeStatus: thread.WakeStatusDenied,
				WakeReason: conciseWakeReason(err),
			}
		case fault.VersionConflict:
			return threadWakeResult{
				WakeStatus: thread.WakeStatusBusy,
				WakeReason: conciseWakeReason(err),
			}
		}
	}
	return threadWakeResult{
		WakeStatus: thread.WakeStatusError,
		WakeReason: conciseWakeReason(err),
	}
}

func conciseWakeReason(err error) string {
	if err == nil {
		return ""
	}
	if msg, ok := fault.MessageOf(err); ok {
		if trimmed := strings.TrimSpace(msg); trimmed != "" {
			return trimmed
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return "wake canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "wake timed out"
	default:
		return "turn wake failed"
	}
}

func wakeBindingRepositoryName(binding resource.Binding) string {
	metaRepo := strings.TrimSuffix(strings.TrimSpace(binding.Metadata["repository"]), ".git")
	if metaRepo != "" {
		return metaRepo
	}
	if binding.ResourceID == wakeGitAdminResourceID {
		return wakeGitAdminRepositoryName
	}
	return ""
}

func wakeBindingRepositoryValue(binding resource.Binding) string {
	if name := wakeBindingRepositoryName(binding); name != "" {
		return name
	}
	return string(binding.ResourceID)
}

func isWakeReservedAdminGitBinding(binding resource.Binding) bool {
	if binding.ResourceID == wakeGitAdminResourceID {
		return true
	}
	repoLower := strings.ToLower(strings.TrimLeft(strings.TrimSpace(binding.Metadata["repository"]), "/"))
	repoTrimmed := strings.TrimSuffix(repoLower, ".git")
	return repoTrimmed == wakeGitAdminRepositoryName ||
		strings.HasPrefix(repoLower, wakeGitAdminRepositoryName+"/") ||
		strings.HasPrefix(repoLower, wakeGitAdminRepositoryName+".git/")
}

func isWakeGitResourceBinding(binding resource.Binding) bool {
	if strings.EqualFold(strings.TrimSpace(binding.Metadata["kind"]), "git") {
		return true
	}
	if slices.Contains(binding.Operations, resource.OperationGitRefUpdate) ||
		slices.Contains(binding.Operations, resource.OperationGitRead) {
		return true
	}
	return slices.Contains(binding.ReportableEvents, wakeGitRefUpdatedEvent)
}
