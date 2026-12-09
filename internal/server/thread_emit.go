package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/task"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultThreadEmitterWorkers   = 2
	defaultThreadEmitterQueueSize = 512
	defaultThreadEmitTimeout      = 10 * time.Second
)

// threadEmitterConfig supplies the dependencies for the asynchronous post-commit
// system thread frame emitter.
type threadEmitterConfig struct {
	Bus        thread.ThreadBus
	Settler    *threadSettler
	Executions threadExecutionReader
	Actions    threadActionReader
	Clock      Clock
	Logger     *slog.Logger
	Workers    int
	QueueSize  int
}

type threadEmitItem struct {
	scope    tenancy.Scope
	envelope event.Envelope
}

// threadEmitter observes committed domain and kernel event envelopes
// asynchronously, triggering thread settlement on task completion/cancellation
// and emitting deterministic system CI/Decision frames into the bound task's
// thread room. It never blocks callers and degrades gracefully if the thread
// bus / NATS is unavailable.
type threadEmitter struct {
	bus        thread.ThreadBus
	settler    *threadSettler
	executions threadExecutionReader
	actions    threadActionReader
	clock      Clock
	logger     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.RWMutex
	closed bool
	queue  chan threadEmitItem

	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newThreadEmitter(cfg threadEmitterConfig) (*threadEmitter, error) {
	if cfg.Bus == nil {
		return nil, fault.New(fault.InvalidInput, "thread emitter requires a thread bus")
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultThreadEmitterWorkers
	}
	queueSize := cfg.QueueSize
	if queueSize <= 0 {
		queueSize = defaultThreadEmitterQueueSize
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	ctx, cancel := context.WithCancel(context.Background())
	emitter := &threadEmitter{
		bus:        cfg.Bus,
		settler:    cfg.Settler,
		executions: cfg.Executions,
		actions:    cfg.Actions,
		clock:      cfg.Clock,
		logger:     logger,
		ctx:        ctx,
		cancel:     cancel,
		queue:      make(chan threadEmitItem, queueSize),
	}
	for range workers {
		emitter.wg.Add(1)
		go emitter.worker()
	}
	return emitter, nil
}

// ObserveEvents enqueues relevant post-commit event envelopes for asynchronous
// thread room processing. It never blocks the caller if the queue is full or
// the emitter is closed.
func (e *threadEmitter) ObserveEvents(scope tenancy.Scope, envelopes []event.Envelope) {
	if e == nil || len(envelopes) == 0 {
		return
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return
	}

	for _, env := range envelopes {
		if !isThreadRelevantEvent(env.Type) {
			continue
		}
		target := env.Scope
		if target == (tenancy.Scope{}) {
			target = scope
		}
		if !target.ProjectScoped() || target.Validate() != nil {
			continue
		}
		cloned := env
		if len(env.Data) > 0 {
			cloned.Data = append([]byte(nil), env.Data...)
		}
		select {
		case e.queue <- threadEmitItem{scope: target, envelope: cloned}:
		default:
			e.logger.Warn("thread emitter queue full; dropping event",
				"event_id", string(env.ID),
				"event_type", string(env.Type),
				"tenant_id", string(target.TenantID),
				"project_id", string(target.ProjectID))
		}
	}
}

// Close stops accepting new events, drains buffered work (or aborts if ctx
// expires), and waits for all worker goroutines to exit cleanly. It is
// idempotent.
func (e *threadEmitter) Close(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.closeOnce.Do(func() {
		e.mu.Lock()
		e.closed = true
		close(e.queue)
		e.mu.Unlock()
	})

	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		e.cancel()
		close(done)
	}()

	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		e.cancel()
		<-done
		return ctx.Err()
	}
}

func (e *threadEmitter) worker() {
	defer e.wg.Done()
	for item := range e.queue {
		if e.ctx.Err() != nil {
			return
		}
		runCtx, cancel := context.WithTimeout(e.ctx, defaultThreadEmitTimeout)
		e.handleEvent(runCtx, item.scope, item.envelope)
		cancel()
	}
}

func (e *threadEmitter) handleEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	switch env.Type {
	case event.TypeTaskCompleted:
		if e.settler == nil {
			return
		}
		taskID, err := id.ParseTaskID(env.SubjectID)
		if err != nil {
			return
		}
		e.settler.Trigger(scope, taskID, task.StateDone)

	case event.TypeTaskCancelled:
		if e.settler == nil {
			return
		}
		taskID, err := id.ParseTaskID(env.SubjectID)
		if err != nil {
			return
		}
		e.settler.Trigger(scope, taskID, task.StateCancelled)

	case event.TypeExecutionStarted,
		event.TypeExecutionSucceeded,
		event.TypeExecutionFailed,
		event.TypeExecutionCancelled:
		e.emitExecutionEvent(ctx, scope, env)

	case event.TypeActionTransition:
		e.emitActionTransitionEvent(ctx, scope, env)

	case event.TypeRequestResolved:
		e.emitRequestResolvedEvent(ctx, scope, env)
	}
}

type emitterEventPayload struct {
	TaskID        string         `json:"task_id,omitempty"`
	ExecutionID   string         `json:"execution_id,omitempty"`
	ActionID      string         `json:"action_id,omitempty"`
	Kind          string         `json:"kind,omitempty"`
	PreviousState string         `json:"previous_state,omitempty"`
	State         string         `json:"state,omitempty"`
	FailureKind   string         `json:"failure_kind,omitempty"`
	Reason        string         `json:"reason,omitempty"`
	Decision      string         `json:"decision,omitempty"`
	Outcome       string         `json:"outcome,omitempty"`
	Verdict       string         `json:"verdict,omitempty"`
	DecisionID    string         `json:"decision_id,omitempty"`
	Actor         string         `json:"actor,omitempty"`
	Note          string         `json:"note,omitempty"`
	Refs          []string       `json:"refs,omitempty"`
	Artifacts     []string       `json:"artifacts,omitempty"`
	Outputs       map[string]any `json:"outputs,omitempty"`
	Response      map[string]any `json:"response,omitempty"`
}

func parseEmitterPayload(raw []byte) emitterEventPayload {
	if len(raw) == 0 {
		return emitterEventPayload{}
	}
	var payload emitterEventPayload
	_ = json.Unmarshal(raw, &payload)
	return payload
}

func (e *threadEmitter) emitExecutionEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	payload := parseEmitterPayload(env.Data)
	execID := payload.ExecutionID
	if execID == "" {
		execID = env.SubjectID
	}
	taskID := e.resolveTaskID(ctx, scope, payload.TaskID, execID)
	if taskID == "" {
		return
	}

	state := payload.State
	if state == "" {
		state = defaultStateForExecutionEvent(env.Type)
	}
	meta := make(map[string]string, 6)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "execution_id", execID)
	setThreadMeta(meta, "state", state)
	setThreadMeta(meta, "previous_state", payload.PreviousState)
	setThreadMeta(meta, "failure_kind", payload.FailureKind)
	setThreadMeta(meta, "reason", payload.Reason)

	body := formatExecutionBody(execID, state, payload.FailureKind, payload.Reason)
	refs := extractThreadRefs(payload)

	e.publishSystemFrame(ctx, scope, taskID, env, thread.KindCI, body, refs, meta)
}

func (e *threadEmitter) emitActionTransitionEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	payload := parseEmitterPayload(env.Data)
	actionID := payload.ActionID
	execID := payload.ExecutionID

	// Action transitions projected by the engine put ActionID in SubjectID,
	// whereas execution.Service.StageOutputs puts ExecutionID in SubjectID.
	if execID == "" {
		candidateAction := actionID
		if candidateAction == "" {
			candidateAction = env.SubjectID
		}
		if e.actions != nil && candidateAction != "" {
			if parsedAction, err := id.ParseActionID(candidateAction); err == nil {
				if resolvedExec, err := e.actions.ReadActionExecutionID(ctx, parsedAction); err == nil && resolvedExec != "" {
					execID = string(resolvedExec)
					if actionID == "" {
						actionID = candidateAction
					}
				}
			}
		}
	}
	if execID == "" && env.SubjectID != "" {
		execID = env.SubjectID
	}

	taskID := e.resolveTaskID(ctx, scope, payload.TaskID, execID)
	if taskID == "" {
		return
	}

	meta := make(map[string]string, 6)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "execution_id", execID)
	setThreadMeta(meta, "action_id", actionID)
	setThreadMeta(meta, "kind", payload.Kind)
	setThreadMeta(meta, "previous_state", payload.PreviousState)
	setThreadMeta(meta, "state", payload.State)

	body := formatActionBody(actionID, execID, payload.State)
	refs := extractThreadRefs(payload)

	e.publishSystemFrame(ctx, scope, taskID, env, thread.KindCI, body, refs, meta)
}

func (e *threadEmitter) emitRequestResolvedEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	payload := parseEmitterPayload(env.Data)
	execID := payload.ExecutionID
	if execID == "" {
		execID = env.SubjectID
	}
	taskID := e.resolveTaskID(ctx, scope, payload.TaskID, execID)
	if taskID == "" {
		return
	}

	outcome := payload.Decision
	if outcome == "" {
		outcome = payload.Outcome
	}
	if outcome == "" {
		outcome = payload.Verdict
	}
	verdict := payload.Verdict
	if verdict == "" {
		verdict = outcome
	}

	meta := make(map[string]string, 7)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "execution_id", execID)
	setThreadMeta(meta, "action_id", payload.ActionID)
	setThreadMeta(meta, "outcome", outcome)
	setThreadMeta(meta, "verdict", verdict)
	setThreadMeta(meta, "decision_id", payload.DecisionID)
	setThreadMeta(meta, "actor", payload.Actor)

	body := formatRequestResolvedBody(payload.ActionID, outcome, payload.Actor)
	refs := extractThreadRefs(payload)

	e.publishSystemFrame(ctx, scope, taskID, env, thread.KindDecision, body, refs, meta)
}

func (e *threadEmitter) resolveTaskID(ctx context.Context, scope tenancy.Scope, payloadTaskID, execID string) id.TaskID {
	if payloadTaskID != "" {
		if parsed, err := id.ParseTaskID(payloadTaskID); err == nil {
			return parsed
		}
	}
	if e.executions == nil || execID == "" {
		return ""
	}
	parsedExec, err := id.ParseExecutionID(execID)
	if err != nil {
		return ""
	}
	info, err := e.executions.ReadExecutionInfo(ctx, parsedExec)
	if err != nil || info.Scope != scope || info.TaskID == "" {
		return ""
	}
	if parsed, err := id.ParseTaskID(string(info.TaskID)); err == nil {
		return parsed
	}
	return ""
}

func (e *threadEmitter) publishSystemFrame(
	ctx context.Context,
	scope tenancy.Scope,
	taskID id.TaskID,
	env event.Envelope,
	kind thread.Kind,
	body string,
	refs []string,
	meta map[string]string,
) {
	ts := env.At.UTC()
	if ts.IsZero() {
		if e.clock != nil {
			ts = e.clock.Now().UTC()
		} else {
			ts = time.Now().UTC()
		}
	}
	room := thread.Room{Scope: scope, TaskID: taskID}
	frame := thread.Frame{
		ID:     emitterEventFrameID(env.ID),
		TS:     ts,
		Kind:   kind,
		Author: thread.SystemAuthor,
		Body:   truncateThreadUTF8(sanitizeThreadText(body), thread.MaxBodyBytes),
		Refs:   refs,
		Meta:   meta,
	}
	if _, err := e.bus.PublishFrame(ctx, room, frame); err != nil {
		e.logger.Warn("thread system frame publish failed",
			"event_id", string(env.ID),
			"event_type", string(env.Type),
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"task_id", string(taskID),
			"error", err)
	}
}

func isThreadRelevantEvent(t event.Type) bool {
	switch t {
	case event.TypeTaskCompleted,
		event.TypeTaskCancelled,
		event.TypeExecutionStarted,
		event.TypeExecutionSucceeded,
		event.TypeExecutionFailed,
		event.TypeExecutionCancelled,
		event.TypeActionTransition,
		event.TypeRequestResolved:
		return true
	default:
		return false
	}
}

func emitterEventFrameID(eventID id.EventID) string {
	candidate := "evt-" + string(eventID)
	if len(candidate) <= thread.MaxIDBytes && eventID != "" {
		return candidate
	}
	sum := sha256.Sum256([]byte("evt:" + string(eventID)))
	return "evt-" + hex.EncodeToString(sum[:24])
}

func defaultStateForExecutionEvent(t event.Type) string {
	switch t {
	case event.TypeExecutionStarted:
		return "running"
	case event.TypeExecutionSucceeded:
		return "succeeded"
	case event.TypeExecutionFailed:
		return "failed"
	case event.TypeExecutionCancelled:
		return "cancelled"
	default:
		return ""
	}
}

func formatExecutionBody(execID, state, failureKind, reason string) string {
	switch {
	case state == "failed" && failureKind != "" && reason != "":
		return fmt.Sprintf("Execution %s failed (%s: %s)", execID, failureKind, reason)
	case state == "failed" && failureKind != "":
		return fmt.Sprintf("Execution %s failed (%s)", execID, failureKind)
	case state != "":
		return fmt.Sprintf("Execution %s %s", execID, state)
	default:
		return fmt.Sprintf("Execution %s updated", execID)
	}
}

func formatActionBody(actionID, execID, state string) string {
	label := actionID
	if label == "" {
		label = execID
	}
	if state != "" {
		return fmt.Sprintf("Action %s transitioned to %s", label, state)
	}
	return fmt.Sprintf("Action %s updated", label)
}

func formatRequestResolvedBody(actionID, outcome, actor string) string {
	target := "Request"
	if actionID != "" {
		target = "Request " + actionID
	}
	if outcome == "" {
		outcome = "resolved"
	} else {
		outcome = "resolved: " + outcome
	}
	if actor != "" {
		return fmt.Sprintf("%s %s by %s", target, outcome, actor)
	}
	return fmt.Sprintf("%s %s", target, outcome)
}

func setThreadMeta(meta map[string]string, key, value string) {
	if value == "" || len(meta) >= thread.MaxMetaEntries {
		return
	}
	value = sanitizeThreadText(value)
	if value == "" {
		return
	}
	meta[key] = truncateThreadUTF8(value, thread.MaxMetaValueBytes)
}

func extractThreadRefs(payload emitterEventPayload) []string {
	var (
		refs []string
		seen = make(map[string]struct{})
	)
	addRef := func(raw string) {
		if len(refs) >= thread.MaxRefs {
			return
		}
		normalized := normalizeThreadRef(raw)
		if normalized == "" || len(normalized) > thread.MaxRefBytes {
			return
		}
		if _, dup := seen[normalized]; dup {
			return
		}
		seen[normalized] = struct{}{}
		refs = append(refs, normalized)
	}

	for _, ref := range payload.Refs {
		addRef(ref)
	}
	for _, art := range payload.Artifacts {
		addRef(art)
	}
	collectMapRefs(payload.Outputs, addRef)
	collectMapRefs(payload.Response, addRef)
	return refs
}

func collectMapRefs(values map[string]any, add func(string)) {
	if len(values) == 0 {
		return
	}
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		switch typed := values[key].(type) {
		case string:
			if isStructuredThreadRef(typed) {
				add(typed)
			}
		case []any:
			for _, item := range typed {
				if text, ok := item.(string); ok && isStructuredThreadRef(text) {
					add(text)
				}
			}
		}
	}
}

func isStructuredThreadRef(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	return api.ValidKVKey(trimmed) ||
		strings.HasPrefix(trimmed, api.ThreadKVURIPrefix) ||
		strings.HasPrefix(trimmed, "commit:") ||
		strings.HasPrefix(trimmed, "artifact:") ||
		strings.HasPrefix(trimmed, "git://")
}

func normalizeThreadRef(raw string) string {
	trimmed := sanitizeThreadText(strings.TrimSpace(raw))
	if trimmed == "" {
		return ""
	}
	if uri, ok := api.KVURIForKey(trimmed); ok {
		return uri
	}
	return trimmed
}

func sanitizeThreadText(value string) string {
	if value == "" {
		return ""
	}
	value = strings.ReplaceAll(value, "\x00", "")
	if !utf8.ValidString(value) {
		value = strings.ToValidUTF8(value, "")
	}
	return value
}

func truncateThreadUTF8(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	if maxBytes <= 0 {
		return ""
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(value[end]) {
		end--
	}
	return value[:end]
}
