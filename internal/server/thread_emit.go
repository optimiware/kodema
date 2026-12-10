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
	"github.com/optimiware/kodema/internal/control/identity"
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
	comment  *threadEmitComment
}

type threadEmitComment struct {
	threadID       id.ThreadID
	contentVersion uint64
	principal      identity.Principal
	body           string
	refs           []string
	at             time.Time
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

// EmitThreadComment enqueues a committed thread.comment for asynchronous projection
// into the task's live thread room as a durable chat frame with authoritative
// author and normalized KV URI refs. It never blocks callers and degrades
// gracefully if NATS/ThreadBus is unavailable.
func (e *threadEmitter) EmitThreadComment(
	scope tenancy.Scope,
	threadID id.ThreadID,
	contentVersion uint64,
	principal identity.Principal,
	body string,
	refs []string,
) {
	if e == nil || !scope.ProjectScoped() || scope.Validate() != nil || threadID == "" || strings.TrimSpace(body) == "" {
		return
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return
	}
	var at time.Time
	if e.clock != nil {
		at = e.clock.Now().UTC()
	} else {
		at = time.Now().UTC()
	}
	comment := &threadEmitComment{
		threadID:       threadID,
		contentVersion: contentVersion,
		principal:      principal,
		body:           body,
		refs:           append([]string(nil), refs...),
		at:             at,
	}
	select {
	case e.queue <- threadEmitItem{scope: scope, comment: comment}:
	default:
		e.logger.Warn("thread emitter queue full; dropping task comment projection",
			"thread_id", string(threadID),
			"content_version", contentVersion,
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID))
	}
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
		if item.comment != nil {
			e.handleComment(runCtx, item.scope, *item.comment)
		} else {
			e.handleEvent(runCtx, item.scope, item.envelope)
		}
		cancel()
	}
}

func (e *threadEmitter) handleComment(ctx context.Context, scope tenancy.Scope, comment threadEmitComment) {
	parsedThreadID, err := id.ParseThreadID(string(comment.threadID))
	if err != nil {
		return
	}
	author, err := thread.FormatAuthor(comment.principal)
	if err != nil {
		author = thread.SystemAuthor
	}
	refs := normalizeEmitterRefs(comment.refs)
	meta := map[string]string{
		"event": "thread.comment",
	}
	frameID := fmt.Sprintf("comment-%s-v%d", parsedThreadID, comment.contentVersion)
	if len(frameID) > thread.MaxIDBytes {
		sum := sha256.Sum256([]byte(frameID))
		frameID = "comment-" + hex.EncodeToString(sum[:24])
	}
	room := thread.Room{Scope: scope, ThreadID: parsedThreadID}
	frame := thread.Frame{
		ID:     frameID,
		TS:     comment.at.UTC(),
		Kind:   thread.KindChat,
		Author: author,
		Body:   truncateThreadUTF8(sanitizeThreadText(comment.body), thread.MaxBodyBytes),
		Refs:   refs,
		Meta:   meta,
	}
	if _, err := e.bus.PublishFrame(ctx, room, frame); err != nil {
		e.logger.Warn("thread comment frame publish failed",
			"thread_id", string(parsedThreadID),
			"content_version", comment.contentVersion,
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"error", err)
	}
}

func (e *threadEmitter) handleEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	switch env.Type {
	case event.TypeThreadQuestion:
		e.emitThreadQuestionEvent(ctx, scope, env)

	case event.TypeThreadReply:
		e.emitTaskReplyEvent(ctx, scope, env)

	case event.TypeThreadCompleted:
		if e.settler == nil {
			return
		}
		threadID, err := id.ParseThreadID(env.SubjectID)
		if err != nil {
			return
		}
		e.settler.Trigger(scope, threadID, thread.StateDone)

	case event.TypeThreadCancelled:
		if e.settler == nil {
			return
		}
		threadID, err := id.ParseThreadID(env.SubjectID)
		if err != nil {
			return
		}
		e.settler.Trigger(scope, threadID, thread.StateCancelled)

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
	ThreadID      string                 `json:"thread_id,omitempty"`
	ExecutionID   string                 `json:"execution_id,omitempty"`
	ActionID      string                 `json:"action_id,omitempty"`
	QuestionID    string                 `json:"question_id,omitempty"`
	Question      string                 `json:"question,omitempty"`
	Assignment    string                 `json:"assignment,omitempty"`
	Answer        string                 `json:"answer,omitempty"`
	Kind          string                 `json:"kind,omitempty"`
	PreviousState string                 `json:"previous_state,omitempty"`
	State         string                 `json:"state,omitempty"`
	FailureKind   string                 `json:"failure_kind,omitempty"`
	Reason        string                 `json:"reason,omitempty"`
	Decision      string                 `json:"decision,omitempty"`
	Outcome       string                 `json:"outcome,omitempty"`
	Verdict       string                 `json:"verdict,omitempty"`
	DecisionID    string                 `json:"decision_id,omitempty"`
	Actor         string                 `json:"actor,omitempty"`
	ActorKind     identity.PrincipalKind `json:"actor_kind,omitempty"`
	Note          string                 `json:"note,omitempty"`
	Refs          []string               `json:"refs,omitempty"`
	References    []string               `json:"references,omitempty"`
	Artifacts     []string               `json:"artifacts,omitempty"`
	Outputs       map[string]any         `json:"outputs,omitempty"`
	Response      map[string]any         `json:"response,omitempty"`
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
	threadID := e.resolveThreadID(ctx, scope, payload.ThreadID, execID)
	if threadID == "" {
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

	e.publishSystemFrame(ctx, scope, threadID, env, thread.KindCI, body, refs, meta)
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

	threadID := e.resolveThreadID(ctx, scope, payload.ThreadID, execID)
	if threadID == "" {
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

	e.publishSystemFrame(ctx, scope, threadID, env, thread.KindCI, body, refs, meta)
}

func (e *threadEmitter) emitRequestResolvedEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	payload := parseEmitterPayload(env.Data)
	execID := payload.ExecutionID
	if execID == "" {
		execID = env.SubjectID
	}
	threadID := e.resolveThreadID(ctx, scope, payload.ThreadID, execID)
	if threadID == "" {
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

	meta := make(map[string]string, 8)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "execution_id", execID)
	setThreadMeta(meta, "action_id", payload.ActionID)
	setThreadMeta(meta, "outcome", outcome)
	setThreadMeta(meta, "verdict", verdict)
	setThreadMeta(meta, "decision_id", payload.DecisionID)
	setThreadMeta(meta, "actor", payload.Actor)
	setThreadMeta(meta, "note", payload.Note)

	body := formatRequestResolvedBody(payload.ActionID, outcome, payload.Actor, payload.Note)
	refs := extractThreadRefs(payload)
	author := formatEmitterAuthor(payload.ActorKind, id.PrincipalID(payload.Actor))

	e.publishAuthoredFrame(ctx, scope, threadID, env, thread.KindDecision, author, nil, body, refs, meta)
}

func (e *threadEmitter) emitThreadQuestionEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	threadID, err := id.ParseThreadID(env.SubjectID)
	if err != nil {
		return
	}
	payload := parseEmitterPayload(env.Data)
	body := strings.TrimSpace(payload.Question)
	if body == "" {
		body = "Waiting for reply"
	}
	meta := make(map[string]string, 4)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "question_id", payload.QuestionID)
	setThreadMeta(meta, "assignment", payload.Assignment)
	var mentions []string
	if strings.TrimSpace(payload.Assignment) != "" {
		mentions = []string{strings.TrimSpace(payload.Assignment)}
	}
	refs := normalizeEmitterRefs(payload.References)
	author := formatEmitterAuthor(payload.ActorKind, env.Source.PrincipalID)
	e.publishAuthoredFrame(ctx, scope, threadID, env, thread.KindChat, author, mentions, body, refs, meta)
}

func (e *threadEmitter) emitTaskReplyEvent(ctx context.Context, scope tenancy.Scope, env event.Envelope) {
	threadID, err := id.ParseThreadID(env.SubjectID)
	if err != nil {
		return
	}
	payload := parseEmitterPayload(env.Data)
	body := strings.TrimSpace(payload.Answer)
	if body == "" {
		body = "Replied to question"
	}
	meta := make(map[string]string, 4)
	setThreadMeta(meta, "event", string(env.Type))
	setThreadMeta(meta, "question_id", payload.QuestionID)
	setThreadMeta(meta, "execution_id", payload.ExecutionID)
	author := formatEmitterAuthor(payload.ActorKind, env.Source.PrincipalID)
	e.publishAuthoredFrame(ctx, scope, threadID, env, thread.KindChat, author, nil, body, nil, meta)
}

func formatEmitterAuthor(kind identity.PrincipalKind, principalID id.PrincipalID) string {
	if principalID == "" {
		return thread.SystemAuthor
	}
	var author string
	switch kind {
	case identity.KindHuman:
		author = "human/" + string(principalID)
	case identity.KindService:
		author = "service/" + string(principalID)
	case identity.KindExecution:
		author = "execution/" + string(principalID)
	default:
		return thread.SystemAuthor
	}
	if len(author) > thread.MaxAuthorBytes {
		return thread.SystemAuthor
	}
	return author
}

func normalizeEmitterRefs(rawRefs []string) []string {
	if len(rawRefs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(rawRefs))
	out := make([]string, 0, len(rawRefs))
	for _, raw := range rawRefs {
		if len(out) >= thread.MaxRefs {
			break
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, api.ThreadArchiveRefPrefix) {
			continue
		}
		normalized := api.NormalizeKVURI(trimmed)
		if len(normalized) > thread.MaxRefBytes {
			continue
		}
		if _, dup := seen[normalized]; dup {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out
}

func (e *threadEmitter) resolveThreadID(ctx context.Context, scope tenancy.Scope, payloadThreadID, execID string) id.ThreadID {
	if payloadThreadID != "" {
		if parsed, err := id.ParseThreadID(payloadThreadID); err == nil {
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
	if err != nil || info.Scope != scope || info.ThreadID == "" {
		return ""
	}
	if parsed, err := id.ParseThreadID(string(info.ThreadID)); err == nil {
		return parsed
	}
	return ""
}

func (e *threadEmitter) publishSystemFrame(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	env event.Envelope,
	kind thread.Kind,
	body string,
	refs []string,
	meta map[string]string,
) {
	e.publishAuthoredFrame(ctx, scope, threadID, env, kind, thread.SystemAuthor, nil, body, refs, meta)
}

func (e *threadEmitter) publishAuthoredFrame(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	env event.Envelope,
	kind thread.Kind,
	author string,
	mentions []string,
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
	if author == "" {
		author = thread.SystemAuthor
	}
	room := thread.Room{Scope: scope, ThreadID: threadID}
	frame := thread.Frame{
		ID:       emitterEventFrameID(env.ID),
		TS:       ts,
		Kind:     kind,
		Author:   author,
		Mentions: mentions,
		Body:     truncateThreadUTF8(sanitizeThreadText(body), thread.MaxBodyBytes),
		Refs:     refs,
		Meta:     meta,
	}
	if _, err := e.bus.PublishFrame(ctx, room, frame); err != nil {
		e.logger.Warn("thread system frame publish failed",
			"event_id", string(env.ID),
			"event_type", string(env.Type),
			"tenant_id", string(scope.TenantID),
			"project_id", string(scope.ProjectID),
			"thread_id", string(threadID),
			"error", err)
	}
}

func isThreadRelevantEvent(t event.Type) bool {
	switch t {
	case event.TypeThreadQuestion,
		event.TypeThreadReply,
		event.TypeThreadCompleted,
		event.TypeThreadCancelled,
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

func formatRequestResolvedBody(actionID, outcome, actor, note string) string {
	target := "Request"
	if actionID != "" {
		target = "Request " + actionID
	}
	if outcome == "" {
		outcome = "resolved"
	} else {
		outcome = "resolved: " + outcome
	}
	var base string
	if actor != "" {
		base = fmt.Sprintf("%s %s by %s", target, outcome, actor)
	} else {
		base = fmt.Sprintf("%s %s", target, outcome)
	}
	if trimmedNote := strings.TrimSpace(note); trimmedNote != "" {
		return base + ": " + trimmedNote
	}
	return base
}

// threadConversationReader adapts thread.ThreadBus to thread.ThreadSnapshotReader
// so execution admission snapshots bounded conversational frames from the live
// thread room into /kodema/thread.json, falling back gracefully when unavailable.
type threadConversationReader struct {
	bus thread.ThreadBus
}

func newThreadConversationReader(bus thread.ThreadBus) thread.ThreadSnapshotReader {
	if bus == nil {
		return nil
	}
	return &threadConversationReader{bus: bus}
}

func (r *threadConversationReader) ReadRecentMessages(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, limit int) ([]thread.Message, error) {
	if r == nil || r.bus == nil {
		return nil, nil
	}
	frames, err := r.bus.ReadFrames(ctx, thread.Room{Scope: scope, ThreadID: threadID}, 0, 0)
	if err != nil || len(frames) == 0 {
		return nil, err
	}
	out := make([]thread.Message, 0, len(frames))
	for _, frame := range frames {
		// Exclude high-volume system CI lifecycle frames and settled markers so
		// /kodema/thread.json carries the conversational timeline cleanly.
		if frame.Kind == thread.KindCI {
			continue
		}
		if frame.Meta != nil && frame.Meta[threadSystemEventMetaKey] == threadSystemEventSettled {
			continue
		}
		if strings.TrimSpace(frame.Body) == "" && len(frame.Refs) == 0 {
			continue
		}
		out = append(out, thread.Message{
			Author:     stripThreadAuthorPrefix(frame.Author),
			At:         frame.TS,
			Body:       frame.Body,
			References: append([]string(nil), frame.Refs...),
		})
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, nil
}

func stripThreadAuthorPrefix(author string) id.PrincipalID {
	for _, prefix := range []string{"human/", "service/", "execution/"} {
		if rest, ok := strings.CutPrefix(author, prefix); ok && rest != "" {
			return id.PrincipalID(rest)
		}
	}
	return id.PrincipalID(author)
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
