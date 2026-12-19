package server

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	transportops "github.com/optimiware/kodema/internal/transport/ops"
)

const (
	defaultThreadKeepaliveInterval = 15 * time.Second
	defaultThreadPollInterval      = 5 * time.Second
	threadPublishMaxBodyOverhead   = 4096
)

// threadEntityReader is the consumer-owned task lookup seam for thread rooms.
// It is satisfied directly by *work.Task.
type threadEntityReader interface {
	Get(context.Context, tenancy.Scope, id.ThreadID) (thread.Thread, error)
}

// threadExecutionInfo carries the authoritative execution fields needed to
// authorize execution principals and resolve task ownership for thread frames.
type threadExecutionInfo struct {
	ID       id.ExecutionID
	Scope    tenancy.Scope
	ThreadID id.ThreadID
	State    engine.ExecutionState
}

// threadExecutionReader looks up one execution's scope, bound task, and state.
type threadExecutionReader interface {
	ReadExecutionInfo(context.Context, id.ExecutionID) (threadExecutionInfo, error)
}

// threadActionReader looks up the owning execution ID of one action row.
type threadActionReader interface {
	ReadActionExecutionID(context.Context, id.ActionID) (id.ExecutionID, error)
}

// threadFrameIDSource mints unique identities for durable thread frames when
// the caller omits an explicit frame ID.
type threadFrameIDSource interface {
	NewEventID() (id.EventID, error)
}

// controllerExecutionReader adapts store.Controller to threadExecutionReader
// and threadActionReader so composition can wire it directly from
// environment.controller.
type controllerExecutionReader struct {
	controller store.Controller
}

var (
	_ threadExecutionReader = (*controllerExecutionReader)(nil)
	_ threadActionReader    = (*controllerExecutionReader)(nil)
)

func newControllerExecutionReader(controller store.Controller) (*controllerExecutionReader, error) {
	if controller == nil {
		return nil, fault.New(fault.InvalidInput, "thread execution reader requires a store controller")
	}
	return &controllerExecutionReader{controller: controller}, nil
}

func (reader *controllerExecutionReader) ReadExecutionInfo(ctx context.Context, executionID id.ExecutionID) (threadExecutionInfo, error) {
	if _, err := id.ParseExecutionID(string(executionID)); err != nil {
		return threadExecutionInfo{}, fault.Wrap(fault.InvalidInput, "execution id is invalid", err)
	}
	row, err := reader.controller.Read(ctx, "executions", string(executionID))
	if err != nil {
		return threadExecutionInfo{}, err
	}
	scope, err := settlementScope(row)
	if err != nil {
		return threadExecutionInfo{}, err
	}
	stateText, err := settlementText(row, "state")
	if err != nil {
		return threadExecutionInfo{}, err
	}
	taskText, err := settlementText(row, "thread_id")
	if err != nil {
		return threadExecutionInfo{}, err
	}
	return threadExecutionInfo{
		ID:       executionID,
		Scope:    scope,
		ThreadID: id.ThreadID(taskText),
		State:    engine.ExecutionState(stateText),
	}, nil
}

func (reader *controllerExecutionReader) ReadActionExecutionID(ctx context.Context, actionID id.ActionID) (id.ExecutionID, error) {
	if _, err := id.ParseActionID(string(actionID)); err != nil {
		return "", fault.Wrap(fault.InvalidInput, "action id is invalid", err)
	}
	row, err := reader.controller.Read(ctx, "actions", string(actionID))
	if err != nil {
		return "", err
	}
	execText, err := settlementText(row, "execution_id")
	if err != nil {
		return "", err
	}
	return id.ExecutionID(execText), nil
}

// threadRoomConfig supplies the dependencies for the HTTP/SSE task thread room
// handler.
type threadRoomConfig struct {
	Principals        authorize.CurrentPrincipal
	Scopes            transportops.ScopeResolver
	Authority         authorize.AuthorityReader
	Validity          event.CredentialValidity
	Tasks             threadEntityReader
	Executions        threadExecutionReader
	Scanner           store.Scanner
	KV                kv.ObjectStore
	Bus               thread.ThreadBus
	Turns             *turn.Service
	Delivery          *threadDeliveryCoordinator
	Clock             Clock
	IDs               threadFrameIDSource
	KeepaliveInterval time.Duration
	PollInterval      time.Duration
}

// threadRoomHandler serves:
//   - POST /api/v1/projects/{project}/threads/{thread}/frames (?ephemeral=true)
//   - GET  /api/v1/projects/{project}/threads/{thread}/stream (?after_seq=0&live=true)
type threadRoomHandler struct {
	principals        authorize.CurrentPrincipal
	scopes            transportops.ScopeResolver
	authority         authorize.AuthorityReader
	validity          event.CredentialValidity
	tasks             threadEntityReader
	executions        threadExecutionReader
	scanner           store.Scanner
	kv                kv.ObjectStore
	bus               thread.ThreadBus
	turns             *turn.Service
	delivery          *threadDeliveryCoordinator
	clock             Clock
	ids               threadFrameIDSource
	keepaliveInterval time.Duration
	pollInterval      time.Duration

	baseCtx    context.Context
	baseCancel context.CancelFunc

	mu     sync.Mutex
	closed bool
	done   chan struct{}
	wg     sync.WaitGroup
}

func newThreadRoomHandler(cfg threadRoomConfig) (*threadRoomHandler, error) {
	switch {
	case cfg.Principals == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires a principal resolver")
	case cfg.Scopes == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires a scope resolver")
	case cfg.Authority == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires an authority reader")
	case cfg.Tasks == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires a task reader")
	case cfg.Executions == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires an execution reader")
	case cfg.Bus == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires a thread bus")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "thread room handler requires a clock")
	}
	keepalive := cfg.KeepaliveInterval
	if keepalive <= 0 {
		keepalive = defaultThreadKeepaliveInterval
	}
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultThreadPollInterval
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &threadRoomHandler{
		principals:        cfg.Principals,
		scopes:            cfg.Scopes,
		authority:         cfg.Authority,
		validity:          cfg.Validity,
		tasks:             cfg.Tasks,
		executions:        cfg.Executions,
		scanner:           cfg.Scanner,
		kv:                cfg.KV,
		bus:               cfg.Bus,
		turns:             cfg.Turns,
		delivery:          cfg.Delivery,
		clock:             cfg.Clock,
		ids:               cfg.IDs,
		keepaliveInterval: keepalive,
		pollInterval:      pollInterval,
		baseCtx:           baseCtx,
		baseCancel:        baseCancel,
		done:              make(chan struct{}),
	}, nil
}

// Close gracefully terminates all open thread SSE streams and waits for them
// to exit. It is idempotent.
func (handler *threadRoomHandler) Close(ctx context.Context) error {
	if handler == nil {
		return nil
	}
	handler.mu.Lock()
	if handler.closed {
		handler.mu.Unlock()
		return nil
	}
	handler.closed = true
	close(handler.done)
	handler.baseCancel()
	handler.mu.Unlock()

	finished := make(chan struct{})
	go func() {
		handler.wg.Wait()
		close(finished)
	}()
	if ctx == nil {
		<-finished
		return nil
	}
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ServeThreadPublish handles POST /api/v1/projects/{project}/threads/{thread}/frames.
func (handler *threadRoomHandler) ServeThreadPublish(writer http.ResponseWriter, request *http.Request, projectID, threadID string) {
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeHTTPFixedError(writer, http.StatusMethodNotAllowed, api.Error{
			Code:    api.CodeInvalidInput,
			Message: "the task thread endpoint accepts only POST",
		})
		return
	}
	if request.URL != nil && request.URL.Fragment != "" {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "the task thread endpoint does not accept a URL fragment"))
		return
	}

	ctx := request.Context()
	principal, _, err := handler.authenticate(ctx, request, projectID)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	scope, err := handler.authorizeAccess(ctx, principal, projectID, threadID, true)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	ephemeral, err := parseThreadPublishParams(request)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	parsedThreadID, err := id.ParseThreadID(threadID)
	if err != nil {
		writeHTTPError(writer, fault.Wrap(fault.InvalidInput, "task id is invalid", err))
		return
	}
	taskView, err := handler.tasks.Get(ctx, scope, parsedThreadID)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	if taskView.Scope != scope {
		writeHTTPError(writer, fault.New(fault.NotFound, "task is not present in this scope"))
		return
	}
	if isTaskSettled(taskView.State) {
		writeHTTPError(writer, fault.New(fault.VersionConflict, fmt.Sprintf("task %q is settled (%s) and its thread room is read-only", parsedThreadID, taskView.State)))
		return
	}

	req, err := decodeThreadPublishRequest(request, ephemeral)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	if err := validateUnreservedThreadPublishRequest(req, ephemeral); err != nil {
		writeHTTPError(writer, err)
		return
	}

	author, err := thread.FormatAuthor(principal)
	if err != nil {
		writeHTTPError(writer, fault.Wrap(fault.InternalFailure, "failed to derive thread author", err))
		return
	}
	now := handler.clock.Now().UTC()
	room := thread.Room{Scope: scope, ThreadID: parsedThreadID}

	if ephemeral {
		live := thread.LiveFrame{
			TS:     now,
			Kind:   thread.LiveKind(req.Kind),
			Author: author,
			Body:   req.Body,
			Meta:   req.Meta,
		}
		if err := live.Validate(); err != nil {
			writeHTTPError(writer, err)
			return
		}
		if err := handler.bus.PublishLive(ctx, room, live); err != nil {
			writeHTTPError(writer, err)
			return
		}
		writeThreadJSON(writer, api.ThreadPublishResult{TS: now})
		return
	}

	frameID := req.ID
	if frameID == "" {
		minted, err := handler.newFrameID()
		if err != nil {
			writeHTTPError(writer, fault.Wrap(fault.InternalFailure, "failed to allocate thread frame id", err))
			return
		}
		frameID = minted
	}
	var normalizedRefs []string
	if len(req.Refs) > 0 {
		normalizedRefs = make([]string, len(req.Refs))
		for i, ref := range req.Refs {
			normalizedRefs[i] = api.NormalizeKVURI(ref)
		}
	}
	frame := thread.Frame{
		ID:       frameID,
		TS:       now,
		Kind:     thread.Kind(req.Kind),
		Author:   author,
		Mentions: req.Mentions,
		Body:     req.Body,
		Refs:     normalizedRefs,
		Meta:     req.Meta,
	}
	if err := frame.ValidateForPublish(); err != nil {
		writeHTTPError(writer, err)
		return
	}
	if handler.turns != nil {
		admitted, err := handler.turns.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    principal,
			Scope:    scope,
			ThreadID: parsedThreadID,
			Frame:    frame,
		})
		if err != nil {
			writeHTTPError(writer, err)
			return
		}
		seq := admitted.BrokerSeq
		deliveryStatus := admitted.DeliveryStatus
		if deliveryStatus != api.ThreadDeliveryStatusDelivered && handler.delivery != nil {
			deliveredSeq, status, derr := handler.delivery.DeliverNow(ctx, scope, parsedThreadID, admitted.FrameID)
			if derr == nil {
				seq = deliveredSeq
				deliveryStatus = status
			}
		}
		writeThreadJSON(writer, api.ThreadPublishResult{
			ID:             admitted.FrameID,
			Seq:            seq,
			TS:             now,
			DeliveryStatus: deliveryStatus,
			Turns:          admitted.Turns,
		})
		return
	}
	res, err := handler.bus.PublishFrame(ctx, room, frame)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	publishResult := api.ThreadPublishResult{
		ID:             res.ID,
		Seq:            res.Seq,
		TS:             now,
		DeliveryStatus: api.ThreadDeliveryStatusDelivered,
	}
	writeThreadJSON(writer, publishResult)
}

// ServeThreadStream handles GET /api/v1/projects/{project}/threads/{thread}/stream.
func (handler *threadRoomHandler) ServeThreadStream(writer http.ResponseWriter, request *http.Request, projectID, threadID string) {
	if request.Method != http.MethodGet {
		writer.Header().Set("Allow", http.MethodGet)
		writeHTTPFixedError(writer, http.StatusMethodNotAllowed, api.Error{
			Code:    api.CodeInvalidInput,
			Message: "the task thread stream accepts only GET",
		})
		return
	}
	if request.URL != nil && request.URL.Fragment != "" {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "the task thread stream does not accept a URL fragment"))
		return
	}
	if hasHTTPRequestBody(request) {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "the task thread stream does not accept a request body"))
		return
	}

	ctx := request.Context()
	principal, credential, err := handler.authenticate(ctx, request, projectID)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	scope, err := handler.authorizeAccess(ctx, principal, projectID, threadID, false)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	expiresAt, err := handler.resolveCredentialExpiry(ctx, principal)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	afterSeq, includeLive, err := parseThreadStreamParams(request)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	parsedThreadID, err := id.ParseThreadID(threadID)
	if err != nil {
		writeHTTPError(writer, fault.Wrap(fault.InvalidInput, "task id is invalid", err))
		return
	}
	taskView, err := handler.tasks.Get(ctx, scope, parsedThreadID)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	if taskView.Scope != scope {
		writeHTTPError(writer, fault.New(fault.NotFound, "task is not present in this scope"))
		return
	}

	room := thread.Room{Scope: scope, ThreadID: parsedThreadID}
	if isTaskSettled(taskView.State) {
		handler.serveSettledStream(ctx, writer, room, taskView, afterSeq)
		return
	}

	handler.mu.Lock()
	if handler.closed {
		handler.mu.Unlock()
		writeHTTPError(writer, fault.New(fault.DependencyUnavailable, "server is shutting down"))
		return
	}
	handler.wg.Add(1)
	handler.mu.Unlock()
	defer handler.wg.Done()

	streamCtx, cancelStream := context.WithCancel(handler.baseCtx)
	defer cancelStream()
	stopCancel := context.AfterFunc(request.Context(), cancelStream)
	defer stopCancel()

	sub, err := handler.bus.Subscribe(streamCtx, room, thread.SubscribeOptions{
		AfterSeq:    afterSeq,
		IncludeLive: includeLive,
	})
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	// Re-check task settlement after Subscribe to close the TOCTOU window where
	// the task settled between the initial read and Subscribe.
	if latest, getErr := handler.tasks.Get(streamCtx, scope, parsedThreadID); getErr == nil && isTaskSettled(latest.State) {
		_ = sub.Close(context.Background())
		handler.serveSettledStream(streamCtx, writer, room, latest, afterSeq)
		return
	}
	defer func() { _ = sub.Close(context.Background()) }()

	rc := beginThreadSSE(writer)
	handler.serveLiveStreamLoop(streamCtx, writer, rc, credential, expiresAt, projectID, threadID, scope, parsedThreadID, afterSeq, includeLive, sub)
}

func (handler *threadRoomHandler) authenticate(ctx context.Context, request *http.Request, projectID string) (identity.Principal, string, error) {
	credential := strictBearerCredential(request.Header.Get("Authorization"))
	if credential == "" {
		return identity.Principal{}, "", fault.New(fault.Unauthenticated, "bearer credential is required")
	}
	authCtx := ctx
	if parsedProject, parseErr := id.ParseProjectID(projectID); parseErr == nil {
		authCtx = authorize.WithTargetProject(ctx, parsedProject)
	}
	principal, err := handler.principals.Resolve(authCtx, credential)
	if err != nil {
		return identity.Principal{}, "", err
	}
	if err := principal.Validate(); err != nil {
		return identity.Principal{}, "", fault.Wrap(fault.Unauthenticated, "principal is invalid", err)
	}
	if principal.Kind == identity.KindHuman {
		if exp := principal.VerifiedExpiry(); !exp.IsZero() && !handler.clock.Now().Before(exp) {
			return identity.Principal{}, "", fault.New(fault.Unauthenticated, "presented credential has expired")
		}
	}
	return principal, credential, nil
}

func (handler *threadRoomHandler) authorizeAccess(ctx context.Context, principal identity.Principal, projectID, threadID string, write bool) (tenancy.Scope, error) {
	if principal.Kind == identity.KindExecution {
		// Foreign project hiding BEFORE any execution or task existence probe.
		if !principal.Scope.ProjectScoped() || projectID != string(principal.Scope.ProjectID) {
			return tenancy.Scope{}, fault.New(fault.NotFound, "project is not visible")
		}
		if !principal.Enabled {
			return tenancy.Scope{}, fault.New(fault.Forbidden, "execution principal is disabled")
		}
		execInfo, err := handler.executions.ReadExecutionInfo(ctx, principal.ExecutionID)
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
				return tenancy.Scope{}, fault.New(fault.Forbidden, "execution is not active")
			}
			return tenancy.Scope{}, err
		}
		if execInfo.Scope != principal.Scope || string(execInfo.Scope.ProjectID) != projectID {
			return tenancy.Scope{}, fault.New(fault.NotFound, "project is not visible")
		}
		if execInfo.State != engine.ExecutionQueued && execInfo.State != engine.ExecutionRunning {
			return tenancy.Scope{}, fault.New(fault.Forbidden, "execution is no longer active")
		}
		if execInfo.ThreadID == "" || string(execInfo.ThreadID) != threadID {
			return tenancy.Scope{}, fault.New(fault.Forbidden, "execution is not bound to this task")
		}
		return execInfo.Scope, nil
	}

	// Human and service principals resolve scope first so foreign tenants and
	// projects always fail with 404 NotFound without leaking existence.
	resolution, err := handler.scopes.Resolve(ctx, principal, transportops.Call{
		Operation: authorize.OperationName("thread.read"),
		Params:    map[string]string{"project": projectID},
	})
	if err != nil {
		return tenancy.Scope{}, err
	}
	scope := resolution.Scope

	opName := authorize.OperationName("thread.read")
	if write {
		opName = authorize.OperationName("thread.comment")
	}
	decision, err := authorize.NewMatrix().Authorize(ctx, principal, opName, scope)
	if err != nil {
		return tenancy.Scope{}, err
	}
	if decision != authorize.DecisionAllow {
		return tenancy.Scope{}, fault.New(fault.Forbidden, authorize.DenialMessage(principal, opName, scope))
	}

	op, ok := authorize.LookupOperation(opName)
	if !ok {
		return tenancy.Scope{}, fault.New(fault.InternalFailure, fmt.Sprintf("operation %q is not registered", opName))
	}
	read := authorize.AuthorityRead{
		Operation:   opName,
		Required:    op.RequiresForScope(scope),
		Check:       authorize.CheckMembership,
		Scope:       scope,
		PrincipalID: principal.ID,
	}
	facts, err := handler.authority.Read(ctx, []authorize.AuthorityRead{read})
	if err != nil {
		return tenancy.Scope{}, err
	}
	if err := authorize.Confirm([]authorize.AuthorityRead{read}, facts); err != nil {
		return tenancy.Scope{}, err
	}
	return scope, nil
}

func (handler *threadRoomHandler) serveSettledStream(
	ctx context.Context,
	writer http.ResponseWriter,
	room thread.Room,
	taskView thread.Thread,
	afterSeq uint64,
) {
	var (
		frames     []api.ThreadFrame
		archiveRef string
	)
	if taskView.PurgedAt != nil && len(taskView.ThreadArchiveRefs) == 0 {
		// Purged settled room with no legacy KV archive: never repopulate purged history.
		frames = nil
	} else {
		frames, archiveRef = handler.loadSettledFrames(ctx, room, taskView)
	}
	rc := beginThreadSSE(writer)

	lastSeq := afterSeq
	for _, frame := range frames {
		if frame.Seq <= afterSeq {
			continue
		}
		if err := writeThreadSSE(writer, rc, strconv.FormatUint(frame.Seq, 10), api.ThreadSSEEventFrame, frame); err != nil {
			return
		}
		if frame.Seq > lastSeq {
			lastSeq = frame.Seq
		}
	}
	if err := writeThreadSSE(writer, rc, "", api.ThreadSSEEventCaughtUp, api.ThreadCaughtUpEvent{LastSeq: lastSeq}); err != nil {
		return
	}
	_ = writeThreadSSE(writer, rc, "", api.ThreadSSEEventSettled, api.ThreadSettledEvent{
		State:      string(taskView.State),
		ArchiveRef: archiveRef,
		LastSeq:    lastSeq,
	})
}

func (handler *threadRoomHandler) resolveCredentialExpiry(ctx context.Context, principal identity.Principal) (time.Time, error) {
	if handler.validity != nil {
		exp, err := handler.validity.ValidUntil(ctx, principal)
		if err != nil {
			return time.Time{}, fault.Wrap(fault.Unauthenticated, "presented credential is no longer valid", err)
		}
		if exp.IsZero() || !exp.After(handler.clock.Now()) {
			return time.Time{}, fault.New(fault.Unauthenticated, "presented credential has expired")
		}
		return exp, nil
	}
	if principal.Kind == identity.KindHuman {
		if exp := principal.VerifiedExpiry(); !exp.IsZero() {
			if !exp.After(handler.clock.Now()) {
				return time.Time{}, fault.New(fault.Unauthenticated, "presented credential has expired")
			}
			return exp, nil
		}
	}
	return time.Time{}, nil
}

func (handler *threadRoomHandler) loadSettledFrames(ctx context.Context, room thread.Room, taskView thread.Thread) ([]api.ThreadFrame, string) {
	stages, archiveRef := handler.collectVerifiedArchiveStages(ctx, room.Scope, taskView)

	type frameDedupKey struct {
		seq uint64
		id  string
	}
	seen := make(map[frameDedupKey]struct{})
	var ordered []api.ThreadFrame
	var latestArchivedVersion uint64

	// Old archive stages can restart sequence numbering. Order within
	// each stage, retaining distinct IDs at the same sequence number.
	appendStage := func(frames []api.ThreadFrame) {
		start := len(ordered)
		for _, frame := range frames {
			key := frameDedupKey{frame.Seq, frame.ID}
			if _, ok := seen[key]; !ok {
				seen[key] = struct{}{}
				ordered = append(ordered, frame)
			}
		}
		slices.SortFunc(ordered[start:], func(a, b api.ThreadFrame) int {
			return cmp.Or(cmp.Compare(a.Seq, b.Seq), strings.Compare(a.ID, b.ID))
		})
	}
	if handler.kv != nil {
		for _, stage := range stages {
			latestArchivedVersion = stage.version
			var frames []api.ThreadFrame
			for _, key := range stage.keys {
				obj, err := handler.kv.Get(ctx, room.Scope, key)
				if err == nil {
					frames = append(frames, decodeArchiveNDJSON(obj.Data)...)
				}
			}
			appendStage(frames)
		}
	}
	// Current settlements retain the durable room instead of copying it to KV.
	if len(ordered) == 0 || latestArchivedVersion < taskView.LifecycleVersion {
		if frames, err := handler.bus.ReadFrames(ctx, room, 0, 0); err == nil {
			pending := make([]api.ThreadFrame, 0, len(frames))
			for _, frame := range frames {
				pending = append(pending, frame.ToAPI())
			}
			appendStage(pending)
		}
	}
	if len(ordered) > 0 {
		return ordered, archiveRef
	}

	// No retained frames: synthesize durable frames from committed task messages.
	if len(taskView.Messages) == 0 {
		return nil, archiveRef
	}
	out := make([]api.ThreadFrame, 0, len(taskView.Messages))
	for idx, msg := range taskView.Messages {
		kind := api.ThreadKindChat
		if msg.Author == thread.SystemAuthor && len(thread.ExtractArchiveKeys(msg.References)) > 0 {
			kind = api.ThreadKindDecision
		}
		author := string(msg.Author)
		if author == "" {
			author = thread.SystemAuthor
		}
		out = append(out, api.ThreadFrame{
			ID:     fmt.Sprintf("msg-%d", idx+1),
			Seq:    uint64(idx + 1),
			TS:     msg.At,
			Kind:   kind,
			Author: author,
			Body:   msg.Body,
			Refs:   append([]string(nil), msg.References...),
		})
	}
	return out, archiveRef
}

type verifiedArchiveStage struct {
	version uint64
	keys    []kv.Key
}

func (handler *threadRoomHandler) collectVerifiedArchiveStages(ctx context.Context, scope tenancy.Scope, taskView thread.Thread) ([]verifiedArchiveStage, string) {
	byVersion := make(map[uint64][]string)
	for _, stage := range taskView.ThreadArchiveRefs {
		if stage.LifecycleVersion <= taskView.LifecycleVersion || taskView.LifecycleVersion == 0 {
			byVersion[stage.LifecycleVersion] = append(byVersion[stage.LifecycleVersion], stage.Refs...)
		}
	}
	// Only verified historical system rows can supplement the recorded refs.
	// Never probe every possible lifecycle version or trust display messages.
	if handler.scanner != nil {
		handler.readArchiveRefs(ctx, scope, taskView, byVersion)
	}
	var stages []verifiedArchiveStage
	var latest string
	for _, version := range slices.Sorted(maps.Keys(byVersion)) {
		keys := thread.ExtractArchiveKeys(byVersion[version])
		if len(keys) > 0 {
			stages = append(stages, verifiedArchiveStage{version, keys})
			latest, _ = thread.ArchiveRef(keys[0])
		}
	}
	return stages, latest
}

// Pre-0011 archive IDs used this exact domain separator and scope encoding.
func threadArchiveMessageIDPrefix(scope tenancy.Scope, threadID id.ThreadID) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("task-message:thread-archive:%s\x00%s\x00%s", scope.TenantID, scope.ProjectID, threadID)))
	return "tmsg-thread-archive-" + hex.EncodeToString(sum[:12]) + "-v"
}

func (handler *threadRoomHandler) readArchiveRefs(ctx context.Context, scope tenancy.Scope, taskView thread.Thread, byVersion map[uint64][]string) {
	prefix := threadArchiveMessageIDPrefix(scope, taskView.ID)
	var cursor string
	for {
		page, err := handler.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   "thread_messages",
			Equals:  map[string]any{"thread_id": string(taskView.ID), "author_id": thread.SystemAuthor},
			OrderBy: []store.Order{{Column: "at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
			After:   cursor,
		})
		if err != nil {
			break
		}
		for _, row := range page.Rows {
			author, _ := row.Values["author_id"].(string)
			rowThreadID, _ := row.Values["thread_id"].(string)
			rowID, _ := row.Values["id"].(string)
			if author != thread.SystemAuthor || rowThreadID != string(taskView.ID) {
				continue
			}
			suffix, ok := strings.CutPrefix(rowID, prefix)
			if !ok {
				continue
			}
			v, parseErr := strconv.ParseUint(suffix, 10, 64)
			if parseErr != nil || strconv.FormatUint(v, 10) != suffix || v > taskView.LifecycleVersion || v == 0 && taskView.LifecycleVersion != 0 {
				continue
			}
			byVersion[v] = append(byVersion[v], decodeRowRefs(row)...)
		}
		if !page.HasMore || page.Next == "" {
			break
		}
		cursor = page.Next
	}
}

func decodeRowRefs(row store.Row) []string {
	var raw []byte
	switch typed := row.Values["refs"].(type) {
	case []byte:
		raw = typed
	case string:
		raw = []byte(typed)
	default:
		return nil
	}
	if len(raw) == 0 {
		return nil
	}
	var refs []string
	if err := json.Unmarshal(raw, &refs); err != nil {
		return nil
	}
	return refs
}

func (handler *threadRoomHandler) serveLiveStreamLoop(
	ctx context.Context,
	writer http.ResponseWriter,
	rc *http.ResponseController,
	credential string,
	initialExpiresAt time.Time,
	projectID string,
	threadID string,
	scope tenancy.Scope,
	parsedThreadID id.ThreadID,
	afterSeq uint64,
	includeLive bool,
	sub thread.Subscription,
) {
	lastSeq := afterSeq

	var (
		expiresAt   time.Time
		expiryTimer *time.Timer
		expiryCh    <-chan time.Time
	)
	isExpired := func() bool {
		return !expiresAt.IsZero() && !handler.clock.Now().Before(expiresAt)
	}
	resetExpiry := func(candidate time.Time) bool {
		if candidate.IsZero() {
			return true
		}
		if !expiresAt.IsZero() && !candidate.Before(expiresAt) {
			return true
		}
		expiresAt = candidate
		remaining := expiresAt.Sub(handler.clock.Now())
		if remaining <= 0 {
			return false
		}
		if expiryTimer == nil {
			expiryTimer = time.NewTimer(remaining)
			expiryCh = expiryTimer.C
		} else {
			if !expiryTimer.Stop() {
				select {
				case <-expiryTimer.C:
				default:
				}
			}
			expiryTimer.Reset(remaining)
		}
		return true
	}
	defer func() {
		if expiryTimer != nil {
			expiryTimer.Stop()
		}
	}()
	if !resetExpiry(initialExpiresAt) {
		return
	}

	keepaliveTicker := time.NewTicker(handler.keepaliveInterval)
	defer keepaliveTicker.Stop()

	var (
		pollTicker *time.Ticker
		pollCh     <-chan time.Time
	)
	if handler.pollInterval > 0 {
		pollTicker = time.NewTicker(handler.pollInterval)
		defer pollTicker.Stop()
		pollCh = pollTicker.C
	}

	revalidate := func() bool {
		if isExpired() {
			return false
		}
		refreshed, err := handler.principals.Resolve(authorize.WithTargetProject(ctx, scope.ProjectID), credential)
		if err != nil || !refreshed.Enabled || refreshed.Validate() != nil {
			return false
		}
		refreshedExp, err := handler.resolveCredentialExpiry(ctx, refreshed)
		if err != nil || !resetExpiry(refreshedExp) {
			return false
		}
		resolvedScope, err := handler.authorizeAccess(ctx, refreshed, projectID, threadID, false)
		if err != nil || resolvedScope != scope {
			return false
		}
		return true
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-handler.done:
			return
		case <-expiryCh:
			if isExpired() {
				return
			}
			if !expiresAt.IsZero() {
				expiryTimer.Reset(expiresAt.Sub(handler.clock.Now()))
			}
		case evt, ok := <-sub.Events():
			if !ok {
				return
			}
			if isExpired() {
				return
			}
			switch evt.Kind {
			case thread.StreamEventFrame:
				if evt.Frame == nil {
					continue
				}
				wire := evt.Frame.ToAPI()
				if err := writeThreadSSE(writer, rc, strconv.FormatUint(wire.Seq, 10), api.ThreadSSEEventFrame, wire); err != nil {
					return
				}
				if wire.Seq > lastSeq {
					lastSeq = wire.Seq
				}
				if evt.Frame.Author == thread.SystemAuthor &&
					evt.Frame.Kind == thread.KindDecision &&
					evt.Frame.Meta["verdict"] == "settled" &&
					evt.Frame.Meta[threadSystemEventMetaKey] == threadSystemEventSettled {
					// A reopened thread's room history still contains historical
					// thread.settled decision frames from earlier lifecycle stages.
					// Only emit ThreadSSEEventSettled and close the live stream if
					// the thread is currently settled in durable state.
					if latest, getErr := handler.tasks.Get(ctx, scope, parsedThreadID); getErr == nil && isTaskSettled(latest.State) {
						settled := api.ThreadSettledEvent{
							State:      string(latest.State),
							ArchiveRef: firstArchiveRef(evt.Frame.Refs),
							LastSeq:    lastSeq,
						}
						_ = writeThreadSSE(writer, rc, "", api.ThreadSSEEventSettled, settled)
						return
					}
				}
			case thread.StreamEventCaughtUp:
				if evt.LastSeq > lastSeq {
					lastSeq = evt.LastSeq
				}
				if err := writeThreadSSE(writer, rc, "", api.ThreadSSEEventCaughtUp, api.ThreadCaughtUpEvent{LastSeq: lastSeq}); err != nil {
					return
				}
				if !includeLive {
					return
				}
			case thread.StreamEventLive:
				if evt.Live == nil {
					continue
				}
				if err := writeThreadSSE(writer, rc, "", api.ThreadSSEEventLive, evt.Live.ToAPI()); err != nil {
					return
				}
			case thread.StreamEventLiveOverflow:
				if err := writeThreadSSE(writer, rc, "", api.ThreadSSEEventLiveOverflow, api.ThreadLiveOverflowEvent{Dropped: evt.Dropped}); err != nil {
					return
				}
			case thread.StreamEventInvalidated:
				// Fail closed immediately without emitting any further frames.
				return
			}
		case <-pollCh:
			if isExpired() {
				return
			}
			taskView, err := handler.tasks.Get(ctx, scope, parsedThreadID)
			if err != nil {
				continue
			}
			if isTaskSettled(taskView.State) {
				_, archiveRef := handler.collectVerifiedArchiveStages(ctx, scope, taskView)
				_ = writeThreadSSE(writer, rc, "", api.ThreadSSEEventSettled, api.ThreadSettledEvent{
					State:      string(taskView.State),
					ArchiveRef: archiveRef,
					LastSeq:    lastSeq,
				})
				return
			}
		case <-keepaliveTicker.C:
			if !revalidate() {
				return
			}
			if taskView, err := handler.tasks.Get(ctx, scope, parsedThreadID); err == nil && isTaskSettled(taskView.State) {
				_, archiveRef := handler.collectVerifiedArchiveStages(ctx, scope, taskView)
				_ = writeThreadSSE(writer, rc, "", api.ThreadSSEEventSettled, api.ThreadSettledEvent{
					State:      string(taskView.State),
					ArchiveRef: archiveRef,
					LastSeq:    lastSeq,
				})
				return
			}
			if _, err := fmt.Fprint(writer, ": keepalive\n\n"); err != nil {
				return
			}
			_ = rc.Flush()
		}
	}
}

func (handler *threadRoomHandler) newFrameID() (string, error) {
	if handler.ids != nil {
		evID, err := handler.ids.NewEventID()
		if err != nil {
			return "", err
		}
		candidate := "frm_" + string(evID)
		if len(candidate) <= api.ThreadMaxIDBytes {
			return candidate, nil
		}
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "frm_" + hex.EncodeToString(raw[:]), nil
}

// Reserved thread frame metadata keys and frame ID prefixes that only the
// server may stamp when materializing system projections, turn replies, or
// authorized control signals.
var (
	reservedDurableMetaKeys = map[string]string{
		threadSystemEventMetaKey: "system events",
		"intent":                 "server-authorized control directives (use turn.control)",
		"turn_id":                "server-materialized turn replies",
		"turn_attempt":           "server-materialized turn replies",
		"reply_to_frame_id":      "server-materialized turn replies",
		"control_target":         "server-authorized control directives",
		"control_turn_id":        "server-authorized control directives",
		"control_authorized":     "server-authorized control directives",
	}
	reservedEphemeralMetaKeys = map[string]string{
		threadSystemEventMetaKey: "system events",
		"intent":                 "server-authorized control directives (use turn.control)",
		"control_target":         "server-authorized control directives",
		"control_turn_id":        "server-authorized control directives",
		"control_authorized":     "server-authorized control directives",
	}
	reservedFrameIDPrefixes = []string{"sys:", "reply:", "turn-reply:", "evt:"}
)

func validateUnreservedThreadPublishRequest(req api.ThreadPublishRequest, ephemeral bool) error {
	reserved := reservedDurableMetaKeys
	if ephemeral {
		reserved = reservedEphemeralMetaKeys
	}
	for key, owner := range reserved {
		if _, present := req.Meta[key]; present {
			return fault.New(fault.InvalidInput, fmt.Sprintf("thread frame meta key %q is reserved for %s", key, owner))
		}
	}
	if !ephemeral {
		for _, prefix := range reservedFrameIDPrefixes {
			if strings.HasPrefix(req.ID, prefix) {
				return fault.New(fault.InvalidInput, fmt.Sprintf("thread frame id prefix %q is reserved for system and reply frames", prefix))
			}
		}
		if req.Kind == api.ThreadKindDecision && req.Meta["verdict"] == "settled" {
			return fault.New(fault.InvalidInput, "settled decision frames are reserved for system settlement")
		}
	}
	return nil
}

func isTaskSettled(state thread.State) bool {
	return state == thread.StateDone || state == thread.StateCancelled || state == thread.StateSettled
}

func parseThreadPublishParams(request *http.Request) (bool, error) {
	if request.URL == nil {
		return false, nil
	}
	query := request.URL.Query()
	for key := range query {
		if key != "ephemeral" {
			return false, fault.New(fault.InvalidInput, fmt.Sprintf("unknown query parameter %q", key))
		}
	}
	values := query["ephemeral"]
	if len(values) == 0 {
		return false, nil
	}
	if len(values) > 1 {
		return false, fault.New(fault.InvalidInput, "query parameter \"ephemeral\" must not be repeated")
	}
	switch strings.TrimSpace(values[0]) {
	case "true":
		return true, nil
	case "false", "":
		return false, nil
	default:
		return false, fault.New(fault.InvalidInput, "query parameter \"ephemeral\" must be true or false")
	}
}

func parseThreadStreamParams(request *http.Request) (uint64, bool, error) {
	var (
		afterSeq    uint64
		includeLive = true
	)
	if request.URL != nil {
		query := request.URL.Query()
		for key := range query {
			switch key {
			case "after_seq", "live":
			default:
				return 0, false, fault.New(fault.InvalidInput, fmt.Sprintf("unknown query parameter %q", key))
			}
		}
		if vals := query["after_seq"]; len(vals) > 0 {
			if len(vals) > 1 {
				return 0, false, fault.New(fault.InvalidInput, "query parameter \"after_seq\" must not be repeated")
			}
			trimmed := strings.TrimSpace(vals[0])
			if trimmed != "" {
				parsed, err := strconv.ParseUint(trimmed, 10, 64)
				if err != nil {
					return 0, false, fault.New(fault.InvalidInput, "query parameter \"after_seq\" must be a non-negative integer")
				}
				afterSeq = parsed
			}
		}
		if vals := query["live"]; len(vals) > 0 {
			if len(vals) > 1 {
				return 0, false, fault.New(fault.InvalidInput, "query parameter \"live\" must not be repeated")
			}
			switch strings.TrimSpace(vals[0]) {
			case "true", "":
				includeLive = true
			case "false":
				includeLive = false
			default:
				return 0, false, fault.New(fault.InvalidInput, "query parameter \"live\" must be true or false")
			}
		}
	}
	// Standard EventSource Last-Event-ID header takes precedence over query cursor.
	if lastEventID := strings.TrimSpace(request.Header.Get("Last-Event-ID")); lastEventID != "" {
		parsed, err := strconv.ParseUint(lastEventID, 10, 64)
		if err != nil {
			return 0, false, fault.New(fault.InvalidInput, "Last-Event-ID header must be a non-negative integer")
		}
		afterSeq = parsed
	}
	return afterSeq, includeLive, nil
}

func decodeThreadPublishRequest(request *http.Request, ephemeral bool) (api.ThreadPublishRequest, error) {
	if request.Body == nil || request.Body == http.NoBody {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body is empty")
	}
	maxRead := int64(api.ThreadMaxFrameBytes + threadPublishMaxBodyOverhead)
	raw, err := io.ReadAll(io.LimitReader(request.Body, maxRead+1))
	if err != nil {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body is unreadable")
	}
	if int64(len(raw)) > maxRead {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body exceeds maximum size")
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body is empty")
	}
	var payload api.ThreadPublishRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body is malformed")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return api.ThreadPublishRequest{}, fault.New(fault.InvalidInput, "thread publish request body contains trailing data")
	}
	if err := payload.Validate(ephemeral); err != nil {
		return api.ThreadPublishRequest{}, fault.Wrap(fault.InvalidInput, err.Error(), err)
	}
	return payload, nil
}

func beginThreadSSE(writer http.ResponseWriter) *http.ResponseController {
	rc := http.NewResponseController(writer)
	_ = rc.SetWriteDeadline(time.Time{})
	writer.Header().Set("Content-Type", api.EventStreamMediaType+"; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-cache, no-transform")
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.Header().Set("X-Accel-Buffering", "no")
	writer.WriteHeader(http.StatusOK)
	_ = rc.Flush()
	return rc
}

func writeThreadSSE(writer http.ResponseWriter, rc *http.ResponseController, eventID, eventName string, payload any) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if eventID != "" {
		if _, err := fmt.Fprintf(writer, "id: %s\nevent: %s\ndata: %s\n\n", eventID, eventName, encoded); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(writer, "event: %s\ndata: %s\n\n", eventName, encoded); err != nil {
			return err
		}
	}
	if rc != nil {
		_ = rc.Flush()
	}
	return nil
}

func writeThreadJSON(writer http.ResponseWriter, payload any) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		writeHTTPError(writer, fault.New(fault.InternalFailure, "internal failure"))
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(api.HTTPStatusSuccess)
	_, _ = writer.Write(encoded)
}

func firstArchiveRef(refs []string) string {
	for _, ref := range refs {
		if _, err := thread.ParseArchiveRef(ref); err == nil {
			return ref
		}
	}
	return ""
}

func decodeArchiveNDJSON(data []byte) []api.ThreadFrame {
	if len(data) == 0 {
		return nil
	}
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 8192), api.ThreadMaxFrameBytes+4096)
	var frames []api.ThreadFrame
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var frame api.ThreadFrame
		if err := json.Unmarshal(line, &frame); err != nil || frame.Validate() != nil {
			continue
		}
		frames = append(frames, frame)
	}
	return frames
}
