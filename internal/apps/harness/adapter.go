package harness

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultMaxConcurrency          = 4
	defaultMaxTurnAttempts         = 3
	defaultAbortCallTimeout        = 5 * time.Second
	defaultThreadMemoryReadTimeout = 5 * time.Second
	defaultThreadPublishTimeout    = 5 * time.Second
	maxPromptBlobBytes             = 256 << 10
	maxResolveNoteBytes            = 1024
	maxLiveStreamEvents            = 64
	maxSteersPerTurn               = 8
)

type turnMetricsSnapshot struct {
	DurationMs   int64
	ToolCount    int
	CommandCount int
	Steps        []TranscriptStep
}

func (m turnMetricsSnapshot) agentStats(executionID string) AgentTurnStats {
	return AgentTurnStats{
		ExecutionID:  executionID,
		DurationMs:   m.DurationMs,
		ToolCount:    m.ToolCount,
		CommandCount: m.CommandCount,
	}
}

const maxTrackedToolNames = 1024

type turnTelemetry struct {
	startedAt time.Time
	clock     servicekit.Clock

	mu            sync.Mutex
	activitySeq   int
	toolCount     int
	commandCount  int
	steps         []TranscriptStep
	toolNamesByID map[string]string
}

func newTurnTelemetry(clock servicekit.Clock) *turnTelemetry {
	var started time.Time
	if clock != nil {
		started = clock.Now()
	}
	return &turnTelemetry{
		startedAt:     started,
		clock:         clock,
		toolNamesByID: make(map[string]string),
	}
}

func (t *turnTelemetry) record(phase, toolName, toolID, status, detail, ts string) (seq int, resolvedTool string) {
	cleanPhase := strings.TrimSpace(RedactSecrets(sanitizeThreadText(phase)))
	cleanTool := strings.TrimSpace(RedactSecrets(sanitizeThreadText(toolName)))
	cleanToolID := strings.TrimSpace(RedactSecrets(sanitizeThreadText(toolID)))
	cleanStatus := strings.TrimSpace(RedactSecrets(sanitizeThreadText(status)))
	cleanDetail := truncateUTF8WithEllipsis(
		strings.TrimSpace(RedactSecrets(sanitizeThreadText(detail))),
		MaxActivityBodyBytes,
		threadMemoryEllipsisSuffix,
	)

	t.mu.Lock()
	defer t.mu.Unlock()

	t.activitySeq++
	seq = t.activitySeq

	if cleanPhase == "tool_use" {
		t.toolCount++
		if isCommandTool(cleanTool) {
			t.commandCount++
		}
		if cleanToolID != "" && cleanTool != "" && len(t.toolNamesByID) < maxTrackedToolNames {
			t.toolNamesByID[cleanToolID] = cleanTool
		}
	} else if cleanPhase == "tool_result" && cleanTool == "" && cleanToolID != "" {
		cleanTool = t.toolNamesByID[cleanToolID]
	}

	if len(t.steps) < MaxTranscriptSteps {
		t.steps = append(t.steps, TranscriptStep{
			Seq:    seq,
			Phase:  cleanPhase,
			Tool:   cleanTool,
			ToolID: cleanToolID,
			Detail: cleanDetail,
			Status: cleanStatus,
			TS:     ts,
		})
	}
	return seq, cleanTool
}

func (t *turnTelemetry) snapshot() turnMetricsSnapshot {
	if t == nil {
		return turnMetricsSnapshot{}
	}
	var durationMs int64
	if t.clock != nil && !t.startedAt.IsZero() {
		durationMs = max(int64(0), t.clock.Now().Sub(t.startedAt).Milliseconds())
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var stepsCopy []TranscriptStep
	if len(t.steps) > 0 {
		stepsCopy = make([]TranscriptStep, len(t.steps))
		copy(stepsCopy, t.steps)
	}
	return turnMetricsSnapshot{
		DurationMs:   durationMs,
		ToolCount:    t.toolCount,
		CommandCount: t.commandCount,
		Steps:        stepsCopy,
	}
}

func isCommandTool(toolName string) bool {
	name := strings.ToLower(strings.TrimSpace(toolName))
	if name == "" {
		return false
	}
	if isExactCommandToolName(name) {
		return true
	}
	for _, sep := range []string{"__", ".", "/", ":"} {
		if idx := strings.LastIndex(name, sep); idx >= 0 && idx+len(sep) < len(name) {
			if isExactCommandToolName(name[idx+len(sep):]) {
				return true
			}
		}
	}
	if after, ok := strings.CutPrefix(name, "sandbox_"); ok {
		if isExactCommandToolName(after) {
			return true
		}
	}
	return false
}

func isExactCommandToolName(name string) bool {
	switch name {
	case "bash",
		"shell",
		"exec",
		"run_command",
		"run_shell_command",
		"execute_command",
		"command_execution",
		"sandbox_exec",
		"sandbox_bash",
		"sandbox_shell":
		return true
	default:
		return false
	}
}

type taskLockEntry struct {
	sem  chan struct{}
	refs int
}

// Adapter is Kodema's universal per-project agentic harness service adapter.
// It uses ONLY public Kodema APIs (thread.inbox, execution.inspect, thread.read,
// thread.comment, kv.get, kv.put, event.publish, execution.request.resolve, and
// the project HTTP SSE event stream), delegates turn execution and abort to
// any Driver implementation (OpenCode, Claude Code, Codex, Pi), maintains
// persistent thread_id -> session_id mappings and isolated per-task Git worktrees
// or ephemeral MCP sandboxes, and enforces per-turn loopback LLM proxying.
type Adapter struct {
	kind                  servicekit.ServiceKind
	serviceID             id.PrincipalID
	tenant                id.TenantID
	project               id.ProjectID
	executionMode         ExecutionMode
	sandbox               SandboxConfig
	handler               api.Handler
	stream                client.EventStreamer
	thread                client.ThreadClient
	events                servicekit.EventSource
	driver                Driver
	store                 StateStore
	worktrees             WorktreeManager
	sandboxes             SandboxManager
	proxy                 *LLMProxy
	perTurnProxyRouting   bool
	sandboxRT             http.RoundTripper
	clock                 servicekit.Clock
	rescan                time.Duration
	turnHeartbeatInterval time.Duration
	maxConcurrency        int
	maxTurnAttempts       int
	model                 string
	agent                 string
	logger                *slog.Logger

	turnSlots           chan struct{}
	disposableTurnSlots chan struct{}

	mu             sync.Mutex
	active         map[string]*activeTurn    // "execID/actionID" -> turn
	taskLocks      map[string]*taskLockEntry // threadID -> refcounted 1-buffered semaphore
	failedAttempts map[string]int            // "execID/actionID" -> transient failure count
	turnWG         sync.WaitGroup
	abortWG        sync.WaitGroup
	scanSignal     chan struct{}
}

type activeTurn struct {
	executionID string
	actionID    string
	turnID      string
	threadID    string
	cancel      context.CancelFunc

	mu           sync.Mutex
	sessionID    string
	abortOnce    sync.Once
	sandboxLease *SandboxLease
	releaseOnce  sync.Once
}

func (t *activeTurn) setSessionID(sessionID string) {
	t.mu.Lock()
	t.sessionID = sessionID
	t.mu.Unlock()
}

func (t *activeTurn) getSessionID() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.sessionID
}

func (t *activeTurn) setSandboxLease(lease SandboxLease) {
	t.mu.Lock()
	copyLease := lease
	t.sandboxLease = &copyLease
	t.mu.Unlock()
}

func (t *activeTurn) getSandboxLease() (SandboxLease, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sandboxLease == nil {
		return SandboxLease{}, false
	}
	return *t.sandboxLease, true
}

func (t *activeTurn) releaseSandbox(mgr SandboxManager) {
	if mgr == nil {
		return
	}
	lease, ok := t.getSandboxLease()
	if !ok {
		return
	}
	t.releaseOnce.Do(func() {
		relCtx, cancel := context.WithTimeout(context.Background(), defaultSandboxStopTimeout)
		defer cancel()
		_ = mgr.Release(relCtx, lease)
	})
}

func (t *activeTurn) abortDriver(driver Driver) {
	sessionID := t.getSessionID()
	if sessionID == "" || driver == nil {
		return
	}
	t.abortOnce.Do(func() {
		abortCtx, cancel := context.WithTimeout(context.Background(), defaultAbortCallTimeout)
		defer cancel()
		_ = driver.Abort(abortCtx, sessionID)
	})
}

func (t *activeTurn) abortDriverNow(driver Driver) {
	sessionID := t.getSessionID()
	if sessionID == "" || driver == nil {
		return
	}
	abortCtx, cancel := context.WithTimeout(context.Background(), defaultAbortCallTimeout)
	defer cancel()
	_ = driver.Abort(abortCtx, sessionID)
}

func (t *activeTurn) cancelAndAbort(driver Driver) {
	t.cancel()
	t.abortDriver(driver)
}

var _ servicekit.ServiceAdapter = (*Adapter)(nil)

// NewAdapter validates config and constructs a universal harness Adapter.
// It starts no background goroutines until Run is called.
func NewAdapter(config AdapterConfig) (*Adapter, error) {
	if _, err := id.ParsePrincipalID(string(config.ServiceID)); err != nil {
		return nil, fmt.Errorf("harness adapter service identity %q is invalid: %w", config.ServiceID, err)
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return nil, fmt.Errorf("harness adapter tenant %q is invalid: %w", config.TenantID, err)
	}
	if _, err := id.ParseProjectID(string(config.ProjectID)); err != nil {
		return nil, fmt.Errorf("harness adapter project %q is invalid: %w", config.ProjectID, err)
	}
	if config.Handler == nil {
		return nil, fmt.Errorf("harness adapter requires a public handler")
	}
	if config.Driver == nil {
		return nil, fmt.Errorf("harness adapter requires a driver")
	}
	if strings.TrimSpace(config.Driver.Name()) == "" {
		return nil, fmt.Errorf("harness adapter driver has empty name")
	}
	if config.Store == nil {
		return nil, fmt.Errorf("harness adapter requires a durable state store")
	}
	if config.Clock == nil {
		return nil, fmt.Errorf("harness adapter requires a clock")
	}
	if config.RescanInterval < 0 {
		return nil, fmt.Errorf("harness adapter rescan interval is negative")
	}
	kind := config.Kind
	if kind == "" {
		kind = servicekit.ServiceKind(config.Driver.Name())
	}
	if !kind.Valid() {
		return nil, fmt.Errorf("harness adapter service kind %q is invalid", kind)
	}
	execMode := config.ExecutionMode
	if execMode == "" {
		execMode = ExecutionModeWorktree
	}
	if !execMode.Valid() {
		return nil, fmt.Errorf("harness adapter execution mode %q is unsupported", execMode)
	}
	var sandboxCfg SandboxConfig
	if execMode == ExecutionModeSandbox {
		if config.Sandboxes == nil {
			return nil, fmt.Errorf("harness sandbox mode requires a sandbox manager")
		}
		var err error
		sandboxCfg, err = NormalizeSandboxConfig(config.Sandbox)
		if err != nil {
			return nil, err
		}
	}
	rescan := config.RescanInterval
	if rescan == 0 {
		rescan = servicekit.DefaultRescanInterval
	}
	maxConc := config.MaxConcurrentTurns
	sharedStaticProxy := config.Proxy != nil && !config.PerTurnProxyRouting
	if sharedStaticProxy {
		if maxConc > 1 {
			return nil, fmt.Errorf("harness adapter with shared static-URL LLM proxy requires MaxConcurrentTurns <= 1 unless PerTurnProxyRouting is enabled")
		}
		maxConc = 1
	} else if maxConc <= 0 {
		maxConc = defaultMaxConcurrency
	}
	turnSlots := make(chan struct{}, maxConc)
	disposableTurnSlots := turnSlots
	if !sharedStaticProxy {
		// Isolate disposable read-only chat/plan concurrency from governed
		// writer slots so a writer and chat turns run concurrently without
		// artificial serialization when per-turn proxy routing is available.
		disposableTurnSlots = make(chan struct{}, max(defaultMaxConcurrency, maxConc))
	}
	hbInterval := config.TurnHeartbeatInterval
	if hbInterval <= 0 {
		hbInterval = defaultTurnHeartbeatInterval
	}
	maxTurnAttempts := config.MaxTurnAttempts
	if maxTurnAttempts <= 0 {
		maxTurnAttempts = defaultMaxTurnAttempts
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Adapter{
		kind:                  kind,
		serviceID:             config.ServiceID,
		tenant:                config.TenantID,
		project:               config.ProjectID,
		executionMode:         execMode,
		sandbox:               sandboxCfg,
		handler:               config.Handler,
		stream:                config.Stream,
		thread:                config.Thread,
		events:                config.Events,
		driver:                config.Driver,
		store:                 config.Store,
		worktrees:             config.Worktrees,
		sandboxes:             config.Sandboxes,
		proxy:                 config.Proxy,
		perTurnProxyRouting:   config.PerTurnProxyRouting,
		sandboxRT:             config.SandboxRoundTripper,
		clock:                 config.Clock,
		rescan:                rescan,
		turnHeartbeatInterval: hbInterval,
		maxConcurrency:        maxConc,
		maxTurnAttempts:       maxTurnAttempts,
		model:                 strings.TrimSpace(config.Model),
		agent:                 strings.TrimSpace(config.Agent),
		logger:                logger,
		turnSlots:             turnSlots,
		disposableTurnSlots:   disposableTurnSlots,
		active:                make(map[string]*activeTurn),
		taskLocks:             make(map[string]*taskLockEntry),
		failedAttempts:        make(map[string]int),
		scanSignal:            make(chan struct{}, 1),
	}, nil
}

// Kind reports the configured servicekit.ServiceKind (opencode, claude, codex, or pi).
func (a *Adapter) Kind() servicekit.ServiceKind { return a.kind }

// Run performs startup inbox reconciliation, subscribes to the project's live
// SSE event stream (when configured), and reconciles periodically until ctx is
// cancelled. On cancellation, all active turns and driver sessions/processes
// are aborted cleanly before Run returns nil.
func (a *Adapter) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	defer func() {
		cancelRun()
		a.abortAllActive()
		a.turnWG.Wait()
		a.abortWG.Wait()
	}()

	if err := a.reconcileAsync(runCtx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	var streamWG sync.WaitGroup
	if a.stream != nil {
		streamWG.Add(1)
		go func() {
			defer streamWG.Done()
			a.runEventStreamLoop(runCtx)
		}()
	}
	defer streamWG.Wait()

	ticker := time.NewTicker(a.rescan)
	defer ticker.Stop()

	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-a.scanSignal:
			if err := a.reconcileAsync(runCtx); err != nil && runCtx.Err() == nil {
				a.logger.Warn("harness inbox reconcile failed", "driver", a.driver.Name(), "error", err)
			}
		case <-ticker.C:
			if err := a.reconcileAsync(runCtx); err != nil && runCtx.Err() == nil {
				a.logger.Warn("harness periodic inbox reconcile failed", "driver", a.driver.Name(), "error", err)
			}
		}
	}
}

// RunOnce performs one synchronous inbox scan, executing every eligible
// request assigned to this service and waiting for those turns to finish.
func (a *Adapter) RunOnce(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	items, err := a.scanAssignedRequests(ctx)
	if err != nil {
		return err
	}
	var firstErr error
	for _, item := range items {
		if item.Kind == servicekit.RequestInboxKind && !a.clock.Now().Before(item.At) {
			continue
		}
		if err := a.executeTurn(ctx, item); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (a *Adapter) reconcileAsync(ctx context.Context) error {
	if a.events != nil && a.stream == nil {
		_ = servicekit.DrainEventSource(ctx, a.events)
	}
	items, err := a.scanAssignedRequests(ctx)
	if err != nil {
		return err
	}
	for _, item := range items {
		if item.Kind == servicekit.RequestInboxKind && !a.clock.Now().Before(item.At) {
			continue
		}
		a.dispatchTurnAsync(ctx, item)
	}
	return nil
}

func (a *Adapter) dispatchTurnAsync(ctx context.Context, item api.InboxItem) {
	isDisposable := item.Kind == TurnInboxKind
	key := turnKey(item.ExecutionID, item.ActionID)
	if isDisposable {
		key = disposableTurnKey(item.TurnID)
	}
	a.mu.Lock()
	if _, exists := a.active[key]; exists {
		a.mu.Unlock()
		return
	}
	turnCtx, cancel := context.WithCancel(ctx)
	turn := &activeTurn{
		executionID: item.ExecutionID,
		actionID:    item.ActionID,
		turnID:      item.TurnID,
		threadID:    item.ThreadID,
		cancel:      cancel,
	}
	a.active[key] = turn
	a.turnWG.Add(1)
	a.mu.Unlock()

	go func() {
		defer a.turnWG.Done()
		defer func() {
			cancel()
			a.mu.Lock()
			if a.active[key] == turn {
				delete(a.active, key)
			}
			a.mu.Unlock()
		}()

		slots := a.turnSlots
		if isDisposable {
			slots = a.disposableTurnSlots
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-turnCtx.Done():
			return
		}

		var execErr error
		if isDisposable {
			execErr = a.executeDisposableTurn(turnCtx, turn, item)
		} else {
			execErr = a.executeRegisteredTurn(turnCtx, turn, item)
		}
		if execErr != nil && turnCtx.Err() == nil {
			a.logger.Error("harness turn failed; will retry on next reconcile if work remains active",
				"driver", a.driver.Name(),
				"execution_id", item.ExecutionID,
				"action_id", item.ActionID,
				"turn_id", item.TurnID,
				"thread_id", turn.threadID,
				"error", execErr,
			)
		}
	}()
}

func (a *Adapter) runEventStreamLoop(ctx context.Context) {
	backoff := 100 * time.Millisecond
	const maxBackoff = 5 * time.Second

	var lastCursor string
	for {
		if ctx.Err() != nil {
			return
		}
		stream, err := a.stream.StreamEvents(ctx, client.EventStreamRequest{
			ProjectID: string(a.project),
			Since:     lastCursor,
			Types: []string{
				"action.requested",
				"action.transition",
				"request.resolved",
				"execution.cancelled",
				"execution.failed",
				"execution.succeeded",
				"thread.cancelled",
				"thread.completed",
				"turn.queued",
				"turn.cancelled",
				"turn.expired",
			},
		})
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			a.logger.Warn("harness event stream connect failed; retrying",
				"driver", a.driver.Name(),
				"project_id", string(a.project),
				"backoff", backoff.String(),
				"error", err,
			)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = 100 * time.Millisecond

		a.triggerScan()

		for {
			evt, nextErr := stream.Next(ctx)
			if nextErr != nil {
				if ctx.Err() == nil {
					a.logger.Warn("harness event stream disconnected; reconnecting",
						"driver", a.driver.Name(),
						"project_id", string(a.project),
						"error", nextErr,
					)
				}
				_ = stream.Close()
				break
			}
			if evt.Cursor != "" {
				lastCursor = evt.Cursor
			}
			a.handleStreamEvent(evt)
		}
	}
}

func (a *Adapter) handleStreamEvent(evt api.StreamEvent) {
	switch evt.Type {
	case "action.requested", "turn.queued":
		a.triggerScan()
	case "turn.cancelled", "turn.expired":
		turnID := evt.SubjectID
		var data struct {
			TurnID string `json:"turn_id"`
		}
		if len(evt.Data) > 0 && json.Unmarshal(evt.Data, &data) == nil && data.TurnID != "" {
			turnID = data.TurnID
		}
		a.cancelByTurnID(turnID)
	case "action.transition":
		var data struct {
			ActionID string `json:"action_id"`
			State    string `json:"state"`
		}
		if len(evt.Data) > 0 && json.Unmarshal(evt.Data, &data) == nil {
			if data.State == "cancelled" || data.State == "failed" || data.State == "succeeded" {
				actionID := data.ActionID
				if actionID == "" {
					actionID = evt.SubjectID
				}
				a.cancelByAction(actionID)
			}
		}
	case "request.resolved":
		var data struct {
			ActionID    string `json:"action_id"`
			ExecutionID string `json:"execution_id"`
		}
		_ = json.Unmarshal(evt.Data, &data)
		if data.ActionID != "" {
			a.cancelByAction(data.ActionID)
		} else if data.ExecutionID != "" {
			a.cancelByExecution(data.ExecutionID)
		} else if evt.SubjectID != "" {
			a.cancelByExecution(evt.SubjectID)
			a.cancelByAction(evt.SubjectID)
		}
	case "execution.cancelled", "execution.failed", "execution.succeeded":
		execID := evt.SubjectID
		var data struct {
			ExecutionID string `json:"execution_id"`
		}
		if len(evt.Data) > 0 && json.Unmarshal(evt.Data, &data) == nil && data.ExecutionID != "" {
			execID = data.ExecutionID
		}
		a.cancelByExecution(execID)
	case "thread.cancelled", "thread.completed":
		threadID := evt.SubjectID
		var data struct {
			ThreadID string `json:"thread_id"`
		}
		if len(evt.Data) > 0 && json.Unmarshal(evt.Data, &data) == nil && data.ThreadID != "" {
			threadID = data.ThreadID
		}
		a.cancelByTask(threadID)
	}
}

func (a *Adapter) triggerScan() {
	select {
	case a.scanSignal <- struct{}{}:
	default:
	}
}

func (a *Adapter) cancelTurnsAsync(matched []*activeTurn) {
	for _, t := range matched {
		t.cancel()
		a.abortWG.Add(1)
		go func(turn *activeTurn) {
			defer a.abortWG.Done()
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				turn.abortDriver(a.driver)
			}()
			if a.sandboxes != nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					turn.releaseSandbox(a.sandboxes)
				}()
			}
			wg.Wait()
		}(t)
	}
}

func (a *Adapter) cancelMatchingTurns(match func(*activeTurn) bool) {
	var matched []*activeTurn
	a.mu.Lock()
	for _, t := range a.active {
		if match(t) {
			matched = append(matched, t)
		}
	}
	a.mu.Unlock()
	a.cancelTurnsAsync(matched)
}

func (a *Adapter) cancelByAction(actionID string) {
	if actionID == "" {
		return
	}
	a.cancelMatchingTurns(func(t *activeTurn) bool { return t.actionID == actionID })
}

func (a *Adapter) cancelByExecution(executionID string) {
	if executionID == "" {
		return
	}
	a.cancelMatchingTurns(func(t *activeTurn) bool { return t.executionID == executionID })
}

func (a *Adapter) cancelByTask(threadID string) {
	if threadID == "" {
		return
	}
	a.cancelMatchingTurns(func(t *activeTurn) bool { return t.threadID == threadID })
}

func (a *Adapter) abortAllActive() {
	a.cancelMatchingTurns(func(*activeTurn) bool { return true })
}

func (a *Adapter) cancelByTurnID(turnID string) {
	if turnID == "" {
		return
	}
	a.cancelMatchingTurns(func(t *activeTurn) bool { return t.turnID == turnID })
}

func (a *Adapter) executeTurn(ctx context.Context, scanned api.InboxItem) error {
	isDisposable := scanned.Kind == TurnInboxKind
	key := turnKey(scanned.ExecutionID, scanned.ActionID)
	if isDisposable {
		key = disposableTurnKey(scanned.TurnID)
	}
	a.mu.Lock()
	if _, exists := a.active[key]; exists {
		a.mu.Unlock()
		return nil
	}
	turnCtx, cancel := context.WithCancel(ctx)
	turn := &activeTurn{
		executionID: scanned.ExecutionID,
		actionID:    scanned.ActionID,
		turnID:      scanned.TurnID,
		threadID:    scanned.ThreadID,
		cancel:      cancel,
	}
	a.active[key] = turn
	a.mu.Unlock()
	defer func() {
		cancel()
		a.mu.Lock()
		if a.active[key] == turn {
			delete(a.active, key)
		}
		a.mu.Unlock()
	}()

	if isDisposable {
		return a.executeDisposableTurn(turnCtx, turn, scanned)
	}
	return a.executeRegisteredTurn(turnCtx, turn, scanned)
}

func (a *Adapter) executeRegisteredTurn(turnCtx context.Context, turn *activeTurn, scanned api.InboxItem) error {
	key := turnKey(scanned.ExecutionID, scanned.ActionID)
	// 1. Revalidate current execution and action state before any side effect.
	current, err := servicekit.InspectExecution(turnCtx, a.handler, scanned.ExecutionID)
	if err != nil {
		var publicErr *api.Error
		if errors.As(err, &publicErr) && publicErr.Code == api.CodeNotFound {
			a.clearFailedAttempts(key)
			return nil
		}
		return err
	}
	if current.ExecutionID != scanned.ExecutionID || current.State != "running" {
		a.clearFailedAttempts(key)
		return nil
	}
	action, ok := servicekit.CurrentAction(current, scanned.ActionID)
	if !ok || action.Kind != "request" || action.State != "running" || action.Decision != "" {
		a.clearFailedAttempts(key)
		return nil
	}
	if action.Assignment != "service/"+string(a.serviceID) {
		a.clearFailedAttempts(key)
		return nil
	}
	coding := current.WorkOrder != nil && current.WorkOrder.Version == 2
	if coding && (current.CurrentAction != action.Index || action.Version != scanned.Version || scanned.Assignment != action.Assignment || scanned.ThreadID != current.ThreadID) {
		return nil
	}
	if action.Version < scanned.Version {
		return fmt.Errorf("%w: current action version %d is behind scanned version %d", servicekit.ErrStaleVersion, action.Version, scanned.Version)
	}
	deadline := scanned.At
	if action.Deadline != nil && !action.Deadline.IsZero() {
		deadline = *action.Deadline
	}
	if !a.clock.Now().Before(deadline) {
		a.clearFailedAttempts(key)
		return nil
	}

	commentThreadID := current.ThreadID
	if commentThreadID == "" {
		commentThreadID = scanned.ThreadID
	}
	threadID := commentThreadID
	if threadID == "" {
		threadID = "exec-" + scanned.ExecutionID
	}
	a.mu.Lock()
	turn.threadID = threadID
	a.mu.Unlock()

	// 2. Derive a deadline-bounded context for this turn.
	remaining := deadline.Sub(a.clock.Now())
	if remaining <= 0 {
		a.clearFailedAttempts(key)
		return nil
	}
	callCtx, cancelCall := context.WithTimeout(turnCtx, remaining)
	defer cancelCall()

	// 3. Check durable per-action checkpoint so restarts never double-push or
	// re-run already-settled requests.
	existing, found, err := a.store.LoadAction(callCtx, a.tenant, a.project, scanned.ExecutionID, scanned.ActionID)
	if err != nil {
		return fmt.Errorf("load harness action checkpoint: %w", err)
	}
	// A visible intent can still belong to a live Git invocation. Only
	// recover the record observed after acquiring the producer's lock.
	if found && existing.Lease != nil && !existing.Resolved {
		locked, release, lockErr := a.store.LockPush(callCtx, a.tenant, a.project, scanned.ExecutionID, scanned.ActionID)
		if lockErr != nil {
			return lockErr
		}
		defer release()
		if locked.Lease == nil || !sameActionEffect(existing, locked) {
			return servicekit.ErrStaleVersion
		}
		existing = locked
	}
	if found && existing.Stage == ActionStageFailureReady {
		if existing.ThreadID != threadID {
			return servicekit.ErrStaleVersion
		}
		return a.finishFailure(callCtx, scanned, current, action, existing)
	}
	if found && (existing.Resolved || existing.Stage == ActionStageResolved) {
		a.clearFailedAttempts(key)
		return nil
	}

	// 4. Parse and validate the typed request subject before resuming or running.
	rawSubject := scanned.Subject
	if rawSubject == nil {
		rawSubject = action.Subject
	}
	var subject Subject
	if coding {
		subject, err = codingSubject(current, action, scanned)
	} else if current.WorkOrder != nil && current.WorkOrder.Version > 2 {
		err = errors.New("unsupported work order")
	} else {
		subject, err = ParseSubject(rawSubject)
	}
	if err != nil {
		a.logger.Error("harness turn rejected due to invalid subject; failing request",
			"driver", a.driver.Name(),
			"execution_id", scanned.ExecutionID,
			"action_id", scanned.ActionID,
			"thread_id", threadID,
			"error", err,
		)
		return a.failTurnTerminally(callCtx, scanned, current, action, "", threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, "invalid_subject: ", err.Error())
	}

	writesAllowed := writesWorkRefAllowed(current)
	if !writesAllowed && subject.Mode.MutatesCode() {
		refusedErr := fmt.Errorf("execution %q forbids writing to work ref (writes_work_ref=false); refusing mutating mode %q", current.ExecutionID, subject.Mode)
		a.logger.Error("harness turn rejected because execution forbids work ref writes; failing request",
			"driver", a.driver.Name(),
			"execution_id", scanned.ExecutionID,
			"action_id", scanned.ActionID,
			"thread_id", threadID,
			"mode", string(subject.Mode),
			"error", refusedErr,
		)
		return a.failTurnTerminally(callCtx, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, "writes_work_ref_forbidden: ", refusedErr.Error())
	}

	failCoding := func(cause error) error {
		return a.failTurnTerminally(callCtx, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, "coding_context: ", cause.Error())
	}
	lease := producerLease(current, action)
	if found && lease != nil && (existing.Stage != "" || existing.Pushed) && (existing.Lease == nil || *existing.Lease != *lease || existing.Branch != current.WorkOrder.WorkRef || !isValidCommitSHA(existing.Candidate)) {
		return errors.New("managed checkpoint differs from admitted attempt")
	}
	if found {
		stage := existing.Stage
		if stage == "" {
			if existing.Pushed && len(existing.Outputs) > 0 {
				stage = ActionStageOutputsReady
			} else if existing.Pushed {
				stage = ActionStagePushed
			}
		}
		switch stage {
		case ActionStagePushIntent:
			return a.reportUncertainPush(callCtx, scanned, current, action, existing)
		case ActionStageOutputsReady:
			if err := a.resolveRequest(callCtx, scanned, current, action, servicekit.DecisionPass, existing.Outputs, ""); err != nil {
				return err
			}
			a.clearFailedAttempts(key)
			existing.Stage = ActionStageResolved
			existing.Resolved = true
			existing.UpdatedAt = a.clock.Now()
			if err := a.store.SaveAction(context.WithoutCancel(callCtx), existing); err != nil {
				return fmt.Errorf("persist harness resolved checkpoint: %w", err)
			}
			return nil
		case ActionStagePushed:
			return a.finishTurnAfterPush(
				callCtx, scanned, current, action, subject,
				threadID, commentThreadID, existing.SessionID, existing.Branch, existing.Candidate,
				existing.Prompt, existing.ResponseText, existing.ToolSummary, turnMetricsSnapshot{}, existing.Pushed, "", existing.ChildID,
			)
		}
	}

	// 5. Serialize concurrent turns for the same task, and register the turn
	// with the local LLM proxy ONLY after acquiring the task lock.
	releaseTask, err := a.acquireTaskLock(callCtx, "writer:"+threadID)
	if err != nil {
		return err
	}
	defer releaseTask()

	turnRunCtx, cancelTurnRun := context.WithCancel(callCtx)
	defer cancelTurnRun()

	proxyBinding, unregisterProxy := a.proxy.RegisterTurn(turnRunCtx, scanned.ExecutionID, scanned.ActionID)
	defer unregisterProxy()

	// 6. When the execution carries an immutable admitted WorkOrder, build the
	// governed workload prompt strictly from that WorkOrder and explicitly
	// referenced KV blobs — NEVER consult live JetStream room memory or live
	// thread messages so later room chat can never alter writer instructions.
	// Keep backward-compatible fallback only for legacy executions with WorkOrder == nil.
	var taskInfo *api.ThreadReadResult
	var threadMemory string
	if current.WorkOrder == nil {
		if commentThreadID != "" {
			readTask, taskErr := a.readTask(turnRunCtx, commentThreadID)
			if taskErr == nil {
				taskInfo = &readTask
			}
		}
		if a.thread != nil && commentThreadID != "" {
			threadMemory, _, _ = a.readThreadMemory(turnRunCtx, commentThreadID)
		}
	}
	var planContent, feedbackContent, restored string
	var origins []string
	if coding {
		w := current.WorkOrder
		origins, err = a.codingOrigins(turnRunCtx, w.Pin())
		if err == nil {
			restored, err = a.codingContext(turnRunCtx, w.Pin(), w.References, w.Feedback)
		}
	} else {
		planContent, err = a.referenceText(turnRunCtx, subject.PlanKey)
	}
	if err == nil {
		feedbackContent, err = a.referenceText(turnRunCtx, subject.FeedbackKey)
	}
	if err != nil {
		return failCoding(err)
	}

	var telemetry *turnTelemetry
	recordFailedTurn := func(sessionID, prompt, response string, toolSummary []string, errText string) {
		metrics := telemetry.snapshot()
		transcriptKey := a.recordTurnTranscript(callCtx, transcriptInput{
			ExecutionID:  scanned.ExecutionID,
			ActionID:     scanned.ActionID,
			ThreadID:     commentThreadID,
			Mode:         subject.Mode,
			SessionID:    sessionID,
			Prompt:       prompt,
			Response:     response,
			ToolSummary:  toolSummary,
			Status:       TurnStatusFailed,
			ErrorText:    errText,
			DurationMs:   metrics.DurationMs,
			ToolCount:    metrics.ToolCount,
			CommandCount: metrics.CommandCount,
			Steps:        metrics.Steps,
		})
		if a.thread != nil && commentThreadID != "" {
			body := formatTurnComment(subject.Mode, TurnStatusFailed, RedactSecrets(errText))
			agentReq := BuildAgentRequest(
				body,
				transcriptKey,
				subject.Mode,
				sessionID,
				deterministicThreadFrameID("agent-failed", scanned.ExecutionID, scanned.ActionID),
				metrics.agentStats(scanned.ExecutionID),
			)
			a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, agentReq)
		}
	}
	isTurnDeadlineTimeout := func() bool {
		return errors.Is(callCtx.Err(), context.DeadlineExceeded) && turnCtx.Err() == nil
	}
	recordTimeoutIfDeadlineExceeded := func(sessionID, prompt, response string, toolSummary []string, detail string) {
		if isTurnDeadlineTimeout() {
			recordFailedTurn(sessionID, prompt, response, toolSummary, detail)
		}
	}

	// 7. Prepare execution workspace (worktree or ephemeral MCP sandbox).
	var checkout WorktreeCheckout
	var sandboxLease SandboxLease
	var hasSandbox bool
	var sandboxErrMu sync.Mutex
	var sandboxDeathErr error
	setSandboxDeath := func(err error) {
		sandboxErrMu.Lock()
		if sandboxDeathErr == nil {
			sandboxDeathErr = err
		}
		sandboxErrMu.Unlock()
	}
	getSandboxDeath := func() error {
		sandboxErrMu.Lock()
		defer sandboxErrMu.Unlock()
		return sandboxDeathErr
	}

	sandboxWriter := a.executionMode == ExecutionModeSandbox && (!coding || lease != nil)
	var manager *GitWorktreeManager
	if coding && !sandboxWriter {
		manager, err = a.pinnedManager(origins, subject.Repository)
		if err != nil {
			return failCoding(err)
		}
		detached, prepErr := manager.prepareDetached(turnRunCtx, subject.Repository, subject.BaseRef)
		if prepErr != nil {
			return failCoding(prepErr)
		}
		defer func() { _ = detached.Cleanup() }()
		checkout = WorktreeCheckout{Repository: subject.Repository, ThreadID: threadID, WorktreePath: detached.Dir, BaseCommit: detached.Commit, Branch: current.WorkOrder.WorkRef}
	} else if sandboxWriter {
		if subject.Repository != "" {
			checkout = WorktreeCheckout{
				Repository: subject.Repository,
				ThreadID:   threadID,
				Branch:     "refs/heads/work/" + threadID,
			}
		}
		if a.needsSandbox(subject) {
			sandboxReq, reqErr := a.buildSandboxRequest(scanned, subject, threadID, remaining)
			if reqErr != nil {
				return a.failTurnTerminally(callCtx, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, "sandbox_config_error: ", reqErr.Error())
			}
			if coding {
				checkout.Branch = current.WorkOrder.WorkRef
				checkout.BaseCommit = subject.BaseRef
				sandboxReq.WorkBranch = checkout.Branch
				sandboxReq.CheckoutCommit = checkout.BaseCommit
				sandboxReq.WorkAttempt = &lease.WorkAttempt
				sandboxReq.TrustedOrigins = origins
				sandboxReq.Caches = nil
			}
			lease, acqErr := a.sandboxes.Acquire(turnRunCtx, sandboxReq)
			if acqErr != nil {
				if callCtx.Err() != nil {
					recordTimeoutIfDeadlineExceeded("", "", "", nil, fmt.Sprintf("turn timed out while acquiring sandbox: %v", acqErr))
					return nil
				}
				wrapped := fmt.Errorf("acquire ephemeral sandbox: %w", acqErr)
				return a.handleTurnFailure(callCtx, existing, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, wrapped, "")
			}
			sandboxLease = lease
			hasSandbox = true
			turn.setSandboxLease(lease)
			defer turn.releaseSandbox(a.sandboxes)
			if coding && (lease.ExecutionID == "" || lease.ExecutionID == scanned.ExecutionID) {
				return failCoding(errors.New("missing distinct sandbox child identity"))
			}
			if coding {
				out, checkErr := sandboxGit(turnRunCtx, lease, a.sandboxRT, checkout.Repository, `dirty=$(git status --porcelain --ignored --untracked-files=all)
test -z "$dirty"
git rev-parse HEAD`)
				if checkErr != nil || strings.TrimSpace(out) != checkout.BaseCommit {
					return failCoding(errors.New("sandbox child checkout mismatch"))
				}
			}

			if lease.Done != nil {
				watchStop := make(chan struct{})
				var watchWG sync.WaitGroup
				defer func() {
					close(watchStop)
					watchWG.Wait()
				}()
				watchWG.Add(1)
				go func() {
					defer watchWG.Done()
					select {
					case <-lease.Done:
						var cause error
						if lease.Err != nil {
							cause = lease.Err()
						}
						if cause == nil {
							cause = ErrSandboxTerminated
						} else if !errors.Is(cause, ErrSandboxTerminated) {
							cause = fmt.Errorf("%w: %v", ErrSandboxTerminated, cause)
						}
						setSandboxDeath(cause)
						cancelTurnRun()
						turn.abortDriver(a.driver)
					case <-watchStop:
					case <-turnRunCtx.Done():
					}
				}()
			}
		}
	} else if subject.Repository != "" {
		if a.worktrees == nil {
			wtErr := fmt.Errorf("harness request names repository %q but no worktree manager is configured", subject.Repository)
			return a.failTurnTerminally(callCtx, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, "worktree_config_error: ", wtErr.Error())
		}
		a.logger.Info("harness preparing task worktree",
			"driver", a.driver.Name(),
			"execution_id", scanned.ExecutionID,
			"action_id", scanned.ActionID,
			"thread_id", threadID,
			"repository", subject.Repository,
			"base_ref", subject.BaseRef,
		)
		checkout, err = a.worktrees.Prepare(turnRunCtx, subject.Repository, threadID, subject.BaseRef)
		if err != nil {
			if callCtx.Err() != nil {
				recordTimeoutIfDeadlineExceeded("", "", "", nil, fmt.Sprintf("turn timed out while preparing task worktree: %v", err))
				return nil
			}
			if errors.Is(err, ErrBaseRefUnborn) {
				redactedErr := RedactSecrets(err.Error())
				a.publishProgress(context.WithoutCancel(callCtx), scanned.ExecutionID, scanned.ActionID, threadID, "", string(subject.Mode), "worktree_failed", redactedErr, 0)
				recordFailedTurn("", "", "", nil, err.Error())
				note := truncateString("worktree_base_ref_unborn: "+redactedErr, maxResolveNoteBytes)
				return a.claimFailure(callCtx, scanned, current, action, ActionRecord{ThreadID: threadID}, note)
			}
			wrapped := fmt.Errorf("prepare task worktree: %w", err)
			return a.handleTurnFailure(callCtx, existing, scanned, current, action, subject.Mode, threadID, commentThreadID, "", "", "", nil, turnMetricsSnapshot{}, wrapped, "")
		}
	}

	// 8. Determine session reuse vs fresh session from durable task state.
	var existingThreadState ThreadState
	var hasThreadState bool
	if !coding {
		existingThreadState, hasThreadState, err = a.store.LoadTask(turnRunCtx, a.tenant, a.project, threadID)
	}
	if err != nil {
		if callCtx.Err() != nil {
			recordTimeoutIfDeadlineExceeded("", "", "", nil, fmt.Sprintf("turn timed out loading task state: %v", err))
			return nil
		}
		wrapped := fmt.Errorf("load harness task state: %w", err)
		recordFailedTurn("", "", "", nil, wrapped.Error())
		return wrapped
	}

	resumeSessionID, freshSession, freshReason := resolveSessionChoice(existingThreadState, hasThreadState, subject)
	if !freshSession && resumeSessionID != "" {
		turn.setSessionID(resumeSessionID)
	}

	var sessionBindMu sync.Mutex
	var unbindSession func()
	bindSession := func(sid string) {
		sid = strings.TrimSpace(sid)
		if sid == "" {
			return
		}
		sessionBindMu.Lock()
		prev := turn.getSessionID()
		if prev == sid && unbindSession != nil {
			sessionBindMu.Unlock()
			return
		}
		if unbindSession != nil {
			unbindSession()
		}
		turn.setSessionID(sid)
		unbindSession = a.proxy.BindSession(sid, scanned.ExecutionID, scanned.ActionID)
		sessionBindMu.Unlock()
		if !coding {
			a.saveTaskSessionState(context.WithoutCancel(callCtx), threadID, sid, existingThreadState, hasThreadState, subject, checkout, false)
		}
	}
	defer func() {
		sessionBindMu.Lock()
		fn := unbindSession
		unbindSession = nil
		sessionBindMu.Unlock()
		if fn != nil {
			fn()
		}
	}()

	if !freshSession && resumeSessionID != "" {
		bindSession(resumeSessionID)
		a.logger.Info("harness reusing session",
			"driver", a.driver.Name(),
			"thread_id", threadID,
			"session_id", resumeSessionID,
			"mode", string(subject.Mode),
		)
	} else {
		a.logger.Info("harness starting fresh session",
			"driver", a.driver.Name(),
			"thread_id", threadID,
			"mode", string(subject.Mode),
			"reason", freshReason,
		)
	}

	if deathErr := getSandboxDeath(); deathErr != nil && callCtx.Err() == nil {
		turn.abortDriver(a.driver)
		return a.handleSandboxFailure(callCtx, scanned, current, action, subject, threadID, commentThreadID, turn.getSessionID(), "", turnMetricsSnapshot{}, deathErr)
	}
	if callCtx.Err() != nil {
		timedOut := isTurnDeadlineTimeout()
		turn.cancelAndAbort(a.driver)
		if timedOut {
			recordFailedTurn(turn.getSessionID(), "", "", nil, "turn timed out before dispatching harness prompt")
		}
		return nil
	}

	// 9. Build turn prompt & TurnRequest.
	prompt := buildPrompt(a.driver.Name(), subject, taskInfo, current, checkout, planContent, feedbackContent, threadMemory)
	if coding {
		prompt = RedactSecrets(prompt + "\nEffective detached checkout: " + checkout.BaseCommit + ". Do not push.\n" + restored)
	}
	titleForLabel := ""
	if current.WorkOrder != nil && strings.TrimSpace(current.WorkOrder.Title) != "" {
		titleForLabel = strings.TrimSpace(current.WorkOrder.Title)
	} else if taskInfo != nil && strings.TrimSpace(taskInfo.Title) != "" {
		titleForLabel = strings.TrimSpace(taskInfo.Title)
	}
	sessionTitle := "kodema:" + threadID
	if titleForLabel != "" {
		sessionTitle = fmt.Sprintf("kodema:%s %s", threadID, titleForLabel)
	}

	var mcpServers map[string]MCPServerConfig
	if hasSandbox {
		mcpCfg := MCPServerConfig{
			Name:    "sandbox",
			Type:    "remote",
			URL:     sandboxLease.EndpointURL,
			Headers: map[string]string{"Authorization": "Bearer " + sandboxLease.BearerToken},
			Enabled: true,
		}
		mcpServers = map[string]MCPServerConfig{mcpCfg.Name: mcpCfg}
	}

	turnReq := TurnRequest{
		ExecutionID:         scanned.ExecutionID,
		ActionID:            scanned.ActionID,
		ThreadID:            threadID,
		Mode:                subject.Mode,
		Prompt:              prompt,
		SessionID:           resumeSessionID,
		FreshSession:        freshSession,
		SessionTitle:        sessionTitle,
		Workdir:             checkout.WorktreePath,
		Model:               a.model,
		Agent:               a.agent,
		PerTurnProxyRouting: a.perTurnProxyRouting,
		Proxy:               proxyBinding,
	}
	if coding {
		turnReq.CheckoutCommit = checkout.BaseCommit
	}
	if coding && lease == nil {
		if DriverReadOnlyPolicy(a.driver.Name()) != ReadOnlyPolicyConfinedTools {
			return failCoding(errors.New("repository inspection tools unavailable"))
		}
		ws, wsErr := NewReadOnlyWorkspace(checkout.WorktreePath, checkout.BaseCommit)
		if wsErr != nil {
			return failCoding(wsErr)
		}
		ro, roErr := StartReadOnlyMCPServer(turnRunCtx, ws)
		if roErr != nil {
			return failCoding(roErr)
		}
		defer func() { _ = ro.Close(context.Background()) }()
		turnReq.ReadOnly = true
		turnReq.ReadOnlyWorkspace = ws
		turnReq.MCPServers = map[string]MCPServerConfig{ReadOnlyMCPServerName: ro.MCPConfig(ws.Dir())}
	}
	if sandboxWriter {
		turnReq.Workdir = ""
		if hasSandbox {
			turnReq.MCPServers = mcpServers
		}
		turnReq.DisabledTools = append([]string(nil), a.sandbox.DisabledLocalTools...)
	}

	a.publishProgress(turnRunCtx, scanned.ExecutionID, scanned.ActionID, threadID, turn.getSessionID(), string(subject.Mode), "started", "", 0)

	// 10. Execute turn via Driver with live event streaming -> event.publish,
	// plus live thread room presence, coalesced deltas, and mid-flight steer/pause watching.
	var deltaCoalescer *DeltaCoalescer
	var closeDeltaOnce sync.Once
	closeDelta := func() {}
	if a.thread != nil && commentThreadID != "" {
		a.publishThreadFrameBestEffort(turnRunCtx, commentThreadID, true, BuildPresenceRequest("running", scanned.ExecutionID, string(subject.Mode)))
		defer func() {
			idleCtx, cancelIdle := context.WithTimeout(context.WithoutCancel(callCtx), defaultThreadPublishTimeout)
			defer cancelIdle()
			a.publishThreadFrameBestEffort(idleCtx, commentThreadID, true, BuildPresenceRequest("idle", scanned.ExecutionID, string(subject.Mode)))
		}()
		deltaCoalescer = NewDeltaCoalescer(DeltaCoalescerConfig{
			Publish: func(pubCtx context.Context, req api.ThreadPublishRequest) error {
				pubTimeoutCtx, cancel := context.WithTimeout(pubCtx, defaultThreadPublishTimeout)
				defer cancel()
				_, pubErr := a.thread.PublishThreadFrame(pubTimeoutCtx, client.ThreadPublishOptions{
					ProjectID: string(a.project),
					ThreadID:  commentThreadID,
					Ephemeral: true,
					Request:   req,
				})
				if pubErr != nil && pubCtx.Err() == nil {
					a.logger.Warn("harness best-effort thread delta publish failed",
						"driver", a.driver.Name(),
						"execution_id", scanned.ExecutionID,
						"thread_id", commentThreadID,
						"error", pubErr,
					)
				}
				return pubErr
			},
			Meta: map[string]string{
				"execution_id": scanned.ExecutionID,
				"mode":         string(subject.Mode),
			},
			BaseContext: turnRunCtx,
		})
		closeDelta = func() {
			closeDeltaOnce.Do(func() {
				flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(callCtx), defaultThreadPublishTimeout)
				defer cancelFlush()
				_ = deltaCoalescer.Close(flushCtx)
			})
		}
		defer closeDelta()
	}

	telemetry = newTurnTelemetry(a.clock)
	onEvent := func(evt TurnEvent) {
		if sid := strings.TrimSpace(evt.SessionID); sid != "" {
			bindSession(sid)
		}
		sid := evt.SessionID
		if sid == "" {
			sid = turn.getSessionID()
		}
		emitActivity := func(phase, toolName, toolID, status, detail, progressPhase, progressDetail string) {
			ts := a.clock.Now().UTC().Format(time.RFC3339)
			seq, resolvedTool := telemetry.record(phase, toolName, toolID, status, detail, ts)
			if seq > maxLiveStreamEvents {
				return
			}
			a.publishProgress(turnRunCtx, scanned.ExecutionID, scanned.ActionID, threadID, sid, string(subject.Mode), progressPhase, progressDetail, int64(seq))
			if a.thread != nil && commentThreadID != "" && turnRunCtx.Err() == nil {
				actReq := BuildActivityRequest(ActivityFrameInput{
					ExecutionID: scanned.ExecutionID,
					ActionID:    scanned.ActionID,
					Mode:        subject.Mode,
					Phase:       phase,
					Tool:        resolvedTool,
					ToolID:      toolID,
					Status:      status,
					Seq:         seq,
					Detail:      detail,
				})
				a.publishThreadFrameBestEffort(turnRunCtx, commentThreadID, true, actReq)
			}
		}
		switch evt.Type {
		case TurnEventText:
			if deltaCoalescer != nil {
				text := evt.Text
				if text == "" {
					text = evt.Message
				}
				deltaCoalescer.Push(text)
			}
		case TurnEventToolUse:
			toolName := strings.TrimSpace(evt.ToolName)
			progressDetail := toolName
			if evt.Message != "" {
				if progressDetail != "" {
					progressDetail += ": " + evt.Message
				} else {
					progressDetail = evt.Message
				}
			}
			actDetail := strings.TrimSpace(evt.Message)
			if actDetail == "" {
				actDetail = strings.TrimSpace(evt.Text)
			}
			emitActivity("tool_use", toolName, evt.ToolID, "running", actDetail, "tool_use", progressDetail)
		case TurnEventToolResult:
			toolName := strings.TrimSpace(evt.ToolName)
			progressDetail := toolName
			status := "ok"
			if evt.IsError {
				progressDetail += " (error)"
				status = "error"
			}
			actDetail := strings.TrimSpace(evt.Message)
			if actDetail == "" {
				actDetail = strings.TrimSpace(evt.Text)
			}
			emitActivity("tool_result", toolName, evt.ToolID, status, actDetail, "tool_result", progressDetail)
		case TurnEventProgress:
			if msg := strings.TrimSpace(evt.Message); msg != "" {
				status := "running"
				if evt.IsError {
					status = "error"
				}
				emitActivity("progress", "", "", status, msg, "progress", msg)
			}
		case TurnEventError:
			msg := strings.TrimSpace(evt.Message)
			if msg == "" {
				msg = strings.TrimSpace(evt.Text)
			}
			if msg != "" {
				emitActivity("error", evt.ToolName, evt.ToolID, "error", msg, "stream_error", msg)
			}
		}
	}

	// Governed execution actions never accept untrusted room-frame steer/pause
	// directives. Chat permissions cannot steer or cancel a governed writer;
	// execution cancellation flows strictly through execution authority.
	var resp TurnResult
	resp, err = a.driver.RunTurn(turnRunCtx, turnReq, onEvent)
	if sid := strings.TrimSpace(resp.SessionID); sid != "" {
		bindSession(sid)
	}
	closeDelta()

	sessionID := turn.getSessionID()
	if sessionID == "" {
		sessionID = strings.TrimSpace(resp.SessionID)
	}

	if err != nil {
		if deathErr := getSandboxDeath(); deathErr != nil && callCtx.Err() == nil {
			turn.abortDriver(a.driver)
			return a.handleSandboxFailure(callCtx, scanned, current, action, subject, threadID, commentThreadID, sessionID, prompt, telemetry.snapshot(), deathErr)
		}
		if callCtx.Err() != nil {
			timedOut := isTurnDeadlineTimeout()
			turn.cancelAndAbort(a.driver)
			if timedOut {
				recordFailedTurn(sessionID, prompt, resp.Text, resp.ToolSummary, fmt.Sprintf("turn timed out during %s execution: %v", a.driver.Name(), err))
			}
			return nil
		}
		if errors.Is(err, ErrBudgetExceeded) || proxyBinding.IsBudgetExceeded() {
			a.logger.Warn("harness turn exceeded LLM budget; marking task for fresh session and failing request",
				"driver", a.driver.Name(),
				"execution_id", scanned.ExecutionID,
				"action_id", scanned.ActionID,
				"thread_id", threadID,
				"session_id", sessionID,
				"mode", string(subject.Mode),
				"error", err,
			)
			redactedErr := RedactSecrets(err.Error())
			metrics := telemetry.snapshot()
			if !coding {
				a.markTaskNeedsFreshSession(context.WithoutCancel(callCtx), threadID, sessionID, subject, checkout)
			}
			a.publishProgress(context.WithoutCancel(callCtx), scanned.ExecutionID, scanned.ActionID, threadID, sessionID, string(subject.Mode), "budget_exceeded", redactedErr, 0)
			transcriptKey := a.recordTurnTranscript(callCtx, transcriptInput{
				ExecutionID:  scanned.ExecutionID,
				ActionID:     scanned.ActionID,
				ThreadID:     commentThreadID,
				Mode:         subject.Mode,
				SessionID:    sessionID,
				Prompt:       prompt,
				Response:     resp.Text,
				ToolSummary:  resp.ToolSummary,
				Status:       TurnStatusBudgetExceeded,
				ErrorText:    err.Error(),
				DurationMs:   metrics.DurationMs,
				ToolCount:    metrics.ToolCount,
				CommandCount: metrics.CommandCount,
				Steps:        metrics.Steps,
			})
			if a.thread != nil && commentThreadID != "" {
				body := formatTurnComment(subject.Mode, TurnStatusBudgetExceeded, redactedErr)
				agentReq := BuildAgentRequest(
					body,
					transcriptKey,
					subject.Mode,
					sessionID,
					deterministicThreadFrameID("agent-budget", scanned.ExecutionID, scanned.ActionID),
					metrics.agentStats(scanned.ExecutionID),
				)
				a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, agentReq)
			}
			note := truncateString("budget_exceeded: "+redactedErr, maxResolveNoteBytes)
			return a.claimFailure(callCtx, scanned, current, action, ActionRecord{ThreadID: threadID, SessionID: sessionID, TranscriptKey: transcriptKey}, note)
		}
		proxyNonTransient, _ := proxyBinding.LastNonTransientError()
		return a.handleTurnFailure(callCtx, existing, scanned, current, action, subject.Mode, threadID, commentThreadID, sessionID, prompt, resp.Text, resp.ToolSummary, telemetry.snapshot(), err, proxyNonTransient)
	}

	if deathErr := getSandboxDeath(); deathErr != nil && callCtx.Err() == nil {
		turn.abortDriver(a.driver)
		return a.handleSandboxFailure(callCtx, scanned, current, action, subject, threadID, commentThreadID, sessionID, prompt, telemetry.snapshot(), deathErr)
	}
	if callCtx.Err() != nil {
		timedOut := isTurnDeadlineTimeout()
		turn.cancelAndAbort(a.driver)
		if timedOut {
			recordFailedTurn(sessionID, prompt, resp.Text, resp.ToolSummary, fmt.Sprintf("turn timed out after %s response before finalizing", a.driver.Name()))
		}
		return nil
	}

	if !coding && sessionID != "" {
		a.saveTaskSessionState(context.WithoutCancel(callCtx), threadID, sessionID, existingThreadState, hasThreadState, subject, checkout, false)
	}

	// 11. The managed path has an exact lease, including after ref rotation.
	// Only legacy requests derive a work branch from the thread ID.
	var branch, candidate string
	var pushed bool
	if lease != nil {
		// No provider work runs under this lock. A competing worker may
		// already have checkpointed a decision while our provider ran.
		locked, release, lockErr := a.store.LockPush(turnRunCtx, a.tenant, a.project, scanned.ExecutionID, scanned.ActionID)
		if lockErr != nil {
			return lockErr
		}
		defer release()
		if locked.Stage != "" || locked.Pushed || locked.Resolved {
			return servicekit.ErrStaleVersion
		}
		refreshed, inspectErr := servicekit.InspectExecution(turnRunCtx, a.handler, current.ExecutionID)
		if inspectErr != nil {
			return inspectErr
		}
		if !sameCodingRequest(current, refreshed, action) {
			return servicekit.ErrStaleVersion
		}
		current = refreshed
		branch = checkout.Branch
		if hasSandbox {
			candidate, err = sandboxCandidate(turnRunCtx, sandboxLease, a.sandboxRT, checkout)
		} else {
			candidate, err = manager.stageCandidate(turnRunCtx, checkout)
		}
		if err != nil {
			return failCoding(err)
		}
		pushed = candidate != lease.CheckoutCommit
		if !pushed && lease.OldTip == "" {
			return failCoding(errors.New("unborn work ref requires a new candidate"))
		}
		record := ActionRecord{
			TenantID: a.tenant, ProjectID: a.project, ExecutionID: scanned.ExecutionID,
			ActionID: scanned.ActionID, ThreadID: threadID, SessionID: sessionID,
			Stage: ActionStagePushIntent, Prompt: RedactSecrets(prompt),
			ResponseText: RedactSecrets(resp.Text), ToolSummary: RedactSlice(resp.ToolSummary),
			Branch: branch, Candidate: candidate, Lease: lease,
			ChildID: sandboxLease.ExecutionID, UpdatedAt: a.clock.Now(),
		}
		if pushed {
			if err = a.store.SaveAction(turnRunCtx, record); err != nil {
				return fmt.Errorf("record push intent: %w", err)
			}
			if hasSandbox {
				err = sandboxPush(turnRunCtx, sandboxLease, a.sandboxRT, checkout, record)
			} else {
				err = manager.pushCandidate(turnRunCtx, checkout, record)
			}
			if err != nil {
				return a.reportUncertainPush(callCtx, scanned, current, action, record)
			}
		}
		record.Stage = ActionStagePushed
		record.Pushed = pushed
		if err = a.store.SaveAction(context.WithoutCancel(callCtx), record); err != nil {
			return fmt.Errorf("confirm managed push: %w", err)
		}
	} else if subject.Mode.MutatesCode() && writesAllowed && a.executionMode == ExecutionModeSandbox && hasSandbox {
		commitMsg := fmt.Sprintf("%s(%s): %s", a.driver.Name(), subject.Mode, threadID)
		if titleForLabel != "" {
			commitMsg = fmt.Sprintf("%s(%s): %s (%s)", a.driver.Name(), subject.Mode, titleForLabel, threadID)
		}
		var pushRes WorktreePushResult
		var pushErr error
		if committer, ok := a.sandboxes.(SandboxCommitter); ok {
			pushRes, pushErr = committer.CommitAndPush(turnRunCtx, sandboxLease, subject.Repository, threadID, commitMsg)
		} else {
			pushRes, pushErr = CommitAndPushViaSandboxMCP(turnRunCtx, sandboxLease, subject.Repository, threadID, commitMsg, a.sandboxRT)
		}
		if pushErr != nil {
			if deathErr := getSandboxDeath(); deathErr != nil && callCtx.Err() == nil {
				turn.abortDriver(a.driver)
				return a.handleSandboxFailure(callCtx, scanned, current, action, subject, threadID, commentThreadID, sessionID, prompt, telemetry.snapshot(), deathErr)
			}
			if callCtx.Err() != nil {
				timedOut := isTurnDeadlineTimeout()
				turn.cancelAndAbort(a.driver)
				if timedOut {
					recordFailedTurn(sessionID, prompt, resp.Text, resp.ToolSummary, fmt.Sprintf("turn timed out while pushing task branch from sandbox: %v", pushErr))
				}
				return nil
			}
			wrapped := fmt.Errorf("commit and push task branch from sandbox: %w", pushErr)
			return a.handleTurnFailure(callCtx, existing, scanned, current, action, subject.Mode, threadID, commentThreadID, sessionID, prompt, resp.Text, resp.ToolSummary, telemetry.snapshot(), wrapped, "")
		}
		branch = pushRes.Branch
		candidate = pushRes.Candidate
		pushed = true

		if a.thread != nil && commentThreadID != "" && (pushRes.Committed || pushRes.Candidate != "") {
			baseCommit := pushRes.BaseCommit
			if baseCommit == "" {
				baseCommit = checkout.BaseCommit
			}
			diffReq := BuildDiffRequest(
				pushRes.Branch,
				baseCommit,
				pushRes.Candidate,
				pushRes.FilesChanged,
				pushRes.LinesAdded,
				pushRes.LinesDeleted,
				deterministicThreadFrameID("diff", scanned.ExecutionID, scanned.ActionID),
			)
			a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, diffReq)
		}

		if err := a.store.SaveAction(context.WithoutCancel(callCtx), ActionRecord{
			TenantID:     a.tenant,
			ProjectID:    a.project,
			ExecutionID:  scanned.ExecutionID,
			ActionID:     scanned.ActionID,
			ThreadID:     threadID,
			SessionID:    sessionID,
			Stage:        ActionStagePushed,
			Prompt:       RedactSecrets(prompt),
			ResponseText: RedactSecrets(resp.Text),
			ToolSummary:  RedactSlice(resp.ToolSummary),
			Branch:       branch,
			Candidate:    candidate,
			Pushed:       true,
			UpdatedAt:    a.clock.Now(),
		}); err != nil {
			return fmt.Errorf("persist harness pushed checkpoint: %w", err)
		}
	} else if subject.Mode.MutatesCode() && writesAllowed && checkout.WorktreePath != "" {
		commitMsg := fmt.Sprintf("%s(%s): %s", a.driver.Name(), subject.Mode, threadID)
		if titleForLabel != "" {
			commitMsg = fmt.Sprintf("%s(%s): %s (%s)", a.driver.Name(), subject.Mode, titleForLabel, threadID)
		}
		pushRes, pushErr := a.worktrees.CommitAndPush(turnRunCtx, checkout, commitMsg)
		if pushErr != nil {
			if callCtx.Err() != nil {
				timedOut := isTurnDeadlineTimeout()
				turn.cancelAndAbort(a.driver)
				if timedOut {
					recordFailedTurn(sessionID, prompt, resp.Text, resp.ToolSummary, fmt.Sprintf("turn timed out while pushing task branch: %v", pushErr))
				}
				return nil
			}
			wrapped := fmt.Errorf("commit and push task branch: %w", pushErr)
			return a.handleTurnFailure(callCtx, existing, scanned, current, action, subject.Mode, threadID, commentThreadID, sessionID, prompt, resp.Text, resp.ToolSummary, telemetry.snapshot(), wrapped, "")
		}
		branch = pushRes.Branch
		candidate = pushRes.Candidate
		pushed = true

		if a.thread != nil && commentThreadID != "" && (pushRes.Committed || pushRes.Candidate != "") {
			baseCommit := pushRes.BaseCommit
			if baseCommit == "" {
				baseCommit = checkout.BaseCommit
			}
			diffReq := BuildDiffRequest(
				pushRes.Branch,
				baseCommit,
				pushRes.Candidate,
				pushRes.FilesChanged,
				pushRes.LinesAdded,
				pushRes.LinesDeleted,
				deterministicThreadFrameID("diff", scanned.ExecutionID, scanned.ActionID),
			)
			a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, diffReq)
		}

		if err := a.store.SaveAction(context.WithoutCancel(callCtx), ActionRecord{
			TenantID:     a.tenant,
			ProjectID:    a.project,
			ExecutionID:  scanned.ExecutionID,
			ActionID:     scanned.ActionID,
			ThreadID:     threadID,
			SessionID:    sessionID,
			Stage:        ActionStagePushed,
			Prompt:       RedactSecrets(prompt),
			ResponseText: RedactSecrets(resp.Text),
			ToolSummary:  RedactSlice(resp.ToolSummary),
			Branch:       branch,
			Candidate:    candidate,
			Pushed:       true,
			UpdatedAt:    a.clock.Now(),
		}); err != nil {
			return fmt.Errorf("persist harness pushed checkpoint: %w", err)
		}
	} else if checkout.Branch != "" && subject.Mode != ModeChat {
		branch = checkout.Branch
	}

	return a.finishTurnAfterPush(callCtx, scanned, current, action, subject, threadID, commentThreadID, sessionID, branch, candidate, prompt, resp.Text, resp.ToolSummary, telemetry.snapshot(), pushed, "", sandboxLease.ExecutionID)
}

func resolveSessionChoice(existing ThreadState, found bool, subject Subject) (sessionID string, fresh bool, reason string) {
	hasExisting := found && strings.TrimSpace(existing.SessionID) != ""
	switch subject.Session {
	case SessionFresh:
		return "", true, "explicit_fresh"
	case SessionReuse:
		if !hasExisting {
			return "", true, "new"
		}
		return existing.SessionID, false, ""
	default:
		switch {
		case !hasExisting:
			return "", true, "new"
		case subject.Mode == ModeFix:
			return "", true, "mode_fix"
		case existing.NeedsFreshSession:
			return "", true, "post_budget_exceeded"
		default:
			return existing.SessionID, false, ""
		}
	}
}

func (a *Adapter) saveTaskSessionState(
	ctx context.Context,
	threadID, sessionID string,
	existing ThreadState,
	hadExisting bool,
	subject Subject,
	checkout WorktreeCheckout,
	needsFresh bool,
) {
	if strings.TrimSpace(sessionID) == "" {
		return
	}
	repo := subject.Repository
	if repo == "" && hadExisting {
		repo = existing.Repository
	}
	worktreePath := checkout.WorktreePath
	if worktreePath == "" && hadExisting {
		worktreePath = existing.WorktreePath
	}
	branch := checkout.Branch
	if branch == "" && hadExisting {
		branch = existing.Branch
	}
	state := ThreadState{
		TenantID:          a.tenant,
		ProjectID:         a.project,
		ThreadID:          threadID,
		SessionID:         sessionID,
		NeedsFreshSession: needsFresh,
		Repository:        repo,
		WorktreePath:      worktreePath,
		Branch:            branch,
		UpdatedAt:         a.clock.Now(),
	}
	_ = a.store.SaveTask(ctx, state)
}

func (a *Adapter) markTaskNeedsFreshSession(
	ctx context.Context,
	threadID, sessionID string,
	subject Subject,
	checkout WorktreeCheckout,
) {
	state, found, err := a.store.LoadTask(ctx, a.tenant, a.project, threadID)
	if err != nil {
		return
	}
	if !found {
		if strings.TrimSpace(sessionID) == "" {
			return
		}
		state = ThreadState{
			TenantID:     a.tenant,
			ProjectID:    a.project,
			ThreadID:     threadID,
			SessionID:    sessionID,
			Repository:   subject.Repository,
			WorktreePath: checkout.WorktreePath,
			Branch:       checkout.Branch,
		}
	}
	state.NeedsFreshSession = true
	state.UpdatedAt = a.clock.Now()
	_ = a.store.SaveTask(ctx, state)
}

func (a *Adapter) needsSandbox(subject Subject) bool {
	if subject.Mode.MutatesCode() {
		return true
	}
	return strings.TrimSpace(subject.SandboxImage) != ""
}

func (a *Adapter) buildSandboxRequest(
	scanned api.InboxItem,
	subject Subject,
	threadID string,
	timeout time.Duration,
) (SandboxRequest, error) {
	image := strings.TrimSpace(subject.SandboxImage)
	if image == "" {
		image = a.sandbox.DefaultSandboxImage
	}
	if image == "" {
		return SandboxRequest{}, fmt.Errorf("harness sandbox mode requires subject.sandbox_image or --sandbox-default-image for mode %q", subject.Mode)
	}
	caches := subject.SandboxCaches
	if len(caches) == 0 && len(a.sandbox.DefaultSandboxCaches) > 0 {
		caches = append([]string(nil), a.sandbox.DefaultSandboxCaches...)
	}
	mem := strings.TrimSpace(subject.SandboxMemory)
	if mem == "" {
		mem = a.sandbox.DefaultSandboxMemory
	}
	cpu := strings.TrimSpace(subject.SandboxCPU)
	if cpu == "" {
		cpu = a.sandbox.DefaultSandboxCPU
	}
	workBranch := ""
	if subject.Repository != "" {
		workBranch = "refs/heads/work/" + threadID
	}
	return SandboxRequest{
		TenantID:    a.tenant,
		ProjectID:   a.project,
		ThreadID:    threadID,
		ExecutionID: scanned.ExecutionID,
		ActionID:    scanned.ActionID,
		Image:       image,
		Repository:  subject.Repository,
		BaseRef:     subject.BaseRef,
		WorkBranch:  workBranch,
		Caches:      caches,
		Memory:      mem,
		CPU:         cpu,
		Port:        a.sandbox.SandboxPort,
		Timeout:     timeout,
	}, nil
}

func (a *Adapter) handleSandboxFailure(
	callCtx context.Context,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	subject Subject,
	threadID, commentThreadID, sessionID, prompt string,
	metrics turnMetricsSnapshot,
	deathErr error,
) error {
	redactedErr := RedactSecrets(deathErr.Error())
	a.publishProgress(context.WithoutCancel(callCtx), scanned.ExecutionID, scanned.ActionID, threadID, sessionID, string(subject.Mode), "sandbox_failed", redactedErr, 0)
	transcriptKey := a.recordTurnTranscript(callCtx, transcriptInput{
		ExecutionID:  scanned.ExecutionID,
		ActionID:     scanned.ActionID,
		ThreadID:     commentThreadID,
		Mode:         subject.Mode,
		SessionID:    sessionID,
		Prompt:       prompt,
		Status:       TurnStatusFailed,
		ErrorText:    deathErr.Error(),
		DurationMs:   metrics.DurationMs,
		ToolCount:    metrics.ToolCount,
		CommandCount: metrics.CommandCount,
		Steps:        metrics.Steps,
	})
	if a.thread != nil && commentThreadID != "" {
		body := formatTurnComment(subject.Mode, TurnStatusFailed, redactedErr)
		agentReq := BuildAgentRequest(
			body,
			transcriptKey,
			subject.Mode,
			sessionID,
			deterministicThreadFrameID("agent-sandbox-failed", scanned.ExecutionID, scanned.ActionID),
			metrics.agentStats(scanned.ExecutionID),
		)
		a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, agentReq)
	}
	note := truncateString("sandbox_terminated: "+redactedErr, maxResolveNoteBytes)
	return a.claimFailure(callCtx, scanned, current, action, ActionRecord{ThreadID: threadID, SessionID: sessionID, TranscriptKey: transcriptKey}, note)
}

func (a *Adapter) handleTurnFailure(
	callCtx context.Context,
	existing ActionRecord,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	mode Mode,
	threadID, commentThreadID, sessionID, prompt, responseText string,
	toolSummary []string,
	metrics turnMetricsSnapshot,
	turnErr error,
	proxyNonTransient string,
) error {
	detail := turnErr.Error()
	if proxyNonTransient != "" && !strings.Contains(strings.ToLower(detail), strings.ToLower(proxyNonTransient)) {
		detail = fmt.Sprintf("%s (LLM proxy: %s)", detail, proxyNonTransient)
	}
	if proxyNonTransient != "" || IsNonTransientTurnError(turnErr) {
		a.logger.Error("harness turn failed with non-transient error; failing request",
			"driver", a.driver.Name(),
			"execution_id", scanned.ExecutionID,
			"action_id", scanned.ActionID,
			"thread_id", threadID,
			"session_id", sessionID,
			"mode", string(mode),
			"error", RedactSecrets(detail),
		)
		return a.failTurnTerminally(
			callCtx, scanned, current, action, mode,
			threadID, commentThreadID, sessionID, prompt, responseText, toolSummary, metrics,
			"turn_failed: ", detail,
		)
	}

	attempts, err := a.recordTransientFailureAttempt(callCtx, existing, scanned, threadID, sessionID)
	if err != nil {
		return fmt.Errorf("persist harness failure attempt: %w", err)
	}
	if attempts >= a.maxTurnAttempts {
		exhaustedDetail := fmt.Sprintf("%s (after %d attempts)", detail, attempts)
		a.logger.Error("harness turn exhausted retry limit; failing request",
			"driver", a.driver.Name(),
			"execution_id", scanned.ExecutionID,
			"action_id", scanned.ActionID,
			"thread_id", threadID,
			"session_id", sessionID,
			"mode", string(mode),
			"attempts", attempts,
			"max_attempts", a.maxTurnAttempts,
			"error", RedactSecrets(detail),
		)
		return a.failTurnTerminally(
			callCtx, scanned, current, action, mode,
			threadID, commentThreadID, sessionID, prompt, responseText, toolSummary, metrics,
			"turn_failed: ", exhaustedDetail,
		)
	}

	a.logger.Error("harness turn failed",
		"driver", a.driver.Name(),
		"execution_id", scanned.ExecutionID,
		"action_id", scanned.ActionID,
		"thread_id", threadID,
		"session_id", sessionID,
		"mode", string(mode),
		"attempt", attempts,
		"max_attempts", a.maxTurnAttempts,
		"error", RedactSecrets(detail),
	)
	a.publishProgress(context.WithoutCancel(callCtx), scanned.ExecutionID, scanned.ActionID, threadID, sessionID, string(mode), "failed", RedactSecrets(detail), 0)
	return turnErr
}

func (a *Adapter) failTurnTerminally(
	callCtx context.Context,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	mode Mode,
	threadID, commentThreadID, sessionID, prompt, responseText string,
	toolSummary []string,
	metrics turnMetricsSnapshot,
	notePrefix string,
	detailText string,
) error {
	redactedDetail := RedactSecrets(detailText)
	a.publishProgress(context.WithoutCancel(callCtx), scanned.ExecutionID, scanned.ActionID, threadID, sessionID, string(mode), "failed", redactedDetail, 0)
	transcriptKey := a.recordTurnTranscript(callCtx, transcriptInput{
		ExecutionID:  scanned.ExecutionID,
		ActionID:     scanned.ActionID,
		ThreadID:     commentThreadID,
		Mode:         mode,
		SessionID:    sessionID,
		Prompt:       prompt,
		Response:     responseText,
		ToolSummary:  toolSummary,
		Status:       TurnStatusFailed,
		ErrorText:    detailText,
		DurationMs:   metrics.DurationMs,
		ToolCount:    metrics.ToolCount,
		CommandCount: metrics.CommandCount,
		Steps:        metrics.Steps,
	})
	if a.thread != nil && commentThreadID != "" {
		body := formatTurnComment(mode, TurnStatusFailed, redactedDetail)
		agentReq := BuildAgentRequest(
			body,
			transcriptKey,
			mode,
			sessionID,
			deterministicThreadFrameID("agent-failed", scanned.ExecutionID, scanned.ActionID),
			metrics.agentStats(scanned.ExecutionID),
		)
		a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, agentReq)
	}
	note := truncateString(notePrefix+redactedDetail, maxResolveNoteBytes)
	return a.claimFailure(callCtx, scanned, current, action, ActionRecord{ThreadID: threadID, SessionID: sessionID, TranscriptKey: transcriptKey}, note)
}

// Claim failure under the same lock as push intent and prepared outputs.
// A stale provider must lose before it can send a competing remote decision.
func (a *Adapter) claimFailure(ctx context.Context, item api.InboxItem, exec api.ExecutionInspectResult, action api.ExecutionAction, record ActionRecord, note string) error {
	record.TenantID, record.ProjectID = a.tenant, a.project
	record.ExecutionID, record.ActionID = exec.ExecutionID, action.ActionID
	record.Stage = ActionStageFailureReady
	record.Failure = &failureClaim{Assignment: action.Assignment, ActionVersion: action.Version, Note: truncateUTF8(RedactSecrets(note), maxResolveNoteBytes)}
	record.UpdatedAt = a.clock.Now()
	if err := a.store.SaveAction(ctx, record); err != nil {
		return fmt.Errorf("claim harness failure: %w", err)
	}
	return a.finishFailure(ctx, item, exec, action, record)
}

// A lost response replays only the frozen failure for the same assignment.
func (a *Adapter) finishFailure(ctx context.Context, item api.InboxItem, exec api.ExecutionInspectResult, action api.ExecutionAction, record ActionRecord) error {
	claim := record.Failure
	if claim.Assignment != action.Assignment || claim.ActionVersion != action.Version {
		return servicekit.ErrStaleVersion
	}
	if err := a.resolveRequest(ctx, item, exec, action, servicekit.DecisionFail, nil, claim.Note); err != nil {
		return err
	}
	a.clearFailedAttempts(turnKey(item.ExecutionID, item.ActionID))
	record.Stage = ActionStageResolved
	record.Resolved = true
	record.UpdatedAt = a.clock.Now()
	return a.store.SaveAction(context.WithoutCancel(ctx), record)
}

func (a *Adapter) recordTransientFailureAttempt(
	ctx context.Context,
	existing ActionRecord,
	scanned api.InboxItem,
	threadID, sessionID string,
) (int, error) {
	key := turnKey(scanned.ExecutionID, scanned.ActionID)
	a.mu.Lock()
	prior := max(a.failedAttempts[key], existing.FailedAttempts)
	attempts := prior + 1
	a.failedAttempts[key] = attempts
	a.mu.Unlock()

	updated := existing
	updated.TenantID = a.tenant
	updated.ProjectID = a.project
	updated.ExecutionID = scanned.ExecutionID
	updated.ActionID = scanned.ActionID
	if updated.ThreadID == "" {
		updated.ThreadID = threadID
	}
	if sessionID != "" {
		updated.SessionID = sessionID
	}
	updated.FailedAttempts = attempts
	updated.UpdatedAt = a.clock.Now()
	return attempts, a.store.SaveAction(context.WithoutCancel(ctx), updated)
}

func (a *Adapter) clearFailedAttempts(key string) {
	a.mu.Lock()
	delete(a.failedAttempts, key)
	a.mu.Unlock()
}

func (a *Adapter) finishTurnAfterPush(
	callCtx context.Context,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	subject Subject,
	threadID, commentThreadID, sessionID, branch, candidate, prompt, responseText string,
	toolSummary []string,
	metrics turnMetricsSnapshot,
	pushed bool,
	resolveNote, childID string,
) error {
	var kvKey string
	mapping := action.PublishesRevision
	coding := current.WorkOrder != nil && current.WorkOrder.Version == 2
	reportCandidate := candidate
	if coding && mapping == nil {
		// The reviewed input may be a succeeded predecessor's output. It
		// belongs in evidence, never in this reader's publication outputs.
		reportCandidate = subject.BaseRef
	}
	if (mapping == nil || pushed) && (needsKVOutput(scanned.Outputs) || mapping != nil && mapping.Summary != "") {
		reportSession := sessionID
		if coding {
			reportSession = ""
		}
		markdown := RedactSecrets(formatMarkdown(a.driver.Name(), subject.Mode, threadID, reportSession, branch, reportCandidate, responseText))
		if coding {
			markdown = boundedCodingText(markdown, maxCodingDocumentBytes)
		}
		kvRes, kvErr := a.kvPut(callCtx, []byte(markdown), "text/markdown; charset=utf-8")
		if kvErr != nil {
			if callCtx.Err() != nil {
				return nil
			}
			return fmt.Errorf("store harness summary in KV: %w", kvErr)
		}
		kvKey = kvRes.Key
	}

	transcriptKey := a.recordTurnTranscript(callCtx, transcriptInput{
		ExecutionID:  scanned.ExecutionID,
		ActionID:     scanned.ActionID,
		ThreadID:     commentThreadID,
		Mode:         subject.Mode,
		SessionID:    sessionID,
		Prompt:       prompt,
		Response:     responseText,
		ToolSummary:  toolSummary,
		Branch:       branch,
		Candidate:    reportCandidate,
		Status:       TurnStatusCompleted,
		DurationMs:   metrics.DurationMs,
		ToolCount:    metrics.ToolCount,
		CommandCount: metrics.CommandCount,
		Steps:        metrics.Steps,
	})

	if a.thread != nil && commentThreadID != "" {
		agentSummary := RedactSecrets(strings.TrimSpace(responseText))
		if agentSummary == "" {
			agentSummary = fmt.Sprintf("[%s] Turn completed.", subject.Mode)
		}
		agentReq := BuildAgentRequest(
			agentSummary,
			transcriptKey,
			subject.Mode,
			sessionID,
			deterministicThreadFrameID("agent", scanned.ExecutionID, scanned.ActionID),
			metrics.agentStats(scanned.ExecutionID),
		)
		a.publishThreadFrameBestEffort(context.WithoutCancel(callCtx), commentThreadID, false, agentReq)
	}

	outputs := buildOutputs(scanned.Outputs, subject, sessionID, branch, candidate, kvKey, transcriptKey)

	if mapping != nil {
		if outputs == nil {
			outputs = map[string]string{}
		}
		outputs[mapping.Commit] = candidate
		if mapping.Summary != "" {
			delete(outputs, mapping.Summary)
			if pushed {
				outputs[mapping.Summary] = kvKey
			}
		}
	}
	actionRecord := ActionRecord{
		Lease: producerLease(current, action), ChildID: childID,
		TenantID:      a.tenant,
		ProjectID:     a.project,
		ExecutionID:   scanned.ExecutionID,
		ActionID:      scanned.ActionID,
		ThreadID:      threadID,
		SessionID:     sessionID,
		Stage:         ActionStageOutputsReady,
		Prompt:        RedactSecrets(prompt),
		ResponseText:  RedactSecrets(responseText),
		ToolSummary:   RedactSlice(toolSummary),
		Branch:        branch,
		Candidate:     candidate,
		SummaryKey:    kvKey,
		PlanKey:       subject.PlanKey,
		TranscriptKey: transcriptKey,
		Outputs:       outputs,
		Pushed:        pushed,
		UpdatedAt:     a.clock.Now(),
	}
	if subject.Mode == ModePlan && kvKey != "" {
		actionRecord.PlanKey = kvKey
	}
	if err := a.store.SaveAction(context.WithoutCancel(callCtx), actionRecord); err != nil {
		return fmt.Errorf("persist harness outputs_ready checkpoint: %w", err)
	}

	progressPhase := "completed"
	progressDetail := candidate
	if resolveNote != "" {
		progressPhase = resolveNote
		progressDetail = ""
	}
	a.publishProgress(callCtx, scanned.ExecutionID, scanned.ActionID, threadID, sessionID, string(subject.Mode), progressPhase, progressDetail, 0)

	if err := a.resolveRequest(callCtx, scanned, current, action, servicekit.DecisionPass, outputs, resolveNote); err != nil {
		return err
	}
	a.clearFailedAttempts(turnKey(scanned.ExecutionID, scanned.ActionID))
	a.logger.Info("harness turn resolved",
		"driver", a.driver.Name(),
		"execution_id", scanned.ExecutionID,
		"action_id", scanned.ActionID,
		"thread_id", threadID,
		"session_id", sessionID,
		"mode", string(subject.Mode),
		"decision", servicekit.DecisionPass,
	)
	actionRecord.Stage = ActionStageResolved
	actionRecord.Resolved = true
	actionRecord.UpdatedAt = a.clock.Now()
	if err := a.store.SaveAction(context.WithoutCancel(callCtx), actionRecord); err != nil {
		return fmt.Errorf("persist harness resolved checkpoint: %w", err)
	}
	return nil
}

func (a *Adapter) acquireTaskLock(ctx context.Context, threadID string) (func(), error) {
	a.mu.Lock()
	entry, ok := a.taskLocks[threadID]
	if !ok {
		entry = &taskLockEntry{sem: make(chan struct{}, 1)}
		a.taskLocks[threadID] = entry
	}
	entry.refs++
	a.mu.Unlock()

	releaseRef := func() {
		a.mu.Lock()
		entry.refs--
		if entry.refs == 0 && a.taskLocks[threadID] == entry {
			delete(a.taskLocks, threadID)
		}
		a.mu.Unlock()
	}

	select {
	case entry.sem <- struct{}{}:
		return func() {
			<-entry.sem
			releaseRef()
		}, nil
	case <-ctx.Done():
		releaseRef()
		return nil, ctx.Err()
	}
}

func (a *Adapter) scanAssignedRequests(ctx context.Context) ([]api.InboxItem, error) {
	cursor := ""
	seen := make(map[string]bool)
	var items []api.InboxItem
	wantAssignment := "service/" + string(a.serviceID)

	for {
		decoded, err := servicekit.InvokePublicOperation(ctx, a.handler, servicekit.OperationInbox, api.ThreadInboxRequest{
			ProjectID: string(a.project),
			Kinds:     []string{servicekit.RequestInboxKind, TurnInboxKind},
			Page:      &api.Page{Limit: api.DefaultPageLimit, Cursor: cursor},
		}, nil, "")
		if err != nil {
			return nil, err
		}
		page, ok := decoded.(api.ThreadInboxResult)
		if !ok {
			return nil, fmt.Errorf("thread.inbox returned unexpected %T", decoded)
		}
		for _, item := range page.Items {
			if (item.Kind == servicekit.RequestInboxKind || item.Kind == TurnInboxKind) && item.Assignment == wantAssignment {
				items = append(items, item)
			}
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	return items, nil
}

func (a *Adapter) readTask(ctx context.Context, threadID string) (api.ThreadReadResult, error) {
	decoded, err := servicekit.InvokePublicOperation(ctx, a.handler, OperationThreadRead, api.ThreadReadRequest{
		ThreadID: threadID,
	}, nil, "")
	if err != nil {
		return api.ThreadReadResult{}, err
	}
	res, ok := decoded.(api.ThreadReadResult)
	if !ok {
		return api.ThreadReadResult{}, fmt.Errorf("thread.read returned unexpected %T", decoded)
	}
	return res, nil
}

func (a *Adapter) kvGet(ctx context.Context, key string) (client.KVObject, error) {
	decoded, err := servicekit.InvokePublicOperation(ctx, a.handler, OperationKVGet, api.KVGetRequest{
		ProjectID: string(a.project),
		Key:       key,
	}, nil, "")
	if err != nil {
		return client.KVObject{}, err
	}
	out, ok := decoded.(api.KVGetResult)
	if !ok {
		return client.KVObject{}, fmt.Errorf("kv.get returned unexpected %T", decoded)
	}
	data, err := base64.StdEncoding.DecodeString(out.DataBase64)
	if err != nil {
		return client.KVObject{}, fmt.Errorf("decode kv.get base64: %w", err)
	}
	return client.KVObject{
		Key:         out.Key,
		ProjectID:   out.ProjectID,
		SizeBytes:   out.SizeBytes,
		ContentType: out.ContentType,
		CreatedBy:   out.CreatedBy,
		CreatedAt:   out.CreatedAt,
		Data:        data,
		Raw:         out,
	}, nil
}

func (a *Adapter) kvPut(ctx context.Context, data []byte, contentType string) (api.KVPutResult, error) {
	encoded := base64.StdEncoding.EncodeToString(data)
	decoded, err := servicekit.InvokePublicOperation(ctx, a.handler, OperationKVPut, api.KVPutRequest{
		ProjectID:   string(a.project),
		DataBase64:  &encoded,
		ContentType: contentType,
	}, nil, "")
	if err != nil {
		return api.KVPutResult{}, err
	}
	out, ok := decoded.(api.KVPutResult)
	if !ok {
		return api.KVPutResult{}, fmt.Errorf("kv.put returned unexpected %T", decoded)
	}
	if out.ProjectID != string(a.project) || out.SizeBytes != int64(len(data)) || out.Key != fmt.Sprintf("%s%x", api.KVKeyPrefix, sha256.Sum256(data)) {
		return api.KVPutResult{}, errors.New("kv.put returned mismatched object")
	}
	return out, nil
}

func (a *Adapter) publishProgress(ctx context.Context, executionID, actionID, threadID, sessionID, mode, phase, detail string, seq int64) {
	if ctx == nil || ctx.Err() != nil {
		return
	}
	payload, err := json.Marshal(struct {
		Driver      string `json:"driver"`
		Service     string `json:"service"`
		ExecutionID string `json:"execution_id"`
		ActionID    string `json:"action_id"`
		ThreadID    string `json:"thread_id,omitempty"`
		SessionID   string `json:"session_id,omitempty"`
		Mode        string `json:"mode,omitempty"`
		Phase       string `json:"phase"`
		Detail      string `json:"detail,omitempty"`
		Seq         int64  `json:"seq,omitempty"`
	}{
		Driver:      a.driver.Name(),
		Service:     string(a.serviceID),
		ExecutionID: executionID,
		ActionID:    actionID,
		ThreadID:    threadID,
		SessionID:   sessionID,
		Mode:        mode,
		Phase:       phase,
		Detail:      truncateString(RedactSecrets(detail), 512),
		Seq:         seq,
	})
	if err != nil {
		return
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s-progress:%s:%s:%s:%s:%d", a.driver.Name(), executionID, actionID, phase, sessionID, seq)))
	idemKey := "harness-evt:" + hex.EncodeToString(sum[:])[:32]
	_, _ = servicekit.InvokePublicOperation(ctx, a.handler, OperationEventPublish, api.EventPublishRequest{
		ProjectID:     string(a.project),
		Type:          "observation.custom",
		SubjectID:     executionID,
		CorrelationID: actionID,
		Data:          payload,
	}, nil, idemKey)
}

func (a *Adapter) resolveRequest(
	ctx context.Context,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	decision string,
	outputs map[string]string,
	note string,
) error {
	err := a.resolveRequestAttempt(ctx, scanned, current, action, decision, outputs, note)
	if !errors.Is(err, servicekit.ErrStaleVersion) {
		return err
	}
	refreshed, inspectErr := servicekit.InspectExecution(ctx, a.handler, scanned.ExecutionID)
	if inspectErr != nil {
		var publicErr *api.Error
		if errors.As(inspectErr, &publicErr) && publicErr.Code == api.CodeNotFound {
			return nil
		}
		return err
	}
	if refreshed.ExecutionID != scanned.ExecutionID || refreshed.State != "running" {
		return nil
	}
	refreshedAction, ok := servicekit.CurrentAction(refreshed, scanned.ActionID)
	if !ok || refreshedAction.Kind != "request" || refreshedAction.State != "running" || refreshedAction.Decision != "" {
		return nil
	}
	if refreshedAction.Assignment != "service/"+string(a.serviceID) {
		return nil
	}
	if decision == servicekit.DecisionFail && refreshedAction.Version != action.Version {
		return servicekit.ErrStaleVersion
	}
	if current.WorkOrder != nil && current.WorkOrder.Version == 2 && !sameCodingRequest(current, refreshed, action) {
		return servicekit.ErrStaleVersion
	}
	return a.resolveRequestAttempt(ctx, scanned, refreshed, refreshedAction, decision, outputs, note)
}

func (a *Adapter) resolveRequestAttempt(
	ctx context.Context,
	scanned api.InboxItem,
	current api.ExecutionInspectResult,
	action api.ExecutionAction,
	decision string,
	outputs map[string]string,
	note string,
) error {
	expected := current.Version
	req := api.ExecutionRequestResolveRequest{
		ExecutionID:           scanned.ExecutionID,
		ActionID:              scanned.ActionID,
		ExpectedActionVersion: action.Version,
		Decision:              decision,
		Outputs:               outputs,
		Note:                  RedactSecrets(note),
	}
	_, err := servicekit.InvokePublicOperation(ctx, a.handler, servicekit.OperationResolve, req, &expected, a.resolveIdempotencyKey(scanned, current, action))
	if err == nil {
		return nil
	}
	var publicErr *api.Error
	if errors.As(err, &publicErr) {
		switch publicErr.Code {
		case api.CodeVersionConflict:
			return fmt.Errorf("%w: %v", servicekit.ErrStaleVersion, err)
		case api.CodeChangedIdempotencyContent:
			return fmt.Errorf("%w: %v", servicekit.ErrChangedContent, err)
		}
	}
	return err
}

func (a *Adapter) resolveIdempotencyKey(scanned api.InboxItem, current api.ExecutionInspectResult, action api.ExecutionAction) string {
	scope := strings.Join([]string{
		string(a.kind),
		scanned.ExecutionID,
		scanned.ActionID,
		strconv.FormatUint(current.Version, 10),
		strconv.FormatUint(action.Version, 10),
	}, ":")
	sum := sha256.Sum256([]byte(scope))
	return fmt.Sprintf("%s:v%d:%s", a.kind, action.Version, hex.EncodeToString(sum[:])[:32])
}

func turnKey(executionID, actionID string) string {
	return executionID + "/" + actionID
}

func needsKVOutput(declared []string) bool {
	for _, name := range declared {
		switch name {
		case OutputSummaryKey, OutputPlanKey, OutputReviewKey, OutputReportKey:
			return true
		}
	}
	return false
}

func buildOutputs(declared []string, subject Subject, sessionID, branch, candidate, kvKey, transcriptKey string) map[string]string {
	if len(declared) == 0 {
		return nil
	}
	outputs := make(map[string]string, len(declared))
	for _, name := range declared {
		switch name {
		case OutputBranch:
			if branch != "" {
				outputs[name] = branch
			}
		case OutputCandidate:
			if candidate != "" {
				outputs[name] = candidate
			}
		case OutputSummaryKey:
			if kvKey != "" {
				outputs[name] = kvKey
			}
		case OutputPlanKey:
			if subject.Mode == ModePlan && kvKey != "" {
				outputs[name] = kvKey
			} else if subject.PlanKey != "" {
				outputs[name] = subject.PlanKey
			} else if kvKey != "" {
				outputs[name] = kvKey
			}
		case OutputReviewKey, OutputReportKey:
			if kvKey != "" {
				outputs[name] = kvKey
			}
		case OutputTranscriptKey:
			if transcriptKey != "" {
				outputs[name] = transcriptKey
			}
		case OutputSessionID:
			if sessionID != "" {
				outputs[name] = sessionID
			}
		}
	}
	if len(outputs) == 0 {
		return nil
	}
	return outputs
}

func writesWorkRefAllowed(exec api.ExecutionInspectResult) bool {
	return exec.WritesWorkRef == nil || *exec.WritesWorkRef
}

func buildPrompt(
	driverName string,
	subject Subject,
	task *api.ThreadReadResult,
	exec api.ExecutionInspectResult,
	checkout WorktreeCheckout,
	planContent string,
	feedbackContent string,
	threadMemory string,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Kodema Harness Turn (%s)\n\n", driverName)
	fmt.Fprintf(&b, "- Mode: `%s`\n", subject.Mode)
	fmt.Fprintf(&b, "- Execution: `%s`\n", exec.ExecutionID)
	if exec.ThreadID != "" {
		fmt.Fprintf(&b, "- Task: `%s`\n", exec.ThreadID)
	}
	if subject.Repository != "" {
		fmt.Fprintf(&b, "- Repository: `%s`\n", subject.Repository)
	}
	if subject.BaseRef != "" {
		fmt.Fprintf(&b, "- Base Ref: `%s`\n", subject.BaseRef)
	}
	if checkout.Branch != "" {
		fmt.Fprintf(&b, "- Work Branch: `%s`\n", checkout.Branch)
	}

	if exec.WorkOrder != nil {
		wo := exec.WorkOrder
		fmt.Fprintf(&b, "\n## Admitted Work Order\n")
		if strings.TrimSpace(wo.Title) != "" {
			fmt.Fprintf(&b, "\n### %s\n", strings.TrimSpace(wo.Title))
		}
		if strings.TrimSpace(wo.Description) != "" {
			fmt.Fprintf(&b, "\n%s\n", strings.TrimSpace(wo.Description))
		}
		if wo.RepositoryResourceID != "" || wo.WorkRef != "" || wo.WorkCommit != "" || wo.PlanRef != "" {
			fmt.Fprintf(&b, "\n### Pinned Context\n")
			if wo.RepositoryResourceID != "" {
				fmt.Fprintf(&b, "- Repository Resource: `%s`\n", wo.RepositoryResourceID)
			}
			if wo.WorkRef != "" {
				fmt.Fprintf(&b, "- Work Ref: `%s`\n", wo.WorkRef)
			}
			if wo.WorkCommit != "" {
				fmt.Fprintf(&b, "- Pinned Commit: `%s`\n", wo.WorkCommit)
			}
			if wo.PlanRef != "" {
				if wo.PlanRevision > 0 {
					fmt.Fprintf(&b, "- Plan Ref: `%s` (revision %d)\n", wo.PlanRef, wo.PlanRevision)
				} else {
					fmt.Fprintf(&b, "- Plan Ref: `%s`\n", wo.PlanRef)
				}
			}
		}
		if len(wo.Metadata) > 0 {
			keys := make([]string, 0, len(wo.Metadata))
			for k := range wo.Metadata {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			fmt.Fprintf(&b, "\n### Metadata\n")
			for _, k := range keys {
				fmt.Fprintf(&b, "- `%s`: %s\n", k, wo.Metadata[k])
			}
		}
		if strings.TrimSpace(wo.Instruction) != "" {
			fmt.Fprintf(&b, "\n### Instruction\n\n%s\n", wo.Instruction)
		}
		if strings.TrimSpace(wo.HandoffAnswer) != "" {
			fmt.Fprintf(&b, "\n### Handoff Answer\n\n%s\n", wo.HandoffAnswer)
		}
		if len(wo.References) > 0 {
			fmt.Fprintf(&b, "\n### References\n")
			for _, ref := range wo.References {
				if strings.TrimSpace(ref) != "" {
					fmt.Fprintf(&b, "- `%s`\n", strings.TrimSpace(ref))
				}
			}
		}
	} else {
		if task != nil {
			fmt.Fprintf(&b, "\n## Task Specification\n\n### %s\n", task.Title)
			if strings.TrimSpace(task.Description) != "" {
				fmt.Fprintf(&b, "\n%s\n", strings.TrimSpace(task.Description))
			}
			if len(task.Messages) > 0 {
				fmt.Fprintf(&b, "\n### Conversation\n")
				for _, msg := range task.Messages {
					if len(msg.References) > 0 {
						fmt.Fprintf(&b, "- **%s** (%s): %s [refs: %s]\n", msg.Author, msg.At.UTC().Format(time.RFC3339), msg.Body, strings.Join(msg.References, ", "))
					} else {
						fmt.Fprintf(&b, "- **%s** (%s): %s\n", msg.Author, msg.At.UTC().Format(time.RFC3339), msg.Body)
					}
				}
			}
		}

		if strings.TrimSpace(threadMemory) != "" {
			fmt.Fprintf(&b, "\n%s\n", strings.TrimSpace(threadMemory))
		}
	}

	if strings.TrimSpace(planContent) != "" {
		fmt.Fprintf(&b, "\n## Approved Plan (`%s`)\n\n%s\n", subject.PlanKey, strings.TrimSpace(planContent))
	}
	if strings.TrimSpace(feedbackContent) != "" {
		fmt.Fprintf(&b, "\n## Feedback / Failure Diagnostics (`%s`)\n\n%s\n", subject.FeedbackKey, strings.TrimSpace(feedbackContent))
	}
	if len(subject.Extra) > 0 {
		keys := make([]string, 0, len(subject.Extra))
		for k := range subject.Extra {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Fprintf(&b, "\n## Additional Context\n")
		for _, k := range keys {
			fmt.Fprintf(&b, "- `%s`: %s\n", k, subject.Extra[k])
		}
	}

	fmt.Fprintf(&b, "\n## Mode Instructions\n")
	switch subject.Mode {
	case ModeChat:
		b.WriteString("Answer the user's request conversationally using the task specification, conversation history, and repository context (if available). Do not push branches or require code diffs; return a concise Markdown response.\n")
	case ModePlan:
		b.WriteString("Produce a clear, structured implementation plan in Markdown without pushing code.\n")
	case ModeImplement:
		b.WriteString("Implement the requested changes in the checked-out worktree and provide a concise Markdown summary.\n")
	case ModeFix:
		b.WriteString("Diagnose and fix the reported verification failures in the existing worktree and provide a concise Markdown summary.\n")
	case ModeRevise:
		b.WriteString("Address the reviewer's requested revisions in the existing worktree and provide a concise Markdown summary.\n")
	case ModeAIReview:
		b.WriteString("Perform a thorough code review of the candidate changes and output structured Markdown review findings.\n")
	}
	return b.String()
}

func (a *Adapter) readThreadMemory(ctx context.Context, threadID string) (memory string, lastSeq uint64, settled bool) {
	if a.thread == nil || strings.TrimSpace(threadID) == "" {
		return "", 0, false
	}
	readCtx, cancel := context.WithTimeout(ctx, defaultThreadMemoryReadTimeout)
	defer cancel()

	stream, err := a.thread.StreamThread(readCtx, client.ThreadStreamRequest{
		ProjectID:   string(a.project),
		ThreadID:    threadID,
		AfterSeq:    0,
		IncludeLive: false,
	})
	if err != nil {
		if ctx.Err() == nil {
			a.logger.Warn("harness best-effort thread memory replay failed",
				"driver", a.driver.Name(),
				"thread_id", threadID,
				"error", err,
			)
		}
		return "", 0, false
	}
	defer func() { _ = stream.Close() }()

	var frames []api.ThreadFrame
	for {
		evt, nextErr := stream.Next(readCtx)
		if nextErr != nil {
			if !errors.Is(nextErr, io.EOF) && ctx.Err() == nil {
				a.logger.Warn("harness best-effort thread memory stream ended early",
					"driver", a.driver.Name(),
					"thread_id", threadID,
					"error", nextErr,
				)
			}
			break
		}
		switch evt.Type {
		case api.ThreadSSEEventFrame:
			if evt.Frame != nil {
				frames = append(frames, *evt.Frame)
				if evt.Frame.Seq > lastSeq {
					lastSeq = evt.Frame.Seq
				}
			}
		case api.ThreadSSEEventCaughtUp:
			if evt.CaughtUp != nil && evt.CaughtUp.LastSeq > lastSeq {
				lastSeq = evt.CaughtUp.LastSeq
			}
			return BuildThreadMemoryContext(frames, DefaultThreadMemoryBudgetBytes), lastSeq, false
		case api.ThreadSSEEventSettled:
			if evt.Settled != nil && evt.Settled.LastSeq > lastSeq {
				lastSeq = evt.Settled.LastSeq
			}
			return BuildThreadMemoryContext(frames, DefaultThreadMemoryBudgetBytes), lastSeq, true
		}
	}
	return BuildThreadMemoryContext(frames, DefaultThreadMemoryBudgetBytes), lastSeq, false
}

func (a *Adapter) publishThreadFrameBestEffort(ctx context.Context, threadID string, ephemeral bool, req api.ThreadPublishRequest) {
	if a.thread == nil || strings.TrimSpace(threadID) == "" {
		return
	}
	pubCtx, cancel := context.WithTimeout(ctx, defaultThreadPublishTimeout)
	defer cancel()
	_, err := a.thread.PublishThreadFrame(pubCtx, client.ThreadPublishOptions{
		ProjectID: string(a.project),
		ThreadID:  threadID,
		Ephemeral: ephemeral,
		Request:   req,
	})
	if err != nil && ctx.Err() == nil {
		a.logger.Warn("harness best-effort thread publish failed",
			"driver", a.driver.Name(),
			"thread_id", threadID,
			"kind", req.Kind,
			"ephemeral", ephemeral,
			"error", err,
		)
	}
}

func deterministicThreadFrameID(kind, executionID, actionID string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("harness-thread:%s:%s:%s", kind, executionID, actionID)))
	return fmt.Sprintf("harness-%s-%s", kind, hex.EncodeToString(sum[:])[:24])
}

func buildSteerPrompt(directiveBody string) string {
	body := strings.TrimSpace(RedactSecrets(directiveBody))
	if body == "" {
		return "## Mid-Turn Steering Instruction\n\nAdjust your current approach per the latest room update and continue the task."
	}
	return fmt.Sprintf("## Mid-Turn Steering Instruction\n\n%s\n\nIncorporate this steering instruction and continue the current task.", body)
}

func formatMarkdown(driverName string, mode Mode, threadID, sessionID, branch, candidate, responseText string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Harness %s Report (%s, %s)\n\n", mode, driverName, threadID)
	if sessionID != "" {
		fmt.Fprintf(&b, "- Session: `%s`\n", sessionID)
	}
	if branch != "" {
		fmt.Fprintf(&b, "- Branch: `%s`\n", branch)
	}
	if candidate != "" {
		fmt.Fprintf(&b, "- Candidate: `%s`\n", candidate)
	}
	b.WriteString("\n")
	text := strings.TrimSpace(responseText)
	if text == "" {
		text = "(no textual summary returned)"
	}
	b.WriteString(text)
	b.WriteString("\n")
	return b.String()
}

func truncateString(s string, maxBytes int) string {
	return servicekit.TruncateString(s, maxBytes)
}
