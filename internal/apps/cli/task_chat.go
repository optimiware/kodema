package cli

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// taskCommentMaxRetries bounds optimistic-concurrency retries on task.comment
	// when the server returns version_conflict.
	taskCommentMaxRetries = 3

	// defaultTurnMode is the default interactive harness turn mode.
	defaultTurnMode = "chat"

	// turnPipelinePrefix namespaces deterministic single-turn harness pipelines.
	turnPipelinePrefix = "_kodema-turn-"

	// maxChatScannerLineBytes bounds a single interactive chat input line.
	maxChatScannerLineBytes = 1 << 20

	// maxRecentTerminalEntries caps the cached project-wide terminal execution
	// map in long-running `task chat` / `--watch` sessions.
	maxRecentTerminalEntries = 1024

	// defaultChatSyncInterval is the periodic task.read sync cadence used by
	// `task chat` and `--watch` to discover teammate messages and external
	// executions that do not carry task_id in SSE envelopes.
	defaultChatSyncInterval = 3 * time.Second
)

var validTurnModes = []string{"chat", "plan", "implement", "fix"}

func isValidTurnMode(mode string) bool {
	for _, candidate := range validTurnModes {
		if mode == candidate {
			return true
		}
	}
	return false
}

func isValidTurnSession(session string) bool {
	return session == "" || session == "fresh" || session == "reuse"
}

func isVersionConflictError(err error) bool {
	if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeVersionConflict {
		return true
	}
	if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
		return true
	}
	return false
}

// resolvePromptOutputFormat resolves --output json|text (also accepting table
// as text) for `kodema task prompt`.
func resolvePromptOutputFormat(flagValue string, config Config) (string, error) {
	if flagValue != "" {
		switch strings.TrimSpace(flagValue) {
		case "json":
			return "json", nil
		case "text", "table":
			return "text", nil
		default:
			return "", fmt.Errorf("unknown output format %q; want text or json", flagValue)
		}
	}
	if config.Output != "" {
		if !config.Output.Valid() {
			return "", fmt.Errorf("unknown output format %q", config.Output)
		}
		if config.Output == OutputJSON {
			return "json", nil
		}
	}
	return "text", nil
}

// postTaskCommentWithRetry posts one conversation comment to taskID using
// optimistic concurrency: it uses initialTask on the first attempt when
// provided (falling back to task.read), and re-reads ContentVersion via
// task.read on version_conflict up to taskCommentMaxRetries times with the same
// idempotency key. Returns the committed comment result and the pre-comment
// task snapshot observed on the winning attempt.
func postTaskCommentWithRetry(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	taskID string,
	body string,
	references []string,
	initialTask *api.TaskReadResult,
) (api.TaskCommentResult, api.TaskReadResult, error) {
	req := api.TaskCommentRequest{
		TaskID:     taskID,
		Body:       body,
		References: references,
	}
	if err := req.Validate(); err != nil {
		return api.TaskCommentResult{}, api.TaskReadResult{}, err
	}
	rawInput, err := json.Marshal(req)
	if err != nil {
		return api.TaskCommentResult{}, api.TaskReadResult{}, err
	}
	key, err := makeIdempotencyKey("", "task.comment", deps.Login.Random)
	if err != nil {
		return api.TaskCommentResult{}, api.TaskReadResult{}, err
	}

	var lastErr error
	for attempt := 0; attempt <= taskCommentMaxRetries; attempt++ {
		var taskView api.TaskReadResult
		if attempt == 0 && initialTask != nil && initialTask.TaskID == taskID {
			taskView = *initialTask
		} else {
			_, fetched, readErr := fetchTaskRead(ctx, ports, taskID)
			if readErr != nil {
				return api.TaskCommentResult{}, api.TaskReadResult{}, readErr
			}
			taskView = fetched
		}
		var expectedVer *uint64
		if taskView.ContentVersion > 0 {
			v := taskView.ContentVersion
			expectedVer = &v
		}
		inv := api.Invocation{
			Operation: "task.comment",
			Request: api.Request{
				Input:           rawInput,
				ExpectedVersion: expectedVer,
				IdempotencyKey:  key,
			},
		}
		if err := inv.Validate(); err != nil {
			return api.TaskCommentResult{}, api.TaskReadResult{}, err
		}
		res, callErr := ports.Client.Invoke(ctx, inv)
		if callErr == nil {
			var committed api.TaskCommentResult
			if len(res.Body) > 0 {
				if err := json.Unmarshal(res.Body, &committed); err != nil {
					return api.TaskCommentResult{}, taskView, fmt.Errorf("invalid task.comment response: %w", err)
				}
			}
			return committed, taskView, nil
		}
		lastErr = callErr
		if !isVersionConflictError(callErr) || attempt == taskCommentMaxRetries {
			break
		}
	}
	return api.TaskCommentResult{}, api.TaskReadResult{}, lastErr
}

// resolveTurnService returns explicit when provided; otherwise it queries
// service.list for projectID and auto-selects when exactly one enabled service
// exists. Zero or multiple enabled services produce an actionable error.
func resolveTurnService(ctx context.Context, ports Ports, projectID, explicit string) (string, error) {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return trimmed, nil
	}
	if projectID == "" {
		return "", fmt.Errorf("auto-selecting a service requires --project <id> or KODEMA_PROJECT (or pass --service <name>)")
	}
	services, _, _, err := fetchAllServices(ctx, ports, projectID)
	if err != nil {
		return "", err
	}
	var enabled []string
	var disabled []string
	for _, svc := range services {
		if svc.State == "enabled" {
			enabled = append(enabled, svc.ServiceID)
		} else {
			disabled = append(disabled, svc.ServiceID)
		}
	}
	sort.Strings(enabled)
	sort.Strings(disabled)

	switch len(enabled) {
	case 1:
		return enabled[0], nil
	case 0:
		if len(disabled) > 0 {
			return "", fmt.Errorf("no enabled services found in project %q (disabled: %s); enable a service or specify --service <name>",
				projectID, strings.Join(disabled, ", "))
		}
		return "", fmt.Errorf("no enabled services found in project %q; create/enable an agent service or specify --service <name> or --pipeline <name>", projectID)
	default:
		return "", fmt.Errorf("multiple enabled services found in project %q (%s); specify --service <name>",
			projectID, strings.Join(enabled, ", "))
	}
}

// turnPipelineName returns the deterministic single-turn harness pipeline name
// for serviceID, staying strictly within id.MaxIDLength.
func turnPipelineName(serviceID string) string {
	candidate := turnPipelinePrefix + serviceID
	if len(candidate) <= id.MaxIDLength {
		return candidate
	}
	sum := sha256.Sum256([]byte(serviceID))
	suffix := "-" + hex.EncodeToString(sum[:])[:8]
	prefixLen := id.MaxIDLength - len(turnPipelinePrefix) - len(suffix)
	return turnPipelinePrefix + serviceID[:prefixLen] + suffix
}

// buildTurnPipelineYAML constructs the deterministic single-turn harness
// pipeline definition with completes_task: false and one request action
// targeting service/<serviceID>.
func buildTurnPipelineYAML(serviceID string) []byte {
	return []byte(fmt.Sprintf(`completes_task: false
inputs:
  - key: mode
    kind: string
    required: true
  - key: repository
    kind: string
    required: false
  - key: base_ref
    kind: string
    required: false
  - key: session
    kind: string
    required: false
actions:
  - name: turn
    request: service/%s
    timeout: 30m
    subject:
      mode:
        from: inputs.mode
      repository:
        from: inputs.repository
      base_ref:
        from: inputs.base_ref
      session:
        from: inputs.session
    outputs:
      - branch
      - candidate
      - summary_key
      - plan_key
      - session_id
`, serviceID))
}

func fetchPipelineRead(ctx context.Context, ports Ports, projectID, pipelineID string) (api.PipelineReadResult, error) {
	req := api.PipelineReadRequest{
		ProjectID:  projectID,
		PipelineID: pipelineID,
	}
	if err := req.Validate(); err != nil {
		return api.PipelineReadResult{}, err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return api.PipelineReadResult{}, err
	}
	inv := api.Invocation{
		Operation: "pipeline.read",
		Request:   api.Request{Input: input},
	}
	if err := inv.Validate(); err != nil {
		return api.PipelineReadResult{}, err
	}
	res, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		return api.PipelineReadResult{}, err
	}
	var out api.PipelineReadResult
	if len(res.Body) > 0 {
		if err := json.Unmarshal(res.Body, &out); err != nil {
			return api.PipelineReadResult{}, fmt.Errorf("invalid pipeline.read response: %w", err)
		}
	}
	return out, nil
}

// ensureTurnPipeline ensures the deterministic single-turn harness pipeline
// `_kodema-turn-<service>` exists with the expected YAML and returns its stored
// pipeline ID. It checks pipeline.list + pipeline.read first to reuse an
// existing matching pipeline without calling pipeline.apply, and uses a fresh
// random idempotency key when creating or updating so deleting the pipeline
// never bricks the principal via stale deterministic receipt replay.
func ensureTurnPipeline(ctx context.Context, ports Ports, deps CommandDeps, projectID, serviceID string) (string, error) {
	if !id.Valid(serviceID) {
		return "", fmt.Errorf("invalid service id %q", serviceID)
	}
	name := turnPipelineName(serviceID)
	yamlBytes := buildTurnPipelineYAML(serviceID)

	// 1. Check whether the pipeline already exists with matching YAML.
	if existingID, found, err := resolvePipelineIDByName(ctx, ports, projectID, name); err != nil {
		return "", err
	} else if found && existingID != "" {
		existing, readErr := fetchPipelineRead(ctx, ports, projectID, existingID)
		if readErr == nil && bytes.Equal(bytes.TrimSpace(existing.YAML), bytes.TrimSpace(yamlBytes)) {
			return existingID, nil
		}
		if readErr != nil && !isNotFoundError(readErr) {
			return "", readErr
		}
	}

	// 2. Missing or drifted: apply with a fresh random idempotency key.
	req := api.PipelineApplyRequest{
		ProjectID: projectID,
		Name:      name,
		YAML:      yamlBytes,
	}
	if err := req.Validate(); err != nil {
		return "", err
	}
	input, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	key, err := makeIdempotencyKey("", "pipeline.apply", deps.Login.Random)
	if err != nil {
		return "", err
	}
	inv := api.Invocation{
		Operation: "pipeline.apply",
		Request: api.Request{
			Input:          input,
			IdempotencyKey: key,
		},
	}
	if err := inv.Validate(); err != nil {
		return "", err
	}
	result, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		// On concurrent creation/update conflict, re-query pipeline.list and
		// verify YAML to converge cleanly.
		if isVersionConflictError(err) {
			if existingID, found, listErr := resolvePipelineIDByName(ctx, ports, projectID, name); listErr == nil && found && existingID != "" {
				if existing, readErr := fetchPipelineRead(ctx, ports, projectID, existingID); readErr == nil && bytes.Equal(bytes.TrimSpace(existing.YAML), bytes.TrimSpace(yamlBytes)) {
					return existingID, nil
				}
			}
		}
		return "", err
	}
	var applied api.PipelineApplyResult
	if len(result.Body) > 0 {
		if err := json.Unmarshal(result.Body, &applied); err != nil {
			return "", fmt.Errorf("invalid pipeline.apply response: %w", err)
		}
	}
	if applied.PipelineID != "" {
		return applied.PipelineID, nil
	}
	return name, nil
}

func validateTaskStateForTurn(taskView api.TaskReadResult) error {
	taskID := taskView.TaskID
	switch taskView.State {
	case "cancelled":
		return fmt.Errorf("task %q is cancelled and cannot run a turn", taskID)
	case "waiting":
		if taskView.Question != nil && taskView.Question.QuestionID != "" {
			return fmt.Errorf("task %q is waiting for a reply to question %q; answer via 'kodema task reply %s --answer <text>'",
				taskID, taskView.Question.QuestionID, taskID)
		}
		return fmt.Errorf("task %q is waiting for a reply; answer via 'kodema task reply %s --answer <text>'", taskID, taskID)
	}
	return nil
}

func validateTaskPipelineEligibility(taskView api.TaskReadResult, resolvedPipeline string) error {
	if err := validateTaskStateForTurn(taskView); err != nil {
		return err
	}
	if taskView.State == "done" && resolvedPipeline != "" && taskView.SelectedPipeline != "" && resolvedPipeline == taskView.SelectedPipeline {
		return fmt.Errorf("task %q is already done on pipeline %q; specify a different pipeline to run a next stage", taskView.TaskID, resolvedPipeline)
	}
	return nil
}

type turnStartResult struct {
	Operation           string
	ExecutionID         string
	SupersededExecution string
	LifecycleVersion    uint64
	PipelineID          string
}

// startTurnExecution starts or restarts taskID on pipelineTarget according to
// Kodema's task lifecycle semantics:
//   - cancelled/waiting tasks cannot run a turn and return an actionable error
//   - open tasks with a prior CurrentExecution use task.restart (atomically
//     superseding any active execution or launching cleanly after a terminal one)
//   - open tasks with no CurrentExecution, and done tasks transitioning to a
//     new pipeline stage, use task.start
func startTurnExecution(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	projectID string,
	taskView api.TaskReadResult,
	pipelineTarget string,
	resolvedByName bool,
	inputs map[string]string,
	completesTask *bool,
) (turnStartResult, error) {
	taskID := taskView.TaskID
	if err := validateTaskPipelineEligibility(taskView, pipelineTarget); err != nil {
		return turnStartResult{}, err
	}

	useRestart := taskView.State == "open" && taskView.CurrentExecution != ""
	operation := "task.start"
	if useRestart {
		operation = "task.restart"
	}

	var expectedVer *uint64
	if taskView.LifecycleVersion > 0 {
		v := taskView.LifecycleVersion
		expectedVer = &v
	}

	invoke := func(pipelineID string) (api.Result, error) {
		var (
			rawInput []byte
			err      error
		)
		if useRestart {
			req := api.TaskRestartRequest{
				TaskID:        taskID,
				Reason:        "interactive turn",
				PipelineID:    pipelineID,
				Inputs:        inputs,
				CompletesTask: completesTask,
			}
			if err := req.Validate(); err != nil {
				return api.Result{}, err
			}
			rawInput, err = json.Marshal(req)
		} else {
			req := api.TaskStartRequest{
				TaskID:        taskID,
				PipelineID:    pipelineID,
				Inputs:        inputs,
				CompletesTask: completesTask,
			}
			if err := req.Validate(); err != nil {
				return api.Result{}, err
			}
			rawInput, err = json.Marshal(req)
		}
		if err != nil {
			return api.Result{}, err
		}
		key, err := makeIdempotencyKey("", operation, deps.Login.Random)
		if err != nil {
			return api.Result{}, err
		}
		inv := api.Invocation{
			Operation: operation,
			Request: api.Request{
				Input:           rawInput,
				ExpectedVersion: expectedVer,
				IdempotencyKey:  key,
			},
		}
		if err := inv.Validate(); err != nil {
			return api.Result{}, err
		}
		return ports.Client.Invoke(ctx, inv)
	}

	activePipelineID := pipelineTarget
	res, err := invoke(activePipelineID)
	if err != nil && activePipelineID != "" && !resolvedByName && projectID != "" && isNotFoundError(err) {
		if resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, activePipelineID); lookupErr == nil && found && resolved != activePipelineID {
			activePipelineID = resolved
			res, err = invoke(activePipelineID)
		}
	}
	if err != nil {
		return turnStartResult{}, err
	}

	out := turnStartResult{
		Operation:  operation,
		PipelineID: activePipelineID,
	}
	if useRestart {
		var restarted api.TaskRestartResult
		if len(res.Body) > 0 {
			if err := json.Unmarshal(res.Body, &restarted); err != nil {
				return turnStartResult{}, fmt.Errorf("invalid task.restart response: %w", err)
			}
		}
		out.ExecutionID = restarted.ExecutionID
		out.SupersededExecution = restarted.SupersededExecution
		out.LifecycleVersion = restarted.LifecycleVersion
		return out, nil
	}
	var started api.TaskStartResult
	if len(res.Body) > 0 {
		if err := json.Unmarshal(res.Body, &started); err != nil {
			return turnStartResult{}, fmt.Errorf("invalid task.start response: %w", err)
		}
	}
	out.ExecutionID = started.ExecutionID
	out.LifecycleVersion = started.LifecycleVersion
	return out, nil
}

// lockedWriter synchronizes all writes to an underlying io.Writer so async SSE
// events and synchronous CLI/interactive writes never race or interleave.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func newLockedWriter(w io.Writer) *lockedWriter {
	if w == nil {
		w = io.Discard
	}
	return &lockedWriter{w: w}
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

func (lw *lockedWriter) Printf(format string, args ...any) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	_, _ = fmt.Fprintf(lw.w, format, args...)
}

func (lw *lockedWriter) Println(args ...any) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	_, _ = fmt.Fprintln(lw.w, args...)
}

type sseEventItem struct {
	event api.StreamEvent
	err   error
}

// eventStreamPump wraps a client.EventStream in a dedicated background reader
// goroutine with deterministic cancellation and leak-free shutdown via Close.
type eventStreamPump struct {
	cancel    context.CancelFunc
	stream    client.EventStream
	events    chan sseEventItem
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func startEventStreamPump(parentCtx context.Context, transport client.Transport, req client.EventStreamRequest) (*eventStreamPump, error) {
	streamCtx, cancel := context.WithCancel(parentCtx)
	stream, err := openProjectEventStream(streamCtx, transport, req)
	if err != nil {
		cancel()
		return nil, err
	}
	pump := &eventStreamPump{
		cancel: cancel,
		stream: stream,
		events: make(chan sseEventItem, 64),
	}
	pump.wg.Add(1)
	go func() {
		defer pump.wg.Done()
		defer close(pump.events)
		for {
			evt, nextErr := stream.Next(streamCtx)
			if nextErr != nil {
				select {
				case pump.events <- sseEventItem{err: nextErr}:
				case <-streamCtx.Done():
				}
				return
			}
			select {
			case pump.events <- sseEventItem{event: evt}:
			case <-streamCtx.Done():
				return
			}
		}
	}()
	return pump, nil
}

func (p *eventStreamPump) Events() <-chan sseEventItem {
	return p.events
}

func (p *eventStreamPump) Close() {
	if p == nil {
		return
	}
	p.closeOnce.Do(func() {
		p.cancel()
		if p.stream != nil {
			_ = p.stream.Close()
		}
		p.wg.Wait()
	})
}

type eventDeduper struct {
	lastSeq uint64
	seenIDs map[string]struct{}
}

func newEventDeduper() *eventDeduper {
	return &eventDeduper{seenIDs: make(map[string]struct{})}
}

func (d *eventDeduper) Accept(evt api.StreamEvent) bool {
	if evt.Sequence > 0 && evt.Sequence <= d.lastSeq {
		return false
	}
	if evt.ID != "" {
		if _, dup := d.seenIDs[evt.ID]; dup {
			return false
		}
		if len(d.seenIDs) >= 4096 {
			clear(d.seenIDs)
		}
		d.seenIDs[evt.ID] = struct{}{}
	}
	if evt.Sequence > d.lastSeq {
		d.lastSeq = evt.Sequence
	}
	return true
}

func parseEventDataMap(raw json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	return obj
}

func dataStringField(data map[string]any, keys ...string) string {
	for _, key := range keys {
		if raw, ok := data[key]; ok {
			if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func isEventForTaskOrExec(evt api.StreamEvent, data map[string]any, taskID string, matchExec func(string) bool) bool {
	if evt.SubjectID == taskID {
		return true
	}
	if dataStringField(data, "task_id") == taskID {
		return true
	}
	if matchExec != nil {
		if evt.SubjectID != "" && matchExec(evt.SubjectID) {
			return true
		}
		if execID := dataStringField(data, "execution_id"); execID != "" && matchExec(execID) {
			return true
		}
		if evt.CorrelationID != "" && matchExec(evt.CorrelationID) {
			return true
		}
	}
	return false
}

func terminalStateFromEvent(evt api.StreamEvent, data map[string]any, taskID, execID string) (string, bool) {
	isExec := execID != "" && (evt.SubjectID == execID || dataStringField(data, "execution_id") == execID)
	isTask := taskID != "" && (evt.SubjectID == taskID || dataStringField(data, "task_id") == taskID)
	switch evt.Type {
	case "execution.succeeded":
		if isExec {
			return "succeeded", true
		}
	case "execution.failed":
		if isExec {
			return "failed", true
		}
	case "execution.cancelled":
		if isExec {
			return "cancelled", true
		}
	case "task.question":
		if isTask {
			return "waiting", true
		}
	case "task.cancelled":
		if isTask {
			return "cancelled", true
		}
	case "task.completed":
		if isTask {
			return "succeeded", true
		}
	}
	return "", false
}

func formatTaskEventLine(evt api.StreamEvent, data map[string]any) string {
	switch evt.Type {
	case "observation.custom":
		service := dataStringField(data, "service")
		if service == "" {
			service = evt.Source.PrincipalID
		}
		mode := dataStringField(data, "mode")
		phase := dataStringField(data, "phase", "status")
		detail := dataStringField(data, "detail", "message", "body")
		if phase != "" {
			label := service
			if label == "" {
				label = "agent"
			}
			if mode != "" {
				label += " (" + mode + ")"
			}
			if detail != "" {
				return fmt.Sprintf("[progress] %s: %s — %s", label, phase, singleLine(detail, 160))
			}
			return fmt.Sprintf("[progress] %s: %s", label, phase)
		}
		if detail != "" {
			author := service
			if author == "" {
				author = "observation"
			}
			return fmt.Sprintf("[observation] %s: %s", author, singleLine(detail, 160))
		}
		return fmt.Sprintf("[observation] %s", summarizeEventData(evt))

	case "task.comment", "task.commented":
		author := dataStringField(data, "author")
		if author == "" {
			author = evt.Source.PrincipalID
		}
		body := dataStringField(data, "body", "message", "text")
		if body == "" {
			body = summarizeEventData(evt)
		}
		return fmt.Sprintf("[comment] %s: %s", orDash(author), singleLine(body, 200))

	case "task.question":
		author := evt.Source.PrincipalID
		body := dataStringField(data, "question", "body")
		if body == "" {
			if len(evt.Data) > 0 {
				body = summarizeEventData(evt)
			} else {
				body = "waiting for reply"
			}
		}
		return fmt.Sprintf("[question] %s: %s", orDash(author), singleLine(body, 200))

	case "task.reply":
		author := evt.Source.PrincipalID
		body := dataStringField(data, "answer", "body")
		if body == "" {
			if len(evt.Data) > 0 {
				body = summarizeEventData(evt)
			} else {
				body = "replied"
			}
		}
		return fmt.Sprintf("[reply] %s: %s", orDash(author), singleLine(body, 200))

	case "task.completed":
		reason := dataStringField(data, "reason")
		if reason != "" {
			return fmt.Sprintf("[task] completed: %s", singleLine(reason, 160))
		}
		return "[task] completed"

	case "task.cancelled":
		return "[task] cancelled"

	case "action.requested", "request.activated":
		action := dataStringField(data, "action_name", "name", "action_id")
		if action == "" {
			action = evt.SubjectID
		}
		assignment := dataStringField(data, "assignment")
		if assignment != "" {
			return fmt.Sprintf("[action] requested %s (%s)", orDash(action), assignment)
		}
		return fmt.Sprintf("[action] requested %s", orDash(action))

	case "request.resolved":
		action := dataStringField(data, "action_name", "name", "action_id")
		if action == "" {
			action = evt.SubjectID
		}
		decision := dataStringField(data, "decision")
		note := dataStringField(data, "note", "reason")
		base := fmt.Sprintf("[action] resolved %s", orDash(action))
		if decision != "" {
			base += " (" + decision + ")"
		}
		if note != "" {
			base += ": " + singleLine(note, 140)
		}
		return base

	case "action.transition":
		action := dataStringField(data, "action_name", "name", "action_id")
		if action == "" {
			action = evt.SubjectID
		}
		state := dataStringField(data, "state", "to", "next_state")
		if state != "" {
			return fmt.Sprintf("[action] %s -> %s", orDash(action), state)
		}
		return fmt.Sprintf("[action] %s %s", orDash(action), summarizeEventData(evt))

	case "execution.queued", "execution.started", "execution.succeeded", "execution.failed", "execution.cancelled":
		state := strings.TrimPrefix(evt.Type, "execution.")
		execID := dataStringField(data, "execution_id")
		if execID == "" {
			execID = evt.SubjectID
		}
		detail := dataStringField(data, "detail", "reason", "failure_kind")
		if detail != "" {
			return fmt.Sprintf("[execution] %s %s: %s", orDash(execID), state, singleLine(detail, 140))
		}
		return fmt.Sprintf("[execution] %s %s", orDash(execID), state)

	default:
		return fmt.Sprintf("[%s] %s %s", orDash(evt.Type), orDash(evt.SubjectID), summarizeEventData(evt))
	}
}

func collectExecutionOutputs(inspected inspectedExecution) (map[string]string, []string) {
	outputs := make(map[string]string)
	var notes []string
	for _, act := range inspected.Actions {
		for k, v := range act.Outputs {
			outputs[k] = v
		}
		if trimmed := strings.TrimSpace(act.Note); trimmed != "" {
			notes = append(notes, trimmed)
		}
	}
	if len(outputs) == 0 {
		return nil, notes
	}
	return outputs, notes
}

func formatTaskMessageBlock(msg api.TaskMessage) string {
	var b strings.Builder
	atStr := "-"
	if !msg.At.IsZero() {
		atStr = msg.At.UTC().Format(time.RFC3339)
	}
	fmt.Fprintf(&b, "[%s] %s:\n%s\n", atStr, orDash(msg.Author), msg.Body)
	if refs := formatReferences(msg.References); refs != "" {
		fmt.Fprintf(&b, "  refs: %s\n", refs)
	}
	return b.String()
}

// sliceTurnResponseMessages extracts messages added after the user's posted
// prompt. When anchoredAfterComment is false, it scans forward from preCount
// for postedBody so concurrent task.ask/task.reply messages cannot shift the
// user's own prompt into the returned slice.
func sliceTurnResponseMessages(messages []api.TaskMessage, preCount int, postedBody string, anchoredAfterComment bool) []api.TaskMessage {
	if preCount < 0 {
		preCount = 0
	}
	start := preCount
	if postedBody != "" && !anchoredAfterComment {
		found := false
		for i := preCount; i < len(messages); i++ {
			if messages[i].Body == postedBody {
				start = i + 1
				found = true
				break
			}
		}
		if !found {
			start = preCount + 1
		}
	}
	if start >= len(messages) {
		return nil
	}
	return messages[start:]
}

func renderTurnOutcomeText(out *lockedWriter, state string, newMessages []api.TaskMessage, outputs map[string]string, notes []string, failureInfo *api.ExecutionFailure, questionInfo *api.TaskQuestion) {
	var b strings.Builder
	if len(newMessages) > 0 {
		for _, msg := range newMessages {
			b.WriteString(formatTaskMessageBlock(msg))
		}
	}
	if len(notes) > 0 && len(newMessages) == 0 {
		for _, note := range notes {
			fmt.Fprintf(&b, "note: %s\n", note)
		}
	}
	if len(outputs) > 0 {
		keys := make([]string, 0, len(outputs))
		for k := range outputs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "%s\t%s\n", k, outputs[k])
		}
	}
	if failureInfo != nil {
		var parts []string
		for _, p := range []string{failureInfo.Kind, failureInfo.Reason, failureInfo.Detail} {
			if strings.TrimSpace(p) != "" {
				parts = append(parts, strings.TrimSpace(p))
			}
		}
		if len(parts) > 0 {
			fmt.Fprintf(&b, "failure: %s\n", strings.Join(parts, ": "))
		}
	}
	if questionInfo != nil {
		fmt.Fprintf(&b, "waiting for reply (%s -> %s): %s\n",
			questionInfo.QuestionID, questionInfo.Assignment, singleLine(questionInfo.Body, 200))
	}
	if state == "failed" || state == "cancelled" {
		fmt.Fprintf(&b, "turn %s\n", state)
	}
	if b.Len() > 0 {
		_, _ = out.Write([]byte(b.String()))
	}
}

type taskPromptJSONResult struct {
	TaskID           string                `json:"task_id"`
	ExecutionID      string                `json:"execution_id"`
	PipelineID       string                `json:"pipeline_id,omitempty"`
	Service          string                `json:"service,omitempty"`
	Mode             string                `json:"mode,omitempty"`
	Operation        string                `json:"operation"`
	State            string                `json:"state"`
	ContentVersion   uint64                `json:"content_version,omitempty"`
	LifecycleVersion uint64                `json:"lifecycle_version,omitempty"`
	Messages         []api.TaskMessage     `json:"messages,omitempty"`
	Outputs          map[string]string     `json:"outputs,omitempty"`
	Notes            []string              `json:"notes,omitempty"`
	Failure          *api.ExecutionFailure `json:"failure,omitempty"`
	Question         *api.TaskQuestion     `json:"question,omitempty"`
}

// runTaskPrompt implements `kodema task prompt <task-id> [message]`.
func runTaskPrompt(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"task", "prompt"})
	}
	var (
		stdinFlag    bool
		serviceFlag  string
		modeFlag     string
		pipelineFlag string
		repoFlag     string
		baseRefFlag  string
		sessionFlag  string
		noWatchFlag  bool
		projectFlag  string
		outputFlag   string
	)
	spec := newArgSpec()
	spec.boolFlag(&stdinFlag, "--stdin")
	spec.stringFlag(&serviceFlag, "--service")
	spec.stringFlag(&modeFlag, "--mode")
	spec.stringFlag(&pipelineFlag, "--pipeline")
	spec.stringFlag(&repoFlag, "--repo", "--repository")
	spec.stringFlag(&baseRefFlag, "--base-ref")
	spec.stringFlag(&sessionFlag, "--session")
	spec.boolFlag(&noWatchFlag, "--no-watch")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) < 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "task prompt requires <task-id> [message]")
	}
	taskID := strings.TrimSpace(positionals[0])
	if err := (api.TaskReadRequest{TaskID: taskID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if stdinFlag && len(positionals) > 1 {
		return usage(ports.Err, "specify either a positional message or --stdin, not both")
	}
	if !stdinFlag && len(positionals) == 1 {
		return usage(ports.Err, "task prompt requires a message argument or --stdin")
	}

	pipelineTarget := strings.TrimSpace(pipelineFlag)
	serviceID := strings.TrimSpace(serviceFlag)
	if pipelineTarget != "" && serviceID != "" {
		return usage(ports.Err, "specify only one of --pipeline or --service")
	}
	if pipelineTarget != "" {
		for _, flagName := range []string{"--mode", "--repo", "--base-ref", "--session"} {
			if seen[flagName] {
				return usage(ports.Err, fmt.Sprintf("%s cannot be combined with --pipeline", flagName))
			}
		}
	}
	mode := strings.TrimSpace(modeFlag)
	if pipelineTarget == "" {
		if mode == "" {
			mode = defaultTurnMode
		}
		if !isValidTurnMode(mode) {
			return usage(ports.Err, fmt.Sprintf("unknown --mode %q; want chat, plan, implement, or fix", mode))
		}
	} else {
		mode = ""
	}
	sessionPolicy := strings.TrimSpace(sessionFlag)
	if !isValidTurnSession(sessionPolicy) {
		return usage(ports.Err, fmt.Sprintf("unknown --session %q; want fresh or reuse", sessionPolicy))
	}
	if serviceID != "" && !id.Valid(serviceID) {
		return usage(ports.Err, fmt.Sprintf("invalid --service %q", serviceID))
	}

	outputFormat, err := resolvePromptOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}

	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" && (pipelineTarget == "" || !noWatchFlag || strings.Contains(pipelineTarget, ".")) {
		return usage(ports.Err, "task prompt requires --project <id> or KODEMA_PROJECT")
	}

	var message string
	if stdinFlag {
		if ports.In == nil {
			return failure(ports.Err, fmt.Errorf("stdin is not configured"))
		}
		data, readErr := io.ReadAll(io.LimitReader(ports.In, int64(api.MaxRequestBytes)+2))
		if readErr != nil {
			return failure(ports.Err, fmt.Errorf("cannot read prompt from stdin: %w", readErr))
		}
		message = trimSingleTrailingNewline(string(data))
	} else {
		message = strings.Join(positionals[1:], " ")
	}
	if strings.TrimSpace(message) == "" {
		return usage(ports.Err, "task prompt message must not be empty")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	// 1. Read-only preflight: validate task state, resolve pipeline/service,
	// and open SSE stream before mutating the task with task.comment.
	_, beforeTask, err := fetchTaskRead(ctx, ports, taskID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if err := validateTaskStateForTurn(beforeTask); err != nil {
		return failure(ports.Err, err)
	}

	var (
		resolvedPipeline string
		resolvedByName   bool
		turnInputs       map[string]string
		completesTaskPtr *bool
	)
	if pipelineTarget != "" {
		resolvedPipeline, resolvedByName, err = resolveTaskPipelineTarget(ctx, ports, projectID, pipelineTarget)
		if err != nil {
			return failure(ports.Err, err)
		}
		if beforeTask.State == "done" && !resolvedByName && projectID != "" && beforeTask.SelectedPipeline != "" && resolvedPipeline != beforeTask.SelectedPipeline {
			if byName, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, resolvedPipeline); lookupErr == nil && found {
				resolvedPipeline = byName
				resolvedByName = true
			}
		}
	} else {
		serviceID, err = resolveTurnService(ctx, ports, projectID, serviceID)
		if err != nil {
			return failure(ports.Err, err)
		}
		resolvedPipeline, err = ensureTurnPipeline(ctx, ports, deps, projectID, serviceID)
		if err != nil {
			return failure(ports.Err, err)
		}
		resolvedByName = true
		turnInputs = map[string]string{
			"mode":       mode,
			"repository": strings.TrimSpace(repoFlag),
			"base_ref":   strings.TrimSpace(baseRefFlag),
			"session":    sessionPolicy,
		}
		completes := false
		completesTaskPtr = &completes
	}
	if err := validateTaskPipelineEligibility(beforeTask, resolvedPipeline); err != nil {
		return failure(ports.Err, err)
	}

	var pump *eventStreamPump
	if !noWatchFlag {
		pump, err = startEventStreamPump(ctx, ports.Client, client.EventStreamRequest{
			ProjectID: projectID,
		})
		if err != nil {
			if ctx.Err() != nil {
				fmt.Fprintln(ports.Err, "prompt watch canceled")
				return ExitFailure
			}
			return failure(ports.Err, err)
		}
		defer pump.Close()
	}

	// 2. Post the prompt message via task.comment with optimistic-concurrency retry.
	commentRes, beforeTask, err := postTaskCommentWithRetry(ctx, ports, deps, taskID, message, nil, &beforeTask)
	if err != nil {
		return failure(ports.Err, err)
	}
	preMsgCount := len(beforeTask.Messages)
	anchoredAfterComment := false

	// 3. If lifecycle version drifted concurrently, re-read a single consistent
	// task snapshot and re-validate eligibility before starting the turn.
	if commentRes.LifecycleVersion > 0 && commentRes.LifecycleVersion != beforeTask.LifecycleVersion {
		_, freshTask, readErr := fetchTaskRead(ctx, ports, taskID)
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		beforeTask = freshTask
		if len(beforeTask.Messages) > preMsgCount {
			preMsgCount = len(beforeTask.Messages)
			anchoredAfterComment = true
		}
	}
	if err := validateTaskPipelineEligibility(beforeTask, resolvedPipeline); err != nil {
		return failure(ports.Err, err)
	}

	// 4. Start or restart the task on the resolved pipeline.
	started, err := startTurnExecution(ctx, ports, deps, projectID, beforeTask, resolvedPipeline, resolvedByName, turnInputs, completesTaskPtr)
	if err != nil {
		return failure(ports.Err, err)
	}

	out := newLockedWriter(ports.Out)
	progressOut := out
	if outputFormat == "json" {
		// Keep stdout strictly valid JSON in --output json mode.
		progressOut = newLockedWriter(ports.Err)
	}

	if noWatchFlag {
		if outputFormat == "json" {
			payload := taskPromptJSONResult{
				TaskID:           taskID,
				ExecutionID:      started.ExecutionID,
				PipelineID:       started.PipelineID,
				Service:          serviceID,
				Mode:             mode,
				Operation:        started.Operation,
				State:            "started",
				ContentVersion:   commentRes.ContentVersion,
				LifecycleVersion: started.LifecycleVersion,
			}
			if err := json.NewEncoder(out).Encode(payload); err != nil {
				return failure(ports.Err, err)
			}
			return ExitSuccess
		}
		out.Printf("task_id\t%s\nexecution_id\t%s\n", taskID, started.ExecutionID)
		if started.PipelineID != "" {
			out.Printf("pipeline_id\t%s\n", started.PipelineID)
		}
		if serviceID != "" {
			out.Printf("service\t%s\nmode\t%s\n", serviceID, mode)
		}
		if commentRes.ContentVersion > 0 {
			out.Printf("content_version\t%d\n", commentRes.ContentVersion)
		}
		if started.LifecycleVersion > 0 {
			out.Printf("lifecycle_version\t%d\n", started.LifecycleVersion)
		}
		return ExitSuccess
	}

	if outputFormat != "json" {
		if serviceID != "" {
			progressOut.Printf("started turn on %s (execution=%s service=%s mode=%s)\n", taskID, started.ExecutionID, serviceID, mode)
		} else {
			progressOut.Printf("started pipeline %s on %s (execution=%s)\n", started.PipelineID, taskID, started.ExecutionID)
		}
	}

	// 5. Tail live SSE events until the turn reaches a terminal state.
	deduper := newEventDeduper()
	finalState := ""
	for finalState == "" {
		select {
		case <-ctx.Done():
			pump.Close()
			fmt.Fprintln(ports.Err, "prompt watch canceled")
			return ExitFailure
		case item, ok := <-pump.Events():
			if !ok {
				finalState = "eof"
				break
			}
			if item.err != nil {
				if ctx.Err() != nil {
					pump.Close()
					fmt.Fprintln(ports.Err, "prompt watch canceled")
					return ExitFailure
				}
				if errors.Is(item.err, io.EOF) {
					finalState = "eof"
					break
				}
				pump.Close()
				return failure(ports.Err, item.err)
			}
			evt := item.event
			if !deduper.Accept(evt) {
				continue
			}
			data := parseEventDataMap(evt.Data)
			if !isEventForTaskOrExec(evt, data, taskID, func(candidate string) bool {
				return started.ExecutionID != "" && candidate == started.ExecutionID
			}) {
				continue
			}
			if outputFormat != "json" {
				progressOut.Println(formatTaskEventLine(evt, data))
			}
			if state, done := terminalStateFromEvent(evt, data, taskID, started.ExecutionID); done {
				finalState = state
			}
		}
	}
	pump.Close()

	// 6. Inspect final execution state & newly added messages.
	var (
		outputs      map[string]string
		notes        []string
		failureInfo  *api.ExecutionFailure
		questionInfo *api.TaskQuestion
	)
	if started.ExecutionID != "" {
		if inspected, inspectErr := fetchExecutionInspect(ctx, ports, started.ExecutionID); inspectErr == nil {
			if finalState == "eof" {
				if s := inspected.effectiveState(); s == "succeeded" || s == "failed" || s == "cancelled" {
					finalState = s
				}
			}
			outputs, notes = collectExecutionOutputs(inspected)
			failureInfo = inspected.Failure
		}
	}

	var newMessages []api.TaskMessage
	finalContentVer := commentRes.ContentVersion
	finalLifecycleVer := started.LifecycleVersion
	_, afterTask, readErr := fetchTaskRead(ctx, ports, taskID)
	if readErr != nil {
		if finalState == "eof" {
			return failure(ports.Err, fmt.Errorf("event stream closed before execution %s reached a terminal state", started.ExecutionID))
		}
		if outputFormat == "json" {
			return failure(ports.Err, fmt.Errorf("failed to read updated task %s after turn: %w", taskID, readErr))
		}
		fmt.Fprintf(ports.Err, "warning: failed to read updated task %s after turn: %v\n", taskID, readErr)
	} else {
		if afterTask.ContentVersion > 0 {
			finalContentVer = afterTask.ContentVersion
		}
		if afterTask.LifecycleVersion > 0 {
			finalLifecycleVer = afterTask.LifecycleVersion
		}
		questionInfo = afterTask.Question
		if afterTask.State == "waiting" && (finalState == "cancelled" || finalState == "eof" || finalState == "") {
			finalState = "waiting"
		}
		newMessages = sliceTurnResponseMessages(afterTask.Messages, preMsgCount, message, anchoredAfterComment)
	}
	if finalState == "eof" {
		return failure(ports.Err, fmt.Errorf("event stream closed before execution %s reached a terminal state", started.ExecutionID))
	}

	if outputFormat == "json" {
		payload := taskPromptJSONResult{
			TaskID:           taskID,
			ExecutionID:      started.ExecutionID,
			PipelineID:       started.PipelineID,
			Service:          serviceID,
			Mode:             mode,
			Operation:        started.Operation,
			State:            finalState,
			ContentVersion:   finalContentVer,
			LifecycleVersion: finalLifecycleVer,
			Messages:         newMessages,
			Outputs:          outputs,
			Notes:            notes,
			Failure:          failureInfo,
			Question:         questionInfo,
		}
		if err := json.NewEncoder(out).Encode(payload); err != nil {
			return failure(ports.Err, err)
		}
	} else {
		renderTurnOutcomeText(out, finalState, newMessages, outputs, notes, failureInfo, questionInfo)
	}

	if finalState == "failed" || finalState == "cancelled" {
		return ExitFailure
	}
	return ExitSuccess
}

// chatSession holds mutex-synchronized state shared between the interactive
// command loop and the background SSE listener goroutine in `kodema task chat`.
type chatSession struct {
	taskID    string
	projectID string

	mu                  sync.Mutex
	mode                string
	serviceID           string
	repo                string
	baseRef             string
	sessionPolicy       string
	knownExecs          map[string]bool
	recentTerminal      map[string]string
	recentTerminalOrder []string
	recentQuestion      bool
	activeExec          string
	turnDone            chan string
	streamEnded         bool
	streamErr           error
	renderedMsgCount    int
	localTurnActive     bool
	localPosts          map[string]int
	sseComments         map[string]int
}

func newChatSession(taskID, projectID, serviceID, mode, repo, baseRef, sessionPolicy string, initial api.TaskReadResult) *chatSession {
	known := make(map[string]bool, len(initial.ExecutionHistory)+1)
	for _, execID := range initial.ExecutionHistory {
		if execID != "" {
			known[execID] = true
		}
	}
	if initial.CurrentExecution != "" {
		known[initial.CurrentExecution] = true
	}
	return &chatSession{
		taskID:           taskID,
		projectID:        projectID,
		mode:             mode,
		serviceID:        serviceID,
		repo:             repo,
		baseRef:          baseRef,
		sessionPolicy:    sessionPolicy,
		knownExecs:       known,
		recentTerminal:   make(map[string]string),
		renderedMsgCount: len(initial.Messages),
		localPosts:       make(map[string]int),
		sseComments:      make(map[string]int),
	}
}

func (s *chatSession) matchExec(candidate string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.knownExecs[candidate] || (s.activeExec != "" && candidate == s.activeExec)
}

func (s *chatSession) registerExec(execID string) {
	if execID == "" {
		return
	}
	s.mu.Lock()
	s.knownExecs[execID] = true
	s.mu.Unlock()
}

func (s *chatSession) setLocalTurnActive(active bool) {
	s.mu.Lock()
	s.localTurnActive = active
	s.mu.Unlock()
}

func (s *chatSession) isLocalTurnActive() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.localTurnActive
}

func (s *chatSession) clearRecentQuestion() {
	s.mu.Lock()
	s.recentQuestion = false
	s.mu.Unlock()
}

func (s *chatSession) markLocalPost(body string) {
	if body == "" {
		return
	}
	s.mu.Lock()
	s.localPosts[body]++
	s.mu.Unlock()
}

func (s *chatSession) consumeLocalPostLocked(body string) bool {
	if n := s.localPosts[body]; n > 0 {
		if n == 1 {
			delete(s.localPosts, body)
		} else {
			s.localPosts[body] = n - 1
		}
		return true
	}
	return false
}

func (s *chatSession) recordSSEComment(author, body string) {
	if body == "" {
		return
	}
	key := author + "\x00" + body
	s.mu.Lock()
	if len(s.sseComments) >= maxRecentTerminalEntries {
		clear(s.sseComments)
	}
	s.sseComments[key]++
	s.mu.Unlock()
}

func (s *chatSession) consumeSSECommentLocked(author, body string) bool {
	for _, key := range []string{author + "\x00" + body, "\x00" + body} {
		if n := s.sseComments[key]; n > 0 {
			if n == 1 {
				delete(s.sseComments, key)
			} else {
				s.sseComments[key] = n - 1
			}
			return true
		}
	}
	return false
}

func (s *chatSession) advanceRenderedMessages(count int, postedBody string) {
	s.mu.Lock()
	if count > s.renderedMsgCount {
		s.renderedMsgCount = count
	}
	if postedBody != "" {
		s.consumeLocalPostLocked(postedBody)
	}
	s.mu.Unlock()
}

func (s *chatSession) applyTaskSync(taskView api.TaskReadResult) []api.TaskMessage {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, execID := range taskView.ExecutionHistory {
		if execID != "" {
			s.knownExecs[execID] = true
		}
	}
	if taskView.CurrentExecution != "" {
		s.knownExecs[taskView.CurrentExecution] = true
	}

	if s.localTurnActive || len(taskView.Messages) <= s.renderedMsgCount {
		return nil
	}
	candidates := taskView.Messages[s.renderedMsgCount:]
	s.renderedMsgCount = len(taskView.Messages)

	var toPrint []api.TaskMessage
	for _, msg := range candidates {
		if s.consumeLocalPostLocked(msg.Body) {
			continue
		}
		if s.consumeSSECommentLocked(msg.Author, msg.Body) {
			continue
		}
		toPrint = append(toPrint, msg)
	}
	return toPrint
}

func (s *chatSession) recordTerminalLocked(execID, state string) {
	if execID == "" {
		return
	}
	if _, exists := s.recentTerminal[execID]; !exists {
		if len(s.recentTerminalOrder) >= maxRecentTerminalEntries {
			oldest := s.recentTerminalOrder[0]
			delete(s.recentTerminal, oldest)
			copy(s.recentTerminalOrder, s.recentTerminalOrder[1:])
			s.recentTerminalOrder[len(s.recentTerminalOrder)-1] = execID
		} else {
			s.recentTerminalOrder = append(s.recentTerminalOrder, execID)
		}
	}
	s.recentTerminal[execID] = state
}

// beginTurnWait atomically registers execID and either returns an already-seen
// terminal state (or "eof" if the SSE stream already ended) or installs a
// notification channel for the SSE listener.
func (s *chatSession) beginTurnWait(execID string) (string, <-chan string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if execID != "" {
		s.knownExecs[execID] = true
		if term, ok := s.recentTerminal[execID]; ok {
			if term == "cancelled" && s.recentQuestion {
				return "waiting", nil
			}
			return term, nil
		}
	}
	if s.streamEnded {
		return "eof", nil
	}
	ch := make(chan string, 1)
	s.activeExec = execID
	s.turnDone = ch
	return "", ch
}

func (s *chatSession) endTurnWait() {
	s.mu.Lock()
	s.activeExec = ""
	s.turnDone = nil
	s.mu.Unlock()
}

func (s *chatSession) recordEvent(evt api.StreamEvent, data map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	isTask := evt.SubjectID == s.taskID || dataStringField(data, "task_id") == s.taskID
	if isTask {
		switch evt.Type {
		case "task.question":
			s.recentQuestion = true
		case "task.reply":
			s.recentQuestion = false
		}
	}

	if dataStringField(data, "task_id") == s.taskID {
		if execID := dataStringField(data, "execution_id"); execID != "" {
			s.knownExecs[execID] = true
		}
		if strings.HasPrefix(evt.Type, "execution.") && evt.SubjectID != "" {
			s.knownExecs[evt.SubjectID] = true
		}
	}

	if strings.HasPrefix(evt.Type, "execution.") {
		execID := dataStringField(data, "execution_id")
		if execID == "" {
			execID = evt.SubjectID
		}
		switch evt.Type {
		case "execution.succeeded":
			s.recordTerminalLocked(execID, "succeeded")
		case "execution.failed":
			s.recordTerminalLocked(execID, "failed")
		case "execution.cancelled":
			s.recordTerminalLocked(execID, "cancelled")
		}
	}

	if s.turnDone != nil {
		if state, done := terminalStateFromEvent(evt, data, s.taskID, s.activeExec); done {
			if state == "cancelled" && s.recentQuestion {
				state = "waiting"
			}
			select {
			case s.turnDone <- state:
			default:
			}
		}
	}
}

func (s *chatSession) notifyStreamEnded(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.streamEnded = true
	s.streamErr = err
	if s.turnDone != nil {
		select {
		case s.turnDone <- "eof":
		default:
		}
	}
}

func (s *chatSession) getStreamErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.streamErr
}

func (s *chatSession) getMode() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

func (s *chatSession) setMode(mode string) {
	s.mu.Lock()
	s.mode = mode
	s.mu.Unlock()
}

func (s *chatSession) getServiceID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serviceID
}

func (s *chatSession) setServiceID(serviceID string) {
	s.mu.Lock()
	s.serviceID = serviceID
	s.mu.Unlock()
}

type chatInputLine struct {
	text string
	err  error
	eof  bool
}

func syncTaskState(ctx context.Context, ports Ports, session *chatSession, out *lockedWriter) {
	if ctx.Err() != nil {
		return
	}
	_, taskView, err := fetchTaskRead(ctx, ports, session.taskID)
	if err != nil {
		return
	}
	newMsgs := session.applyTaskSync(taskView)
	for _, msg := range newMsgs {
		_, _ = out.Write([]byte(formatTaskMessageBlock(msg)))
	}
}

func renderChatHeaderAndThread(out *lockedWriter, taskView api.TaskReadResult, mode, serviceID, repo string) {
	var b strings.Builder
	fmt.Fprintf(&b, "Task %s: %s\n", orDash(taskView.TaskID), orDash(taskView.Title))
	fmt.Fprintf(&b, "State: %s  Mode: %s", orDash(taskView.State), orDash(mode))
	if serviceID != "" {
		fmt.Fprintf(&b, "  Service: %s", serviceID)
	}
	if repo != "" {
		fmt.Fprintf(&b, "  Repo: %s", repo)
	}
	if taskView.CurrentExecution != "" {
		fmt.Fprintf(&b, "  Execution: %s", taskView.CurrentExecution)
	}
	b.WriteByte('\n')
	if strings.TrimSpace(taskView.Description) != "" {
		fmt.Fprintf(&b, "Description: %s\n", singleLine(taskView.Description, 200))
	}
	if taskView.Question != nil {
		fmt.Fprintf(&b, "Waiting Question (%s -> %s): %s\n",
			taskView.Question.QuestionID, taskView.Question.Assignment, singleLine(taskView.Question.Body, 200))
	}
	fmt.Fprintf(&b, "--- Conversation (%d messages) ---\n", len(taskView.Messages))
	for _, msg := range taskView.Messages {
		b.WriteString(formatTaskMessageBlock(msg))
	}
	_, _ = out.Write([]byte(b.String()))
}

// runTaskChat implements `kodema task chat <task-id>`.
func runTaskChat(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"task", "chat"})
	}
	var (
		serviceFlag string
		modeFlag    string
		repoFlag    string
		baseRefFlag string
		sessionFlag string
		watchFlag   bool
		projectFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&serviceFlag, "--service")
	spec.stringFlag(&modeFlag, "--mode")
	spec.stringFlag(&repoFlag, "--repo", "--repository")
	spec.stringFlag(&baseRefFlag, "--base-ref")
	spec.stringFlag(&sessionFlag, "--session")
	spec.boolFlag(&watchFlag, "--watch")
	spec.stringFlag(&projectFlag, "--project", "-p")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "task chat requires <task-id>")
	}
	taskID := strings.TrimSpace(positionals[0])
	if err := (api.TaskReadRequest{TaskID: taskID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}

	mode := strings.TrimSpace(modeFlag)
	if mode == "" {
		mode = defaultTurnMode
	}
	if !isValidTurnMode(mode) {
		return usage(ports.Err, fmt.Sprintf("unknown --mode %q; want chat, plan, implement, or fix", mode))
	}
	sessionPolicy := strings.TrimSpace(sessionFlag)
	if !isValidTurnSession(sessionPolicy) {
		return usage(ports.Err, fmt.Sprintf("unknown --session %q; want fresh or reuse", sessionPolicy))
	}
	serviceID := strings.TrimSpace(serviceFlag)
	if serviceID != "" && !id.Valid(serviceID) {
		return usage(ports.Err, fmt.Sprintf("invalid --service %q", serviceID))
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" {
		return usage(ports.Err, "task chat requires --project <id> or KODEMA_PROJECT")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	// 1. Read and display initial task header + conversation thread.
	_, initialTask, err := fetchTaskRead(ctx, ports, taskID)
	if err != nil {
		return failure(ports.Err, err)
	}

	out := newLockedWriter(ports.Out)
	errOut := newLockedWriter(ports.Err)
	repo := strings.TrimSpace(repoFlag)
	baseRef := strings.TrimSpace(baseRefFlag)

	renderChatHeaderAndThread(out, initialTask, mode, serviceID, repo)

	// 2. Start background SSE subscription for live teammate comments & turn progress.
	session := newChatSession(taskID, projectID, serviceID, mode, repo, baseRef, sessionPolicy, initialTask)
	pump, err := startEventStreamPump(ctx, ports.Client, client.EventStreamRequest{
		ProjectID: projectID,
	})
	if err != nil {
		if ctx.Err() != nil {
			errOut.Println("chat canceled")
			return ExitFailure
		}
		return failure(errOut, err)
	}

	syncInterval := deps.ChatSyncInterval
	if syncInterval <= 0 {
		syncInterval = defaultChatSyncInterval
	}
	syncCtx, syncCancel := context.WithCancel(ctx)
	var shuttingDown atomic.Bool

	listenerDone := make(chan struct{})
	var listenerWG sync.WaitGroup
	listenerWG.Add(1)
	go func() {
		defer listenerWG.Done()
		defer close(listenerDone)

		ticker := time.NewTicker(syncInterval)
		defer ticker.Stop()

		handleStreamEnd := func(endErr error) {
			session.notifyStreamEnded(endErr)
			if !watchFlag && !shuttingDown.Load() && ctx.Err() == nil {
				if endErr != nil && !errors.Is(endErr, io.EOF) {
					errOut.Printf("warning: live event stream disconnected unexpectedly: %v\n", endErr)
				} else {
					errOut.Println("warning: live event stream closed unexpectedly")
				}
			}
		}

		deduper := newEventDeduper()
		for {
			select {
			case <-ticker.C:
				syncTaskState(syncCtx, ports, session, out)
			case item, ok := <-pump.Events():
				if !ok {
					handleStreamEnd(io.EOF)
					return
				}
				if item.err != nil {
					handleStreamEnd(item.err)
					return
				}
				evt := item.event
				if !deduper.Accept(evt) {
					continue
				}
				data := parseEventDataMap(evt.Data)
				if evt.Type == "execution.queued" {
					execID := dataStringField(data, "execution_id")
					if execID == "" {
						execID = evt.SubjectID
					}
					if execID != "" && !session.matchExec(execID) {
						syncTaskState(syncCtx, ports, session, out)
					}
				}
				session.recordEvent(evt, data)
				if !isEventForTaskOrExec(evt, data, taskID, session.matchExec) {
					continue
				}
				if evt.Type == "task.comment" || evt.Type == "task.commented" {
					author := dataStringField(data, "author")
					if author == "" {
						author = evt.Source.PrincipalID
					}
					body := dataStringField(data, "body", "message", "text")
					session.recordSSEComment(author, body)
				}
				out.Println(formatTaskEventLine(evt, data))
				if !session.isLocalTurnActive() {
					switch evt.Type {
					case "execution.succeeded", "execution.failed", "execution.cancelled", "task.reply":
						syncTaskState(syncCtx, ports, session, out)
					}
				}
			}
		}
	}()

	cleanup := func() {
		shuttingDown.Store(true)
		syncCancel()
		pump.Close()
		listenerWG.Wait()
	}
	defer cleanup()

	// 3. Read-only --watch mode: stream until context cancellation or stream EOF.
	if watchFlag {
		out.Printf("Watching task %s...\n", taskID)
		select {
		case <-ctx.Done():
			return ExitSuccess
		case <-listenerDone:
			streamErr := session.getStreamErr()
			if streamErr != nil && !errors.Is(streamErr, io.EOF) && ctx.Err() == nil {
				return failure(errOut, streamErr)
			}
			return ExitSuccess
		}
	}

	// 4. Interactive REPL reading lines from ports.In via a dedicated reader
	// goroutine so ctx cancellation exits immediately without hanging in Scan().
	if ports.In == nil {
		return ExitSuccess
	}

	out.Println("Commands: /note <msg>, /mode <chat|plan|implement|fix>, /run <pipeline> [k=v...], /status, /quit")

	inputCh := make(chan chatInputLine)
	inputStop := make(chan struct{})
	defer close(inputStop)

	go func() {
		scanner := bufio.NewScanner(ports.In)
		scanner.Buffer(make([]byte, 0, 8192), maxChatScannerLineBytes)
		for scanner.Scan() {
			select {
			case inputCh <- chatInputLine{text: scanner.Text()}:
			case <-inputStop:
				return
			case <-ctx.Done():
				return
			}
		}
		res := chatInputLine{err: scanner.Err(), eof: true}
		select {
		case inputCh <- res:
		case <-inputStop:
		case <-ctx.Done():
		}
	}()

	for {
		if ctx.Err() != nil {
			return ExitSuccess
		}
		var inputItem chatInputLine
		select {
		case <-ctx.Done():
			return ExitSuccess
		case inputItem = <-inputCh:
		}
		if inputItem.eof {
			if inputItem.err != nil && ctx.Err() == nil {
				return failure(errOut, inputItem.err)
			}
			return ExitSuccess
		}
		line := strings.TrimSpace(inputItem.text)
		if line == "" {
			continue
		}

		if line == "/quit" || line == "/exit" {
			return ExitSuccess
		}

		if line == "/help" {
			out.Println("Commands: /note <msg>, /mode <chat|plan|implement|fix>, /run <pipeline> [k=v...], /status, /quit")
			continue
		}

		if line == "/note" || strings.HasPrefix(line, "/note ") || strings.HasPrefix(line, "/note\t") {
			noteMsg := strings.TrimSpace(strings.TrimPrefix(line, "/note"))
			if noteMsg == "" {
				errOut.Println("usage: /note <message>")
				continue
			}
			res, _, noteErr := postTaskCommentWithRetry(ctx, ports, deps, taskID, noteMsg, nil, nil)
			if noteErr != nil {
				errOut.Printf("error: %v\n", noteErr)
				continue
			}
			session.markLocalPost(noteMsg)
			out.Printf("note posted (content_version=%d)\n", res.ContentVersion)
			continue
		}

		if line == "/mode" || strings.HasPrefix(line, "/mode ") || strings.HasPrefix(line, "/mode\t") {
			arg := strings.TrimSpace(strings.TrimPrefix(line, "/mode"))
			if arg == "" {
				out.Printf("mode: %s\n", session.getMode())
				continue
			}
			if !isValidTurnMode(arg) {
				errOut.Printf("error: invalid mode %q; want chat, plan, implement, or fix\n", arg)
				continue
			}
			session.setMode(arg)
			out.Printf("mode set to %s\n", arg)
			continue
		}

		if line == "/status" || strings.HasPrefix(line, "/status ") || strings.HasPrefix(line, "/status\t") {
			handleChatStatus(ctx, ports, session, out, errOut)
			continue
		}

		if line == "/run" || strings.HasPrefix(line, "/run ") || strings.HasPrefix(line, "/run\t") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, "/run"))
			fields := strings.Fields(rest)
			if len(fields) == 0 {
				errOut.Println("usage: /run <pipeline> [key=val...]")
				continue
			}
			pipelineArg := fields[0]
			runInputs, kvErr := parseKeyValues(fields[1:], "input")
			if kvErr != nil {
				errOut.Printf("error: %v\n", kvErr)
				continue
			}
			handleChatPipelineRun(ctx, ports, deps, session, pipelineArg, runInputs, listenerDone, out, errOut)
			continue
		}

		if strings.HasPrefix(line, "/") {
			cmd, _, _ := strings.Cut(line, " ")
			errOut.Printf("error: unknown command %q (available: /note, /mode, /run, /status, /help, /quit)\n", cmd)
			continue
		}

		// Plain text or `@agent <msg>`: post comment and run a turn in the active mode.
		promptMsg := line
		if line == "@agent" {
			errOut.Println("usage: @agent <message>")
			continue
		}
		if strings.HasPrefix(line, "@agent ") || strings.HasPrefix(line, "@agent\t") {
			promptMsg = strings.TrimSpace(line[len("@agent"):])
			if promptMsg == "" {
				errOut.Println("usage: @agent <message>")
				continue
			}
		}
		handleChatPromptTurn(ctx, ports, deps, session, promptMsg, listenerDone, out, errOut)
	}
}

func handleChatStatus(ctx context.Context, ports Ports, session *chatSession, out, errOut *lockedWriter) {
	_, taskView, err := fetchTaskRead(ctx, ports, session.taskID)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	var (
		execState  string
		actionLine string
		branch     string
	)
	if taskView.Metadata != nil && taskView.Metadata["branch"] != "" {
		branch = taskView.Metadata["branch"]
	}
	if taskView.CurrentExecution != "" {
		session.registerExec(taskView.CurrentExecution)
		if inspected, inspectErr := fetchExecutionInspect(ctx, ports, taskView.CurrentExecution); inspectErr == nil {
			execState = inspected.effectiveState()
			outputs, _ := collectExecutionOutputs(inspected)
			if outputs["branch"] != "" {
				branch = outputs["branch"]
			}
			if idx := inspected.CurrentAction; idx >= 0 && idx < len(inspected.Actions) {
				act := inspected.Actions[idx]
				actionLine = fmt.Sprintf("%s (%s)", actionDisplayName(act), orDash(act.effectiveState()))
			}
		}
	}
	if branch == "" && taskView.Inputs != nil {
		if b := taskView.Inputs["branch"]; b != "" {
			branch = b
		} else if ref := taskView.Inputs["base_ref"]; ref != "" {
			branch = ref
		}
	}

	var b strings.Builder
	fmt.Fprintf(&b, "task_id\t%s\n", taskView.TaskID)
	fmt.Fprintf(&b, "title\t%s\n", taskView.Title)
	fmt.Fprintf(&b, "state\t%s\n", taskView.State)
	fmt.Fprintf(&b, "mode\t%s\n", session.getMode())
	if svc := session.getServiceID(); svc != "" {
		fmt.Fprintf(&b, "service\t%s\n", svc)
	}
	if taskView.SelectedPipeline != "" {
		fmt.Fprintf(&b, "selected_pipeline\t%s\n", taskView.SelectedPipeline)
	}
	if taskView.CurrentExecution != "" {
		if execState != "" {
			fmt.Fprintf(&b, "current_execution\t%s (%s)\n", taskView.CurrentExecution, execState)
		} else {
			fmt.Fprintf(&b, "current_execution\t%s\n", taskView.CurrentExecution)
		}
	}
	if actionLine != "" {
		fmt.Fprintf(&b, "current_action\t%s\n", actionLine)
	}
	if branch != "" {
		fmt.Fprintf(&b, "branch\t%s\n", branch)
	}
	fmt.Fprintf(&b, "messages\t%d\n", len(taskView.Messages))
	fmt.Fprintf(&b, "versions\tcontent=%d lifecycle=%d\n", taskView.ContentVersion, taskView.LifecycleVersion)
	if taskView.Question != nil {
		fmt.Fprintf(&b, "question\t%s (%s): %s\n",
			taskView.Question.QuestionID, taskView.Question.Assignment, singleLine(taskView.Question.Body, 160))
	}
	_, _ = out.Write([]byte(b.String()))
}

func handleChatPipelineRun(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	session *chatSession,
	pipelineArg string,
	inputs map[string]string,
	listenerDone <-chan struct{},
	out, errOut *lockedWriter,
) {
	session.setLocalTurnActive(true)
	defer session.setLocalTurnActive(false)

	_, taskView, err := fetchTaskRead(ctx, ports, session.taskID)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	if err := validateTaskStateForTurn(taskView); err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	preMsgCount := len(taskView.Messages)
	resolvedPipeline, resolvedByName, err := resolveTaskPipelineTarget(ctx, ports, session.projectID, pipelineArg)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	if taskView.State == "done" && !resolvedByName && session.projectID != "" && taskView.SelectedPipeline != "" && resolvedPipeline != taskView.SelectedPipeline {
		if byName, found, lookupErr := resolvePipelineIDByName(ctx, ports, session.projectID, resolvedPipeline); lookupErr == nil && found {
			resolvedPipeline = byName
			resolvedByName = true
		}
	}
	if err := validateTaskPipelineEligibility(taskView, resolvedPipeline); err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	session.clearRecentQuestion()
	started, err := startTurnExecution(ctx, ports, deps, session.projectID, taskView, resolvedPipeline, resolvedByName, inputs, nil)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	session.registerExec(started.ExecutionID)
	out.Printf("running pipeline %s (execution=%s)\n", pipelineArg, started.ExecutionID)
	awaitChatTurn(ctx, ports, session, started.ExecutionID, preMsgCount, "", false, listenerDone, out, errOut)
}

func handleChatPromptTurn(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	session *chatSession,
	promptMsg string,
	listenerDone <-chan struct{},
	out, errOut *lockedWriter,
) {
	// 1. Read-only preflight before mutating the task with task.comment.
	_, beforeTask, err := fetchTaskRead(ctx, ports, session.taskID)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	for _, msg := range session.applyTaskSync(beforeTask) {
		_, _ = out.Write([]byte(formatTaskMessageBlock(msg)))
	}
	session.setLocalTurnActive(true)
	defer session.setLocalTurnActive(false)
	if err := validateTaskStateForTurn(beforeTask); err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}

	svcID, err := resolveTurnService(ctx, ports, session.projectID, session.getServiceID())
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	session.setServiceID(svcID)

	pipelineID, err := ensureTurnPipeline(ctx, ports, deps, session.projectID, svcID)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	if err := validateTaskPipelineEligibility(beforeTask, pipelineID); err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}

	// 2. Post the prompt comment after preflight passes.
	commentRes, beforeTask, err := postTaskCommentWithRetry(ctx, ports, deps, session.taskID, promptMsg, nil, &beforeTask)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	session.markLocalPost(promptMsg)
	preMsgCount := len(beforeTask.Messages)
	anchoredAfterComment := false

	// 3. If lifecycle version drifted concurrently, re-read a single consistent
	// task snapshot and re-validate eligibility before starting the turn.
	if commentRes.LifecycleVersion > 0 && commentRes.LifecycleVersion != beforeTask.LifecycleVersion {
		_, freshTask, readErr := fetchTaskRead(ctx, ports, session.taskID)
		if readErr != nil {
			errOut.Printf("error: %v\n", readErr)
			return
		}
		beforeTask = freshTask
		if len(beforeTask.Messages) > preMsgCount {
			preMsgCount = len(beforeTask.Messages)
			anchoredAfterComment = true
		}
	}
	if err := validateTaskPipelineEligibility(beforeTask, pipelineID); err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}

	mode := session.getMode()
	inputs := map[string]string{
		"mode":       mode,
		"repository": session.repo,
		"base_ref":   session.baseRef,
		"session":    session.sessionPolicy,
	}
	completes := false
	session.clearRecentQuestion()
	started, err := startTurnExecution(ctx, ports, deps, session.projectID, beforeTask, pipelineID, true, inputs, &completes)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return
	}
	session.registerExec(started.ExecutionID)
	out.Printf("turn started (execution=%s service=%s mode=%s)\n", started.ExecutionID, svcID, mode)
	awaitChatTurn(ctx, ports, session, started.ExecutionID, preMsgCount, promptMsg, anchoredAfterComment, listenerDone, out, errOut)
}

func awaitChatTurn(
	ctx context.Context,
	ports Ports,
	session *chatSession,
	execID string,
	preMsgCount int,
	postedBody string,
	anchoredAfterComment bool,
	listenerDone <-chan struct{},
	out, errOut *lockedWriter,
) {
	finalState, waitCh := session.beginTurnWait(execID)
	if waitCh != nil {
		defer session.endTurnWait()
		select {
		case <-ctx.Done():
			return
		case finalState = <-waitCh:
		case <-listenerDone:
			select {
			case finalState = <-waitCh:
			default:
				finalState = "eof"
			}
		}
	}

	var (
		outputs      map[string]string
		notes        []string
		failureInfo  *api.ExecutionFailure
		questionInfo *api.TaskQuestion
	)
	if execID != "" {
		if inspected, inspectErr := fetchExecutionInspect(ctx, ports, execID); inspectErr == nil {
			if finalState == "eof" {
				if s := inspected.effectiveState(); s == "succeeded" || s == "failed" || s == "cancelled" {
					finalState = s
				}
			}
			outputs, notes = collectExecutionOutputs(inspected)
			failureInfo = inspected.Failure
		}
	}

	var newMessages []api.TaskMessage
	_, afterTask, readErr := fetchTaskRead(ctx, ports, session.taskID)
	if readErr != nil {
		if finalState == "eof" {
			errOut.Printf("error: event stream closed before execution %s reached a terminal state\n", execID)
			return
		}
		errOut.Printf("warning: failed to read updated task %s after turn: %v\n", session.taskID, readErr)
	} else {
		questionInfo = afterTask.Question
		if afterTask.State == "waiting" && (finalState == "cancelled" || finalState == "eof" || finalState == "") {
			finalState = "waiting"
		}
		newMessages = sliceTurnResponseMessages(afterTask.Messages, preMsgCount, postedBody, anchoredAfterComment)
		session.advanceRenderedMessages(len(afterTask.Messages), postedBody)
	}
	if finalState == "eof" {
		errOut.Printf("error: event stream closed before execution %s reached a terminal state\n", execID)
		return
	}
	renderTurnOutcomeText(out, finalState, newMessages, outputs, notes, failureInfo, questionInfo)
}
