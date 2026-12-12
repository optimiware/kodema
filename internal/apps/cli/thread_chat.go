package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// defaultTurnMode is the default interactive read-only turn mode.
	defaultTurnMode = "chat"

	// maxChatScannerLineBytes bounds a single interactive chat input line.
	maxChatScannerLineBytes = 1 << 20

	// maxRecentTerminalEntries caps the cached project-wide terminal execution
	// map in long-running `task chat` / `--watch` sessions.
	maxRecentTerminalEntries = 1024

	// defaultChatSyncInterval is the periodic thread.read sync cadence used by
	// `task chat` and `--watch` to discover teammate messages and external
	// executions that do not carry thread_id in SSE envelopes.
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

// resolvePromptOutputFormat resolves --output json|text (also accepting table
// as text) for `kodema thread prompt`.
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

// postTaskCommentWithRetry posts one conversation comment to threadID via the
// shared optimistic-concurrency helper in task.go.
func postTaskCommentWithRetry(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	threadID string,
	body string,
	references []string,
	initialTask *api.ThreadReadResult,
) (api.ThreadCommentResult, api.ThreadReadResult, error) {
	_, committed, taskView, err := postTaskCommentWithSnapshot(
		ctx, ports, deps, threadID, body, references, nil, "", initialTask,
	)
	return committed, taskView, err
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
	var agentEnabled []string
	var enabled []string
	var disabled []string
	for _, svc := range services {
		if svc.State == "enabled" {
			enabled = append(enabled, svc.ServiceID)
			for _, cap := range svc.Capabilities {
				if cap == api.ServiceCapabilityAgent {
					agentEnabled = append(agentEnabled, svc.ServiceID)
					break
				}
			}
		} else {
			disabled = append(disabled, svc.ServiceID)
		}
	}
	if len(agentEnabled) > 0 {
		enabled = agentEnabled
	}
	sort.Strings(enabled)
	sort.Strings(disabled)

	switch len(enabled) {
	case 1:
		return enabled[0], nil
	case 0:
		if len(disabled) > 0 {
			return "", fmt.Errorf("no enabled agent services found in project %q (disabled: %s); enable a service or specify --service <name>",
				projectID, strings.Join(disabled, ", "))
		}
		return "", fmt.Errorf("no enabled agent services found in project %q; create/enable an agent service or specify --service <name> or --pipeline <name>", projectID)
	default:
		return "", fmt.Errorf("multiple enabled agent services found in project %q (%s); specify --service <name>",
			projectID, strings.Join(enabled, ", "))
	}
}

// resolveActiveTurnTarget finds the single target active turn on threadID for
// /steer or /pause, optionally narrowed by serviceID. Refuses ambiguous or
// missing active turns with an actionable error.
func resolveActiveTurnTarget(ctx context.Context, ports Ports, threadID, serviceID string) (api.TurnView, error) {
	listed, err := client.TurnList(ctx, ports.Client, api.TurnListRequest{
		ThreadID:   threadID,
		ActiveOnly: true,
		Limit:      50,
	})
	if err != nil {
		return api.TurnView{}, err
	}
	var running []api.TurnView
	var queued []api.TurnView
	for _, tv := range listed.Turns {
		if serviceID != "" && tv.ServiceID != serviceID {
			continue
		}
		switch tv.State {
		case api.TurnStateRunning:
			running = append(running, tv)
		case api.TurnStateQueued:
			queued = append(queued, tv)
		}
	}
	candidates := running
	if len(candidates) == 0 {
		candidates = queued
	}
	switch len(candidates) {
	case 1:
		return candidates[0], nil
	case 0:
		if serviceID != "" {
			return api.TurnView{}, fmt.Errorf("no active turn found for service %q on thread %q", serviceID, threadID)
		}
		return api.TurnView{}, fmt.Errorf("no active turn found on thread %q", threadID)
	default:
		names := make([]string, 0, len(candidates))
		for _, c := range candidates {
			names = append(names, fmt.Sprintf("%s (%s)", c.TurnID, c.ServiceID))
		}
		return api.TurnView{}, fmt.Errorf("multiple active turns on thread %q (%s); mention @service/<id> to target one", threadID, strings.Join(names, ", "))
	}
}

type promptTurnView struct {
	api.TurnView
	Answer string `json:"answer,omitempty"`
}

type promptAnswerView struct {
	TurnID    string `json:"turn_id"`
	ServiceID string `json:"service_id"`
	FrameID   string `json:"frame_id,omitempty"`
	Seq       uint64 `json:"seq,omitempty"`
	Body      string `json:"body"`
}

const (
	turnReplyFetchTimeout      = 5 * time.Second
	turnReplyFetchPollInterval = 100 * time.Millisecond
)

// fetchTurnReplyFrames replays durable thread room frames (IncludeLive: false)
// to locate the committed agent reply frame for every completed turn, polling
// cleanly with after_seq when broker delivery is delayed.
func fetchTurnReplyFrames(
	ctx context.Context,
	tc client.ThreadClient,
	projectID, threadID string,
	afterSeq uint64,
	doneTurns []api.TurnView,
) map[string]api.ThreadFrame {
	wantedByFrame := make(map[string]string, len(doneTurns))
	wantedByTurn := make(map[string]struct{}, len(doneTurns))
	for _, tv := range doneTurns {
		if tv.State != api.TurnStateDone {
			continue
		}
		wantedByTurn[tv.TurnID] = struct{}{}
		if tv.ReplyFrameID != "" {
			wantedByFrame[tv.ReplyFrameID] = tv.TurnID
		}
	}
	if len(wantedByTurn) == 0 {
		return nil
	}

	found := make(map[string]api.ThreadFrame, len(wantedByTurn))
	deadline := time.Now().Add(turnReplyFetchTimeout)
	cursorSeq := afterSeq

	for len(found) < len(wantedByTurn) {
		streamCtx, cancel := context.WithDeadline(ctx, deadline)
		stream, err := tc.StreamThread(streamCtx, client.ThreadStreamRequest{
			ProjectID:   projectID,
			ThreadID:    threadID,
			AfterSeq:    cursorSeq,
			IncludeLive: false,
		})
		if err != nil {
			cancel()
			// Treat immediate EOF / unavailable / not-found on StreamThread open
			// as room replay unavailable so non-streaming mocks or degraded rooms
			// return cleanly without hanging until deadline.
			if errors.Is(err, io.EOF) || isDependencyUnavailableError(err) || isNotFoundError(err) || ctx.Err() != nil {
				break
			}
			if !time.Now().Before(deadline) {
				break
			}
			timer := time.NewTimer(turnReplyFetchPollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return found
			case <-timer.C:
			}
			continue
		}

		settled := false
		for {
			evt, nextErr := stream.Next(streamCtx)
			if nextErr != nil {
				break
			}
			switch evt.Type {
			case api.ThreadSSEEventFrame:
				if evt.Frame != nil {
					if evt.Frame.Seq > cursorSeq {
						cursorSeq = evt.Frame.Seq
					}
					if turnID, ok := wantedByFrame[evt.Frame.ID]; ok {
						found[turnID] = *evt.Frame
					} else if evt.Frame.Kind == api.ThreadKindAgent {
						if tid := strings.TrimSpace(evt.Frame.Meta["turn_id"]); tid != "" {
							if _, want := wantedByTurn[tid]; want {
								if _, exists := found[tid]; !exists {
									found[tid] = *evt.Frame
								}
							}
						}
					}
				}
			case api.ThreadSSEEventCaughtUp:
				if evt.CaughtUp != nil && evt.CaughtUp.LastSeq > cursorSeq {
					cursorSeq = evt.CaughtUp.LastSeq
				}
				goto endPass
			case api.ThreadSSEEventSettled:
				if evt.Settled != nil && evt.Settled.LastSeq > cursorSeq {
					cursorSeq = evt.Settled.LastSeq
				}
				settled = true
				goto endPass
			}
			if len(found) >= len(wantedByTurn) {
				goto endPass
			}
		}
	endPass:
		_ = stream.Close()
		cancel()

		if len(found) >= len(wantedByTurn) || settled || !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		timer := time.NewTimer(turnReplyFetchPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return found
		case <-timer.C:
		}
	}
	return found
}

// runDisposablePromptTurn executes one-shot `kodema thread prompt` for
// read-only chat/plan turns without synthesizing any pipeline or execution.
func runDisposablePromptTurn(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	projectID, threadID, serviceID, mode, repo, baseRef, sessionPolicy, message, outputFormat string,
	noWatch bool,
) int {
	if mode == "implement" || mode == "fix" {
		return failure(ports.Err, fmt.Errorf("mode %q requires explicit pipeline admission; pass --pipeline <name> instead of conversational turn invocation", mode))
	}
	tc, ok := ports.Client.(client.ThreadClient)
	if !ok {
		return failure(ports.Err, fmt.Errorf("conversational agent turns require live thread room support (pass --pipeline <name> for a stored pipeline execution)"))
	}

	mentions := extractServiceMentions(message)
	if len(mentions) == 0 {
		resolvedSvc, err := resolveTurnService(ctx, ports, projectID, serviceID)
		if err != nil {
			return failure(ports.Err, err)
		}
		mentions = []string{"service/" + resolvedSvc}
		serviceID = resolvedSvc
	}
	meta := map[string]string{
		"mode":    mode,
		"session": sessionPolicy,
	}
	if strings.TrimSpace(repo) != "" {
		meta["repository"] = strings.TrimSpace(repo)
	}
	if strings.TrimSpace(baseRef) != "" {
		meta["base_ref"] = strings.TrimSpace(baseRef)
	}

	frameID := makeThreadFrameID(deps.Login.Random)
	ack, err := tc.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: projectID,
		ThreadID:  threadID,
		Ephemeral: false,
		Request: api.ThreadPublishRequest{
			ID:       frameID,
			Kind:     api.ThreadKindPrompt,
			Mentions: mentions,
			Body:     message,
			Meta:     meta,
		},
	})
	if err != nil {
		return failure(ports.Err, err)
	}

	out := newLockedWriter(ports.Out)
	progressOut := out
	if outputFormat == "json" {
		progressOut = newLockedWriter(ports.Err)
	}

	var (
		queuedTurnIDs []string
		refusedTurns  []api.ThreadTurnOutcome
	)
	for _, outcome := range ack.Turns {
		if outcome.Status == api.ThreadTurnStatusQueued && outcome.TurnID != "" {
			queuedTurnIDs = append(queuedTurnIDs, outcome.TurnID)
		} else {
			refusedTurns = append(refusedTurns, outcome)
		}
	}

	if noWatch || len(queuedTurnIDs) == 0 {
		if outputFormat == "json" {
			payload := map[string]any{
				"thread_id":       threadID,
				"frame_id":        ack.ID,
				"seq":             ack.Seq,
				"delivery_status": ack.DeliveryStatus,
				"service":         serviceID,
				"mode":            mode,
				"turns":           ack.Turns,
				"outcomes":        ack.Turns,
			}
			if len(refusedTurns) > 0 {
				payload["refused"] = refusedTurns
			}
			if err := json.NewEncoder(out).Encode(payload); err != nil {
				return failure(ports.Err, err)
			}
		} else {
			out.Printf("thread_id\t%s\nframe_id\t%s\n", threadID, ack.ID)
			if ack.Seq > 0 {
				out.Printf("seq\t%d\n", ack.Seq)
			}
			if ack.DeliveryStatus != "" {
				out.Printf("delivery_status\t%s\n", ack.DeliveryStatus)
			}
			for _, outcome := range ack.Turns {
				if outcome.TurnID != "" {
					out.Printf("turn\t%s\t%s\t%s\n", outcome.ServiceID, outcome.TurnID, outcome.Status)
				} else {
					out.Printf("turn\t%s\t-\t%s\t%s\n", outcome.ServiceID, outcome.Status, outcome.Reason)
				}
			}
		}
		if len(refusedTurns) > 0 {
			return ExitFailure
		}
		return ExitSuccess
	}

	if outputFormat != "json" {
		if ack.DeliveryStatus == api.ThreadDeliveryStatusPending {
			progressOut.Printf("prompt accepted (frame=%s delivery=pending)\n", ack.ID)
		}
		for _, outcome := range ack.Turns {
			if outcome.Status == api.ThreadTurnStatusQueued {
				progressOut.Printf("queued turn %s for service/%s (mode=%s)\n", outcome.TurnID, outcome.ServiceID, mode)
			} else {
				progressOut.Printf("target service/%s refused: %s (%s)\n", outcome.ServiceID, outcome.Status, outcome.Reason)
			}
		}
	}

	// Poll turn.read until every admitted turn reaches a terminal state.
	finalTurns := make(map[string]api.TurnView, len(queuedTurnIDs))
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for len(finalTurns) < len(queuedTurnIDs) {
		for _, tid := range queuedTurnIDs {
			if _, done := finalTurns[tid]; done {
				continue
			}
			tr, rErr := client.TurnRead(ctx, ports.Client, api.TurnReadRequest{TurnID: tid})
			if rErr != nil {
				return failure(ports.Err, rErr)
			}
			switch tr.Turn.State {
			case api.TurnStateDone, api.TurnStateFailed, api.TurnStateCancelled, api.TurnStateExpired:
				finalTurns[tid] = tr.Turn
			}
		}
		if len(finalTurns) >= len(queuedTurnIDs) {
			break
		}
		select {
		case <-ctx.Done():
			fmt.Fprintln(ports.Err, "prompt watch canceled")
			return ExitFailure
		case <-ticker.C:
		}
	}

	orderedFinal := make([]api.TurnView, 0, len(queuedTurnIDs))
	anyFailed := len(refusedTurns) > 0
	for _, tid := range queuedTurnIDs {
		tv := finalTurns[tid]
		orderedFinal = append(orderedFinal, tv)
		if tv.State != api.TurnStateDone {
			anyFailed = true
		}
	}

	// Fetch committed agent reply frames from the thread room (waiting cleanly
	// for delayed delivery when ReplyFrameID has not yet surfaced in the room).
	afterSeq := uint64(0)
	if ack.Seq > 0 {
		afterSeq = ack.Seq
	}
	replyFrames := fetchTurnReplyFrames(ctx, tc, projectID, threadID, afterSeq, orderedFinal)

	if outputFormat == "json" {
		enrichedTurns := make([]promptTurnView, 0, len(orderedFinal))
		answers := make([]promptAnswerView, 0, len(replyFrames))
		for _, tv := range orderedFinal {
			entry := promptTurnView{TurnView: tv}
			if frame, ok := replyFrames[tv.TurnID]; ok {
				entry.Answer = frame.Body
				answers = append(answers, promptAnswerView{
					TurnID:    tv.TurnID,
					ServiceID: tv.ServiceID,
					FrameID:   frame.ID,
					Seq:       frame.Seq,
					Body:      frame.Body,
				})
			}
			enrichedTurns = append(enrichedTurns, entry)
		}
		payload := map[string]any{
			"thread_id":       threadID,
			"frame_id":        ack.ID,
			"seq":             ack.Seq,
			"delivery_status": ack.DeliveryStatus,
			"outcomes":        ack.Turns,
			"turns":           enrichedTurns,
			"answers":         answers,
		}
		if len(refusedTurns) > 0 {
			payload["refused"] = refusedTurns
		}
		if err := json.NewEncoder(out).Encode(payload); err != nil {
			return failure(ports.Err, err)
		}
	} else {
		for _, tv := range orderedFinal {
			out.Printf("turn\t%s\t%s\t%s\n", tv.ServiceID, tv.TurnID, tv.State)
			if tv.FailureReason != "" {
				out.Printf("error\t%s: %s\n", tv.FailureCode, tv.FailureReason)
			}
			if frame, ok := replyFrames[tv.TurnID]; ok && strings.TrimSpace(frame.Body) != "" {
				if len(orderedFinal) > 1 {
					out.Printf("\n[service/%s]\n%s\n", tv.ServiceID, strings.TrimRight(frame.Body, "\n"))
				} else {
					out.Printf("\n%s\n", strings.TrimRight(frame.Body, "\n"))
				}
			}
		}
		for _, refused := range refusedTurns {
			out.Printf("turn\t%s\t-\t%s\t%s\n", refused.ServiceID, refused.Status, refused.Reason)
		}
	}
	if anyFailed {
		return ExitFailure
	}
	return ExitSuccess
}

func validateThreadStateForTurn(taskView api.ThreadReadResult) error {
	threadID := taskView.ThreadID
	switch taskView.State {
	case "cancelled":
		return fmt.Errorf("thread %q is cancelled and cannot run a turn", threadID)
	case "waiting":
		if taskView.Question != nil && taskView.Question.QuestionID != "" {
			return fmt.Errorf("thread %q is waiting for a reply to question %q; answer via 'kodema thread reply %s --answer <text>'",
				threadID, taskView.Question.QuestionID, threadID)
		}
		return fmt.Errorf("thread %q is waiting for a reply; answer via 'kodema thread reply %s --answer <text>'", threadID, threadID)
	}
	return nil
}

func validateTaskPipelineEligibility(taskView api.ThreadReadResult, resolvedPipeline string) error {
	if err := validateThreadStateForTurn(taskView); err != nil {
		return err
	}
	if taskView.State == "done" && resolvedPipeline != "" && taskView.SelectedPipeline != "" && resolvedPipeline == taskView.SelectedPipeline {
		return fmt.Errorf("thread %q is already done on pipeline %q; specify a different pipeline to run a next stage", taskView.ThreadID, resolvedPipeline)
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

// startTurnExecution starts or restarts threadID on pipelineTarget according to
// Kodema's task lifecycle semantics:
//   - cancelled/waiting tasks cannot run a turn and return an actionable error
//   - open tasks with a prior CurrentExecution use thread.restart (atomically
//     superseding any active execution or launching cleanly after a terminal one)
//   - open tasks with no CurrentExecution, and done tasks transitioning to a
//     new pipeline stage, use thread.start
func startTurnExecution(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	projectID string,
	taskView api.ThreadReadResult,
	pipelineTarget string,
	resolvedByName bool,
	inputs map[string]string,
	completesThread *bool,
) (turnStartResult, error) {
	threadID := taskView.ThreadID
	if err := validateTaskPipelineEligibility(taskView, pipelineTarget); err != nil {
		return turnStartResult{}, err
	}

	useRestart := taskView.State == "open" && taskView.CurrentExecution != ""
	operation := "thread.start"
	if useRestart {
		operation = "thread.restart"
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
			req := api.ThreadRestartRequest{
				ThreadID:        threadID,
				Reason:          "interactive turn",
				PipelineID:      pipelineID,
				Inputs:          inputs,
				CompletesThread: completesThread,
			}
			if err := req.Validate(); err != nil {
				return api.Result{}, err
			}
			rawInput, err = json.Marshal(req)
		} else {
			req := api.ThreadStartRequest{
				ThreadID:        threadID,
				PipelineID:      pipelineID,
				Inputs:          inputs,
				CompletesThread: completesThread,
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
		var restarted api.ThreadRestartResult
		if len(res.Body) > 0 {
			if err := json.Unmarshal(res.Body, &restarted); err != nil {
				return turnStartResult{}, fmt.Errorf("invalid thread.restart response: %w", err)
			}
		}
		out.ExecutionID = restarted.ExecutionID
		out.SupersededExecution = restarted.SupersededExecution
		out.LifecycleVersion = restarted.LifecycleVersion
		return out, nil
	}
	var started api.ThreadStartResult
	if len(res.Body) > 0 {
		if err := json.Unmarshal(res.Body, &started); err != nil {
			return turnStartResult{}, fmt.Errorf("invalid thread.start response: %w", err)
		}
	}
	out.ExecutionID = started.ExecutionID
	out.LifecycleVersion = started.LifecycleVersion
	return out, nil
}

// lockedWriter synchronizes all writes to an underlying io.Writer so async SSE
// events and synchronous CLI/interactive writes never race or interleave. It
// also tracks whether an ephemeral live delta line is open so full lines cleanly
// terminate the streaming delta before printing.
type lockedWriter struct {
	mu          sync.Mutex
	w           io.Writer
	inDelta     bool
	deltaAuthor string
}

func newLockedWriter(w io.Writer) *lockedWriter {
	if w == nil {
		w = io.Discard
	}
	return &lockedWriter{w: w}
}

func (lw *lockedWriter) flushDeltaLocked() {
	if !lw.inDelta {
		return
	}
	_, _ = io.WriteString(lw.w, "\n")
	lw.inDelta = false
	lw.deltaAuthor = ""
}

func (lw *lockedWriter) FlushDeltaLine() {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.flushDeltaLocked()
}

func (lw *lockedWriter) WriteDelta(author, body string) {
	if body == "" {
		return
	}
	lw.mu.Lock()
	defer lw.mu.Unlock()
	label := orDash(strings.TrimSpace(author))
	if !lw.inDelta {
		_, _ = fmt.Fprintf(lw.w, "[delta] %s: ", label)
		lw.inDelta = true
		lw.deltaAuthor = label
	} else if lw.deltaAuthor != label {
		_, _ = fmt.Fprintf(lw.w, "\n[delta] %s: ", label)
		lw.deltaAuthor = label
	}
	_, _ = io.WriteString(lw.w, body)
	if strings.HasSuffix(body, "\n") {
		lw.inDelta = false
		lw.deltaAuthor = ""
	}
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.flushDeltaLocked()
	return lw.w.Write(p)
}

func (lw *lockedWriter) Printf(format string, args ...any) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.flushDeltaLocked()
	_, _ = fmt.Fprintf(lw.w, format, args...)
}

func (lw *lockedWriter) Println(args ...any) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.flushDeltaLocked()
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

type threadStreamItem struct {
	event client.ThreadStreamEvent
	err   error
}

// threadStreamPump wraps a client.ThreadStream in a dedicated background reader
// goroutine with deterministic cancellation and leak-free shutdown via Close.
type threadStreamPump struct {
	cancel    context.CancelFunc
	stream    client.ThreadStream
	events    chan threadStreamItem
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func startThreadStreamPump(parentCtx context.Context, tc client.ThreadClient, req client.ThreadStreamRequest) (*threadStreamPump, error) {
	streamCtx, cancel := context.WithCancel(parentCtx)
	stream, err := tc.StreamThread(streamCtx, req)
	if err != nil {
		cancel()
		return nil, err
	}
	pump := &threadStreamPump{
		cancel: cancel,
		stream: stream,
		events: make(chan threadStreamItem, 64),
	}
	pump.wg.Add(1)
	go func() {
		defer pump.wg.Done()
		defer close(pump.events)
		for {
			evt, nextErr := stream.Next(streamCtx)
			if nextErr != nil {
				select {
				case pump.events <- threadStreamItem{err: nextErr}:
				case <-streamCtx.Done():
				}
				return
			}
			select {
			case pump.events <- threadStreamItem{event: evt}:
			case <-streamCtx.Done():
				return
			}
		}
	}()
	return pump, nil
}

func (p *threadStreamPump) Events() <-chan threadStreamItem {
	if p == nil {
		return nil
	}
	return p.events
}

func (p *threadStreamPump) Close() {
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

func isDependencyUnavailableError(err error) bool {
	if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeDependencyUnavailable {
		return true
	}
	if class, ok := fault.ClassOf(err); ok && class == fault.DependencyUnavailable {
		return true
	}
	return false
}

func isThreadSettledError(err error) bool {
	return isVersionConflictError(err)
}

func makeThreadFrameID(random io.Reader) string {
	key, err := makeIdempotencyKey("", "thread", random)
	if err == nil && len(key) > 0 && len(key) <= api.ThreadMaxIDBytes {
		return key
	}
	return fmt.Sprintf("cli-frame-%d", time.Now().UTC().UnixNano())
}

func publishThreadPresenceBestEffort(ctx context.Context, tc client.ThreadClient, projectID, threadID, status string) {
	if tc == nil || projectID == "" || threadID == "" || strings.TrimSpace(status) == "" {
		return
	}
	_, _ = tc.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: projectID,
		ThreadID:  threadID,
		Ephemeral: true,
		Request: api.ThreadPublishRequest{
			Kind: api.ThreadLiveKindPresence,
			Meta: map[string]string{"status": strings.TrimSpace(status)},
		},
	})
}

func isMentionBoundaryRune(r rune) bool {
	return !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-' || r == '/' || r == '.')
}

// extractServiceMentions scans text for explicit @<service> or @service/<id>
// tokens (ignoring the generic @agent alias) and returns deduplicated
// "service/<id>" mention targets in order of appearance.
func extractServiceMentions(text string) []string {
	var mentions []string
	seen := make(map[string]struct{})
	for i := 0; i < len(text); i++ {
		if text[i] != '@' {
			continue
		}
		if i > 0 {
			prev, _ := utf8.DecodeLastRuneInString(text[:i])
			if !isMentionBoundaryRune(prev) || prev == '@' {
				continue
			}
		}
		start := i + 1
		end := start
		for end < len(text) {
			r, size := utf8.DecodeRuneInString(text[end:])
			if isMentionBoundaryRune(r) {
				break
			}
			end += size
		}
		if end == start {
			continue
		}
		token := text[start:end]
		token = strings.TrimPrefix(token, "service/")
		if token == "" || token == "agent" || !id.Valid(token) {
			continue
		}
		ref := "service/" + token
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		mentions = append(mentions, ref)
		if len(mentions) >= api.ThreadMaxMentions {
			break
		}
	}
	return mentions
}

// parseLeadingServiceMention checks whether line starts with @<service> (or
// @service/<id>) where <service> is a valid service ID other than "agent".
func parseLeadingServiceMention(line string) (serviceID, body string, ok bool) {
	if !strings.HasPrefix(line, "@") {
		return "", "", false
	}
	firstEnd := strings.IndexAny(line, " \t")
	var tok, rest string
	if firstEnd < 0 {
		tok = line[1:]
		rest = ""
	} else {
		tok = line[1:firstEnd]
		rest = strings.TrimSpace(line[firstEnd+1:])
	}
	tok = strings.TrimPrefix(tok, "service/")
	if tok == "" || tok == "agent" || !id.Valid(tok) {
		return "", "", false
	}
	return tok, rest, true
}

func formatThreadFrame(frame api.ThreadFrame) string {
	author := orDash(strings.TrimSpace(frame.Author))
	body := strings.TrimSpace(frame.Body)
	mentionSuffix := ""
	if len(frame.Mentions) > 0 {
		mentionSuffix = " -> " + strings.Join(frame.Mentions, ", ")
	}

	switch frame.Kind {
	case api.ThreadKindChat:
		return fmt.Sprintf("[chat] %s%s: %s", author, mentionSuffix, body)

	case api.ThreadKindPrompt:
		tag := "prompt"
		if intent := strings.TrimSpace(frame.Meta["intent"]); intent != "" {
			tag = "prompt/" + intent
		}
		return fmt.Sprintf("[%s] %s%s: %s", tag, author, mentionSuffix, body)

	case api.ThreadKindAgent:
		var b strings.Builder
		if strings.Contains(body, "\n") {
			fmt.Fprintf(&b, "[agent] %s:\n%s", author, body)
		} else {
			fmt.Fprintf(&b, "[agent] %s: %s", author, body)
		}
		if len(frame.Refs) > 0 {
			fmt.Fprintf(&b, "\n  refs: %s", strings.Join(frame.Refs, ", "))
		}
		return b.String()

	case api.ThreadKindDiff:
		if body == "" {
			branch := strings.TrimSpace(frame.Meta["branch"])
			head := strings.TrimSpace(frame.Meta["head"])
			body = strings.TrimSpace(branch + " " + head)
		}
		line := fmt.Sprintf("[diff] %s: %s", author, orDash(body))
		if len(frame.Refs) > 0 {
			line += " (" + strings.Join(frame.Refs, ", ") + ")"
		}
		return line

	case api.ThreadKindCI:
		tag := "ci"
		status := strings.TrimSpace(frame.Meta["status"])
		if status == "" {
			status = strings.TrimSpace(frame.Meta["state"])
		}
		if status != "" {
			tag = "ci/" + status
		}
		line := fmt.Sprintf("[%s] %s: %s", tag, author, orDash(body))
		if len(frame.Refs) > 0 {
			line += " (" + strings.Join(frame.Refs, ", ") + ")"
		}
		return line

	case api.ThreadKindDecision:
		tag := "decision"
		decision := strings.TrimSpace(frame.Meta["decision"])
		if decision == "" {
			decision = strings.TrimSpace(frame.Meta["verdict"])
		}
		if decision == "" {
			decision = strings.TrimSpace(frame.Meta["outcome"])
		}
		if decision != "" {
			tag = "decision/" + decision
		}
		return fmt.Sprintf("[%s] %s: %s", tag, author, orDash(body))

	default:
		return fmt.Sprintf("[%s] %s: %s", orDash(frame.Kind), author, body)
	}
}

func formatThreadPresence(live api.ThreadLiveFrame) string {
	author := orDash(strings.TrimSpace(live.Author))
	status := strings.TrimSpace(live.Meta["status"])
	if status == "" {
		status = strings.TrimSpace(live.Body)
	}
	if status == "" {
		status = "active"
	}
	if mode := strings.TrimSpace(live.Meta["mode"]); mode != "" {
		status += " (" + mode + ")"
	}
	return fmt.Sprintf("[presence] %s: %s", author, status)
}

func formatThreadSettled(settled *api.ThreadSettledEvent) string {
	if settled == nil {
		return "[thread] settled (read-only)"
	}
	var parts []string
	if st := strings.TrimSpace(settled.State); st != "" {
		parts = append(parts, "state="+st)
	}
	if ref := strings.TrimSpace(settled.ArchiveRef); ref != "" {
		parts = append(parts, "archive="+ref)
	}
	if len(parts) == 0 {
		return "[thread] settled (read-only)"
	}
	return fmt.Sprintf("[thread] settled (read-only; %s)", strings.Join(parts, ", "))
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

func isEventForTaskOrExec(evt api.StreamEvent, data map[string]any, threadID string, matchExec func(string) bool) bool {
	if evt.SubjectID == threadID {
		return true
	}
	if dataStringField(data, "thread_id") == threadID {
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

func terminalStateFromEvent(evt api.StreamEvent, data map[string]any, threadID, execID string) (string, bool) {
	isExec := execID != "" && (evt.SubjectID == execID || dataStringField(data, "execution_id") == execID)
	isTask := threadID != "" && (evt.SubjectID == threadID || dataStringField(data, "thread_id") == threadID)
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
	case "thread.question":
		if isTask {
			return "waiting", true
		}
	case "thread.cancelled":
		if isTask {
			return "cancelled", true
		}
	case "thread.completed":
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

	case "thread.question":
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

	case "thread.reply":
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

	case "thread.completed":
		reason := dataStringField(data, "reason")
		if reason != "" {
			return fmt.Sprintf("[thread] completed: %s", singleLine(reason, 160))
		}
		return "[thread] completed"

	case "thread.cancelled":
		return "[thread] cancelled"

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

func formatThreadMessageBlock(msg api.ThreadMessage) string {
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
// for postedBody so concurrent thread.ask/thread.reply messages cannot shift the
// user's own prompt into the returned slice.
func sliceTurnResponseMessages(messages []api.ThreadMessage, preCount int, postedBody string, anchoredAfterComment bool) []api.ThreadMessage {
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

func renderTurnOutcomeText(out *lockedWriter, state string, newMessages []api.ThreadMessage, outputs map[string]string, notes []string, failureInfo *api.ExecutionFailure, questionInfo *api.ThreadQuestion) {
	var b strings.Builder
	if len(newMessages) > 0 {
		for _, msg := range newMessages {
			b.WriteString(formatThreadMessageBlock(msg))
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
	ThreadID         string                `json:"thread_id"`
	ExecutionID      string                `json:"execution_id"`
	PipelineID       string                `json:"pipeline_id,omitempty"`
	Service          string                `json:"service,omitempty"`
	Mode             string                `json:"mode,omitempty"`
	Operation        string                `json:"operation"`
	State            string                `json:"state"`
	ContentVersion   uint64                `json:"content_version,omitempty"`
	LifecycleVersion uint64                `json:"lifecycle_version,omitempty"`
	Messages         []api.ThreadMessage   `json:"messages,omitempty"`
	Outputs          map[string]string     `json:"outputs,omitempty"`
	Notes            []string              `json:"notes,omitempty"`
	Failure          *api.ExecutionFailure `json:"failure,omitempty"`
	Question         *api.ThreadQuestion   `json:"question,omitempty"`
}

// runTaskPrompt implements `kodema thread prompt <task-id> [message]`.
func runTaskPrompt(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "prompt"})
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
		return usage(ports.Err, "thread prompt requires <thread-id> [message]")
	}
	threadID := strings.TrimSpace(positionals[0])
	if err := (api.ThreadReadRequest{ThreadID: threadID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if stdinFlag && len(positionals) > 1 {
		return usage(ports.Err, "specify either a positional message or --stdin, not both")
	}
	if !stdinFlag && len(positionals) == 1 {
		return usage(ports.Err, "thread prompt requires a message argument or --stdin")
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

	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" && (pipelineTarget == "" || !noWatchFlag || strings.Contains(pipelineTarget, ".")) {
		return usage(ports.Err, "thread prompt requires --project <id> or KODEMA_PROJECT")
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
		return usage(ports.Err, "thread prompt message must not be empty")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	// 1. Read-only preflight: validate task state, resolve pipeline/service,
	// and open SSE stream before mutating the task with thread.comment.
	_, beforeTask, err := fetchTaskRead(ctx, ports, threadID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if err := validateThreadStateForTurn(beforeTask); err != nil {
		return failure(ports.Err, err)
	}

	if pipelineTarget == "" {
		return runDisposablePromptTurn(ctx, ports, deps, projectID, threadID, serviceID, mode, repoFlag, baseRefFlag, sessionPolicy, message, outputFormat, noWatchFlag)
	}

	var (
		resolvedPipeline   string
		resolvedByName     bool
		turnInputs         map[string]string
		completesThreadPtr *bool
	)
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

	// 2. Post the prompt message via thread.comment with optimistic-concurrency retry.
	commentRes, beforeTask, err := postTaskCommentWithRetry(ctx, ports, deps, threadID, message, nil, &beforeTask)
	if err != nil {
		return failure(ports.Err, err)
	}
	preMsgCount := len(beforeTask.Messages)
	anchoredAfterComment := false

	// 3. If lifecycle version drifted concurrently, re-read a single consistent
	// task snapshot and re-validate eligibility before starting the turn.
	if commentRes.LifecycleVersion > 0 && commentRes.LifecycleVersion != beforeTask.LifecycleVersion {
		_, freshTask, readErr := fetchTaskRead(ctx, ports, threadID)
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
	started, err := startTurnExecution(ctx, ports, deps, projectID, beforeTask, resolvedPipeline, resolvedByName, turnInputs, completesThreadPtr)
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
				ThreadID:         threadID,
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
		out.Printf("thread_id\t%s\nexecution_id\t%s\n", threadID, started.ExecutionID)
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
			progressOut.Printf("started turn on %s (execution=%s service=%s mode=%s)\n", threadID, started.ExecutionID, serviceID, mode)
		} else {
			progressOut.Printf("started pipeline %s on %s (execution=%s)\n", started.PipelineID, threadID, started.ExecutionID)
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
			if !isEventForTaskOrExec(evt, data, threadID, func(candidate string) bool {
				return started.ExecutionID != "" && candidate == started.ExecutionID
			}) {
				continue
			}
			if outputFormat != "json" {
				progressOut.Println(formatTaskEventLine(evt, data))
			}
			if state, done := terminalStateFromEvent(evt, data, threadID, started.ExecutionID); done {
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
		questionInfo *api.ThreadQuestion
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

	var newMessages []api.ThreadMessage
	finalContentVer := commentRes.ContentVersion
	finalLifecycleVer := started.LifecycleVersion
	_, afterTask, readErr := fetchTaskRead(ctx, ports, threadID)
	if readErr != nil {
		if finalState == "eof" {
			return failure(ports.Err, fmt.Errorf("event stream closed before execution %s reached a terminal state", started.ExecutionID))
		}
		if outputFormat == "json" {
			return failure(ports.Err, fmt.Errorf("failed to read updated thread %s after turn: %w", threadID, readErr))
		}
		fmt.Fprintf(ports.Err, "warning: failed to read updated thread %s after turn: %v\n", threadID, readErr)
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
			ThreadID:         threadID,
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
// command loop and the background SSE listener goroutine in `kodema thread chat`.
type chatSession struct {
	threadID  string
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
	syncPauseCount      int
	localPosts          map[string]int
	sseComments         map[string]int

	// Live thread room state (when client.ThreadClient is supported).
	settled        bool
	settledInfo    *api.ThreadSettledEvent
	threadLastSeq  uint64
	threadSeenIDs  map[string]struct{}
	localFrameIDs  map[string]struct{}
	initialBodies  map[string]int
	threadCaughtUp bool
	turnStates     map[string]string
}

func newChatSession(threadID, projectID, serviceID, mode, repo, baseRef, sessionPolicy string, initial api.ThreadReadResult) *chatSession {
	known := make(map[string]bool, len(initial.ExecutionHistory)+1)
	for _, execID := range initial.ExecutionHistory {
		if execID != "" {
			known[execID] = true
		}
	}
	if initial.CurrentExecution != "" {
		known[initial.CurrentExecution] = true
	}
	initialBodies := make(map[string]int, len(initial.Messages))
	for _, msg := range initial.Messages {
		if body := strings.TrimSpace(msg.Body); body != "" {
			initialBodies[body]++
		}
	}
	return &chatSession{
		threadID:         threadID,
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
		threadSeenIDs:    make(map[string]struct{}),
		localFrameIDs:    make(map[string]struct{}),
		initialBodies:    initialBodies,
		turnStates:       make(map[string]string),
	}
}

func (s *chatSession) getThreadLastSeq() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.threadLastSeq
}

func (s *chatSession) recordTurnState(turnID string, state string) (prev string, changed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, exists := s.turnStates[turnID]
	if exists && prev == state {
		return prev, false
	}
	s.turnStates[turnID] = state
	return prev, true
}

func (s *chatSession) isSettled() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settled
}

func (s *chatSession) markSettled(info *api.ThreadSettledEvent) {
	s.mu.Lock()
	s.settled = true
	if info != nil {
		copyInfo := *info
		s.settledInfo = &copyInfo
		if info.LastSeq > s.threadLastSeq {
			s.threadLastSeq = info.LastSeq
		}
	}
	s.mu.Unlock()
}

func (s *chatSession) getSettledInfo() *api.ThreadSettledEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settledInfo == nil {
		return nil
	}
	copyInfo := *s.settledInfo
	return &copyInfo
}

func (s *chatSession) hasActiveTurn() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.localTurnActive || s.activeExec != ""
}

func (s *chatSession) recordLocalFrameID(frameID string) {
	if frameID == "" {
		return
	}
	s.mu.Lock()
	if len(s.localFrameIDs) >= maxRecentTerminalEntries {
		clear(s.localFrameIDs)
	}
	s.localFrameIDs[frameID] = struct{}{}
	s.mu.Unlock()
}

func (s *chatSession) markThreadCaughtUp(lastSeq uint64) {
	s.mu.Lock()
	s.threadCaughtUp = true
	if lastSeq > s.threadLastSeq {
		s.threadLastSeq = lastSeq
	}
	clear(s.initialBodies)
	s.mu.Unlock()
}

// acceptThreadFrame deduplicates incoming live thread room frames by sequence,
// frame ID, locally echoed publishes, and initial Task.Messages replay.
func (s *chatSession) acceptThreadFrame(frame api.ThreadFrame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if frame.Seq > 0 && frame.Seq <= s.threadLastSeq {
		return false
	}
	if frame.ID != "" {
		if _, dup := s.threadSeenIDs[frame.ID]; dup {
			if frame.Seq > s.threadLastSeq {
				s.threadLastSeq = frame.Seq
			}
			return false
		}
		if _, local := s.localFrameIDs[frame.ID]; local {
			delete(s.localFrameIDs, frame.ID)
			if frame.Seq > s.threadLastSeq {
				s.threadLastSeq = frame.Seq
			}
			s.threadSeenIDs[frame.ID] = struct{}{}
			return false
		}
	}

	if frame.Seq > s.threadLastSeq {
		s.threadLastSeq = frame.Seq
	}
	if frame.ID != "" {
		if len(s.threadSeenIDs) >= 4096 {
			clear(s.threadSeenIDs)
		}
		s.threadSeenIDs[frame.ID] = struct{}{}
	}

	body := strings.TrimSpace(frame.Body)
	if !s.threadCaughtUp && body != "" {
		if n := s.initialBodies[body]; n > 0 {
			if n == 1 {
				delete(s.initialBodies, body)
			} else {
				s.initialBodies[body] = n - 1
			}
			return false
		}
	}

	// Suppress duplicate rendering if periodic thread.read sync later surfaces the
	// same agent/prompt body as a Task.Message.
	if body != "" {
		key := frame.Author + "\x00" + body
		if len(s.sseComments) >= maxRecentTerminalEntries {
			clear(s.sseComments)
		}
		s.sseComments[key]++
		s.sseComments["\x00"+body]++
	}
	return true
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

func (s *chatSession) pauseTaskSync() {
	s.mu.Lock()
	s.syncPauseCount++
	s.mu.Unlock()
}

func (s *chatSession) resumeTaskSync() {
	s.mu.Lock()
	if s.syncPauseCount > 0 {
		s.syncPauseCount--
	}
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

func (s *chatSession) applyTaskSync(taskView api.ThreadReadResult) []api.ThreadMessage {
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

	if s.localTurnActive || s.syncPauseCount > 0 || len(taskView.Messages) <= s.renderedMsgCount {
		return nil
	}
	candidates := taskView.Messages[s.renderedMsgCount:]
	s.renderedMsgCount = len(taskView.Messages)

	var toPrint []api.ThreadMessage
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

	isTask := evt.SubjectID == s.threadID || dataStringField(data, "thread_id") == s.threadID
	if isTask {
		switch evt.Type {
		case "thread.question":
			s.recentQuestion = true
		case "thread.reply", "thread.cancelled", "thread.completed":
			s.recentQuestion = false
		}
	}

	if dataStringField(data, "thread_id") == s.threadID {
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
		if state, done := terminalStateFromEvent(evt, data, s.threadID, s.activeExec); done {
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

func reconcileThreadTurns(ctx context.Context, ports Ports, session *chatSession, out *lockedWriter) {
	if ctx.Err() != nil || ports.Client == nil {
		return
	}
	listed, err := client.TurnList(ctx, ports.Client, api.TurnListRequest{
		ThreadID:   session.threadID,
		ActiveOnly: false,
		Limit:      50,
	})
	if err != nil {
		return
	}
	seen := make(map[string]struct{}, len(listed.Turns))
	merged := make([]api.TurnView, 0, len(listed.Turns))
	for _, tv := range listed.Turns {
		seen[tv.TurnID] = struct{}{}
		merged = append(merged, tv)
	}
	if activeListed, activeErr := client.TurnList(ctx, ports.Client, api.TurnListRequest{
		ThreadID:   session.threadID,
		ActiveOnly: true,
		Limit:      50,
	}); activeErr == nil {
		for _, tv := range activeListed.Turns {
			if _, ok := seen[tv.TurnID]; !ok {
				merged = append(merged, tv)
			}
		}
	}
	for _, tv := range merged {
		if _, changed := session.recordTurnState(tv.TurnID, tv.State); !changed {
			continue
		}
		if tv.FailureReason != "" {
			out.Printf("[turn] %s (service/%s): %s (%s: %s)\n", tv.TurnID, tv.ServiceID, tv.State, tv.FailureCode, tv.FailureReason)
		} else {
			out.Printf("[turn] %s (service/%s): %s\n", tv.TurnID, tv.ServiceID, tv.State)
		}
	}
}

func syncThreadState(ctx context.Context, ports Ports, session *chatSession, out *lockedWriter) {
	if ctx.Err() != nil {
		return
	}
	_, taskView, err := fetchTaskRead(ctx, ports, session.threadID)
	if err != nil {
		return
	}
	newMsgs := session.applyTaskSync(taskView)
	for _, msg := range newMsgs {
		_, _ = out.Write([]byte(formatThreadMessageBlock(msg)))
	}
}

func renderChatHeaderAndThread(out *lockedWriter, taskView api.ThreadReadResult, mode, serviceID, repo string) {
	var b strings.Builder
	fmt.Fprintf(&b, "Thread %s: %s\n", orDash(taskView.ThreadID), orDash(taskView.Title))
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
		b.WriteString(formatThreadMessageBlock(msg))
	}
	_, _ = out.Write([]byte(b.String()))
}

// runTaskChat implements `kodema thread chat <task-id>`.
func runTaskChat(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"thread", "chat"})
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
		return usage(ports.Err, "thread chat requires <thread-id>")
	}
	threadID := strings.TrimSpace(positionals[0])
	if err := (api.ThreadReadRequest{ThreadID: threadID}).Validate(); err != nil {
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
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "thread chat requires --project <id> or KODEMA_PROJECT")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	// 1. Read and display initial task header + conversation thread.
	_, initialTask, err := fetchTaskRead(ctx, ports, threadID)
	if err != nil {
		return failure(ports.Err, err)
	}

	out := newLockedWriter(ports.Out)
	errOut := newLockedWriter(ports.Err)
	repo := strings.TrimSpace(repoFlag)
	baseRef := strings.TrimSpace(baseRefFlag)

	renderChatHeaderAndThread(out, initialTask, mode, serviceID, repo)

	// 2. Start background SSE subscription for live teammate comments & turn progress,
	// plus live thread room stream when the underlying transport supports client.ThreadClient.
	session := newChatSession(threadID, projectID, serviceID, mode, repo, baseRef, sessionPolicy, initialTask)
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

	threadClient, hasThreadClient := resolveThreadClient(ports.Client)
	var threadPump *threadStreamPump
	if hasThreadClient {
		var threadErr error
		threadPump, threadErr = startThreadStreamPump(syncCtx, threadClient, client.ThreadStreamRequest{
			ProjectID:   projectID,
			ThreadID:    threadID,
			AfterSeq:    0,
			IncludeLive: true,
		})
		if threadErr != nil {
			if ctx.Err() != nil {
				syncCancel()
				pump.Close()
				errOut.Println("chat canceled")
				return ExitFailure
			}
			if isDependencyUnavailableError(threadErr) || isNotFoundError(threadErr) {
				errOut.Printf("warning: live thread room unavailable (%v); continuing with event stream\n", threadErr)
				threadPump = nil
			} else {
				syncCancel()
				pump.Close()
				return failure(errOut, threadErr)
			}
		} else {
			reconcileThreadTurns(syncCtx, ports, session, out)
		}
	}

	listenerDone := make(chan struct{})
	var listenerWG sync.WaitGroup
	listenerWG.Add(1)
	go func() {
		defer listenerWG.Done()
		defer close(listenerDone)

		activeThreadPump := threadPump
		defer func() {
			if activeThreadPump != nil {
				activeThreadPump.Close()
			}
		}()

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
		threadEvents := activeThreadPump.Events()

		const (
			initialThreadReconnectDelay = 50 * time.Millisecond
			maxThreadReconnectDelay     = 2 * time.Second
		)
		reconnectDelay := initialThreadReconnectDelay
		var (
			reconnectTimer *time.Timer
			reconnectCh    <-chan time.Time
		)
		stopReconnectTimer := func() {
			if reconnectTimer != nil {
				if !reconnectTimer.Stop() {
					select {
					case <-reconnectTimer.C:
					default:
					}
				}
				reconnectTimer = nil
			}
			reconnectCh = nil
		}
		defer stopReconnectTimer()

		scheduleThreadReconnect := func() {
			if !hasThreadClient || shuttingDown.Load() || syncCtx.Err() != nil || session.isSettled() {
				return
			}
			stopReconnectTimer()
			reconnectTimer = time.NewTimer(reconnectDelay)
			reconnectCh = reconnectTimer.C
			reconnectDelay *= 2
			if reconnectDelay > maxThreadReconnectDelay {
				reconnectDelay = maxThreadReconnectDelay
			}
		}

		for {
			select {
			case <-ticker.C:
				syncThreadState(syncCtx, ports, session, out)
			case <-reconnectCh:
				reconnectTimer = nil
				reconnectCh = nil
				if !hasThreadClient || shuttingDown.Load() || syncCtx.Err() != nil || session.isSettled() {
					continue
				}
				nextPump, reconnErr := startThreadStreamPump(syncCtx, threadClient, client.ThreadStreamRequest{
					ProjectID:   projectID,
					ThreadID:    threadID,
					AfterSeq:    session.getThreadLastSeq(),
					IncludeLive: true,
				})
				if reconnErr != nil {
					if syncCtx.Err() != nil || shuttingDown.Load() || session.isSettled() {
						continue
					}
					if isThreadSettledError(reconnErr) {
						session.markSettled(nil)
						continue
					}
					if isNotFoundError(reconnErr) || isForbiddenError(reconnErr) {
						errOut.Printf("warning: live thread stream reconnect stopped: %v\n", reconnErr)
						continue
					}
					scheduleThreadReconnect()
					continue
				}
				activeThreadPump = nextPump
				threadEvents = nextPump.Events()
				reconnectDelay = initialThreadReconnectDelay
				reconcileThreadTurns(syncCtx, ports, session, out)
			case item, ok := <-threadEvents:
				if !ok {
					if activeThreadPump != nil {
						activeThreadPump.Close()
						activeThreadPump = nil
					}
					threadEvents = nil
					scheduleThreadReconnect()
					continue
				}
				if item.err != nil {
					if !errors.Is(item.err, io.EOF) && !shuttingDown.Load() && ctx.Err() == nil && !session.isSettled() {
						errOut.Printf("warning: live thread stream disconnected: %v\n", item.err)
					}
					if activeThreadPump != nil {
						activeThreadPump.Close()
						activeThreadPump = nil
					}
					threadEvents = nil
					scheduleThreadReconnect()
					continue
				}
				evt := item.event
				switch evt.Type {
				case api.ThreadSSEEventFrame:
					reconnectDelay = initialThreadReconnectDelay
					if evt.Frame != nil && session.acceptThreadFrame(*evt.Frame) {
						out.Println(formatThreadFrame(*evt.Frame))
					}
				case api.ThreadSSEEventLive:
					if evt.Live != nil {
						switch evt.Live.Kind {
						case api.ThreadLiveKindDelta:
							out.WriteDelta(evt.Live.Author, evt.Live.Body)
						case api.ThreadLiveKindPresence:
							out.Println(formatThreadPresence(*evt.Live))
						}
					}
				case api.ThreadSSEEventCaughtUp:
					reconnectDelay = initialThreadReconnectDelay
					if evt.CaughtUp != nil {
						session.markThreadCaughtUp(evt.CaughtUp.LastSeq)
					}
				case api.ThreadSSEEventLiveOverflow:
					dropped := uint64(0)
					if evt.Overflow != nil {
						dropped = evt.Overflow.Dropped
					}
					out.Printf("[live] warning: %d ephemeral live frames dropped (slow subscriber)\n", dropped)
				case api.ThreadSSEEventSettled:
					session.markSettled(evt.Settled)
					out.Println(formatThreadSettled(evt.Settled))
					stopReconnectTimer()
					if activeThreadPump != nil {
						activeThreadPump.Close()
						activeThreadPump = nil
					}
					threadEvents = nil
				}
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
						syncThreadState(syncCtx, ports, session, out)
					}
				}
				session.recordEvent(evt, data)
				if !isEventForTaskOrExec(evt, data, threadID, session.matchExec) {
					continue
				}
				out.Println(formatTaskEventLine(evt, data))
				if !session.isLocalTurnActive() {
					switch evt.Type {
					case "execution.succeeded", "execution.failed", "execution.cancelled", "thread.reply":
						syncThreadState(syncCtx, ports, session, out)
					}
				}
			}
		}
	}()

	var joinedPresence bool
	cleanup := func() {
		shuttingDown.Store(true)
		if joinedPresence && threadClient != nil && !session.isSettled() {
			leaveCtx, leaveCancel := context.WithTimeout(context.Background(), 2*time.Second)
			publishThreadPresenceBestEffort(leaveCtx, threadClient, projectID, threadID, "left")
			leaveCancel()
		}
		syncCancel()
		pump.Close()
		listenerWG.Wait()
		out.FlushDeltaLine()
	}
	defer cleanup()

	// 3. Read-only --watch mode: stream until context cancellation or stream EOF.
	if watchFlag {
		out.Printf("Watching thread %s...\n", threadID)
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

	if hasThreadClient && threadPump != nil && !session.isSettled() {
		publishThreadPresenceBestEffort(ctx, threadClient, projectID, threadID, "joined")
		joinedPresence = true
	}

	const interactiveCommandsHelp = "Commands: /chat <msg>, @<service> <msg>, /steer <msg>, /pause [msg], /cancel <turn_id|@service> [reason], /note <msg>, /mode <chat|plan|implement|fix>, /run <pipeline> [k=v...], /status, /quit"
	out.Println(interactiveCommandsHelp)

	inputCh := make(chan chatInputLine)
	inputStop := make(chan struct{})
	defer close(inputStop)

	var (
		turnWG     sync.WaitGroup
		turnDoneCh = make(chan struct{}, 1)
		turnActive bool
		turnCancel context.CancelFunc
	)
	cancelActiveTurn := func() {
		if turnCancel != nil {
			turnCancel()
			turnCancel = nil
		}
		turnActive = false
	}
	defer func() {
		cancelActiveTurn()
		turnWG.Wait()
	}()

	launchPendingTurn := func(pending *pendingChatTurn) {
		if pending == nil {
			return
		}
		turnWG.Wait()
		select {
		case <-turnDoneCh:
		default:
		}
		turnCtx, cancelTurn := context.WithCancel(ctx)
		turnActive = true
		turnCancel = cancelTurn
		turnWG.Add(1)
		go func(p *pendingChatTurn) {
			defer turnWG.Done()
			defer cancelTurn()
			defer func() {
				select {
				case turnDoneCh <- struct{}{}:
				default:
				}
			}()
			awaitChatTurn(turnCtx, ports, session, p.execID, p.waitCh, p.preMsgCount, p.postedBody, p.anchoredAfterComment, listenerDone, out, errOut)
		}(pending)
	}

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
		case <-turnDoneCh:
			turnActive = false
			turnCancel = nil
			continue
		case inputItem = <-inputCh:
		}
		if inputItem.eof {
			if inputItem.err != nil && ctx.Err() == nil {
				cancelActiveTurn()
				turnWG.Wait()
				return failure(errOut, inputItem.err)
			}
			if turnActive {
				select {
				case <-turnDoneCh:
					turnActive = false
					turnCancel = nil
				case <-ctx.Done():
					cancelActiveTurn()
				}
			}
			turnWG.Wait()
			return ExitSuccess
		}
		line := strings.TrimSpace(inputItem.text)
		if line == "" {
			continue
		}

		if line == "/quit" || line == "/exit" {
			cancelActiveTurn()
			turnWG.Wait()
			return ExitSuccess
		}

		if line == "/help" {
			out.Println(interactiveCommandsHelp)
			continue
		}

		if line == "/status" || strings.HasPrefix(line, "/status ") || strings.HasPrefix(line, "/status\t") {
			handleChatStatus(ctx, ports, session, out, errOut)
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

		// Check settled read-only mode before processing any mutating command.
		if session.isSettled() {
			errOut.Println("error: thread is settled (read-only); cannot send new messages")
			continue
		}

		if line == "/chat" || strings.HasPrefix(line, "/chat ") || strings.HasPrefix(line, "/chat\t") {
			chatMsg := strings.TrimSpace(strings.TrimPrefix(line, "/chat"))
			if chatMsg == "" {
				errOut.Println("usage: /chat <message>")
				continue
			}
			if !hasThreadClient {
				errOut.Println("error: /chat requires live thread room support")
				continue
			}
			mentions := extractServiceMentions(chatMsg)
			var meta map[string]string
			if len(mentions) > 0 {
				meta = buildChatPromptMeta(session, defaultTurnMode)
				if m := session.getMode(); m == "chat" || m == "plan" {
					meta["mode"] = m
				}
			}
			frameID := makeThreadFrameID(deps.Login.Random)
			session.recordLocalFrameID(frameID)
			res, pubErr := threadClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
				ProjectID: projectID,
				ThreadID:  threadID,
				Ephemeral: false,
				Request: api.ThreadPublishRequest{
					ID:       frameID,
					Kind:     api.ThreadKindChat,
					Mentions: mentions,
					Body:     chatMsg,
					Meta:     meta,
				},
			})
			if pubErr != nil {
				if isThreadSettledError(pubErr) {
					session.markSettled(nil)
					errOut.Printf("error: thread is settled (read-only): %v\n", pubErr)
				} else {
					errOut.Printf("error: %v\n", pubErr)
				}
				continue
			}
			if res.DeliveryStatus != "" {
				out.Printf("chat posted (frame=%s seq=%d delivery=%s)\n", res.ID, res.Seq, res.DeliveryStatus)
			} else {
				out.Printf("chat posted (seq=%d)\n", res.Seq)
			}
			renderPublishTurnOutcomes(res.Turns, meta["mode"], out, errOut)
			continue
		}

		if line == "/steer" || strings.HasPrefix(line, "/steer ") || strings.HasPrefix(line, "/steer\t") {
			steerMsg := strings.TrimSpace(strings.TrimPrefix(line, "/steer"))
			if steerMsg == "" {
				errOut.Println("usage: /steer <message>")
				continue
			}
			targetSvc := session.getServiceID()
			if mentions := extractServiceMentions(steerMsg); len(mentions) > 1 {
				errOut.Printf("error: multiple services mentioned (%s); specify exactly one @service/<id> to /steer\n", strings.Join(mentions, ", "))
				continue
			} else if len(mentions) == 1 {
				targetSvc = strings.TrimPrefix(mentions[0], "service/")
			}
			targetTurn, resolveErr := resolveActiveTurnTarget(ctx, ports, threadID, targetSvc)
			if resolveErr != nil {
				errOut.Printf("error: %v\n", resolveErr)
				continue
			}
			res, ctlErr := client.TurnControl(ctx, ports.Client, api.TurnControlRequest{
				TurnID: targetTurn.TurnID,
				Intent: "steer",
				Body:   steerMsg,
			})
			if ctlErr != nil {
				errOut.Printf("error: %v\n", ctlErr)
				continue
			}
			out.Printf("steer sent to turn %s (service/%s)\n", res.Turn.TurnID, res.Turn.ServiceID)
			continue
		}

		if line == "/pause" || strings.HasPrefix(line, "/pause ") || strings.HasPrefix(line, "/pause\t") {
			pauseMsg := strings.TrimSpace(strings.TrimPrefix(line, "/pause"))
			if pauseMsg == "" {
				pauseMsg = "pause requested"
			}
			targetSvc := session.getServiceID()
			if mentions := extractServiceMentions(pauseMsg); len(mentions) > 1 {
				errOut.Printf("error: multiple services mentioned (%s); specify exactly one @service/<id> to /pause\n", strings.Join(mentions, ", "))
				continue
			} else if len(mentions) == 1 {
				targetSvc = strings.TrimPrefix(mentions[0], "service/")
			}
			targetTurn, resolveErr := resolveActiveTurnTarget(ctx, ports, threadID, targetSvc)
			if resolveErr != nil {
				errOut.Printf("error: %v\n", resolveErr)
				continue
			}
			res, ctlErr := client.TurnControl(ctx, ports.Client, api.TurnControlRequest{
				TurnID: targetTurn.TurnID,
				Intent: "pause",
				Body:   pauseMsg,
			})
			if ctlErr != nil {
				errOut.Printf("error: %v\n", ctlErr)
				continue
			}
			out.Printf("paused turn %s (service/%s state=%s)\n", res.Turn.TurnID, res.Turn.ServiceID, res.Turn.State)
			continue
		}

		if line == "/cancel" || strings.HasPrefix(line, "/cancel ") || strings.HasPrefix(line, "/cancel\t") {
			cancelArg := strings.TrimSpace(strings.TrimPrefix(line, "/cancel"))
			if cancelArg == "" {
				errOut.Println("usage: /cancel <turn_id|@service> [reason]")
				continue
			}
			if mentions := extractServiceMentions(cancelArg); len(mentions) > 1 {
				errOut.Printf("error: multiple services mentioned (%s); specify exactly one turn_id or @service/<id> to /cancel\n", strings.Join(mentions, ", "))
				continue
			}
			targetTok, reason, _ := strings.Cut(cancelArg, " ")
			targetTok = strings.TrimSpace(targetTok)
			reason = strings.TrimSpace(reason)
			if reason == "" {
				reason = "cancelled by user"
			}
			var turnID string
			if strings.HasPrefix(targetTok, "@") {
				svcID := strings.TrimPrefix(strings.TrimPrefix(targetTok, "@"), "service/")
				if svcID == "" || svcID == "agent" || !id.Valid(svcID) {
					errOut.Printf("error: invalid service target %q; usage: /cancel <turn_id|@service> [reason]\n", targetTok)
					continue
				}
				targetTurn, resolveErr := resolveActiveTurnTarget(ctx, ports, threadID, svcID)
				if resolveErr != nil {
					errOut.Printf("error: %v\n", resolveErr)
					continue
				}
				turnID = targetTurn.TurnID
			} else {
				if !id.Valid(targetTok) {
					errOut.Printf("error: invalid turn_id %q; usage: /cancel <turn_id|@service> [reason]\n", targetTok)
					continue
				}
				turnID = targetTok
			}
			res, cancelErr := client.TurnCancel(ctx, ports.Client, api.TurnCancelRequest{
				TurnID: turnID,
				Reason: reason,
			})
			if cancelErr != nil {
				errOut.Printf("error: %v\n", cancelErr)
				continue
			}
			session.recordTurnState(res.Turn.TurnID, res.Turn.State)
			out.Printf("cancelled turn %s (service/%s state=%s)\n", res.Turn.TurnID, res.Turn.ServiceID, res.Turn.State)
			continue
		}

		if line == "/note" || strings.HasPrefix(line, "/note ") || strings.HasPrefix(line, "/note\t") {
			noteMsg := strings.TrimSpace(strings.TrimPrefix(line, "/note"))
			if noteMsg == "" {
				errOut.Println("usage: /note <message>")
				continue
			}
			session.pauseTaskSync()
			res, _, noteErr := postTaskCommentWithRetry(ctx, ports, deps, threadID, noteMsg, nil, nil)
			if noteErr != nil {
				session.resumeTaskSync()
				errOut.Printf("error: %v\n", noteErr)
				continue
			}
			session.markLocalPost(noteMsg)
			session.resumeTaskSync()
			out.Printf("note posted (content_version=%d)\n", res.ContentVersion)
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
			launchPendingTurn(handleChatPipelineRun(ctx, ports, deps, session, pipelineArg, runInputs, out, errOut))
			continue
		}

		if strings.HasPrefix(line, "/") {
			cmd, _, _ := strings.Cut(line, " ")
			errOut.Printf("error: unknown command %q (available: /chat, /steer, /pause, /cancel, /note, /mode, /run, /status, /help, /quit)\n", cmd)
			continue
		}

		// Explicit @<service> ... <msg>: extract ALL unique service mentions in
		// order and send ONE prompt frame carrying all targets, mode, session
		// policy, and stable client frame ID.
		if targetSvc, targetMsg, ok := parseLeadingServiceMention(line); ok {
			if targetMsg == "" {
				errOut.Printf("usage: @%s <message>\n", targetSvc)
				continue
			}
			launchPendingTurn(handleChatPromptTurnForService(ctx, ports, deps, session, threadClient, targetSvc, line, false, out, errOut))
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
		launchPendingTurn(handleChatPromptTurnForService(ctx, ports, deps, session, threadClient, "", promptMsg, false, out, errOut))
	}
}

func handleChatStatus(ctx context.Context, ports Ports, session *chatSession, out, errOut *lockedWriter) {
	_, taskView, err := fetchTaskRead(ctx, ports, session.threadID)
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
	fmt.Fprintf(&b, "thread_id\t%s\n", taskView.ThreadID)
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
	if session.isSettled() {
		if settled := session.getSettledInfo(); settled != nil && settled.ArchiveRef != "" {
			fmt.Fprintf(&b, "thread\tsettled (read-only; archive=%s)\n", settled.ArchiveRef)
		} else {
			fmt.Fprintf(&b, "thread\tsettled (read-only)\n")
		}
	}
	if taskView.Question != nil {
		fmt.Fprintf(&b, "question\t%s (%s): %s\n",
			taskView.Question.QuestionID, taskView.Question.Assignment, singleLine(taskView.Question.Body, 160))
	}
	_, _ = out.Write([]byte(b.String()))
}

type pendingChatTurn struct {
	execID               string
	waitCh               <-chan string
	preMsgCount          int
	postedBody           string
	anchoredAfterComment bool
}

func handleChatPipelineRun(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	session *chatSession,
	pipelineArg string,
	inputs map[string]string,
	out, errOut *lockedWriter,
) *pendingChatTurn {
	if session.hasActiveTurn() {
		errOut.Println("error: a turn is already active; use /steer <msg>, /pause [msg], or wait for completion")
		return nil
	}
	_, taskView, err := fetchTaskRead(ctx, ports, session.threadID)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return nil
	}
	for _, msg := range session.applyTaskSync(taskView) {
		_, _ = out.Write([]byte(formatThreadMessageBlock(msg)))
	}
	session.setLocalTurnActive(true)
	launched := false
	defer func() {
		if !launched {
			session.setLocalTurnActive(false)
		}
	}()
	if err := validateThreadStateForTurn(taskView); err != nil {
		errOut.Printf("error: %v\n", err)
		return nil
	}
	preMsgCount := len(taskView.Messages)
	resolvedPipeline, resolvedByName, err := resolveTaskPipelineTarget(ctx, ports, session.projectID, pipelineArg)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return nil
	}
	if taskView.State == "done" && !resolvedByName && session.projectID != "" && taskView.SelectedPipeline != "" && resolvedPipeline != taskView.SelectedPipeline {
		if byName, found, lookupErr := resolvePipelineIDByName(ctx, ports, session.projectID, resolvedPipeline); lookupErr == nil && found {
			resolvedPipeline = byName
			resolvedByName = true
		}
	}
	if err := validateTaskPipelineEligibility(taskView, resolvedPipeline); err != nil {
		errOut.Printf("error: %v\n", err)
		return nil
	}
	session.clearRecentQuestion()
	started, err := startTurnExecution(ctx, ports, deps, session.projectID, taskView, resolvedPipeline, resolvedByName, inputs, nil)
	if err != nil {
		errOut.Printf("error: %v\n", err)
		return nil
	}
	session.registerExec(started.ExecutionID)
	out.Printf("running pipeline %s (execution=%s)\n", pipelineArg, started.ExecutionID)
	finalState, waitCh := session.beginTurnWait(started.ExecutionID)
	if waitCh == nil {
		finalizeChatTurn(ctx, ports, session, started.ExecutionID, finalState, preMsgCount, "", false, nil, out, errOut)
		return nil
	}
	launched = true
	return &pendingChatTurn{
		execID:      started.ExecutionID,
		waitCh:      waitCh,
		preMsgCount: preMsgCount,
	}
}

func buildChatPromptMeta(session *chatSession, mode string) map[string]string {
	meta := map[string]string{
		"mode":    mode,
		"session": session.sessionPolicy,
	}
	if strings.TrimSpace(session.repo) != "" {
		meta["repository"] = strings.TrimSpace(session.repo)
	}
	if strings.TrimSpace(session.baseRef) != "" {
		meta["base_ref"] = strings.TrimSpace(session.baseRef)
	}
	return meta
}

func renderPublishTurnOutcomes(turns []api.ThreadTurnOutcome, mode string, out, errOut *lockedWriter) {
	for _, outcome := range turns {
		if outcome.Status == api.ThreadTurnStatusQueued {
			if mode != "" {
				out.Printf("turn queued (turn=%s service=%s mode=%s)\n", outcome.TurnID, outcome.ServiceID, mode)
			} else {
				out.Printf("turn queued (turn=%s service=%s)\n", outcome.TurnID, outcome.ServiceID)
			}
		} else {
			errOut.Printf("service/%s: %s (%s)\n", outcome.ServiceID, outcome.Status, outcome.Reason)
		}
	}
}

func handleChatPromptTurnForService(
	ctx context.Context,
	ports Ports,
	deps CommandDeps,
	session *chatSession,
	threadClient client.ThreadClient,
	explicitService string,
	promptMsg string,
	alreadyPublishedThreadFrame bool,
	out, errOut *lockedWriter,
) *pendingChatTurn {
	mode := session.getMode()
	if mode == "implement" || mode == "fix" {
		errOut.Printf("error: mode %q requires explicit pipeline admission; use /run <pipeline> [k=v...]\n", mode)
		return nil
	}
	if threadClient == nil {
		errOut.Println("error: conversational turns require live thread room support (use /run <pipeline> for a stored pipeline)")
		return nil
	}
	if alreadyPublishedThreadFrame {
		// Frame was already published once; never send a second time or start a
		// fallback execution.
		return nil
	}

	mentions := extractServiceMentions(promptMsg)
	if len(mentions) == 0 {
		targetService := strings.TrimSpace(explicitService)
		if targetService == "" {
			targetService = session.getServiceID()
		}
		svcID, err := resolveTurnService(ctx, ports, session.projectID, targetService)
		if err != nil {
			errOut.Printf("error: %v\n", err)
			return nil
		}
		session.setServiceID(svcID)
		mentions = []string{"service/" + svcID}
	}

	meta := buildChatPromptMeta(session, mode)
	frameID := makeThreadFrameID(deps.Login.Random)
	session.recordLocalFrameID(frameID)
	ack, pubErr := threadClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: session.projectID,
		ThreadID:  session.threadID,
		Ephemeral: false,
		Request: api.ThreadPublishRequest{
			ID:       frameID,
			Kind:     api.ThreadKindPrompt,
			Mentions: mentions,
			Body:     promptMsg,
			Meta:     meta,
		},
	})
	if pubErr != nil {
		if isThreadSettledError(pubErr) {
			session.markSettled(nil)
			errOut.Printf("error: thread is settled (read-only): %v\n", pubErr)
		} else {
			errOut.Printf("error: %v\n", pubErr)
		}
		return nil
	}
	if ack.DeliveryStatus != "" {
		out.Printf("prompt sent (frame=%s seq=%d delivery=%s)\n", ack.ID, ack.Seq, ack.DeliveryStatus)
	} else {
		out.Printf("prompt sent (frame=%s seq=%d)\n", ack.ID, ack.Seq)
	}
	renderPublishTurnOutcomes(ack.Turns, mode, out, errOut)
	return nil
}

func awaitChatTurn(
	ctx context.Context,
	ports Ports,
	session *chatSession,
	execID string,
	waitCh <-chan string,
	preMsgCount int,
	postedBody string,
	anchoredAfterComment bool,
	listenerDone <-chan struct{},
	out, errOut *lockedWriter,
) {
	cleared := false
	clearActive := func() {
		if !cleared {
			cleared = true
			session.endTurnWait()
			session.setLocalTurnActive(false)
		}
	}
	defer clearActive()

	var finalState string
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

	finalizeChatTurn(ctx, ports, session, execID, finalState, preMsgCount, postedBody, anchoredAfterComment, clearActive, out, errOut)
}

func finalizeChatTurn(
	ctx context.Context,
	ports Ports,
	session *chatSession,
	execID string,
	finalState string,
	preMsgCount int,
	postedBody string,
	anchoredAfterComment bool,
	beforeRender func(),
	out, errOut *lockedWriter,
) {
	var (
		outputs      map[string]string
		notes        []string
		failureInfo  *api.ExecutionFailure
		questionInfo *api.ThreadQuestion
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

	var newMessages []api.ThreadMessage
	_, afterTask, readErr := fetchTaskRead(ctx, ports, session.threadID)
	if readErr != nil {
		if ctx.Err() != nil {
			return
		}
		if finalState == "eof" {
			errOut.Printf("error: event stream closed before execution %s reached a terminal state\n", execID)
			return
		}
		errOut.Printf("warning: failed to read updated thread %s after turn: %v\n", session.threadID, readErr)
	} else {
		questionInfo = afterTask.Question
		if afterTask.State == "waiting" && (finalState == "cancelled" || finalState == "eof" || finalState == "") {
			finalState = "waiting"
		}
		newMessages = sliceTurnResponseMessages(afterTask.Messages, preMsgCount, postedBody, anchoredAfterComment)
		session.advanceRenderedMessages(len(afterTask.Messages), postedBody)
	}
	if finalState == "eof" {
		if ctx.Err() != nil {
			return
		}
		errOut.Printf("error: event stream closed before execution %s reached a terminal state\n", execID)
		return
	}
	if beforeRender != nil {
		beforeRender()
	}
	renderTurnOutcomeText(out, finalState, newMessages, outputs, notes, failureInfo, questionInfo)
}
