package harness

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeHarnessThreadStream struct {
	ch         chan client.ThreadStreamEvent
	closed     chan struct{}
	once       sync.Once
	closedFlag atomic.Bool
	inNext     atomic.Int32
}

func newFakeHarnessThreadStream(events ...client.ThreadStreamEvent) *fakeHarnessThreadStream {
	ch := make(chan client.ThreadStreamEvent, len(events)+16)
	for _, e := range events {
		ch <- e
	}
	return &fakeHarnessThreadStream{
		ch:     ch,
		closed: make(chan struct{}),
	}
}

func (s *fakeHarnessThreadStream) Next(ctx context.Context) (client.ThreadStreamEvent, error) {
	s.inNext.Add(1)
	defer s.inNext.Add(-1)
	select {
	case <-ctx.Done():
		return client.ThreadStreamEvent{}, ctx.Err()
	case <-s.closed:
		return client.ThreadStreamEvent{}, io.EOF
	case evt, ok := <-s.ch:
		if !ok {
			return client.ThreadStreamEvent{}, io.EOF
		}
		return evt, nil
	}
}

func (s *fakeHarnessThreadStream) Close() error {
	s.closedFlag.Store(true)
	s.once.Do(func() { close(s.closed) })
	return nil
}

type fakeHarnessThreadClient struct {
	mu         sync.Mutex
	published  []client.ThreadPublishOptions
	streamReqs []client.ThreadStreamRequest
	streams    []*fakeHarnessThreadStream
	publishFn  func(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error)
	streamFn   func(ctx context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error)
	seq        uint64
}

var _ client.ThreadClient = (*fakeHarnessThreadClient)(nil)

func (c *fakeHarnessThreadClient) PublishThreadFrame(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	c.mu.Lock()
	c.published = append(c.published, opts)
	fn := c.publishFn
	var nextSeq uint64
	if !opts.Ephemeral {
		c.seq++
		nextSeq = c.seq
	}
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx, opts)
	}
	return api.ThreadPublishResult{
		ID:  opts.Request.ID,
		Seq: nextSeq,
		TS:  time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC),
	}, nil
}

func (c *fakeHarnessThreadClient) StreamThread(ctx context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
	c.mu.Lock()
	c.streamReqs = append(c.streamReqs, req)
	fn := c.streamFn
	c.mu.Unlock()
	if fn != nil {
		s, err := fn(ctx, req)
		if err == nil {
			if fs, ok := s.(*fakeHarnessThreadStream); ok {
				c.mu.Lock()
				c.streams = append(c.streams, fs)
				c.mu.Unlock()
			}
		}
		return s, err
	}
	fs := newFakeHarnessThreadStream(client.ThreadStreamEvent{
		Type:     api.ThreadSSEEventCaughtUp,
		CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: req.AfterSeq},
	})
	c.mu.Lock()
	c.streams = append(c.streams, fs)
	c.mu.Unlock()
	return fs, nil
}

func (c *fakeHarnessThreadClient) snapshotPublished() []client.ThreadPublishOptions {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]client.ThreadPublishOptions, len(c.published))
	copy(out, c.published)
	return out
}

func (c *fakeHarnessThreadClient) assertAllStreamsClosed(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	streams := append([]*fakeHarnessThreadStream(nil), c.streams...)
	c.mu.Unlock()
	for i, s := range streams {
		if !s.closedFlag.Load() {
			t.Fatalf("thread stream %d was not closed", i)
		}
		if active := s.inNext.Load(); active != 0 {
			t.Fatalf("thread stream %d still has %d goroutines in Next()", i, active)
		}
	}
}

type detailedFakeWorktrees struct {
	mu      sync.Mutex
	workdir string
	pushed  int
	pushRes WorktreePushResult
}

func (w *detailedFakeWorktrees) Prepare(_ context.Context, repository, threadID, _ string) (WorktreeCheckout, error) {
	return WorktreeCheckout{
		Repository:   repository,
		ThreadID:     threadID,
		Branch:       "refs/heads/work/" + threadID,
		WorktreePath: w.workdir,
		BaseCommit:   strings.Repeat("1", 40),
	}, nil
}

func (w *detailedFakeWorktrees) CommitAndPush(_ context.Context, checkout WorktreeCheckout, _ string) (WorktreePushResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pushed++
	res := w.pushRes
	if res.Branch == "" {
		res.Branch = checkout.Branch
	}
	if res.BaseCommit == "" {
		res.BaseCommit = checkout.BaseCommit
	}
	return res, nil
}

func (w *detailedFakeWorktrees) Remove(context.Context, string, string) error { return nil }

func setupThreadTestFixture(t *testing.T, threadID, execID, actionID string, mode Mode, repo string) (*mockHandler, time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	deadline := now.Add(10 * time.Minute)
	pairs := []string{"mode", string(mode)}
	if repo != "" {
		pairs = append(pairs, "repository", repo)
	}
	subj := makeSubject(pairs...)
	h := newMockHandler()
	h.task = api.ThreadReadResult{
		ThreadID:         threadID,
		Title:            "Live thread harness test",
		Description:      "Verify thread room integration",
		State:            "open",
		ContentVersion:   1,
		LifecycleVersion: 1,
		Initiator:        "oidc-alice",
		Messages: []api.ThreadMessage{
			{Author: "oidc-alice", Body: "Initial spec", At: now.Add(-time.Minute)},
		},
	}
	h.inboxItems = []api.InboxItem{{
		Kind:        servicekit.RequestInboxKind,
		ThreadID:    threadID,
		ExecutionID: execID,
		ActionID:    actionID,
		Assignment:  "service/codex-svc",
		Version:     1,
		At:          deadline,
		Subject:     subj,
		Outputs:     []string{OutputBranch, OutputCandidate, OutputTranscriptKey, OutputSessionID},
	}}
	h.executions[execID] = api.ExecutionInspectResult{
		ExecutionID: execID,
		ThreadID:    threadID,
		State:       "running",
		Version:     1,
		Cleanup:     api.ExecutionCleanup{State: "none"},
		Actions: []api.ExecutionAction{{
			ActionID:   actionID,
			Name:       "turn",
			Kind:       "request",
			State:      "running",
			Assignment: "service/codex-svc",
			Version:    1,
			Deadline:   &deadline,
			Subject:    subj,
		}},
	}
	return h, now
}

func TestAdapterThreadMemoryReplayPresenceDeltaDiffAndAgentFrames(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-th-1", "exec-th-1", "act-th-1", ModeImplement, "acme/app")

	commitSHA := strings.Repeat("b", 40)
	wt := &detailedFakeWorktrees{
		workdir: t.TempDir(),
		pushRes: WorktreePushResult{
			Branch:       "refs/heads/work/task-th-1",
			Candidate:    commitSHA,
			Committed:    true,
			BaseCommit:   strings.Repeat("1", 40),
			FilesChanged: 3,
			LinesAdded:   42,
			LinesDeleted: 7,
		},
	}

	watchStream := newFakeHarnessThreadStream()
	var streamCalls atomic.Int32
	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
			if req.ProjectID != "proj-1" || req.ThreadID != "task-th-1" {
				t.Fatalf("unexpected StreamThread req = %+v", req)
			}
			call := streamCalls.Add(1)
			if call == 1 {
				// Working memory replay up to caught_up (replay-only).
				if req.AfterSeq != 0 || req.IncludeLive {
					t.Fatalf("initial memory replay req = %+v; want AfterSeq=0 IncludeLive=false", req)
				}
				return newFakeHarnessThreadStream(
					client.ThreadStreamEvent{
						Type: api.ThreadSSEEventFrame,
						Frame: &api.ThreadFrame{
							ID: "mem-1", Seq: 1, TS: now.Add(-2 * time.Minute),
							Kind: api.ThreadKindChat, Author: "human/alice",
							Body: "Use exponential backoff capped at 30s.",
						},
					},
					client.ThreadStreamEvent{
						Type: api.ThreadSSEEventFrame,
						Frame: &api.ThreadFrame{
							ID: "mem-2", Seq: 2, TS: now.Add(-time.Minute),
							Kind: api.ThreadKindCI, Author: "service/ci",
							Body: "Previously TestRetry failed on jitter bounds.",
							Meta: map[string]string{"status": "failed"},
						},
					},
					client.ThreadStreamEvent{
						Type:     api.ThreadSSEEventCaughtUp,
						CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 2},
					},
				), nil
			}
			// Mid-turn watcher stays open after caught_up and starts strictly after lastSeq=2.
			if req.AfterSeq != 2 || !req.IncludeLive {
				t.Fatalf("mid-turn watch req = %+v; want AfterSeq=2 IncludeLive=true", req)
			}
			return watchStream, nil
		},
	}

	var gotPrompt string
	drv := &fakeDriver{
		name: "codex",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			gotPrompt = req.Prompt
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-th-1"})
			// Push an unmentioned chat frame while active — must be ignored (no abort/steer)!
			watchStream.ch <- client.ThreadStreamEvent{
				Type: api.ThreadSSEEventFrame,
				Frame: &api.ThreadFrame{
					ID: "chat-ignore", Seq: 3, TS: now,
					Kind: api.ThreadKindChat, Author: "human/bob",
					Body: "Anyone grabbing lunch?",
				},
			}
			onEvent(TurnEvent{Type: TurnEventText, SessionID: "sess-th-1", Text: "Implementing retry "})
			onEvent(TurnEvent{Type: TurnEventText, SessionID: "sess-th-1", Text: "with sk-secretkey1234567890abcdef."})
			time.Sleep(30 * time.Millisecond)
			return TurnResult{
				SessionID:   "sess-th-1",
				Text:        "Implemented jittered backoff; leaked token Bearer super-secret-token-xyz redacted.",
				ToolSummary: []string{"Edit", "Test"},
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Worktrees: wt,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	// 1. Verify working memory was injected into prompt.
	for _, want := range []string{
		"## Live Thread Room Context",
		"Use exponential backoff capped at 30s.",
		"Previously TestRetry failed on jitter bounds.",
	} {
		if !strings.Contains(gotPrompt, want) {
			t.Fatalf("prompt missing thread memory %q:\n%s", want, gotPrompt)
		}
	}

	// 2. Verify unmentioned chat frame caused zero aborts and only 1 driver RunTurn call.
	drv.mu.Lock()
	if len(drv.aborted) != 0 {
		t.Fatalf("unmentioned chat caused unexpected abort: %v", drv.aborted)
	}
	if len(drv.reqs) != 1 {
		t.Fatalf("driver RunTurn calls = %d; want 1", len(drv.reqs))
	}
	drv.mu.Unlock()

	// 3. Verify presence(running -> idle), delta (redacted), diff, and agent (with kv:// & redaction) frames.
	published := threadCli.snapshotPublished()
	var (
		presenceStatuses []string
		deltaBodies      []string
		diffReqs         []api.ThreadPublishRequest
		agentReqs        []api.ThreadPublishRequest
	)
	for _, pub := range published {
		if pub.Ephemeral {
			switch pub.Request.Kind {
			case api.ThreadLiveKindPresence:
				presenceStatuses = append(presenceStatuses, pub.Request.Meta["status"])
			case api.ThreadLiveKindDelta:
				deltaBodies = append(deltaBodies, pub.Request.Body)
			}
		} else {
			switch pub.Request.Kind {
			case api.ThreadKindDiff:
				diffReqs = append(diffReqs, pub.Request)
			case api.ThreadKindAgent:
				agentReqs = append(agentReqs, pub.Request)
			}
		}
	}

	if !slices.Equal(presenceStatuses, []string{"running", "idle"}) {
		t.Fatalf("presence statuses = %v; want [running idle]", presenceStatuses)
	}

	joinedDelta := strings.Join(deltaBodies, "")
	if !strings.Contains(joinedDelta, "Implementing retry") {
		t.Fatalf("coalesced delta missing streamed text: %q", joinedDelta)
	}
	if strings.Contains(joinedDelta, "sk-secretkey1234567890abcdef") {
		t.Fatalf("delta leaked secret: %q", joinedDelta)
	}

	if len(diffReqs) != 1 {
		t.Fatalf("diff frames = %d; want 1", len(diffReqs))
	}
	diff := diffReqs[0]
	if diff.ID == "" || diff.Meta["files"] != "3" || diff.Meta["added"] != "42" || diff.Meta["deleted"] != "7" {
		t.Fatalf("diff req = %+v", diff)
	}
	if !slices.Contains(diff.Refs, "commit://"+commitSHA) {
		t.Fatalf("diff refs = %v; want commit://%s", diff.Refs, commitSHA)
	}

	if len(agentReqs) != 1 {
		t.Fatalf("agent frames = %d; want 1", len(agentReqs))
	}
	agent := agentReqs[0]
	if agent.ID == "" || agent.Meta["session_id"] != "sess-th-1" || agent.Meta["mode"] != "implement" {
		t.Fatalf("agent req = %+v", agent)
	}
	if strings.Contains(agent.Body, "super-secret-token-xyz") {
		t.Fatalf("agent body leaked secret: %q", agent.Body)
	}
	hasKVRef := false
	for _, ref := range agent.Refs {
		if strings.HasPrefix(ref, api.ThreadKVURIPrefix) {
			hasKVRef = true
		}
	}
	if !hasKVRef {
		t.Fatalf("agent refs = %v; want kv://sha256:... transcript ref", agent.Refs)
	}
}

func TestAdapterThreadMidFlightSteerResumesSameSession(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-steer-1", "exec-steer-1", "act-steer-1", ModeChat, "")

	watch1 := newFakeHarnessThreadStream()
	watch2 := newFakeHarnessThreadStream()
	var streamCalls atomic.Int32
	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
			switch streamCalls.Add(1) {
			case 1:
				return newFakeHarnessThreadStream(client.ThreadStreamEvent{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 5},
				}), nil
			case 2:
				if req.AfterSeq != 5 {
					t.Fatalf("watch1 AfterSeq = %d; want 5", req.AfterSeq)
				}
				return watch1, nil
			default:
				if req.AfterSeq != 6 {
					t.Fatalf("watch2 AfterSeq = %d; want 6 (after handled steer seq 6)", req.AfterSeq)
				}
				return watch2, nil
			}
		},
	}

	var attempt atomic.Int32
	drv := &fakeDriver{
		name: "codex",
		fn: func(ctx context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			n := attempt.Add(1)
			if n == 1 {
				onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-steer-42"})
				// Emit mid-flight steer directive targeted at this service.
				watch1.ch <- client.ThreadStreamEvent{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID:       "steer-6",
						Seq:      6,
						TS:       now,
						Kind:     api.ThreadKindPrompt,
						Author:   "human/alice",
						Mentions: []string{"service/codex-svc"},
						Body:     "Switch to table-driven tests and avoid mocks.",
						Meta:     map[string]string{"intent": "steer"},
					},
				}
				<-ctx.Done()
				return TurnResult{SessionID: "sess-steer-42"}, ctx.Err()
			}
			// Second attempt must resume the SAME sessionID and carry the steer instruction!
			if req.SessionID != "sess-steer-42" || req.FreshSession {
				t.Errorf("resumed steer req = (session=%q, fresh=%v); want (sess-steer-42, false)", req.SessionID, req.FreshSession)
			}
			if !strings.Contains(req.Prompt, "Switch to table-driven tests and avoid mocks.") {
				t.Errorf("resumed steer prompt missing directive:\n%s", req.Prompt)
			}
			return TurnResult{
				SessionID: "sess-steer-42",
				Text:      "Updated approach to use table-driven tests without mocks.",
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	drv.mu.Lock()
	if len(drv.reqs) != 2 {
		t.Fatalf("driver RunTurn calls = %d; want 2 (initial + steered resume)", len(drv.reqs))
	}
	if !slices.Equal(drv.aborted, []string{"sess-steer-42"}) {
		t.Fatalf("driver.Abort calls = %v; want [sess-steer-42]", drv.aborted)
	}
	drv.mu.Unlock()

	h.mu.Lock()
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass || h.resolves[0].Outputs[OutputSessionID] != "sess-steer-42" {
		t.Fatalf("resolves = %+v", h.resolves)
	}
	h.mu.Unlock()

	foundAgent := false
	for _, pub := range threadCli.snapshotPublished() {
		if !pub.Ephemeral && pub.Request.Kind == api.ThreadKindAgent {
			foundAgent = true
			if !strings.Contains(pub.Request.Body, "table-driven tests") {
				t.Fatalf("agent frame body = %q", pub.Request.Body)
			}
		}
	}
	if !foundAgent {
		t.Fatal("expected durable agent frame after steered turn completion")
	}
}

func TestAdapterThreadMidFlightPauseAbortsCleanlyWithoutContinuingEdits(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-pause-1", "exec-pause-1", "act-pause-1", ModeImplement, "acme/app")

	wt := &detailedFakeWorktrees{
		workdir: t.TempDir(),
		pushRes: WorktreePushResult{
			Branch:    "refs/heads/work/task-pause-1",
			Candidate: strings.Repeat("c", 40),
			Committed: true,
		},
	}

	watchStream := newFakeHarnessThreadStream()
	var streamCalls atomic.Int32
	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
			if streamCalls.Add(1) == 1 {
				return newFakeHarnessThreadStream(client.ThreadStreamEvent{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1},
				}), nil
			}
			return watchStream, nil
		},
	}

	drv := &fakeDriver{
		name: "codex",
		fn: func(ctx context.Context, _ TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-pause-7"})
			watchStream.ch <- client.ThreadStreamEvent{
				Type: api.ThreadSSEEventFrame,
				Frame: &api.ThreadFrame{
					ID:       "pause-2",
					Seq:      2,
					TS:       now,
					Kind:     api.ThreadKindPrompt,
					Author:   "human/alice",
					Mentions: []string{"service/codex-svc"},
					Body:     "Hold off until schema review finishes",
					Meta:     map[string]string{"intent": "pause"},
				},
			}
			<-ctx.Done()
			return TurnResult{SessionID: "sess-pause-7"}, ctx.Err()
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Worktrees: wt,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	// Driver was aborted cleanly once and NOT re-run.
	drv.mu.Lock()
	if len(drv.reqs) != 1 {
		t.Fatalf("driver RunTurn calls = %d; want 1", len(drv.reqs))
	}
	if !slices.Equal(drv.aborted, []string{"sess-pause-7"}) {
		t.Fatalf("driver.Abort calls = %v; want [sess-pause-7]", drv.aborted)
	}
	drv.mu.Unlock()

	// CommitAndPush must NOT have run (paused without continuing code edits).
	wt.mu.Lock()
	if wt.pushed != 0 {
		t.Fatalf("CommitAndPush calls = %d; want 0 on pause", wt.pushed)
	}
	wt.mu.Unlock()

	// Session ID must be preserved in durable ThreadState and resolve outputs.
	saved, ok, err := store.LoadTask(context.Background(), "tenant-1", "proj-1", "task-pause-1")
	if err != nil || !ok || saved.SessionID != "sess-pause-7" {
		t.Fatalf("saved task state = (%+v, ok=%v, err=%v); want session sess-pause-7", saved, ok, err)
	}
	h.mu.Lock()
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass || h.resolves[0].Outputs[OutputSessionID] != "sess-pause-7" {
		t.Fatalf("resolves = %+v", h.resolves)
	}
	h.mu.Unlock()

	// Verify concise agent pause acknowledgement frame was emitted (and NO diff frame).
	var foundPauseAck bool
	for _, pub := range threadCli.snapshotPublished() {
		if !pub.Ephemeral {
			if pub.Request.Kind == api.ThreadKindDiff {
				t.Fatalf("unexpected diff frame on paused turn: %+v", pub.Request)
			}
			if pub.Request.Kind == api.ThreadKindAgent {
				foundPauseAck = true
				if !strings.Contains(pub.Request.Body, "Paused as requested") || !strings.Contains(pub.Request.Body, "schema review") {
					t.Fatalf("pause ack agent body = %q", pub.Request.Body)
				}
				if pub.Request.Meta["session_id"] != "sess-pause-7" {
					t.Fatalf("pause ack meta = %+v", pub.Request.Meta)
				}
			}
		}
	}
	if !foundPauseAck {
		t.Fatal("expected concise agent frame acknowledging pause")
	}
}

func TestAdapterThreadBusFailureNeverBreaksTurnCompletion(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-unavail-1", "exec-unavail-1", "act-unavail-1", ModeChat, "")

	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
			return nil, fault.New(fault.DependencyUnavailable, "nats jetstream unavailable")
		},
		publishFn: func(_ context.Context, _ client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
			return api.ThreadPublishResult{}, fault.New(fault.DependencyUnavailable, "nats jetstream unavailable")
		},
	}

	drv := &fakeDriver{
		name: "codex",
		fn: func(_ context.Context, req TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			if !strings.Contains(req.Prompt, "Initial spec") {
				t.Errorf("prompt missing task message fallback:\n%s", req.Prompt)
			}
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-fallback-1"})
			onEvent(TurnEvent{Type: TurnEventText, SessionID: "sess-fallback-1", Text: "Streaming while bus is down"})
			return TurnResult{
				SessionID: "sess-fallback-1",
				Text:      "Completed despite thread bus outage.",
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce must succeed when thread bus returns DependencyUnavailable: %v", err)
	}

	h.mu.Lock()
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass || h.resolves[0].Outputs[OutputSessionID] != "sess-fallback-1" {
		t.Fatalf("resolves = %+v; want clean DecisionPass resolution", h.resolves)
	}
	h.mu.Unlock()
}

func TestAdapterThreadMidFlightSteerBeforeSessionPreservesOriginalPrompt(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-presess-1", "exec-presess-1", "act-presess-1", ModeChat, "")

	watch1 := newFakeHarnessThreadStream()
	watch2 := newFakeHarnessThreadStream()
	var streamCalls atomic.Int32
	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
			switch streamCalls.Add(1) {
			case 1:
				return newFakeHarnessThreadStream(client.ThreadStreamEvent{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 2},
				}), nil
			case 2:
				return watch1, nil
			default:
				if req.AfterSeq != 3 {
					t.Fatalf("watch2 AfterSeq = %d; want 3", req.AfterSeq)
				}
				return watch2, nil
			}
		},
	}

	var attempt atomic.Int32
	drv := &fakeDriver{
		name: "codex",
		fn: func(ctx context.Context, req TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
			n := attempt.Add(1)
			if n == 1 {
				// Steer arrives BEFORE driver has reported any sessionID!
				watch1.ch <- client.ThreadStreamEvent{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID:       "steer-presess-3",
						Seq:      3,
						TS:       now,
						Kind:     api.ThreadKindPrompt,
						Author:   "human/alice",
						Mentions: []string{"service/codex-svc"},
						Body:     "Keep changes strictly inside stdlib.",
						Meta:     map[string]string{"intent": "steer"},
					},
				}
				<-ctx.Done()
				return TurnResult{}, ctx.Err()
			}
			// Restarted attempt without prior sessionID MUST keep FreshSession=true
			// AND preserve the full original prompt + steer directive!
			if !req.FreshSession || req.SessionID != "" {
				t.Errorf("restarted pre-session req = (fresh=%v, session=%q); want (true, \"\")", req.FreshSession, req.SessionID)
			}
			for _, want := range []string{
				"Live thread harness test",
				"Initial spec",
				"Keep changes strictly inside stdlib.",
			} {
				if !strings.Contains(req.Prompt, want) {
					t.Errorf("restarted pre-session prompt missing %q:\n%s", want, req.Prompt)
				}
			}
			return TurnResult{
				SessionID: "sess-fresh-after-steer",
				Text:      "Completed with preserved original prompt and steer directive.",
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	drv.mu.Lock()
	if len(drv.reqs) != 2 {
		t.Fatalf("driver RunTurn calls = %d; want 2", len(drv.reqs))
	}
	if len(drv.aborted) != 0 {
		t.Fatalf("driver.Abort calls = %v; want none when pre-session", drv.aborted)
	}
	drv.mu.Unlock()

	h.mu.Lock()
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass || h.resolves[0].Outputs[OutputSessionID] != "sess-fresh-after-steer" {
		t.Fatalf("resolves = %+v", h.resolves)
	}
	h.mu.Unlock()
}

func TestAdapterThreadMaxSteersPerTurnIgnoresExcessAndCompletes(t *testing.T) {
	h, now := setupThreadTestFixture(t, "task-maxsteer-1", "exec-maxsteer-1", "act-maxsteer-1", ModeChat, "")

	var (
		mu             sync.Mutex
		watchStreams   = make([]*fakeHarnessThreadStream, maxSteersPerTurn+1)
		streamCalls    atomic.Int32
		excessConsumed = make(chan struct{}, 1)
	)
	for i := range watchStreams {
		watchStreams[i] = newFakeHarnessThreadStream()
	}

	finalStream := watchStreams[maxSteersPerTurn]

	threadCli := &fakeHarnessThreadClient{
		streamFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
			call := int(streamCalls.Add(1))
			if call == 1 {
				return newFakeHarnessThreadStream(client.ThreadStreamEvent{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1},
				}), nil
			}
			idx := call - 2
			mu.Lock()
			s := watchStreams[idx]
			mu.Unlock()
			return s, nil
		},
	}

	var attempt atomic.Int32
	drv := &fakeDriver{
		name: "codex",
		fn: func(ctx context.Context, _ TurnRequest, onEvent func(TurnEvent)) (TurnResult, error) {
			n := int(attempt.Add(1))
			onEvent(TurnEvent{Type: TurnEventSession, SessionID: "sess-max-steer"})
			seq := uint64(n + 1)

			if n <= maxSteersPerTurn {
				watchStreams[n-1].ch <- client.ThreadStreamEvent{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID:       "steer-" + string(rune('a'+n)),
						Seq:      seq,
						TS:       now,
						Kind:     api.ThreadKindPrompt,
						Author:   "human/alice",
						Mentions: []string{"service/codex-svc"},
						Body:     "steer directive",
						Meta:     map[string]string{"intent": "steer"},
					},
				}
				<-ctx.Done()
				return TurnResult{SessionID: "sess-max-steer"}, ctx.Err()
			}

			// Attempt maxSteersPerTurn+1 (9th attempt): send a 9th steer which
			// MUST be ignored without cancelling attemptCtx!
			finalStream.ch <- client.ThreadStreamEvent{
				Type: api.ThreadSSEEventFrame,
				Frame: &api.ThreadFrame{
					ID:       "steer-excess-9",
					Seq:      seq,
					TS:       now,
					Kind:     api.ThreadKindPrompt,
					Author:   "human/alice",
					Mentions: []string{"service/codex-svc"},
					Body:     "9th steer should be ignored",
					Meta:     map[string]string{"intent": "steer"},
				},
			}
			// Wait until the watcher has drained the channel (processed the 9th steer)
			// plus a brief margin, verifying ctx is NOT cancelled.
			deadline := time.Now().Add(2 * time.Second)
			for len(finalStream.ch) > 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(20 * time.Millisecond)
			select {
			case excessConsumed <- struct{}{}:
			default:
			}
			if ctx.Err() != nil {
				t.Errorf("attempt %d was unexpectedly cancelled by excess steer: %v", n, ctx.Err())
				return TurnResult{SessionID: "sess-max-steer"}, ctx.Err()
			}
			return TurnResult{
				SessionID: "sess-max-steer",
				Text:      "Finished cleanly despite excess steer.",
			}, nil
		},
	}

	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStateStore: %v", err)
	}
	adapter, err := NewAdapter(AdapterConfig{
		ServiceID: id.PrincipalID("codex-svc"),
		TenantID:  id.TenantID("tenant-1"),
		ProjectID: id.ProjectID("proj-1"),
		Handler:   h,
		Thread:    threadCli,
		Driver:    drv,
		Store:     store,
		Clock:     fixedClock{now: now},
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewAdapter: %v", err)
	}

	if err := adapter.RunOnce(context.Background()); err != nil {
		t.Fatalf("RunOnce must succeed when excess steer is ignored: %v", err)
	}
	threadCli.assertAllStreamsClosed(t)

	select {
	case <-excessConsumed:
	default:
		t.Fatal("final attempt did not run after maxSteersPerTurn steers")
	}

	drv.mu.Lock()
	if len(drv.reqs) != maxSteersPerTurn+1 {
		t.Fatalf("driver RunTurn calls = %d; want %d", len(drv.reqs), maxSteersPerTurn+1)
	}
	if len(drv.aborted) != maxSteersPerTurn {
		t.Fatalf("driver.Abort calls = %d; want %d (excess 9th steer must not abort)", len(drv.aborted), maxSteersPerTurn)
	}
	drv.mu.Unlock()

	h.mu.Lock()
	if len(h.resolves) != 1 || h.resolves[0].Decision != servicekit.DecisionPass {
		t.Fatalf("resolves = %+v; want single DecisionPass", h.resolves)
	}
	h.mu.Unlock()
}
