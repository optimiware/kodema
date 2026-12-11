package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
)

// trackedEventStream wraps chanEventStream to prove Close() was invoked and
// that no background goroutine remains inside Next() after command exit.
type trackedEventStream struct {
	*chanEventStream
	closedFlag atomic.Bool
	inNext     atomic.Int32
	nextDone   chan struct{}
}

func newTrackedEventStream(events ...api.StreamEvent) *trackedEventStream {
	return &trackedEventStream{
		chanEventStream: newChanEventStream(events...),
		nextDone:        make(chan struct{}),
	}
}

func (s *trackedEventStream) Next(ctx context.Context) (api.StreamEvent, error) {
	s.inNext.Add(1)
	defer s.inNext.Add(-1)
	return s.chanEventStream.Next(ctx)
}

func (s *trackedEventStream) Close() error {
	s.closedFlag.Store(true)
	return s.chanEventStream.Close()
}

func TestTaskPromptPipelineStdinNoWatchAndRestartSemantics(t *testing.T) {
	t.Run("stdin_and_pipeline_uses_thread_restart_when_open_with_current_execution", func(t *testing.T) {
		var (
			gotComment api.ThreadCommentRequest
			gotRestart api.ThreadRestartRequest
			restartCnt int
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID:         "task-7",
					Title:            "Ship v2",
					State:            "open",
					ContentVersion:   4,
					LifecycleVersion: 9,
					CurrentExecution: "exec-prev",
					Initiator:        "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				_ = json.Unmarshal(inv.Request.Input, &gotComment)
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 5, LifecycleVersion: 9})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{
					Pipelines: []api.PipelineSummaryView{
						{PipelineID: "pipe-release", Name: "release-stage", Version: 2},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.restart":
				restartCnt++
				_ = json.Unmarshal(inv.Request.Input, &gotRestart)
				if gotRestart.PipelineID == "release-stage" {
					return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "pipeline not found"}
				}
				body, _ := json.Marshal(api.ThreadRestartResult{
					ExecutionID:         "exec-next",
					SupersededExecution: "exec-prev",
					LifecycleVersion:    10,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s (must not call service.list or pipeline.apply)", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, out, errOut := testPorts(transport)
		ports.In = strings.NewReader("Run full release checklist\n")
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-7",
			"--stdin",
			"--pipeline", "release-stage",
			"--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if gotComment.Body != "Run full release checklist" {
			t.Fatalf("comment body = %q", gotComment.Body)
		}
		if restartCnt != 2 || gotRestart.PipelineID != "pipe-release" {
			t.Fatalf("restartCnt=%d req=%+v", restartCnt, gotRestart)
		}
		if !strings.Contains(out.String(), "execution_id\texec-next") {
			t.Fatalf("stdout missing execution_id:\n%s", out.String())
		}
	})

	t.Run("usage_errors_rejected_upfront_without_rpc", func(t *testing.T) {
		cases := []struct {
			name string
			argv []string
		}{
			{"missing_thread_id", []string{"thread", "prompt"}},
			{"missing_message", []string{"thread", "prompt", "task-1"}},
			{"both_stdin_and_message", []string{"thread", "prompt", "task-1", "hi", "--stdin"}},
			{"both_pipeline_and_service", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p", "--service", "s"}},
			{"invalid_mode", []string{"thread", "prompt", "task-1", "hi", "--mode", "yolo"}},
			{"invalid_session", []string{"thread", "prompt", "task-1", "hi", "--session", "sticky"}},
			{"invalid_output", []string{"thread", "prompt", "task-1", "hi", "--output", "xml"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					t.Fatalf("unexpected RPC %s on usage error", inv.Operation)
					return api.Result{}, nil
				}}
				ports, _, errOut := testPorts(tr)
				ports.In = strings.NewReader("stdin msg\n")
				code := cli.Run(context.Background(), testConfig(), tc.argv, ports)
				if code != cli.ExitUsage {
					t.Fatalf("exit = %d; want %d (stderr=%q)", code, cli.ExitUsage, errOut.String())
				}
			})
		}
	})
}

func TestTaskChatEOFCleanExitNoLeaks(t *testing.T) {
	stream := newTrackedEventStream()
	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation != "thread.read" {
				t.Fatalf("unexpected op %s", inv.Operation)
			}
			body, _ := json.Marshal(api.ThreadReadResult{
				ThreadID: "task-eof", Title: "EOF task", State: "open",
				ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		}},
		streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
			return stream, nil
		},
	}

	ports, out, errOut := testPorts(tr)
	ports.In = strings.NewReader("") // immediate EOF
	code := cli.Run(context.Background(), testConfig(), []string{"thread", "chat", "task-eof"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
	}
	if !stream.closedFlag.Load() {
		t.Fatal("SSE stream was not closed on EOF")
	}
	if active := stream.inNext.Load(); active != 0 {
		t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
	}
	if !strings.Contains(out.String(), "Thread task-eof: EOF task") {
		t.Fatalf("stdout missing task header:\n%s", out.String())
	}
}

func TestTaskChatWatchModeAndConcurrentEventsRace(t *testing.T) {
	now := time.Date(2026, 12, 8, 14, 0, 0, 0, time.UTC)

	t.Run("watch_mode_streams_until_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		stream := newTrackedEventStream()
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				if inv.Operation != "thread.read" {
					t.Fatalf("unexpected op %s", inv.Operation)
				}
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-watch", Title: "Watch thread", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					CurrentExecution: "exec-w1",
					Messages:         []api.ThreadMessage{{Author: "alice", At: now, Body: "Opening note"}},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				go func() {
					stream.ch <- api.StreamEvent{
						ID: "w1", Sequence: 1, Type: "thread.reply",
						At: now.Add(time.Second), SubjectID: "task-watch",
						Source: api.EventSource{Kind: "human", PrincipalID: "bob"},
						Data:   json.RawMessage(`{"answer":"Watching live!"}`),
					}
					stream.ch <- api.StreamEvent{
						ID: "w2", Sequence: 2, Type: "observation.custom",
						At: now.Add(2 * time.Second), SubjectID: "exec-w1",
						Data: json.RawMessage(`{"service":"opencode","mode":"chat","phase":"streaming","detail":"checking files"}`),
					}
					// Give the listener a brief moment to deliver both events before canceling.
					time.Sleep(25 * time.Millisecond)
					cancel()
				}()
				return stream, nil
			},
		}

		ports, out, errOut := testPorts(tr)
		code := cli.Run(ctx, testConfig(), []string{"thread", "chat", "task-watch", "--watch"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if !stream.closedFlag.Load() {
			t.Fatal("SSE stream was not closed on watch cancel")
		}
		if active := stream.inNext.Load(); active != 0 {
			t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
		}
		text := out.String()
		for _, want := range []string{
			"Thread task-watch: Watch thread",
			"Opening note",
			"[reply] bob: Watching live!",
			"[progress] opencode (chat): streaming — checking files",
		} {
			if !strings.Contains(text, want) {
				t.Fatalf("watch stdout missing %q:\n%s", want, text)
			}
		}
	})

	t.Run("concurrent_sse_events_and_interactive_commands_under_race", func(t *testing.T) {
		var (
			mu         sync.Mutex
			contentVer uint64 = 1
			stream            = newTrackedEventStream()
		)
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-race", Title: "Race test", State: "open",
						ContentVersion: contentVer, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					contentVer++
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: contentVer, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					return api.Result{}, errors.New("unexpected op " + inv.Operation)
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return stream, nil
			},
		}

		pr, pw := io.Pipe()
		ports, out, errOut := testPorts(tr)
		ports.In = pr

		donePump := make(chan struct{})
		go func() {
			defer close(donePump)
			for i := 1; i <= 25; i++ {
				select {
				case <-stream.closed:
					return
				case stream.ch <- api.StreamEvent{
					ID:        fmt.Sprintf("teammate-%d", i),
					Sequence:  uint64(i),
					Type:      "thread.commented",
					At:        now.Add(time.Duration(i) * time.Millisecond),
					SubjectID: "task-race",
					Source:    api.EventSource{Kind: "human", PrincipalID: "teammate"},
					Data:      json.RawMessage(fmt.Sprintf(`{"author":"teammate","body":"async event %d"}`, i)),
				}:
				}
			}
		}()

		go func() {
			defer pw.Close()
			for i := 1; i <= 10; i++ {
				_, _ = fmt.Fprintf(pw, "/note user note %d\n", i)
				_, _ = fmt.Fprintln(pw, "/status")
			}
			_, _ = fmt.Fprintln(pw, "/mode implement")
			_, _ = fmt.Fprintln(pw, "/quit")
		}()

		code := cli.Run(context.Background(), testConfig(), []string{"thread", "chat", "task-race"}, ports)
		<-donePump
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if !stream.closedFlag.Load() {
			t.Fatal("stream not closed")
		}
		if !strings.Contains(out.String(), "mode set to implement") {
			t.Fatalf("stdout missing mode change:\n%s", out.String())
		}
	})
}

func TestTaskPromptAndChatHelp(t *testing.T) {
	cases := []struct {
		argv []string
		want []string
	}{
		{[]string{"thread", "--help"}, []string{"prompt", "chat"}},
		{[]string{"thread", "prompt", "--help"}, []string{"--stdin", "--service", "--mode", "--pipeline", "--repo", "--base-ref", "--session", "--no-watch", "--output"}},
		{[]string{"thread", "chat", "--help"}, []string{"--service", "--mode", "--repo", "--base-ref", "--session", "--watch", "/chat", "@<service>", "/steer", "/pause", "/note", "/mode", "/run", "/status", "/quit"}},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.argv, "_"), func(t *testing.T) {
			ports, out, errOut := testPorts(nil)
			code := cli.Run(context.Background(), cli.Config{}, tc.argv, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("%v exit = %d; stderr=%q", tc.argv, code, errOut.String())
			}
			for _, want := range tc.want {
				if !strings.Contains(out.String(), want) {
					t.Fatalf("%v help missing %q:\n%s", tc.argv, want, out.String())
				}
			}
		})
	}
}

func TestTaskChatContextCancellationLivePipe(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stream := newTrackedEventStream()
	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation != "thread.read" {
				t.Fatalf("unexpected op %s", inv.Operation)
			}
			body, _ := json.Marshal(api.ThreadReadResult{
				ThreadID: "task-cancel-pipe", Title: "Cancel live pipe", State: "open",
				ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		}},
		streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
			return stream, nil
		},
	}

	pr, pw := io.Pipe()
	defer pw.Close()

	ports, _, errOut := testPorts(tr)
	ports.In = pr

	done := make(chan int, 1)
	go func() {
		done <- cli.Run(ctx, testConfig(), []string{"thread", "chat", "task-cancel-pipe"}, ports)
	}()

	// Give the REPL a brief moment to block on scanner.Scan() over the live pipe,
	// then cancel the context WITHOUT closing pw.
	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case code := <-done:
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("task chat hung on ctx cancellation while blocked on live io.Pipe")
	}

	if !stream.closedFlag.Load() {
		t.Fatal("SSE stream was not closed on ctx cancellation")
	}
	if active := stream.inNext.Load(); active != 0 {
		t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
	}
}

func TestTaskPromptPipelineFlagRejectsTurnFlagsAndOmitsMode(t *testing.T) {
	t.Run("rejects_turn_only_flags_when_pipeline_is_set", func(t *testing.T) {
		cases := []struct {
			name string
			argv []string
		}{
			{"mode", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p1", "--mode", "plan", "--no-watch"}},
			{"repo", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p1", "--repo", "shop/web", "--no-watch"}},
			{"repository_alias", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p1", "--repository", "shop/web", "--no-watch"}},
			{"base_ref", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p1", "--base-ref", "refs/heads/main", "--no-watch"}},
			{"session", []string{"thread", "prompt", "task-1", "hi", "--pipeline", "p1", "--session", "fresh", "--no-watch"}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					t.Fatalf("unexpected RPC %s when invalid flag combination passed", inv.Operation)
					return api.Result{}, nil
				}}
				ports, _, errOut := testPorts(tr)
				code := cli.Run(context.Background(), testConfig(), tc.argv, ports)
				if code != cli.ExitUsage {
					t.Fatalf("exit = %d; want %d (stderr=%q)", code, cli.ExitUsage, errOut.String())
				}
				if !strings.Contains(errOut.String(), "cannot be combined with --pipeline") {
					t.Fatalf("stderr = %q; want cannot be combined with --pipeline", errOut.String())
				}
			})
		}
	})

	t.Run("omits_mode_in_json_output_when_pipeline_is_used", func(t *testing.T) {
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-p", Title: "P", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-p1", LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-p", "Run stage", "--pipeline", "pipe-custom", "--no-watch", "--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		var raw map[string]any
		if err := json.Unmarshal(out.Bytes(), &raw); err != nil {
			t.Fatalf("invalid json: %v\nraw=%q", err, out.String())
		}
		if _, hasMode := raw["mode"]; hasMode {
			t.Fatalf("JSON output must omit mode when --pipeline is used, got: %s", out.String())
		}
	})
}

func TestTaskChatRealServerEnvelopesAndTaskReadSync(t *testing.T) {
	now := time.Date(2026, 12, 8, 17, 0, 0, 0, time.UTC)

	var (
		mu          sync.Mutex
		currentExec string
		contentVer  uint64 = 1
		msgs               = []api.ThreadMessage{
			{Author: "human-1", At: now, Body: "Opening message"},
		}
		stream = newTrackedEventStream()
	)

	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			mu.Lock()
			defer mu.Unlock()
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-sync", Title: "Sync thread", State: "open",
					ContentVersion: contentVer, LifecycleVersion: 1,
					CurrentExecution: currentExec, Initiator: "human-1",
					Messages: append([]api.ThreadMessage(nil), msgs...),
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				var req api.ThreadCommentRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				contentVer++
				msgs = append(msgs, api.ThreadMessage{
					Author: "human-1", At: now.Add(time.Second), Body: req.Body,
				})
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: contentVer, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}},
		streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
			return stream, nil
		},
	}

	pr, pw := io.Pipe()
	ports, out, errOut := testPorts(tr)
	ports.In = pr

	done := make(chan int, 1)
	go func() {
		done <- cli.RunWithDeps(context.Background(), testConfig(), []string{
			"thread", "chat", "task-sync",
		}, ports, cli.CommandDeps{ChatSyncInterval: 15 * time.Millisecond})
	}()

	// 1. Local /note must NOT be duplicated when periodic sync sees it in thread.read.
	_, _ = fmt.Fprintln(pw, "/note My local note")
	time.Sleep(35 * time.Millisecond)

	// 2. Teammate comments via real EditUnit (which emits NO SSE event).
	mu.Lock()
	contentVer++
	msgs = append(msgs, api.ThreadMessage{
		Author: "teammate-alice", At: now.Add(2 * time.Second), Body: "I am taking a look!",
	})
	mu.Unlock()
	time.Sleep(45 * time.Millisecond)

	// 3. External execution starts on this task with real Kodema SSE envelopes
	// (SubjectID = execID, Data = nil or without thread_id).
	mu.Lock()
	currentExec = "exec-ext-9"
	mu.Unlock()

	stream.ch <- api.StreamEvent{
		ID: "re-1", Sequence: 1, Type: "execution.queued",
		At: now.Add(3 * time.Second), SubjectID: "exec-ext-9",
	}
	stream.ch <- api.StreamEvent{
		ID: "re-2", Sequence: 2, Type: "execution.started",
		At: now.Add(4 * time.Second), SubjectID: "exec-ext-9",
		Data: json.RawMessage(`{"execution_id":"exec-ext-9","previous_state":"queued","state":"running","version":2}`),
	}
	stream.ch <- api.StreamEvent{
		ID: "re-3", Sequence: 3, Type: "action.requested",
		At: now.Add(5 * time.Second), SubjectID: "exec-ext-9",
	}
	mu.Lock()
	contentVer++
	msgs = append(msgs, api.ThreadMessage{
		Author: "opencode-shop", At: now.Add(6 * time.Second), Body: "External turn finished cleanly.",
	})
	mu.Unlock()
	stream.ch <- api.StreamEvent{
		ID: "re-4", Sequence: 4, Type: "execution.succeeded",
		At: now.Add(7 * time.Second), SubjectID: "exec-ext-9",
		Data: json.RawMessage(`{"execution_id":"exec-ext-9","previous_state":"running","state":"succeeded","version":3}`),
	}

	time.Sleep(50 * time.Millisecond)
	_, _ = fmt.Fprintln(pw, "/quit")
	_ = pw.Close()

	select {
	case code := <-done:
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("task chat sync test timed out")
	}

	stdout := out.String()
	for _, want := range []string{
		"I am taking a look!",
		"[execution] exec-ext-9 queued",
		"[execution] exec-ext-9 started",
		"[action] requested exec-ext-9",
		"[execution] exec-ext-9 succeeded",
		"External turn finished cleanly.",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	if strings.Count(stdout, "I am taking a look!") != 1 {
		t.Fatalf("teammate message duplicated:\n%s", stdout)
	}
	if strings.Count(stdout, "External turn finished cleanly.") != 1 {
		t.Fatalf("external reply duplicated:\n%s", stdout)
	}
	if strings.Contains(stdout, "My local note") {
		t.Fatalf("locally posted /note should not be re-printed by sync:\n%s", stdout)
	}
}

type trackedThreadStream struct {
	ch         chan client.ThreadStreamEvent
	closed     chan struct{}
	once       sync.Once
	closedFlag atomic.Bool
	inNext     atomic.Int32
}

func newTrackedThreadStream(events ...client.ThreadStreamEvent) *trackedThreadStream {
	ch := make(chan client.ThreadStreamEvent, len(events)+16)
	for _, e := range events {
		ch <- e
	}
	return &trackedThreadStream{
		ch:     ch,
		closed: make(chan struct{}),
	}
}

func (s *trackedThreadStream) Next(ctx context.Context) (client.ThreadStreamEvent, error) {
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

func (s *trackedThreadStream) Close() error {
	s.closedFlag.Store(true)
	s.once.Do(func() { close(s.closed) })
	return nil
}

type threadScriptedTransport struct {
	*streamingScriptedTransport
	mu        sync.Mutex
	published []client.ThreadPublishOptions
	streamReq []client.ThreadStreamRequest
	publishFn func(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error)
	threadFn  func(ctx context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error)
	seq       uint64
}

var _ client.ThreadClient = (*threadScriptedTransport)(nil)

func (t *threadScriptedTransport) PublishThreadFrame(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	t.mu.Lock()
	t.published = append(t.published, opts)
	fn := t.publishFn
	var nextSeq uint64
	if !opts.Ephemeral {
		t.seq++
		nextSeq = t.seq
	}
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, opts)
	}
	return api.ThreadPublishResult{
		ID:  opts.Request.ID,
		Seq: nextSeq,
		TS:  time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC),
	}, nil
}

func (t *threadScriptedTransport) StreamThread(ctx context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
	t.mu.Lock()
	t.streamReq = append(t.streamReq, req)
	fn := t.threadFn
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return nil, io.EOF
}

func (t *threadScriptedTransport) snapshotPublished() []client.ThreadPublishOptions {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]client.ThreadPublishOptions, len(t.published))
	copy(out, t.published)
	return out
}

func TestTaskChatLiveThreadRoomRenderingAndSettledReadOnly(t *testing.T) {
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	eventStream := newTrackedEventStream()
	threadStream := newTrackedThreadStream()

	var rpcOps []string
	var rpcMu sync.Mutex

	tr := &threadScriptedTransport{
		streamingScriptedTransport: &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				rpcMu.Lock()
				rpcOps = append(rpcOps, inv.Operation)
				rpcMu.Unlock()
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-room-1", Title: "Live room", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.list":
					body, _ := json.Marshal(api.TurnListResult{Turns: []api.TurnView{}})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}
				t.Errorf("unexpected RPC %s after settled read-only", inv.Operation)
				return api.Result{}, errors.New("unexpected RPC: " + inv.Operation)
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return eventStream, nil
			},
		},
		threadFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
			if req.ProjectID != "shop" || req.ThreadID != "task-room-1" || req.AfterSeq != 0 || !req.IncludeLive {
				t.Fatalf("unexpected thread stream req = %+v", req)
			}
			return threadStream, nil
		},
	}

	pr, pw := io.Pipe()
	ports, out, errOut := testPorts(tr)
	ports.In = pr

	done := make(chan int, 1)
	go func() {
		done <- cli.Run(context.Background(), testConfig(), []string{
			"thread", "chat", "task-room-1", "--service", "opencode-shop",
		}, ports)
	}()

	// Stream durable room frames, ephemeral deltas, presence, overflow, and settled.
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-1", Seq: 1, TS: now, Kind: api.ThreadKindChat,
			Author: "human/alice", Body: "Let's align on retry jitter.",
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-2", Seq: 2, TS: now.Add(time.Second), Kind: api.ThreadKindPrompt,
			Author: "human/bob", Mentions: []string{"service/opencode-shop"}, Body: "Implement jittered backoff",
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type:     api.ThreadSSEEventCaughtUp,
		CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 2},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventLive,
		Live: &api.ThreadLiveFrame{
			TS: now.Add(2 * time.Second), Kind: api.ThreadLiveKindPresence,
			Author: "service/opencode-shop", Meta: map[string]string{"status": "running", "mode": "implement"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventLive,
		Live: &api.ThreadLiveFrame{
			TS: now.Add(3 * time.Second), Kind: api.ThreadLiveKindDelta,
			Author: "service/opencode-shop", Body: "Editing ",
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventLive,
		Live: &api.ThreadLiveFrame{
			TS: now.Add(4 * time.Second), Kind: api.ThreadLiveKindDelta,
			Author: "service/opencode-shop", Body: "retry.go...",
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type:     api.ThreadSSEEventLiveOverflow,
		Overflow: &api.ThreadLiveOverflowEvent{Dropped: 4},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-3", Seq: 3, TS: now.Add(5 * time.Second), Kind: api.ThreadKindDiff,
			Author: "service/opencode-shop", Body: "Updated refs/heads/work/task-room-1 (deadbeef1234): 2 files changed (+40/-5)",
			Refs: []string{"commit://deadbeef1234"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-4", Seq: 4, TS: now.Add(6 * time.Second), Kind: api.ThreadKindCI,
			Author: "service/ci", Body: "go test passed", Meta: map[string]string{"status": "passed"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-4b", Seq: 5, TS: now.Add(6500 * time.Millisecond), Kind: api.ThreadKindCI,
			Author: "service/ci", Body: "lint failed", Meta: map[string]string{"state": "failed"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-5", Seq: 6, TS: now.Add(7 * time.Second), Kind: api.ThreadKindDecision,
			Author: "human/reviewer", Body: "Approved merge to main", Meta: map[string]string{"decision": "pass"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-5b", Seq: 7, TS: now.Add(7200 * time.Millisecond), Kind: api.ThreadKindDecision,
			Author: "human/security", Body: "Security review cleared", Meta: map[string]string{"verdict": "approved"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-5c", Seq: 8, TS: now.Add(7500 * time.Millisecond), Kind: api.ThreadKindDecision,
			Author: "human/release", Body: "Rollback requested", Meta: map[string]string{"outcome": "rejected"},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventFrame,
		Frame: &api.ThreadFrame{
			ID: "f-6", Seq: 9, TS: now.Add(8 * time.Second), Kind: api.ThreadKindAgent,
			Author: "service/opencode-shop", Body: "Completed jittered backoff implementation.",
			Refs: []string{"kv://sha256:" + strings.Repeat("a", 64)},
		},
	}
	threadStream.ch <- client.ThreadStreamEvent{
		Type: api.ThreadSSEEventSettled,
		Settled: &api.ThreadSettledEvent{
			State:      "done",
			ArchiveRef: "thread-archive:kv://sha256:" + strings.Repeat("b", 64),
			LastSeq:    9,
		},
	}

	// Give background listener a brief moment to process settled event.
	time.Sleep(40 * time.Millisecond)

	// Any send attempt after settled must be rejected in read-only mode without publishing or starting turns.
	_, _ = fmt.Fprintln(pw, "/chat should be rejected")
	_, _ = fmt.Fprintln(pw, "plain prompt should be rejected")
	_, _ = fmt.Fprintln(pw, "/status")
	_, _ = fmt.Fprintln(pw, "/quit")
	_ = pw.Close()

	select {
	case code := <-done:
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("task chat live room test timed out")
	}

	if !threadStream.closedFlag.Load() || !eventStream.closedFlag.Load() {
		t.Fatalf("streams not closed: thread=%v event=%v", threadStream.closedFlag.Load(), eventStream.closedFlag.Load())
	}
	if threadStream.inNext.Load() != 0 || eventStream.inNext.Load() != 0 {
		t.Fatalf("leaked stream reader goroutines: thread=%d event=%d", threadStream.inNext.Load(), eventStream.inNext.Load())
	}

	stdout := out.String()
	for _, want := range []string{
		"[chat] human/alice: Let's align on retry jitter.",
		"[prompt] human/bob -> service/opencode-shop: Implement jittered backoff",
		"[presence] service/opencode-shop: running (implement)",
		"[delta] service/opencode-shop: Editing retry.go...",
		"4 ephemeral live frames dropped",
		"[diff] service/opencode-shop: Updated refs/heads/work/task-room-1 (deadbeef1234): 2 files changed (+40/-5) (commit://deadbeef1234)",
		"[ci/passed] service/ci: go test passed",
		"[ci/failed] service/ci: lint failed",
		"[decision/pass] human/reviewer: Approved merge to main",
		"[decision/approved] human/security: Security review cleared",
		"[decision/rejected] human/release: Rollback requested",
		"[agent] service/opencode-shop: Completed jittered backoff implementation.",
		"[thread] settled (read-only; state=done, archive=thread-archive:kv://sha256:",
		"thread\tsettled (read-only; archive=thread-archive:kv://sha256:",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}

	stderr := errOut.String()
	if strings.Count(stderr, "thread is settled (read-only)") != 2 {
		t.Fatalf("expected 2 settled read-only refusals on stderr; got:\n%s", stderr)
	}

	// Verify no durable thread frames were published after settled.
	for _, pub := range tr.snapshotPublished() {
		if !pub.Ephemeral {
			t.Fatalf("unexpected durable publish after settled: %+v", pub)
		}
	}
}

type syncNotifyWriter struct {
	mu      sync.Mutex
	buf     strings.Builder
	updated chan struct{}
}

func newSyncNotifyWriter() *syncNotifyWriter {
	return &syncNotifyWriter{updated: make(chan struct{}, 1)}
}

func (w *syncNotifyWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.buf.Write(p)
	w.mu.Unlock()
	select {
	case w.updated <- struct{}{}:
	default:
	}
	return n, err
}

func (w *syncNotifyWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *syncNotifyWriter) waitFor(t *testing.T, substr string, timeout time.Duration) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if strings.Contains(w.String(), substr) {
			return
		}
		select {
		case <-w.updated:
		case <-deadline.C:
			t.Fatalf("timed out waiting for %q in output:\n%s", substr, w.String())
		}
	}
}

func TestThreadPromptDisposableTurnSingleSendNoSyntheticPipeline(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

	t.Run("sends_once_via_frames_and_watches_turn_without_pipeline_apply_or_start", func(t *testing.T) {
		var turnReads atomic.Int32
		tr := &threadScriptedTransport{
			streamingScriptedTransport: &streamingScriptedTransport{
				scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					switch inv.Operation {
					case "thread.read":
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "thr-1", Title: "Fix CI", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice",
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "service.list":
						body, _ := json.Marshal(api.ServiceListResult{
							Services: []api.ServiceSummaryView{
								{ServiceID: "git-svc", State: "enabled", Roles: []string{}, Version: 1},
								{ServiceID: "coder", State: "enabled", Roles: []string{}, Capabilities: []string{api.ServiceCapabilityAgent}, Version: 1},
							},
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "turn.read":
						st := api.TurnStateRunning
						if turnReads.Add(1) >= 2 {
							st = api.TurnStateDone
						}
						body, _ := json.Marshal(api.TurnReadResult{
							Turn: api.TurnView{
								TurnID: "turn-42", ThreadID: "thr-1", ServiceID: "coder",
								InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
								Mode: "chat", SessionPolicy: "reuse", State: st,
								Version: 2, Attempt: 1, Deadline: now.Add(30 * time.Minute),
								ReplyFrameID: "turn-reply:turn-42", InputConfirmed: true,
								CreatedAt: now, UpdatedAt: now,
							},
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "pipeline.apply", "thread.start", "thread.comment":
						t.Errorf("unexpected legacy synthetic wake operation %q", inv.Operation)
						return api.Result{}, errors.New("unexpected synthetic wake op")
					default:
						t.Errorf("unexpected RPC %s", inv.Operation)
						return api.Result{}, errors.New("unexpected")
					}
				}},
			},
			publishFn: func(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
				if opts.Request.Kind != api.ThreadKindPrompt || len(opts.Request.Mentions) != 1 || opts.Request.Mentions[0] != "service/coder" {
					t.Errorf("unexpected frame publish: %+v", opts.Request)
				}
				return api.ThreadPublishResult{
					ID: opts.Request.ID, Seq: 1, TS: now, DeliveryStatus: api.ThreadDeliveryStatusDelivered,
					Turns: []api.ThreadTurnOutcome{{ServiceID: "coder", TurnID: "turn-42", Status: api.ThreadTurnStatusQueued}},
				}, nil
			},
		}

		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(),
			[]string{"thread", "prompt", "thr-1", "Why did CI fail?"},
			ports,
		)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q stdout=%q", code, errOut.String(), out.String())
		}
		if len(tr.snapshotPublished()) != 1 {
			t.Fatalf("published frames = %d; want 1", len(tr.snapshotPublished()))
		}
		if !strings.Contains(out.String(), "turn-42") || !strings.Contains(out.String(), "done") {
			t.Fatalf("stdout = %q; want turn-42 done", out.String())
		}
	})

	t.Run("rejects_implement_mode_without_pipeline", func(t *testing.T) {
		tr := &threadScriptedTransport{
			streamingScriptedTransport: &streamingScriptedTransport{
				scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					if inv.Operation == "thread.read" {
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "thr-1", Title: "Fix CI", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice",
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					}
					t.Errorf("unexpected RPC %s", inv.Operation)
					return api.Result{}, errors.New("unexpected")
				}},
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(),
			[]string{"thread", "prompt", "thr-1", "--mode", "implement", "Fix it"},
			ports,
		)
		if code != cli.ExitFailure || !strings.Contains(errOut.String(), "--pipeline") {
			t.Fatalf("implement without pipeline = (code=%d, err=%q, out=%q); want failure mentioning --pipeline", code, errOut.String(), out.String())
		}
	})
}

func TestThreadChatDisposableTurnsAndTargetedControl(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

	var (
		mu           sync.Mutex
		controlCalls []api.TurnControlRequest
	)
	eventStream := newTrackedEventStream()
	threadStream := newTrackedThreadStream(
		client.ThreadStreamEvent{Type: api.ThreadSSEEventCaughtUp, CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 0}},
	)
	tr := &threadScriptedTransport{
		streamingScriptedTransport: &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "thr-chat-1", Title: "Live Chat", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.list":
					body, _ := json.Marshal(api.TurnListResult{
						Turns: []api.TurnView{{
							TurnID: "turn-9", ThreadID: "thr-chat-1", ServiceID: "coder",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
							Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateRunning,
							Version: 2, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							InputConfirmed: true, CreatedAt: now, UpdatedAt: now,
						}},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.control":
					var req api.TurnControlRequest
					if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
						t.Fatalf("decode turn.control: %v", err)
					}
					mu.Lock()
					controlCalls = append(controlCalls, req)
					mu.Unlock()
					nextState := api.TurnStateRunning
					if req.Intent == "pause" {
						nextState = api.TurnStateCancelled
					}
					body, _ := json.Marshal(api.TurnControlResult{
						Turn: api.TurnView{
							TurnID: req.TurnID, ThreadID: "thr-chat-1", ServiceID: "coder",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
							Mode: "chat", SessionPolicy: "reuse", State: nextState,
							Version: 3, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							InputConfirmed: true, CreatedAt: now, UpdatedAt: now,
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply", "thread.start":
					t.Errorf("chat unexpectedly invoked synthetic %s", inv.Operation)
					return api.Result{}, errors.New("unexpected")
				default:
					t.Errorf("unexpected RPC %s", inv.Operation)
					return api.Result{}, errors.New("unexpected")
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return eventStream, nil
			},
		},
		threadFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
			return threadStream, nil
		},
		publishFn: func(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
			if opts.Ephemeral {
				return api.ThreadPublishResult{TS: now}, nil
			}
			// Must NEVER stamp untrusted meta.intent!
			if _, hasIntent := opts.Request.Meta["intent"]; hasIntent {
				t.Errorf("CLI published forbidden meta.intent on room frame: %+v", opts.Request)
			}
			return api.ThreadPublishResult{
				ID: opts.Request.ID, Seq: 1, TS: now, DeliveryStatus: api.ThreadDeliveryStatusDelivered,
				Turns: []api.ThreadTurnOutcome{{ServiceID: "coder", TurnID: "turn-9", Status: api.ThreadTurnStatusQueued}},
			}, nil
		},
	}

	ports, out, errOut := testPorts(tr)
	ports.In = strings.NewReader("@coder check CI\n@coder follow-up while running\n/steer focus on auth tests\n/pause hold off\n/quit\n")
	code := cli.Run(context.Background(), testConfig(),
		[]string{"thread", "chat", "thr-chat-1", "--service", "coder"},
		ports,
	)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q stdout=%q", code, errOut.String(), out.String())
	}

	// Both prompts must have been sent without a local busy gate blocking the follow-up!
	var durableCount int
	for _, pub := range tr.snapshotPublished() {
		if !pub.Ephemeral {
			durableCount++
		}
	}
	if durableCount != 2 {
		t.Fatalf("durable prompt publishes = %d; want 2 (no local busy gate blocking follow-up)", durableCount)
	}

	// /steer and /pause must have used explicit targeted turn.control RPCs!
	mu.Lock()
	defer mu.Unlock()
	if len(controlCalls) != 2 || controlCalls[0].Intent != "steer" || controlCalls[0].TurnID != "turn-9" ||
		controlCalls[1].Intent != "pause" || controlCalls[1].TurnID != "turn-9" {
		t.Fatalf("turn.control calls = %+v; want [steer turn-9, pause turn-9]", controlCalls)
	}
}

func TestThreadPromptReturnsActualAnswersDelayedDeliveryAndRefusedOutcomes(t *testing.T) {
	now := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)

	t.Run("fetches_delayed_reply_frame_body_and_reports_refused_targets", func(t *testing.T) {
		var streamPass atomic.Int32
		tr := &threadScriptedTransport{
			streamingScriptedTransport: &streamingScriptedTransport{
				scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					switch inv.Operation {
					case "thread.read":
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "thr-ans-1", Title: "Prompt answers", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice",
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "turn.read":
						body, _ := json.Marshal(api.TurnReadResult{
							Turn: api.TurnView{
								TurnID: "turn-ans-1", ThreadID: "thr-ans-1", ServiceID: "coder",
								InvokedBy: "alice", FrameID: "frm-prompt", AdmissionSeq: 1,
								Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateDone,
								Version: 3, Attempt: 1, Deadline: now.Add(30 * time.Minute),
								ReplyFrameID: "turn-reply:turn-ans-1", InputConfirmed: true,
								CreatedAt: now, UpdatedAt: now,
							},
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					default:
						t.Errorf("unexpected RPC %s", inv.Operation)
						return api.Result{}, errors.New("unexpected")
					}
				}},
			},
			publishFn: func(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
				if len(opts.Request.Mentions) != 2 || opts.Request.Mentions[0] != "service/coder" || opts.Request.Mentions[1] != "service/git-svc" {
					t.Errorf("mentions = %v; want [service/coder service/git-svc]", opts.Request.Mentions)
				}
				return api.ThreadPublishResult{
					ID: opts.Request.ID, Seq: 1, TS: now, DeliveryStatus: api.ThreadDeliveryStatusDelivered,
					Turns: []api.ThreadTurnOutcome{
						{ServiceID: "coder", TurnID: "turn-ans-1", Status: api.ThreadTurnStatusQueued},
						{ServiceID: "git-svc", Status: api.ThreadTurnStatusDenied, Reason: "service lacks agent capability"},
					},
				}, nil
			},
			threadFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
				if req.IncludeLive {
					t.Errorf("expected IncludeLive=false for reply fetch")
				}
				pass := streamPass.Add(1)
				if pass == 1 {
					// Simulate delayed delivery: caught_up arrives before the reply frame lands.
					return newTrackedThreadStream(
						client.ThreadStreamEvent{Type: api.ThreadSSEEventCaughtUp, CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1}},
					), nil
				}
				// Pass 2 resumes after seq 1 and yields the committed reply frame.
				if req.AfterSeq != 1 {
					t.Errorf("pass 2 AfterSeq = %d; want 1", req.AfterSeq)
				}
				return newTrackedThreadStream(
					client.ThreadStreamEvent{
						Type: api.ThreadSSEEventFrame,
						Frame: &api.ThreadFrame{
							ID: "turn-reply:turn-ans-1", Seq: 2, TS: now.Add(time.Second),
							Kind: api.ThreadKindAgent, Author: "service/coder",
							Body: "The failure was caused by a stale lockfile.",
							Meta: map[string]string{"turn_id": "turn-ans-1"},
						},
					},
					client.ThreadStreamEvent{Type: api.ThreadSSEEventCaughtUp, CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 2}},
				), nil
			},
		}

		// JSON mode: includes answer text, all outcomes, refused targets, and exits non-zero because git-svc was refused.
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(),
			[]string{"thread", "prompt", "thr-ans-1", "--output", "json", "@coder @git-svc Why did CI fail?"},
			ports,
		)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want ExitFailure when one target refused (stderr=%q stdout=%q)", code, errOut.String(), out.String())
		}
		var payload struct {
			DeliveryStatus string                  `json:"delivery_status"`
			Outcomes       []api.ThreadTurnOutcome `json:"outcomes"`
			Refused        []api.ThreadTurnOutcome `json:"refused"`
			Answers        []struct {
				TurnID string `json:"turn_id"`
				Body   string `json:"body"`
			} `json:"answers"`
		}
		if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
			t.Fatalf("decode json %q: %v", out.String(), err)
		}
		if len(payload.Outcomes) != 2 || len(payload.Refused) != 1 || payload.Refused[0].ServiceID != "git-svc" {
			t.Fatalf("unexpected outcomes/refused: %+v", payload)
		}
		if len(payload.Answers) != 1 || !strings.Contains(payload.Answers[0].Body, "stale lockfile") {
			t.Fatalf("answers = %+v; want reply body", payload.Answers)
		}
	})
}

func TestThreadChatGroupedMentionsTargetedCancelAmbiguityAndReconnect(t *testing.T) {
	now := time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		controlCalls   []api.TurnControlRequest
		cancelCalls    []api.TurnCancelRequest
		turnListReqs   []api.TurnListRequest
		streamAttempts int
	)

	eventStream := newTrackedEventStream()
	firstThreadStream := newTrackedThreadStream(
		client.ThreadStreamEvent{
			Type: api.ThreadSSEEventFrame,
			Frame: &api.ThreadFrame{
				ID: "f-1", Seq: 1, TS: now, Kind: api.ThreadKindChat,
				Author: "human/bob", Body: "Initial note",
			},
		},
		client.ThreadStreamEvent{Type: api.ThreadSSEEventCaughtUp, CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1}},
	)
	secondThreadStream := newTrackedThreadStream(
		client.ThreadStreamEvent{
			Type: api.ThreadSSEEventFrame,
			Frame: &api.ThreadFrame{
				ID: "f-2", Seq: 2, TS: now.Add(time.Second), Kind: api.ThreadKindAgent,
				Author: "service/reviewer", Body: "Recovered after reconnect!",
			},
		},
		client.ThreadStreamEvent{Type: api.ThreadSSEEventCaughtUp, CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 2}},
	)
	reconnectedCh := make(chan struct{}, 1)

	tr := &threadScriptedTransport{
		streamingScriptedTransport: &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "thr-multi-1", Title: "Multiplayer", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.list":
					var req api.TurnListRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					mu.Lock()
					turnListReqs = append(turnListReqs, req)
					attempt := streamAttempts
					mu.Unlock()
					turns := []api.TurnView{
						{
							TurnID: "turn-1", ThreadID: "thr-multi-1", ServiceID: "coder",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
							Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateRunning,
							Version: 2, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							CreatedAt: now, UpdatedAt: now,
						},
					}
					if attempt >= 2 {
						turns = append(turns, api.TurnView{
							TurnID: "turn-2", ThreadID: "thr-multi-1", ServiceID: "reviewer",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 2,
							Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateDone,
							Version: 3, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							CreatedAt: now, UpdatedAt: now,
						})
					}
					body, _ := json.Marshal(api.TurnListResult{Turns: turns})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.control":
					var req api.TurnControlRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					mu.Lock()
					controlCalls = append(controlCalls, req)
					mu.Unlock()
					body, _ := json.Marshal(api.TurnControlResult{
						Turn: api.TurnView{
							TurnID: req.TurnID, ThreadID: "thr-multi-1", ServiceID: "coder",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
							Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateRunning,
							Version: 3, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							CreatedAt: now, UpdatedAt: now,
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "turn.cancel":
					var req api.TurnCancelRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					mu.Lock()
					cancelCalls = append(cancelCalls, req)
					mu.Unlock()
					body, _ := json.Marshal(api.TurnCancelResult{
						Turn: api.TurnView{
							TurnID: req.TurnID, ThreadID: "thr-multi-1", ServiceID: "coder",
							InvokedBy: "alice", FrameID: "frm-1", AdmissionSeq: 1,
							Mode: "chat", SessionPolicy: "reuse", State: api.TurnStateCancelled,
							Version: 3, Attempt: 1, Deadline: now.Add(30 * time.Minute),
							CreatedAt: now, UpdatedAt: now,
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Errorf("unexpected RPC %s", inv.Operation)
					return api.Result{}, errors.New("unexpected")
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return eventStream, nil
			},
		},
		threadFn: func(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
			mu.Lock()
			streamAttempts++
			attempt := streamAttempts
			mu.Unlock()
			if attempt == 1 {
				return firstThreadStream, nil
			}
			if req.AfterSeq != 1 {
				t.Errorf("reconnect AfterSeq = %d; want 1", req.AfterSeq)
			}
			select {
			case reconnectedCh <- struct{}{}:
			default:
			}
			return secondThreadStream, nil
		},
		publishFn: func(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
			if opts.Ephemeral {
				return api.ThreadPublishResult{TS: now}, nil
			}
			return api.ThreadPublishResult{
				ID: opts.Request.ID, Seq: 3, TS: now, DeliveryStatus: api.ThreadDeliveryStatusPending,
				Turns: []api.ThreadTurnOutcome{
					{ServiceID: "coder", TurnID: "turn-1", Status: api.ThreadTurnStatusQueued},
					{ServiceID: "reviewer", Status: api.ThreadTurnStatusQueueFull, Reason: "queue full"},
				},
			}, nil
		},
	}

	pr, pw := io.Pipe()
	ports, out, errOut := testPorts(tr)
	ports.In = pr

	done := make(chan int, 1)
	go func() {
		done <- cli.Run(context.Background(), testConfig(), []string{
			"thread", "chat", "thr-multi-1", "--mode", "plan", "--session", "fresh",
		}, ports)
	}()

	// Wait briefly for initial stream seq=1, then close firstThreadStream to trigger reconnect!
	time.Sleep(40 * time.Millisecond)
	close(firstThreadStream.ch)

	select {
	case <-reconnectedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for threadPump reconnect")
	}
	time.Sleep(40 * time.Millisecond)

	// Grouped mentions, /chat with mentions, ambiguous /steer & /pause, and targeted /cancel.
	_, _ = fmt.Fprintln(pw, "@coder @reviewer inspect the race")
	_, _ = fmt.Fprintln(pw, "/chat @coder @reviewer hello")
	_, _ = fmt.Fprintln(pw, "/steer @coder @reviewer ambiguous")
	_, _ = fmt.Fprintln(pw, "/pause @coder @reviewer")
	_, _ = fmt.Fprintln(pw, "/cancel turn-1 stop just this one")
	_, _ = fmt.Fprintln(pw, "/quit")
	_ = pw.Close()

	select {
	case code := <-done:
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q stdout=%q", code, errOut.String(), out.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("thread chat test timed out")
	}

	// Verify grouped leading mention sent ONE prompt frame with BOTH mentions + mode/session/id.
	var durable []client.ThreadPublishOptions
	for _, pub := range tr.snapshotPublished() {
		if !pub.Ephemeral {
			durable = append(durable, pub)
		}
	}
	if len(durable) != 2 {
		t.Fatalf("durable publishes = %d; want 2 (@coder @reviewer + /chat)", len(durable))
	}
	firstPub := durable[0].Request
	if firstPub.Kind != api.ThreadKindPrompt || firstPub.ID == "" ||
		len(firstPub.Mentions) != 2 || firstPub.Mentions[0] != "service/coder" || firstPub.Mentions[1] != "service/reviewer" ||
		firstPub.Meta["mode"] != "plan" || firstPub.Meta["session"] != "fresh" {
		t.Fatalf("grouped mention publish = %+v", firstPub)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(controlCalls) != 0 {
		t.Fatalf("ambiguous /steer and /pause must not call turn.control; got %+v", controlCalls)
	}
	if len(cancelCalls) != 1 || cancelCalls[0].TurnID != "turn-1" {
		t.Fatalf("cancelCalls = %+v; want [turn-1]", cancelCalls)
	}
	// turn.list on connect + reconnect must query ActiveOnly=false.
	hasAllTurnsQuery := false
	for _, req := range turnListReqs {
		if !req.ActiveOnly {
			hasAllTurnsQuery = true
		}
	}
	if !hasAllTurnsQuery {
		t.Fatalf("expected turn.list with ActiveOnly=false on connect/reconnect; got %+v", turnListReqs)
	}
	stdout := out.String()
	for _, want := range []string{
		"Recovered after reconnect!",
		"[turn] turn-2 (service/reviewer): done",
		"delivery=pending",
		"turn queued (turn=turn-1 service=coder mode=plan)",
		"cancelled turn turn-1",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	stderr := errOut.String()
	for _, want := range []string{
		"service/reviewer: queue_full (queue full)",
		"multiple services mentioned",
	} {
		if !strings.Contains(stderr, want) {
			t.Fatalf("stderr missing %q:\n%s", want, stderr)
		}
	}
}
