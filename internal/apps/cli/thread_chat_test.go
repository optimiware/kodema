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
	"github.com/optimiware/kodema/internal/fault"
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

func TestTaskPromptExplicitServiceAndLiveTailing(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

	t.Run("text_output_streams_progress_and_displays_response_and_outputs", func(t *testing.T) {
		var (
			mu         sync.Mutex
			readCount  int
			applyReq   api.PipelineApplyRequest
			applyKey   string
			startReq   api.ThreadStartRequest
			commentReq api.ThreadCommentRequest
			commentVer uint64
			stream            = newTrackedEventStream()
			taskMsgs          = []api.ThreadMessage{{Author: "human-1", At: now, Body: "Initial context"}}
			contentVer uint64 = 1
			lifecycleV uint64 = 1
		)

		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "thread.read":
					readCount++
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID:         "task-42",
						Title:            "Implement checkout retry",
						State:            "open",
						ContentVersion:   contentVer,
						LifecycleVersion: lifecycleV,
						Initiator:        "human-1",
						Messages:         append([]api.ThreadMessage(nil), taskMsgs...),
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					_ = json.Unmarshal(inv.Request.Input, &commentReq)
					if inv.Request.ExpectedVersion != nil {
						commentVer = *inv.Request.ExpectedVersion
					}
					contentVer++
					taskMsgs = append(taskMsgs, api.ThreadMessage{
						Author: "human-1",
						At:     now.Add(time.Second),
						Body:   commentReq.Body,
					})
					body, _ := json.Marshal(api.ThreadCommentResult{
						ContentVersion:   contentVer,
						LifecycleVersion: lifecycleV,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					_ = json.Unmarshal(inv.Request.Input, &applyReq)
					applyKey = inv.Request.IdempotencyKey
					body, _ := json.Marshal(api.PipelineApplyResult{
						PipelineID: "pipe-turn-opencode",
						Version:    1,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					_ = json.Unmarshal(inv.Request.Input, &startReq)
					lifecycleV++
					// Simulate agent turn progress and reply asynchronously.
					taskMsgs = append(taskMsgs, api.ThreadMessage{
						Author: "opencode-shop",
						At:     now.Add(3 * time.Second),
						Body:   "Implemented exponential backoff in checkout.go and pushed to work/task-42.",
					})
					contentVer++
					go func() {
						// Unrelated event for another task must be ignored.
						stream.ch <- api.StreamEvent{
							ID: "evt-other", Sequence: 1, Type: "observation.custom",
							At: now, SubjectID: "exec-other",
							Data: json.RawMessage(`{"thread_id":"task-999","service":"other","phase":"ignored"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-1", Sequence: 2, Type: "action.requested",
							At: now.Add(time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","action_name":"turn","assignment":"service/opencode-shop"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-2", Sequence: 3, Type: "observation.custom",
							At: now.Add(2 * time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","thread_id":"task-42","service":"opencode-shop","mode":"implement","phase":"running","detail":"editing checkout.go"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-3", Sequence: 4, Type: "thread.reply",
							At: now.Add(3 * time.Second), SubjectID: "task-42",
							Source: api.EventSource{Kind: "human", PrincipalID: "teammate-2"},
							Data:   json.RawMessage(`{"answer":"Looks great so far!"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-4", Sequence: 5, Type: "execution.succeeded",
							At: now.Add(4 * time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","thread_id":"task-42"}`),
						}
					}()
					body, _ := json.Marshal(api.ThreadStartResult{
						ExecutionID:      "exec-101",
						LifecycleVersion: lifecycleV,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-101",
						ThreadID:    "task-42",
						State:       "succeeded",
						Version:     3,
						Actions: []api.ExecutionAction{
							{
								ActionID: "act-1",
								Name:     "turn",
								Kind:     "request",
								State:    "succeeded",
								Version:  2,
								Outputs: map[string]string{
									"branch":    "refs/heads/work/task-42",
									"candidate": "deadbeef1234",
								},
							},
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Fatalf("unexpected operation %s", inv.Operation)
					return api.Result{}, nil
				}
			}},
			streamFn: func(_ context.Context, req client.EventStreamRequest) (client.EventStream, error) {
				if req.ProjectID != "shop" {
					t.Fatalf("stream project = %q; want shop", req.ProjectID)
				}
				return stream, nil
			},
		}

		ports, out, errOut := testPorts(tr)
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-42", "Add retry backoff",
			"--service", "opencode-shop",
			"--mode", "implement",
			"--repo", "shop/web",
			"--base-ref", "refs/heads/main",
			"--session", "reuse",
			"--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q\nstdout=%q", code, errOut.String(), out.String())
		}

		// Verify SSE stream was closed cleanly with zero goroutines still in Next().
		if !stream.closedFlag.Load() {
			t.Fatal("SSE event stream was not closed on return")
		}
		if active := stream.inNext.Load(); active != 0 {
			t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
		}

		// Verify comment payload and optimistic version.
		if commentReq.ThreadID != "task-42" || commentReq.Body != "Add retry backoff" || commentVer != 1 {
			t.Fatalf("comment = (%+v, ver=%d)", commentReq, commentVer)
		}

		// Verify deterministic single-turn pipeline.apply payload.
		if applyReq.ProjectID != "shop" || applyReq.Name != "_kodema-turn-opencode-shop" {
			t.Fatalf("pipeline.apply req = project:%q name:%q", applyReq.ProjectID, applyReq.Name)
		}
		if applyKey == "" {
			t.Fatal("pipeline.apply idempotency key is empty")
		}
		yamlStr := string(applyReq.YAML)
		for _, want := range []string{
			"completes_thread: false",
			"request: service/opencode-shop",
			"from: inputs.mode",
			"from: inputs.repository",
			"from: inputs.base_ref",
			"from: inputs.session",
		} {
			if !strings.Contains(yamlStr, want) {
				t.Fatalf("generated pipeline YAML missing %q:\n%s", want, yamlStr)
			}
		}

		// Verify thread.start inputs and completes_thread=false.
		if startReq.PipelineID != "pipe-turn-opencode" {
			t.Fatalf("start pipeline_id = %q; want pipe-turn-opencode", startReq.PipelineID)
		}
		if startReq.CompletesThread == nil || *startReq.CompletesThread {
			t.Fatalf("start completes_thread = %v; want false", startReq.CompletesThread)
		}
		if startReq.Inputs["mode"] != "implement" || startReq.Inputs["repository"] != "shop/web" ||
			startReq.Inputs["base_ref"] != "refs/heads/main" || startReq.Inputs["session"] != "reuse" {
			t.Fatalf("start inputs = %+v", startReq.Inputs)
		}

		// Verify live progress, response message, and outputs; unrelated task must be absent.
		rendered := out.String()
		for _, want := range []string{
			"[action] requested turn (service/opencode-shop)",
			"[progress] opencode-shop (implement): running — editing checkout.go",
			"[reply] teammate-2: Looks great so far!",
			"[execution] exec-101 succeeded",
			"Implemented exponential backoff in checkout.go",
			"branch\trefs/heads/work/task-42",
			"candidate\tdeadbeef1234",
		} {
			if !strings.Contains(rendered, want) {
				t.Fatalf("stdout missing %q:\n%s", want, rendered)
			}
		}
		if strings.Contains(rendered, "ignored") || strings.Contains(rendered, "task-999") {
			t.Fatalf("stdout leaked unrelated task event:\n%s", rendered)
		}
	})

	t.Run("json_output_emits_pure_json_document", func(t *testing.T) {
		stream := newTrackedEventStream(
			api.StreamEvent{
				ID: "e1", Sequence: 1, Type: "observation.custom",
				At: now, SubjectID: "exec-j1",
				Data: json.RawMessage(`{"execution_id":"exec-j1","service":"opencode-shop","phase":"working"}`),
			},
			api.StreamEvent{
				ID: "e2", Sequence: 2, Type: "execution.succeeded",
				At: now.Add(time.Second), SubjectID: "exec-j1",
				Data: json.RawMessage(`{"execution_id":"exec-j1","thread_id":"task-json"}`),
			},
		)
		var reads int
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					reads++
					msgs := []api.ThreadMessage{}
					if reads > 1 {
						msgs = []api.ThreadMessage{
							{Author: "human-1", At: now, Body: "Explain auth"},
							{Author: "opencode-shop", At: now.Add(time.Second), Body: "Auth uses OIDC."},
						}
					}
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-json", Title: "Explain", State: "open",
						ContentVersion: uint64(reads), LifecycleVersion: 1, Initiator: "human-1",
						Messages: msgs,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-j1", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-j1", State: "succeeded", Version: 2,
						Actions: []api.ExecutionAction{{ActionID: "a1", Name: "turn", Kind: "request", State: "succeeded", Outputs: map[string]string{"session_id": "sess-9"}}},
					})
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

		ports, out, errOut := testPorts(tr)
		cfg := testConfig()
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-json", "Explain auth",
			"--service", "opencode-shop",
			"--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		var parsed struct {
			ThreadID    string              `json:"thread_id"`
			ExecutionID string              `json:"execution_id"`
			State       string              `json:"state"`
			Messages    []api.ThreadMessage `json:"messages"`
			Outputs     map[string]string   `json:"outputs"`
		}
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("stdout is not valid JSON: %v\nraw=%q", err, out.String())
		}
		if parsed.ThreadID != "task-json" || parsed.ExecutionID != "exec-j1" || parsed.State != "succeeded" {
			t.Fatalf("parsed = %+v", parsed)
		}
		if len(parsed.Messages) != 1 || parsed.Messages[0].Body != "Auth uses OIDC." {
			t.Fatalf("messages = %+v", parsed.Messages)
		}
		if parsed.Outputs["session_id"] != "sess-9" {
			t.Fatalf("outputs = %+v", parsed.Outputs)
		}
	})
}

func TestTaskPromptAutoServiceSelection(t *testing.T) {
	t.Run("auto_selects_single_enabled_service", func(t *testing.T) {
		var appliedName string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "disabled-agent", State: "disabled", Roles: []string{}, Version: 1},
						{ServiceID: "opencode-primary", State: "enabled", Roles: []string{}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				var req api.PipelineApplyRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				appliedName = req.Name
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-auto", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-auto", LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, out, errOut := testPorts(transport)
		cfg := testConfig()
		cfg.Output = cli.OutputTable
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-1", "Hello", "--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if appliedName != "_kodema-turn-opencode-primary" {
			t.Fatalf("applied pipeline = %q; want _kodema-turn-opencode-primary", appliedName)
		}
		if !strings.Contains(out.String(), "service\topencode-primary") {
			t.Fatalf("stdout missing selected service:\n%s", out.String())
		}
	})

	t.Run("error_when_zero_enabled_services_makes_zero_thread_comment_calls", func(t *testing.T) {
		var commentCalls int
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				commentCalls++
				t.Fatalf("thread.comment must not be called when service resolution fails")
				return api.Result{}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "opencode-off", State: "disabled", Roles: []string{}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		cfg := testConfig()
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-1", "Hello", "--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		if commentCalls != 0 {
			t.Fatalf("thread.comment calls = %d; want 0", commentCalls)
		}
		for _, want := range []string{"no enabled services", "opencode-off", "--service <name>"} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr missing %q:\n%s", want, errOut.String())
			}
		}
	})

	t.Run("error_when_multiple_enabled_services_makes_zero_thread_comment_calls", func(t *testing.T) {
		var commentCalls int
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				commentCalls++
				t.Fatalf("thread.comment must not be called when multiple enabled services exist")
				return api.Result{}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "opencode-b", State: "enabled", Roles: []string{}, Version: 1},
						{ServiceID: "opencode-a", State: "enabled", Roles: []string{}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		cfg := testConfig()
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "prompt", "task-1", "Hello", "--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		if commentCalls != 0 {
			t.Fatalf("thread.comment calls = %d; want 0", commentCalls)
		}
		for _, want := range []string{"multiple enabled services", "opencode-a, opencode-b", "--service <name>"} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr missing %q:\n%s", want, errOut.String())
			}
		}
	})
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

func TestTaskPromptCommentVersionConflictRetry(t *testing.T) {
	t.Run("retries_up_to_3_times_on_version_conflict_with_same_idempotency_key", func(t *testing.T) {
		var (
			contentVer uint64 = 1
			attempts   int
			seenVers   []uint64
			seenKeys   = make(map[string]struct{})
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-retry", Title: "Retry", State: "open",
					ContentVersion: contentVer, LifecycleVersion: 2, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				attempts++
				if inv.Request.ExpectedVersion != nil {
					seenVers = append(seenVers, *inv.Request.ExpectedVersion)
				}
				seenKeys[inv.Request.IdempotencyKey] = struct{}{}
				if attempts <= 3 {
					contentVer++
					return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "stale content version"}
				}
				contentVer++
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: contentVer, LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-ok", LifecycleVersion: 3})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-retry", "Concurrent message",
			"--service", "opencode-shop",
			"--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if attempts != 4 {
			t.Fatalf("thread.comment attempts = %d; want 4 (1 initial + 3 retries)", attempts)
		}
		if fmt.Sprint(seenVers) != "[1 2 3 4]" {
			t.Fatalf("expected versions = %v; want [1 2 3 4]", seenVers)
		}
		if len(seenKeys) != 1 {
			t.Fatalf("idempotency keys varied across retries: %d unique keys", len(seenKeys))
		}
	})

	t.Run("fails_after_exhausting_3_retries", func(t *testing.T) {
		var attempts int
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-fail", Title: "Retry", State: "open",
					ContentVersion: uint64(attempts + 1), LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				attempts++
				return api.Result{}, fault.New(fault.VersionConflict, "conflict")
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-fail", "Concurrent message",
			"--service", "opencode-shop",
			"--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		if attempts != 4 {
			t.Fatalf("attempts = %d; want 4", attempts)
		}
		if !strings.Contains(errOut.String(), "conflict") {
			t.Fatalf("stderr = %q; want conflict error", errOut.String())
		}
	})
}

func TestEnsureTurnPipelineReuseDeleteAndConflictConvergence(t *testing.T) {
	t.Run("reuses_matching_pipeline_and_recreates_with_fresh_key_after_delete", func(t *testing.T) {
		var (
			mu          sync.Mutex
			storedID    string
			storedYAML  []byte
			applyKeys   []string
			applyNames  []string
			readCalls   int
			startPipes  []string
			applySerial int
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			mu.Lock()
			defer mu.Unlock()
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-idem", Title: "Idem", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				var list []api.PipelineSummaryView
				if storedID != "" {
					list = append(list, api.PipelineSummaryView{
						PipelineID: storedID, Name: "_kodema-turn-opencode-dev", Version: 1,
					})
				}
				body, _ := json.Marshal(api.PipelineListResult{Pipelines: list})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.read":
				readCalls++
				body, _ := json.Marshal(api.PipelineReadResult{
					PipelineID: storedID,
					Name:       "_kodema-turn-opencode-dev",
					Version:    1,
					YAML:       storedYAML,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				var req api.PipelineApplyRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					t.Fatalf("unmarshal pipeline.apply: %v", err)
				}
				applySerial++
				applyKeys = append(applyKeys, inv.Request.IdempotencyKey)
				applyNames = append(applyNames, req.Name)
				storedID = fmt.Sprintf("pipe-turn-%d", applySerial)
				storedYAML = append([]byte(nil), req.YAML...)
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: storedID, Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				var req api.ThreadStartRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				startPipes = append(startPipes, req.PipelineID)
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-1", LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		cfg := testConfig()
		runOnce := func(msg string) {
			ports, _, errOut := testPorts(transport)
			code := cli.Run(context.Background(), cfg, []string{
				"thread", "prompt", "task-idem", msg,
				"--service", "opencode-dev",
				"--no-watch",
			}, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("%s exit = %d; stderr=%q", msg, code, errOut.String())
			}
		}

		// 1. Missing -> creates pipeline via pipeline.apply.
		runOnce("turn 1")
		if len(applyKeys) != 1 {
			t.Fatalf("after run 1: pipeline.apply calls = %d; want 1", len(applyKeys))
		}

		// 2. Existing & matching YAML -> reuses pipeline without calling pipeline.apply!
		runOnce("turn 2")
		if len(applyKeys) != 1 {
			t.Fatalf("after run 2: pipeline.apply calls = %d; want 1 (should reuse existing pipeline)", len(applyKeys))
		}
		if readCalls != 1 {
			t.Fatalf("pipeline.read calls = %d; want 1", readCalls)
		}

		// 3. Delete pipeline -> recreates with a NEW fresh random idempotency key!
		mu.Lock()
		storedID = ""
		storedYAML = nil
		mu.Unlock()
		runOnce("turn 3")
		if len(applyKeys) != 2 {
			t.Fatalf("after delete + run 3: pipeline.apply calls = %d; want 2", len(applyKeys))
		}
		if applyKeys[0] == "" || applyKeys[1] == "" || applyKeys[0] == applyKeys[1] {
			t.Fatalf("recreated pipeline did not use a fresh random idempotency key: %q vs %q", applyKeys[0], applyKeys[1])
		}
		if applyNames[0] != "_kodema-turn-opencode-dev" || applyNames[1] != "_kodema-turn-opencode-dev" {
			t.Fatalf("pipeline names = %v", applyNames)
		}
		if fmt.Sprint(startPipes) != "[pipe-turn-1 pipe-turn-1 pipe-turn-2]" {
			t.Fatalf("start pipeline IDs = %v; want [pipe-turn-1 pipe-turn-1 pipe-turn-2]", startPipes)
		}
	})

	t.Run("converges_on_concurrent_version_conflict", func(t *testing.T) {
		var (
			listCalls   int
			appliedYAML []byte
			startedPipe string
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-race-pipe", Title: "Race", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				listCalls++
				if listCalls == 1 {
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}
				body, _ := json.Marshal(api.PipelineListResult{
					Pipelines: []api.PipelineSummaryView{
						{PipelineID: "pipe-concurrent-winner", Name: "_kodema-turn-opencode-dev", Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				var req api.PipelineApplyRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				appliedYAML = append([]byte(nil), req.YAML...)
				return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "concurrent create"}
			case "pipeline.read":
				body, _ := json.Marshal(api.PipelineReadResult{
					PipelineID: "pipe-concurrent-winner",
					Name:       "_kodema-turn-opencode-dev",
					Version:    1,
					YAML:       appliedYAML,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				var req api.ThreadStartRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				startedPipe = req.PipelineID
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-1", LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-race-pipe", "Hello",
			"--service", "opencode-dev",
			"--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if startedPipe != "pipe-concurrent-winner" {
			t.Fatalf("started pipeline = %q; want pipe-concurrent-winner", startedPipe)
		}
	})
}

func TestTaskChatInteractiveCommands(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		stream                = newTrackedEventStream()
		contentVer     uint64 = 1
		lifecycleVer   uint64 = 1
		currentExec    string
		selectedPipe   string
		execCounter    int
		commentsPosted []string
		turnModes      []string
		runPipelineReq api.ThreadRestartRequest
		msgs           = []api.ThreadMessage{
			{Author: "human-1", At: now, Body: "Initial thread message"},
		}
	)

	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			mu.Lock()
			defer mu.Unlock()
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID:         "task-chat-1",
					Title:            "Interactive thread",
					Description:      "Test all slash commands",
					State:            "open",
					ContentVersion:   contentVer,
					LifecycleVersion: lifecycleVer,
					SelectedPipeline: selectedPipe,
					CurrentExecution: currentExec,
					Initiator:        "human-1",
					Messages:         append([]api.ThreadMessage(nil), msgs...),
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				var req api.ThreadCommentRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				commentsPosted = append(commentsPosted, req.Body)
				contentVer++
				msgs = append(msgs, api.ThreadMessage{
					Author: "human-1",
					At:     now.Add(time.Duration(contentVer) * time.Second),
					Body:   req.Body,
				})
				body, _ := json.Marshal(api.ThreadCommentResult{
					ContentVersion:   contentVer,
					LifecycleVersion: lifecycleVer,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "opencode-chat", State: "enabled", Roles: []string{}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-chat", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{
					Pipelines: []api.PipelineSummaryView{
						{PipelineID: "pipe-deploy", Name: "deploy-stage", Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				var req api.ThreadStartRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				execCounter++
				execID := fmt.Sprintf("exec-chat-%d", execCounter)
				currentExec = execID
				selectedPipe = req.PipelineID
				lifecycleVer++
				if mode := req.Inputs["mode"]; mode != "" {
					turnModes = append(turnModes, mode)
				}
				msgs = append(msgs, api.ThreadMessage{
					Author: "opencode-chat",
					At:     now.Add(time.Duration(execCounter*10) * time.Second),
					Body:   fmt.Sprintf("Reply for %s (mode=%s)", execID, req.Inputs["mode"]),
				})
				contentVer++
				seq := uint64(execCounter * 10)
				go func(id string, s uint64, mode string) {
					stream.ch <- api.StreamEvent{
						ID: fmt.Sprintf("prog-%d", s), Sequence: s, Type: "observation.custom",
						At: now, SubjectID: id,
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"thread_id":"task-chat-1","service":"opencode-chat","mode":%q,"phase":"thinking"}`, id, mode)),
					}
					stream.ch <- api.StreamEvent{
						ID: fmt.Sprintf("done-%d", s+1), Sequence: s + 1, Type: "execution.succeeded",
						At: now, SubjectID: id,
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"thread_id":"task-chat-1"}`, id)),
					}
				}(execID, seq, req.Inputs["mode"])
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: execID, LifecycleVersion: lifecycleVer})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.restart":
				var req api.ThreadRestartRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.PipelineID == "deploy-stage" {
					return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "pipeline not found"}
				}
				execCounter++
				execID := fmt.Sprintf("exec-chat-%d", execCounter)
				prev := currentExec
				currentExec = execID
				selectedPipe = req.PipelineID
				lifecycleVer++
				if req.PipelineID == "pipe-deploy" {
					runPipelineReq = req
				} else if mode := req.Inputs["mode"]; mode != "" {
					turnModes = append(turnModes, mode)
					msgs = append(msgs, api.ThreadMessage{
						Author: "opencode-chat",
						At:     now.Add(time.Duration(execCounter*10) * time.Second),
						Body:   fmt.Sprintf("Reply for %s (mode=%s)", execID, mode),
					})
					contentVer++
				}
				seq := uint64(execCounter * 10)
				go func(id string, s uint64) {
					stream.ch <- api.StreamEvent{
						ID: fmt.Sprintf("done-%d", s+1), Sequence: s + 1, Type: "execution.succeeded",
						At: now, SubjectID: id,
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"thread_id":"task-chat-1"}`, id)),
					}
				}(execID, seq)
				body, _ := json.Marshal(api.ThreadRestartResult{
					ExecutionID:         execID,
					SupersededExecution: prev,
					LifecycleVersion:    lifecycleVer,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "execution.inspect":
				var req api.ExecutionInspectRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				body, _ := json.Marshal(api.ExecutionInspectResult{
					ExecutionID: req.ExecutionID,
					ThreadID:    "task-chat-1",
					State:       "succeeded",
					Version:     2,
					Actions: []api.ExecutionAction{
						{
							ActionID: "act-1", Name: "turn", Kind: "request", State: "succeeded",
							Outputs: map[string]string{"branch": "refs/heads/work/task-chat-1"},
						},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}},
		streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
			return stream, nil
		},
	}

	pr, pw := io.Pipe()
	ports, _, _ := testPorts(tr)
	out := newSyncNotifyWriter()
	errOut := newSyncNotifyWriter()
	ports.Out = out
	ports.Err = errOut
	ports.In = pr
	cfg := testConfig()

	done := make(chan int, 1)
	go func() {
		done <- cli.Run(context.Background(), cfg, []string{
			"thread", "chat", "task-chat-1", "--repo", "shop/web",
		}, ports)
	}()

	_, _ = fmt.Fprintln(pw, "/note Leaving a human note only")
	_, _ = fmt.Fprintln(pw, "/mode invalid-mode")
	_, _ = fmt.Fprintln(pw, "/mode plan")
	_, _ = fmt.Fprintln(pw, "Draft an architecture plan")
	out.waitFor(t, "Reply for exec-chat-1 (mode=plan)", 2*time.Second)
	_, _ = fmt.Fprintln(pw, "@agent Refine edge cases")
	out.waitFor(t, "Reply for exec-chat-2 (mode=plan)", 2*time.Second)
	_, _ = fmt.Fprintln(pw, "/run deploy-stage env=staging region=us-east")
	out.waitFor(t, "branch\trefs/heads/work/task-chat-1", 2*time.Second)
	_, _ = fmt.Fprintln(pw, "/status")
	_, _ = fmt.Fprintln(pw, "/quit")
	_ = pw.Close()

	var code int
	select {
	case code = <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("task chat interactive commands timed out\nstdout=%s\nstderr=%s", out.String(), errOut.String())
	}
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q\nstdout=%q", code, errOut.String(), out.String())
	}

	// Verify clean stream shutdown and zero goroutine leaks.
	if !stream.closedFlag.Load() {
		t.Fatal("SSE stream was not closed on /quit")
	}
	if active := stream.inNext.Load(); active != 0 {
		t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
	}

	// Verify /note posted comment without triggering an execution, followed by plain text & @agent.
	wantComments := []string{
		"Leaving a human note only",
		"Draft an architecture plan",
		"Refine edge cases",
	}
	if strings.Join(commentsPosted, "|") != strings.Join(wantComments, "|") {
		t.Fatalf("commentsPosted = %v; want %v", commentsPosted, wantComments)
	}
	// Both turns ran in "plan" mode (invalid-mode was rejected).
	if strings.Join(turnModes, ",") != "plan,plan" {
		t.Fatalf("turnModes = %v; want [plan plan]", turnModes)
	}
	// /run deploy-stage resolved pipeline and passed key=val inputs.
	if runPipelineReq.PipelineID != "pipe-deploy" ||
		runPipelineReq.Inputs["env"] != "staging" ||
		runPipelineReq.Inputs["region"] != "us-east" {
		t.Fatalf("/run restart req = %+v", runPipelineReq)
	}

	stdout := out.String()
	for _, want := range []string{
		"Thread task-chat-1: Interactive thread",
		"Initial thread message",
		"note posted",
		"mode set to plan",
		"Reply for exec-chat-1 (mode=plan)",
		"Reply for exec-chat-2 (mode=plan)",
		"running pipeline deploy-stage",
		"branch\trefs/heads/work/task-chat-1",
		"current_execution\texec-chat-3 (succeeded)",
	} {
		if !strings.Contains(stdout, want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout)
		}
	}
	if !strings.Contains(errOut.String(), `invalid mode "invalid-mode"`) {
		t.Fatalf("stderr missing invalid mode diagnostic:\n%s", errOut.String())
	}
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

func TestTaskChatStreamEndedBeforePromptNoDeadlock(t *testing.T) {
	t.Run("stream_eof_before_prompt_warns_and_does_not_deadlock", func(t *testing.T) {
		stream := newTrackedEventStream()
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-eof-turn", Title: "Drop test", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-still-running", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-still-running", State: "running", Version: 1,
					})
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
		ports, _, errOut := testPorts(tr)
		ports.In = pr

		done := make(chan int, 1)
		go func() {
			done <- cli.Run(context.Background(), testConfig(), []string{
				"thread", "chat", "task-eof-turn", "--service", "opencode-shop",
			}, ports)
		}()

		// Drop the SSE stream BEFORE sending any prompt.
		time.Sleep(15 * time.Millisecond)
		_ = stream.Close()
		time.Sleep(25 * time.Millisecond)

		_, _ = fmt.Fprintln(pw, "Run turn after stream dropped")
		_, _ = fmt.Fprintln(pw, "/quit")
		_ = pw.Close()

		select {
		case code := <-done:
			if code != cli.ExitSuccess {
				t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
			}
		case <-time.After(2 * time.Second):
			t.Fatal("awaitChatTurn deadlocked after SSE stream ended before beginTurnWait")
		}

		stderr := errOut.String()
		if !strings.Contains(stderr, "warning: live event stream") {
			t.Fatalf("stderr missing unexpected stream drop warning:\n%s", stderr)
		}
		if !strings.Contains(stderr, "event stream closed before execution exec-still-running reached a terminal state") {
			t.Fatalf("stderr missing turn EOF error:\n%s", stderr)
		}
	})
}

func TestTaskPromptPreflightRejectsBeforeMutation(t *testing.T) {
	cases := []struct {
		name      string
		taskView  api.ThreadReadResult
		args      []string
		wantError string
	}{
		{
			name: "cancelled_task",
			taskView: api.ThreadReadResult{
				ThreadID: "task-cancelled", Title: "Cancelled", State: "cancelled",
				ContentVersion: 1, LifecycleVersion: 2, Initiator: "human-1",
			},
			args:      []string{"thread", "prompt", "task-cancelled", "Hello", "--service", "opencode-shop", "--no-watch"},
			wantError: "is cancelled",
		},
		{
			name: "waiting_thread",
			taskView: api.ThreadReadResult{
				ThreadID: "task-waiting", Title: "Waiting", State: "waiting",
				ContentVersion: 1, LifecycleVersion: 2, Initiator: "human-1",
				Question: &api.ThreadQuestion{QuestionID: "q-42", Body: "Approve?", Assignment: "role/admin", Version: 1},
			},
			args:      []string{"thread", "prompt", "task-waiting", "Hello", "--service", "opencode-shop", "--no-watch"},
			wantError: "waiting for a reply to question \"q-42\"",
		},
		{
			name: "done_task_same_pipeline",
			taskView: api.ThreadReadResult{
				ThreadID: "task-done", Title: "Done", State: "done",
				SelectedPipeline: "pipe-same",
				ContentVersion:   1, LifecycleVersion: 3, Initiator: "human-1",
			},
			args:      []string{"thread", "prompt", "task-done", "Hello", "--pipeline", "pipe-same", "--no-watch"},
			wantError: "already done on pipeline \"pipe-same\"",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var commentCalls int
			tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(tc.taskView)
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					commentCalls++
					t.Fatalf("thread.comment must not be called when preflight fails")
					return api.Result{}, nil
				default:
					t.Fatalf("unexpected op %s", inv.Operation)
					return api.Result{}, nil
				}
			}}

			ports, _, errOut := testPorts(tr)
			code := cli.Run(context.Background(), testConfig(), tc.args, ports)
			if code != cli.ExitFailure {
				t.Fatalf("exit = %d; want %d (stderr=%q)", code, cli.ExitFailure, errOut.String())
			}
			if commentCalls != 0 {
				t.Fatalf("thread.comment calls = %d; want 0", commentCalls)
			}
			if !strings.Contains(errOut.String(), tc.wantError) {
				t.Fatalf("stderr = %q; want substring %q", errOut.String(), tc.wantError)
			}
		})
	}

	t.Run("task_chat_preflight_rejects_cancelled_with_zero_comments", func(t *testing.T) {
		var commentCalls int
		stream := newTrackedEventStream()
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-c", Title: "Cancelled", State: "cancelled",
						ContentVersion: 1, LifecycleVersion: 2, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					commentCalls++
					t.Fatalf("thread.comment must not be called on cancelled task in chat")
					return api.Result{}, nil
				default:
					t.Fatalf("unexpected op %s", inv.Operation)
					return api.Result{}, nil
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return stream, nil
			},
		}

		ports, _, errOut := testPorts(tr)
		ports.In = strings.NewReader("Try running a turn\n/quit\n")
		code := cli.Run(context.Background(), testConfig(), []string{"thread", "chat", "task-c", "--service", "opencode-shop"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if commentCalls != 0 {
			t.Fatalf("thread.comment calls = %d; want 0", commentCalls)
		}
		if !strings.Contains(errOut.String(), "is cancelled") {
			t.Fatalf("stderr missing cancelled error:\n%s", errOut.String())
		}
	})
}

func TestTaskPromptLifecycleVersionDriftRereadsConsistentSnapshot(t *testing.T) {
	t.Run("rereads_and_switches_to_restart_when_lifecycle_drifts", func(t *testing.T) {
		var (
			readCalls      int
			restartVersion uint64
			restartCalls   int
		)
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				readCalls++
				if readCalls == 1 {
					// Initial preflight snapshot: no CurrentExecution, LifecycleVersion 1.
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-drift", Title: "Drift", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}
				// Re-read after drift: external caller started exec-other, LifecycleVersion 2.
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-drift", Title: "Drift", State: "open",
					ContentVersion: 2, LifecycleVersion: 2,
					CurrentExecution: "exec-other", Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				// LifecycleVersion returned is 2 (drifted from preflight's 1).
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.restart":
				restartCalls++
				if inv.Request.ExpectedVersion != nil {
					restartVersion = *inv.Request.ExpectedVersion
				}
				body, _ := json.Marshal(api.ThreadRestartResult{
					ExecutionID: "exec-new", SupersededExecution: "exec-other", LifecycleVersion: 3,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				t.Fatalf("must use thread.restart after re-reading drifted snapshot with CurrentExecution")
				return api.Result{}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-drift", "Proceed", "--service", "opencode-shop", "--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if readCalls != 2 {
			t.Fatalf("thread.read calls = %d; want 2 (preflight + drift re-read)", readCalls)
		}
		if restartCalls != 1 || restartVersion != 2 {
			t.Fatalf("restartCalls=%d restartVersion=%d; want 1, 2", restartCalls, restartVersion)
		}
	})

	t.Run("rereads_and_rejects_when_task_became_cancelled_during_comment", func(t *testing.T) {
		var readCalls int
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				readCalls++
				state := "open"
				lv := uint64(1)
				if readCalls > 1 {
					state = "cancelled"
					lv = 2
				}
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-drift-c", Title: "Drift", State: state,
					ContentVersion: 1, LifecycleVersion: lv, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s (must not call thread.start/restart)", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-drift-c", "Proceed", "--service", "opencode-shop", "--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		if !strings.Contains(errOut.String(), "is cancelled") {
			t.Fatalf("stderr = %q; want cancelled error", errOut.String())
		}
	})
}

func TestTaskPromptAndChatFastQuestionTurnReportsWaiting(t *testing.T) {
	now := time.Date(2026, 12, 8, 15, 0, 0, 0, time.UTC)

	t.Run("task_prompt_json_reports_waiting_and_question_even_when_execution_cancelled_arrives_first", func(t *testing.T) {
		stream := newTrackedEventStream()
		var reads int
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					reads++
					if reads == 1 {
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "task-q", Title: "Q", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					}
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-q", Title: "Q", State: "waiting",
						ContentVersion: 2, LifecycleVersion: 3, Initiator: "human-1",
						Messages: []api.ThreadMessage{
							{Author: "human-1", At: now, Body: "Deploy now?"},
						},
						Question: &api.ThreadQuestion{
							QuestionID: "q-9",
							Body:       "Confirm production region?",
							Assignment: "role/admin",
							Version:    1,
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					// Emit real Kodema SSE envelopes where execution.cancelled arrives first.
					stream.ch <- api.StreamEvent{
						ID: "ev-c", Sequence: 1, Type: "execution.cancelled",
						At: now, SubjectID: "exec-q1",
						Data: json.RawMessage(`{"execution_id":"exec-q1","previous_state":"running","state":"cancelled","version":2}`),
					}
					stream.ch <- api.StreamEvent{
						ID: "ev-q", Sequence: 2, Type: "thread.question",
						At: now, SubjectID: "task-q",
						Source: api.EventSource{Kind: "shell", PrincipalID: "opencode-shop"},
					}
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-q1", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-q1", State: "cancelled", Version: 2,
					})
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

		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-q", "Deploy now?", "--service", "opencode-shop", "--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want %d (stderr=%q)", code, cli.ExitSuccess, errOut.String())
		}
		var parsed struct {
			State    string              `json:"state"`
			Question *api.ThreadQuestion `json:"question"`
		}
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("invalid json: %v\nraw=%q", err, out.String())
		}
		if parsed.State != "waiting" {
			t.Fatalf("state = %q; want waiting", parsed.State)
		}
		if parsed.Question == nil || parsed.Question.QuestionID != "q-9" || parsed.Question.Body != "Confirm production region?" {
			t.Fatalf("question = %+v", parsed.Question)
		}
	})

	t.Run("task_chat_fast_question_plus_cancelled_reports_waiting_not_cancelled", func(t *testing.T) {
		stream := newTrackedEventStream()
		var (
			mu    sync.Mutex
			state = "open"
			q     *api.ThreadQuestion
		)
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-chat-q", Title: "Chat Q", State: state,
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
						Question: q,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					state = "waiting"
					q = &api.ThreadQuestion{QuestionID: "q-fast", Body: "Need confirmation", Assignment: "role/admin", Version: 1}
					// Send both events BEFORE thread.start even returns (fast turn!).
					stream.ch <- api.StreamEvent{
						ID: "fq-1", Sequence: 1, Type: "thread.question",
						At: now, SubjectID: "task-chat-q",
						Source: api.EventSource{Kind: "shell", PrincipalID: "opencode-shop"},
					}
					stream.ch <- api.StreamEvent{
						ID: "fq-2", Sequence: 2, Type: "execution.cancelled",
						At: now, SubjectID: "exec-fast-q",
						Data: json.RawMessage(`{"execution_id":"exec-fast-q","previous_state":"running","state":"cancelled","version":2}`),
					}
					time.Sleep(15 * time.Millisecond)
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-fast-q", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-fast-q", State: "cancelled", Version: 2,
					})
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

		ports, out, errOut := testPorts(tr)
		ports.In = strings.NewReader("Ask me a question\n/quit\n")
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "chat", "task-chat-q", "--service", "opencode-shop",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		stdout := out.String()
		if strings.Contains(stdout, "turn cancelled") {
			t.Fatalf("fast question turn misclassified as cancelled:\n%s", stdout)
		}
		if !strings.Contains(stdout, "waiting for reply (q-fast -> role/admin): Need confirmation") {
			t.Fatalf("stdout missing waiting question summary:\n%s", stdout)
		}
	})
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

func TestTaskPromptJSONDiagnosticsFailure(t *testing.T) {
	now := time.Date(2026, 12, 8, 16, 0, 0, 0, time.UTC)
	stream := newTrackedEventStream(
		api.StreamEvent{
			ID: "ef-1", Sequence: 1, Type: "execution.failed",
			At: now, SubjectID: "exec-fail-1",
			Data: json.RawMessage(`{"execution_id":"exec-fail-1","previous_state":"running","state":"failed","version":2,"failure_kind":"action_failed","reason":"tests failed"}`),
		},
	)
	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-fail-json", Title: "Fail", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.comment":
				body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.start":
				body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-fail-1", LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "execution.inspect":
				body, _ := json.Marshal(api.ExecutionInspectResult{
					ExecutionID: "exec-fail-1", State: "failed", Version: 2,
					Failure: &api.ExecutionFailure{
						Kind:   "action_failed",
						Reason: "tests failed",
						Detail: "exit status 1",
					},
				})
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

	ports, out, errOut := testPorts(tr)
	code := cli.Run(context.Background(), testConfig(), []string{
		"thread", "prompt", "task-fail-json", "Run tests", "--service", "opencode-shop", "--output", "json",
	}, ports)
	if code != cli.ExitFailure {
		t.Fatalf("exit = %d; want %d (stderr=%q)", code, cli.ExitFailure, errOut.String())
	}
	var parsed struct {
		State   string                `json:"state"`
		Failure *api.ExecutionFailure `json:"failure"`
	}
	if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
		t.Fatalf("invalid json: %v\nraw=%q", err, out.String())
	}
	if parsed.State != "failed" {
		t.Fatalf("state = %q; want failed", parsed.State)
	}
	if parsed.Failure == nil || parsed.Failure.Kind != "action_failed" || parsed.Failure.Reason != "tests failed" || parsed.Failure.Detail != "exit status 1" {
		t.Fatalf("failure = %+v", parsed.Failure)
	}
}

func TestTaskPromptMessageOffsetAndPostTurnReadError(t *testing.T) {
	now := time.Date(2026, 12, 8, 16, 30, 0, 0, time.UTC)

	t.Run("concurrent_message_does_not_shift_user_prompt_into_responses", func(t *testing.T) {
		stream := newTrackedEventStream(
			api.StreamEvent{
				ID: "ok-1", Sequence: 1, Type: "execution.succeeded",
				At: now, SubjectID: "exec-off-1",
				Data: json.RawMessage(`{"execution_id":"exec-off-1","previous_state":"running","state":"succeeded","version":2}`),
			},
		)
		var reads int
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					reads++
					if reads == 1 {
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "task-off", Title: "Offset", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
							Messages: []api.ThreadMessage{
								{Author: "human-1", At: now, Body: "Initial"},
							},
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					}
					// Simulate a concurrent message inserted BEFORE the user's prompt.
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-off", Title: "Offset", State: "open",
						ContentVersion: 2, LifecycleVersion: 2, Initiator: "human-1",
						Messages: []api.ThreadMessage{
							{Author: "human-1", At: now, Body: "Initial"},
							{Author: "teammate", At: now.Add(time.Second), Body: "Concurrent thread.reply"},
							{Author: "human-1", At: now.Add(2 * time.Second), Body: "My own prompt"},
							{Author: "opencode-shop", At: now.Add(3 * time.Second), Body: "Agent answer"},
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-off-1", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-off-1", State: "succeeded", Version: 2,
					})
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

		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-off", "My own prompt", "--service", "opencode-shop", "--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		var parsed struct {
			Messages []api.ThreadMessage `json:"messages"`
		}
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("invalid json: %v\nraw=%q", err, out.String())
		}
		if len(parsed.Messages) != 1 || parsed.Messages[0].Body != "Agent answer" {
			t.Fatalf("messages = %+v; want only [Agent answer]", parsed.Messages)
		}
	})

	t.Run("post_turn_thread_read_error_is_surfaced_not_swallowed", func(t *testing.T) {
		stream := newTrackedEventStream(
			api.StreamEvent{
				ID: "ok-2", Sequence: 1, Type: "execution.succeeded",
				At: now, SubjectID: "exec-rerr",
				Data: json.RawMessage(`{"execution_id":"exec-rerr","previous_state":"running","state":"succeeded","version":2}`),
			},
		)
		var reads int
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					reads++
					if reads == 1 {
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "task-rerr", Title: "ReadErr", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					}
					return api.Result{}, errors.New("backend read timeout")
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-rerr", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-rerr", State: "succeeded", Version: 2,
					})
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

		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "prompt", "task-rerr", "Hi", "--service", "opencode-shop", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if !strings.Contains(errOut.String(), "warning: failed to read updated thread task-rerr") || !strings.Contains(errOut.String(), "backend read timeout") {
			t.Fatalf("stderr missing post-turn thread.read warning:\n%s", errOut.String())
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
				if inv.Operation == "thread.read" {
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-room-1", Title: "Live room", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}
				t.Fatalf("unexpected RPC %s after settled read-only", inv.Operation)
				return api.Result{}, nil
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

func TestTaskChatLiveRoomSlashCommandsAndMentions(t *testing.T) {
	now := time.Date(2026, 12, 9, 11, 0, 0, 0, time.UTC)
	eventStream := newTrackedEventStream()
	threadStream := newTrackedThreadStream()

	var (
		mu             sync.Mutex
		startCalls     int
		appliedService string
		taskStarts     []api.ThreadStartRequest
	)

	tr := &threadScriptedTransport{
		streamingScriptedTransport: &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-room-cmd", Title: "Room commands", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					var req api.PipelineApplyRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					appliedService = req.Name
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-worker", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					var req api.ThreadStartRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					startCalls++
					taskStarts = append(taskStarts, req)
					go func() {
						eventStream.ch <- api.StreamEvent{
							ID: "ev-done", Sequence: 1, Type: "execution.succeeded",
							At: now, SubjectID: "exec-room-1",
							Data: json.RawMessage(`{"execution_id":"exec-room-1","thread_id":"task-room-cmd"}`),
						}
					}()
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-room-1", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-room-1", ThreadID: "task-room-cmd", State: "succeeded", Version: 2,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Fatalf("unexpected RPC %s", inv.Operation)
					return api.Result{}, nil
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return eventStream, nil
			},
		},
		threadFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
			return threadStream, nil
		},
	}

	script := strings.Join([]string{
		"/chat Quick human alignment note",
		"/steer Prefer stdlib over third-party deps",
		"/pause Hold while we review schema",
		"@claude-worker Implement the retry policy",
		"/quit",
	}, "\n") + "\n"

	ports, out, errOut := testPorts(tr)
	ports.In = strings.NewReader(script)

	code := cli.Run(context.Background(), testConfig(), []string{
		"thread", "chat", "task-room-cmd", "--service", "opencode-primary",
	}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q\nstdout=%q", code, errOut.String(), out.String())
	}

	if !threadStream.closedFlag.Load() || threadStream.inNext.Load() != 0 {
		t.Fatalf("thread stream leak: closed=%v inNext=%d", threadStream.closedFlag.Load(), threadStream.inNext.Load())
	}

	// Only @claude-worker should have triggered a pipeline execution (1 thread.start total).
	// /chat, /steer, and /pause must NOT start duplicate pipelines!
	if startCalls != 1 {
		t.Fatalf("thread.start calls = %d; want 1 (only from @claude-worker)", startCalls)
	}
	if appliedService != "_kodema-turn-claude-worker" {
		t.Fatalf("applied pipeline = %q; want _kodema-turn-claude-worker", appliedService)
	}

	published := tr.snapshotPublished()
	var (
		durable  []client.ThreadPublishOptions
		presence []string
	)
	for _, p := range published {
		if p.Ephemeral {
			if p.Request.Kind == api.ThreadLiveKindPresence {
				presence = append(presence, p.Request.Meta["status"])
			}
		} else {
			durable = append(durable, p)
		}
	}

	// Verify join and leave presence heartbeats.
	if len(presence) < 2 || presence[0] != "joined" || presence[len(presence)-1] != "left" {
		t.Fatalf("ephemeral presence statuses = %v; want joined ... left", presence)
	}

	// Verify exact 4 durable publishes: /chat, /steer, /pause, @claude-worker.
	if len(durable) != 4 {
		t.Fatalf("durable publishes = %d; want 4 (%+v)", len(durable), durable)
	}

	// 1. Quiet /chat -> kind: chat, no mentions
	if durable[0].Request.Kind != api.ThreadKindChat || durable[0].Request.Body != "Quick human alignment note" || len(durable[0].Request.Mentions) != 0 {
		t.Fatalf("durable[0] (/chat) = %+v", durable[0].Request)
	}

	// 2. /steer -> kind: prompt, meta.intent = "steer", mentions active service
	if durable[1].Request.Kind != api.ThreadKindPrompt ||
		durable[1].Request.Meta["intent"] != "steer" ||
		durable[1].Request.Body != "Prefer stdlib over third-party deps" ||
		len(durable[1].Request.Mentions) != 1 || durable[1].Request.Mentions[0] != "service/opencode-primary" {
		t.Fatalf("durable[1] (/steer) = %+v", durable[1].Request)
	}

	// 3. /pause -> kind: prompt, meta.intent = "pause", mentions active service
	if durable[2].Request.Kind != api.ThreadKindPrompt ||
		durable[2].Request.Meta["intent"] != "pause" ||
		durable[2].Request.Body != "Hold while we review schema" ||
		len(durable[2].Request.Mentions) != 1 || durable[2].Request.Mentions[0] != "service/opencode-primary" {
		t.Fatalf("durable[2] (/pause) = %+v", durable[2].Request)
	}

	// 4. @claude-worker -> kind: prompt, mentions service/claude-worker
	if durable[3].Request.Kind != api.ThreadKindPrompt ||
		durable[3].Request.Body != "Implement the retry policy" ||
		len(durable[3].Request.Mentions) != 1 || durable[3].Request.Mentions[0] != "service/claude-worker" {
		t.Fatalf("durable[3] (@claude-worker) = %+v", durable[3].Request)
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

func TestTaskChatMidTurnControlCommandsNonBlocking(t *testing.T) {
	now := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)

	t.Run("steer_chat_and_pause_work_immediately_while_turn_is_active", func(t *testing.T) {
		eventStream := newTrackedEventStream()
		threadStream := newTrackedThreadStream()

		var (
			mu           sync.Mutex
			startCalls   int
			restartCalls int
			msgs         = []api.ThreadMessage{{Author: "human-1", At: now, Body: "Initial spec"}}
		)
		turnStartedCh := make(chan struct{}, 1)

		tr := &threadScriptedTransport{
			streamingScriptedTransport: &streamingScriptedTransport{
				scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					mu.Lock()
					defer mu.Unlock()
					switch inv.Operation {
					case "thread.read":
						body, _ := json.Marshal(api.ThreadReadResult{
							ThreadID: "task-midturn", Title: "Mid-turn control", State: "open",
							ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
							Messages: append([]api.ThreadMessage(nil), msgs...),
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "pipeline.list":
						body, _ := json.Marshal(api.PipelineListResult{})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "pipeline.apply":
						body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-mid", Version: 1})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "thread.comment":
						var req api.ThreadCommentRequest
						_ = json.Unmarshal(inv.Request.Input, &req)
						msgs = append(msgs, api.ThreadMessage{Author: "human-1", At: now.Add(time.Second), Body: req.Body})
						body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "thread.start":
						startCalls++
						select {
						case turnStartedCh <- struct{}{}:
						default:
						}
						// Intentionally do NOT emit execution.succeeded yet — keep the turn active!
						body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-mid-1", LifecycleVersion: 2})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "thread.restart":
						restartCalls++
						t.Errorf("thread.restart must not be called while a turn is already active")
						return api.Result{}, errors.New("unexpected restart")
					case "execution.inspect":
						body, _ := json.Marshal(api.ExecutionInspectResult{
							ExecutionID: "exec-mid-1", ThreadID: "task-midturn", State: "succeeded", Version: 2,
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					default:
						t.Fatalf("unexpected RPC %s", inv.Operation)
						return api.Result{}, nil
					}
				}},
				streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
					return eventStream, nil
				},
			},
			threadFn: func(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
				return threadStream, nil
			},
		}

		pr, pw := io.Pipe()
		ports, _, _ := testPorts(tr)
		out := newSyncNotifyWriter()
		errOut := newSyncNotifyWriter()
		ports.Out = out
		ports.Err = errOut
		ports.In = pr

		done := make(chan int, 1)
		go func() {
			done <- cli.Run(context.Background(), testConfig(), []string{
				"thread", "chat", "task-midturn", "--service", "opencode-primary",
			}, ports)
		}()

		// 1. Start a turn that remains in-flight.
		_, _ = fmt.Fprintln(pw, "Implement checkout retry")
		select {
		case <-turnStartedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for turn start")
		}
		out.waitFor(t, "turn started (execution=exec-mid-1", 2*time.Second)

		// 2. Concurrent plain prompt and /run must be refused cleanly with actionable hint.
		_, _ = fmt.Fprintln(pw, "Second concurrent prompt")
		errOut.waitFor(t, "already active", 2*time.Second)
		_, _ = fmt.Fprintln(pw, "/run deploy-stage")

		// 3. Mid-turn /steer, /chat, and /pause on the SAME stdin must succeed immediately
		//    BEFORE execution.succeeded is ever emitted!
		_, _ = fmt.Fprintln(pw, "/steer Use exponential backoff with jitter")
		out.waitFor(t, "steer sent (seq=", 2*time.Second)

		_, _ = fmt.Fprintln(pw, "/chat Checking logs with teammate")
		out.waitFor(t, "chat posted (seq=", 2*time.Second)

		_, _ = fmt.Fprintln(pw, "/pause Hold edits until review")
		out.waitFor(t, "pause sent (seq=", 2*time.Second)

		// 4. Now complete the active execution and verify final outcome renders cleanly.
		mu.Lock()
		msgs = append(msgs, api.ThreadMessage{
			Author: "opencode-primary",
			At:     now.Add(5 * time.Second),
			Body:   "Paused cleanly after mid-turn controls.",
		})
		mu.Unlock()
		eventStream.ch <- api.StreamEvent{
			ID: "mid-done-1", Sequence: 1, Type: "execution.succeeded",
			At: now.Add(5 * time.Second), SubjectID: "exec-mid-1",
			Data: json.RawMessage(`{"execution_id":"exec-mid-1","thread_id":"task-midturn"}`),
		}
		out.waitFor(t, "Paused cleanly after mid-turn controls.", 2*time.Second)

		_, _ = fmt.Fprintln(pw, "/quit")
		_ = pw.Close()

		select {
		case code := <-done:
			if code != cli.ExitSuccess {
				t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
			}
		case <-time.After(2 * time.Second):
			t.Fatal("task chat mid-turn control test timed out")
		}

		if !eventStream.closedFlag.Load() || !threadStream.closedFlag.Load() {
			t.Fatalf("streams not closed: event=%v thread=%v", eventStream.closedFlag.Load(), threadStream.closedFlag.Load())
		}
		if eventStream.inNext.Load() != 0 || threadStream.inNext.Load() != 0 {
			t.Fatalf("leaked stream reader goroutines: event=%d thread=%d", eventStream.inNext.Load(), threadStream.inNext.Load())
		}

		mu.Lock()
		gotStarts := startCalls
		gotRestarts := restartCalls
		mu.Unlock()
		if gotStarts != 1 || gotRestarts != 0 {
			t.Fatalf("startCalls=%d restartCalls=%d; want 1, 0", gotStarts, gotRestarts)
		}

		stderr := errOut.String()
		if strings.Count(stderr, "already active") < 2 {
			t.Fatalf("expected 2 concurrent turn refusals on stderr (plain prompt + /run); got:\n%s", stderr)
		}
		if !strings.Contains(stderr, "/steer") || !strings.Contains(stderr, "/pause") {
			t.Fatalf("stderr refusal missing /steer or /pause hint:\n%s", stderr)
		}

		var durable []api.ThreadPublishRequest
		for _, pub := range tr.snapshotPublished() {
			if !pub.Ephemeral {
				durable = append(durable, pub.Request)
			}
		}
		// Expect 4 durable frames: initial prompt, /steer, /chat, /pause.
		if len(durable) != 4 {
			t.Fatalf("durable publishes = %d; want 4 (%+v)", len(durable), durable)
		}
		if durable[1].Kind != api.ThreadKindPrompt || durable[1].Meta["intent"] != "steer" ||
			durable[1].Body != "Use exponential backoff with jitter" ||
			len(durable[1].Mentions) != 1 || durable[1].Mentions[0] != "service/opencode-primary" {
			t.Fatalf("durable[1] (/steer) = %+v", durable[1])
		}
		if durable[2].Kind != api.ThreadKindChat || durable[2].Body != "Checking logs with teammate" {
			t.Fatalf("durable[2] (/chat) = %+v", durable[2])
		}
		if durable[3].Kind != api.ThreadKindPrompt || durable[3].Meta["intent"] != "pause" ||
			durable[3].Body != "Hold edits until review" ||
			len(durable[3].Mentions) != 1 || durable[3].Mentions[0] != "service/opencode-primary" {
			t.Fatalf("durable[3] (/pause) = %+v", durable[3])
		}
	})

	t.Run("stdin_eof_waits_for_inflight_turn_completion", func(t *testing.T) {
		eventStream := newTrackedEventStream()
		var (
			mu   sync.Mutex
			msgs = []api.ThreadMessage{{Author: "human-1", At: now, Body: "Initial"}}
		)
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-eof-wait", Title: "EOF wait", State: "open",
						ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
						Messages: append([]api.ThreadMessage(nil), msgs...),
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.list":
					body, _ := json.Marshal(api.PipelineListResult{})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-eof", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.comment":
					var req api.ThreadCommentRequest
					_ = json.Unmarshal(inv.Request.Input, &req)
					msgs = append(msgs, api.ThreadMessage{Author: "human-1", At: now.Add(time.Second), Body: req.Body})
					body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					go func() {
						time.Sleep(30 * time.Millisecond)
						mu.Lock()
						msgs = append(msgs, api.ThreadMessage{
							Author: "opencode-primary",
							At:     now.Add(2 * time.Second),
							Body:   "Completed before EOF exit.",
						})
						mu.Unlock()
						eventStream.ch <- api.StreamEvent{
							ID: "eof-done-1", Sequence: 1, Type: "execution.succeeded",
							At: now.Add(2 * time.Second), SubjectID: "exec-eof-1",
							Data: json.RawMessage(`{"execution_id":"exec-eof-1","thread_id":"task-eof-wait"}`),
						}
					}()
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-eof-1", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-eof-1", ThreadID: "task-eof-wait", State: "succeeded", Version: 2,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Fatalf("unexpected op %s", inv.Operation)
					return api.Result{}, nil
				}
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				return eventStream, nil
			},
		}

		ports, out, errOut := testPorts(tr)
		ports.In = strings.NewReader("Run scripted single turn\n")
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "chat", "task-eof-wait", "--service", "opencode-primary",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "Completed before EOF exit.") {
			t.Fatalf("stdout missing async turn response on stdin EOF:\n%s", out.String())
		}
		if !eventStream.closedFlag.Load() || eventStream.inNext.Load() != 0 {
			t.Fatalf("event stream leak: closed=%v inNext=%d", eventStream.closedFlag.Load(), eventStream.inNext.Load())
		}
	})
}
