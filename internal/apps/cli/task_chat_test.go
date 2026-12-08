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
			startReq   api.TaskStartRequest
			commentReq api.TaskCommentRequest
			commentVer uint64
			stream            = newTrackedEventStream()
			taskMsgs          = []api.TaskMessage{{Author: "human-1", At: now, Body: "Initial context"}}
			contentVer uint64 = 1
			lifecycleV uint64 = 1
		)

		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				mu.Lock()
				defer mu.Unlock()
				switch inv.Operation {
				case "task.read":
					readCount++
					body, _ := json.Marshal(api.TaskReadResult{
						TaskID:           "task-42",
						Title:            "Implement checkout retry",
						State:            "open",
						ContentVersion:   contentVer,
						LifecycleVersion: lifecycleV,
						Initiator:        "human-1",
						Messages:         append([]api.TaskMessage(nil), taskMsgs...),
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "task.comment":
					_ = json.Unmarshal(inv.Request.Input, &commentReq)
					if inv.Request.ExpectedVersion != nil {
						commentVer = *inv.Request.ExpectedVersion
					}
					contentVer++
					taskMsgs = append(taskMsgs, api.TaskMessage{
						Author: "human-1",
						At:     now.Add(time.Second),
						Body:   commentReq.Body,
					})
					body, _ := json.Marshal(api.TaskCommentResult{
						ContentVersion:   contentVer,
						LifecycleVersion: lifecycleV,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					_ = json.Unmarshal(inv.Request.Input, &applyReq)
					applyKey = inv.Request.IdempotencyKey
					body, _ := json.Marshal(api.PipelineApplyResult{
						PipelineID: "pipe-turn-opencode",
						Version:    1,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "task.start":
					_ = json.Unmarshal(inv.Request.Input, &startReq)
					lifecycleV++
					// Simulate agent turn progress and reply asynchronously.
					taskMsgs = append(taskMsgs, api.TaskMessage{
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
							Data: json.RawMessage(`{"task_id":"task-999","service":"other","phase":"ignored"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-1", Sequence: 2, Type: "action.requested",
							At: now.Add(time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","action_name":"turn","assignment":"service/opencode-shop"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-2", Sequence: 3, Type: "observation.custom",
							At: now.Add(2 * time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","task_id":"task-42","service":"opencode-shop","mode":"implement","phase":"running","detail":"editing checkout.go"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-3", Sequence: 4, Type: "task.commented",
							At: now.Add(3 * time.Second), SubjectID: "task-42",
							Source: api.EventSource{Kind: "human", PrincipalID: "teammate-2"},
							Data:   json.RawMessage(`{"author":"teammate-2","body":"Looks great so far!"}`),
						}
						stream.ch <- api.StreamEvent{
							ID: "evt-4", Sequence: 5, Type: "execution.succeeded",
							At: now.Add(4 * time.Second), SubjectID: "exec-101",
							Data: json.RawMessage(`{"execution_id":"exec-101","task_id":"task-42"}`),
						}
					}()
					body, _ := json.Marshal(api.TaskStartResult{
						ExecutionID:      "exec-101",
						LifecycleVersion: lifecycleV,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "execution.inspect":
					body, _ := json.Marshal(api.ExecutionInspectResult{
						ExecutionID: "exec-101",
						TaskID:      "task-42",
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
			"task", "prompt", "task-42", "Add retry backoff",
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
		if commentReq.TaskID != "task-42" || commentReq.Body != "Add retry backoff" || commentVer != 1 {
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
			"completes_task: false",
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

		// Verify task.start inputs and completes_task=false.
		if startReq.PipelineID != "pipe-turn-opencode" {
			t.Fatalf("start pipeline_id = %q; want pipe-turn-opencode", startReq.PipelineID)
		}
		if startReq.CompletesTask == nil || *startReq.CompletesTask {
			t.Fatalf("start completes_task = %v; want false", startReq.CompletesTask)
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
			"[comment] teammate-2: Looks great so far!",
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
				Data: json.RawMessage(`{"execution_id":"exec-j1","task_id":"task-json"}`),
			},
		)
		var reads int
		tr := &streamingScriptedTransport{
			scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "task.read":
					reads++
					msgs := []api.TaskMessage{}
					if reads > 1 {
						msgs = []api.TaskMessage{
							{Author: "human-1", At: now, Body: "Explain auth"},
							{Author: "opencode-shop", At: now.Add(time.Second), Body: "Auth uses OIDC."},
						}
					}
					body, _ := json.Marshal(api.TaskReadResult{
						TaskID: "task-json", Title: "Explain", State: "open",
						ContentVersion: uint64(reads), LifecycleVersion: 1, Initiator: "human-1",
						Messages: msgs,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "task.comment":
					body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 2, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "pipeline.apply":
					body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "task.start":
					body, _ := json.Marshal(api.TaskStartResult{ExecutionID: "exec-j1", LifecycleVersion: 2})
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
			"task", "prompt", "task-json", "Explain auth",
			"--service", "opencode-shop",
			"--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		var parsed struct {
			TaskID      string            `json:"task_id"`
			ExecutionID string            `json:"execution_id"`
			State       string            `json:"state"`
			Messages    []api.TaskMessage `json:"messages"`
			Outputs     map[string]string `json:"outputs"`
		}
		if err := json.Unmarshal(out.Bytes(), &parsed); err != nil {
			t.Fatalf("stdout is not valid JSON: %v\nraw=%q", err, out.String())
		}
		if parsed.TaskID != "task-json" || parsed.ExecutionID != "exec-j1" || parsed.State != "succeeded" {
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
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "disabled-agent", State: "disabled", Roles: []string{}, Version: 1},
						{ServiceID: "opencode-primary", State: "enabled", Roles: []string{}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				var req api.PipelineApplyRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				appliedName = req.Name
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-auto", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.start":
				body, _ := json.Marshal(api.TaskStartResult{ExecutionID: "exec-auto", LifecycleVersion: 2})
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
			"task", "prompt", "task-1", "Hello", "--no-watch",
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

	t.Run("error_when_zero_enabled_services", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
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
			"task", "prompt", "task-1", "Hello", "--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		for _, want := range []string{"no enabled services", "opencode-off", "--service <name>"} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr missing %q:\n%s", want, errOut.String())
			}
		}
	})

	t.Run("error_when_multiple_enabled_services", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-1", Title: "T", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 2, LifecycleVersion: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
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
			"task", "prompt", "task-1", "Hello", "--no-watch",
		}, ports)
		if code != cli.ExitFailure {
			t.Fatalf("exit = %d; want %d", code, cli.ExitFailure)
		}
		for _, want := range []string{"multiple enabled services", "opencode-a, opencode-b", "--service <name>"} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr missing %q:\n%s", want, errOut.String())
			}
		}
	})
}

func TestTaskPromptPipelineStdinNoWatchAndRestartSemantics(t *testing.T) {
	t.Run("stdin_and_pipeline_uses_task_restart_when_open_with_current_execution", func(t *testing.T) {
		var (
			gotComment api.TaskCommentRequest
			gotRestart api.TaskRestartRequest
			restartCnt int
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID:           "task-7",
					Title:            "Ship v2",
					State:            "open",
					ContentVersion:   4,
					LifecycleVersion: 9,
					CurrentExecution: "exec-prev",
					Initiator:        "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				_ = json.Unmarshal(inv.Request.Input, &gotComment)
				body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 5, LifecycleVersion: 9})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.list":
				body, _ := json.Marshal(api.PipelineListResult{
					Pipelines: []api.PipelineSummaryView{
						{PipelineID: "pipe-release", Name: "release-stage", Version: 2},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.restart":
				restartCnt++
				_ = json.Unmarshal(inv.Request.Input, &gotRestart)
				if gotRestart.PipelineID == "release-stage" {
					return api.Result{}, &api.Error{Code: api.CodeNotFound, Message: "pipeline not found"}
				}
				body, _ := json.Marshal(api.TaskRestartResult{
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
			"task", "prompt", "task-7",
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
			{"missing_task_id", []string{"task", "prompt"}},
			{"missing_message", []string{"task", "prompt", "task-1"}},
			{"both_stdin_and_message", []string{"task", "prompt", "task-1", "hi", "--stdin"}},
			{"both_pipeline_and_service", []string{"task", "prompt", "task-1", "hi", "--pipeline", "p", "--service", "s"}},
			{"invalid_mode", []string{"task", "prompt", "task-1", "hi", "--mode", "yolo"}},
			{"invalid_session", []string{"task", "prompt", "task-1", "hi", "--session", "sticky"}},
			{"invalid_output", []string{"task", "prompt", "task-1", "hi", "--output", "xml"}},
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
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-retry", Title: "Retry", State: "open",
					ContentVersion: contentVer, LifecycleVersion: 2, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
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
				body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: contentVer, LifecycleVersion: 2})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "pipeline.apply":
				body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.start":
				body, _ := json.Marshal(api.TaskStartResult{ExecutionID: "exec-ok", LifecycleVersion: 3})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), testConfig(), []string{
			"task", "prompt", "task-retry", "Concurrent message",
			"--service", "opencode-shop",
			"--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if attempts != 4 {
			t.Fatalf("task.comment attempts = %d; want 4 (1 initial + 3 retries)", attempts)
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
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-fail", Title: "Retry", State: "open",
					ContentVersion: uint64(attempts + 1), LifecycleVersion: 1, Initiator: "human-1",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				attempts++
				return api.Result{}, fault.New(fault.VersionConflict, "conflict")
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), testConfig(), []string{
			"task", "prompt", "task-fail", "Concurrent message",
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

func TestEnsureTurnPipelineIdempotent(t *testing.T) {
	var (
		applyKeys  []string
		applyYAMLs []string
		applyNames []string
	)
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "task.read":
			body, _ := json.Marshal(api.TaskReadResult{
				TaskID: "task-idem", Title: "Idem", State: "open",
				ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "task.comment":
			body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: 2, LifecycleVersion: 1})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "pipeline.apply":
			var req api.PipelineApplyRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				t.Fatalf("unmarshal pipeline.apply: %v", err)
			}
			applyKeys = append(applyKeys, inv.Request.IdempotencyKey)
			applyYAMLs = append(applyYAMLs, string(req.YAML))
			applyNames = append(applyNames, req.Name)
			body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-svc", Version: 1})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "task.start":
			body, _ := json.Marshal(api.TaskStartResult{ExecutionID: "exec-1", LifecycleVersion: 2})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected op %s", inv.Operation)
			return api.Result{}, nil
		}
	}}

	cfg := testConfig()
	for i := 0; i < 2; i++ {
		ports, _, errOut := testPorts(transport)
		code := cli.Run(context.Background(), cfg, []string{
			"task", "prompt", "task-idem", fmt.Sprintf("turn %d", i+1),
			"--service", "opencode-dev",
			"--no-watch",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("run %d exit = %d; stderr=%q", i+1, code, errOut.String())
		}
	}

	if len(applyKeys) != 2 {
		t.Fatalf("pipeline.apply calls = %d; want 2", len(applyKeys))
	}
	if applyNames[0] != "_kodema-turn-opencode-dev" || applyNames[0] != applyNames[1] {
		t.Fatalf("pipeline names = %v", applyNames)
	}
	if applyKeys[0] != applyKeys[1] {
		t.Fatalf("idempotency keys differ across runs: %q vs %q", applyKeys[0], applyKeys[1])
	}
	if applyYAMLs[0] != applyYAMLs[1] {
		t.Fatalf("generated YAML differs across runs")
	}
	if !strings.Contains(applyYAMLs[0], "completes_task: false") || !strings.Contains(applyYAMLs[0], "request: service/opencode-dev") {
		t.Fatalf("generated YAML missing required fields:\n%s", applyYAMLs[0])
	}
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
		runPipelineReq api.TaskRestartRequest
		msgs           = []api.TaskMessage{
			{Author: "human-1", At: now, Body: "Initial thread message"},
		}
	)

	tr := &streamingScriptedTransport{
		scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			mu.Lock()
			defer mu.Unlock()
			switch inv.Operation {
			case "task.read":
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID:           "task-chat-1",
					Title:            "Interactive thread",
					Description:      "Test all slash commands",
					State:            "open",
					ContentVersion:   contentVer,
					LifecycleVersion: lifecycleVer,
					SelectedPipeline: selectedPipe,
					CurrentExecution: currentExec,
					Initiator:        "human-1",
					Messages:         append([]api.TaskMessage(nil), msgs...),
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.comment":
				var req api.TaskCommentRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				commentsPosted = append(commentsPosted, req.Body)
				contentVer++
				msgs = append(msgs, api.TaskMessage{
					Author: "human-1",
					At:     now.Add(time.Duration(contentVer) * time.Second),
					Body:   req.Body,
				})
				body, _ := json.Marshal(api.TaskCommentResult{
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
			case "task.start":
				var req api.TaskStartRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				execCounter++
				execID := fmt.Sprintf("exec-chat-%d", execCounter)
				currentExec = execID
				selectedPipe = req.PipelineID
				lifecycleVer++
				if mode := req.Inputs["mode"]; mode != "" {
					turnModes = append(turnModes, mode)
				}
				msgs = append(msgs, api.TaskMessage{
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
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"task_id":"task-chat-1","service":"opencode-chat","mode":%q,"phase":"thinking"}`, id, mode)),
					}
					stream.ch <- api.StreamEvent{
						ID: fmt.Sprintf("done-%d", s+1), Sequence: s + 1, Type: "execution.succeeded",
						At: now, SubjectID: id,
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"task_id":"task-chat-1"}`, id)),
					}
				}(execID, seq, req.Inputs["mode"])
				body, _ := json.Marshal(api.TaskStartResult{ExecutionID: execID, LifecycleVersion: lifecycleVer})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "task.restart":
				var req api.TaskRestartRequest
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
					msgs = append(msgs, api.TaskMessage{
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
						Data: json.RawMessage(fmt.Sprintf(`{"execution_id":%q,"task_id":"task-chat-1"}`, id)),
					}
				}(execID, seq)
				body, _ := json.Marshal(api.TaskRestartResult{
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
					TaskID:      "task-chat-1",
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

	script := strings.Join([]string{
		"/note Leaving a human note only",
		"/mode invalid-mode",
		"/mode plan",
		"Draft an architecture plan",
		"@agent Refine edge cases",
		"/run deploy-stage env=staging region=us-east",
		"/status",
		"/quit",
	}, "\n") + "\n"

	ports, out, errOut := testPorts(tr)
	ports.In = strings.NewReader(script)
	cfg := testConfig()

	code := cli.Run(context.Background(), cfg, []string{
		"task", "chat", "task-chat-1", "--repo", "shop/web",
	}, ports)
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
		"Task task-chat-1: Interactive thread",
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
			if inv.Operation != "task.read" {
				t.Fatalf("unexpected op %s", inv.Operation)
			}
			body, _ := json.Marshal(api.TaskReadResult{
				TaskID: "task-eof", Title: "EOF task", State: "open",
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
	code := cli.Run(context.Background(), testConfig(), []string{"task", "chat", "task-eof"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
	}
	if !stream.closedFlag.Load() {
		t.Fatal("SSE stream was not closed on EOF")
	}
	if active := stream.inNext.Load(); active != 0 {
		t.Fatalf("SSE reader goroutines still active = %d; want 0", active)
	}
	if !strings.Contains(out.String(), "Task task-eof: EOF task") {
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
				if inv.Operation != "task.read" {
					t.Fatalf("unexpected op %s", inv.Operation)
				}
				body, _ := json.Marshal(api.TaskReadResult{
					TaskID: "task-watch", Title: "Watch thread", State: "open",
					ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
					CurrentExecution: "exec-w1",
					Messages:         []api.TaskMessage{{Author: "alice", At: now, Body: "Opening note"}},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			}},
			streamFn: func(_ context.Context, _ client.EventStreamRequest) (client.EventStream, error) {
				go func() {
					stream.ch <- api.StreamEvent{
						ID: "w1", Sequence: 1, Type: "task.commented",
						At: now.Add(time.Second), SubjectID: "task-watch",
						Source: api.EventSource{Kind: "human", PrincipalID: "bob"},
						Data:   json.RawMessage(`{"author":"bob","body":"Watching live!"}`),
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
		code := cli.Run(ctx, testConfig(), []string{"task", "chat", "task-watch", "--watch"}, ports)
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
			"Task task-watch: Watch thread",
			"Opening note",
			"[comment] bob: Watching live!",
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
				case "task.read":
					body, _ := json.Marshal(api.TaskReadResult{
						TaskID: "task-race", Title: "Race test", State: "open",
						ContentVersion: contentVer, LifecycleVersion: 1, Initiator: "human-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "task.comment":
					contentVer++
					body, _ := json.Marshal(api.TaskCommentResult{ContentVersion: contentVer, LifecycleVersion: 1})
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
					Type:      "task.commented",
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

		code := cli.Run(context.Background(), testConfig(), []string{"task", "chat", "task-race"}, ports)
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
		{[]string{"task", "--help"}, []string{"prompt", "chat"}},
		{[]string{"task", "prompt", "--help"}, []string{"--stdin", "--service", "--mode", "--pipeline", "--repo", "--base-ref", "--session", "--no-watch", "--output"}},
		{[]string{"task", "chat", "--help"}, []string{"--service", "--mode", "--repo", "--base-ref", "--session", "--watch", "/note", "/mode", "/run", "/status", "/quit"}},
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
