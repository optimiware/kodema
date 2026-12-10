package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
)

type reviewLifecycleTransport struct {
	respond func(api.Invocation) (api.Result, error)
}

func (tr *reviewLifecycleTransport) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	return tr.respond(inv)
}

func TestCLITaskCompleteParentAndCompletesThreadFlags(t *testing.T) {
	t.Run("task complete auto-fetches version and sends reason", func(t *testing.T) {
		var seenOps []string
		var completeReq api.ThreadCompleteRequest
		var completeVersion uint64

		transport := &reviewLifecycleTransport{
			respond: func(inv api.Invocation) (api.Result, error) {
				seenOps = append(seenOps, inv.Operation)
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID:         "task-1",
						ParentID:         "task-parent",
						Title:            "Child",
						State:            "open",
						ContentVersion:   1,
						LifecycleVersion: 4,
						Initiator:        "user-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.complete":
					if inv.Request.ExpectedVersion != nil {
						completeVersion = *inv.Request.ExpectedVersion
					}
					_ = json.Unmarshal(inv.Request.Input, &completeReq)
					body, _ := json.Marshal(api.ThreadCompleteResult{LifecycleVersion: 5})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Fatalf("unexpected operation %q", inv.Operation)
					return api.Result{}, nil
				}
			},
		}

		var out, errOut bytes.Buffer
		code := cli.Run(context.Background(), cli.Config{ServerURL: "https://kodema.example"},
			[]string{"thread", "complete", "task-1", "--reason", "all stages verified"},
			cli.Ports{Out: &out, Err: &errOut, Client: transport})
		if code != cli.ExitSuccess {
			t.Fatalf("task complete exit = %d; stderr=%q", code, errOut.String())
		}
		if len(seenOps) != 2 || seenOps[0] != "thread.read" || seenOps[1] != "thread.complete" {
			t.Fatalf("operations = %v; want [thread.read thread.complete]", seenOps)
		}
		if completeVersion != 4 || completeReq.ThreadID != "task-1" || completeReq.Reason != "all stages verified" {
			t.Fatalf("thread.complete sent ver=%d req=%+v", completeVersion, completeReq)
		}
		if !strings.Contains(out.String(), "completed thread task-1 (lifecycle_version=5)") {
			t.Fatalf("stdout = %q", out.String())
		}
	})

	t.Run("task complete respects explicit --version without extra read", func(t *testing.T) {
		var calls int
		var gotVer uint64
		transport := &reviewLifecycleTransport{
			respond: func(inv api.Invocation) (api.Result, error) {
				calls++
				if inv.Operation != "thread.complete" {
					t.Fatalf("unexpected op %q", inv.Operation)
				}
				if inv.Request.ExpectedVersion != nil {
					gotVer = *inv.Request.ExpectedVersion
				}
				body, _ := json.Marshal(api.ThreadCompleteResult{LifecycleVersion: 8})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			},
		}
		var out, errOut bytes.Buffer
		code := cli.Run(context.Background(), cli.Config{ServerURL: "https://kodema.example"},
			[]string{"thread", "complete", "task-1", "--version", "7"},
			cli.Ports{Out: &out, Err: &errOut, Client: transport})
		if code != cli.ExitSuccess || calls != 1 || gotVer != 7 {
			t.Fatalf("code=%d calls=%d ver=%d stderr=%q", code, calls, gotVer, errOut.String())
		}
	})

	t.Run("task create/run/list/show parent and completes-task flags", func(t *testing.T) {
		var createdReq api.ThreadCreateRequest
		var runReq api.ThreadCreateAndStartRequest
		var startReq api.ThreadStartRequest
		var restartReq api.ThreadRestartRequest
		var listReq api.ThreadListRequest

		transport := &reviewLifecycleTransport{
			respond: func(inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.create":
					_ = json.Unmarshal(inv.Request.Input, &createdReq)
					body, _ := json.Marshal(api.ThreadCreateResult{ThreadID: "task-c1", ContentVersion: 1, LifecycleVersion: 1})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.create_and_start":
					_ = json.Unmarshal(inv.Request.Input, &runReq)
					body, _ := json.Marshal(api.ThreadCreateAndStartResult{ThreadID: "task-c2", ExecutionID: "exec-2", LifecycleVersion: 2})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.start":
					_ = json.Unmarshal(inv.Request.Input, &startReq)
					body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-3", LifecycleVersion: 3})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.restart":
					_ = json.Unmarshal(inv.Request.Input, &restartReq)
					body, _ := json.Marshal(api.ThreadRestartResult{ExecutionID: "exec-4", LifecycleVersion: 4})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.list":
					_ = json.Unmarshal(inv.Request.Input, &listReq)
					body, _ := json.Marshal(api.ThreadListResult{Threads: []api.ThreadSummaryView{
						{ThreadID: "task-c1", ParentID: "task-p1", Title: "Child 1", State: "open", ContentVersion: 1, LifecycleVersion: 1},
					}})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "task-c1", ParentID: "task-p1", Title: "Child 1", State: "open",
						ContentVersion: 1, LifecycleVersion: 2, Initiator: "user-1",
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					t.Fatalf("unexpected op %q", inv.Operation)
					return api.Result{}, nil
				}
			},
		}

		cfg := cli.Config{ServerURL: "https://kodema.example", Project: "proj-1"}
		var out, errOut bytes.Buffer
		if code := cli.Run(context.Background(), cfg, []string{"thread", "create", "--title", "Child 1", "--parent", "task-p1"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task create failed: %s", errOut.String())
		}
		if createdReq.ParentID != "task-p1" {
			t.Fatalf("thread.create ParentID = %q; want task-p1", createdReq.ParentID)
		}

		if code := cli.Run(context.Background(), cfg, []string{"thread", "run", "--title", "Child 2", "--parent", "task-p1", "--pipeline", "pipe-1", "--no-complete"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task run failed: %s", errOut.String())
		}
		if runReq.ParentID != "task-p1" || runReq.CompletesThread == nil || *runReq.CompletesThread {
			t.Fatalf("thread.create_and_start req = %+v; want parent=task-p1 completes_thread=false", runReq)
		}

		if code := cli.Run(context.Background(), cfg, []string{"thread", "start", "task-c1", "--expected-version", "2", "--completes-thread=false"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task start failed: %s", errOut.String())
		}
		if startReq.CompletesThread == nil || *startReq.CompletesThread {
			t.Fatalf("thread.start CompletesThread = %v; want false", startReq.CompletesThread)
		}

		if code := cli.Run(context.Background(), cfg, []string{"thread", "restart", "task-c1", "--expected-version", "3", "--no-complete"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task restart failed: %s", errOut.String())
		}
		if restartReq.CompletesThread == nil || *restartReq.CompletesThread {
			t.Fatalf("thread.restart CompletesThread = %v; want false", restartReq.CompletesThread)
		}

		if code := cli.Run(context.Background(), cfg, []string{"thread", "list", "--parent", "task-p1"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task list failed: %s", errOut.String())
		}
		if listReq.ParentID != "task-p1" {
			t.Fatalf("thread.list ParentID = %q; want task-p1", listReq.ParentID)
		}

		out.Reset()
		if code := cli.Run(context.Background(), cfg, []string{"thread", "show", "task-c1"}, cli.Ports{Out: &out, Err: &errOut, Client: transport}); code != cli.ExitSuccess {
			t.Fatalf("task show failed: %s", errOut.String())
		}
		if !strings.Contains(out.String(), "parent_id\ttask-p1") {
			t.Fatalf("task show output missing parent_id:\n%s", out.String())
		}
	})
}

func TestCLIReviseAndRejectDecisionRevise(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"revise command", []string{"revise", "exec-1", "--reason", "Add tests for nil case"}},
		{"reject --decision revise", []string{"reject", "exec-1", "--decision", "revise", "--reason", "Add tests for nil case"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var resolvedReq api.ExecutionRequestResolveRequest
			transport := &reviewLifecycleTransport{
				respond: func(inv api.Invocation) (api.Result, error) {
					switch inv.Operation {
					case "execution.inspect":
						body, _ := json.Marshal(api.ExecutionInspectResult{
							ExecutionID: "exec-1",
							State:       "running",
							Version:     3,
							Actions: []api.ExecutionAction{
								{ActionID: "act-review", Index: 0, Name: "review", Kind: "request", State: "running", Version: 2, Assignment: "role/reviewer"},
							},
							Cleanup: api.ExecutionCleanup{State: "none"},
						})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					case "execution.request.resolve":
						_ = json.Unmarshal(inv.Request.Input, &resolvedReq)
						body, _ := json.Marshal(api.ExecutionRequestResolveResult{ExecutionVersion: 4, ActionVersion: 3})
						return api.Result{Operation: inv.Operation, Body: body}, nil
					default:
						t.Fatalf("unexpected op %q", inv.Operation)
						return api.Result{}, nil
					}
				},
			}
			var out, errOut bytes.Buffer
			code := cli.Run(context.Background(), cli.Config{ServerURL: "https://kodema.example"}, tc.args, cli.Ports{Out: &out, Err: &errOut, Client: transport})
			if code != cli.ExitSuccess {
				t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
			}
			if resolvedReq.Decision != "revise" || resolvedReq.Note != "Add tests for nil case" || resolvedReq.ActionID != "act-review" {
				t.Fatalf("resolve req = %+v; want decision=revise note='Add tests for nil case'", resolvedReq)
			}
			if !strings.Contains(out.String(), "decision=revise") {
				t.Fatalf("stdout = %q; want decision=revise", out.String())
			}
		})
	}
}
