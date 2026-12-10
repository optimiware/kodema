package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
)

func TestCLIExpectedBaseFromRefAcrossRunAndTaskCommands(t *testing.T) {
	t.Run("kodema run normalizes short branch and sends expected_base auto:<ref>", func(t *testing.T) {
		var gotReq api.PipelineStartRequest
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation != "pipeline.start" {
				t.Fatalf("unexpected operation %q", inv.Operation)
			}
			if err := json.Unmarshal(inv.Request.Input, &gotReq); err != nil {
				t.Fatalf("unmarshal pipeline.start: %v", err)
			}
			return api.Result{Operation: inv.Operation, Body: []byte(`{"execution_id":"exec-1","version":1}`)}, nil
		}}

		doc := []byte("inputs: [repository, expected_base]\nactions:\n  - name: build\n    image: alpine:3\n    commands: [echo ok]\n")
		path := filepath.Join(t.TempDir(), "deliver.yaml")
		ports, _, errOut := testPorts(transport)
		ports.Files.(*fakeFS).files[path] = doc
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		code := cli.Run(context.Background(), cfg, []string{
			"run", "--detach", path,
			"--input", "repository=git-shop-web",
			"--expected-base-from-ref", "main",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr = %q", code, errOut.String())
		}
		if gotReq.Inputs["repository"] != "git-shop-web" || gotReq.Inputs["expected_base"] != "auto:refs/heads/main" {
			t.Fatalf("pipeline.start inputs = %+v; want repository=git-shop-web expected_base=auto:refs/heads/main", gotReq.Inputs)
		}
	})

	t.Run("kodema thread run and create send expected_base auto:<ref>", func(t *testing.T) {
		for _, tc := range []struct {
			subcmd  string
			op      string
			refArg  string
			wantRef string
		}{
			{"create", "thread.create", "refs/heads/main", "auto:refs/heads/main"},
			{"run", "thread.create_and_start", "release/v1", "auto:refs/heads/release/v1"},
		} {
			t.Run(tc.subcmd, func(t *testing.T) {
				var gotInputs map[string]string
				transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					if inv.Operation != tc.op {
						t.Fatalf("unexpected operation %q; want %q", inv.Operation, tc.op)
					}
					var payload struct {
						Inputs map[string]string `json:"inputs"`
					}
					if err := json.Unmarshal(inv.Request.Input, &payload); err != nil {
						t.Fatalf("unmarshal %s: %v", tc.op, err)
					}
					gotInputs = payload.Inputs
					if tc.op == "thread.create" {
						return api.Result{Operation: inv.Operation, Body: []byte(`{"thread_id":"task-1","content_version":1,"lifecycle_version":1}`)}, nil
					}
					return api.Result{Operation: inv.Operation, Body: []byte(`{"thread_id":"task-1","execution_id":"exec-1","lifecycle_version":2}`)}, nil
				}}

				ports, _, errOut := testPorts(transport)
				cfg := testConfig()

				code := cli.Run(context.Background(), cfg, []string{
					"thread", tc.subcmd,
					"--title", "Ship fix",
					"--pipeline", "pipe-1",
					"--input", "repository=git-shop-web",
					"--expected-base-from-ref", tc.refArg,
				}, ports)
				if code != cli.ExitSuccess {
					t.Fatalf("exit = %d; stderr = %q", code, errOut.String())
				}
				if gotInputs["repository"] != "git-shop-web" || gotInputs["expected_base"] != tc.wantRef {
					t.Fatalf("%s inputs = %+v; want repository=git-shop-web expected_base=%s", tc.op, gotInputs, tc.wantRef)
				}
			})
		}
	})

	t.Run("kodema thread start and restart preserve existing task inputs when only --expected-base-from-ref is given", func(t *testing.T) {
		taskReadBody, _ := json.Marshal(api.ThreadReadResult{
			ThreadID:         "task-42",
			Title:            "Rebase work",
			State:            "open",
			ContentVersion:   1,
			LifecycleVersion: 4,
			SelectedPipeline: "pipe-deliver",
			Inputs: map[string]string{
				"repository": "git-shop-web",
				"target_ref": "refs/heads/main",
			},
			Initiator: "oidc-1",
		})

		for _, tc := range []struct {
			subcmd string
			op     string
		}{
			{"start", "thread.start"},
			{"restart", "thread.restart"},
		} {
			t.Run(tc.subcmd, func(t *testing.T) {
				var gotInputs map[string]string
				transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					switch inv.Operation {
					case "thread.read":
						return api.Result{Operation: inv.Operation, Body: taskReadBody}, nil
					case tc.op:
						var payload struct {
							Inputs map[string]string `json:"inputs"`
						}
						if err := json.Unmarshal(inv.Request.Input, &payload); err != nil {
							t.Fatalf("unmarshal %s: %v", tc.op, err)
						}
						gotInputs = payload.Inputs
						return api.Result{Operation: inv.Operation, Body: []byte(`{"execution_id":"exec-2","lifecycle_version":5}`)}, nil
					default:
						t.Fatalf("unexpected operation %q", inv.Operation)
						return api.Result{}, nil
					}
				}}

				ports, _, errOut := testPorts(transport)
				cfg := testConfig()

				argv := []string{"thread", tc.subcmd, "task-42", "--expected-base-from-ref", "main"}
				if tc.subcmd == "restart" {
					argv = append(argv, "--reason", "rebase")
				}
				code := cli.Run(context.Background(), cfg, argv, ports)
				if code != cli.ExitSuccess {
					t.Fatalf("exit = %d; stderr = %q", code, errOut.String())
				}
				if gotInputs["repository"] != "git-shop-web" || gotInputs["target_ref"] != "refs/heads/main" || gotInputs["expected_base"] != "auto:refs/heads/main" {
					t.Fatalf("%s inputs = %+v; want existing inputs preserved + expected_base=auto:refs/heads/main", tc.op, gotInputs)
				}
			})
		}

		t.Run("task start skips redundant thread.read when --expected-version and --input are both provided", func(t *testing.T) {
			taskReadCalls := 0
			var gotInputs map[string]string
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					taskReadCalls++
					return api.Result{Operation: inv.Operation}, nil
				case "thread.start":
					var req api.ThreadStartRequest
					if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
						t.Fatalf("unmarshal thread.start: %v", err)
					}
					gotInputs = req.Inputs
					return api.Result{Operation: inv.Operation, Body: []byte(`{"execution_id":"exec-9","lifecycle_version":4}`)}, nil
				default:
					t.Fatalf("unexpected operation %q", inv.Operation)
					return api.Result{}, nil
				}
			}}
			ports, _, errOut := testPorts(transport)
			cfg := testConfig()
			code := cli.Run(context.Background(), cfg, []string{
				"thread", "start", "task-42",
				"--expected-version", "3",
				"--input", "repository=git-shop-web",
				"--expected-base-from-ref", "main",
			}, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("exit = %d; stderr = %q", code, errOut.String())
			}
			if taskReadCalls != 0 {
				t.Fatalf("thread.read called %d times; want 0 when --expected-version and --input are both provided", taskReadCalls)
			}
			if gotInputs["repository"] != "git-shop-web" || gotInputs["expected_base"] != "auto:refs/heads/main" {
				t.Fatalf("gotInputs = %+v; want repository=git-shop-web and expected_base=auto:refs/heads/main", gotInputs)
			}
		})
	})

	t.Run("conflicts and invalid refs fail with ExitUsage", func(t *testing.T) {
		cases := []struct {
			name string
			argv []string
		}{
			{
				name: "run conflicts with --input expected_base",
				argv: []string{"run", "pipe.yaml", "--input", "expected_base=abc", "--expected-base-from-ref", "main"},
			},
			{
				name: "task run conflicts with --input expected_base",
				argv: []string{"thread", "run", "--title", "T", "--pipeline", "p", "--input", "expected_base=abc", "--expected-base-from-ref", "main"},
			},
			{
				name: "task start conflicts with --input expected_base",
				argv: []string{"thread", "start", "task-1", "--input", "expected_base=abc", "--expected-base-from-ref", "main"},
			},
			{
				name: "task restart conflicts with --input-from-output expected_base",
				argv: []string{"thread", "restart", "task-1", "--input-from-output", "expected_base=step.base", "--expected-base-from-ref", "main"},
			},
			{
				name: "empty ref",
				argv: []string{"thread", "run", "--title", "T", "--pipeline", "p", "--expected-base-from-ref", ""},
			},
			{
				name: "traversal ref",
				argv: []string{"thread", "run", "--title", "T", "--pipeline", "p", "--expected-base-from-ref", "refs/heads/a..b"},
			},
			{
				name: "whitespace ref",
				argv: []string{"thread", "run", "--title", "T", "--pipeline", "p", "--expected-base-from-ref", "bad ref"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var out, errOut bytes.Buffer
				ports := cli.Ports{Out: &out, Err: &errOut}
				cfg := testConfig()
				code := cli.Run(context.Background(), cfg, tc.argv, ports)
				if code != cli.ExitUsage {
					t.Fatalf("%s: exit = %d; want %d (stderr=%q)", tc.name, code, cli.ExitUsage, errOut.String())
				}
			})
		}
	})

	t.Run("help documents --expected-base-from-ref", func(t *testing.T) {
		for _, topic := range [][]string{
			{"help", "run"},
			{"help", "thread"},
			{"help", "thread", "create"},
			{"help", "thread", "run"},
			{"help", "thread", "start"},
			{"help", "thread", "restart"},
		} {
			var out, errOut bytes.Buffer
			ports := cli.Ports{Out: &out, Err: &errOut}
			code := cli.Run(context.Background(), cli.Config{}, topic, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("%v exit = %d; stderr = %q", topic, code, errOut.String())
			}
			if !strings.Contains(out.String(), "--expected-base-from-ref") {
				t.Fatalf("%v help output missing --expected-base-from-ref:\n%s", topic, out.String())
			}
		}
	})
}
