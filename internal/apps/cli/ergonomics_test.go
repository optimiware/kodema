package cli_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/fault"
)

// TestRunCancelAutoFetchesVersion pins `kodema cancel <exec-id>`: when
// --expected-version is omitted, it reads the execution version via
// execution.inspect, generates an idempotency key, and invokes execution.cancel.
func TestRunCancelAutoFetchesVersion(t *testing.T) {
	transport := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
		switch idx {
		case 0:
			if inv.Operation != "execution.inspect" {
				t.Fatalf("call 0 = %s; want execution.inspect", inv.Operation)
			}
			body, _ := json.Marshal(map[string]any{
				"execution_id": "exec-42",
				"state":        "running",
				"version":      7,
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case 1:
			if inv.Operation != "execution.cancel" {
				t.Fatalf("call 1 = %s; want execution.cancel", inv.Operation)
			}
			if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 7 {
				t.Fatalf("expected_version = %v; want 7", inv.Request.ExpectedVersion)
			}
			if inv.Request.IdempotencyKey == "" {
				t.Fatal("missing auto-generated idempotency_key")
			}
			var req api.ExecutionCancelRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				t.Fatalf("decode cancel input: %v", err)
			}
			if req.ExecutionID != "exec-42" {
				t.Fatalf("execution_id = %q; want exec-42", req.ExecutionID)
			}
			body, _ := json.Marshal(api.ExecutionCancelResult{ExecutionVersion: 8})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected call %d", idx)
			return api.Result{}, nil
		}
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{"cancel", "exec-42"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
	}
	if !strings.Contains(out.String(), "cancelled execution exec-42 (execution_version=8)") {
		t.Fatalf("stdout = %q", out.String())
	}

	// With explicit --expected-version and --output json, skips execution.inspect.
	explicitTransport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		if inv.Operation != "execution.cancel" {
			t.Fatalf("op = %s; want execution.cancel", inv.Operation)
		}
		if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 3 {
			t.Fatalf("expected_version = %v; want 3", inv.Request.ExpectedVersion)
		}
		body, _ := json.Marshal(api.ExecutionCancelResult{ExecutionVersion: 4})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	}}
	ports, out, errOut = testPorts(explicitTransport)
	code = cli.Run(context.Background(), cfg, []string{"cancel", "exec-42", "--expected-version", "3", "--output", "json"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("explicit cancel exit = %d; stderr=%q", code, errOut.String())
	}
	var res api.ExecutionCancelResult
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.ExecutionVersion != 4 {
		t.Fatalf("json output = %q, err=%v", out.String(), err)
	}
}

// TestRunPipelineListAndTaskRunByPipelineName pins `kodema pipeline list` and
// resolving pipeline names in `kodema thread run --pipeline <name>`.
func TestRunPipelineListAndTaskRunByPipelineName(t *testing.T) {
	t.Run("pipeline list table and json", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation != "pipeline.list" {
				t.Fatalf("op = %s; want pipeline.list", inv.Operation)
			}
			body, _ := json.Marshal(api.PipelineListResult{
				Pipelines: []api.PipelineSummaryView{
					{PipelineID: "pipeline-0001", Name: "build", Version: 2},
					{PipelineID: "pipeline-0002", Name: "deploy", Version: 5},
				},
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		}}
		ports, out, errOut := testPorts(transport)
		cfg := testConfig()
		cfg.Output = cli.OutputTable
		code := cli.Run(context.Background(), cfg, []string{"pipeline", "list"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		for _, want := range []string{"PIPELINE", "NAME", "VERSION", "pipeline-0001", "build", "2", "pipeline-0002", "deploy", "5"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("pipeline list table missing %q:\n%s", want, out.String())
			}
		}

		ports, out, errOut = testPorts(transport)
		code = cli.Run(context.Background(), cfg, []string{"pipeline", "list", "--output", "json"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("json exit = %d; stderr=%q", code, errOut.String())
		}
		var listRes api.PipelineListResult
		if err := json.Unmarshal(out.Bytes(), &listRes); err != nil || len(listRes.Pipelines) != 2 {
			t.Fatalf("pipeline list json = %q, err=%v", out.String(), err)
		}
	})

	t.Run("task run resolves pipeline name via pipeline.list", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
			switch idx {
			case 0:
				if inv.Operation != "thread.create_and_start" {
					t.Fatalf("call 0 = %s; want thread.create_and_start", inv.Operation)
				}
				return api.Result{}, fault.New(fault.NotFound, "pipeline not found")
			case 1:
				if inv.Operation != "pipeline.list" {
					t.Fatalf("call 1 = %s; want pipeline.list", inv.Operation)
				}
				body, _ := json.Marshal(api.PipelineListResult{
					Pipelines: []api.PipelineSummaryView{
						{PipelineID: "pipeline-abcd1234", Name: "release", Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case 2:
				if inv.Operation != "thread.create_and_start" {
					t.Fatalf("call 2 = %s; want thread.create_and_start", inv.Operation)
				}
				var req api.ThreadCreateAndStartRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					t.Fatalf("unmarshal req: %v", err)
				}
				if req.PipelineID != "pipeline-abcd1234" {
					t.Fatalf("resolved pipeline_id = %q; want pipeline-abcd1234", req.PipelineID)
				}
				body, _ := json.Marshal(api.ThreadCreateAndStartResult{
					ThreadID:         "task-1",
					ExecutionID:      "exec-1",
					LifecycleVersion: 2,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected call %d", idx)
				return api.Result{}, nil
			}
		}}
		ports, out, errOut := testPorts(transport)
		cfg := testConfig()
		cfg.Output = cli.OutputTable
		code := cli.Run(context.Background(), cfg, []string{
			"thread", "run", "--title", "Ship v1", "--pipeline", "release", "--input", "env=prod",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("task run exit = %d; stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "exec-1") {
			t.Fatalf("stdout = %q", out.String())
		}
	})
}

// TestRunExecutionList pins `kodema execution list` pagination, filtering, and
// table/JSON rendering.
func TestRunExecutionList(t *testing.T) {
	transport := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
		if inv.Operation != "execution.list" {
			t.Fatalf("op = %s; want execution.list", inv.Operation)
		}
		var req api.ExecutionListRequest
		if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
			t.Fatalf("decode req: %v", err)
		}
		if req.ProjectID != "shop" || req.State != "running" {
			t.Fatalf("req = %+v; want project=shop state=running", req)
		}
		if idx == 0 {
			body, _ := json.Marshal(api.ExecutionListResult{
				Executions: []api.ExecutionSummary{
					{ExecutionID: "exec-1", ThreadID: "task-1", PipelineID: "pipeline-1", State: "running", Version: 2},
				},
				NextCursor: "cur-2",
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		}
		body, _ := json.Marshal(api.ExecutionListResult{
			Executions: []api.ExecutionSummary{
				{ExecutionID: "exec-2", State: "running", Version: 1},
			},
		})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{"execution", "list", "--state", "running"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
	}
	for _, want := range []string{"EXECUTION", "STATE", "VERSION", "THREAD", "PIPELINE", "exec-1", "task-1", "pipeline-1", "exec-2"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("execution list missing %q:\n%s", want, out.String())
		}
	}
}

// TestRunServiceAndSecretSubcommands pins `kodema service` and `kodema secret`
// workflows including auto-version lookup and secret non-echoing.
func TestRunServiceAndSecretSubcommands(t *testing.T) {
	t.Run("service create, list, credential issue/rotate/revoke", func(t *testing.T) {
		token := "kodsvc.test-token"
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "service.create":
				var req api.ServiceCreateRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.ServiceID != "ci-bot" || req.ProjectID != "shop" || req.Roles == nil {
					t.Fatalf("service.create req = %+v", req)
				}
				body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: "ci-bot", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "ci-bot", State: "enabled", Roles: []string{"engineer"}, Version: 3},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.credential.issue":
				if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 3 {
					t.Fatalf("issue expected_version = %v; want 3", inv.Request.ExpectedVersion)
				}
				var req api.ServiceCredentialIssueRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.ServiceID != "ci-bot" || req.TTLSeconds != 7200 {
					t.Fatalf("issue req = %+v; want ttl_seconds=7200", req)
				}
				body, _ := json.Marshal(api.ServiceCredentialIssueResult{State: "current", Version: 4, Token: &token})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.credential.rotate":
				if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 3 {
					t.Fatalf("rotate expected_version = %v; want 3", inv.Request.ExpectedVersion)
				}
				body, _ := json.Marshal(api.ServiceCredentialRotateResult{State: "current", Version: 5, Token: &token})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.credential.revoke":
				if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 3 {
					t.Fatalf("revoke expected_version = %v; want 3", inv.Request.ExpectedVersion)
				}
				invFlag := true
				body, _ := json.Marshal(api.ServiceCredentialRevokeResult{Version: 6, Invalidated: &invFlag})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		ports, out, errOut := testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "create", "ci-bot", "--role", "engineer"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service create exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "ci-bot") {
			t.Fatalf("service create stdout = %q", out.String())
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "list"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service list exit=%d stderr=%q", code, errOut.String())
		}
		for _, want := range []string{"SERVICE", "STATE", "ROLES", "VERSION", "ci-bot", "enabled", "engineer", "3"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("service list missing %q:\n%s", want, out.String())
			}
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "credential", "issue", "ci-bot", "--ttl", "2h"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service credential issue exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), token) {
			t.Fatalf("service credential issue stdout = %q", out.String())
		}

		ports, _, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "credential", "rotate", "ci-bot", "--ttl-seconds", "1800"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service credential rotate exit=%d stderr=%q", code, errOut.String())
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "credential", "revoke", "ci-bot"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service credential revoke exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "invalidated\ttrue") {
			t.Fatalf("service credential revoke stdout = %q", out.String())
		}
	})

	t.Run("service create/list/update --capability preserves unrelated roles and capabilities", func(t *testing.T) {
		var (
			createReq  api.ServiceCreateRequest
			updateReqs []api.ServiceUpdateRequest
		)
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "service.create":
				if err := json.Unmarshal(inv.Request.Input, &createReq); err != nil {
					t.Fatalf("decode service.create: %v", err)
				}
				body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: createReq.ServiceID, Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "legacy-bot", State: "enabled", Roles: []string{"engineer"}, Capabilities: nil, Version: 2},
						{ServiceID: "coder-bot", State: "enabled", Roles: []string{"viewer"}, Capabilities: []string{api.ServiceCapabilityAgent}, Version: 4},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.update":
				var req api.ServiceUpdateRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					t.Fatalf("decode service.update: %v", err)
				}
				updateReqs = append(updateReqs, req)
				body, _ := json.Marshal(api.ServiceUpdateResult{Version: *inv.Request.ExpectedVersion + 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		// 1. Create with --capability agent.
		ports, _, errOut := testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "create", "coder-bot", "--capability", "agent"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service create --capability exit=%d stderr=%q", code, errOut.String())
		}
		if len(createReq.Capabilities) != 1 || createReq.Capabilities[0] != api.ServiceCapabilityAgent {
			t.Fatalf("service.create capabilities = %v; want [agent]", createReq.Capabilities)
		}

		// 2. List displays CAPABILITIES column.
		ports, out, errOut := testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "list"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service list exit=%d stderr=%q", code, errOut.String())
		}
		for _, want := range []string{"CAPABILITIES", "coder-bot", "agent", "legacy-bot"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("service list missing %q:\n%s", want, out.String())
			}
		}

		// 3. Update with --capability agent preserves existing engineer role.
		ports, _, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "update", "legacy-bot", "--capability", "agent"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service update --capability exit=%d stderr=%q", code, errOut.String())
		}
		if len(updateReqs) != 1 {
			t.Fatalf("updateReqs = %d; want 1", len(updateReqs))
		}
		if len(updateReqs[0].Roles) != 1 || updateReqs[0].Roles[0] != "engineer" {
			t.Fatalf("service.update clobbered existing roles: %+v", updateReqs[0])
		}
		if len(updateReqs[0].Capabilities) != 1 || updateReqs[0].Capabilities[0] != api.ServiceCapabilityAgent {
			t.Fatalf("service.update capabilities = %v; want [agent]", updateReqs[0].Capabilities)
		}

		// 4. Update with --role preserves existing agent capability.
		ports, _, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "update", "coder-bot", "--role", "operator"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service update --role exit=%d stderr=%q", code, errOut.String())
		}
		if len(updateReqs) != 2 {
			t.Fatalf("updateReqs = %d; want 2", len(updateReqs))
		}
		if len(updateReqs[1].Roles) != 1 || updateReqs[1].Roles[0] != "operator" {
			t.Fatalf("service.update roles = %v; want [operator]", updateReqs[1].Roles)
		}
		if len(updateReqs[1].Capabilities) != 1 || updateReqs[1].Capabilities[0] != api.ServiceCapabilityAgent {
			t.Fatalf("service.update clobbered existing capabilities: %+v", updateReqs[1])
		}
	})

	t.Run("service create and list --tenant-wide omit project_id and reject --project", func(t *testing.T) {
		var sawCreate, sawList bool
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "service.create":
				sawCreate = true
				var req api.ServiceCreateRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.ProjectID != "" || req.ServiceID != "git" {
					t.Fatalf("tenant-wide service.create req = %+v; want empty project_id and service_id=git", req)
				}
				body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: "git", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "service.list":
				sawList = true
				var req api.ServiceListRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.ProjectID != "" {
					t.Fatalf("tenant-wide service.list req = %+v; want empty project_id", req)
				}
				body, _ := json.Marshal(api.ServiceListResult{
					Services: []api.ServiceSummaryView{
						{ServiceID: "git", State: "enabled", Roles: []string{"viewer"}, Version: 1},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		cfg.Output = cli.OutputTable
		// Even with cfg.Project set (like KODEMA_PROJECT), --tenant-wide omits project_id.
		ports, out, errOut := testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "create", "git", "--tenant-wide", "--role", "viewer"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service create --tenant-wide exit=%d stderr=%q", code, errOut.String())
		}
		if !sawCreate || !strings.Contains(out.String(), "git") {
			t.Fatalf("service create --tenant-wide saw=%v stdout=%q", sawCreate, out.String())
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"service", "list", "--tenant-wide"}, ports); code != cli.ExitSuccess {
			t.Fatalf("service list --tenant-wide exit=%d stderr=%q", code, errOut.String())
		}
		if !sawList || !strings.Contains(out.String(), "git") {
			t.Fatalf("service list --tenant-wide saw=%v stdout=%q", sawList, out.String())
		}

		// Mutual exclusivity with --project / -p / global ExplicitProject.
		for _, badArgs := range [][]string{
			{"service", "create", "git", "--tenant-wide", "--project", "shop"},
			{"service", "create", "git", "--tenant-wide", "-p", "shop"},
			{"service", "list", "--tenant-wide", "--project", "shop"},
			{"service", "list", "--tenant-wide", "-p", "shop"},
		} {
			ports, _, errOut = testPorts(transport)
			if code := cli.Run(context.Background(), cfg, badArgs, ports); code != cli.ExitUsage {
				t.Fatalf("args %v exit=%d stderr=%q; want ExitUsage", badArgs, code, errOut.String())
			}
			if !strings.Contains(errOut.String(), "--tenant-wide") {
				t.Fatalf("args %v stderr=%q; want --tenant-wide message", badArgs, errOut.String())
			}
		}
		for _, badArgs := range [][]string{
			{"service", "create", "git", "--tenant-wide"},
			{"service", "list", "--tenant-wide"},
		} {
			ports, _, errOut = testPorts(transport)
			if code := cli.RunWithDeps(context.Background(), cfg, badArgs, ports, cli.CommandDeps{ExplicitProject: true}); code != cli.ExitUsage {
				t.Fatalf("ExplicitProject args %v exit=%d stderr=%q; want ExitUsage", badArgs, code, errOut.String())
			}
			if !strings.Contains(errOut.String(), "--tenant-wide") {
				t.Fatalf("ExplicitProject args %v stderr=%q; want --tenant-wide message", badArgs, errOut.String())
			}
		}
	})

	t.Run("secret set, list, delete with auto-version lookup", func(t *testing.T) {
		const secretPlaintext = "super-secret-value-xyz"
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "secret.write":
				var req api.SecretWriteRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				if req.ProjectID != "shop" || req.SecretID != "API_KEY" || req.Value != secretPlaintext {
					t.Fatalf("secret.write req = %+v", req)
				}
				body, _ := json.Marshal(api.SecretWriteResult{SecretID: "API_KEY", Name: "API_KEY", Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "secret.metadata.list":
				body, _ := json.Marshal(api.SecretMetadataListResult{
					Secrets: []api.SecretMetadataView{
						{SecretID: "API_KEY", Name: "API_KEY", Version: 2, UpdatedAt: testNow()},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "secret.metadata.read":
				body, _ := json.Marshal(api.SecretMetadataReadResult{
					SecretID: "API_KEY", Name: "API_KEY", Version: 2, UpdatedAt: testNow(),
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "secret.delete":
				if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 2 {
					t.Fatalf("secret.delete expected_version = %v; want 2", inv.Request.ExpectedVersion)
				}
				body, _ := json.Marshal(api.SecretDeleteResult{Version: 3})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		cfg.Output = cli.OutputTable

		ports, out, errOut := testPorts(transport)
		ports.In = strings.NewReader(secretPlaintext + "\n")
		if code := cli.Run(context.Background(), cfg, []string{"secret", "set", "API_KEY", "--stdin"}, ports); code != cli.ExitSuccess {
			t.Fatalf("secret set exit=%d stderr=%q", code, errOut.String())
		}
		if strings.Contains(out.String()+errOut.String(), secretPlaintext) {
			t.Fatal("secret set leaked secret plaintext to output")
		}
		if !strings.Contains(out.String(), "API_KEY") {
			t.Fatalf("secret set stdout = %q", out.String())
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"secret", "list"}, ports); code != cli.ExitSuccess {
			t.Fatalf("secret list exit=%d stderr=%q", code, errOut.String())
		}
		for _, want := range []string{"SECRET", "NAME", "VERSION", "UPDATED_AT", "API_KEY", "2"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("secret list missing %q:\n%s", want, out.String())
			}
		}

		ports, out, errOut = testPorts(transport)
		if code := cli.Run(context.Background(), cfg, []string{"secret", "delete", "API_KEY"}, ports); code != cli.ExitSuccess {
			t.Fatalf("secret delete exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "deleted secret API_KEY (version=3)") {
			t.Fatalf("secret delete stdout = %q", out.String())
		}
	})
}

// TestRunTaskAsk pins `kodema thread ask` including $KODEMA_THREAD default and
// auto-fetched lifecycle version.
func TestRunTaskAsk(t *testing.T) {
	t.Setenv("KODEMA_THREAD", "task-agent-1")
	transport := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
		switch idx {
		case 0:
			if inv.Operation != "thread.read" {
				t.Fatalf("call 0 = %s; want thread.read", inv.Operation)
			}
			body, _ := json.Marshal(api.ThreadReadResult{
				ThreadID:         "task-agent-1",
				Title:            "Draft PR",
				State:            "running",
				ContentVersion:   1,
				LifecycleVersion: 4,
				Initiator:        "oidc-1",
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case 1:
			if inv.Operation != "thread.ask" {
				t.Fatalf("call 1 = %s; want thread.ask", inv.Operation)
			}
			if inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 4 {
				t.Fatalf("expected_version = %v; want 4", inv.Request.ExpectedVersion)
			}
			var req api.ThreadAskRequest
			_ = json.Unmarshal(inv.Request.Input, &req)
			if req.ThreadID != "task-agent-1" || req.Question != "Approve draft?" || req.Assignment != "role/engineer" || len(req.References) != 1 || req.References[0] != "commit=abc123" {
				t.Fatalf("thread.ask req = %+v", req)
			}
			body, _ := json.Marshal(api.ThreadAskResult{QuestionID: "q-9", LifecycleVersion: 5, QuestionVersion: 1})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected call %d", idx)
			return api.Result{}, nil
		}
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{
		"thread", "ask", "--question", "Approve draft?", "--to", "role/engineer", "--ref", "commit=abc123",
	}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("task ask exit=%d stderr=%q", code, errOut.String())
	}
	for _, want := range []string{"thread_id\ttask-agent-1", "question_id\tq-9", "lifecycle_version\t5"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("task ask stdout missing %q:\n%s", want, out.String())
		}
	}
}

// TestRunGitConfigure pins `kodema git configure` in both --print and execute modes.
func TestRunGitConfigure(t *testing.T) {
	cfg := cli.Config{
		ServerURL: "https://127.0.0.1:8443",
		CAFile:    "/tmp/kodema-ca.pem",
		Output:    cli.OutputTable,
	}
	ports, out, errOut := testPorts(nil)
	code := cli.RunWithDeps(context.Background(), cfg, []string{
		"git", "configure", "--print", "--session", "/tmp/session.json",
	}, ports, cli.CommandDeps{CommandPath: "/usr/local/bin/kodema"})
	if code != cli.ExitSuccess {
		t.Fatalf("git configure --print exit=%d stderr=%q", code, errOut.String())
	}
	rendered := out.String()
	for _, want := range []string{
		"git config --local --replace-all -- credential.https://127.0.0.1:8443.helper ''",
		"git config --local --add -- credential.https://127.0.0.1:8443.helper",
		"--trusted-origin https://127.0.0.1:8443 git credential",
		"--ca-file /tmp/kodema-ca.pem",
		"--session /tmp/session.json",
		"git config --local -- http.https://127.0.0.1:8443.sslCAInfo /tmp/kodema-ca.pem",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("git configure --print missing %q:\n%s", want, rendered)
		}
	}

	var executed [][]string
	ports, out, errOut = testPorts(nil)
	code = cli.RunWithDeps(context.Background(), cfg, []string{
		"git", "configure", "--global",
	}, ports, cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		GitConfig: func(_ context.Context, args []string) error {
			executed = append(executed, append([]string(nil), args...))
			return nil
		},
	})
	if code != cli.ExitSuccess {
		t.Fatalf("git configure --global exit=%d stderr=%q", code, errOut.String())
	}
	if len(executed) != 3 {
		t.Fatalf("executed %d git commands; want 3: %v", len(executed), executed)
	}
	if executed[0][1] != "--global" || executed[2][3] != "http.https://127.0.0.1:8443.sslCAInfo" {
		t.Fatalf("executed git args = %v", executed)
	}

	t.Run("credential-file in print, json, and execute modes", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"git", "configure", "--print", "--credential-file", "/tmp/admin-token",
		}, ports, cli.CommandDeps{CommandPath: "/usr/local/bin/kodema"})
		if code != cli.ExitSuccess {
			t.Fatalf("git configure --print --credential-file exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "--credential-file /tmp/admin-token") {
			t.Fatalf("stdout missing --credential-file:\n%s", out.String())
		}

		ports, out, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cfg, []string{
			"git", "configure", "--print", "--credential-file", "/tmp/admin-token", "--output", "json",
		}, ports, cli.CommandDeps{CommandPath: "/usr/local/bin/kodema"})
		if code != cli.ExitSuccess {
			t.Fatalf("git configure --print --output json exit=%d stderr=%q", code, errOut.String())
		}
		var printed map[string]any
		if err := json.Unmarshal(out.Bytes(), &printed); err != nil {
			t.Fatalf("json decode failed: %v (%q)", err, out.String())
		}
		if printed["credential_file"] != "/tmp/admin-token" {
			t.Fatalf("printed credential_file = %v; want /tmp/admin-token", printed["credential_file"])
		}
		if helper, _ := printed["helper"].(string); !strings.Contains(helper, "--credential-file /tmp/admin-token") {
			t.Fatalf("printed helper = %q; want --credential-file /tmp/admin-token", helper)
		}

		var ran [][]string
		ports, out, errOut = testPorts(nil)
		code = cli.RunWithDeps(context.Background(), cfg, []string{
			"git", "configure", "--global", "--credential-file", "/tmp/admin-token", "--output", "json",
		}, ports, cli.CommandDeps{
			CommandPath: "/usr/local/bin/kodema",
			GitConfig: func(_ context.Context, args []string) error {
				ran = append(ran, append([]string(nil), args...))
				return nil
			},
		})
		if code != cli.ExitSuccess {
			t.Fatalf("git configure --global --credential-file --output json exit=%d stderr=%q", code, errOut.String())
		}
		if len(ran) != 3 || !strings.Contains(ran[1][len(ran[1])-1], "--credential-file /tmp/admin-token") {
			t.Fatalf("executed git args = %v", ran)
		}
		var applied map[string]any
		if err := json.Unmarshal(out.Bytes(), &applied); err != nil {
			t.Fatalf("applied json decode failed: %v (%q)", err, out.String())
		}
		if applied["credential_file"] != "/tmp/admin-token" {
			t.Fatalf("applied credential_file = %v; want /tmp/admin-token", applied["credential_file"])
		}
	})

	t.Run("missing file paths never turn --print into a write", func(t *testing.T) {
		for _, flag := range []string{"--credential-file", "--session", "--session-file", "--ca-file"} {
			ports, _, errOut := testPorts(nil)
			code := cli.RunWithDeps(t.Context(), cfg, []string{
				"git", "configure", "--global", flag, "--print",
			}, ports, cli.CommandDeps{GitConfig: func(context.Context, []string) error {
				t.Fatalf("git config ran with no value for %s", flag)
				return nil
			}})
			if code != cli.ExitUsage || !strings.Contains(errOut.String(), "requires a path") {
				t.Fatalf("%s: exit=%d stderr=%q; want missing path error", flag, code, errOut.String())
			}
		}
	})

	t.Run("rejects combining --credential-file with --session or --session-file", func(t *testing.T) {
		for _, sessFlag := range []string{"--session", "--session-file"} {
			ports, _, errOut := testPorts(nil)
			code := cli.RunWithDeps(context.Background(), cfg, []string{
				"git", "configure", "--print", "--credential-file", "/tmp/token", sessFlag, "/tmp/session.json",
			}, ports, cli.CommandDeps{CommandPath: "/usr/local/bin/kodema"})
			if code != cli.ExitUsage {
				t.Fatalf("combining --credential-file and %s exit=%d; want ExitUsage (stderr=%q)", sessFlag, code, errOut.String())
			}
			if !strings.Contains(errOut.String(), "specify only one of --credential-file or --session") {
				t.Fatalf("stderr = %q; want mutual exclusion message", errOut.String())
			}
		}
	})
}

// TestRunCallDiscoveryAndErgonomics pins `kodema call --list`, `kodema call
// --schema <op>`, space-separated `--flag value`, and `--project` /
// `$KODEMA_PROJECT` inheritance.
func TestRunCallDiscoveryAndErgonomics(t *testing.T) {
	t.Run("call --list works offline without server URL", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		code := cli.Run(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"call", "--list"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("call --list exit=%d stderr=%q", code, errOut.String())
		}
		for _, want := range []string{"OPERATION", "service.create", "execution.cancel", "pipeline.list"} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("call --list missing %q", want)
			}
		}

		ports, out, errOut = testPorts(nil)
		code = cli.Run(context.Background(), cli.Config{Output: cli.OutputJSON}, []string{"call", "--list"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("call --list json exit=%d stderr=%q", code, errOut.String())
		}
		var listPayload struct {
			Operations []struct {
				Operation string `json:"operation"`
			} `json:"operations"`
		}
		if err := json.Unmarshal(out.Bytes(), &listPayload); err != nil || len(listPayload.Operations) != len(api.Routes()) {
			t.Fatalf("call --list json = %d ops, err=%v", len(listPayload.Operations), err)
		}
	})

	t.Run("call --schema prints valid JSON schema offline", func(t *testing.T) {
		ports, out, errOut := testPorts(nil)
		code := cli.Run(context.Background(), cli.Config{}, []string{"call", "--schema", "service.credential.issue"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("call --schema exit=%d stderr=%q", code, errOut.String())
		}
		var schema map[string]any
		if err := json.Unmarshal(out.Bytes(), &schema); err != nil {
			t.Fatalf("call --schema invalid JSON: %v\n%s", err, out.String())
		}
		if !strings.Contains(out.String(), `"expected_version"`) || !strings.Contains(out.String(), `"idempotency_key"`) {
			t.Fatalf("schema missing expected_version/idempotency_key:\n%s", out.String())
		}
	})

	t.Run("call accepts --flag value and inherits KODEMA_PROJECT", func(t *testing.T) {
		t.Setenv("KODEMA_PROJECT", "proj-env")
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation != "pipeline.list" {
				t.Fatalf("op = %s; want pipeline.list", inv.Operation)
			}
			var req api.PipelineListRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				t.Fatalf("unmarshal input: %v", err)
			}
			if req.ProjectID != "proj-env" {
				t.Fatalf("project_id = %q; want proj-env", req.ProjectID)
			}
			return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"pipelines":[]}`)}, nil
		}}
		ports, out, errOut := testPorts(transport)
		cfg := testConfig()
		cfg.Project = ""
		code := cli.Run(context.Background(), cfg, []string{
			"call", "pipeline.list", "--input", "{}", "--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("call exit=%d stderr=%q", code, errOut.String())
		}
		if strings.TrimSpace(out.String()) != `{"pipelines":[]}` {
			t.Fatalf("stdout = %q", out.String())
		}
	})
}

// TestRunWatchDeduplicatesUnchangedSnapshots pins that `kodema --output json
// watch <exec-id>` emits one line per state/version change rather than every
// unchanged poll tick.
func TestRunWatchDeduplicatesUnchangedSnapshots(t *testing.T) {
	polls := []string{
		`{"execution_id":"exec-1","state":"running","version":1,"actions":[{"action_id":"a1","name":"build","kind":"container","state":"running","version":1}]}`,
		`{"execution_id":"exec-1","state":"running","version":1,"actions":[{"action_id":"a1","name":"build","kind":"container","state":"running","version":1}]}`,
		`{"execution_id":"exec-1","state":"running","version":1,"actions":[{"action_id":"a1","name":"build","kind":"container","state":"running","version":1}]}`,
		`{"execution_id":"exec-1","state":"running","version":2,"actions":[{"action_id":"a1","name":"build","kind":"container","state":"succeeded","version":2}]}`,
		`{"execution_id":"exec-1","state":"succeeded","version":3,"actions":[{"action_id":"a1","name":"build","kind":"container","state":"succeeded","version":2}]}`,
	}
	transport := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
		return api.Result{Operation: inv.Operation, Body: json.RawMessage(polls[idx])}, nil
	}}
	ports, out, errOut := testPorts(transport)
	code := cli.Run(context.Background(), testConfig(), []string{"watch", "exec-1"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("watch exit=%d stderr=%q", code, errOut.String())
	}
	if len(transport.recorded()) != 5 {
		t.Fatalf("polls = %d; want 5", len(transport.recorded()))
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("emitted %d NDJSON lines; want 3 (deduplicated):\n%s", len(lines), out.String())
	}
}

// TestRunInspectTableHumanReadable pins that `kodema inspect` in table mode
// renders clean rows without raw minified JSON arrays inside TSV cells.
func TestRunInspectTableHumanReadable(t *testing.T) {
	body, _ := json.Marshal(api.ExecutionInspectResult{
		ExecutionID: "exec-99",
		ThreadID:    "task-9",
		PipelineID:  "pipeline-1",
		State:       "running",
		Version:     3,
		Actions: []api.ExecutionAction{
			{
				ActionID: "act-1",
				Index:    0,
				Name:     "build-image",
				Kind:     "container",
				State:    "succeeded",
				Version:  2,
				Outputs:  map[string]string{"image_digest": "sha256:abcdef"},
			},
			{
				ActionID:   "act-2",
				Index:      1,
				Name:       "approve-release",
				Kind:       "request",
				State:      "running",
				Version:    1,
				Assignment: "role/reviewer",
				Subject: &api.Subject{Fields: []api.SubjectField{
					{Name: "image_digest", Kind: "string", Value: "sha256:abcdef"},
				}},
			},
		},
		Cleanup: api.ExecutionCleanup{State: "not_needed"},
	})
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		return api.Result{Operation: inv.Operation, Body: body}, nil
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{"inspect", "exec-99"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("inspect exit=%d stderr=%q", code, errOut.String())
	}
	rendered := out.String()
	if strings.Contains(rendered, `[{"action_id"`) {
		t.Fatalf("inspect table dumped raw minified JSON:\n%s", rendered)
	}
	for _, want := range []string{
		"execution_id", "exec-99", "task-9", "INDEX", "ACTION", "NAME", "KIND", "STATE",
		"build-image", "image_digest=sha256:abcdef", "approve-release", "role/reviewer",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("inspect table missing %q:\n%s", want, rendered)
		}
	}
}

// TestWhoamiAndMemberListShowHumanLabels pins that `kodema whoami` and `kodema
// member list` surface human-readable JWT display labels when the local session
// matches the principal ID.
func TestWhoamiAndMemberListShowHumanLabels(t *testing.T) {
	const issuer = "https://auth.kodema.example"
	const subject = "local:reviewer"
	principalID, err := cli.DeriveOIDCPrincipalID(issuer, subject)
	if err != nil {
		t.Fatalf("DeriveOIDCPrincipalID: %v", err)
	}
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":                issuer,
		"sub":                subject,
		"preferred_username": "alice",
		"email":              "alice@example.com",
		"exp":                testNow().Add(time.Hour).Unix(),
	})
	jwt := header + "." + base64.RawURLEncoding.EncodeToString(claimsJSON) + ".sig"
	store := fakeRecordStore{record: cli.SessionRecord{
		Version: cli.SessionFileVersion,
		Kind:    "session",
		Token:   jwt,
		Issuer:  issuer,
	}}

	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "principal.whoami":
			body, _ := json.Marshal(api.PrincipalWhoamiResult{
				PrincipalID: principalID,
				Kind:        "human",
				TenantID:    "tenant-1",
				Roles:       []string{"reviewer"},
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "membership.list":
			body, _ := json.Marshal(api.MembershipListResult{
				Memberships: []api.MembershipView{
					{PrincipalID: principalID, Roles: []string{"reviewer"}, Version: 1},
					{PrincipalID: "oidc-00000000000000000000000000000001", Roles: []string{"engineer"}, Version: 2},
				},
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected op %s", inv.Operation)
			return api.Result{}, nil
		}
	}}
	cfg := testConfig()
	cfg.Output = cli.OutputTable

	ports, out, errOut := testPorts(transport)
	code := cli.RunWithDeps(context.Background(), cfg, []string{"whoami"}, ports, cli.CommandDeps{
		Login: cli.LoginRuntime{Store: store},
	})
	if code != cli.ExitSuccess {
		t.Fatalf("whoami exit=%d stderr=%q", code, errOut.String())
	}
	for _, want := range []string{principalID, "username\talice", "email\talice@example.com", "subject\tlocal:reviewer"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("whoami missing %q:\n%s", want, out.String())
		}
	}

	ports, out, errOut = testPorts(transport)
	code = cli.RunWithDeps(context.Background(), cfg, []string{"member", "list", "--project", "shop"}, ports, cli.CommandDeps{
		Login: cli.LoginRuntime{Store: store},
	})
	if code != cli.ExitSuccess {
		t.Fatalf("member list exit=%d stderr=%q", code, errOut.String())
	}
	for _, want := range []string{"PRINCIPAL", "LABEL", "ROLES", "VERSION", "alice <alice@example.com> (you)"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("member list missing %q:\n%s", want, out.String())
		}
	}
}

// TestHelpDocumentsTrustedOriginAndTaskInput pins help additions from #20.
func TestHelpDocumentsTrustedOriginAndTaskInput(t *testing.T) {
	ports, out, errOut := testPorts(nil)
	if code := cli.Run(context.Background(), cli.Config{}, []string{"--help"}, ports); code != cli.ExitSuccess {
		t.Fatalf("--help exit=%d stderr=%q", code, errOut.String())
	}
	if !strings.Contains(out.String(), "--trusted-origin") {
		t.Fatalf("top-level help missing --trusted-origin:\n%s", out.String())
	}

	ports, out, errOut = testPorts(nil)
	if code := cli.Run(context.Background(), cli.Config{}, []string{"thread", "--help"}, ports); code != cli.ExitSuccess {
		t.Fatalf("task --help exit=%d stderr=%q", code, errOut.String())
	}
	if !strings.Contains(out.String(), "--input") || !strings.Contains(out.String(), "ask") {
		t.Fatalf("task --help missing --input or ask:\n%s", out.String())
	}
}

// TestInboxFallsBackCleanlyWhenInspectForbidden pins that a pure reviewer
// without execution.inspect permission still renders the inbox table cleanly
// with version, thread_id, action_id, and full SHA-256 digest.
func TestInboxFallsBackCleanlyWhenInspectForbidden(t *testing.T) {
	const digest = "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "thread.inbox":
			body, _ := json.Marshal(api.ThreadInboxResult{
				Items: []api.InboxItem{{
					Kind:        "request",
					ThreadID:    "task-55",
					ExecutionID: "exec-55",
					ActionID:    "act-55",
					Assignment:  "role/reviewer",
					Subject: &api.Subject{Fields: []api.SubjectField{
						{Name: "image_digest", Kind: "string", Value: digest},
					}},
					Version: 2,
					At:      testNow(),
				}},
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "execution.inspect":
			return api.Result{}, fault.New(fault.Forbidden, "reviewer cannot inspect executions")
		default:
			t.Fatalf("unexpected op %s", inv.Operation)
			return api.Result{}, nil
		}
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{"inbox"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("inbox exit=%d stderr=%q", code, errOut.String())
	}
	if errOut.Len() != 0 {
		t.Fatalf("inbox stderr=%q; want empty on best-effort inspect fallback", errOut.String())
	}
	for _, want := range []string{"task-55", "exec-55", "act-55", "2", digest} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("inbox table missing %q:\n%s", want, out.String())
		}
	}
}

// TestResolveEnvPrecedenceAcrossCommands pins that deps.Env takes precedence
// over deps.Login.Environment across resolveProject, task ask, and output push.
func TestResolveEnvPrecedenceAcrossCommands(t *testing.T) {
	t.Run("task list resolves project from deps.Env before deps.Login.Environment", func(t *testing.T) {
		var capturedProject string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			var req api.ThreadListRequest
			_ = json.Unmarshal(inv.Request.Input, &req)
			capturedProject = req.ProjectID
			body, _ := json.Marshal(api.ThreadListResult{Threads: []api.ThreadSummaryView{}})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		}}
		ports, _, errOut := testPorts(transport)
		cfg := testConfig()
		cfg.Project = ""
		code := cli.RunWithDeps(context.Background(), cfg, []string{"thread", "list"}, ports, cli.CommandDeps{
			Env: envMap(map[string]string{"KODEMA_PROJECT": "proj-from-env"}),
			Login: cli.LoginRuntime{
				Environment: envMap(map[string]string{"KODEMA_PROJECT": "proj-from-login"}),
			},
		})
		if code != cli.ExitSuccess {
			t.Fatalf("task list exit=%d stderr=%q", code, errOut.String())
		}
		if capturedProject != "proj-from-env" {
			t.Fatalf("project = %q; want proj-from-env", capturedProject)
		}
	})

	t.Run("task ask resolves KODEMA_THREAD from deps.Env", func(t *testing.T) {
		var capturedTask string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "thread.read":
				body, _ := json.Marshal(api.ThreadReadResult{ThreadID: "tsk-env-1", LifecycleVersion: 3})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "thread.ask":
				var req api.ThreadAskRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				capturedTask = req.ThreadID
				body, _ := json.Marshal(api.ThreadAskResult{LifecycleVersion: 4})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, errOut := testPorts(transport)
		code := cli.RunWithDeps(context.Background(), testConfig(),
			[]string{"thread", "ask", "--question", "proceed?", "--to", "role/reviewer"},
			ports, cli.CommandDeps{
				Env: envMap(map[string]string{"KODEMA_THREAD": "tsk-env-1"}),
			})
		if code != cli.ExitSuccess {
			t.Fatalf("task ask exit=%d stderr=%q", code, errOut.String())
		}
		if capturedTask != "tsk-env-1" {
			t.Fatalf("thread_id = %q; want tsk-env-1", capturedTask)
		}
	})

	t.Run("output push resolves KODEMA_EXECUTION and KODEMA_ACTION from deps.Env", func(t *testing.T) {
		fs := newFakeFS()
		fs.files["/kodema/outputs/build/artifact"] = []byte("ok\n")
		fs.entries["/kodema/outputs/build"] = []cli.DirEntry{{Name: "artifact"}}
		var pushed api.ExecutionActionOutputsRequest
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "execution.inspect":
				body := []byte(`{"execution_id":"exec-env-1","version":2,"actions":[{"action_id":"act-1","name":"build"}]}`)
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "execution.action.outputs":
				_ = json.Unmarshal(inv.Request.Input, &pushed)
				return api.Result{Operation: inv.Operation, Body: []byte(`{}`)}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		code := cli.RunWithDeps(context.Background(), testConfig(), []string{"output", "push"}, ports, cli.CommandDeps{
			Env: envMap(map[string]string{
				"KODEMA_EXECUTION": "exec-env-1",
				"KODEMA_ACTION":    "build",
			}),
		})
		if code != cli.ExitSuccess {
			t.Fatalf("output push exit=%d stderr=%q", code, errOut.String())
		}
		if pushed.ExecutionID != "exec-env-1" || pushed.ActionID != "act-1" || pushed.Outputs["artifact"] != "ok" {
			t.Fatalf("pushed = %+v", pushed)
		}
	})
}

// TestMemberGrantValidatesGitHubUsername pins that --github validates usernames
// via principal.SubjectForGitHub and refuses malformed usernames as usage errors.
func TestMemberGrantValidatesGitHubUsername(t *testing.T) {
	for _, bad := range []string{"-leading", "trailing-", "has space", "bad/slash", strings.Repeat("a", 40)} {
		ports, _, errOut := testPorts(&scriptedTransport{})
		code := cli.RunWithDeps(context.Background(), testConfig(),
			[]string{"member", "grant", "--project", "proj-1", "--github", bad, "--role", "developer"},
			ports, cli.CommandDeps{Login: cli.LoginRuntime{Issuer: "https://auth.example"}})
		if code != cli.ExitUsage {
			t.Errorf("--github %q: exit=%d stderr=%q; want ExitUsage", bad, code, errOut.String())
		}
	}
}

// TestLogsOnceResolvesActionNameWithoutRedundantInspect pins that
// `kodema logs <exec> --action <yaml-name>` resolves the action name from the
// already-fetched execution inspection without making a second inspect RPC.
func TestLogsOnceResolvesActionNameWithoutRedundantInspect(t *testing.T) {
	inspectCalls := 0
	logCalls := 0
	var requestedActionID string
	transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "execution.inspect":
			inspectCalls++
			body := []byte(`{"execution_id":"exec-1","state":"succeeded","actions":[{"action_id":"act-build-1","name":"build","state":"succeeded"}]}`)
			return api.Result{Operation: inv.Operation, Body: body}, nil
		case "execution.logs.read":
			logCalls++
			var req api.ExecutionLogsReadRequest
			_ = json.Unmarshal(inv.Request.Input, &req)
			requestedActionID = req.ActionID
			body, _ := json.Marshal(api.ExecutionLogsReadResult{
				Chunks: []api.LogChunk{{Sequence: 1, Offset: 0, Data: []byte("build ok\n")}},
			})
			return api.Result{Operation: inv.Operation, Body: body}, nil
		default:
			t.Fatalf("unexpected op %s", inv.Operation)
			return api.Result{}, nil
		}
	}}
	ports, out, errOut := testPorts(transport)
	cfg := testConfig()
	cfg.Output = cli.OutputTable
	code := cli.Run(context.Background(), cfg, []string{"logs", "exec-1", "--action", "build"}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("logs exit=%d stderr=%q", code, errOut.String())
	}
	if out.String() != "build ok\n" {
		t.Fatalf("stdout = %q; want %q", out.String(), "build ok\n")
	}
	if requestedActionID != "act-build-1" {
		t.Fatalf("requested action_id = %q; want act-build-1", requestedActionID)
	}
	if inspectCalls != 1 {
		t.Fatalf("execution.inspect calls = %d; want 1 (no redundant inspect)", inspectCalls)
	}
	if logCalls != 1 {
		t.Fatalf("execution.logs.read calls = %d; want 1", logCalls)
	}
}
