package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
)

func codingView() api.ThreadReadResult {
	c := strings.Repeat("1", 40)
	at := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	return api.ThreadReadResult{ThreadID: "t1", State: "open", Title: "Cart", Initiator: "alice", ContentVersion: 3, LifecycleVersion: 8,
		RepositoryResourceID: "git-cart", Repository: "shop/cart", WorkRef: "refs/heads/work/t1", WorkCommit: c, SummaryRef: "kv:sha256:" + strings.Repeat("a", 64),
		CodingRevision:   &api.CodingRevision{RepositoryBindingVersion: 3, BaseCommit: strings.Repeat("b", 40), TargetRef: "refs/heads/main", WorkRevision: 1, CheckoutCommit: c, WorkOrigin: "producer", WorkActor: &api.Actor{Kind: "service", ID: "agent-a"}, WorkExecutionID: "e1", WorkActionName: "implement", WorkAt: &at},
		CurrentExecution: "unrelated", ExecutionHistory: []string{"e1", "review", "unrelated"}, SelectedPipeline: "old", Inputs: map[string]string{"candidate": "untrusted"}, Metadata: map[string]string{"branch": "untrusted"},
		Checks: []api.CandidateCheck{{Kind: "check", Current: true, Status: "passed", RepositoryResourceID: "git-cart", WorkCommit: c, WorkRevision: 1, ExecutionID: "review", ActionName: "verify", At: at}}}
}

func TestBuildFirstAndResumeOneAdmission(t *testing.T) {
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("first=%t", first), func(t *testing.T) {
			view := codingView()
			if first {
				view = api.ThreadReadResult{ThreadID: "t1", Title: "Cart", State: "open", ContentVersion: 1, LifecycleVersion: 1, Initiator: "alice"}
			}
			ref := "kv:sha256:" + strings.Repeat("1", 64)
			argv := []string{"thread", "build", "t1", "--stdin", "--reference", ref, "--idempotency-key", "cart-retry"}
			rev := uint64(0)
			want := api.ThreadStartRequest{ThreadID: "t1", ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "修正 ✓\n", References: []string{ref}, ExpectedWorkCommit: &view.WorkCommit, ExpectedWorkRevision: &rev}}
			if !first {
				rev = 1
				want.AgentServiceID = "agent-b"
				want.PipelineID = "alternate"
				argv = append(argv, "--pipeline", "alternate", "--agent-service-id", "agent-b")
			}
			tr := &scriptedTransport{respond: func(_ context.Context, index int, inv api.Invocation) (api.Result, error) {
				if index == 0 && inv.Operation == "thread.read" {
					body, _ := json.Marshal(view)
					return api.Result{Body: body}, nil
				}
				if inv.Operation != "thread.start" || inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != view.LifecycleVersion || inv.Request.IdempotencyKey != "cart-retry" {
					t.Fatalf("unexpected call %+v", inv)
				}
				var got api.ThreadStartRequest
				if err := json.Unmarshal(inv.Request.Input, &got); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("%s want %+v: %v", inv.Request.Input, want, err)
				}
				if index == 1 {
					return api.Result{}, errors.New("response lost")
				}
				return api.Result{Body: json.RawMessage(`{"execution_id":"e2","lifecycle_version":9}`)}, nil
			}}
			ports, stdout, stderr := testPorts(tr)
			ports.In = strings.NewReader(want.Instruction)
			if code := cli.Run(t.Context(), testConfig(), argv, ports); code != cli.ExitFailure || len(tr.recorded()) != 2 || !strings.Contains(stderr.String(), "--idempotency-key cart-retry") {
				t.Fatalf("lost response: %d %s", code, stderr)
			}
			ports.In = strings.NewReader(want.Instruction)
			argv = append(argv, "--expected-version", fmt.Sprint(view.LifecycleVersion), "--expected-work-commit="+view.WorkCommit, "--expected-work-revision", fmt.Sprint(rev))
			if code := cli.Run(t.Context(), testConfig(), argv, ports); code != 0 || !json.Valid(stdout.Bytes()) {
				t.Fatalf("replay: %d %s %s", code, stderr, stdout)
			}
			calls := tr.recorded()
			if len(calls) != 3 || !reflect.DeepEqual(calls[1], calls[2]) {
				t.Fatalf("replay changed: %+v", calls)
			}
		})
	}
}

func TestCodingCommands(t *testing.T) {
	sha := codingView().WorkCommit
	for _, tc := range []struct {
		command, op, input string
		version            uint64
	}{
		{"thread run --title Cart --intent build --instruction Fix --expected-candidate none --expected-revision 0 --repository-resource-id git-cart --target-ref refs/heads/main", "thread.create_and_start", `{"project_id":"shop","title":"Cart","intent":"build","instruction":"Fix","expected_work_commit":"","expected_work_revision":0,"repository_resource_id":"git-cart","target_ref":"refs/heads/main"}`, 0},
		{"thread restart t1 --instruction Replace --reason Supersede --clear-references", "thread.restart", `{"thread_id":"t1","reason":"Supersede","instruction":"Replace","references":[]}`, 8},
		{"thread start t1 --intent stage --pipeline verify --expected-work-commit " + sha + " --expected-work-revision 1", "thread.start", `{"thread_id":"t1","intent":"stage","pipeline_id":"verify","expected_work_commit":"` + sha + `","expected_work_revision":1}`, 8},
		{"thread start t1 --intent delivery --pipeline deliver", "thread.start", `{"thread_id":"t1","intent":"delivery","pipeline_id":"deliver"}`, 8},
		{"thread start t1", "thread.start", `{"thread_id":"t1"}`, 8},
		{"project coding-defaults read", api.OperationCodingDefaultsRead, `{"project_id":"shop"}`, 0},
		{"project coding-defaults set --pipeline service --agent-service-id agent-a --repository-resource-id git-cart --target-ref refs/heads/main", api.OperationCodingDefaultsSet, `{"project_id":"shop","coding_defaults":{"default_coding_pipeline_id":"service","default_repository_resource_id":"git-cart","default_target_ref":"refs/heads/main","default_agent_service_id":"agent-a"}}`, 1},
		{"project coding-defaults clear", api.OperationCodingDefaultsClear, `{"project_id":"shop"}`, 2},
	} {
		t.Run(tc.command, func(t *testing.T) {
			tr := &scriptedTransport{}
			ports, _, stderr := testPorts(tr)
			args := strings.Fields(tc.command)
			if tc.version != 0 {
				args = append(args, "--expected-version", fmt.Sprint(tc.version))
			}
			if code := cli.Run(t.Context(), testConfig(), args, ports); code != 0 {
				t.Fatalf("%d %s", code, stderr)
			}
			calls := tr.recorded()
			if len(calls) != 1 || calls[0].Operation != tc.op {
				t.Fatalf("unexpected calls %+v", calls)
			}
			r := calls[0].Request
			var a, b any
			if json.Unmarshal(r.Input, &a) != nil || json.Unmarshal([]byte(tc.input), &b) != nil || !reflect.DeepEqual(a, b) || (r.ExpectedVersion == nil) != (tc.version == 0) || (r.ExpectedVersion != nil && *r.ExpectedVersion != tc.version) || (r.IdempotencyKey == "") != (tc.op == api.OperationCodingDefaultsRead) {
				t.Fatalf("unexpected request: %+v %s", r, r.Input)
			}
		})
	}
}

func TestBuildRefusalNoRetry(t *testing.T) {
	for reason, hint := range map[string]string{"missing_defaults": "project coding-defaults", "stale_candidate": "review the new candidate", "target_moved": "acknowledges target movement", "writer_active": "wait for writer", "work_ref_mismatch": "--observed-work-commit none", "stale_observation": "inspect Git again"} {
		t.Run(reason, func(t *testing.T) {
			tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				d := &api.ContinuityErrorDetails{Reason: reason}
				code := api.CodeVersionConflict
				c := codingView().WorkCommit
				rev := uint64(1)
				absent := ""
				switch reason {
				case "missing_defaults":
					code = api.CodeInvalidInput
				case "writer_active":
					d.WriterExecutionID = "e1"
				case "target_moved":
					d.CurrentRefCommit = c
				case "work_ref_mismatch":
					code = api.CodeRevisionDrift
					d.ObservedWorkCommit = &absent
					d.WorkRef = "refs/heads/work/t1"
					fallthrough
				case "stale_candidate":
					d.RecordedWorkCommit = &c
					d.WorkRevision = &rev
				}
				return api.Result{}, &api.Error{Code: code, Message: "refused", Details: d}
			}}
			ports, _, stderr := testPorts(tr)
			code := cli.Run(t.Context(), testConfig(), []string{"thread", "build", "t1", "Continue", "--expected-version", "8", "--expected-candidate", "none", "--expected-revision", "0"}, ports)
			if code != cli.ExitFailure || !strings.Contains(stderr.String(), reason) || !strings.Contains(stderr.String(), hint) || len(tr.recorded()) != 1 {
				t.Fatalf("%d %s", code, stderr)
			}
			if reason == "work_ref_mismatch" && !strings.Contains(stderr.String(), `"observed_work_commit":""`) {
				t.Fatal("lost absence")
			}
		})
	}
	for _, cmd := range []string{"thread build t1 Go --input-from-output candidate=old.candidate", "thread start t1 --intent stage --input-from-output x=a.x", "thread build t1 Hi --stdin", "thread prompt t1 Go --mode fix", "project coding-defaults clear", "thread reset-revision t1 --observed-work-commit none"} {
		tr := &scriptedTransport{}
		ports, _, _ := testPorts(tr)
		if cli.Run(t.Context(), testConfig(), strings.Fields(cmd), ports) != cli.ExitUsage || len(tr.recorded()) != 0 {
			t.Fatalf("invalid command reached transport: %s", cmd)
		}
	}
}

func TestChatBuildUsesDisplayedGuardAndKeepsDraft(t *testing.T) {
	view := codingView()
	view.WriterExecutionID = "writer"
	tr := &streamingScriptedTransport{scriptedTransport: &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "thread.read":
			body, _ := json.Marshal(view)
			return api.Result{Body: body}, nil
		case "thread.start":
			var req api.ThreadStartRequest
			if json.Unmarshal(inv.Request.Input, &req) != nil || req.Intent != "build" || req.Instruction != "Handle @agent-a  " || req.ExpectedWorkCommit == nil || *req.ExpectedWorkCommit != view.WorkCommit || req.ExpectedWorkRevision == nil || *req.ExpectedWorkRevision != 1 || inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 8 {
				t.Errorf("unexpected Build %s", inv.Request.Input)
			}
			return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: "busy", Details: &api.ContinuityErrorDetails{Reason: "writer_active", WriterExecutionID: "writer"}}
		default:
			t.Errorf("unexpected op %s", inv.Operation)
			return api.Result{}, errors.New("unexpected")
		}
	}}, streamFn: func(context.Context, client.EventStreamRequest) (client.EventStream, error) {
		return newTrackedEventStream(), nil
	}}
	ports, out, stderr := testPorts(tr)
	ports.In = strings.NewReader("/build Handle @agent-a  \n/draft\n/quit\n")
	if code := cli.Run(t.Context(), testConfig(), []string{"thread", "chat", "t1"}, ports); code != 0 || len(tr.recorded()) != 2 || !strings.Contains(out.String(), `Build draft: "Handle @agent-a  "`) || !strings.Contains(stderr.String(), "writer_active") {
		t.Fatalf("%d %s %s %+v", code, out, stderr, tr.recorded())
	}
}

func TestExplicitRepair(t *testing.T) {
	for _, reset := range []bool{true, false} {
		view := codingView()
		pin := *view.Pin()
		observed := strings.Repeat("2", 40)
		cmd, op := "adopt-revision", api.OperationAdoptRevision
		if reset {
			cmd, op = "reset-revision", api.OperationResetRevision
			observed = ""
			pin.WorkRef = "refs/heads/work/recovery." + strings.Repeat("2", 32)
			pin.WorkRefUnborn = true
		} else {
			pin.WorkOrigin = "adoption"
			pin.WorkActor = &api.Actor{Kind: "human", ID: "bob"}
			pin.WorkRevision++
			pin.WorkCommit = observed
			pin.CheckoutCommit = observed
			pin.WorkExecutionID = ""
			pin.WorkActionName = ""
			pin.SummaryRef = ""
		}
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			var r api.RevisionRepairRequest
			if inv.Operation != op || inv.Request.ExpectedVersion == nil || *inv.Request.ExpectedVersion != 8 || inv.Request.IdempotencyKey != "repair" || json.Unmarshal(inv.Request.Input, &r) != nil || r.ObservedWorkCommit != observed || r.ExpectedWorkCommit != view.WorkCommit || r.WorkRef != view.WorkRef || r.RepositoryBindingVersion != 3 || r.ExpectedWorkRevision != 1 {
				t.Fatalf("bad repair %+v %s", inv, inv.Request.Input)
			}
			body, _ := json.Marshal(api.RevisionRepairResult{ThreadID: "t1", LifecycleVersion: 9, CodingPin: pin})
			return api.Result{Body: body}, nil
		}}
		ports, out, stderr := testPorts(tr)
		args := []string{"thread", cmd, "t1", "--repository-resource-id", "git-cart", "--repository-binding-version", "3", "--work-ref", view.WorkRef, "--expected-work-commit", view.WorkCommit, "--expected-work-revision", "1", "--observed-work-commit=" + observed, "--expected-version", "8", "--reason", "Reviewed it", "--idempotency-key", "repair"}
		if code := cli.Run(t.Context(), testConfig(), args, ports); code != 0 || !strings.Contains(out.String(), pin.WorkRef) || len(tr.recorded()) != 1 {
			t.Fatalf("%d %s %s", code, out, stderr)
		}
	}
}

func TestCodingInspectionAndWatch(t *testing.T) {
	view := codingView()
	view.WriterExecutionID = "writer"
	// An older Explore is still pinned at the unborn checkout, not C1.
	pin := &api.TurnPinnedContext{CodingRevision: &api.CodingRevision{RepositoryBindingVersion: 3, TargetRef: view.TargetRef, BaseCommit: view.BaseCommit, CheckoutCommit: view.BaseCommit, WorkRefUnborn: true}, RepositoryResourceID: view.RepositoryResourceID, Repository: view.Repository, WorkRef: view.WorkRef}
	now := testNow().UTC()
	turns := api.TurnListResult{Turns: []api.TurnView{{TurnID: "earlier", ThreadID: "t1", ServiceID: "agent-a", InvokedBy: "bob", FrameID: "f1", Mode: "plan", SessionPolicy: "fresh", State: "queued", Version: 1, Deadline: now, CreatedAt: now, UpdatedAt: now, PinnedContext: pin}}}
	work := api.ExecutionWorkOrder{Version: 2, ThreadID: "t1", Title: view.Title, Intent: "stage", CodingRevision: view.CodingRevision, WorkCommit: view.WorkCommit, WorkRef: view.WorkRef, Repository: view.Repository, RepositoryResourceID: view.RepositoryResourceID, SummaryRef: view.SummaryRef, Metadata: map[string]string{}}
	execution := map[string]any{"execution_id": "unrelated", "state": "succeeded", "work_order": work, "actions": []map[string]any{{"name": "verify", "kind": "container", "state": "succeeded", "checks_revision": map[string]string{"from": "inputs.candidate"}}}}
	for _, tc := range []struct {
		cmd  string
		want []string
	}{
		{"thread show t1 --output table", []string{"writer_execution_id\twriter", "check\tpassed current=true revision=1 candidate=" + view.WorkCommit, "service/agent-a", view.SummaryRef, "intent\tstage", "Explore\tearlier checkout_commit=" + view.BaseCommit}},
		{"thread show t1 --output json", []string{`"work_revision":1`, `"writer_execution_id":"writer"`, `"checks"`}},
		{"inspect unrelated --output table", []string{"intent", "stage", view.WorkCommit, "checks_revision=inputs.candidate"}},
		{"thread start t1 --intent stage --pipeline verify --watch", []string{`"work_order"`, `"intent":"stage"`, view.WorkCommit}},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				var result any
				switch inv.Operation {
				case "thread.read":
					result = view
				case "thread.list":
					result = api.ThreadListResult{}
				case "turn.list":
					result = turns
				case "execution.inspect":
					result = execution
				case "thread.start":
					result = api.ThreadStartResult{ExecutionID: "unrelated", LifecycleVersion: 9}
				default:
					t.Fatalf("unexpected %s", inv.Operation)
				}
				data, err := json.Marshal(result)
				if err != nil {
					t.Fatal(err)
				}
				return api.Result{Operation: inv.Operation, Body: data}, nil
			}}
			ports, out, stderr := testPorts(tr)
			if code := cli.Run(t.Context(), testConfig(), strings.Fields(tc.cmd), ports); code != 0 {
				t.Fatalf("%d %s", code, stderr)
			}
			for _, want := range tc.want {
				if !strings.Contains(out.String(), want) {
					t.Fatalf("missing %q in %s", want, out)
				}
			}
		})
	}
}

func TestCodingApprovalTargetOnly(t *testing.T) {
	sha := codingView().WorkCommit
	for _, stale := range []string{"stale_candidate", "superseded", "unavailable", "target_moved"} {
		t.Run(stale, func(t *testing.T) {
			tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "execution.inspect":
					return api.Result{Body: fmt.Appendf(nil, `{"execution_id":"d1","state":"running","version":4,"actions":[{"action_id":"gate","kind":"request","state":"running","version":3,"stale":true,"stale_reason":%q,"subject":{"fields":[{"name":"candidate","kind":"string","value":%q}]}}]}`, stale, sha)}, nil
				case "execution.request.resolve":
					if stale != "target_moved" || !strings.Contains(string(inv.Request.Input), `"allow_stale":true`) {
						t.Fatalf("obsolete pass: %s", inv.Request.Input)
					}
					return api.Result{Body: json.RawMessage(`{"execution_version":5,"action_version":4}`)}, nil
				default:
					t.Fatalf("unexpected op %s", inv.Operation)
					return api.Result{}, nil
				}
			}}
			ports, _, stderr := testPorts(tr)
			code := cli.Run(t.Context(), testConfig(), []string{"approve", "d1", "--candidate", sha, "--allow-stale"}, ports)
			if stale == "target_moved" {
				if code != 0 || len(tr.recorded()) != 2 {
					t.Fatalf("%d %s", code, stderr)
				}
			} else if code != cli.ExitFailure || len(tr.recorded()) != 1 || !strings.Contains(stderr.String(), stale) {
				t.Fatalf("%d %s", code, stderr)
			}
		})
	}
}
