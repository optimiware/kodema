package cli_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
)

func TestInspectJSONWaitingOnForBlockedRequestGates(t *testing.T) {
	t.Run("blocked request gate emits waiting_on and display_state while preserving canonical state", func(t *testing.T) {
		body, err := json.Marshal(api.ExecutionInspectResult{
			ExecutionID:   "exec-req-wait",
			ThreadID:      "thread-42",
			PipelineID:    "pipeline-1",
			State:         "running",
			Version:       3,
			CurrentAction: 1,
			Actions: []api.ExecutionAction{
				{
					Index:    0,
					ActionID: "act-build",
					Name:     "build",
					Kind:     "container",
					State:    "succeeded",
					Version:  2,
				},
				{
					Index:      1,
					ActionID:   "act-approve",
					Name:       "review",
					Kind:       "request",
					State:      "running",
					Version:    1,
					Assignment: "role/reviewer",
				},
			},
			Cleanup: api.ExecutionCleanup{State: "not_needed"},
		})
		if err != nil {
			t.Fatal(err)
		}

		for _, argv := range [][]string{
			{"inspect", "exec-req-wait", "--output", "json"},
			{"execution", "inspect", "exec-req-wait", "--output", "json"},
		} {
			tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				return api.Result{Operation: inv.Operation, Body: body}, nil
			}}
			ports, out, errOut := testPorts(tr)
			code := cli.Run(context.Background(), testConfig(), argv, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("%v exit = %d; stderr=%q", argv, code, errOut.String())
			}
			if errOut.Len() != 0 {
				t.Fatalf("%v stderr = %q; want empty", argv, errOut.String())
			}

			var decoded struct {
				ExecutionID  string `json:"execution_id"`
				ThreadID     string `json:"thread_id"`
				PipelineID   string `json:"pipeline_id"`
				State        string `json:"state"`
				DisplayState string `json:"display_state"`
				Version      uint64 `json:"version"`
				WaitingOn    []struct {
					ActionID   string `json:"action_id"`
					Index      int    `json:"index"`
					Name       string `json:"name"`
					Kind       string `json:"kind"`
					Assignment string `json:"assignment"`
					Label      string `json:"label"`
				} `json:"waiting_on"`
				Actions []api.ExecutionAction `json:"actions"`
			}
			if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
				t.Fatalf("%v invalid JSON: %v\n%s", argv, err, out.String())
			}
			if decoded.ExecutionID != "exec-req-wait" || decoded.State != "running" || decoded.Version != 3 {
				t.Fatalf("%v canonical fields = %+v", argv, decoded)
			}
			if decoded.DisplayState != "waiting (request)" {
				t.Fatalf("%v display_state = %q; want %q", argv, decoded.DisplayState, "waiting (request)")
			}
			if len(decoded.WaitingOn) != 1 {
				t.Fatalf("%v waiting_on len = %d; want 1 (%s)", argv, len(decoded.WaitingOn), out.String())
			}
			gate := decoded.WaitingOn[0]
			if gate.ActionID != "act-approve" || gate.Index != 1 || gate.Name != "review" ||
				gate.Kind != "request" || gate.Assignment != "role/reviewer" || gate.Label != "review (role/reviewer)" {
				t.Fatalf("%v waiting_on[0] = %+v", argv, gate)
			}
			if len(decoded.Actions) != 2 {
				t.Fatalf("%v actions len = %d; want 2", argv, len(decoded.Actions))
			}
		}
	})

	t.Run("non-waiting executions omit waiting_on and display_state and stay strict-compatible", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			result api.ExecutionInspectResult
		}{
			{
				name: "running container action",
				result: api.ExecutionInspectResult{
					ExecutionID:   "exec-run",
					State:         "running",
					Version:       2,
					CurrentAction: 0,
					Actions: []api.ExecutionAction{
						{Index: 0, ActionID: "act-1", Name: "build", Kind: "container", State: "running", Version: 1},
					},
					Cleanup: api.ExecutionCleanup{State: "not_needed"},
				},
			},
			{
				name: "resolved request gate",
				result: api.ExecutionInspectResult{
					ExecutionID:   "exec-done",
					State:         "succeeded",
					Version:       4,
					CurrentAction: -1,
					Actions: []api.ExecutionAction{
						{Index: 0, ActionID: "act-rev", Name: "review", Kind: "request", State: "succeeded", Version: 2, Assignment: "role/reviewer", Decision: "pass"},
					},
					Cleanup: api.ExecutionCleanup{State: "complete"},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body, err := json.Marshal(tc.result)
				if err != nil {
					t.Fatal(err)
				}
				tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
					return api.Result{Operation: inv.Operation, Body: body}, nil
				}}
				ports, out, errOut := testPorts(tr)
				code := cli.Run(context.Background(), testConfig(), []string{"inspect", tc.result.ExecutionID, "--output", "json"}, ports)
				if code != cli.ExitSuccess {
					t.Fatalf("inspect exit = %d; stderr=%q", code, errOut.String())
				}
				var raw map[string]any
				if err := json.Unmarshal(out.Bytes(), &raw); err != nil {
					t.Fatalf("unmarshal raw JSON: %v", err)
				}
				if _, hasWaiting := raw["waiting_on"]; hasWaiting {
					t.Fatalf("unexpected waiting_on in non-waiting execution: %s", out.String())
				}
				if _, hasDisplay := raw["display_state"]; hasDisplay {
					t.Fatalf("unexpected display_state in non-waiting execution: %s", out.String())
				}
				// Must remain strictly decodable by api.ExecutionInspectResult.
				var strict api.ExecutionInspectResult
				if err := json.Unmarshal(out.Bytes(), &strict); err != nil {
					t.Fatalf("strict api.ExecutionInspectResult decode failed: %v\n%s", err, out.String())
				}
			})
		}
	})

	t.Run("watch --output json emits single-line NDJSON with waiting_on for blocked request gate", func(t *testing.T) {
		waitingBody, _ := json.Marshal(api.ExecutionInspectResult{
			ExecutionID:   "exec-watch-req",
			State:         "running",
			Version:       2,
			CurrentAction: 0,
			Actions: []api.ExecutionAction{
				{Index: 0, ActionID: "act-req", Name: "approve-deploy", Kind: "request", State: "running", Version: 1, Assignment: "role/operator"},
			},
			Cleanup: api.ExecutionCleanup{State: "not_needed"},
		})
		doneBody, _ := json.Marshal(api.ExecutionInspectResult{
			ExecutionID:   "exec-watch-req",
			State:         "succeeded",
			Version:       3,
			CurrentAction: -1,
			Actions: []api.ExecutionAction{
				{Index: 0, ActionID: "act-req", Name: "approve-deploy", Kind: "request", State: "succeeded", Version: 2, Assignment: "role/operator", Decision: "pass"},
			},
			Cleanup: api.ExecutionCleanup{State: "complete"},
		})
		polls := [][]byte{waitingBody, doneBody}
		tr := &scriptedTransport{respond: func(_ context.Context, idx int, inv api.Invocation) (api.Result, error) {
			return api.Result{Operation: inv.Operation, Body: polls[min(idx, len(polls)-1)]}, nil
		}}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{"watch", "exec-watch-req", "--output", "json"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("watch exit = %d; stderr=%q", code, errOut.String())
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 NDJSON lines, got %d:\n%s", len(lines), out.String())
		}
		var first, second map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
			t.Fatalf("line 0 invalid JSON: %v", err)
		}
		if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
			t.Fatalf("line 1 invalid JSON: %v", err)
		}
		if _, ok := first["waiting_on"]; !ok {
			t.Fatalf("line 0 missing waiting_on: %s", lines[0])
		}
		if first["display_state"] != "waiting (request)" {
			t.Fatalf("line 0 display_state = %v; want waiting (request)", first["display_state"])
		}
		if _, ok := second["waiting_on"]; ok {
			t.Fatalf("line 1 unexpectedly carried waiting_on after completion: %s", lines[1])
		}
	})
}
