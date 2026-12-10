package publiccontract

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/engine/definition"
)

type captureTurnTransport struct {
	applyReq api.PipelineApplyRequest
	startReq api.ThreadStartRequest
}

func (c *captureTurnTransport) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	switch inv.Operation {
	case "thread.read":
		body, _ := json.Marshal(api.ThreadReadResult{
			ThreadID: "task-1", Title: "Contract check", State: "open",
			ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
		})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	case "thread.comment":
		body, _ := json.Marshal(api.ThreadCommentResult{ContentVersion: 2, LifecycleVersion: 1})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	case "pipeline.apply":
		_ = json.Unmarshal(inv.Request.Input, &c.applyReq)
		body, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-turn-1", Version: 1})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	case "thread.start":
		_ = json.Unmarshal(inv.Request.Input, &c.startReq)
		body, _ := json.Marshal(api.ThreadStartResult{ExecutionID: "exec-1", LifecycleVersion: 2})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	default:
		return api.Result{}, nil
	}
}

// TestTaskPromptSingleTurnPipelineDecodesAndResolves pins that the deterministic
// single-turn harness pipeline YAML produced by `kodema thread prompt` is accepted
// by the real Control Plane pipeline decoder and resolves cleanly through the
// Engine's subject resolver even when optional inputs are omitted.
func TestTaskPromptSingleTurnPipelineDecodesAndResolves(t *testing.T) {
	tr := &captureTurnTransport{}
	var out, errOut bytes.Buffer
	ports := cli.Ports{
		Client: tr,
		Out:    &out,
		Err:    &errOut,
		Now:    func() time.Time { return time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC) },
		Sleep:  func(time.Duration) {},
	}
	cfg := cli.Config{
		ServerURL: "https://kodema.example.com",
		Project:   "shop",
		Output:    cli.OutputTable,
	}

	code := cli.Run(context.Background(), cfg, []string{
		"thread", "prompt", "task-1", "Hello from contract test",
		"--service", "opencode-shop",
		"--mode", "plan",
		"--no-watch",
	}, ports)
	if code != cli.ExitSuccess {
		t.Fatalf("task prompt exit = %d; stderr=%q", code, errOut.String())
	}

	if err := tr.applyReq.Validate(); err != nil {
		t.Fatalf("pipeline.apply request invalid: %v", err)
	}
	decoded, err := pipeline.Decode(tr.applyReq.YAML, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("pipeline.Decode rejected generated turn YAML: %v\nYAML:\n%s", err, string(tr.applyReq.YAML))
	}
	if len(decoded.Actions) != 1 || decoded.Actions[0].Request == nil {
		t.Fatalf("decoded actions = %+v; want 1 request action", decoded.Actions)
	}
	action := decoded.Actions[0]
	if action.Request.Assignment != "service/opencode-shop" {
		t.Fatalf("request assignment = %q; want service/opencode-shop", action.Request.Assignment)
	}

	resolved, err := definition.ResolveSubject(action.Request.Subject, tr.startReq.Inputs, nil)
	if err != nil {
		t.Fatalf("ResolveSubject failed with CLI-supplied inputs %+v: %v", tr.startReq.Inputs, err)
	}
	fields := resolved.Fields()
	if fields["mode"].Literal != "plan" {
		t.Fatalf("resolved mode = %q; want plan", fields["mode"].Literal)
	}
	if fields["repository"].Literal != "" || fields["base_ref"].Literal != "" || fields["session"].Literal != "" {
		t.Fatalf("optional fields = %+v; want empty literals when omitted", fields)
	}
}
