package publiccontract

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
)

type captureTurnTransport struct {
	published []client.ThreadPublishOptions
	legacyOps []string
}

func (c *captureTurnTransport) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	switch inv.Operation {
	case "thread.read":
		body, _ := json.Marshal(api.ThreadReadResult{
			ThreadID: "task-1", Title: "Contract check", State: "open",
			ContentVersion: 1, LifecycleVersion: 1, Initiator: "human-1",
		})
		return api.Result{Operation: inv.Operation, Body: body}, nil
	case "pipeline.apply", "thread.start", "thread.comment":
		c.legacyOps = append(c.legacyOps, inv.Operation)
		return api.Result{}, nil
	default:
		return api.Result{}, nil
	}
}

func (c *captureTurnTransport) PublishThreadFrame(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	c.published = append(c.published, opts)
	return api.ThreadPublishResult{
		ID:             opts.Request.ID,
		Seq:            1,
		TS:             time.Date(2026, 12, 8, 0, 0, 1, 0, time.UTC),
		DeliveryStatus: api.ThreadDeliveryStatusDelivered,
		Turns: []api.ThreadTurnOutcome{{
			ServiceID: "opencode-shop",
			TurnID:    "turn-1",
			Status:    api.ThreadTurnStatusQueued,
		}},
	}, nil
}

func (c *captureTurnTransport) StreamThread(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
	return nil, io.EOF
}

// TestTaskPromptSingleTurnPipelineDecodesAndResolves pins that `kodema thread prompt`
// without `--pipeline` sends ONE durable room prompt frame with explicit
// `service/<id>` mention and `mode=plan`, and NEVER synthesizes a pipeline or
// starts an execution.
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
	if len(tr.legacyOps) != 0 {
		t.Fatalf("unexpected legacy synthetic pipeline operations: %v", tr.legacyOps)
	}
	if len(tr.published) != 1 {
		t.Fatalf("published frames = %d; want 1", len(tr.published))
	}
	req := tr.published[0].Request
	if req.Kind != api.ThreadKindPrompt || req.Meta["mode"] != "plan" {
		t.Fatalf("published request = %+v; want prompt with mode=plan", req)
	}
	if len(req.Mentions) != 1 || req.Mentions[0] != "service/opencode-shop" {
		t.Fatalf("mentions = %v; want [service/opencode-shop]", req.Mentions)
	}
}
