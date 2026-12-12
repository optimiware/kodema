package cli_test

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
)

type fakeThreadTransport struct {
	invokeFn  func(context.Context, api.Invocation) (api.Result, error)
	publishFn func(context.Context, client.ThreadPublishOptions) (api.ThreadPublishResult, error)
	published []client.ThreadPublishOptions
	streamEvs []client.ThreadStreamEvent
}

func (f *fakeThreadTransport) Invoke(ctx context.Context, inv api.Invocation) (api.Result, error) {
	if f.invokeFn != nil {
		return f.invokeFn(ctx, inv)
	}
	return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
}

func (f *fakeThreadTransport) PublishThreadFrame(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	f.published = append(f.published, opts)
	if f.publishFn != nil {
		return f.publishFn(ctx, opts)
	}
	id := opts.Request.ID
	if id == "" {
		id = "frm-1"
	}
	return api.ThreadPublishResult{ID: id, Seq: uint64(len(f.published)), TS: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}, nil
}

func (f *fakeThreadTransport) StreamThread(_ context.Context, _ client.ThreadStreamRequest) (client.ThreadStream, error) {
	return &sliceThreadStream{events: append([]client.ThreadStreamEvent(nil), f.streamEvs...)}, nil
}

type sliceThreadStream struct {
	events []client.ThreadStreamEvent
	index  int
}

func (s *sliceThreadStream) Next(_ context.Context) (client.ThreadStreamEvent, error) {
	if s.index >= len(s.events) {
		return client.ThreadStreamEvent{}, io.EOF
	}
	ev := s.events[s.index]
	s.index++
	return ev, nil
}

func (s *sliceThreadStream) Close() error { return nil }

func TestThreadPostWatchAndUnifiedShow(t *testing.T) {
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	const legacyRef = "kv://kv:sha256:" + digest
	const canonicalURI = "kv://sha256:" + digest

	t.Run("task post publishes typed frame and normalizes kv refs", func(t *testing.T) {
		tr := &fakeThreadTransport{}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1", "--kind", "diff",
			"--ref", legacyRef, "--mention", "service/reviewer", "--output", "text", "Patch ready",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if len(tr.published) != 1 {
			t.Fatalf("published = %d; want 1", len(tr.published))
		}
		got := tr.published[0]
		if got.ProjectID != "proj-1" || got.ThreadID != "task-1" || got.Request.Kind != api.ThreadKindDiff {
			t.Fatalf("published = %+v", got)
		}
		if len(got.Request.Refs) != 1 || got.Request.Refs[0] != canonicalURI {
			t.Fatalf("refs = %v; want [%s]", got.Request.Refs, canonicalURI)
		}
		if !strings.Contains(out.String(), "frame_id\tfrm-1") {
			t.Fatalf("stdout = %q", out.String())
		}
	})

	t.Run("task thread post rejects invalid kind with allowed list", func(t *testing.T) {
		tr := &fakeThreadTransport{}
		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1", "--kind", "note", "hi",
		}, ports)
		if code != cli.ExitUsage {
			t.Fatalf("exit = %d; want ExitUsage; stderr=%q", code, errOut.String())
		}
		if !strings.Contains(errOut.String(), "allowed: chat, prompt, agent, diff, ci, decision") {
			t.Fatalf("stderr = %q; want allowed kinds list", errOut.String())
		}
	})

	t.Run("task watch streams frames and stops on settled", func(t *testing.T) {
		ts := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		tr := &fakeThreadTransport{
			streamEvs: []client.ThreadStreamEvent{
				{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID: "f-1", Seq: 1, TS: ts, Kind: api.ThreadKindAgent, Author: "service/opencode", Body: "Tests passing.", Refs: []string{canonicalURI},
					},
				},
				{
					Type:    api.ThreadSSEEventSettled,
					Settled: &api.ThreadSettledEvent{State: "done", LastSeq: 1, ArchiveRef: "thread-archive:" + canonicalURI},
				},
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "watch", "task-1", "--project", "proj-1", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		if !strings.Contains(rendered, "[agent] service/opencode: Tests passing.") ||
			!strings.Contains(rendered, "[settled] state=done last_seq=1") {
			t.Fatalf("watch stdout = %q", rendered)
		}
	})

	t.Run("task show renders unified thread timeline when available", func(t *testing.T) {
		ts := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		tr := &fakeThreadTransport{
			invokeFn: func(_ context.Context, inv api.Invocation) (api.Result, error) {
				body, _ := json.Marshal(api.ThreadReadResult{
					ThreadID: "task-1", Title: "Unified room", State: "open", ContentVersion: 1, LifecycleVersion: 1,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			},
			streamEvs: []client.ThreadStreamEvent{
				{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID: "f-1", Seq: 1, TS: ts, Kind: api.ThreadKindChat, Author: "human/alice", Body: "Hello from unified thread",
					},
				},
				{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1},
				},
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "show", "task-1", "--project", "proj-1", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		if !strings.Contains(rendered, "timeline:") || !strings.Contains(rendered, "[chat] human/alice: Hello from unified thread") {
			t.Fatalf("show stdout = %q", rendered)
		}
	})

	t.Run("thread list renders PARENT column and orders parent before children", func(t *testing.T) {
		tr := &fakeThreadTransport{
			invokeFn: func(_ context.Context, inv api.Invocation) (api.Result, error) {
				body, _ := json.Marshal(api.ThreadListResult{
					Threads: []api.ThreadSummaryView{
						{ThreadID: "thr-child", ParentID: "thr-epic", Title: "Child task", State: "open"},
						{ThreadID: "thr-epic", Title: "Parent epic", State: "open"},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "list", "--project", "proj-1", "--output", "table",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		if !strings.Contains(rendered, "PARENT") {
			t.Fatalf("thread list missing PARENT column:\n%s", rendered)
		}
		epicIdx := strings.Index(rendered, "thr-epic")
		childIdx := strings.Index(rendered, "thr-child")
		if epicIdx < 0 || childIdx < 0 || epicIdx > childIdx {
			t.Fatalf("expected parent thr-epic before child thr-child:\n%s", rendered)
		}
	})

	t.Run("thread show renders children summary", func(t *testing.T) {
		tr := &fakeThreadTransport{
			invokeFn: func(_ context.Context, inv api.Invocation) (api.Result, error) {
				switch inv.Operation {
				case "thread.read":
					body, _ := json.Marshal(api.ThreadReadResult{
						ThreadID: "thr-epic", Title: "Parent epic", State: "open", ContentVersion: 1, LifecycleVersion: 1,
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				case "thread.list":
					body, _ := json.Marshal(api.ThreadListResult{
						Threads: []api.ThreadSummaryView{
							{ThreadID: "thr-child-1", ParentID: "thr-epic", Title: "Sub-item 1", State: "waiting"},
						},
					})
					return api.Result{Operation: inv.Operation, Body: body}, nil
				default:
					return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
				}
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "show", "thr-epic", "--project", "proj-1", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		if !strings.Contains(rendered, "children:") || !strings.Contains(rendered, "thr-child-1") {
			t.Fatalf("thread show missing children summary:\n%s", rendered)
		}
	})

	t.Run("inspect clearly marks running request action as waiting", func(t *testing.T) {
		tr := &fakeThreadTransport{
			invokeFn: func(_ context.Context, inv api.Invocation) (api.Result, error) {
				body, _ := json.Marshal(api.ExecutionInspectResult{
					ExecutionID: "exec-1",
					State:       "running",
					Version:     2,
					Actions: []api.ExecutionAction{
						{Index: 0, ActionID: "act-rev", Name: "review", Kind: "request", State: "running", Version: 1, Assignment: "role/reviewer"},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"inspect", "exec-1", "--output", "table",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		if !strings.Contains(rendered, "waiting_on") || !strings.Contains(rendered, "review (role/reviewer)") || !strings.Contains(rendered, "waiting (request)") {
			t.Fatalf("inspect output missing waiting request signal:\n%s", rendered)
		}
	})
}

func TestThreadPostAutoExtractsMentionsAndRendersDeliveryAndTurns(t *testing.T) {
	t.Run("merges and deduplicates explicit --mention with body mentions preserving order", func(t *testing.T) {
		tr := &fakeThreadTransport{}
		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1",
			"--mention", "service/reviewer",
			"--mention", "service/reviewer",
			"--output", "text",
			"Hey @service/coder and @reviewer please check with @qa and @agent",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		if len(tr.published) != 1 {
			t.Fatalf("published = %d; want 1", len(tr.published))
		}
		got := tr.published[0].Request.Mentions
		want := []string{"service/reviewer", "service/coder", "service/qa"}
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("mentions = %v; want %v", got, want)
		}
	})

	t.Run("auto-extraction respects ThreadMaxMentions bound", func(t *testing.T) {
		tr := &fakeThreadTransport{}
		ports, _, errOut := testPorts(tr)
		args := []string{"thread", "post", "task-1", "--project", "proj-1", "--output", "text"}
		for i := 0; i < api.ThreadMaxMentions-1; i++ {
			args = append(args, "--mention", "service/explicit-"+string(rune('a'+i)))
		}
		args = append(args, "Ping @service/extra-1 @service/extra-2 @service/extra-3")
		code := cli.Run(context.Background(), testConfig(), args, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		got := tr.published[0].Request.Mentions
		if len(got) != api.ThreadMaxMentions {
			t.Fatalf("mentions len = %d; want %d (%v)", len(got), api.ThreadMaxMentions, got)
		}
		if got[len(got)-1] != "service/extra-1" {
			t.Fatalf("last mention = %q; want service/extra-1", got[len(got)-1])
		}
	})

	t.Run("text output prints pending delivery_status and turn outcomes", func(t *testing.T) {
		tr := &fakeThreadTransport{
			publishFn: func(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
				return api.ThreadPublishResult{
					ID:             "frm-42",
					Seq:            7,
					TS:             time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
					DeliveryStatus: api.ThreadDeliveryStatusPending,
					Turns: []api.ThreadTurnOutcome{
						{ServiceID: "coder", TurnID: "turn-1", Status: api.ThreadTurnStatusQueued},
						{ServiceID: "qa", Status: api.ThreadTurnStatusUnavailable, Reason: "service offline"},
					},
				}, nil
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1", "--output", "text",
			"@service/coder @service/qa please verify",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; stderr=%q", code, errOut.String())
		}
		rendered := out.String()
		for _, want := range []string{
			"delivery_status\tpending\n",
			"turn\tcoder\tturn-1\tqueued\n",
			"turn\tqa\t-\tunavailable\tservice offline\n",
		} {
			if !strings.Contains(rendered, want) {
				t.Fatalf("stdout missing %q:\n%s", want, rendered)
			}
		}
	})

	t.Run("text output omits delivery_status when delivered and json stays pure", func(t *testing.T) {
		res := api.ThreadPublishResult{
			ID:             "frm-43",
			Seq:            8,
			TS:             time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC),
			DeliveryStatus: api.ThreadDeliveryStatusDelivered,
			Turns: []api.ThreadTurnOutcome{
				{ServiceID: "coder", TurnID: "turn-2", Status: api.ThreadTurnStatusQueued},
			},
		}
		tr := &fakeThreadTransport{
			publishFn: func(_ context.Context, _ client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
				return res, nil
			},
		}
		ports, out, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1", "--output", "text", "@service/coder go",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("text exit = %d; stderr=%q", code, errOut.String())
		}
		if strings.Contains(out.String(), "delivery_status") {
			t.Fatalf("text output should omit delivered delivery_status:\n%s", out.String())
		}
		if !strings.Contains(out.String(), "turn\tcoder\tturn-2\tqueued\n") {
			t.Fatalf("text output missing turn outcome:\n%s", out.String())
		}

		ports, out, errOut = testPorts(tr)
		code = cli.Run(context.Background(), testConfig(), []string{
			"thread", "post", "task-1", "--project", "proj-1", "--output", "json", "@service/coder go",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("json exit = %d; stderr=%q", code, errOut.String())
		}
		var decoded api.ThreadPublishResult
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatalf("json output invalid: %v (%q)", err, out.String())
		}
		if decoded.ID != "frm-43" || decoded.DeliveryStatus != api.ThreadDeliveryStatusDelivered || len(decoded.Turns) != 1 {
			t.Fatalf("decoded = %+v", decoded)
		}
	})
}
