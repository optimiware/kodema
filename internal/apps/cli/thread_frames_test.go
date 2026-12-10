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
	published []client.ThreadPublishOptions
	streamEvs []client.ThreadStreamEvent
}

func (f *fakeThreadTransport) Invoke(ctx context.Context, inv api.Invocation) (api.Result, error) {
	if f.invokeFn != nil {
		return f.invokeFn(ctx, inv)
	}
	return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
}

func (f *fakeThreadTransport) PublishThreadFrame(_ context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	f.published = append(f.published, opts)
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
}
