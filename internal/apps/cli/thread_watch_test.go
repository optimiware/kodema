package cli_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
)

type blockingAfterCaughtUpStream struct {
	events []client.ThreadStreamEvent
	index  int
	closed atomic.Bool
}

func (s *blockingAfterCaughtUpStream) Next(ctx context.Context) (client.ThreadStreamEvent, error) {
	if s.index < len(s.events) {
		ev := s.events[s.index]
		s.index++
		return ev, nil
	}
	// Simulate a stream that stays open indefinitely after caught_up unless closed/cancelled.
	<-ctx.Done()
	return client.ThreadStreamEvent{}, ctx.Err()
}

func (s *blockingAfterCaughtUpStream) Close() error {
	s.closed.Store(true)
	return nil
}

type recordingThreadWatchTransport struct {
	lastReq client.ThreadStreamRequest
	stream  client.ThreadStream
}

func (t *recordingThreadWatchTransport) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
}

func (t *recordingThreadWatchTransport) PublishThreadFrame(_ context.Context, _ client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	return api.ThreadPublishResult{}, nil
}

func (t *recordingThreadWatchTransport) StreamThread(_ context.Context, req client.ThreadStreamRequest) (client.ThreadStream, error) {
	t.lastReq = req
	return t.stream, nil
}

type staticWatchCredentialSource struct {
	token string
}

func (s staticWatchCredentialSource) Credential(context.Context) (client.Credential, error) {
	return client.Credential{
		Kind:      client.KindSession,
		Token:     s.token,
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func TestThreadWatchNoLiveExitsAfterCaughtUp(t *testing.T) {
	ts := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	t.Run("text output exits cleanly after caught_up even if stream stays open", func(t *testing.T) {
		stream := &blockingAfterCaughtUpStream{
			events: []client.ThreadStreamEvent{
				{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID: "f-1", Seq: 1, TS: ts, Kind: api.ThreadKindChat, Author: "human/alice", Body: "Replayed hello",
					},
				},
				{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1},
				},
			},
		}
		tr := &recordingThreadWatchTransport{stream: stream}
		ports, out, errOut := testPorts(tr)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		code := cli.Run(ctx, testConfig(), []string{
			"thread", "watch", "task-1", "--project", "proj-1", "--no-live", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want ExitSuccess; stderr=%q", code, errOut.String())
		}
		if tr.lastReq.IncludeLive {
			t.Fatalf("StreamThread IncludeLive = true; want false for --no-live")
		}
		if !stream.closed.Load() {
			t.Fatal("expected stream.Close() to be called on exit")
		}
		if !strings.Contains(out.String(), "[chat] human/alice: Replayed hello") {
			t.Fatalf("stdout = %q; want replayed frame", out.String())
		}
	})

	t.Run("json output prints replayed frames and caught_up then exits cleanly", func(t *testing.T) {
		stream := &blockingAfterCaughtUpStream{
			events: []client.ThreadStreamEvent{
				{
					Type: api.ThreadSSEEventFrame,
					Frame: &api.ThreadFrame{
						ID: "f-1", Seq: 1, TS: ts, Kind: api.ThreadKindAgent, Author: "service/opencode", Body: "Done planning",
					},
				},
				{
					Type:     api.ThreadSSEEventCaughtUp,
					CaughtUp: &api.ThreadCaughtUpEvent{LastSeq: 1},
				},
			},
		}
		tr := &recordingThreadWatchTransport{stream: stream}
		ports, out, errOut := testPorts(tr)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		code := cli.Run(ctx, testConfig(), []string{
			"thread", "watch", "task-1", "--project", "proj-1", "--no-live", "--output", "json",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want ExitSuccess; stderr=%q", code, errOut.String())
		}
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("json lines = %d (%q); want 2 (frame + caught_up)", len(lines), out.String())
		}
		var ev1, ev2 client.ThreadStreamEvent
		if err := json.Unmarshal([]byte(lines[0]), &ev1); err != nil {
			t.Fatalf("unmarshal line 1: %v", err)
		}
		if err := json.Unmarshal([]byte(lines[1]), &ev2); err != nil {
			t.Fatalf("unmarshal line 2: %v", err)
		}
		if ev1.Type != api.ThreadSSEEventFrame || ev2.Type != api.ThreadSSEEventCaughtUp {
			t.Fatalf("events = [%s, %s]; want [frame, caught_up]", ev1.Type, ev2.Type)
		}
	})

	t.Run("real HTTPTransport does not reconnect after caught_up when --no-live is set", func(t *testing.T) {
		var requests atomic.Int32
		frameRaw, _ := json.Marshal(api.ThreadFrame{
			ID: "f-http-1", Seq: 1, TS: ts, Kind: api.ThreadKindChat, Author: "human/bob", Body: "Snapshot frame",
		})
		caughtUpRaw, _ := json.Marshal(api.ThreadCaughtUpEvent{LastSeq: 1})

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if got := r.URL.Query().Get("live"); got != "false" {
				t.Errorf("query live = %q; want false", got)
			}
			w.Header().Set("Content-Type", api.EventStreamMediaType+"; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "id: 1\nevent: frame\ndata: "+string(frameRaw)+"\n\n")
			_, _ = io.WriteString(w, "event: caught_up\ndata: "+string(caughtUpRaw)+"\n\n")
		}))
		defer srv.Close()

		tr := &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       staticWatchCredentialSource{token: "tok-test"},
		}
		ports, out, errOut := testPorts(tr)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		code := cli.Run(ctx, testConfig(), []string{
			"thread", "watch", "task-1", "--project", "proj-1", "--no-live", "--output", "text",
		}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("exit = %d; want ExitSuccess; stderr=%q", code, errOut.String())
		}
		if got := requests.Load(); got != 1 {
			t.Fatalf("HTTP requests = %d; want 1 (must not reconnect after caught_up)", got)
		}
		if !strings.Contains(out.String(), "[chat] human/bob: Snapshot frame") {
			t.Fatalf("stdout = %q; want Snapshot frame", out.String())
		}
	})
}
