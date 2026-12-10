package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
)

func TestHTTPTransportPublishThreadFrameRoomAndEphemeral(t *testing.T) {
	t.Run("durable room frame publish", func(t *testing.T) {
		wantTS := fixedNow()
		rt := &recordingRoundTripper{
			respond: func(req *http.Request, attempt int) (*http.Response, error) {
				raw, _ := json.Marshal(api.ThreadPublishResult{
					ID:  "frame-1",
					Seq: 7,
					TS:  wantTS,
				})
				return jsonResponse(http.StatusOK, string(raw)), nil
			},
		}
		tr := &client.HTTPTransport{
			BaseURL:      "https://api.kodema.example",
			RoundTripper: rt,
			Source: &fakeSource{credentials: []client.Credential{
				{Kind: client.KindSession, Token: "tok-room", ExpiresAt: fixedNow().Add(time.Hour)},
			}},
			Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
			Now:   fixedNow,
			Sleep: func(time.Duration) {},
		}

		res, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
			Request: api.ThreadPublishRequest{
				ID:       "frame-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"@reviewer"},
				Body:     "ready for review",
				Refs:     []string{"pr:42"},
				Meta:     map[string]string{"source": "cli"},
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame: %v", err)
		}
		if res.ID != "frame-1" || res.Seq != 7 || !res.TS.Equal(wantTS) {
			t.Fatalf("result = %+v; want ID=frame-1 Seq=7 TS=%v", res, wantTS)
		}

		reqs := rt.recorded()
		if len(reqs) != 1 {
			t.Fatalf("requests = %d; want 1", len(reqs))
		}
		if reqs[0].method != http.MethodPost {
			t.Fatalf("method = %q; want POST", reqs[0].method)
		}
		if reqs[0].url.Path != "/api/v1/projects/proj-1/threads/task-1/frames" {
			t.Fatalf("path = %q; want /api/v1/projects/proj-1/threads/task-1/frames", reqs[0].url.Path)
		}
		if reqs[0].url.RawQuery != "" {
			t.Fatalf("query = %q; want empty", reqs[0].url.RawQuery)
		}
		if reqs[0].header.Get("Content-Type") != api.MediaType {
			t.Fatalf("Content-Type = %q; want %s", reqs[0].header.Get("Content-Type"), api.MediaType)
		}
		if reqs[0].header.Get("Accept") != api.MediaType {
			t.Fatalf("Accept = %q; want %s", reqs[0].header.Get("Accept"), api.MediaType)
		}
		if reqs[0].header.Get("Authorization") != "Bearer tok-room" {
			t.Fatalf("Authorization = %q; want Bearer tok-room", reqs[0].header.Get("Authorization"))
		}
		var sent api.ThreadPublishRequest
		if err := json.Unmarshal(reqs[0].body, &sent); err != nil {
			t.Fatalf("unmarshal sent body: %v", err)
		}
		if sent.ID != "frame-1" || sent.Kind != api.ThreadKindChat || sent.Body != "ready for review" {
			t.Fatalf("sent request = %+v; unexpected payload", sent)
		}
	})

	t.Run("ephemeral live frame publish sets ephemeral query param", func(t *testing.T) {
		wantTS := fixedNow()
		rt := &recordingRoundTripper{
			respond: func(req *http.Request, attempt int) (*http.Response, error) {
				raw, _ := json.Marshal(api.ThreadPublishResult{TS: wantTS})
				return jsonResponse(http.StatusOK, string(raw)), nil
			},
		}
		tr := &client.HTTPTransport{
			BaseURL:      "https://api.kodema.example",
			RoundTripper: rt,
			Source: &fakeSource{credentials: []client.Credential{
				{Kind: client.KindExecution, Token: "tok-exec"},
			}},
			Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
			Now:   fixedNow,
			Sleep: func(time.Duration) {},
		}

		res, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
			Ephemeral: true,
			Request: api.ThreadPublishRequest{
				Kind: api.ThreadLiveKindDelta,
				Body: "streaming token...",
				Meta: map[string]string{"turn": "1"},
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame(ephemeral): %v", err)
		}
		if !res.TS.Equal(wantTS) {
			t.Fatalf("result TS = %v; want %v", res.TS, wantTS)
		}

		reqs := rt.recorded()
		if len(reqs) != 1 {
			t.Fatalf("requests = %d; want 1", len(reqs))
		}
		if reqs[0].url.Path != "/api/v1/projects/proj-1/threads/task-1/frames" {
			t.Fatalf("path = %q; want /api/v1/projects/proj-1/threads/task-1/frames", reqs[0].url.Path)
		}
		if reqs[0].url.Query().Get("ephemeral") != "true" {
			t.Fatalf("query = %q; want ephemeral=true", reqs[0].url.RawQuery)
		}
		if reqs[0].header.Get("Authorization") != "Bearer tok-exec" {
			t.Fatalf("Authorization = %q; want Bearer tok-exec", reqs[0].header.Get("Authorization"))
		}
	})
}

func TestHTTPTransportPublishThreadFrameRetryRules(t *testing.T) {
	t.Run("retries transient 503 and network error when durable with ID and refreshes bearer", func(t *testing.T) {
		wantTS := fixedNow()
		var sleeps []time.Duration
		rt := &recordingRoundTripper{
			respond: func(req *http.Request, attempt int) (*http.Response, error) {
				switch attempt {
				case 0:
					return nil, errors.New("dial tcp: connection reset")
				case 1:
					return errorResponse(http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "jetstream busy"), nil
				default:
					raw, _ := json.Marshal(api.ThreadPublishResult{ID: "msg-1", Seq: 3, TS: wantTS})
					return jsonResponse(http.StatusOK, string(raw)), nil
				}
			},
		}
		tr := &client.HTTPTransport{
			BaseURL:      "https://api.kodema.example",
			RoundTripper: rt,
			Source: &fakeSource{credentials: []client.Credential{
				{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
				{Kind: client.KindSession, Token: "tok-2", ExpiresAt: fixedNow().Add(time.Hour)},
				{Kind: client.KindSession, Token: "tok-3", ExpiresAt: fixedNow().Add(time.Hour)},
			}},
			Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: 2 * time.Millisecond, MaxDelay: 20 * time.Millisecond},
			Now:   fixedNow,
			Sleep: func(d time.Duration) { sleeps = append(sleeps, d) },
		}

		res, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
			Request: api.ThreadPublishRequest{
				ID:   "msg-1",
				Kind: api.ThreadKindAgent,
				Body: "idempotent frame",
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame: %v", err)
		}
		if res.ID != "msg-1" || res.Seq != 3 {
			t.Fatalf("result = %+v; want ID=msg-1 Seq=3", res)
		}
		reqs := rt.recorded()
		if len(reqs) != 3 {
			t.Fatalf("attempts = %d; want 3", len(reqs))
		}
		if reqs[0].header.Get("Authorization") != "Bearer tok-1" ||
			reqs[1].header.Get("Authorization") != "Bearer tok-2" ||
			reqs[2].header.Get("Authorization") != "Bearer tok-3" {
			t.Fatalf("expected fresh bearer per attempt, got %q, %q, %q",
				reqs[0].header.Get("Authorization"),
				reqs[1].header.Get("Authorization"),
				reqs[2].header.Get("Authorization"))
		}
		if len(sleeps) != 2 || sleeps[0] != 2*time.Millisecond || sleeps[1] != 4*time.Millisecond {
			t.Fatalf("sleeps = %v; want [2ms 4ms]", sleeps)
		}
	})

	t.Run("does not retry when durable request ID is empty", func(t *testing.T) {
		cases := []struct {
			name    string
			respond func(*http.Request, int) (*http.Response, error)
		}{
			{
				name: "503 dependency unavailable",
				respond: func(*http.Request, int) (*http.Response, error) {
					return errorResponse(http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "jetstream busy"), nil
				},
			},
			{
				name: "network error",
				respond: func(*http.Request, int) (*http.Response, error) {
					return nil, errors.New("connection refused")
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rt := &recordingRoundTripper{respond: tc.respond}
				tr := &client.HTTPTransport{
					BaseURL:      "https://api.kodema.example",
					RoundTripper: rt,
					Source: &fakeSource{credentials: []client.Credential{
						{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
					}},
					Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
					Now:   fixedNow,
					Sleep: func(time.Duration) {},
				}

				_, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
					ProjectID: "proj-1",
					ThreadID:  "task-1",
					Request: api.ThreadPublishRequest{
						Kind: api.ThreadKindChat,
						Body: "non-idempotent",
					},
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
					t.Fatalf("err = %v (class=%v); want dependency_unavailable", err, class)
				}
				if got := len(rt.recorded()); got != 1 {
					t.Fatalf("attempts = %d; want 1 (must not retry without ID)", got)
				}
			})
		}
	})

	t.Run("does not retry when ephemeral is true", func(t *testing.T) {
		cases := []struct {
			name    string
			respond func(*http.Request, int) (*http.Response, error)
		}{
			{
				name: "503 dependency unavailable",
				respond: func(*http.Request, int) (*http.Response, error) {
					return errorResponse(http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "nats unavailable"), nil
				},
			},
			{
				name: "network error",
				respond: func(*http.Request, int) (*http.Response, error) {
					return nil, errors.New("broken pipe")
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rt := &recordingRoundTripper{respond: tc.respond}
				tr := &client.HTTPTransport{
					BaseURL:      "https://api.kodema.example",
					RoundTripper: rt,
					Source: &fakeSource{credentials: []client.Credential{
						{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
					}},
					Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
					Now:   fixedNow,
					Sleep: func(time.Duration) {},
				}

				_, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
					ProjectID: "proj-1",
					ThreadID:  "task-1",
					Ephemeral: true,
					Request: api.ThreadPublishRequest{
						Kind: api.ThreadLiveKindPresence,
						Body: "typing",
					},
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
					t.Fatalf("err = %v (class=%v); want dependency_unavailable", err, class)
				}
				if got := len(rt.recorded()); got != 1 {
					t.Fatalf("attempts = %d; want 1 (must not retry ephemeral)", got)
				}
			})
		}
	})
}

func TestHTTPTransportPublishThreadFrameErrorPropagationAndRedirects(t *testing.T) {
	cases := []struct {
		name      string
		response  func() *http.Response
		wantClass fault.Class
		wantMsg   string
	}{
		{
			name: "400 invalid input",
			response: func() *http.Response {
				return errorResponse(http.StatusBadRequest, api.CodeInvalidInput, "bad frame")
			},
			wantClass: fault.InvalidInput,
			wantMsg:   "bad frame",
		},
		{
			name: "401 unauthenticated",
			response: func() *http.Response {
				return errorResponse(http.StatusUnauthorized, api.CodeUnauthenticated, "token expired")
			},
			wantClass: fault.Unauthenticated,
			wantMsg:   "token expired",
		},
		{
			name: "403 forbidden",
			response: func() *http.Response {
				return errorResponse(http.StatusForbidden, api.CodeForbidden, "access denied")
			},
			wantClass: fault.Forbidden,
			wantMsg:   "access denied",
		},
		{
			name: "404 not found",
			response: func() *http.Response {
				return errorResponse(http.StatusNotFound, api.CodeNotFound, "task not found")
			},
			wantClass: fault.NotFound,
			wantMsg:   "task not found",
		},
		{
			name: "409 version conflict (settled room)",
			response: func() *http.Response {
				return errorResponse(http.StatusConflict, api.CodeVersionConflict, "thread room is already settled")
			},
			wantClass: fault.VersionConflict,
			wantMsg:   "thread room is already settled",
		},
		{
			name: "302 redirect refused",
			response: func() *http.Response {
				return &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://evil.example/thread"}},
					Body:       io.NopCloser(strings.NewReader("")),
				}
			},
			wantClass: fault.InternalFailure,
		},
		{
			name: "malformed 200 JSON",
			response: func() *http.Response {
				return jsonResponse(http.StatusOK, "{not-json")
			},
			wantClass: fault.InternalFailure,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := &recordingRoundTripper{
				respond: func(*http.Request, int) (*http.Response, error) {
					return tc.response(), nil
				},
			}
			tr := &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: rt,
				Source: &fakeSource{credentials: []client.Credential{
					{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
				}},
				Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
				Now:   fixedNow,
				Sleep: func(time.Duration) {},
			}

			_, err := tr.PublishThreadFrame(context.Background(), client.ThreadPublishOptions{
				ProjectID: "proj-1",
				ThreadID:  "task-1",
				Request: api.ThreadPublishRequest{
					ID:   "msg-err",
					Kind: api.ThreadKindChat,
					Body: "hello",
				},
			})
			if class, ok := fault.ClassOf(err); !ok || class != tc.wantClass {
				t.Fatalf("err = %v (class=%v); want %v", err, class, tc.wantClass)
			}
			if tc.wantMsg != "" {
				if msg, ok := fault.MessageOf(err); !ok || msg != tc.wantMsg {
					t.Fatalf("message = %q (%v); want %q", msg, ok, tc.wantMsg)
				}
			}
			if got := len(rt.recorded()); got != 1 {
				t.Fatalf("attempts = %d; want 1 (never retry)", got)
			}
		})
	}
}

func TestHTTPTransportPublishThreadFrameValidation(t *testing.T) {
	validOpts := client.ThreadPublishOptions{
		ProjectID: "proj-1",
		ThreadID:  "task-1",
		Request: api.ThreadPublishRequest{
			ID:   "f1",
			Kind: api.ThreadKindChat,
			Body: "hi",
		},
	}

	cases := []struct {
		name      string
		transport *client.HTTPTransport
		opts      client.ThreadPublishOptions
	}{
		{
			name: "invalid project id",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: client.ThreadPublishOptions{
				ProjectID: "../escape",
				ThreadID:  "task-1",
				Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "hi"},
			},
		},
		{
			name: "invalid task id",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: client.ThreadPublishOptions{
				ProjectID: "proj-1",
				ThreadID:  "",
				Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "hi"},
			},
		},
		{
			name: "unknown durable kind",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: client.ThreadPublishOptions{
				ProjectID: "proj-1",
				ThreadID:  "task-1",
				Request:   api.ThreadPublishRequest{Kind: "bogus"},
			},
		},
		{
			name: "ephemeral with ID rejected",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: client.ThreadPublishOptions{
				ProjectID: "proj-1",
				ThreadID:  "task-1",
				Ephemeral: true,
				Request:   api.ThreadPublishRequest{ID: "not-allowed", Kind: api.ThreadLiveKindDelta, Body: "x"},
			},
		},
		{
			name: "nil RoundTripper",
			transport: &client.HTTPTransport{
				BaseURL: "https://api.kodema.example",
				Source:  &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:   client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: validOpts,
		},
		{
			name: "nil Source",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: validOpts,
		},
		{
			name: "invalid Retry",
			transport: &client.HTTPTransport{
				BaseURL:      "https://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{},
			},
			opts: validOpts,
		},
		{
			name: "cleartext remote BaseURL",
			transport: &client.HTTPTransport{
				BaseURL:      "http://api.kodema.example",
				RoundTripper: &recordingRoundTripper{},
				Source:       &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
				Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
			},
			opts: validOpts,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.transport.PublishThreadFrame(context.Background(), tc.opts)
			if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
				t.Fatalf("err = %v (class=%v); want invalid_input", err, class)
			}
		})
	}
}

func TestHTTPTransportStreamThreadAllEventTypesAndSettledNoReconnect(t *testing.T) {
	ts := fixedNow()
	frame1, _ := json.Marshal(api.ThreadFrame{
		ID:     "f1",
		Seq:    1,
		TS:     ts,
		Kind:   api.ThreadKindPrompt,
		Author: "human:alice",
		Body:   "fix issue #140",
	})
	caughtUp, _ := json.Marshal(api.ThreadCaughtUpEvent{LastSeq: 1})
	live1, _ := json.Marshal(api.ThreadLiveFrame{
		TS:     ts.Add(time.Second),
		Kind:   api.ThreadLiveKindDelta,
		Author: "agent:coder",
		Body:   "working on it...",
	})
	overflow, _ := json.Marshal(api.ThreadLiveOverflowEvent{Dropped: 4})
	settled, _ := json.Marshal(api.ThreadSettledEvent{
		State:      "completed",
		ArchiveRef: "thread-archive:kv://sha256:" + strings.Repeat("a", 64),
		LastSeq:    1,
	})

	payload := ": keepalive\n\n" +
		"id: 1\nevent: frame\ndata: " + string(frame1) + "\n\n" +
		": keepalive\n\n" +
		"event: caught_up\ndata: " + string(caughtUp) + "\n\n" +
		"event: live\ndata: " + string(live1) + "\n\n" +
		"event: live_overflow\ndata: " + string(overflow) + "\n\n" +
		"event: settled\ndata: " + string(settled) + "\n\n"

	var (
		calls      atomic.Int32
		bodyClosed atomic.Bool
		gotURL     string
		gotLastID  string
	)
	rt := sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		n := calls.Add(1)
		if n > 1 {
			t.Errorf("unexpected reconnect attempt #%d after settled", n)
		}
		gotURL = req.URL.String()
		gotLastID = req.Header.Get("Last-Event-ID")
		body := &closeTrackingReadCloser{
			Reader: strings.NewReader(payload),
			onClose: func() {
				bodyClosed.Store(true)
			},
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType + "; charset=utf-8"}},
			Body:       body,
			Request:    req,
		}, nil
	})

	tr := &client.HTTPTransport{
		BaseURL:      "https://api.kodema.example",
		RoundTripper: rt,
		Source: &fakeSource{credentials: []client.Credential{
			{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
		}},
		Now:   fixedNow,
		Sleep: func(time.Duration) {},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := tr.StreamThread(ctx, client.ThreadStreamRequest{
		ProjectID:   "proj-1",
		ThreadID:    "task-1",
		AfterSeq:    0,
		IncludeLive: true,
	})
	if err != nil {
		t.Fatalf("StreamThread: %v", err)
	}
	defer stream.Close()

	if gotURL != "https://api.kodema.example/api/v1/projects/proj-1/threads/task-1/stream?live=true" {
		t.Fatalf("initial URL = %q; want live=true without after_seq", gotURL)
	}
	if gotLastID != "" {
		t.Fatalf("initial Last-Event-ID = %q; want empty", gotLastID)
	}

	// 1. frame
	ev, err := stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next(frame): %v", err)
	}
	if ev.Type != api.ThreadSSEEventFrame || ev.Frame == nil || ev.Frame.ID != "f1" || ev.Frame.Seq != 1 {
		t.Fatalf("event 1 = %+v; want frame f1 seq 1", ev)
	}

	// 2. caught_up
	ev, err = stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next(caught_up): %v", err)
	}
	if ev.Type != api.ThreadSSEEventCaughtUp || ev.CaughtUp == nil || ev.CaughtUp.LastSeq != 1 {
		t.Fatalf("event 2 = %+v; want caught_up last_seq=1", ev)
	}

	// 3. live
	ev, err = stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next(live): %v", err)
	}
	if ev.Type != api.ThreadSSEEventLive || ev.Live == nil || ev.Live.Kind != api.ThreadLiveKindDelta || ev.Live.Body != "working on it..." {
		t.Fatalf("event 3 = %+v; want live delta", ev)
	}

	// 4. live_overflow
	ev, err = stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next(live_overflow): %v", err)
	}
	if ev.Type != api.ThreadSSEEventLiveOverflow || ev.Overflow == nil || ev.Overflow.Dropped != 4 {
		t.Fatalf("event 4 = %+v; want live_overflow dropped=4", ev)
	}

	// 5. settled
	ev, err = stream.Next(ctx)
	if err != nil {
		t.Fatalf("Next(settled): %v", err)
	}
	if ev.Type != api.ThreadSSEEventSettled || ev.Settled == nil || ev.Settled.State != "completed" || ev.Settled.LastSeq != 1 {
		t.Fatalf("event 5 = %+v; want settled completed", ev)
	}
	if !bodyClosed.Load() {
		t.Fatal("underlying response body was not closed upon settled event")
	}

	// 6. Subsequent Next calls return io.EOF WITHOUT reconnecting.
	for i := range 2 {
		_, err = stream.Next(ctx)
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Next after settled #%d err = %v; want io.EOF", i+1, err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("dial calls = %d; want 1 (must not reconnect after settled)", got)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close after settled: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestHTTPTransportStreamThreadReconnectDedupeAndAuthRefresh(t *testing.T) {
	ts := fixedNow()
	frameJSON := func(id string, seq uint64, body string) string {
		raw, _ := json.Marshal(api.ThreadFrame{
			ID:     id,
			Seq:    seq,
			TS:     ts,
			Kind:   api.ThreadKindAgent,
			Author: "agent:worker",
			Body:   body,
		})
		return string(raw)
	}
	caughtUpJSON := func(lastSeq uint64) string {
		raw, _ := json.Marshal(api.ThreadCaughtUpEvent{LastSeq: lastSeq})
		return string(raw)
	}
	liveJSON := func(body string) string {
		raw, _ := json.Marshal(api.ThreadLiveFrame{
			TS:     ts,
			Kind:   api.ThreadLiveKindDelta,
			Author: "agent:worker",
			Body:   body,
		})
		return string(raw)
	}
	settledJSON := func(lastSeq uint64) string {
		raw, _ := json.Marshal(api.ThreadSettledEvent{State: "completed", LastSeq: lastSeq})
		return string(raw)
	}

	var (
		mu              sync.Mutex
		calls           int
		seenLastEventID []string
		seenQueries     []string
		seenAuth        []string
	)
	rt := sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		calls++
		call := calls
		seenLastEventID = append(seenLastEventID, req.Header.Get("Last-Event-ID"))
		seenQueries = append(seenQueries, req.URL.RawQuery)
		seenAuth = append(seenAuth, req.Header.Get("Authorization"))
		mu.Unlock()

		switch call {
		case 1:
			// Emit frame 6, caught_up(6), frame 7, live delta, then disconnect cleanly (EOF).
			payload := ": keepalive\n\n" +
				"id: 6\nevent: frame\ndata: " + frameJSON("f6", 6, "six") + "\n\n" +
				"event: caught_up\ndata: " + caughtUpJSON(6) + "\n\n" +
				"id: 7\nevent: frame\ndata: " + frameJSON("f7", 7, "seven") + "\n\n" +
				"event: live\ndata: " + liveJSON("ephemeral-chunk") + "\n\n"
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
				Body:       io.NopCloser(strings.NewReader(payload)),
				Request:    req,
			}, nil
		case 2:
			// Reconnect replays overlapping seq 7, duplicate ID f6 with seq 8,
			// redundant caught_up(8), then new frame seq 9 and settled(9).
			payload := "id: 7\nevent: frame\ndata: " + frameJSON("f7", 7, "seven-dup") + "\n\n" +
				"id: 8\nevent: frame\ndata: " + frameJSON("f6", 8, "six-dup-id") + "\n\n" +
				"event: caught_up\ndata: " + caughtUpJSON(8) + "\n\n" +
				"id: 9\nevent: frame\ndata: " + frameJSON("f9", 9, "nine") + "\n\n" +
				"event: settled\ndata: " + settledJSON(9) + "\n\n"
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
				Body:       io.NopCloser(strings.NewReader(payload)),
				Request:    req,
			}, nil
		default:
			return nil, errors.New("unexpected extra reconnect")
		}
	})

	tr := &client.HTTPTransport{
		BaseURL:      "https://api.kodema.example",
		RoundTripper: rt,
		Source: &fakeSource{credentials: []client.Credential{
			{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
			{Kind: client.KindSession, Token: "tok-2-refreshed", ExpiresAt: fixedNow().Add(2 * time.Hour)},
		}},
		Retry: client.RetryPolicy{MaxAttempts: 2, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
		Now:   fixedNow,
		Sleep: func(time.Duration) {},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := tr.StreamThread(ctx, client.ThreadStreamRequest{
		ProjectID:   "proj-1",
		ThreadID:    "task-1",
		AfterSeq:    5,
		IncludeLive: false,
	})
	if err != nil {
		t.Fatalf("StreamThread: %v", err)
	}
	defer stream.Close()

	var events []string
	for {
		ev, err := stream.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		switch ev.Type {
		case api.ThreadSSEEventFrame:
			events = append(events, "frame:"+ev.Frame.ID)
		case api.ThreadSSEEventCaughtUp:
			events = append(events, "caught_up")
		case api.ThreadSSEEventLive:
			events = append(events, "live:"+ev.Live.Body)
		case api.ThreadSSEEventSettled:
			events = append(events, "settled")
		default:
			t.Fatalf("unexpected event type %q", ev.Type)
		}
	}

	want := "frame:f6,caught_up,frame:f7,live:ephemeral-chunk,frame:f9,settled"
	if got := strings.Join(events, ","); got != want {
		t.Fatalf("events = %q; want %q", got, want)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenLastEventID) != 2 || seenLastEventID[0] != "" || seenLastEventID[1] != "7" {
		t.Fatalf("Last-Event-ID headers = %v; want [\"\", \"7\"]", seenLastEventID)
	}
	if len(seenQueries) != 2 || seenQueries[0] != "after_seq=5&live=false" || seenQueries[1] != "after_seq=7&live=false" {
		t.Fatalf("queries = %v; want [after_seq=5&live=false after_seq=7&live=false]", seenQueries)
	}
	if len(seenAuth) != 2 || seenAuth[0] != "Bearer tok-1" || seenAuth[1] != "Bearer tok-2-refreshed" {
		t.Fatalf("Authorization headers = %v; want refreshed token on reconnect", seenAuth)
	}
}

func TestHTTPTransportStreamThreadCaughtUpAdvancesSeqAcrossReconnect(t *testing.T) {
	ts := fixedNow()
	caughtUpRaw, _ := json.Marshal(api.ThreadCaughtUpEvent{LastSeq: 12})
	frame13Raw, _ := json.Marshal(api.ThreadFrame{
		ID:     "f13",
		Seq:    13,
		TS:     ts,
		Kind:   api.ThreadKindChat,
		Author: "human:bob",
		Body:   "after idle caught_up",
	})

	var (
		mu              sync.Mutex
		calls           int
		seenLastEventID []string
		seenQueries     []string
	)
	rt := sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
		mu.Lock()
		calls++
		call := calls
		seenLastEventID = append(seenLastEventID, req.Header.Get("Last-Event-ID"))
		seenQueries = append(seenQueries, req.URL.RawQuery)
		mu.Unlock()

		if call == 1 {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
				Body:       io.NopCloser(strings.NewReader("event: caught_up\ndata: " + string(caughtUpRaw) + "\n\n")),
				Request:    req,
			}, nil
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
			Body:       io.NopCloser(strings.NewReader("id: 13\nevent: frame\ndata: " + string(frame13Raw) + "\n\n")),
			Request:    req,
		}, nil
	})

	tr := &client.HTTPTransport{
		BaseURL:      "https://api.kodema.example",
		RoundTripper: rt,
		Source: &fakeSource{credentials: []client.Credential{
			{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
		}},
		Now:   fixedNow,
		Sleep: func(time.Duration) {},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := tr.StreamThread(ctx, client.ThreadStreamRequest{
		ProjectID: "proj-1",
		ThreadID:  "task-1",
	})
	if err != nil {
		t.Fatalf("StreamThread: %v", err)
	}
	defer stream.Close()

	ev1, err := stream.Next(ctx)
	if err != nil || ev1.Type != api.ThreadSSEEventCaughtUp || ev1.CaughtUp.LastSeq != 12 {
		t.Fatalf("ev1 = %+v, err = %v; want caught_up 12", ev1, err)
	}
	ev2, err := stream.Next(ctx)
	if err != nil || ev2.Type != api.ThreadSSEEventFrame || ev2.Frame.Seq != 13 {
		t.Fatalf("ev2 = %+v, err = %v; want frame 13", ev2, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenLastEventID) != 2 || seenLastEventID[0] != "" || seenLastEventID[1] != "12" {
		t.Fatalf("Last-Event-ID = %v; want [\"\", \"12\"]", seenLastEventID)
	}
	if len(seenQueries) != 2 || seenQueries[1] != "after_seq=12&live=false" {
		t.Fatalf("queries = %v; want after_seq=12&live=false on reconnect", seenQueries)
	}
}

func TestHTTPTransportStreamThreadPermanentAndRetryableErrors(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		code         string
		message      string
		wantClass    fault.Class
		wantAttempts int32
	}{
		{
			name:         "401 unauthenticated fails immediately",
			status:       http.StatusUnauthorized,
			code:         api.CodeUnauthenticated,
			message:      "missing bearer token",
			wantClass:    fault.Unauthenticated,
			wantAttempts: 1,
		},
		{
			name:         "403 forbidden fails immediately",
			status:       http.StatusForbidden,
			code:         api.CodeForbidden,
			message:      "thread stream denied",
			wantClass:    fault.Forbidden,
			wantAttempts: 1,
		},
		{
			name:         "404 not found fails immediately",
			status:       http.StatusNotFound,
			code:         api.CodeNotFound,
			message:      "task not found",
			wantClass:    fault.NotFound,
			wantAttempts: 1,
		},
		{
			name:         "503 dependency unavailable retries on initial dial",
			status:       http.StatusServiceUnavailable,
			code:         api.CodeDependencyUnavailable,
			message:      "jetstream unavailable",
			wantClass:    fault.DependencyUnavailable,
			wantAttempts: 3,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.Header().Set("Content-Type", api.MediaType)
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(api.Error{
					Code:    tc.code,
					Message: tc.message,
				})
			}))
			defer server.Close()

			tr := &client.HTTPTransport{
				BaseURL:      server.URL,
				RoundTripper: contextCheckedBodyRoundTripper{base: server.Client().Transport},
				Source: &fakeSource{credentials: []client.Credential{
					{Kind: client.KindSession, Token: "tok-1", ExpiresAt: fixedNow().Add(time.Hour)},
				}},
				Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
				Now:   fixedNow,
				Sleep: func(time.Duration) {},
			}

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := tr.StreamThread(ctx, client.ThreadStreamRequest{
				ProjectID: "proj-1",
				ThreadID:  "task-1",
			})
			if class, ok := fault.ClassOf(err); !ok || class != tc.wantClass {
				t.Fatalf("err = %v (class=%v); want %v", err, class, tc.wantClass)
			}
			if msg, ok := fault.MessageOf(err); !ok || msg != tc.message {
				t.Fatalf("message = %q (%v); want %q", msg, ok, tc.message)
			}
			if got := attempts.Load(); got != tc.wantAttempts {
				t.Fatalf("attempts = %d; want %d", got, tc.wantAttempts)
			}
		})
	}
}

func TestHTTPTransportStreamThreadEdgeCasesAndBackoff(t *testing.T) {
	t.Run("invalid path fails before dialing", func(t *testing.T) {
		called := false
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(*http.Request) (*http.Response, error) {
				called = true
				return nil, errors.New("should not dial")
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
		}
		_, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "../bad",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("err = %v (class=%v); want invalid_input", err, class)
		}
		if called {
			t.Fatal("RoundTripper should not have been called")
		}
	})

	t.Run("rejects 3xx redirect and non-event-stream 200 OK non-retryably", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			resp *http.Response
		}{
			{
				name: "302 redirect",
				resp: &http.Response{
					StatusCode: http.StatusFound,
					Header:     http.Header{"Location": []string{"https://other.example"}},
					Body:       io.NopCloser(strings.NewReader("")),
				},
			},
			{
				name: "text/html 200 OK",
				resp: &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"text/html"}},
					Body:       io.NopCloser(strings.NewReader("<html></html>")),
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				calls := 0
				tr := &client.HTTPTransport{
					BaseURL: "https://api.kodema.example",
					RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
						calls++
						resp := *tc.resp
						resp.Request = req
						return &resp, nil
					}),
					Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
					Retry:  client.RetryPolicy{MaxAttempts: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond},
					Now:    fixedNow,
					Sleep:  func(time.Duration) {},
				}
				_, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
					ProjectID: "proj-1",
					ThreadID:  "task-1",
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
					t.Fatalf("err = %v (class=%v); want internal_failure", err, class)
				}
				if calls != 1 {
					t.Fatalf("calls = %d; want 1", calls)
				}
			})
		}
	})

	t.Run("malformed SSE payload fails non-retryably", func(t *testing.T) {
		calls := 0
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
					Body:       io.NopCloser(strings.NewReader("event: frame\ndata: {bad-json\n\n")),
					Request:    req,
				}, nil
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
			Now:    fixedNow,
			Sleep:  func(time.Duration) {},
		}
		stream, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()
		_, err = stream.Next(context.Background())
		if class, ok := fault.ClassOf(err); !ok || class != fault.InternalFailure {
			t.Fatalf("Next err = %v (class=%v); want internal_failure", err, class)
		}
		if calls != 1 {
			t.Fatalf("calls = %d; want 1", calls)
		}
	})

	t.Run("repeated zero-event EOFs back off exponentially", func(t *testing.T) {
		var (
			mu     sync.Mutex
			sleeps []time.Duration
			calls  int
		)
		frame1Raw, _ := json.Marshal(api.ThreadFrame{
			ID:     "f1",
			Seq:    1,
			TS:     fixedNow(),
			Kind:   api.ThreadKindChat,
			Author: "alice",
			Body:   "recovered",
		})
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				mu.Lock()
				calls++
				n := calls
				mu.Unlock()
				if n < 4 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
					Body:       io.NopCloser(strings.NewReader("id: 1\nevent: frame\ndata: " + string(frame1Raw) + "\n\n")),
					Request:    req,
				}, nil
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
			Retry:  client.RetryPolicy{MaxAttempts: 3, BaseDelay: 5 * time.Millisecond, MaxDelay: 50 * time.Millisecond},
			Now:    fixedNow,
			Sleep: func(d time.Duration) {
				mu.Lock()
				sleeps = append(sleeps, d)
				mu.Unlock()
			},
		}

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		stream, err := tr.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		ev, err := stream.Next(ctx)
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if ev.Type != api.ThreadSSEEventFrame || ev.Frame.ID != "f1" {
			t.Fatalf("ev = %+v; want frame f1", ev)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sleeps) < 2 {
			t.Fatalf("sleeps = %v; want >= 2 backoff sleeps", sleeps)
		}
	})
}

func TestHTTPTransportStreamThreadCancelAndCloseConcurrency(t *testing.T) {
	t.Run("context cancel unblocks Next and closes body", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()

		var bodyClosed atomic.Bool
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
					Body: &closeTrackingReadCloser{
						Reader: pr,
						onClose: func() {
							bodyClosed.Store(true)
							_ = pr.Close()
						},
					},
					Request: req,
				}, nil
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
			Now:    fixedNow,
			Sleep:  func(time.Duration) {},
		}

		stream, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		nextCtx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, err := stream.Next(nextCtx)
			errCh <- err
		}()

		time.Sleep(15 * time.Millisecond)
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Next err = %v; want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Next did not unblock after context cancellation")
		}
		if !bodyClosed.Load() {
			t.Fatal("active body was not closed upon context cancellation")
		}
	})

	t.Run("concurrent Close unblocks blocked Next with io.EOF", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()

		var bodyClosed atomic.Bool
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
					Body: &closeTrackingReadCloser{
						Reader: pr,
						onClose: func() {
							bodyClosed.Store(true)
							_ = pr.Close()
						},
					},
					Request: req,
				}, nil
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
			Now:    fixedNow,
			Sleep:  func(time.Duration) {},
		}

		stream, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, err := stream.Next(context.Background())
			errCh <- err
		}()

		time.Sleep(15 * time.Millisecond)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_ = stream.Close()
			}()
		}
		wg.Wait()

		select {
		case err := <-errCh:
			if !errors.Is(err, io.EOF) {
				t.Fatalf("Next err = %v; want io.EOF", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Next did not unblock after concurrent Close")
		}
		if !bodyClosed.Load() {
			t.Fatal("active body was not closed upon Close")
		}
	})

	t.Run("Close unblocks Next while sleeping in reconnect backoff", func(t *testing.T) {
		var calls atomic.Int32
		tr := &client.HTTPTransport{
			BaseURL: "https://api.kodema.example",
			RoundTripper: sseRoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				if calls.Add(1) == 1 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{api.EventStreamMediaType}},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    req,
					}, nil
				}
				return nil, errors.New("temporary disconnect")
			}),
			Source: &fakeSource{credentials: []client.Credential{{Kind: client.KindExecution, Token: "tok"}}},
			Retry:  client.RetryPolicy{MaxAttempts: 3, BaseDelay: 5 * time.Second, MaxDelay: 10 * time.Second},
			Now:    fixedNow,
		}

		stream, err := tr.StreamThread(context.Background(), client.ThreadStreamRequest{
			ProjectID: "proj-1",
			ThreadID:  "task-1",
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, err := stream.Next(context.Background())
			errCh <- err
		}()

		time.Sleep(30 * time.Millisecond)
		if err := stream.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		select {
		case err := <-errCh:
			if !errors.Is(err, io.EOF) {
				t.Fatalf("Next err = %v; want io.EOF", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatal("Close did not unblock reconnect backoff sleep")
		}
	})
}

type closeTrackingReadCloser struct {
	io.Reader
	once    sync.Once
	onClose func()
}

func (c *closeTrackingReadCloser) Close() error {
	c.once.Do(func() {
		if c.onClose != nil {
			c.onClose()
		}
	})
	return nil
}
