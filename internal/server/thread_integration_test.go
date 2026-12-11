package server

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/bridges"
)

func TestThreadRoom_CompositionEndToEnd(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-thread")
	projA := id.ProjectID("proj-a")
	projB := id.ProjectID("proj-b")
	scopeA := tenancy.Scope{TenantID: tenantID, ProjectID: projA}
	scopeB := tenancy.Scope{TenantID: tenantID, ProjectID: projB}

	const (
		adminToken   = "dev-thread-admin"
		engAToken    = "dev-thread-eng-a"
		viewerAToken = "dev-thread-viewer-a"
		engBToken    = "dev-thread-eng-b"
	)

	clock := bridges.NewSystemClock()
	memStore := memory.NewWithClock(clock.Now)
	broker, err := newInProcessBroker(clock)
	if err != nil {
		t.Fatalf("newInProcessBroker: %v", err)
	}
	rt := &fakeRuntime{}

	cfg := Config{
		Profile: ProfileDevelopment,
		Installation: installation.Config{
			Environment: installation.EnvironmentDevelopment,
			State:       installation.StateMemory,
			Messaging:   installation.MessagingMemory,
			Runtime:     installation.RuntimeProcess,
			Keys:        installation.KeyEphemeral,
			PublicURL:   "http://127.0.0.1:8080",
		},
		InstallationID: "inst-thread-e2e",
		DataDir:        t.TempDir(),
		LoopInterval:   10 * time.Millisecond,
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Thread Tenant",
				ProjectID:      projA,
				ProjectName:    "Project A",
				AdminPrincipal: "human-admin",
			},
			Tokens: []DevToken{
				{
					Credential: adminToken,
					Principal: identity.Principal{
						ID:      "human-admin",
						Kind:    identity.KindHuman,
						Scope:   tenancy.Scope{TenantID: tenantID},
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer, tenancy.RoleReviewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: engAToken,
					Principal: identity.Principal{
						ID:      "human-eng-a",
						Kind:    identity.KindHuman,
						Scope:   scopeA,
						Roles:   []tenancy.Role{tenancy.RoleEngineer, tenancy.RoleReviewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: viewerAToken,
					Principal: identity.Principal{
						ID:      "human-viewer-a",
						Kind:    identity.KindHuman,
						Scope:   scopeA,
						Roles:   []tenancy.Role{tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: engBToken,
					Principal: identity.Principal{
						ID:      "human-eng-b",
						Kind:    identity.KindHuman,
						Scope:   scopeB,
						Roles:   []tenancy.Role{tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
			},
		},
		Adapters: &Adapters{
			Store:       memStore,
			Scanner:     memStore,
			Controller:  memStore.Controller(),
			Outbox:      memStore,
			Credentials: memStore,
			Publisher:   broker,
			Invalidator: broker,
			Runtime:     rt,
			Workspace:   rt,
			Clock:       clock,
		},
	}

	app, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := app.start(ctx); err != nil {
		t.Fatalf("app.start: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := app.Close(context.Background()); closeErr != nil {
			t.Errorf("app.Close: %v", closeErr)
		}
	})

	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	newClient := func(tok string) *client.HTTPTransport {
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       &staticEventStreamCredSource{kind: client.KindSession, token: tok, exp: time.Now().Add(time.Hour)},
			Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		}
	}

	adminClient := newClient(adminToken)
	engAClient := newClient(engAToken)
	viewerAClient := newClient(viewerAToken)
	engBClient := newClient(engBToken)

	invoke := func(tb testing.TB, tr *client.HTTPTransport, op string, body any, key string, version *uint64) []byte {
		tb.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			tb.Fatalf("marshal %s: %v", op, err)
		}
		res, err := tr.Invoke(ctx, api.Invocation{
			Operation: op,
			Request: api.Request{
				Input:           raw,
				IdempotencyKey:  key,
				ExpectedVersion: version,
			},
		})
		if err != nil {
			tb.Fatalf("invoke %s: %v", op, err)
		}
		return res.Body
	}

	// Provision Project B and memberships in Project A & B.
	invoke(t, adminClient, "project.create", map[string]any{
		"tenant_id":  string(tenantID),
		"project_id": string(projB),
		"name":       "Project B",
	}, "k-proj-b", nil)
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id":   string(projA),
		"principal_id": "human-eng-a",
		"roles":        []string{"engineer", "reviewer"},
	}, "k-mem-eng-a", nil)
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id":   string(projA),
		"principal_id": "human-viewer-a",
		"roles":        []string{"viewer"},
	}, "k-mem-viewer-a", nil)
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id":   string(projB),
		"principal_id": "human-eng-b",
		"roles":        []string{"engineer"},
	}, "k-mem-eng-b", nil)

	createTask := func(tb testing.TB, title, key string) api.ThreadCreateResult {
		tb.Helper()
		raw := invoke(tb, engAClient, "thread.create", map[string]any{
			"project_id": string(projA),
			"title":      title,
		}, key, nil)
		var created api.ThreadCreateResult
		if err := json.Unmarshal(raw, &created); err != nil {
			tb.Fatalf("decode thread.create: %v", err)
		}
		return created
	}

	readTask := func(tb testing.TB, threadID string) api.ThreadReadResult {
		tb.Helper()
		raw := invoke(tb, engAClient, "thread.read", map[string]any{
			"thread_id": threadID,
		}, "", nil)
		var out api.ThreadReadResult
		if err := json.Unmarshal(raw, &out); err != nil {
			tb.Fatalf("decode thread.read: %v", err)
		}
		return out
	}

	readKVArchive := func(tb testing.TB, archiveRef string) []api.ThreadFrame {
		tb.Helper()
		key, err := thread.ParseArchiveRef(archiveRef)
		if err != nil {
			tb.Fatalf("ParseArchiveRef(%q): %v", archiveRef, err)
		}
		raw := invoke(tb, engAClient, "kv.get", map[string]any{
			"project_id": string(projA),
			"key":        string(key),
		}, "", nil)
		var kvRes api.KVGetResult
		if err := json.Unmarshal(raw, &kvRes); err != nil {
			tb.Fatalf("decode kv.get: %v", err)
		}
		if kvRes.ContentType != "application/x-ndjson" {
			tb.Fatalf("kv archive content_type = %q; want application/x-ndjson", kvRes.ContentType)
		}
		data, err := base64.StdEncoding.DecodeString(kvRes.DataBase64)
		if err != nil {
			tb.Fatalf("base64 decode kv archive: %v", err)
		}
		return decodeArchiveNDJSON(data)
	}

	nextEvent := func(tb testing.TB, stream client.ThreadStream, timeout time.Duration) (client.ThreadStreamEvent, error) {
		tb.Helper()
		readCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return stream.Next(readCtx)
	}

	t.Run("auth_visibility_and_method_checks", func(t *testing.T) {
		created := createTask(t, "Auth checks task", "k-task-auth")

		// Unauthenticated POST & GET -> 401.
		resp, err := srv.Client().Post(srv.URL+"/api/v1/projects/proj-a/threads/"+created.ThreadID+"/frames", api.MediaType, strings.NewReader(`{"kind":"chat","body":"hi"}`))
		if err != nil {
			t.Fatalf("POST unauthenticated: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated POST status = %d; want 401", resp.StatusCode)
		}

		resp, err = srv.Client().Get(srv.URL + "/api/v1/projects/proj-a/threads/" + created.ThreadID + "/stream")
		if err != nil {
			t.Fatalf("GET unauthenticated: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET status = %d; want 401", resp.StatusCode)
		}

		// Wrong HTTP methods -> 405 Method Not Allowed with Allow header.
		getOnPublishReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/"+created.ThreadID+"/frames", nil)
		getOnPublishReq.Header.Set("Authorization", "Bearer "+engAToken)
		resp, err = srv.Client().Do(getOnPublishReq)
		if err != nil {
			t.Fatalf("GET /frames: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != http.MethodPost {
			t.Fatalf("GET /frames status=%d Allow=%q; want 405 Allow=POST", resp.StatusCode, resp.Header.Get("Allow"))
		}

		postOnStreamReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/v1/projects/proj-a/threads/"+created.ThreadID+"/stream", strings.NewReader(`{}`))
		postOnStreamReq.Header.Set("Authorization", "Bearer "+engAToken)
		resp, err = srv.Client().Do(postOnStreamReq)
		if err != nil {
			t.Fatalf("POST /thread/stream: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed || resp.Header.Get("Allow") != http.MethodGet {
			t.Fatalf("POST /thread/stream status=%d Allow=%q; want 405 Allow=GET", resp.StatusCode, resp.Header.Get("Allow"))
		}

		// Viewer write -> 403 Forbidden; viewer read -> 200 OK.
		_, err = viewerAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "viewer cannot write"},
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("viewer publish err = %v (class=%v); want forbidden", err, class)
		}
		vStream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID:   string(projA),
			ThreadID:    created.ThreadID,
			IncludeLive: true,
		})
		if err != nil {
			t.Fatalf("viewer StreamThread: %v", err)
		}
		ev, err := nextEvent(t, vStream, 2*time.Second)
		if err != nil || ev.Type != api.ThreadSSEEventCaughtUp {
			t.Fatalf("viewer initial event = (%+v, %v); want caught_up", ev, err)
		}
		_ = vStream.Close()

		// Foreign project engineer -> 404 NotFound on both POST and GET.
		_, err = engBClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "foreign"},
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("foreign publish err = %v (class=%v); want not_found", err, class)
		}
		_, err = engBClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("foreign stream err = %v (class=%v); want not_found", err, class)
		}
	})

	t.Run("publish_and_stream_live_frames", func(t *testing.T) {
		created := createTask(t, "Live frames task", "k-task-live")

		stream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID:   string(projA),
			ThreadID:    created.ThreadID,
			IncludeLive: true,
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		ev, err := nextEvent(t, stream, 2*time.Second)
		if err != nil || ev.Type != api.ThreadSSEEventCaughtUp || ev.CaughtUp.LastSeq != 0 {
			t.Fatalf("initial caught_up = (%+v, %v); want LastSeq=0", ev, err)
		}

		// Publish durable chat with explicit ID + idempotent retry.
		chatRes, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "frm-chat-1",
				Kind:     api.ThreadKindChat,
				Body:     "Hello room",
				Mentions: []string{"@reviewer"},
				Refs:     []string{"commit:abc1234"},
			},
		})
		if err != nil {
			t.Fatalf("publish chat: %v", err)
		}
		if chatRes.ID != "frm-chat-1" || chatRes.Seq != 1 {
			t.Fatalf("chat result = %+v; want ID=frm-chat-1 Seq=1", chatRes)
		}
		dupRes, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:   "frm-chat-1",
				Kind: api.ThreadKindChat,
				Body: "Hello room",
			},
		})
		if err != nil {
			t.Fatalf("duplicate publish chat: %v", err)
		}
		if dupRes.Seq != 1 {
			t.Fatalf("duplicate publish Seq = %d; want 1", dupRes.Seq)
		}

		// Publish durable prompt frame.
		promptRes, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				Kind: api.ThreadKindPrompt,
				Body: "Please review the patch",
			},
		})
		if err != nil {
			t.Fatalf("publish prompt: %v", err)
		}
		if promptRes.Seq != 2 || promptRes.ID == "" {
			t.Fatalf("prompt result = %+v; want Seq=2 non-empty ID", promptRes)
		}

		// Publish ephemeral delta and presence frames.
		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Ephemeral: true,
			Request: api.ThreadPublishRequest{
				Kind: api.ThreadLiveKindDelta,
				Body: "typing...",
				Meta: map[string]string{"stream": "assistant"},
			},
		}); err != nil {
			t.Fatalf("publish delta: %v", err)
		}
		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Ephemeral: true,
			Request: api.ThreadPublishRequest{
				Kind: api.ThreadLiveKindPresence,
				Body: "online",
				Meta: map[string]string{"state": "active"},
			},
		}); err != nil {
			t.Fatalf("publish presence: %v", err)
		}

		// Verify all 4 events arrive with authoritative author stamping.
		var (
			gotFrames []api.ThreadFrame
			gotLives  []api.ThreadLiveFrame
		)
		for len(gotFrames) < 2 || len(gotLives) < 2 {
			ev, err := nextEvent(t, stream, 2*time.Second)
			if err != nil {
				t.Fatalf("stream.Next: %v (frames=%d lives=%d)", err, len(gotFrames), len(gotLives))
			}
			switch ev.Type {
			case api.ThreadSSEEventFrame:
				gotFrames = append(gotFrames, *ev.Frame)
			case api.ThreadSSEEventLive:
				gotLives = append(gotLives, *ev.Live)
			}
		}
		if gotFrames[0].ID != "frm-chat-1" || gotFrames[0].Author != "human/human-eng-a" || gotFrames[0].Kind != api.ThreadKindChat {
			t.Fatalf("frame[0] = %+v; want chat from human/human-eng-a", gotFrames[0])
		}
		if gotFrames[1].Seq != 2 || gotFrames[1].Author != "human/human-eng-a" || gotFrames[1].Kind != api.ThreadKindPrompt {
			t.Fatalf("frame[1] = %+v; want prompt Seq=2 from human/human-eng-a", gotFrames[1])
		}
		if gotLives[0].Kind != api.ThreadLiveKindDelta || gotLives[0].Author != "human/human-eng-a" || gotLives[0].Body != "typing..." {
			t.Fatalf("live[0] = %+v; want delta from human/human-eng-a", gotLives[0])
		}
		if gotLives[1].Kind != api.ThreadLiveKindPresence || gotLives[1].Author != "human/human-eng-a" || gotLives[1].Body != "online" {
			t.Fatalf("live[1] = %+v; want presence from human/human-eng-a", gotLives[1])
		}
	})

	t.Run("invalidation_fail_closed", func(t *testing.T) {
		created := createTask(t, "Invalidation task", "k-task-inv")

		// Use raw HTTP request so we directly observe server-side SSE termination
		// without client-side automatic reconnect.
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			srv.URL+"/api/v1/projects/proj-a/threads/"+created.ThreadID+"/stream?live=true", nil)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+engAToken)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("GET stream: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; want 200", resp.StatusCode)
		}

		scanner := bufio.NewScanner(resp.Body)
		caughtUp := make(chan struct{})
		streamDone := make(chan []string, 1)
		go func() {
			var lines []string
			signaled := false
			for scanner.Scan() {
				line := scanner.Text()
				lines = append(lines, line)
				if !signaled && strings.Contains(line, "event: caught_up") {
					signaled = true
					close(caughtUp)
				}
			}
			streamDone <- lines
		}()

		select {
		case <-caughtUp:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for caught_up on raw SSE stream")
		}

		// Trigger scope invalidation through inProcessBroker -> inMemoryThreadBus.NotifyInvalidation.
		if err := broker.Invalidate(ctx, token.Invalidation{
			Scope:       scopeA,
			PrincipalID: "human-eng-a",
			ExecutionID: "exec-inv-1",
			Reason:      token.InvalidationRevoked,
			At:          clock.Now(),
		}); err != nil {
			t.Fatalf("broker.Invalidate: %v", err)
		}

		// Stream must close promptly without delivering any frame published afterwards.
		select {
		case lines := <-streamDone:
			for _, line := range lines {
				if strings.Contains(line, "after-invalidation") {
					t.Fatalf("stream delivered post-invalidation content: %v", lines)
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SSE stream did not close promptly after scope invalidation")
		}
	})

	t.Run("settlement_via_thread_complete", func(t *testing.T) {
		created := createTask(t, "Complete settlement task", "k-task-complete")

		stream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID:   string(projA),
			ThreadID:    created.ThreadID,
			IncludeLive: true,
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		ev, err := nextEvent(t, stream, 2*time.Second)
		if err != nil || ev.Type != api.ThreadSSEEventCaughtUp {
			t.Fatalf("initial event = (%+v, %v); want caught_up", ev, err)
		}

		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{ID: "cmp-1", Kind: api.ThreadKindChat, Body: "first complete frame"},
		}); err != nil {
			t.Fatalf("publish cmp-1: %v", err)
		}
		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{ID: "cmp-2", Kind: api.ThreadKindChat, Body: "second complete frame"},
		}); err != nil {
			t.Fatalf("publish cmp-2: %v", err)
		}

		// Complete the task via real HTTP RPC thread.complete.
		ver := created.LifecycleVersion
		invoke(t, engAClient, "thread.complete", map[string]any{
			"thread_id": created.ThreadID,
			"reason":    "shipped",
		}, "k-complete-1", &ver)

		// Live stream must receive frames and terminate with settled -> io.EOF.
		var settledEvt *api.ThreadSettledEvent
		for range 10 {
			ev, err := nextEvent(t, stream, 3*time.Second)
			if err != nil {
				t.Fatalf("waiting for settled event: %v", err)
			}
			if ev.Type == api.ThreadSSEEventSettled {
				settledEvt = ev.Settled
				break
			}
		}
		if settledEvt == nil {
			t.Fatal("did not receive settled SSE event after thread.complete")
		}
		if settledEvt.State != "done" {
			t.Fatalf("settled state = %q; want done", settledEvt.State)
		}
		if !strings.HasPrefix(settledEvt.ArchiveRef, api.ThreadArchiveRefPrefix) {
			t.Fatalf("settled ArchiveRef = %q; want %s...", settledEvt.ArchiveRef, api.ThreadArchiveRefPrefix)
		}
		if _, err := nextEvent(t, stream, 2*time.Second); !errors.Is(err, io.EOF) {
			t.Fatalf("Next after settled = %v; want io.EOF", err)
		}

		// Subsequent POST must return 409 VersionConflict.
		_, err = engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "late write"},
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
			t.Fatalf("post-settlement publish err = %v (class=%v); want version_conflict", err, class)
		}

		// Verify settlement did NOT insert a synthetic system row into thread_messages.
		taskView := readTask(t, created.ThreadID)
		for _, msg := range taskView.Messages {
			if msg.Author == thread.SystemAuthor {
				t.Fatalf("thread.read unexpectedly contains synthetic system message: %+v", msg)
			}
		}

		// Verify KV archive object directly via kv.get.
		archived := readKVArchive(t, settledEvt.ArchiveRef)
		if len(archived) != 2 || archived[0].ID != "cmp-1" || archived[1].ID != "cmp-2" {
			t.Fatalf("KV archived frames = %+v; want [cmp-1, cmp-2]", archived)
		}

		// Subsequent GET .../stream transparently replays archived frames from KV + caught_up + settled.
		replayStream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			AfterSeq:  0,
		})
		if err != nil {
			t.Fatalf("replay StreamThread: %v", err)
		}
		defer replayStream.Close()

		var (
			replayedIDs   []string
			gotCaughtUp   bool
			replaySettled *api.ThreadSettledEvent
		)
		for {
			ev, err := nextEvent(t, replayStream, 2*time.Second)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("replay Next: %v", err)
			}
			switch ev.Type {
			case api.ThreadSSEEventFrame:
				replayedIDs = append(replayedIDs, ev.Frame.ID)
			case api.ThreadSSEEventCaughtUp:
				gotCaughtUp = true
			case api.ThreadSSEEventSettled:
				replaySettled = ev.Settled
			}
		}
		if len(replayedIDs) != 2 || replayedIDs[0] != "cmp-1" || replayedIDs[1] != "cmp-2" {
			t.Fatalf("replayed frame IDs = %v; want [cmp-1 cmp-2]", replayedIDs)
		}
		if !gotCaughtUp || replaySettled == nil || replaySettled.ArchiveRef != settledEvt.ArchiveRef || replaySettled.State != "done" {
			t.Fatalf("replay completion caughtUp=%v settled=%+v; want ArchiveRef=%q State=done", gotCaughtUp, replaySettled, settledEvt.ArchiveRef)
		}
	})

	t.Run("settlement_via_thread_cancel", func(t *testing.T) {
		created := createTask(t, "Cancel settlement task", "k-task-cancel")

		stream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		ev, err := nextEvent(t, stream, 2*time.Second)
		if err != nil || ev.Type != api.ThreadSSEEventCaughtUp {
			t.Fatalf("initial event = (%+v, %v); want caught_up", ev, err)
		}

		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{ID: "cnl-1", Kind: api.ThreadKindChat, Body: "before cancel"},
		}); err != nil {
			t.Fatalf("publish cnl-1: %v", err)
		}

		ver := created.LifecycleVersion
		invoke(t, engAClient, "thread.cancel", map[string]any{
			"thread_id": created.ThreadID,
		}, "k-cancel-1", &ver)

		var settledEvt *api.ThreadSettledEvent
		for range 10 {
			ev, err := nextEvent(t, stream, 3*time.Second)
			if err != nil {
				t.Fatalf("waiting for cancel settled event: %v", err)
			}
			if ev.Type == api.ThreadSSEEventSettled {
				settledEvt = ev.Settled
				break
			}
		}
		if settledEvt == nil || settledEvt.State != "cancelled" || !strings.HasPrefix(settledEvt.ArchiveRef, api.ThreadArchiveRefPrefix) {
			t.Fatalf("cancel settled event = %+v; want State=cancelled with archive ref", settledEvt)
		}

		archived := readKVArchive(t, settledEvt.ArchiveRef)
		if len(archived) != 1 || archived[0].ID != "cnl-1" {
			t.Fatalf("cancel KV archived frames = %+v; want [cnl-1]", archived)
		}

		_, err = engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Body: "after cancel"},
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict {
			t.Fatalf("post-cancel publish err = %v (class=%v); want version_conflict", err, class)
		}
	})

	t.Run("auto_emit_ci_decision_and_progress_settlement", func(t *testing.T) {
		const approvalPipeline = `actions:
  - name: prepare
    image: busybox:latest
    commands:
      - echo prepare
  - name: approve
    request: role/reviewer
    subject:
      stage: prepare
  - name: integrate
    image: busybox:latest
    commands:
      - echo integrate
`
		pipeRaw := invoke(t, engAClient, "pipeline.apply", map[string]any{
			"project_id": string(projA),
			"name":       "thread-ci-decision-flow",
			"yaml":       []byte(approvalPipeline),
		}, "k-pipe-thread-flow", nil)
		var applied api.PipelineApplyResult
		if err := json.Unmarshal(pipeRaw, &applied); err != nil {
			t.Fatalf("decode pipeline.apply: %v", err)
		}

		// Create task first, open its thread room stream, publish a human chat
		// frame, and then start the pipeline execution on that task.
		created := createTask(t, "Pipeline CI/Decision + Progress settlement task", "k-task-progress")

		stream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID:   string(projA),
			ThreadID:    created.ThreadID,
			IncludeLive: true,
		})
		if err != nil {
			t.Fatalf("StreamThread: %v", err)
		}
		defer stream.Close()

		ev, err := nextEvent(t, stream, 2*time.Second)
		if err != nil || ev.Type != api.ThreadSSEEventCaughtUp {
			t.Fatalf("initial event = (%+v, %v); want caught_up", ev, err)
		}

		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{ID: "prg-human-1", Kind: api.ThreadKindChat, Body: "starting pipeline"},
		}); err != nil {
			t.Fatalf("publish prg-human-1: %v", err)
		}

		startVer := created.LifecycleVersion
		startRaw := invoke(t, engAClient, "thread.start", map[string]any{
			"thread_id":   created.ThreadID,
			"pipeline_id": applied.PipelineID,
		}, "k-start-progress", &startVer)
		var started api.ThreadStartResult
		if err := json.Unmarshal(startRaw, &started); err != nil {
			t.Fatalf("decode thread.start: %v", err)
		}

		// Wait until the approval request action is running.
		var waiting api.ExecutionInspectResult
		eventually(t, 5*time.Second, func() bool {
			raw := invoke(t, engAClient, "execution.inspect", map[string]any{
				"execution_id": started.ExecutionID,
			}, "", nil)
			if err := json.Unmarshal(raw, &waiting); err != nil {
				return false
			}
			return waiting.State == "running" && len(waiting.Actions) == 3 &&
				waiting.Actions[0].State == "succeeded" && waiting.Actions[1].State == "running"
		})

		// Resolve the approval request via real HTTP RPC execution.request.resolve
		// (commits request.resolved -> auto-emits decision frame into the task room).
		resolved := false
		for range 20 {
			raw := invoke(t, engAClient, "execution.inspect", map[string]any{
				"execution_id": started.ExecutionID,
			}, "", nil)
			var current api.ExecutionInspectResult
			if err := json.Unmarshal(raw, &current); err != nil {
				t.Fatalf("unmarshal inspect: %v", err)
			}
			approveAction := current.Actions[1]
			expectedVersion := current.Version
			resolveReq, _ := json.Marshal(api.ExecutionRequestResolveRequest{
				ExecutionID:           started.ExecutionID,
				ActionID:              approveAction.ActionID,
				ExpectedActionVersion: approveAction.Version,
				Decision:              "pass",
			})
			_, resolveErr := engAClient.Invoke(ctx, api.Invocation{
				Operation: "execution.request.resolve",
				Request: api.Request{
					Input:           resolveReq,
					ExpectedVersion: &expectedVersion,
					IdempotencyKey:  "k-resolve-thread-approve",
				},
			})
			if class, ok := fault.ClassOf(resolveErr); ok && class == fault.VersionConflict {
				continue
			}
			if resolveErr != nil {
				t.Fatalf("execution.request.resolve: %v", resolveErr)
			}
			resolved = true
			break
		}
		if !resolved {
			t.Fatal("execution.request.resolve did not converge")
		}

		// Read the live stream until taskSettlement (task.Progress) settles the
		// task to done and archives the room!
		var (
			sawHumanChat    bool
			sawCIFrame      bool
			sawDecisionPass bool
			settledEvt      *api.ThreadSettledEvent
		)
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			ev, err := nextEvent(t, stream, time.Until(deadline))
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("stream.Next during pipeline execution: %v", err)
			}
			switch ev.Type {
			case api.ThreadSSEEventFrame:
				f := ev.Frame
				if f.ID == "prg-human-1" && f.Kind == api.ThreadKindChat {
					sawHumanChat = true
				}
				if f.Kind == api.ThreadKindCI && f.Author == thread.SystemAuthor {
					sawCIFrame = true
				}
				if f.Kind == api.ThreadKindDecision && strings.HasPrefix(f.Author, "human/") && f.Meta["outcome"] == "pass" {
					sawDecisionPass = true
				}
			case api.ThreadSSEEventSettled:
				settledEvt = ev.Settled
			}
		}

		if !sawHumanChat {
			t.Fatal("missing human chat frame on live stream")
		}
		if !sawCIFrame {
			t.Fatal("missing auto-emitted system CI frame on live stream")
		}
		if !sawDecisionPass {
			t.Fatal("missing auto-emitted system decision (pass) frame on live stream")
		}
		if settledEvt == nil || settledEvt.State != "done" || !strings.HasPrefix(settledEvt.ArchiveRef, api.ThreadArchiveRefPrefix) {
			t.Fatalf("task.Progress settlement event = %+v; want State=done with archive ref", settledEvt)
		}

		// Verify task state is done and KV archive contains human + CI + decision frames.
		taskView := readTask(t, created.ThreadID)
		if taskView.State != "done" {
			t.Fatalf("task.State = %q; want done", taskView.State)
		}
		archived := readKVArchive(t, settledEvt.ArchiveRef)
		var archChat, archCI, archDecision bool
		for _, f := range archived {
			switch {
			case f.ID == "prg-human-1":
				archChat = true
			case f.Kind == api.ThreadKindCI && f.Author == thread.SystemAuthor:
				archCI = true
			case f.Kind == api.ThreadKindDecision && f.Meta["outcome"] == "pass":
				archDecision = true
			}
		}
		if !archChat || !archCI || !archDecision {
			t.Fatalf("KV archive missing expected frames: chat=%v ci=%v decision=%v total=%d",
				archChat, archCI, archDecision, len(archived))
		}
	})

	t.Run("forged_archive_comment_rejected_and_multi_stage_archival", func(t *testing.T) {
		const stage1YAML = `actions:
  - name: stage1
    image: busybox:latest
    commands:
      - echo stage1
`
		const stage2YAML = `actions:
  - name: stage2
    image: busybox:latest
    commands:
      - echo stage2
`
		p1Raw := invoke(t, engAClient, "pipeline.apply", map[string]any{
			"project_id": string(projA),
			"name":       "thread-multistage-1",
			"yaml":       []byte(stage1YAML),
		}, "k-pipe-ms-1", nil)
		var pipe1 api.PipelineApplyResult
		if err := json.Unmarshal(p1Raw, &pipe1); err != nil {
			t.Fatalf("decode pipe1: %v", err)
		}
		p2Raw := invoke(t, engAClient, "pipeline.apply", map[string]any{
			"project_id": string(projA),
			"name":       "thread-multistage-2",
			"yaml":       []byte(stage2YAML),
		}, "k-pipe-ms-2", nil)
		var pipe2 api.PipelineApplyResult
		if err := json.Unmarshal(p2Raw, &pipe2); err != nil {
			t.Fatalf("decode pipe2: %v", err)
		}

		created := createTask(t, "Multi-stage archival task", "k-task-multistage")

		// 1. Forged thread-archive: comment via thread.comment MUST be rejected with InvalidInput.
		forgedInput, _ := json.Marshal(map[string]any{
			"thread_id":  created.ThreadID,
			"body":       "attempt archive hijack",
			"references": []string{"thread-archive:kv://sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
		})
		cv := created.ContentVersion
		_, commentErr := engAClient.Invoke(ctx, api.Invocation{
			Operation: "thread.comment",
			Request: api.Request{
				Input:           forgedInput,
				IdempotencyKey:  "k-forged-comment",
				ExpectedVersion: &cv,
			},
		})
		if class, ok := fault.ClassOf(commentErr); !ok || class != fault.InvalidInput {
			t.Fatalf("forged thread.comment err = %v (class=%v); want invalid_input", commentErr, class)
		}

		// 2. Stage 1: publish Stage 1 frame, start pipeline 1, wait until settled to done + archived.
		if _, err := engAClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{ID: "ms-stage1-chat", Kind: api.ThreadKindChat, Body: "stage 1 message"},
		}); err != nil {
			t.Fatalf("publish stage 1 frame: %v", err)
		}
		lv1 := created.LifecycleVersion
		invoke(t, engAClient, "thread.start", map[string]any{
			"thread_id":   created.ThreadID,
			"pipeline_id": pipe1.PipelineID,
		}, "k-ms-start-1", &lv1)

		var afterStage1 api.ThreadReadResult
		var stage1ArchiveRef string
		eventually(t, 5*time.Second, func() bool {
			afterStage1 = readTask(t, created.ThreadID)
			if afterStage1.State != "done" {
				return false
			}
			s, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
				ProjectID: string(projA),
				ThreadID:  created.ThreadID,
				AfterSeq:  0,
			})
			if err != nil {
				return false
			}
			defer s.Close()
			for {
				ev, err := s.Next(ctx)
				if err != nil {
					return false
				}
				if ev.Type == api.ThreadSSEEventSettled && ev.Settled != nil && ev.Settled.ArchiveRef != "" {
					stage1ArchiveRef = ev.Settled.ArchiveRef
					return true
				}
			}
		})

		// 3. Stage 2 (done -> open -> done): switch pipeline via thread.start, publish Stage 2 frame, wait for Stage 2 archive.
		lv2 := afterStage1.LifecycleVersion
		invoke(t, engAClient, "thread.start", map[string]any{
			"thread_id":   created.ThreadID,
			"pipeline_id": pipe2.PipelineID,
		}, "k-ms-start-2", &lv2)

		// Stage 2 auto-emits CI frames for its own execution and settles under a
		// second lifecycle-versioned archive stage in tasks.thread_archive_refs.
		var afterStage2 api.ThreadReadResult
		eventually(t, 5*time.Second, func() bool {
			afterStage2 = readTask(t, created.ThreadID)
			if afterStage2.State != "done" || afterStage2.LifecycleVersion <= afterStage1.LifecycleVersion {
				return false
			}
			s, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
				ProjectID: string(projA),
				ThreadID:  created.ThreadID,
				AfterSeq:  0,
			})
			if err != nil {
				return false
			}
			defer s.Close()
			for {
				ev, err := s.Next(ctx)
				if err != nil {
					return false
				}
				if ev.Type == api.ThreadSSEEventSettled && ev.Settled != nil && ev.Settled.ArchiveRef != "" && ev.Settled.ArchiveRef != stage1ArchiveRef {
					return true
				}
			}
		})

		// 4. Streaming the settled multi-stage task MUST replay BOTH Stage 1 and Stage 2 frames!
		replayStream, err := viewerAClient.StreamThread(ctx, client.ThreadStreamRequest{
			ProjectID: string(projA),
			ThreadID:  created.ThreadID,
			AfterSeq:  0,
		})
		if err != nil {
			t.Fatalf("multi-stage replay StreamThread: %v", err)
		}
		defer replayStream.Close()

		var (
			sawStage1Chat bool
			execIDsSeen   = map[string]struct{}{}
			gotSettled    *api.ThreadSettledEvent
		)
		for {
			ev, err := nextEvent(t, replayStream, 2*time.Second)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("multi-stage replay Next: %v", err)
			}
			switch ev.Type {
			case api.ThreadSSEEventFrame:
				if ev.Frame.ID == "ms-stage1-chat" {
					sawStage1Chat = true
				}
				if eid := ev.Frame.Meta["execution_id"]; eid != "" {
					execIDsSeen[eid] = struct{}{}
				}
			case api.ThreadSSEEventSettled:
				gotSettled = ev.Settled
			}
		}
		if !sawStage1Chat {
			t.Fatal("multi-stage replay lost Stage 1 chat frame")
		}
		if len(execIDsSeen) < 2 {
			t.Fatalf("multi-stage replay saw execution IDs %v; want frames from BOTH Stage 1 and Stage 2 executions", execIDsSeen)
		}
		if gotSettled == nil || gotSettled.State != "done" || !strings.HasPrefix(gotSettled.ArchiveRef, api.ThreadArchiveRefPrefix) {
			t.Fatalf("multi-stage replay settled event = %+v", gotSettled)
		}
	})
}

func TestThreadRoom_AppServeShutdownClosesOpenSSEPromptly(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-shutdown")
	projID := id.ProjectID("proj-shutdown")
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projID}
	const adminTok = "dev-shutdown-admin"

	rt := &fakeRuntime{}
	cfg := Config{
		Profile: ProfileDevelopment,
		Installation: installation.Config{
			Environment: installation.EnvironmentDevelopment,
			State:       installation.StateMemory,
			Messaging:   installation.MessagingMemory,
			Runtime:     installation.RuntimeProcess,
			Keys:        installation.KeyEphemeral,
			PublicURL:   "http://127.0.0.1:8080",
		},
		InstallationID: "inst-thread-shutdown",
		DataDir:        t.TempDir(),
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Shutdown Tenant",
				ProjectID:      projID,
				ProjectName:    "Shutdown Project",
				AdminPrincipal: "human-admin",
			},
			Tokens: []DevToken{
				{
					Credential: adminTok,
					Principal: identity.Principal{
						ID:      "human-admin",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(time.Hour),
				},
			},
		},
		Adapters: &Adapters{
			Runtime:   rt,
			Workspace: rt,
		},
	}

	app, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- app.Serve(serveCtx, listener)
	}()

	baseURL := "http://" + listener.Addr().String()
	tr := &client.HTTPTransport{
		BaseURL:      baseURL,
		RoundTripper: http.DefaultTransport,
		Source:       &staticEventStreamCredSource{kind: client.KindSession, token: adminTok, exp: time.Now().Add(time.Hour)},
		Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	}

	rawInput, _ := json.Marshal(map[string]any{
		"project_id": string(projID),
		"title":      "Shutdown SSE task",
	})
	createRes, err := tr.Invoke(ctx, api.Invocation{
		Operation: "thread.create",
		Request:   api.Request{Input: rawInput, IdempotencyKey: "k-shutdown-task"},
	})
	if err != nil {
		cancelServe()
		t.Fatalf("thread.create: %v", err)
	}
	var created api.ThreadCreateResult
	if err := json.Unmarshal(createRes.Body, &created); err != nil {
		cancelServe()
		t.Fatalf("decode thread.create: %v", err)
	}

	// Open a raw long-lived thread SSE stream and confirm it is actively streaming.
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		baseURL+"/api/v1/projects/"+string(projID)+"/threads/"+created.ThreadID+"/stream", nil)
	req.Header.Set("Authorization", "Bearer "+adminTok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancelServe()
		t.Fatalf("GET thread stream: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cancelServe()
		t.Fatalf("status = %d; want 200", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	caughtUp := make(chan struct{})
	go func() {
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), "event: caught_up") {
				close(caughtUp)
				break
			}
		}
		for scanner.Scan() {
		}
	}()
	select {
	case <-caughtUp:
	case <-time.After(2 * time.Second):
		cancelServe()
		t.Fatal("timed out waiting for caught_up before shutdown")
	}

	// Cancel Serve while the thread SSE client is still connected. Serve must
	// close the thread room handler before server.Shutdown and return promptly.
	cancelServe()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("App.Serve hung during shutdown with open thread SSE stream")
	}
}

func TestThreadRoom_MentionToWakeEndToEnd(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-wake")
	projID := id.ProjectID("proj-wake")
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projID}

	const (
		adminToken    = "dev-wake-admin"
		engToken      = "dev-wake-eng"
		reviewerToken = "dev-wake-reviewer"
		viewerToken   = "dev-wake-viewer"
	)

	clock := bridges.NewSystemClock()
	memStore := memory.NewWithClock(clock.Now)
	broker, err := newInProcessBroker(clock)
	if err != nil {
		t.Fatalf("newInProcessBroker: %v", err)
	}
	rt := &fakeRuntime{}

	cfg := Config{
		Profile: ProfileDevelopment,
		Installation: installation.Config{
			Environment: installation.EnvironmentDevelopment,
			State:       installation.StateMemory,
			Messaging:   installation.MessagingMemory,
			Runtime:     installation.RuntimeProcess,
			Keys:        installation.KeyEphemeral,
			PublicURL:   "http://127.0.0.1:8080",
		},
		InstallationID: "inst-wake-e2e",
		DataDir:        t.TempDir(),
		LoopInterval:   10 * time.Millisecond,
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Wake Tenant",
				ProjectID:      projID,
				ProjectName:    "Wake Project",
				AdminPrincipal: "human-admin",
			},
			Tokens: []DevToken{
				{
					Credential: adminToken,
					Principal: identity.Principal{
						ID:      "human-admin",
						Kind:    identity.KindHuman,
						Scope:   tenancy.Scope{TenantID: tenantID},
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: engToken,
					Principal: identity.Principal{
						ID:      "human-eng",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: reviewerToken,
					Principal: identity.Principal{
						ID:      "human-reviewer",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleReviewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
				{
					Credential: viewerToken,
					Principal: identity.Principal{
						ID:      "human-viewer",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: time.Now().Add(2 * time.Hour),
				},
			},
		},
		Adapters: &Adapters{
			Store:       memStore,
			Scanner:     memStore,
			Controller:  memStore.Controller(),
			Outbox:      memStore,
			Credentials: memStore,
			Publisher:   broker,
			Invalidator: broker,
			Runtime:     rt,
			Workspace:   rt,
			Clock:       clock,
		},
	}

	app, err := New(ctx, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := app.start(ctx); err != nil {
		t.Fatalf("app.start: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := app.Close(context.Background()); closeErr != nil {
			t.Errorf("app.Close: %v", closeErr)
		}
	})

	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	newClient := func(tok string) *client.HTTPTransport {
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       &staticEventStreamCredSource{kind: client.KindSession, token: tok, exp: time.Now().Add(time.Hour)},
			Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		}
	}

	adminClient := newClient(adminToken)
	engClient := newClient(engToken)
	reviewerClient := newClient(reviewerToken)
	viewerClient := newClient(viewerToken)

	invoke := func(tb testing.TB, tr *client.HTTPTransport, op string, body any, key string, version *uint64) []byte {
		tb.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			tb.Fatalf("marshal %s: %v", op, err)
		}
		res, err := tr.Invoke(ctx, api.Invocation{
			Operation: op,
			Request: api.Request{
				Input:           raw,
				IdempotencyKey:  key,
				ExpectedVersion: version,
			},
		})
		if err != nil {
			tb.Fatalf("invoke %s: %v", op, err)
		}
		return res.Body
	}

	// Grant memberships for Engineer, Reviewer, and Viewer in proj-wake.
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id": string(projID), "principal_id": "human-eng", "roles": []string{"engineer"},
	}, "k-mem-eng", nil)
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id": string(projID), "principal_id": "human-reviewer", "roles": []string{"reviewer"},
	}, "k-mem-reviewer", nil)
	invoke(t, adminClient, "membership.grant", map[string]any{
		"project_id": string(projID), "principal_id": "human-viewer", "roles": []string{"viewer"},
	}, "k-mem-viewer", nil)

	// Create project services: coder (enabled), svc-beta (enabled), svc-alpha (enabled),
	// svc-disabled (disabled), git (enforcing service for repo bindings), and bot-poster (enabled with token).
	createSvc := func(svcID string, roles []string) api.ServiceCreateResult {
		raw := invoke(t, adminClient, "service.create", api.ServiceCreateRequest{
			ProjectID: string(projID),
			ServiceID: svcID,
			Roles:     roles,
		}, "k-svc-"+svcID, nil)
		var out api.ServiceCreateResult
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode service.create(%s): %v", svcID, err)
		}
		return out
	}

	coderSvc := createSvc("coder", []string{})
	createSvc("svc-beta", []string{})
	createSvc("svc-alpha", []string{})
	disabledSvc := createSvc("svc-disabled", []string{})
	invoke(t, adminClient, "service.disable", api.ServiceDisableRequest{
		ServiceID: "svc-disabled",
	}, "k-disable-svc", &disabledSvc.Version)
	createSvc("git", []string{"viewer"})
	botSvc := createSvc("bot-poster", []string{})

	issueToken := func(svcID string, ver uint64) string {
		raw := invoke(t, adminClient, "service.credential.issue", api.ServiceCredentialIssueRequest{
			ServiceID:  svcID,
			TTLSeconds: 3600,
		}, "k-cred-"+svcID, &ver)
		var out api.ServiceCredentialIssueResult
		if err := json.Unmarshal(raw, &out); err != nil || out.Token == nil || *out.Token == "" {
			t.Fatalf("decode service.credential.issue(%s): %v (%+v)", svcID, err, out)
		}
		return *out.Token
	}

	coderToken := issueToken("coder", coderSvc.Version)
	coderClient := newClient(coderToken)
	botToken := issueToken("bot-poster", botSvc.Version)
	botClient := newClient(botToken)

	createTask := func(tb testing.TB, title, key string) api.ThreadCreateResult {
		tb.Helper()
		raw := invoke(tb, engClient, "thread.create", map[string]any{
			"project_id": string(projID),
			"title":      title,
		}, key, nil)
		var out api.ThreadCreateResult
		if err := json.Unmarshal(raw, &out); err != nil {
			tb.Fatalf("decode thread.create: %v", err)
		}
		return out
	}

	readTask := func(tb testing.TB, threadID string) api.ThreadReadResult {
		tb.Helper()
		raw := invoke(tb, engClient, "thread.read", map[string]any{"thread_id": threadID}, "", nil)
		var out api.ThreadReadResult
		if err := json.Unmarshal(raw, &out); err != nil {
			tb.Fatalf("decode thread.read: %v", err)
		}
		return out
	}

	inspectExec := func(tb testing.TB, execID string) api.ExecutionInspectResult {
		tb.Helper()
		raw := invoke(tb, engClient, "execution.inspect", map[string]any{"execution_id": execID}, "", nil)
		var out api.ExecutionInspectResult
		if err := json.Unmarshal(raw, &out); err != nil {
			tb.Fatalf("decode execution.inspect: %v", err)
		}
		return out
	}

	readPipeline := func(tb testing.TB, pipelineID string) api.PipelineReadResult {
		tb.Helper()
		raw := invoke(tb, engClient, "pipeline.read", map[string]any{
			"project_id":  string(projID),
			"pipeline_id": pipelineID,
		}, "", nil)
		var out api.PipelineReadResult
		if err := json.Unmarshal(raw, &out); err != nil {
			tb.Fatalf("decode pipeline.read: %v", err)
		}
		return out
	}

	t.Run("happy_path_idempotency_busy_and_followup_turn_with_mode_implement", func(t *testing.T) {
		created := createTask(t, "Mention wake happy path", "k-wake-happy")

		// 1. Human engineer posts @service/coder chat frame -> starts turn execution.
		pub1, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-happy-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"@service/coder"},
				Body:     "Hello coder, please check this",
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame 1: %v", err)
		}
		if pub1.WakeStatus != thread.WakeStatusStarted || pub1.TriggeredExecutionID == "" || pub1.WakeReason != "" {
			t.Fatalf("pub1 = %+v; want wake_status=started with triggered_execution_id", pub1)
		}

		// Wait until the turn request action is running.
		var inspected api.ExecutionInspectResult
		eventually(t, 5*time.Second, func() bool {
			inspected = inspectExec(t, pub1.TriggeredExecutionID)
			return inspected.State == "running" && len(inspected.Actions) == 1 && inspected.Actions[0].State == "running"
		})
		if inspected.StartedBy != "human-eng" {
			t.Fatalf("StartedBy = %q; want human-eng (caller's own principal)", inspected.StartedBy)
		}
		if inspected.Inputs["mode"] != "chat" || inspected.Inputs["session"] != "reuse" {
			t.Fatalf("turn 1 inputs = %v; want mode=chat session=reuse", inspected.Inputs)
		}
		if _, hasRepo := inspected.Inputs["repository"]; hasRepo {
			t.Fatalf("turn 1 unexpectedly set repository with zero bindings: %v", inspected.Inputs)
		}
		pipeView := readPipeline(t, inspected.PipelineID)
		if pipeView.Name != "_kodema-turn-coder" {
			t.Fatalf("pipeline name = %q; want _kodema-turn-coder", pipeView.Name)
		}

		// 2. Duplicate frame.ID MUST NOT spawn a second execution and MUST return the same execution ID.
		pubDup, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-happy-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"@service/coder"},
				Body:     "Hello coder, please check this",
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame duplicate: %v", err)
		}
		if pubDup.WakeStatus != thread.WakeStatusStarted || pubDup.TriggeredExecutionID != pub1.TriggeredExecutionID {
			t.Fatalf("duplicate publish = %+v; want started %q", pubDup, pub1.TriggeredExecutionID)
		}
		if taskView := readTask(t, created.ThreadID); len(taskView.ExecutionHistory) != 1 {
			t.Fatalf("ExecutionHistory after duplicate = %v; want 1 execution", taskView.ExecutionHistory)
		}

		// 3. New frame while execution is active -> 200 OK with wake_status: "busy" and zero extra executions.
		pubBusy, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-busy-2",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "another message while running",
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame busy: %v", err)
		}
		if pubBusy.WakeStatus != thread.WakeStatusBusy || pubBusy.TriggeredExecutionID != "" || pubBusy.WakeReason == "" {
			t.Fatalf("busy publish = %+v; want wake_status=busy with reason", pubBusy)
		}
		if taskView := readTask(t, created.ThreadID); len(taskView.ExecutionHistory) != 1 {
			t.Fatalf("ExecutionHistory after busy = %v; want 1 execution", taskView.ExecutionHistory)
		}

		// 4. Resolve Turn 1 as coder service -> completes_thread: false keeps thread open!
		resolved := false
		for range 20 {
			cur := inspectExec(t, pub1.TriggeredExecutionID)
			act := cur.Actions[0]
			ver := cur.Version
			resolveInput, _ := json.Marshal(api.ExecutionRequestResolveRequest{
				ExecutionID:           pub1.TriggeredExecutionID,
				ActionID:              act.ActionID,
				ExpectedActionVersion: act.Version,
				Decision:              "pass",
			})
			_, resolveErr := coderClient.Invoke(ctx, api.Invocation{
				Operation: "execution.request.resolve",
				Request: api.Request{
					Input:           resolveInput,
					ExpectedVersion: &ver,
					IdempotencyKey:  "k-resolve-turn-1",
				},
			})
			if class, ok := fault.ClassOf(resolveErr); ok && class == fault.VersionConflict {
				continue
			}
			if resolveErr != nil {
				t.Fatalf("resolve turn 1: %v", resolveErr)
			}
			resolved = true
			break
		}
		if !resolved {
			t.Fatal("failed to resolve turn 1 request")
		}
		eventually(t, 5*time.Second, func() bool {
			return inspectExec(t, pub1.TriggeredExecutionID).State == "succeeded"
		})
		if afterTurn1 := readTask(t, created.ThreadID); afterTurn1.State != "open" {
			t.Fatalf("thread state after completes_thread=false turn = %q; want open", afterTurn1.State)
		}

		// 5. Follow-up prompt frame with meta.mode=implement -> wakes Turn 2 cleanly!
		pub2, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-impl-3",
				Kind:     api.ThreadKindPrompt,
				Mentions: []string{"service/coder"},
				Body:     "Implement the fix now",
				Meta:     map[string]string{"mode": "implement", "session": "fresh"},
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame turn 2: %v", err)
		}
		if pub2.WakeStatus != thread.WakeStatusStarted || pub2.TriggeredExecutionID == "" || pub2.TriggeredExecutionID == pub1.TriggeredExecutionID {
			t.Fatalf("pub2 = %+v; want new started execution", pub2)
		}
		inspected2 := inspectExec(t, pub2.TriggeredExecutionID)
		if inspected2.Inputs["mode"] != "implement" || inspected2.Inputs["session"] != "fresh" {
			t.Fatalf("turn 2 inputs = %v; want mode=implement session=fresh", inspected2.Inputs)
		}
	})

	t.Run("rbac_denial_and_service_anti_loop", func(t *testing.T) {
		created := createTask(t, "RBAC and anti-loop thread", "k-wake-rbac")

		// Reviewer posts chat mentioning @service/coder -> 200 OK (chat preserved), wake_status: "denied".
		revRes, err := reviewerClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-rev-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "reviewer comment",
			},
		})
		if err != nil {
			t.Fatalf("reviewer PublishThreadFrame: %v", err)
		}
		if revRes.WakeStatus != thread.WakeStatusDenied || revRes.WakeReason == "" || revRes.TriggeredExecutionID != "" {
			t.Fatalf("reviewer wake result = %+v; want denied with concise reason", revRes)
		}

		// Viewer HTTP publish stays 403 Forbidden; direct waker check under Viewer principal returns denied.
		_, viewerErr := viewerClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request:   api.ThreadPublishRequest{Kind: api.ThreadKindChat, Mentions: []string{"service/coder"}, Body: "viewer"},
		})
		if class, ok := fault.ClassOf(viewerErr); !ok || class != fault.Forbidden {
			t.Fatalf("viewer HTTP publish err = %v (class=%v); want forbidden", viewerErr, class)
		}
		viewerWake := app.threadRoom.waker.Wake(ctx, threadWakeInput{
			Principal: identity.Principal{
				ID: "human-viewer", Kind: identity.KindHuman, Scope: scope,
				Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 1,
			},
			Scope:   scope,
			Thread:  thread.Thread{ID: id.ThreadID(created.ThreadID), Scope: scope, State: thread.StateOpen, LifecycleVersion: created.LifecycleVersion},
			Frame:   thread.Frame{ID: "wake-viewer-direct", Kind: thread.KindChat, Mentions: []string{"service/coder"}, Body: "viewer"},
			Publish: thread.PublishResult{ID: "wake-viewer-direct", Seq: 99},
		})
		if viewerWake.WakeStatus != thread.WakeStatusDenied || viewerWake.WakeReason == "" || viewerWake.TriggeredExecutionID != "" {
			t.Fatalf("viewer direct wake = %+v; want denied with concise reason", viewerWake)
		}

		// Service principal posting chat with service mention MUST NOT wake (loop-proof).
		svcRes, err := botClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-svc-loop-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "service-authored chat",
			},
		})
		if err != nil {
			t.Fatalf("service PublishThreadFrame: %v", err)
		}
		if svcRes.WakeStatus != "" || svcRes.TriggeredExecutionID != "" {
			t.Fatalf("service wake result = %+v; want empty wake_status", svcRes)
		}

		if taskView := readTask(t, created.ThreadID); len(taskView.ExecutionHistory) != 0 {
			t.Fatalf("ExecutionHistory after denied/service posts = %v; want 0", taskView.ExecutionHistory)
		}
	})

	t.Run("multi_mention_first_enabled_determinism", func(t *testing.T) {
		created := createTask(t, "Multi mention determinism", "k-wake-multi")

		res, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  created.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-multi-1",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/svc-disabled", "@service/svc-beta", "service/svc-alpha"},
				Body:     "who is up?",
			},
		})
		if err != nil {
			t.Fatalf("PublishThreadFrame multi-mention: %v", err)
		}
		if res.WakeStatus != thread.WakeStatusStarted || res.TriggeredExecutionID == "" {
			t.Fatalf("multi-mention result = %+v; want started", res)
		}
		inspected := inspectExec(t, res.TriggeredExecutionID)
		pipeView := readPipeline(t, inspected.PipelineID)
		if pipeView.Name != "_kodema-turn-svc-beta" {
			t.Fatalf("selected pipeline = %q; want _kodema-turn-svc-beta (disabled skipped, first enabled picked)", pipeView.Name)
		}
	})

	t.Run("sole_repo_auto_resolution_and_ambiguity_omission", func(t *testing.T) {
		registerGitBinding := func(bindingID, resourceID, repoName string) {
			invoke(t, adminClient, "resource.binding.register", api.ResourceBindingRegisterRequest{
				ProjectID:        string(projID),
				BindingID:        bindingID,
				ResourceID:       resourceID,
				EnforcingService: "git",
				TrustedOrigins:   []string{"https://git.local"},
				Operations:       []string{string(api.ResourceOperationGitRead), string(api.ResourceOperationGitRefUpdate)},
				ReportableEvents: []string{"git.ref.updated"},
				Metadata:         map[string]string{"kind": "git", "repository": repoName},
			}, "k-bind-"+bindingID, nil)
		}

		// 1. Only git-admin registered -> repository omitted cleanly.
		registerGitBinding("git-admin", "git-admin", "admin")
		tZero := createTask(t, "Zero non-admin repos", "k-wake-repo-0")
		resZero, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  tZero.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-repo-zero",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "check repo",
			},
		})
		if err != nil || resZero.WakeStatus != thread.WakeStatusStarted {
			t.Fatalf("zero repo wake = (%+v, %v); want started", resZero, err)
		}
		if _, hasRepo := inspectExec(t, resZero.TriggeredExecutionID).Inputs["repository"]; hasRepo {
			t.Fatalf("expected repository omitted with only git-admin")
		}

		// 2. Register sole non-admin Git repo "shop/web" -> auto-resolved cleanly!
		registerGitBinding("bind-web", "git-shop-web", "shop/web")
		tSole := createTask(t, "Sole non-admin repo", "k-wake-repo-1")
		resSole, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  tSole.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-repo-sole",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "check sole repo",
			},
		})
		if err != nil || resSole.WakeStatus != thread.WakeStatusStarted {
			t.Fatalf("sole repo wake = (%+v, %v); want started", resSole, err)
		}
		if gotRepo := inspectExec(t, resSole.TriggeredExecutionID).Inputs["repository"]; gotRepo != "shop/web" {
			t.Fatalf("sole repo input = %q; want shop/web", gotRepo)
		}

		// 3. Register a second non-admin Git repo "shop/api" (neither matches proj-wake) -> ambiguous, omitted cleanly!
		registerGitBinding("bind-api", "git-shop-api", "shop/api")
		tMulti := createTask(t, "Multiple non-admin repos", "k-wake-repo-2")
		resMulti, err := engClient.PublishThreadFrame(ctx, client.ThreadPublishOptions{
			ProjectID: string(projID),
			ThreadID:  tMulti.ThreadID,
			Request: api.ThreadPublishRequest{
				ID:       "wake-repo-multi",
				Kind:     api.ThreadKindChat,
				Mentions: []string{"service/coder"},
				Body:     "check multi repo",
			},
		})
		if err != nil || resMulti.WakeStatus != thread.WakeStatusStarted {
			t.Fatalf("multi repo wake = (%+v, %v); want started", resMulti, err)
		}
		if gotRepo, hasRepo := inspectExec(t, resMulti.TriggeredExecutionID).Inputs["repository"]; hasRepo {
			t.Fatalf("expected repository omitted when ambiguous; got %q", gotRepo)
		}
	})
}
