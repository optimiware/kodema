package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/memory"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/secret"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/id"
)

type turnProxyFixture struct {
	scope      tenancy.Scope
	clk        *mutableTestClock
	mem        *memory.Store
	turnStore  *work.Turns
	turnSvc    *turn.Service
	alice      identity.Principal
	coder      identity.Principal
	otherBot   identity.Principal
	idCounter  atomic.Int64
	usageSeq   atomic.Int64
	principals *mutablePrincipalResolver
	secretErr  atomic.Pointer[error]
}

type mutablePrincipalResolver struct {
	mu      sync.RWMutex
	byToken map[string]identity.Principal
}

func (r *mutablePrincipalResolver) Resolve(_ context.Context, credential string) (identity.Principal, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.byToken[credential]
	if !ok {
		return identity.Principal{}, errors.New("unknown credential")
	}
	return p, nil
}

func (r *mutablePrincipalResolver) set(tok string, p identity.Principal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byToken[tok] = p
}

type toggleSecretLookup struct {
	inner secret.NameLookup
	err   *atomic.Pointer[error]
}

func (l toggleSecretLookup) Lookup(ctx context.Context, scope tenancy.Scope, name id.SecretName) (secret.Stored, error) {
	if p := l.err.Load(); p != nil && *p != nil {
		return secret.Stored{}, *p
	}
	return l.inner.Lookup(ctx, scope, name)
}

func newTurnProxyFixture(t *testing.T) *turnProxyFixture {
	t.Helper()
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: now}
	mem := memory.NewWithClock(clk.Now)

	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: "tenant-1"}, store.Unit{
		Writes: []store.Write{
			{Table: "tenants", ID: "tenant-1", Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": now}},
			{Table: "projects", ID: "proj-1", Insert: true, Values: map[string]any{"name": "App", "version": int64(1), "created_at": now}},
		},
	}); err != nil {
		t.Fatalf("seed tenant/project: %v", err)
	}
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{Table: "memberships", ID: "m-alice", Insert: true, Values: map[string]any{"principal_id": "alice", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "coder", Insert: true, Values: map[string]any{"name": "coder", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
			{Table: "services", ID: "other-bot", Insert: true, Values: map[string]any{"name": "other-bot", "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
			{Table: "threads", ID: "thr-1", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Turn Proxy Live Test", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "last_activity_at": now, "created_at": now,
			}},
		},
	}); err != nil {
		t.Fatalf("seed project: %v", err)
	}

	idAdapter, err := identitystore.New(identitystore.Config{Executor: mem, Scanner: mem, Clock: clk})
	if err != nil {
		t.Fatalf("identitystore.New: %v", err)
	}
	turnStore, err := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return []tenancy.Scope{scope}, nil
	})
	if err != nil {
		t.Fatalf("work.NewTurns: %v", err)
	}

	f := &turnProxyFixture{
		scope:     scope,
		clk:       clk,
		mem:       mem,
		turnStore: turnStore,
		alice:     identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true},
		coder:     identity.Principal{ID: "coder", Kind: identity.KindService, Scope: scope, Enabled: true},
		otherBot:  identity.Principal{ID: "other-bot", Kind: identity.KindService, Scope: scope, Enabled: true},
	}
	f.principals = &mutablePrincipalResolver{
		byToken: map[string]identity.Principal{
			"kodsvc.coder.tok": f.coder,
			"kodsvc.other.tok": f.otherBot,
		},
	}

	idSrc := &funcEventIDSource{fn: func() (id.EventID, error) {
		return id.EventID(fmt.Sprintf("ev-turn-%d", f.idCounter.Add(1))), nil
	}}
	turnSvc, err := turn.NewService(turn.ServiceConfig{
		Store:     turnStore,
		Services:  idAdapter,
		Authority: idAdapter,
		Clock:     clk,
		IDs:       idSrc,
	})
	if err != nil {
		t.Fatalf("turn.NewService: %v", err)
	}
	f.turnSvc = turnSvc
	return f
}

func (f *turnProxyFixture) admitAndClaim(t *testing.T, frameID string, mention string, actor identity.Principal) turn.ClaimResult {
	t.Helper()
	ctx := context.Background()
	admitted, err := f.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    f.alice,
		Scope:    f.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       frameID,
			TS:       f.clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{mention},
			Body:     "Work on " + frameID,
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame(%s): %v", frameID, err)
	}
	dlv, ok, err := f.turnStore.GetDeliveryByFrame(ctx, f.scope, "thr-1", frameID)
	if err != nil || !ok {
		t.Fatalf("GetDeliveryByFrame(%s) = (%v, %v)", frameID, ok, err)
	}
	if err := f.turnSvc.MarkDelivered(ctx, dlv, uint64(f.idCounter.Add(1))); err != nil {
		t.Fatalf("MarkDelivered(%s): %v", frameID, err)
	}
	turnID := turn.TurnID(admitted.Turns[0].TurnID)
	claimed, err := f.turnSvc.Claim(ctx, turn.ClaimCommand{Actor: actor, Scope: f.scope, TurnID: turnID})
	if err != nil {
		t.Fatalf("Claim(%s): %v", turnID, err)
	}
	return claimed
}

func (f *turnProxyFixture) newProxyHandler(t *testing.T, upstream *httptest.Server, budgets gateway.BudgetConfig, watchInterval time.Duration) http.Handler {
	t.Helper()
	modelsCfg := &ModelsConfig{
		Providers: []ModelProviderConfig{{
			Scope:      f.scope,
			Name:       "openai",
			BaseURL:    upstream.URL,
			SecretName: llmProxyTestOpenAISecretName,
		}},
		Budgets: budgets,
		SecretRules: []secret.NameRule{{
			Scope: f.scope,
			Names: []id.SecretName{llmProxyTestOpenAISecretName},
		}},
		Transport: upstream.Client().Transport,
	}
	cipher := newTestCipher(t)
	handler, stop, err := newLLMProxyHandler(llmProxyDependencies{
		Config:         modelsCfg,
		Profile:        ProfileDevelopment,
		InstallationID: "installation-1",
		Controller:     f.mem.Controller(),
		Turns:          f.turnSvc,
		Store:          f.mem,
		Scanner:        f.mem,
		Principals:     f.principals,
		Authority:      allowAllToolAuthority{},
		Lookup: toggleSecretLookup{
			inner: mapSecretLookup{
				cipher: cipher,
				values: map[id.SecretName]string{llmProxyTestOpenAISecretName: llmProxyTestOpenAISecret},
			},
			err: &f.secretErr,
		},
		Cipher: cipher,
		NewUsageID: func() (gateway.UsageID, error) {
			return gateway.UsageID(fmt.Sprintf("usage-turn-%d", f.usageSeq.Add(1))), nil
		},
		NewEventID: func() (id.EventID, error) {
			return id.EventID(fmt.Sprintf("ev-proxy-%d", f.idCounter.Add(1))), nil
		},
		Clock:         f.clk,
		WatchInterval: watchInterval,
	})
	if err != nil {
		t.Fatalf("newLLMProxyHandler: %v", err)
	}
	if stop != nil {
		t.Cleanup(func() { _ = stop(context.Background()) })
	}
	return handler
}

// TestReview159LiveStreamSurvivesHeartbeat verifies that a turn LLM stream is
// bounded by the turn's hard deadline and live renewable lease (NOT frozen at
// the initial 45s LeaseExpiresAt): renewing via Heartbeat at t=20s lets the
// stream survive past t=45s (at t=46s), while stopping heartbeats cuts off an
// active stream once the renewed lease expires (at t=66s) well within 3s.
func TestReview159LiveStreamSurvivesHeartbeat(t *testing.T) {
	ctx := context.Background()
	f := newTurnProxyFixture(t)
	claimed := f.admitAndClaim(t, "frm-hb-1", "service/coder", f.coder)
	turnID := claimed.Turn.ID

	var phase atomic.Int32
	upstreamCancelled := make(chan time.Duration, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch phase.Load() {
		case 1:
			// Phase 1: renew the 45s lease at t=20s -> renewed lease at t=65s,
			// then advance to t=46s (past the original 45s lease!) and wait
			// through multiple watch ticks to prove the live stream survives.
			f.clk.advance(20 * time.Second)
			hb, err := f.turnSvc.Heartbeat(ctx, turn.HeartbeatCommand{
				Actor:      f.coder,
				Scope:      f.scope,
				TurnID:     turnID,
				Attempt:    claimed.Turn.Attempt,
				ClaimToken: claimed.ClaimToken,
			})
			if err != nil {
				t.Errorf("Heartbeat: %v", err)
				return
			}
			f.clk.advance(26 * time.Second)
			t.Logf("phase 1: call time=%s original lease=%s renewed lease=%s", f.clk.Now(), claimed.Turn.LeaseExpiresAt, hb.LeaseExpiresAt)
			select {
			case <-r.Context().Done():
				t.Errorf("live stream cancelled at t=46s despite renewed lease at t=65s")
				return
			case <-time.After(120 * time.Millisecond):
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"resp-1","model":"gpt-5.4","usage":{"input_tokens":60,"output_tokens":40,"total_tokens":100}}`))
		case 2:
			// Phase 2: stop heartbeats and advance clock to t=66s (past renewed 65s lease!).
			// The turn watch MUST cancel the active stream well within 3s.
			started := time.Now()
			f.clk.advance(20 * time.Second) // 46s -> 66s (> 65s renewed lease)
			select {
			case <-r.Context().Done():
				upstreamCancelled <- time.Since(started)
				return
			case <-time.After(3 * time.Second):
				t.Errorf("stream did not cut off within 3s after renewed lease expired at t=65s (now=%s)", f.clk.Now())
				return
			}
		}
	}))
	defer upstream.Close()

	handler := f.newProxyHandler(t, upstream, gateway.BudgetConfig{
		DefaultTurn:   gateway.BudgetLimits{MaxTokens: 10000},
		DefaultThread: gateway.BudgetLimits{MaxTokens: 10000},
	}, 20*time.Millisecond)

	// Phase 1: stream survives past original 45s lease after heartbeat renewal.
	phase.Store(1)
	req1 := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
	req1.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
	req1.Header.Set(headerLLMProxyTurn, string(turnID))
	req1.Header.Set(headerLLMProxyTurnClaim, claimed.ClaimToken)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("phase 1 (renewed lease) status = %d; want 200 (body=%s)", rec1.Code, rec1.Body.String())
	}

	// Phase 2: without further heartbeats, crossing t=65s cuts off the stream promptly.
	phase.Store(2)
	req2 := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
	req2.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
	req2.Header.Set(headerLLMProxyTurn, string(turnID))
	req2.Header.Set(headerLLMProxyTurnClaim, claimed.ClaimToken)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusRequestTimeout {
		t.Fatalf("phase 2 (expired renewed lease) status = %d; want 408 (body=%s)", rec2.Code, rec2.Body.String())
	}
	select {
	case elapsed := <-upstreamCancelled:
		if elapsed > 3*time.Second {
			t.Fatalf("lease expiry cutoff took %v; want <= 3s", elapsed)
		}
	case <-time.After(time.Second):
		t.Fatal("upstream did not observe context cancellation after lease expiry")
	}
}

func TestLLMProxyTurn_CutoffWithinThreeSecondsWithoutNotifications(t *testing.T) {
	cases := []struct {
		name    string
		trigger func(t *testing.T, f *turnProxyFixture, claimed turn.ClaimResult)
	}{
		{
			name: "turn cancelled mid-stream with zero notifications",
			trigger: func(t *testing.T, f *turnProxyFixture, claimed turn.ClaimResult) {
				if _, err := f.turnSvc.Cancel(context.Background(), turn.CancelCommand{
					Actor:  f.alice,
					Scope:  f.scope,
					TurnID: claimed.Turn.ID,
				}); err != nil {
					t.Fatalf("Cancel: %v", err)
				}
			},
		},
		{
			name: "turn reclaimed mid-stream invalidates stale claim proof",
			trigger: func(t *testing.T, f *turnProxyFixture, claimed turn.ClaimResult) {
				// Simulate a reclaim/reassignment that updates claim_token_hash in DB
				// while the turn remains running with a fresh lease.
				newHash := turn.HashClaimToken("kodturn.reclaimed-new-claim-token-attempt-2")
				if _, err := f.mem.Execute(context.Background(), f.scope, store.Unit{
					Writes: []store.Write{{
						Table:         store.TurnsTable,
						ID:            string(claimed.Turn.ID),
						ExpectVersion: claimed.Turn.Version,
						Values: map[string]any{
							"attempt":          int64(claimed.Turn.Attempt + 1),
							"claim_token_hash": newHash[:],
							"lease_expires_at": f.clk.Now().Add(45 * time.Second),
							"updated_at":       f.clk.Now(),
						},
					}},
				}); err != nil {
					t.Fatalf("simulate reclaim: %v", err)
				}
			},
		},
		{
			name: "service disabled in store mid-stream",
			trigger: func(t *testing.T, f *turnProxyFixture, _ turn.ClaimResult) {
				if _, err := f.mem.Execute(context.Background(), f.scope, store.Unit{
					Writes: []store.Write{{
						Table:         "services",
						ID:            "coder",
						ExpectVersion: 1,
						Values:        map[string]any{"state": "disabled"},
					}},
				}); err != nil {
					t.Fatalf("disable service row: %v", err)
				}
			},
		},
		{
			name: "service credential revoked in principal resolver mid-stream",
			trigger: func(_ *testing.T, f *turnProxyFixture, _ turn.ClaimResult) {
				disabled := f.coder
				disabled.Enabled = false
				f.principals.set("kodsvc.coder.tok", disabled)
			},
		},
		{
			name: "hard turn deadline reached mid-stream",
			trigger: func(_ *testing.T, f *turnProxyFixture, claimed turn.ClaimResult) {
				f.clk.advance(claimed.Turn.Deadline.Sub(f.clk.Now()) + time.Second)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newTurnProxyFixture(t)
			claimed := f.admitAndClaim(t, "frm-cut-1", "service/coder", f.coder)

			streamStarted := make(chan struct{})
			upstreamDone := make(chan struct{})
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(upstreamDone)
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = fmt.Fprint(w, "data: {\"id\":\"chunk-1\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				close(streamStarted)
				<-r.Context().Done()
			}))
			defer upstream.Close()

			// Even if someone passes a large WatchInterval (>3s), turn watch caps it <=1s.
			// Use 50ms here for fast deterministic tests while also verifying cap separately.
			handler := f.newProxyHandler(t, upstream, gateway.BudgetConfig{}, 50*time.Millisecond)
			proxySrv := httptest.NewServer(handler)
			defer proxySrv.Close()

			req, err := http.NewRequest(http.MethodPost, proxySrv.URL+"/llm/openai/v1/chat/completions", strings.NewReader(`{"model":"gpt-5.4","stream":true}`))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
			req.Header.Set(headerLLMProxyTurn, string(claimed.Turn.ID))
			req.Header.Set(headerLLMProxyTurnClaim, claimed.ClaimToken)

			resp, err := proxySrv.Client().Do(req)
			if err != nil {
				t.Fatalf("proxy Do: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("initial stream status = %d; want 200", resp.StatusCode)
			}

			select {
			case <-streamStarted:
			case <-time.After(2 * time.Second):
				t.Fatal("upstream stream did not start")
			}

			// Read first chunk to ensure stream is live on the client side.
			buf := make([]byte, 256)
			if _, err := resp.Body.Read(buf); err != nil {
				t.Fatalf("read initial chunk: %v", err)
			}

			// Trigger the revocation / cancellation / deadline condition with ZERO notifications.
			triggeredAt := time.Now()
			tc.trigger(t, f, claimed)

			readDone := make(chan error, 1)
			go func() {
				_, readErr := io.ReadAll(resp.Body)
				readDone <- readErr
			}()

			select {
			case <-upstreamDone:
			case <-time.After(3 * time.Second):
				t.Fatalf("upstream context was not cancelled within 3s after %s", tc.name)
			}
			select {
			case readErr := <-readDone:
				elapsed := time.Since(triggeredAt)
				if elapsed > 3*time.Second {
					t.Fatalf("client stream cutoff took %v; want <= 3s", elapsed)
				}
				if readErr == nil {
					t.Fatalf("client saw clean EOF instead of aborted stream after %s", tc.name)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("client stream did not terminate within 3s after %s", tc.name)
			}
		})
	}
}

func TestLLMProxyTurn_UnknownUsageChargesConservativeTokens(t *testing.T) {
	for _, tc := range []struct {
		name        string
		contentType string
		body        string
	}{
		{
			name:        "json 200 response omitting usage field",
			contentType: "application/json",
			body:        `{"id":"resp-no-usage","model":"gpt-5.4","output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}`,
		},
		{
			name:        "sse 200 stream omitting usage event",
			contentType: "text/event-stream",
			body:        "data: {\"id\":\"cmpl-1\",\"model\":\"gpt-5.4\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newTurnProxyFixture(t)
			claimed := f.admitAndClaim(t, "frm-unk-1", "service/coder", f.coder)

			var upstreamHits atomic.Int32
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				upstreamHits.Add(1)
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer upstream.Close()

			// Turn cap equals ConservativeUnknownUsageTokens (4096):
			// Call 1 returns 200 without usage -> recorded as UsageUncertain (usage_known=false)
			// -> charged 4096 tokens conservatively -> Call 2 MUST be rejected with 429!
			handler := f.newProxyHandler(t, upstream, gateway.BudgetConfig{
				DefaultTurn: gateway.BudgetLimits{MaxTokens: gateway.ConservativeUnknownUsageTokens},
			}, 20*time.Millisecond)

			doCall := func() *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
				req.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
				req.Header.Set(headerLLMProxyTurn, string(claimed.Turn.ID))
				req.Header.Set(headerLLMProxyTurnClaim, claimed.ClaimToken)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				return rec
			}

			rec1 := doCall()
			if rec1.Code != http.StatusOK {
				t.Fatalf("call 1 status = %d; want 200 (body=%s)", rec1.Code, rec1.Body.String())
			}

			// Verify model_usage row has outcome=uncertain, usage_known=false, total_tokens=0.
			page, err := f.mem.Query(ctx, f.scope, store.ScanQuery{
				Table:   gateway.UsageTable,
				Equals:  map[string]any{"turn_id": string(claimed.Turn.ID)},
				OrderBy: []store.Order{{Column: "id"}},
				Limit:   10,
			})
			if err != nil || len(page.Rows) != 1 {
				t.Fatalf("model_usage rows = (%d, %v); want 1", len(page.Rows), err)
			}
			row := page.Rows[0].Values
			if row["outcome"] != string(gateway.UsageUncertain) {
				t.Fatalf("model_usage.outcome = %v; want %q", row["outcome"], gateway.UsageUncertain)
			}
			if known, _ := row["usage_known"].(bool); known {
				t.Fatalf("model_usage.usage_known = true; want false")
			}

			// Call 2 MUST hit budget_exceeded (429) without dialing upstream!
			rec2 := doCall()
			if rec2.Code != http.StatusTooManyRequests {
				t.Fatalf("call 2 status = %d; want 429 (body=%s)", rec2.Code, rec2.Body.String())
			}
			var apiErr api.Error
			if err := json.Unmarshal(rec2.Body.Bytes(), &apiErr); err != nil || apiErr.Code != api.CodeBudgetExceeded {
				t.Fatalf("call 2 error = %s; want budget_exceeded", rec2.Body.String())
			}
			if upstreamHits.Load() != 1 {
				t.Fatalf("upstream hits = %d; want 1", upstreamHits.Load())
			}
		})
	}
}

func TestLLMProxyTurn_PreDispatchAbortReleasesReservation(t *testing.T) {
	ctx := context.Background()
	f := newTurnProxyFixture(t)
	claimed := f.admitAndClaim(t, "frm-rel-1", "service/coder", f.coder)

	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp-ok","model":"gpt-5.4","usage":{"input_tokens":50,"output_tokens":50,"total_tokens":100}}`))
	}))
	defer upstream.Close()

	handler := f.newProxyHandler(t, upstream, gateway.BudgetConfig{
		DefaultTurn: gateway.BudgetLimits{MaxTokens: 1024},
	}, 20*time.Millisecond)

	// Force secret lookup to fail AFTER budget reservation is acquired.
	secretFailure := errors.New("secret store unreachable")
	f.secretErr.Store(&secretFailure)

	doCall := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
		req.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
		req.Header.Set(headerLLMProxyTurn, string(claimed.Turn.ID))
		req.Header.Set(headerLLMProxyTurnClaim, claimed.ClaimToken)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	rec1 := doCall()
	if rec1.Code != http.StatusServiceUnavailable {
		t.Fatalf("pre-dispatch secret failure status = %d; want 503 (body=%s)", rec1.Code, rec1.Body.String())
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("upstream hits after secret failure = %d; want 0", upstreamHits.Load())
	}

	// Verify the reservation row was marked "released" (not left "active" or marked "reconciled").
	page, err := f.mem.Query(ctx, f.scope, store.ScanQuery{
		Table:   store.BudgetReservationsTable,
		Equals:  map[string]any{"turn_id": string(claimed.Turn.ID)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	})
	if err != nil || len(page.Rows) != 1 {
		t.Fatalf("budget_reservations rows = (%d, %v); want 1", len(page.Rows), err)
	}
	if gotState, _ := page.Rows[0].Values["state"].(string); gotState != "released" {
		t.Fatalf("aborted reservation state = %q; want released", gotState)
	}

	// Restore secret lookup: next call succeeds and its reservation becomes "reconciled".
	f.secretErr.Store(nil)
	rec2 := doCall()
	if rec2.Code != http.StatusOK {
		t.Fatalf("call 2 status = %d; want 200 (body=%s)", rec2.Code, rec2.Body.String())
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstream hits = %d; want 1", upstreamHits.Load())
	}
	page, err = f.mem.Query(ctx, f.scope, store.ScanQuery{
		Table:   store.BudgetReservationsTable,
		Equals:  map[string]any{"turn_id": string(claimed.Turn.ID)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	})
	if err != nil || len(page.Rows) != 2 {
		t.Fatalf("budget_reservations rows after call 2 = (%d, %v); want 2", len(page.Rows), err)
	}
	states := map[string]int{}
	for _, r := range page.Rows {
		s, _ := r.Values["state"].(string)
		states[s]++
	}
	if states["released"] != 1 || states["reconciled"] != 1 {
		t.Fatalf("reservation states = %v; want released=1 reconciled=1", states)
	}
}

func TestReview159Budget_TwoProxyReplicasSharedMemoryStore(t *testing.T) {
	f := newTurnProxyFixture(t)
	claimed1 := f.admitAndClaim(t, "frm-rep-1", "service/coder", f.coder)
	claimed2 := f.admitAndClaim(t, "frm-rep-2", "service/other-bot", f.otherBot)

	inFlight := make(chan struct{}, 2)
	releaseUpstream := make(chan struct{})
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		inFlight <- struct{}{}
		<-releaseUpstream
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp-rep","model":"gpt-5.4","usage":{"input_tokens":500,"output_tokens":500,"total_tokens":1000}}`))
	}))
	defer upstream.Close()

	budgets := gateway.BudgetConfig{
		DefaultThread: gateway.BudgetLimits{MaxTokens: 1500},
	}
	// Two completely independent proxy replicas sharing ONE *memory.Store!
	replicaA := f.newProxyHandler(t, upstream, budgets, 20*time.Millisecond)
	replicaB := f.newProxyHandler(t, upstream, budgets, 20*time.Millisecond)

	start := make(chan struct{})
	codes := make(chan int, 2)
	run := func(h http.Handler, tok string, cl turn.ClaimResult) {
		<-start
		req := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set(headerLLMProxyTurn, string(cl.Turn.ID))
		req.Header.Set(headerLLMProxyTurnClaim, cl.ClaimToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		codes <- rec.Code
	}
	go run(replicaA, "kodsvc.coder.tok", claimed1)
	go run(replicaB, "kodsvc.other.tok", claimed2)
	close(start)

	// Wait until the single admitted request is inside upstream, then release it.
	select {
	case <-inFlight:
	case <-time.After(2 * time.Second):
		t.Fatal("no request reached upstream")
	}
	// Give the competing replica a brief window to get rejected while the first is in flight.
	firstCode := 0
	select {
	case firstCode = <-codes:
	case <-time.After(2 * time.Second):
		t.Fatal("competing replica was not rejected while reservation was active")
	}
	close(releaseUpstream)
	secondCode := <-codes

	okCount, limitCount := 0, 0
	for _, c := range []int{firstCode, secondCode} {
		switch c {
		case http.StatusOK:
			okCount++
		case http.StatusTooManyRequests:
			limitCount++
		}
	}
	if okCount != 1 || limitCount != 1 {
		t.Fatalf("two replicas concurrent calls: ok=%d rate_limited=%d (codes=%d,%d); want ok=1 rate_limited=1", okCount, limitCount, firstCode, secondCode)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstream hits = %d; want exactly 1", upstreamHits.Load())
	}

	// Now arm FailNextCommit on a fresh thread/turn: ZERO requests may dial upstream!
	f2 := newTurnProxyFixture(t)
	clFail := f2.admitAndClaim(t, "frm-fail-1", "service/coder", f2.coder)
	var failUpstreamHits atomic.Int32
	failUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failUpstreamHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer failUpstream.Close()

	replicaFail := f2.newProxyHandler(t, failUpstream, budgets, 20*time.Millisecond)
	f2.mem.FailNextCommit(errors.New("simulated db outage"))

	reqFail := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
	reqFail.Header.Set("Authorization", "Bearer kodsvc.coder.tok")
	reqFail.Header.Set(headerLLMProxyTurn, string(clFail.Turn.ID))
	reqFail.Header.Set(headerLLMProxyTurnClaim, clFail.ClaimToken)
	recFail := httptest.NewRecorder()
	replicaFail.ServeHTTP(recFail, reqFail)
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("persistence failure status = %d; want 503 (body=%s)", recFail.Code, recFail.Body.String())
	}
	if failUpstreamHits.Load() != 0 {
		t.Fatalf("upstream hits on persistence failure = %d; want 0", failUpstreamHits.Load())
	}
}
