package server

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// faultThreadBus wraps inMemoryThreadBus to inject broker outages and
// lost-ack-after-accept faults (including beyond JetStream's 1h DuplicateWindow).
type faultThreadBus struct {
	inner           *inMemoryThreadBus
	mu              sync.Mutex
	down            bool
	dropAckOnce     bool
	publishCalls    int
	readFramesCalls int
}

func (b *faultThreadBus) PublishFrame(ctx context.Context, room thread.Room, frame thread.Frame) (thread.PublishResult, error) {
	b.mu.Lock()
	b.publishCalls++
	down := b.down
	dropAck := b.dropAckOnce
	if dropAck {
		b.dropAckOnce = false
	}
	b.mu.Unlock()
	if down {
		return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "nats unavailable")
	}
	res, err := b.inner.PublishFrame(ctx, room, frame)
	if err != nil {
		return res, err
	}
	if dropAck {
		// Broker accepted the frame, but the ack was lost before the server saw it!
		return thread.PublishResult{}, fault.New(fault.DependencyUnavailable, "lost broker ack after accept")
	}
	return res, nil
}

func (b *faultThreadBus) PublishLive(ctx context.Context, room thread.Room, frame thread.LiveFrame) error {
	return b.inner.PublishLive(ctx, room, frame)
}

func (b *faultThreadBus) ReadFrames(ctx context.Context, room thread.Room, afterSeq uint64, limit int) ([]thread.Frame, error) {
	b.mu.Lock()
	b.readFramesCalls++
	down := b.down
	b.mu.Unlock()
	if down {
		return nil, fault.New(fault.DependencyUnavailable, "nats unavailable")
	}
	return b.inner.ReadFrames(ctx, room, afterSeq, limit)
}

func (b *faultThreadBus) Subscribe(ctx context.Context, room thread.Room, opts thread.SubscribeOptions) (thread.Subscription, error) {
	return b.inner.Subscribe(ctx, room, opts)
}

func (b *faultThreadBus) Purge(ctx context.Context, room thread.Room) error {
	return b.inner.Purge(ctx, room)
}

func TestThreadDeliveryCoordinator_CrashRecoveryAndLostAckBeyondDedupeWindow(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: now}
	mem := memory.New()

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
			{Table: "threads", ID: "thr-1", Insert: true, Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Crash Recovery", "next_admission_seq": int64(0),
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
	var seq atomic.Int64
	idSrc := &funcEventIDSource{fn: func() (id.EventID, error) {
		return id.EventID("ev-" + string(rune('a'+seq.Add(1))) + "-01"), nil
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

	bus := &faultThreadBus{inner: newInMemoryThreadBus(clk), down: true}
	coord, err := newThreadDeliveryCoordinator(threadDeliveryConfig{
		Bus:           bus,
		Store:         turnStore,
		Turns:         turnSvc,
		Clock:         clk,
		SweepInterval: time.Hour, // driven deterministically via DeliverNow/SweepOnce
	})
	if err != nil {
		t.Fatalf("newThreadDeliveryCoordinator: %v", err)
	}
	defer func() { _ = coord.Close(context.Background()) }()

	alice := identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}
	coder := identity.Principal{ID: "coder", Kind: identity.KindService, Scope: scope, Enabled: true}

	// 1. NATS is down: AdmitFrame commits to Postgres; DeliverNow reports pending with no invented seq.
	admitted, err := turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    alice,
		Scope:    scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-crash-1",
			TS:       clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Explain the failure",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame while NATS down: %v", err)
	}
	seqNum, status, err := coord.DeliverNow(ctx, scope, "thr-1", "frm-crash-1")
	if err != nil || status != api.ThreadDeliveryStatusPending || seqNum != 0 {
		t.Fatalf("DeliverNow(down) = (seq=%d, status=%q, err=%v); want (0, pending, nil)", seqNum, status, err)
	}
	// Turn MUST remain unclaimable while input frame is unconfirmed in room!
	turnID := turn.TurnID(admitted.Turns[0].TurnID)
	if _, err := turnSvc.Claim(ctx, turn.ClaimCommand{Actor: coder, Scope: scope, TurnID: turnID}); err == nil {
		t.Fatal("unconfirmed turn was claimed before input delivery")
	}

	// 2. NATS comes back, accepts the frame, but drops the ack!
	bus.mu.Lock()
	bus.down = false
	bus.dropAckOnce = true
	bus.mu.Unlock()
	if err := coord.DrainRoom(ctx, thread.Room{Scope: scope, ThreadID: "thr-1"}); err == nil {
		t.Fatal("expected lost-ack error on first drain")
	}

	// 3. Advance clock 2 HOURS — BEYOND JetStream's 1h DuplicateWindow!
	// SweepOnce MUST reconcile against retained room history and confirm WITHOUT publishing a duplicate frame!
	clk.advance(2 * time.Hour)
	coord.SweepOnce(ctx)

	frames, err := bus.inner.ReadFrames(ctx, thread.Room{Scope: scope, ThreadID: "thr-1"}, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 1 || frames[0].ID != "frm-crash-1" {
		t.Fatalf("retained frames = %+v; want exactly 1 frame (no duplicate beyond dedup window)", frames)
	}

	// Staged payload bytes MUST be cleared to nil in Postgres immediately upon confirmation!
	dlv, found, err := turnStore.GetDeliveryByFrame(ctx, scope, "thr-1", "frm-crash-1")
	if err != nil || !found {
		t.Fatalf("GetDeliveryByFrame: found=%v err=%v", found, err)
	}
	if dlv.State != turn.DeliveryStateDelivered || dlv.BrokerSeq != 1 || dlv.Payload != nil {
		t.Fatalf("delivery after confirm = (state=%s, seq=%d, payloadNil=%v); want (delivered, 1, true)", dlv.State, dlv.BrokerSeq, dlv.Payload == nil)
	}

	// Re-submitting the exact same frame ID now replays cleanly with confirmed Seq=1!
	replayed, err := turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    alice,
		Scope:    scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-crash-1",
			TS:       clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Explain the failure",
		},
	})
	if err != nil || !replayed.Replayed || replayed.BrokerSeq != 1 || replayed.DeliveryStatus != api.ThreadDeliveryStatusDelivered {
		t.Fatalf("replayed = (%+v, %v); want replayed delivered seq=1", replayed, err)
	}
}

func TestLLMProxyTurnAttributionFencingBudgetsAndHeaderStripping(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: now}
	mem := memory.New()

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
				"initiator_id": "alice", "title": "Turn Proxy Test", "next_admission_seq": int64(0),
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
	var idCounter atomic.Int64
	idSrc := &funcEventIDSource{fn: func() (id.EventID, error) {
		return id.EventID("ev-turn-" + string(rune('a'+idCounter.Add(1)))), nil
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

	alice := identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true}
	coder := identity.Principal{ID: "coder", Kind: identity.KindService, Scope: scope, Enabled: true}
	otherBot := identity.Principal{ID: "other-bot", Kind: identity.KindService, Scope: scope, Enabled: true}

	admitted, err := turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    alice,
		Scope:    scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-llm-1",
			TS:       clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Hello",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame: %v", err)
	}
	dlv, _, _ := turnStore.GetDeliveryByFrame(ctx, scope, "thr-1", "frm-llm-1")
	if err := turnSvc.MarkDelivered(ctx, dlv, 1); err != nil {
		t.Fatalf("MarkDelivered: %v", err)
	}
	turnID := turn.TurnID(admitted.Turns[0].TurnID)
	claimed, err := turnSvc.Claim(ctx, turn.ClaimCommand{Actor: coder, Scope: scope, TurnID: turnID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	var sawTurnHeader, sawClaimHeader bool
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.Header.Get(headerLLMProxyTurn) != "" {
			sawTurnHeader = true
		}
		if r.Header.Get(headerLLMProxyTurnClaim) != "" {
			sawClaimHeader = true
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp-1","model":"gpt-5.4","usage":{"input_tokens":60,"output_tokens":40,"total_tokens":100}}`))
	}))
	defer upstream.Close()

	modelsCfg := &ModelsConfig{
		Providers: []ModelProviderConfig{{
			Scope:      scope,
			Name:       "openai",
			BaseURL:    upstream.URL,
			SecretName: llmProxyTestOpenAISecretName,
		}},
		Budgets: gateway.BudgetConfig{
			DefaultTurn:   gateway.BudgetLimits{MaxTokens: 100},
			DefaultThread: gateway.BudgetLimits{MaxTokens: 500},
		},
		SecretRules: []secret.NameRule{{
			Scope: scope,
			Names: []id.SecretName{llmProxyTestOpenAISecretName},
		}},
		Transport: upstream.Client().Transport,
	}

	var usageSeq atomic.Int64
	cipher := newTestCipher(t)
	handler, stop, err := newLLMProxyHandler(llmProxyDependencies{
		Config:         modelsCfg,
		Profile:        ProfileDevelopment,
		InstallationID: "installation-1",
		Controller:     mem.Controller(),
		Turns:          turnSvc,
		Store:          mem,
		Scanner:        mem,
		Principals: staticPrincipalResolver{byToken: map[string]identity.Principal{
			"kodsvc.coder.tok": coder,
			"kodsvc.other.tok": otherBot,
		}},
		Authority: allowAllToolAuthority{},
		Lookup: mapSecretLookup{
			cipher: cipher,
			values: map[id.SecretName]string{llmProxyTestOpenAISecretName: llmProxyTestOpenAISecret},
		},
		Cipher: cipher,
		NewUsageID: func() (gateway.UsageID, error) {
			return gateway.UsageID("usage-turn-" + string(rune('a'+usageSeq.Add(1)))), nil
		},
		NewEventID:    idSrc.NewEventID,
		Clock:         clk,
		WatchInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("newLLMProxyHandler: %v", err)
	}
	if stop != nil {
		defer func() { _ = stop(context.Background()) }()
	}

	doCall := func(tok string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
		req.Header.Set("Authorization", "Bearer "+tok)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Mixed execution + turn headers MUST be rejected (403).
	if rec := doCall("kodsvc.coder.tok", map[string]string{
		headerLLMProxyExecution: "exec-1",
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: claimed.ClaimToken,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("mixed headers status = %d; want 403", rec.Code)
	}

	// 2. Wrong service presenting coder's turn + claim MUST be rejected (403).
	if rec := doCall("kodsvc.other.tok", map[string]string{
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: claimed.ClaimToken,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("wrong service status = %d; want 403", rec.Code)
	}

	// 3. Stale/forged claim token MUST be rejected (403).
	if rec := doCall("kodsvc.coder.tok", map[string]string{
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: "kodturn.0000000000000000000000000000000000000000000000000000000000000000",
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("forged claim status = %d; want 403", rec.Code)
	}

	// 4. Valid turn + claim call succeeds, strips internal headers, and records model_usage with thread_id + turn_id!
	if rec := doCall("kodsvc.coder.tok", map[string]string{
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: claimed.ClaimToken,
	}); rec.Code != http.StatusOK {
		t.Fatalf("valid turn call status = %d; want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if sawTurnHeader || sawClaimHeader {
		t.Fatal("internal X-Kodema-Turn / X-Kodema-Turn-Claim headers leaked upstream")
	}

	// Verify model_usage row has thread_id="thr-1" and turn_id=turnID (and execution_id=nil).
	usagePage, err := mem.Query(ctx, scope, store.ScanQuery{
		Table:   gateway.UsageTable,
		Equals:  map[string]any{"turn_id": string(turnID)},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   10,
	})
	if err != nil || len(usagePage.Rows) != 1 {
		t.Fatalf("model_usage rows for turn = (%d, %v); want 1", len(usagePage.Rows), err)
	}
	if gotThread, _ := usagePage.Rows[0].Values["thread_id"].(string); gotThread != "thr-1" {
		t.Fatalf("model_usage.thread_id = %q; want thr-1", gotThread)
	}

	// 5. Second call hits per-turn budget (100/100 tokens) BEFORE dialing upstream!
	recBudget := doCall("kodsvc.coder.tok", map[string]string{
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: claimed.ClaimToken,
	})
	if recBudget.Code != http.StatusTooManyRequests {
		t.Fatalf("over-budget call status = %d; want 429 (body=%s)", recBudget.Code, recBudget.Body.String())
	}
	var budgetErr api.Error
	if err := json.Unmarshal(recBudget.Body.Bytes(), &budgetErr); err != nil || budgetErr.Code != api.CodeBudgetExceeded {
		t.Fatalf("over-budget error = %s; want budget_exceeded", recBudget.Body.String())
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("upstream hits = %d; want 1 (over-budget call must not dial provider)", upstreamHits.Load())
	}

	// 6. Cancel turn -> proxy immediately refuses further calls with the cancelled claim!
	if _, err := turnSvc.Cancel(ctx, turn.CancelCommand{Actor: alice, Scope: scope, TurnID: turnID}); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if rec := doCall("kodsvc.coder.tok", map[string]string{
		headerLLMProxyTurn:      string(turnID),
		headerLLMProxyTurnClaim: claimed.ClaimToken,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("cancelled turn proxy status = %d; want 403", rec.Code)
	}
}

type mutableTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *mutableTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *mutableTestClock) Sleep(ctx context.Context, d time.Duration) error {
	c.advance(d)
	return ctx.Err()
}

func (c *mutableTestClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type funcEventIDSource struct {
	fn func() (id.EventID, error)
}

func (f *funcEventIDSource) NewEventID() (id.EventID, error) {
	if f.fn == nil {
		return "", errors.New("nil id source")
	}
	return f.fn()
}
