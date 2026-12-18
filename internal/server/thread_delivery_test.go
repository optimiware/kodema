package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/optimiware/kodema/internal/control/inbox"
	"github.com/optimiware/kodema/internal/control/pipeline"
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
	downRooms       map[id.ThreadID]bool
	dropAckOnce     bool
	publishDelay    time.Duration
	publishCalls    int
	readFramesCalls int
}

func (b *faultThreadBus) PublishFrame(ctx context.Context, room thread.Room, frame thread.Frame) (thread.PublishResult, error) {
	b.mu.Lock()
	b.publishCalls++
	down := b.down || b.downRooms[room.ThreadID]
	dropAck := b.dropAckOnce
	if dropAck {
		b.dropAckOnce = false
	}
	delay := b.publishDelay
	b.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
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
	down := b.down || b.downRooms[room.ThreadID]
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
			DefaultTurn:   gateway.BudgetLimits{MaxTokens: 1024},
			DefaultThread: gateway.BudgetLimits{MaxTokens: 2048},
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

type deliveryTestRig struct {
	scope     tenancy.Scope
	now       time.Time
	clk       *mutableTestClock
	mem       *memory.Store
	turnStore *work.Turns
	turnSvc   *turn.Service
	inbox     *work.Inbox
	bus       *faultThreadBus
	coord     *threadDeliveryCoordinator
	alice     identity.Principal
	coder     identity.Principal
}

func newDeliveryTestRig(t *testing.T, extraScopes []tenancy.Scope, maxQueued, maxPending int) *deliveryTestRig {
	t.Helper()
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-1"}
	allScopes := append([]tenancy.Scope{scope}, extraScopes...)
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	clk := &mutableTestClock{now: now}
	mem := memory.NewWithClock(clk.Now)

	tenantWrites := []store.Write{
		{Table: "tenants", ID: "tenant-1", Insert: true, Values: map[string]any{"name": "Acme", "version": int64(1), "derivation_key": []byte(`{"version":1}`), "created_at": now}},
	}
	for _, sc := range allScopes {
		tenantWrites = append(tenantWrites, store.Write{
			Table: "projects", ID: string(sc.ProjectID), Insert: true,
			Values: map[string]any{"name": "App-" + string(sc.ProjectID), "version": int64(1), "created_at": now},
		})
	}
	if _, err := mem.Execute(ctx, tenancy.Scope{TenantID: "tenant-1"}, store.Unit{Writes: tenantWrites}); err != nil {
		t.Fatalf("seed tenant/projects: %v", err)
	}
	for i, sc := range allScopes {
		suffix := ""
		svcID := "coder"
		thrID := "thr-1"
		if i > 0 {
			suffix = "-" + string(sc.ProjectID)
			svcID = "coder" + suffix
			thrID = "thr-1" + suffix
		}
		if _, err := mem.Execute(ctx, sc, store.Unit{
			Writes: []store.Write{
				{Table: "memberships", ID: "m-alice" + suffix, Insert: true, Values: map[string]any{"principal_id": "alice", "roles": []byte(`["engineer"]`), "version": int64(1), "created_at": now}},
				{Table: "services", ID: svcID, Insert: true, Values: map[string]any{"name": svcID, "state": "enabled", "roles": []byte(`[]`), "capabilities": []byte(`["agent"]`), "version": int64(1), "created_at": now}},
				{Table: "threads", ID: thrID, Insert: true, Values: map[string]any{
					"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
					"initiator_id": "alice", "title": "Delivery Test", "next_admission_seq": int64(0),
					"plan_revision": int64(0), "last_activity_at": now, "created_at": now,
				}},
			},
		}); err != nil {
			t.Fatalf("seed scope %s: %v", sc.ProjectID, err)
		}
	}

	idAdapter, err := identitystore.New(identitystore.Config{Executor: mem, Scanner: mem, Clock: clk})
	if err != nil {
		t.Fatalf("identitystore.New: %v", err)
	}
	turnStore, err := work.NewTurns(mem, mem, func(context.Context) ([]tenancy.Scope, error) {
		return allScopes, nil
	})
	if err != nil {
		t.Fatalf("work.NewTurns: %v", err)
	}
	inboxAdapter, err := work.NewInbox(mem, mem)
	if err != nil {
		t.Fatalf("work.NewInbox: %v", err)
	}
	inboxAdapter.SetClock(clk.Now)

	var seq atomic.Int64
	idSrc := &funcEventIDSource{fn: func() (id.EventID, error) {
		return id.EventID(fmt.Sprintf("ev-%06d", seq.Add(1))), nil
	}}
	turnSvc, err := turn.NewService(turn.ServiceConfig{
		Store:              turnStore,
		Services:           idAdapter,
		Authority:          idAdapter,
		Clock:              clk,
		IDs:                idSrc,
		MaxQueuedPerLane:   maxQueued,
		MaxPendingDelivery: maxPending,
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
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newThreadDeliveryCoordinator: %v", err)
	}
	t.Cleanup(func() { _ = coord.Close(context.Background()) })

	return &deliveryTestRig{
		scope:     scope,
		now:       now,
		clk:       clk,
		mem:       mem,
		turnStore: turnStore,
		turnSvc:   turnSvc,
		inbox:     inboxAdapter,
		bus:       bus,
		coord:     coord,
		alice:     identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true},
		coder:     identity.Principal{ID: "coder", Kind: identity.KindService, Scope: scope, Enabled: true},
	}
}

func TestReview159CrashBeforeAttemptRecorded(t *testing.T) {
	ctx := context.Background()
	rig := newDeliveryTestRig(t, nil, 0, 0)

	_, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    rig.alice,
		Scope:    rig.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-crash-0",
			TS:       rig.clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Explain the failure",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame while NATS down: %v", err)
	}
	pending, err := rig.turnStore.ListPendingDeliveries(ctx, rig.scope, "thr-1", 100)
	if err != nil || len(pending) != 1 || pending[0].Attempts != 0 {
		t.Fatalf("pending = (%+v, %v); want 1 delivery with attempts=0", pending, err)
	}

	room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}
	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.mu.Unlock()

	// Broker accepts the very first publish, then process dies before recording
	// MarkDelivered OR RecordDeliveryAttemptError (attempts remains 0).
	if _, err := rig.bus.PublishFrame(ctx, room, *pending[0].Payload); err != nil {
		t.Fatalf("simulated broker accept: %v", err)
	}

	// Advance beyond JetStream's 1h DuplicateWindow; recovery MUST reconcile
	// retained history even when attempts == 0 and NEVER publish a duplicate.
	rig.clk.advance(2 * time.Hour)
	rig.coord.SweepOnce(ctx)

	frames, err := rig.bus.inner.ReadFrames(ctx, room, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 1 || frames[0].ID != "frm-crash-0" {
		t.Fatalf("expected exactly one copy; got %d frames: %+v", len(frames), frames)
	}
	rig.bus.mu.Lock()
	pubCalls := rig.bus.publishCalls
	rig.bus.mu.Unlock()
	if pubCalls != 1 {
		t.Fatalf("PublishFrame calls = %d; want 1 (reconciliation must not re-publish)", pubCalls)
	}
	dlv, found, err := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", "frm-crash-0")
	if err != nil || !found || dlv.State != turn.DeliveryStateDelivered || dlv.BrokerSeq != 1 || dlv.Payload != nil {
		t.Fatalf("delivery after recovery = (%+v, found=%v, err=%v); want delivered seq=1 payload=nil", dlv, found, err)
	}
}

func TestReview159FollowupRequiresAnswer(t *testing.T) {
	ctx := context.Background()
	rig := newDeliveryTestRig(t, nil, 0, 0)
	room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}

	admitted, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    rig.alice,
		Scope:    rig.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-fu-1",
			TS:       rig.clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Explain the failure",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame(1): %v", err)
	}
	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.mu.Unlock()
	if err := rig.coord.DrainRoom(ctx, room); err != nil {
		t.Fatalf("DrainRoom(1): %v", err)
	}

	first, err := rig.turnSvc.Claim(ctx, turn.ClaimCommand{
		Actor:  rig.coder,
		Scope:  rig.scope,
		TurnID: turn.TurnID(admitted.Turns[0].TurnID),
	})
	if err != nil {
		t.Fatalf("Claim(first): %v", err)
	}
	next, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    rig.alice,
		Scope:    rig.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-fu-2",
			TS:       rig.clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Why?",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame(2): %v", err)
	}
	if err := rig.coord.DrainRoom(ctx, room); err != nil {
		t.Fatalf("DrainRoom(2): %v", err)
	}

	// Take NATS down before completing first turn so its reply remains pending.
	rig.bus.mu.Lock()
	rig.bus.down = true
	rig.bus.mu.Unlock()
	_, err = rig.turnSvc.Complete(ctx, turn.CompleteCommand{
		Actor:      rig.coder,
		Scope:      rig.scope,
		TurnID:     first.Turn.ID,
		Attempt:    first.Turn.Attempt,
		ClaimToken: first.ClaimToken,
		Body:       "First answer",
	})
	if err != nil {
		t.Fatalf("Complete(first): %v", err)
	}

	// Follow-up MUST be blocked in BOTH inbox discovery AND direct turn.Claim while answer is pending!
	inboxPage, err := rig.inbox.Query(ctx, inbox.Query{
		Scope:     rig.scope,
		Principal: rig.coder,
		Kinds:     []inbox.Kind{inbox.KindTurn},
	})
	if err != nil || len(inboxPage.Items) != 0 {
		t.Fatalf("inbox while predecessor answer pending = (%+v, %v); want empty", inboxPage.Items, err)
	}
	followID := turn.TurnID(next.Turns[0].TurnID)
	if follow, err := rig.turnSvc.Claim(ctx, turn.ClaimCommand{Actor: rig.coder, Scope: rig.scope, TurnID: followID}); err == nil {
		t.Fatalf("claimed %s with previous answer still pending", follow.Turn.ID)
	} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
		t.Fatalf("blocked claim err = %v; want version_conflict", err)
	}

	// Bring NATS back and drain the room -> answer lands in room, follow-up unlocks!
	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.mu.Unlock()
	if err := rig.coord.DrainRoom(ctx, room); err != nil {
		t.Fatalf("DrainRoom(reply): %v", err)
	}

	inboxPage, err = rig.inbox.Query(ctx, inbox.Query{
		Scope:     rig.scope,
		Principal: rig.coder,
		Kinds:     []inbox.Kind{inbox.KindTurn},
	})
	if err != nil || len(inboxPage.Items) != 1 || inboxPage.Items[0].TurnID != string(followID) {
		t.Fatalf("inbox after answer delivered = (%+v, %v); want %s", inboxPage.Items, err, followID)
	}
	claimedFollow, err := rig.turnSvc.Claim(ctx, turn.ClaimCommand{Actor: rig.coder, Scope: rig.scope, TurnID: followID})
	if err != nil || claimedFollow.Turn.State != turn.StateRunning {
		t.Fatalf("Claim(follow) after answer delivered = (%+v, %v); want running", claimedFollow, err)
	}
}

func TestThreadDeliveryCoordinator_ReconcileVerifiesFullPayloadAndNilPayloadHash(t *testing.T) {
	ctx := context.Background()

	t.Run("mismatched_fields_not_acknowledged", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*thread.Frame)
		}{
			{name: "mentions", mutate: func(f *thread.Frame) { f.Mentions = []string{"service/other"} }},
			{name: "refs", mutate: func(f *thread.Frame) { f.Refs = []string{"git:tampered"} }},
			{name: "meta", mutate: func(f *thread.Frame) { f.Meta = map[string]string{"mode": "plan"} }},
			{name: "author", mutate: func(f *thread.Frame) { f.Author = "human/mallory" }},
			{name: "kind", mutate: func(f *thread.Frame) { f.Kind = thread.KindDecision }},
			{name: "body", mutate: func(f *thread.Frame) { f.Body = "tampered body" }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				rig := newDeliveryTestRig(t, nil, 0, 0)
				room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}
				orig := thread.Frame{
					ID:       "frm-mismatch-" + tc.name,
					TS:       rig.clk.Now(),
					Kind:     thread.KindChat,
					Author:   "human/alice",
					Mentions: []string{"service/coder"},
					Body:     "original body",
					Refs:     []string{"git:main"},
					Meta:     map[string]string{"mode": "chat"},
				}
				if _, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
					Actor:    rig.alice,
					Scope:    rig.scope,
					ThreadID: "thr-1",
					Frame:    orig,
				}); err != nil {
					t.Fatalf("AdmitFrame: %v", err)
				}

				rig.bus.mu.Lock()
				rig.bus.down = false
				rig.bus.mu.Unlock()
				tampered := orig.Clone()
				tc.mutate(&tampered)
				if _, err := rig.bus.inner.PublishFrame(ctx, room, tampered); err != nil {
					t.Fatalf("seed tampered frame: %v", err)
				}

				err := rig.coord.DrainRoom(ctx, room)
				if err == nil {
					t.Fatalf("DrainRoom unexpectedly acknowledged mismatched %s frame", tc.name)
				}
				if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
					t.Fatalf("DrainRoom err = %v; want changed_idempotency_content", err)
				}
				dlv, found, gerr := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", orig.ID)
				if gerr != nil || !found || dlv.State != turn.DeliveryStatePending {
					t.Fatalf("delivery after mismatch = (%+v, found=%v, err=%v); must remain pending", dlv, found, gerr)
				}
			})
		}
	})

	t.Run("mismatched_tool_summaries_on_reply_not_acknowledged", func(t *testing.T) {
		rig := newDeliveryTestRig(t, nil, 0, 0)
		room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}
		rig.bus.mu.Lock()
		rig.bus.down = false
		rig.bus.mu.Unlock()

		admitted, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    rig.alice,
			Scope:    rig.scope,
			ThreadID: "thr-1",
			Frame: thread.Frame{
				ID:       "frm-ts-in",
				TS:       rig.clk.Now(),
				Kind:     thread.KindChat,
				Author:   "human/alice",
				Mentions: []string{"service/coder"},
				Body:     "Check files",
			},
		})
		if err != nil {
			t.Fatalf("AdmitFrame: %v", err)
		}
		if err := rig.coord.DrainRoom(ctx, room); err != nil {
			t.Fatalf("DrainRoom(in): %v", err)
		}
		claimed, err := rig.turnSvc.Claim(ctx, turn.ClaimCommand{
			Actor:  rig.coder,
			Scope:  rig.scope,
			TurnID: turn.TurnID(admitted.Turns[0].TurnID),
		})
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		done, err := rig.turnSvc.Complete(ctx, turn.CompleteCommand{
			Actor:      rig.coder,
			Scope:      rig.scope,
			TurnID:     claimed.Turn.ID,
			Attempt:    claimed.Turn.Attempt,
			ClaimToken: claimed.ClaimToken,
			Body:       "Checked",
			ToolSummaries: []api.ThreadToolSummary{
				{Name: "read_file", Detail: "a.go", Status: "ok", DurationMS: 10},
			},
		})
		if err != nil {
			t.Fatalf("Complete: %v", err)
		}
		replyDlv, found, err := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", done.ReplyFrameID)
		if err != nil || !found || replyDlv.Payload == nil {
			t.Fatalf("GetDeliveryByFrame(reply): found=%v err=%v", found, err)
		}
		tamperedReply := replyDlv.Payload.Clone()
		tamperedReply.ToolSummaries = []api.ThreadToolSummary{
			{Name: "read_file", Detail: "tampered.go", Status: "ok", DurationMS: 10},
		}
		if _, err := rig.bus.inner.PublishFrame(ctx, room, tamperedReply); err != nil {
			t.Fatalf("seed tampered reply: %v", err)
		}
		err = rig.coord.DrainRoom(ctx, room)
		if err == nil {
			t.Fatal("DrainRoom unexpectedly acknowledged reply with mismatched tool_summaries")
		}
		if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
			t.Fatalf("DrainRoom err = %v; want changed_idempotency_content", err)
		}
	})

	t.Run("nil_payload_verifies_actor_and_content_hash", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			mutateFrame func(*thread.Frame)
			wantOK      bool
		}{
			{name: "exact_match", mutateFrame: func(*thread.Frame) {}, wantOK: true},
			{name: "wrong_author", mutateFrame: func(f *thread.Frame) { f.Author = "human/bob" }, wantOK: false},
			{name: "wrong_body", mutateFrame: func(f *thread.Frame) { f.Body = "tampered" }, wantOK: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rig := newDeliveryTestRig(t, nil, 0, 0)
				room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}
				orig := thread.Frame{
					ID:     "frm-nil-" + tc.name,
					TS:     rig.clk.Now(),
					Kind:   thread.KindChat,
					Author: "human/alice",
					Body:   "payload cleared before mark delivered",
					Refs:   []string{"git:main"},
					Meta:   map[string]string{"k": "v"},
				}
				if _, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
					Actor:    rig.alice,
					Scope:    rig.scope,
					ThreadID: "thr-1",
					Frame:    orig,
				}); err != nil {
					t.Fatalf("AdmitFrame: %v", err)
				}
				dlv, found, err := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", orig.ID)
				if err != nil || !found {
					t.Fatalf("GetDeliveryByFrame: found=%v err=%v", found, err)
				}
				// Clear staged payload bytes while keeping state='pending'.
				if _, err := rig.mem.Execute(ctx, rig.scope, store.Unit{
					Writes: []store.Write{{
						Table:  store.ThreadDeliveriesTable,
						ID:     dlv.ID,
						Expect: map[string]any{"state": string(turn.DeliveryStatePending)},
						Values: map[string]any{"payload": nil},
					}},
				}); err != nil {
					t.Fatalf("clear payload: %v", err)
				}
				rig.bus.mu.Lock()
				rig.bus.down = false
				rig.bus.mu.Unlock()
				retained := orig.Clone()
				tc.mutateFrame(&retained)
				if _, err := rig.bus.inner.PublishFrame(ctx, room, retained); err != nil {
					t.Fatalf("seed retained frame: %v", err)
				}

				err = rig.coord.DrainRoom(ctx, room)
				if tc.wantOK {
					if err != nil {
						t.Fatalf("DrainRoom(nil payload matching) = %v; want nil", err)
					}
					after, _, _ := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", orig.ID)
					if after.State != turn.DeliveryStateDelivered || after.BrokerSeq != 1 {
						t.Fatalf("after = %+v; want delivered seq=1", after)
					}
				} else {
					if err == nil {
						t.Fatalf("DrainRoom(nil payload %s) unexpectedly succeeded", tc.name)
					}
					if class, _ := fault.ClassOf(err); class != fault.ChangedIdempotencyContent {
						t.Fatalf("DrainRoom err = %v; want changed_idempotency_content", err)
					}
					after, _, _ := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", orig.ID)
					if after.State != turn.DeliveryStatePending {
						t.Fatalf("after = %+v; must remain pending", after)
					}
				}
			})
		}
	})
}

func TestThreadDeliveryCoordinator_TwoCoordinatorsRaceOrderedZeroDuplicatesAndCrashLeaseRecovery(t *testing.T) {
	ctx := context.Background()
	rig := newDeliveryTestRig(t, nil, 100, 100)
	room := thread.Room{Scope: rig.scope, ThreadID: "thr-1"}

	// Second independent coordinator sharing the same store and broker (simulating 2 replicas).
	coord2, err := newThreadDeliveryCoordinator(threadDeliveryConfig{
		Bus:           rig.bus,
		Store:         rig.turnStore,
		Turns:         rig.turnSvc,
		Clock:         rig.clk,
		SweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newThreadDeliveryCoordinator(2): %v", err)
	}
	defer func() { _ = coord2.Close(context.Background()) }()

	const count = 20
	for i := 0; i < count; i++ {
		if _, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
			Actor:    rig.alice,
			Scope:    rig.scope,
			ThreadID: "thr-1",
			Frame: thread.Frame{
				ID:     fmt.Sprintf("frm-race-%02d", i),
				TS:     rig.clk.Now(),
				Kind:   thread.KindChat,
				Author: "human/alice",
				Body:   fmt.Sprintf("message %d", i),
			},
		}); err != nil {
			t.Fatalf("AdmitFrame(%d): %v", i, err)
		}
	}

	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.publishDelay = 500 * time.Microsecond
	rig.bus.mu.Unlock()

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	start := make(chan struct{})
	for _, c := range []*threadDeliveryCoordinator{rig.coord, coord2} {
		wg.Add(1)
		go func(coord *threadDeliveryCoordinator) {
			defer wg.Done()
			<-start
			errs <- coord.DrainRoom(ctx, room)
		}(c)
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent DrainRoom error: %v", err)
		}
	}

	frames, err := rig.bus.inner.ReadFrames(ctx, room, 0, 100)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != count {
		t.Fatalf("frames count = %d; want %d (zero duplicates)", len(frames), count)
	}
	for i, f := range frames {
		wantID := fmt.Sprintf("frm-race-%02d", i)
		if f.ID != wantID || f.Seq != uint64(i+1) {
			t.Fatalf("frame[%d] = (id=%q, seq=%d); want (%q, %d) strict admission order", i, f.ID, f.Seq, wantID, i+1)
		}
	}
	rig.bus.mu.Lock()
	pubCalls := rig.bus.publishCalls
	rig.bus.publishDelay = 0
	rig.bus.mu.Unlock()
	if pubCalls != count {
		t.Fatalf("PublishFrame calls = %d; want %d (cross-replica lease must serialize publishes)", pubCalls, count)
	}

	// Mid-lease crash recovery: Replica 1 acquires DB lease and dies without releasing.
	if _, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    rig.alice,
		Scope:    rig.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:     "frm-lease-crash",
			TS:     rig.clk.Now(),
			Kind:   thread.KindChat,
			Author: "human/alice",
			Body:   "crashed holder",
		},
	}); err != nil {
		t.Fatalf("AdmitFrame(lease crash): %v", err)
	}
	dlv, found, err := rig.turnStore.GetDeliveryByFrame(ctx, rig.scope, "thr-1", "frm-lease-crash")
	if err != nil || !found {
		t.Fatalf("GetDeliveryByFrame(lease crash): found=%v err=%v", found, err)
	}
	if _, acquired, err := rig.turnStore.AcquireDeliveryLease(ctx, rig.scope, dlv.ID, rig.clk.Now(), defaultDeliveryLeaseDuration); err != nil || !acquired {
		t.Fatalf("AcquireDeliveryLease = (acquired=%v, err=%v); want true", acquired, err)
	}
	// Before lease expiry, coord2 MUST respect the active lease and NOT publish.
	if err := coord2.DrainRoom(ctx, room); err != nil {
		t.Fatalf("coord2 DrainRoom while leased: %v", err)
	}
	framesBefore, _ := rig.bus.inner.ReadFrames(ctx, room, 0, 100)
	if len(framesBefore) != count {
		t.Fatalf("frames while leased = %d; want %d (must not steal active lease)", len(framesBefore), count)
	}
	// After lease expiry, coord2 steals the expired lease and recovers cleanly!
	rig.clk.advance(defaultDeliveryLeaseDuration + time.Second)
	if err := coord2.DrainRoom(ctx, room); err != nil {
		t.Fatalf("coord2 DrainRoom after lease expiry: %v", err)
	}
	framesAfter, _ := rig.bus.inner.ReadFrames(ctx, room, 0, 100)
	if len(framesAfter) != count+1 || framesAfter[count].ID != "frm-lease-crash" {
		t.Fatalf("frames after lease expiry = %d (last=%+v); want frm-lease-crash delivered", len(framesAfter), framesAfter[len(framesAfter)-1])
	}
}

func TestThreadDeliveryCoordinator_MissedNotificationSweepAndBeyondFirstPageNoStarvation(t *testing.T) {
	ctx := context.Background()
	scope2 := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-2"}
	rig := newDeliveryTestRig(t, []tenancy.Scope{scope2}, 500, 1000)

	// Add a second thread ("thr-big") in scope1 so scope1 has BOTH a stalled room
	// with 220 pending rows ("thr-1") AND a healthy room with 120 pending rows ("thr-big").
	if _, err := rig.mem.Execute(ctx, rig.scope, store.Unit{
		Writes: []store.Write{{
			Table: "threads", ID: "thr-big", Insert: true,
			Values: map[string]any{
				"content_version": int64(1), "lifecycle_version": int64(1), "state": "open",
				"initiator_id": "alice", "title": "Healthy Big Room", "next_admission_seq": int64(0),
				"plan_revision": int64(0), "last_activity_at": rig.now, "created_at": rig.now,
			},
		}},
	}); err != nil {
		t.Fatalf("seed thr-big: %v", err)
	}

	seedPendingFrames := func(scope tenancy.Scope, threadID id.ThreadID, prefix string, count int) {
		t.Helper()
		writes := make([]store.Write, 0, count+1)
		writes = append(writes, store.Write{
			Table:  "threads",
			ID:     string(threadID),
			Expect: map[string]any{"next_admission_seq": int64(0)},
			Values: map[string]any{"next_admission_seq": int64(count)},
		})
		for i := 0; i < count; i++ {
			fid := fmt.Sprintf("%s-%03d", prefix, i)
			hash := turn.ComputeFrameContentHash(scope, threadID, "alice", thread.KindChat, nil, fmt.Sprintf("body %d", i), nil, nil)
			payload, _ := json.Marshal(thread.Frame{
				ID:     fid,
				TS:     rig.now,
				Kind:   thread.KindChat,
				Author: "human/alice",
				Body:   fmt.Sprintf("body %d", i),
			})
			writes = append(writes, store.Write{
				Table:  store.ThreadDeliveriesTable,
				ID:     "dlv-" + fid,
				Insert: true,
				Values: map[string]any{
					"thread_id":       string(threadID),
					"frame_id":        fid,
					"kind":            string(turn.DeliveryKindInput),
					"actor_id":        "alice",
					"content_sha256":  hash[:],
					"admission_order": int64(i + 1),
					"payload":         payload,
					"state":           string(turn.DeliveryStatePending),
					"attempts":        int64(0),
					"created_at":      rig.now,
				},
			})
		}
		if _, err := rig.mem.Execute(ctx, scope, store.Unit{Writes: writes}); err != nil {
			t.Fatalf("seedPendingFrames(%s/%s): %v", scope.ProjectID, threadID, err)
		}
	}

	// 220 pending in stalled room thr-1 (exceeds old 200-row SweepOnce cap!),
	// 120 pending in healthy room thr-big (exceeds old 100-row DrainRoom cap!),
	// 5 pending in scope2 room thr-1-proj-2 (later scope!).
	// No notifications are ever sent to rig.coord — SweepOnce must discover everything.
	seedPendingFrames(rig.scope, "thr-1", "stalled", 220)
	seedPendingFrames(rig.scope, "thr-big", "big", 120)
	seedPendingFrames(scope2, "thr-1-proj-2", "s2", 5)

	// Also seed 250 active turns (230 fresh + 20 expired at tail) across scopes
	// to prove SweepOnce reaps expired turns beyond the first 200 active rows!
	turnWrites1 := make([]store.Write, 0, 240)
	for i := 0; i < 240; i++ {
		deadline := rig.now.Add(30 * time.Minute)
		if i >= 230 {
			deadline = rig.now.Add(-5 * time.Minute)
		}
		turnWrites1 = append(turnWrites1, store.Write{
			Table: store.TurnsTable, ID: fmt.Sprintf("turn-s1-%03d", i), Insert: true,
			Values: map[string]any{
				"thread_id": "thr-1", "service_id": "coder", "invoked_by": "alice",
				"frame_id": fmt.Sprintf("f-t1-%03d", i), "admission_seq": int64(i + 1),
				"mode": "chat", "session_policy": "reuse", "prompt": "hi", "pinned_context": []byte(`{}`),
				"state": string(turn.StateQueued), "version": int64(1), "attempt": int64(0),
				"deadline": deadline, "input_confirmed": true, "created_at": rig.now, "updated_at": rig.now,
			},
		})
	}
	if _, err := rig.mem.Execute(ctx, rig.scope, store.Unit{Writes: turnWrites1}); err != nil {
		t.Fatalf("seed active turns scope1: %v", err)
	}
	turnWrites2 := make([]store.Write, 0, 10)
	for i := 0; i < 10; i++ {
		turnWrites2 = append(turnWrites2, store.Write{
			Table: store.TurnsTable, ID: fmt.Sprintf("turn-s2-%03d", i), Insert: true,
			Values: map[string]any{
				"thread_id": "thr-1-proj-2", "service_id": "coder-proj-2", "invoked_by": "alice",
				"frame_id": fmt.Sprintf("f-t2-%03d", i), "admission_seq": int64(i + 1),
				"mode": "chat", "session_policy": "reuse", "prompt": "hi", "pinned_context": []byte(`{}`),
				"state": string(turn.StateQueued), "version": int64(1), "attempt": int64(0),
				"deadline": rig.now.Add(-5 * time.Minute), "input_confirmed": true, "created_at": rig.now, "updated_at": rig.now,
			},
		})
	}
	if _, err := rig.mem.Execute(ctx, scope2, store.Unit{Writes: turnWrites2}); err != nil {
		t.Fatalf("seed active turns scope2: %v", err)
	}

	// Bring NATS up everywhere EXCEPT thr-1 (stalled room with 220 pending rows!).
	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.downRooms = map[id.ThreadID]bool{"thr-1": true}
	rig.bus.mu.Unlock()

	rig.coord.SweepOnce(ctx)

	// Healthy room thr-big (>100 pending rows) MUST drain completely in strict order.
	bigFrames, err := rig.bus.inner.ReadFrames(ctx, thread.Room{Scope: rig.scope, ThreadID: "thr-big"}, 0, 200)
	if err != nil || len(bigFrames) != 120 {
		t.Fatalf("thr-big frames = (%d, %v); want 120", len(bigFrames), err)
	}
	for i, f := range bigFrames {
		if want := fmt.Sprintf("big-%03d", i); f.ID != want {
			t.Fatalf("thr-big frame[%d] = %q; want %q", i, f.ID, want)
		}
	}

	// Later scope2 room MUST NOT be starved by scope1's 220 stalled rows.
	s2Frames, err := rig.bus.inner.ReadFrames(ctx, thread.Room{Scope: scope2, ThreadID: "thr-1-proj-2"}, 0, 100)
	if err != nil || len(s2Frames) != 5 {
		t.Fatalf("scope2 frames = (%d, %v); want 5", len(s2Frames), err)
	}

	// All 20 expired turns beyond index 200 MUST have been reaped.
	for i := 230; i < 240; i++ {
		tr, err := rig.turnSvc.Read(ctx, rig.scope, turn.TurnID(fmt.Sprintf("turn-s1-%03d", i)))
		if err != nil || tr.State != turn.StateExpired {
			t.Fatalf("scope1 tail turn %d = (%s, %v); want expired", i, tr.State, err)
		}
	}
	for i := 0; i < 10; i++ {
		tr, err := rig.turnSvc.Read(ctx, scope2, turn.TurnID(fmt.Sprintf("turn-s2-%03d", i)))
		if err != nil || tr.State != turn.StateExpired {
			t.Fatalf("scope2 tail turn %d = (%s, %v); want expired", i, tr.State, err)
		}
	}

	// Unblock thr-1 -> next SweepOnce drains all 220 frames in strict order!
	rig.bus.mu.Lock()
	rig.bus.downRooms = nil
	rig.bus.mu.Unlock()
	rig.coord.SweepOnce(ctx)

	stalledFrames, err := rig.bus.inner.ReadFrames(ctx, thread.Room{Scope: rig.scope, ThreadID: "thr-1"}, 0, 300)
	if err != nil || len(stalledFrames) != 220 {
		t.Fatalf("recovered thr-1 frames = (%d, %v); want 220", len(stalledFrames), err)
	}
	for i, f := range stalledFrames {
		if want := fmt.Sprintf("stalled-%03d", i); f.ID != want {
			t.Fatalf("thr-1 frame[%d] = %q; want %q", i, f.ID, want)
		}
	}
}

func TestThreadDeliveryCoordinator_PipelineOperationsRemainIndependentOfNATS(t *testing.T) {
	ctx := context.Background()
	rig := newDeliveryTestRig(t, nil, 0, 0)

	// NATS is completely down throughout.
	rig.bus.mu.Lock()
	rig.bus.down = true
	rig.bus.mu.Unlock()

	// 1. Pipeline and thread persistence operations succeed with NATS down.
	var yamlDigest [32]byte
	if _, err := rig.mem.Execute(ctx, rig.scope, store.Unit{
		Writes: []store.Write{{
			Table: "pipelines", ID: "pipe-1", Insert: true,
			Values: map[string]any{
				"name": "ci", "yaml": []byte("actions: []"), "yaml_sha256": yamlDigest[:],
				"push_triggers": []byte("[]"), "version": int64(1), "created_at": rig.now,
			},
		}},
	}); err != nil {
		t.Fatalf("pipeline store write while NATS down: %v", err)
	}
	pipeAdapter, err := work.NewPipelines(rig.mem, rig.mem, func() (pipeline.PipelineID, error) {
		return "pipe-gen", nil
	})
	if err != nil {
		t.Fatalf("work.NewPipelines: %v", err)
	}
	gotPipe, err := pipeAdapter.Get(ctx, rig.scope, "pipe-1")
	if err != nil || gotPipe.ID != "pipe-1" || gotPipe.Name != "ci" {
		t.Fatalf("pipeline read while NATS down = (%+v, %v)", gotPipe, err)
	}
	taskAdapter, err := work.NewTask(rig.mem, rig.mem)
	if err != nil {
		t.Fatalf("work.NewTask: %v", err)
	}
	thr, err := taskAdapter.Get(ctx, rig.scope, "thr-1")
	if err != nil || thr.ID != "thr-1" {
		t.Fatalf("thread read while NATS down = (%+v, %v)", thr, err)
	}

	// 2. Chat frame admission and turn deadline reaping succeed while NATS is down.
	admitted, err := rig.turnSvc.AdmitFrame(ctx, turn.AdmitFrameCommand{
		Actor:    rig.alice,
		Scope:    rig.scope,
		ThreadID: "thr-1",
		Frame: thread.Frame{
			ID:       "frm-outage-1",
			TS:       rig.clk.Now(),
			Kind:     thread.KindChat,
			Author:   "human/alice",
			Mentions: []string{"service/coder"},
			Body:     "Queued during NATS outage",
		},
	})
	if err != nil {
		t.Fatalf("AdmitFrame while NATS down: %v", err)
	}
	rig.clk.advance(turn.DefaultTurnDeadline + time.Minute)
	rig.coord.SweepOnce(ctx)
	expired, err := rig.turnSvc.Read(ctx, rig.scope, turn.TurnID(admitted.Turns[0].TurnID))
	if err != nil || expired.State != turn.StateExpired {
		t.Fatalf("turn after SweepOnce with NATS down = (%+v, %v); want expired without needing NATS", expired, err)
	}

	// 3. When NATS recovers, SweepOnce delivers the pending frame cleanly.
	rig.bus.mu.Lock()
	rig.bus.down = false
	rig.bus.mu.Unlock()
	rig.coord.SweepOnce(ctx)
	frames, err := rig.bus.inner.ReadFrames(ctx, thread.Room{Scope: rig.scope, ThreadID: "thr-1"}, 0, 10)
	if err != nil || len(frames) != 1 || frames[0].ID != "frm-outage-1" {
		t.Fatalf("frames after NATS recovery = (%+v, %v); want frm-outage-1", frames, err)
	}
}
