package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	transportops "github.com/optimiware/kodema/internal/transport/ops"
)

type fakeThreadPrincipalResolver struct {
	mu     sync.RWMutex
	tokens map[string]identity.Principal
}

func (r *fakeThreadPrincipalResolver) Resolve(_ context.Context, credential string) (identity.Principal, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.tokens[credential]
	if !ok {
		return identity.Principal{}, fault.New(fault.Unauthenticated, "invalid credential")
	}
	return p, nil
}

func (r *fakeThreadPrincipalResolver) set(token string, p identity.Principal) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokens[token] = p
}

func (r *fakeThreadPrincipalResolver) revoke(token string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.tokens, token)
}

type fakeThreadScopeResolver struct {
	projects map[string]tenancy.Scope
}

func (r *fakeThreadScopeResolver) Resolve(_ context.Context, principal identity.Principal, call transportops.Call) (transportops.Resolution, error) {
	projectID := call.Params["project"]
	scope, ok := r.projects[projectID]
	if !ok || !principal.Scope.Contains(scope) {
		return transportops.Resolution{}, fault.New(fault.NotFound, "project is not visible")
	}
	return transportops.Resolution{Scope: scope}, nil
}

type fakeThreadAuthorityReader struct {
	mu      sync.RWMutex
	roles   map[id.PrincipalID][]tenancy.Role
	enabled map[id.PrincipalID]bool
	service map[id.PrincipalID]bool
}

func (r *fakeThreadAuthorityReader) Read(_ context.Context, reads []authorize.AuthorityRead) ([]authorize.AuthorityFact, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	facts := make([]authorize.AuthorityFact, len(reads))
	for i, read := range reads {
		fact := authorize.AuthorityFact{
			Check:       read.Check,
			Scope:       read.Scope,
			PrincipalID: read.PrincipalID,
			TargetID:    read.TargetID,
		}
		if r.enabled[read.PrincipalID] {
			isSvc := r.service[read.PrincipalID]
			fact.Allowed = read.Required.AllowsRoles(isSvc, r.roles[read.PrincipalID])
		}
		facts[i] = fact
	}
	return facts, nil
}

func (r *fakeThreadAuthorityReader) setPrincipal(pid id.PrincipalID, isService, enabled bool, roles ...tenancy.Role) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.service[pid] = isService
	r.enabled[pid] = enabled
	r.roles[pid] = roles
}

type fakeThreadTaskReader struct {
	mu    sync.RWMutex
	tasks map[thread.Room]thread.Thread
}

func (r *fakeThreadTaskReader) Get(_ context.Context, scope tenancy.Scope, threadID id.ThreadID) (thread.Thread, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.tasks[thread.Room{Scope: scope, ThreadID: threadID}]
	if !ok {
		return thread.Thread{}, fault.New(fault.NotFound, "task not found")
	}
	return t, nil
}

func (r *fakeThreadTaskReader) put(t thread.Thread) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[thread.Room{Scope: t.Scope, ThreadID: t.ID}] = t
}

type fakeThreadExecutionReader struct {
	mu    sync.RWMutex
	execs map[id.ExecutionID]threadExecutionInfo
}

func (r *fakeThreadExecutionReader) ReadExecutionInfo(_ context.Context, execID id.ExecutionID) (threadExecutionInfo, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	info, ok := r.execs[execID]
	if !ok {
		return threadExecutionInfo{}, fault.New(fault.NotFound, "execution not found")
	}
	return info, nil
}

func (r *fakeThreadExecutionReader) set(info threadExecutionInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.execs[info.ID] = info
}

type fakeThreadKVStore struct {
	mu      sync.RWMutex
	objects map[string]kv.Object
}

func newFakeThreadKVStore() *fakeThreadKVStore {
	return &fakeThreadKVStore{objects: make(map[string]kv.Object)}
}

func (s *fakeThreadKVStore) Put(_ context.Context, record kv.PutRecord) (kv.Metadata, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mapKey := string(record.Metadata.Scope.TenantID) + "/" + string(record.Metadata.Scope.ProjectID) + "/" + string(record.Metadata.Key)
	if existing, ok := s.objects[mapKey]; ok {
		return existing.Metadata, true, nil
	}
	cp := append([]byte(nil), record.Data...)
	s.objects[mapKey] = kv.Object{Metadata: record.Metadata, Data: cp}
	return record.Metadata, false, nil
}

func (s *fakeThreadKVStore) Get(_ context.Context, scope tenancy.Scope, key kv.Key) (kv.Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	mapKey := string(scope.TenantID) + "/" + string(scope.ProjectID) + "/" + string(key)
	obj, ok := s.objects[mapKey]
	if !ok {
		return kv.Object{}, fault.New(fault.NotFound, "kv object not found")
	}
	return kv.Object{Metadata: obj.Metadata, Data: append([]byte(nil), obj.Data...)}, nil
}

type fakeThreadIDSource struct {
	mu   sync.Mutex
	next int
}

func (s *fakeThreadIDSource) NewEventID() (id.EventID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next++
	return id.EventID(fmt.Sprintf("ev-%d", s.next)), nil
}

type threadHTTPFixture struct {
	clock      *threadTestClock
	bus        *inMemoryThreadBus
	principals *fakeThreadPrincipalResolver
	scopes     *fakeThreadScopeResolver
	authority  *fakeThreadAuthorityReader
	tasks      *fakeThreadTaskReader
	executions *fakeThreadExecutionReader
	kvStore    *fakeThreadKVStore
	handler    *threadRoomHandler
	scopeA     tenancy.Scope
	scopeB     tenancy.Scope
}

func newThreadHTTPFixture(t *testing.T, keepalive time.Duration) *threadHTTPFixture {
	t.Helper()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	bus := newInMemoryThreadBus(clock)
	scopeA := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-a"}
	scopeB := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-b"}

	principals := &fakeThreadPrincipalResolver{tokens: map[string]identity.Principal{}}
	authority := &fakeThreadAuthorityReader{
		roles:   map[id.PrincipalID][]tenancy.Role{},
		enabled: map[id.PrincipalID]bool{},
		service: map[id.PrincipalID]bool{},
	}

	// Engineer in proj-a
	principals.set("tok-eng", identity.Principal{
		ID: "human-eng", Kind: identity.KindHuman, Scope: scopeA,
		Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1,
	})
	authority.setPrincipal("human-eng", false, true, tenancy.RoleEngineer)

	// Viewer in proj-a
	principals.set("tok-viewer", identity.Principal{
		ID: "human-viewer", Kind: identity.KindHuman, Scope: scopeA,
		Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 1,
	})
	authority.setPrincipal("human-viewer", false, true, tenancy.RoleViewer)

	// Enabled service in proj-a
	principals.set("tok-svc", identity.Principal{
		ID: "svc-bot", Kind: identity.KindService, Scope: scopeA,
		Enabled: true, Version: 1,
	})
	authority.setPrincipal("svc-bot", true, true)

	// Disabled service in proj-a
	principals.set("tok-svc-disabled", identity.Principal{
		ID: "svc-disabled", Kind: identity.KindService, Scope: scopeA,
		Enabled: true, Version: 1,
	})
	authority.setPrincipal("svc-disabled", true, false)

	// Active execution bound to task-1 in proj-a
	principals.set("tok-exec-1", identity.Principal{
		ID: "exec-p-1", Kind: identity.KindExecution, Scope: scopeA,
		Enabled: true, Version: 1, ExecutionID: "exec-1",
	})
	// Execution bound to task-other in proj-a
	principals.set("tok-exec-other", identity.Principal{
		ID: "exec-p-other", Kind: identity.KindExecution, Scope: scopeA,
		Enabled: true, Version: 1, ExecutionID: "exec-other",
	})
	// Terminal execution bound to task-1 in proj-a
	principals.set("tok-exec-done", identity.Principal{
		ID: "exec-p-done", Kind: identity.KindExecution, Scope: scopeA,
		Enabled: true, Version: 1, ExecutionID: "exec-done",
	})

	scopes := &fakeThreadScopeResolver{
		projects: map[string]tenancy.Scope{
			"proj-a": scopeA,
			"proj-b": scopeB,
		},
	}

	tasks := &fakeThreadTaskReader{tasks: map[thread.Room]thread.Thread{}}
	tasks.put(thread.Thread{
		ID: "task-1", Scope: scopeA, Title: "Active task", State: thread.StateOpen, ContentVersion: 1, LifecycleVersion: 1,
	})
	tasks.put(thread.Thread{
		ID: "task-settled", Scope: scopeA, Title: "Settled task", State: thread.StateDone, ContentVersion: 2, LifecycleVersion: 2,
	})
	tasks.put(thread.Thread{
		ID: "task-b", Scope: scopeB, Title: "Foreign task", State: thread.StateOpen, ContentVersion: 1, LifecycleVersion: 1,
	})

	executions := &fakeThreadExecutionReader{execs: map[id.ExecutionID]threadExecutionInfo{}}
	executions.set(threadExecutionInfo{ID: "exec-1", Scope: scopeA, ThreadID: "task-1", State: engine.ExecutionRunning})
	executions.set(threadExecutionInfo{ID: "exec-other", Scope: scopeA, ThreadID: "task-other", State: engine.ExecutionRunning})
	executions.set(threadExecutionInfo{ID: "exec-done", Scope: scopeA, ThreadID: "task-1", State: engine.ExecutionSucceeded})

	kvStore := newFakeThreadKVStore()
	handler, err := newThreadRoomHandler(threadRoomConfig{
		Principals:        principals,
		Scopes:            scopes,
		Authority:         authority,
		Tasks:             tasks,
		Executions:        executions,
		KV:                kvStore,
		Bus:               bus,
		Clock:             clock,
		IDs:               &fakeThreadIDSource{},
		KeepaliveInterval: keepalive,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler: %v", err)
	}

	t.Cleanup(func() {
		_ = handler.Close(context.Background())
		_ = bus.Close(context.Background())
	})

	return &threadHTTPFixture{
		clock:      clock,
		bus:        bus,
		principals: principals,
		scopes:     scopes,
		authority:  authority,
		tasks:      tasks,
		executions: executions,
		kvStore:    kvStore,
		handler:    handler,
		scopeA:     scopeA,
		scopeB:     scopeB,
	}
}

func TestThreadHTTP_AuthAndAuthorizationInvariants(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)

	post := func(token, project, threadID, query, body string) *httptest.ResponseRecorder {
		url := "/api/v1/projects/" + project + "/threads/" + threadID + "/frames" + query
		req := httptest.NewRequest(http.MethodPost, url, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		f.handler.ServeThreadPublish(rec, req, project, threadID)
		return rec
	}
	getStream := func(token, project, threadID, query string) *httptest.ResponseRecorder {
		url := "/api/v1/projects/" + project + "/threads/" + threadID + "/stream" + query
		req := httptest.NewRequest(http.MethodGet, url, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		f.handler.ServeThreadStream(rec, req, project, threadID)
		return rec
	}

	// 401 Unauthenticated when credential missing or invalid.
	if rec := post("", "proj-a", "task-1", "", `{"kind":"chat","body":"hi"}`); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing auth POST status = %d; want 401", rec.Code)
	}
	if rec := getStream("bad-token", "proj-a", "task-1", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad auth GET status = %d; want 401", rec.Code)
	}

	// 404 Foreign scope hiding BEFORE existence probes (human, service, execution).
	if rec := post("tok-eng", "proj-b", "task-b", "", `{"kind":"chat","body":"hi"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("human foreign project POST status = %d; want 404", rec.Code)
	}
	if rec := post("tok-exec-1", "proj-b", "task-b", "", `{"kind":"agent","body":"hi"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("exec foreign project POST status = %d; want 404", rec.Code)
	}
	if rec := getStream("tok-exec-1", "proj-b", "task-b", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("exec foreign project GET status = %d; want 404", rec.Code)
	}

	// 403 Read-only viewer refused on durable AND ephemeral POST.
	if rec := post("tok-viewer", "proj-a", "task-1", "", `{"kind":"chat","body":"hi"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer durable POST status = %d; want 403", rec.Code)
	}
	if rec := post("tok-viewer", "proj-a", "task-1", "?ephemeral=true", `{"kind":"presence","body":"typing"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("viewer ephemeral POST status = %d; want 403", rec.Code)
	}

	// 403 Disabled service refused on POST and GET.
	if rec := post("tok-svc-disabled", "proj-a", "task-1", "", `{"kind":"chat","body":"hi"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("disabled service POST status = %d; want 403", rec.Code)
	}
	if rec := getStream("tok-svc-disabled", "proj-a", "task-1", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("disabled service GET status = %d; want 403", rec.Code)
	}

	// 403 Unbound execution and terminal execution refused on POST and GET.
	if rec := post("tok-exec-other", "proj-a", "task-1", "", `{"kind":"agent","body":"hi"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("unbound exec POST status = %d; want 403", rec.Code)
	}
	if rec := getStream("tok-exec-other", "proj-a", "task-1", ""); rec.Code != http.StatusForbidden {
		t.Fatalf("unbound exec GET status = %d; want 403", rec.Code)
	}
	if rec := post("tok-exec-done", "proj-a", "task-1", "", `{"kind":"agent","body":"hi"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("terminal exec POST status = %d; want 403", rec.Code)
	}

	// 404 Missing task.
	if rec := post("tok-eng", "proj-a", "task-missing", "", `{"kind":"chat","body":"hi"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("missing task POST status = %d; want 404", rec.Code)
	}

	// 409 Conflict on settled task POST.
	if rec := post("tok-eng", "proj-a", "task-settled", "", `{"kind":"chat","body":"late"}`); rec.Code != http.StatusConflict {
		t.Fatalf("settled task POST status = %d; want 409 (%s)", rec.Code, rec.Body.String())
	}

	// 400 Reject unknown fields (such as client-supplied author or ts).
	if rec := post("tok-eng", "proj-a", "task-1", "", `{"kind":"chat","author":"human/spoof","body":"hi"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("spoofed author field POST status = %d; want 400", rec.Code)
	}

	// 200 Valid publishes from engineer, service, and bound execution stamp authoritative author & ts.
	recEng := post("tok-eng", "proj-a", "task-1", "", `{"kind":"chat","body":"hello from eng"}`)
	if recEng.Code != http.StatusOK {
		t.Fatalf("eng POST status = %d; body=%s", recEng.Code, recEng.Body.String())
	}
	var pubRes api.ThreadPublishResult
	if err := json.Unmarshal(recEng.Body.Bytes(), &pubRes); err != nil {
		t.Fatalf("decode publish result: %v", err)
	}
	if !strings.HasPrefix(pubRes.ID, "frm_") || pubRes.Seq != 1 || !pubRes.TS.Equal(f.clock.Now()) {
		t.Fatalf("pubRes = %+v; want frm_* seq=1 ts=%s", pubRes, f.clock.Now())
	}

	recSvc := post("tok-svc", "proj-a", "task-1", "", `{"id":"svc-msg-1","kind":"ci","body":"build ok"}`)
	if recSvc.Code != http.StatusOK {
		t.Fatalf("svc POST status = %d; body=%s", recSvc.Code, recSvc.Body.String())
	}
	recExec := post("tok-exec-1", "proj-a", "task-1", "", `{"kind":"agent","body":"working on it"}`)
	if recExec.Code != http.StatusOK {
		t.Fatalf("exec POST status = %d; body=%s", recExec.Code, recExec.Body.String())
	}

	frames, err := f.bus.ReadFrames(context.Background(), thread.Room{Scope: f.scopeA, ThreadID: "task-1"}, 0, 0)
	if err != nil {
		t.Fatalf("ReadFrames: %v", err)
	}
	if len(frames) != 3 {
		t.Fatalf("frames len = %d; want 3", len(frames))
	}
	if frames[0].Author != "human/human-eng" || frames[1].Author != "service/svc-bot" || frames[2].Author != "execution/exec-1" {
		t.Fatalf("authors = [%q, %q, %q]", frames[0].Author, frames[1].Author, frames[2].Author)
	}

	// Ephemeral publish returns 200 with TS only and does NOT persist in durable frames.
	recEph := post("tok-exec-1", "proj-a", "task-1", "?ephemeral=true", `{"kind":"delta","body":"tok"}`)
	if recEph.Code != http.StatusOK {
		t.Fatalf("ephemeral POST status = %d; body=%s", recEph.Code, recEph.Body.String())
	}
	var ephRes api.ThreadPublishResult
	if err := json.Unmarshal(recEph.Body.Bytes(), &ephRes); err != nil {
		t.Fatalf("decode ephemeral result: %v", err)
	}
	if ephRes.ID != "" || ephRes.Seq != 0 || !ephRes.TS.Equal(f.clock.Now()) {
		t.Fatalf("ephRes = %+v; want empty ID/Seq and ts=%s", ephRes, f.clock.Now())
	}
	framesAfterEph, _ := f.bus.ReadFrames(context.Background(), thread.Room{Scope: f.scopeA, ThreadID: "task-1"}, 0, 0)
	if len(framesAfterEph) != 3 {
		t.Fatalf("ephemeral publish leaked into durable frames: len = %d", len(framesAfterEph))
	}
}

func TestThreadHTTP_SettledStreamServesKVArchiveAndFallbacks(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)
	ctx := context.Background()

	// Create two archive frames and persist as NDJSON in KV.
	frame1 := api.ThreadFrame{ID: "f-1", Seq: 1, TS: f.clock.Now(), Kind: api.ThreadKindChat, Author: "human/alice", Body: "first"}
	frame2 := api.ThreadFrame{ID: "f-2", Seq: 2, TS: f.clock.Now(), Kind: api.ThreadKindAgent, Author: "execution/exec-1", Body: "second"}
	var ndjson bytes.Buffer
	b1, _ := json.Marshal(frame1)
	b2, _ := json.Marshal(frame2)
	ndjson.Write(b1)
	ndjson.WriteByte('\n')
	ndjson.Write(b2)
	ndjson.WriteByte('\n')

	key := kv.KeyFor(ndjson.Bytes())
	rowID, err := kv.RowID(f.scopeA, key)
	if err != nil {
		t.Fatalf("kv.RowID: %v", err)
	}
	if _, _, err := f.kvStore.Put(ctx, kv.PutRecord{
		RowID: rowID,
		Metadata: kv.Metadata{
			Key:         key,
			Scope:       f.scopeA,
			ContentType: "application/x-ndjson",
			SizeBytes:   int64(ndjson.Len()),
			CreatedBy:   "system",
			CreatedAt:   f.clock.Now(),
		},
		Data: ndjson.Bytes(),
	}); err != nil {
		t.Fatalf("kv.Put: %v", err)
	}
	archiveRef, err := thread.ArchiveRef(key)
	if err != nil {
		t.Fatalf("thread.ArchiveRef: %v", err)
	}
	f.tasks.put(thread.Thread{
		ID: "task-settled", Scope: f.scopeA, Title: "Settled", State: thread.StateDone,
		ThreadArchiveRefs: []thread.ThreadArchiveStage{{LifecycleVersion: 1, Refs: []string{archiveRef}}}, LifecycleVersion: 1,
	})

	// Read-only viewer can stream settled task with Last-Event-ID=1 (receives seq 2, caught_up, settled).
	req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-settled/stream?after_seq=0", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	req.Header.Set("Last-Event-ID", "1")
	rec := httptest.NewRecorder()
	f.handler.ServeThreadStream(rec, req, "proj-a", "task-settled")
	if rec.Code != http.StatusOK {
		t.Fatalf("settled stream status = %d; body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, api.EventStreamMediaType) {
		t.Fatalf("Content-Type = %q; want %s", ct, api.EventStreamMediaType)
	}

	events, _ := readSSEFrames(t, rec.Body, 0, 2*time.Second)
	if len(events) != 3 {
		t.Fatalf("settled SSE events = %+v; want 3 (frame2, caught_up, settled)", events)
	}
	if events[0].Event != api.ThreadSSEEventFrame || events[0].ID != "2" {
		t.Fatalf("events[0] = %+v; want frame id=2", events[0])
	}
	if events[1].Event != api.ThreadSSEEventCaughtUp {
		t.Fatalf("events[1] = %+v; want caught_up", events[1])
	}
	if events[2].Event != api.ThreadSSEEventSettled {
		t.Fatalf("events[2] = %+v; want settled", events[2])
	}
	var settled api.ThreadSettledEvent
	if err := json.Unmarshal([]byte(events[2].Data), &settled); err != nil {
		t.Fatalf("decode settled event: %v", err)
	}
	if settled.State != "done" || settled.ArchiveRef != archiveRef || settled.LastSeq != 2 {
		t.Fatalf("settled = %+v; want state=done archiveRef=%q lastSeq=2", settled, archiveRef)
	}

	// Fallback to synthesized thread.Messages when no KV archive and no bus frames exist.
	f.tasks.put(thread.Thread{
		ID: "task-fallback", Scope: f.scopeA, Title: "Fallback", State: thread.StateCancelled,
		Messages: []thread.Message{{Author: "human-eng", At: f.clock.Now(), Body: "legacy message"}},
	})
	reqFB := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-fallback/stream", nil)
	reqFB.Header.Set("Authorization", "Bearer tok-viewer")
	recFB := httptest.NewRecorder()
	f.handler.ServeThreadStream(recFB, reqFB, "proj-a", "task-fallback")
	if recFB.Code != http.StatusOK {
		t.Fatalf("fallback settled stream status = %d", recFB.Code)
	}
	fbEvents, _ := readSSEFrames(t, recFB.Body, 0, 2*time.Second)
	if len(fbEvents) != 3 || fbEvents[0].Event != api.ThreadSSEEventFrame || fbEvents[2].Event != api.ThreadSSEEventSettled {
		t.Fatalf("fallback events = %+v; want 3 (synthesized frame, caught_up, settled)", fbEvents)
	}
}

func TestThreadHTTP_ActiveStreamLiveSettlementInvalidationAndKeepaliveRevocation(t *testing.T) {
	f := newThreadHTTPFixture(t, 40*time.Millisecond)
	ctx := context.Background()
	room := thread.Room{Scope: f.scopeA, ThreadID: "task-1"}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path); ok {
			f.handler.ServeThreadStream(w, r, projectID, threadID)
			return
		}
		if projectID, threadID, ok := api.ParseThreadFramesPath(r.URL.Path); ok {
			f.handler.ServeThreadPublish(w, r, projectID, threadID)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	// 1. Live stream receives replay, caught_up, live delta, and closes cleanly on settled decision frame.
	if _, err := f.bus.PublishFrame(ctx, room, thread.Frame{
		ID: "pre-1", TS: f.clock.Now(), Kind: thread.KindChat, Author: "human/human-eng", Body: "before connect",
	}); err != nil {
		t.Fatalf("PublishFrame pre-1: %v", err)
	}

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream?live=true", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	defer resp.Body.Close()

	// Publish live delta and then final settled decision frame.
	go func() {
		time.Sleep(25 * time.Millisecond)
		_ = f.bus.PublishLive(ctx, room, thread.LiveFrame{
			TS: f.clock.Now(), Kind: thread.LiveKindDelta, Author: "execution/exec-1", Body: "streaming...",
		})
		f.tasks.put(thread.Thread{ID: "task-1", Scope: f.scopeA, State: thread.StateDone, LifecycleVersion: 2})
		_, _ = f.bus.PublishFrame(ctx, room, thread.Frame{
			ID:     settledDecisionFrameID("task-1", 1),
			TS:     f.clock.Now(),
			Kind:   thread.KindDecision,
			Author: thread.SystemAuthor,
			Body:   "archived",
			Meta: map[string]string{
				"verdict":                "settled",
				"state":                  "done",
				threadSystemEventMetaKey: threadSystemEventSettled,
			},
		})
	}()

	events, _ := readSSEFrames(t, resp.Body, 0, 3*time.Second)
	var gotKinds []string
	for _, ev := range events {
		gotKinds = append(gotKinds, ev.Event)
	}
	if len(events) < 4 || events[0].Event != "frame" || events[1].Event != "caught_up" || events[len(events)-1].Event != "settled" {
		t.Fatalf("live->settled SSE sequence = %v; want [frame, caught_up, ..., settled]", gotKinds)
	}

	// 2. Fail-closed invalidation terminates open SSE stream immediately.
	reqInv, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream?after_seq=10", nil)
	reqInv.Header.Set("Authorization", "Bearer tok-viewer")
	respInv, err := http.DefaultClient.Do(reqInv)
	if err != nil {
		t.Fatalf("GET stream inv: %v", err)
	}
	defer respInv.Body.Close()

	scanner := bufio.NewScanner(respInv.Body)
	// Wait until caught_up arrives so we know the subscription is registered.
	caughtUp := false
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), "event: caught_up") {
			caughtUp = true
			break
		}
	}
	if !caughtUp {
		t.Fatal("did not observe caught_up on invalidation test stream")
	}
	f.bus.NotifyInvalidation(f.scopeA)
	// Connection must close promptly without delivering subsequent frames.
	closedCh := make(chan struct{})
	go func() {
		for scanner.Scan() {
		}
		close(closedCh)
	}()
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE stream did not fail closed on NotifyInvalidation")
	}

	// 3. Keepalive revalidation terminates SSE stream when credential is revoked.
	reqRev, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream?after_seq=10", nil)
	reqRev.Header.Set("Authorization", "Bearer tok-viewer")
	respRev, err := http.DefaultClient.Do(reqRev)
	if err != nil {
		t.Fatalf("GET stream rev: %v", err)
	}
	defer respRev.Body.Close()

	revScanner := bufio.NewScanner(respRev.Body)
	for revScanner.Scan() {
		if strings.Contains(revScanner.Text(), "event: caught_up") {
			break
		}
	}
	f.principals.revoke("tok-viewer")
	revClosed := make(chan struct{})
	go func() {
		for revScanner.Scan() {
		}
		close(revClosed)
	}()
	select {
	case <-revClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE stream did not close on keepalive revalidation after token revocation")
	}
}

func TestThreadHTTP_RejectsForgedSettledDecisionFrames(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)
	ctx := context.Background()
	room := thread.Room{Scope: f.scopeA, ThreadID: "task-1"}

	post := func(query, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/projects/proj-a/threads/task-1/frames"+query, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-eng")
		rec := httptest.NewRecorder()
		f.handler.ServeThreadPublish(rec, req, "proj-a", "task-1")
		return rec
	}

	// 1. Client POST carrying verdict=settled on decision or reserved system_event meta is rejected (400).
	if rec := post("", `{"kind":"decision","body":"fake settle","meta":{"verdict":"settled","state":"done"}}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("forged decision verdict=settled status = %d; want 400 (%s)", rec.Code, rec.Body.String())
	}
	if rec := post("", `{"kind":"chat","body":"fake sys","meta":{"system_event":"thread.settled"}}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("forged meta system_event status = %d; want 400 (%s)", rec.Code, rec.Body.String())
	}
	if rec := post("?ephemeral=true", `{"kind":"presence","body":"fake","meta":{"system_event":"thread.settled"}}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("forged ephemeral meta system_event status = %d; want 400 (%s)", rec.Code, rec.Body.String())
	}
	// Legitimate non-settled decision from a human is still allowed.
	if rec := post("", `{"kind":"decision","body":"looks good","meta":{"verdict":"pass"}}`); rec.Code != http.StatusOK {
		t.Fatalf("legitimate human decision status = %d; want 200 (%s)", rec.Code, rec.Body.String())
	}

	// 2. Even if forged frames exist directly on the bus, ServeThreadStream MUST NOT
	// emit event: settled or close the stream until a genuine system settled frame arrives.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		f.handler.ServeThreadStream(w, r, projectID, threadID)
	}))
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream?after_seq=1", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET stream: %v", err)
	}
	defer resp.Body.Close()

	go func() {
		time.Sleep(20 * time.Millisecond)
		// Forged non-system decision frame WITH verdict=settled AND system_event=thread.settled.
		_, _ = f.bus.PublishFrame(ctx, room, thread.Frame{
			ID:     "forged-human-settled",
			TS:     f.clock.Now(),
			Kind:   thread.KindDecision,
			Author: "human/human-eng",
			Body:   "forged",
			Meta: map[string]string{
				"verdict":                "settled",
				"state":                  "done",
				threadSystemEventMetaKey: threadSystemEventSettled,
			},
		})
		// System request.resolved decision frame with verdict=settled WITHOUT system_event=thread.settled.
		_, _ = f.bus.PublishFrame(ctx, room, thread.Frame{
			ID:     "evt-req-resolved",
			TS:     f.clock.Now(),
			Kind:   thread.KindDecision,
			Author: thread.SystemAuthor,
			Body:   "request resolved: settled",
			Meta: map[string]string{
				"event":   "request.resolved",
				"verdict": "settled",
			},
		})
		// Follow-up normal frame that MUST still be delivered on the open stream.
		_, _ = f.bus.PublishFrame(ctx, room, thread.Frame{
			ID:     "still-open",
			TS:     f.clock.Now(),
			Kind:   thread.KindChat,
			Author: "human/human-eng",
			Body:   "stream survived forged frames",
		})
		// Finally, genuine system settled frame closes the stream.
		f.tasks.put(thread.Thread{ID: "task-1", Scope: f.scopeA, State: thread.StateDone, LifecycleVersion: 2})
		_, _ = f.bus.PublishFrame(ctx, room, thread.Frame{
			ID:     settledDecisionFrameID("task-1", 1),
			TS:     f.clock.Now(),
			Kind:   thread.KindDecision,
			Author: thread.SystemAuthor,
			Body:   "real settle",
			Meta: map[string]string{
				"verdict":                "settled",
				"state":                  "done",
				threadSystemEventMetaKey: threadSystemEventSettled,
			},
		})
	}()

	events, _ := readSSEFrames(t, resp.Body, 0, 3*time.Second)
	var (
		sawStillOpen bool
		settledCount int
	)
	for _, ev := range events {
		switch ev.Event {
		case api.ThreadSSEEventFrame:
			var frame api.ThreadFrame
			if err := json.Unmarshal([]byte(ev.Data), &frame); err == nil && frame.ID == "still-open" {
				sawStillOpen = true
				if settledCount > 0 {
					t.Fatalf("saw settled before still-open frame: %+v", events)
				}
			}
		case api.ThreadSSEEventSettled:
			settledCount++
		}
	}
	if !sawStillOpen || settledCount != 1 {
		t.Fatalf("sawStillOpen=%v settledCount=%d events=%+v; want still-open before single genuine settled", sawStillOpen, settledCount, events)
	}
}

func threadArchiveMessageID(scope tenancy.Scope, threadID id.ThreadID, lifecycleVersion uint64) string {
	return fmt.Sprintf("%s%d", threadArchiveMessageIDPrefix(scope, threadID), lifecycleVersion)
}

func TestThreadHTTP_SettledStreamIgnoresForgedArchiveRowsAndValidatesNDJSON(t *testing.T) {
	ctx := context.Background()
	clock := newThreadTestClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	mem := memory.NewWithClock(clock.Now)
	kvBackend, err := kv.NewStoreBackend(mem)
	if err != nil {
		t.Fatalf("kv.NewStoreBackend: %v", err)
	}
	bus := newInMemoryThreadBus(clock)
	defer func() { _ = bus.Close(ctx) }()

	scope := tenancy.Scope{TenantID: "tenant-1", ProjectID: "proj-a"}
	threadID := id.ThreadID("task-archive-sec")
	seedTaskInMemoryStore(t, mem, scope, threadID, thread.StateDone, clock.Now()) // lifecycle_version = 2
	// Advance lifecycle_version to 4 to test multi-stage replay (stage v2 + stage v4).
	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  "threads",
			ID:     string(threadID),
			Expect: map[string]any{"lifecycle_version": int64(2)},
			Values: map[string]any{"lifecycle_version": int64(4)},
		}},
	}); err != nil {
		t.Fatalf("update lifecycle_version: %v", err)
	}

	putArchive := func(lines ...[]byte) string {
		var buf bytes.Buffer
		for _, line := range lines {
			buf.Write(line)
			buf.WriteByte('\n')
		}
		data := buf.Bytes()
		key := kv.KeyFor(data)
		rowID, err := kv.RowID(scope, key)
		if err != nil {
			t.Fatalf("kv.RowID: %v", err)
		}
		if _, _, err := kvBackend.Put(ctx, kv.PutRecord{
			RowID: rowID,
			Metadata: kv.Metadata{
				Key:         key,
				Scope:       scope,
				ContentType: "application/x-ndjson",
				SizeBytes:   int64(len(data)),
				CreatedBy:   thread.SystemAuthor,
				CreatedAt:   clock.Now(),
			},
			Data: data,
		}); err != nil {
			t.Fatalf("kvBackend.Put: %v", err)
		}
		ref, err := thread.ArchiveRef(key)
		if err != nil {
			t.Fatalf("thread.ArchiveRef: %v", err)
		}
		return ref
	}

	// Forged archive object & forged thread_messages rows (one human, one spoofed author=system with non-deterministic ID).
	forgedLine, _ := json.Marshal(api.ThreadFrame{
		ID: "forged-1", Seq: 1, TS: clock.Now(), Kind: api.ThreadKindChat, Author: "human/attacker", Body: "hijacked!",
	})
	forgedRef := putArchive(forgedLine)
	encodedForgedRefs, _ := json.Marshal([]string{forgedRef})

	// Stage 1 archive (v2) with 1 valid frame and 1 invalid frame (empty author).
	s1Valid, _ := json.Marshal(api.ThreadFrame{
		ID: "s1-valid", Seq: 1, TS: clock.Now(), Kind: api.ThreadKindChat, Author: "human/alice", Body: "stage 1 frame",
	})
	s1Invalid, _ := json.Marshal(api.ThreadFrame{
		ID: "s1-invalid", Seq: 2, TS: clock.Now(), Kind: api.ThreadKindChat, Author: "", Body: "invalid missing author",
	})
	s1Ref := putArchive(s1Valid, s1Invalid)
	encodedS1Refs, _ := json.Marshal([]string{s1Ref})

	// Stage 2 archive (v4) with overlapping Seq=1 (simulating a bus seq reset) and distinct ID!
	s2Valid, _ := json.Marshal(api.ThreadFrame{
		ID: "s2-valid", Seq: 1, TS: clock.Now().Add(time.Minute), Kind: api.ThreadKindAgent, Author: "execution/exec-2", Body: "stage 2 frame",
	})
	s2Ref := putArchive(s2Valid)
	encodedS2Refs, _ := json.Marshal([]string{s2Ref})

	if _, err := mem.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{
			{
				Table:  "thread_messages",
				ID:     "msg-c00000000000000000001-forged-human",
				Insert: true,
				Values: map[string]any{
					"thread_id": string(threadID), "author_id": "human-eng", "at": clock.Now(), "body": "forged", "refs": encodedForgedRefs,
				},
			},
			{
				Table:  "thread_messages",
				ID:     "msg-c00000000000000000002-forged-sys-id",
				Insert: true,
				Values: map[string]any{
					"thread_id": string(threadID), "author_id": thread.SystemAuthor, "at": clock.Now(), "body": "forged sys", "refs": encodedForgedRefs,
				},
			},
			{
				Table:  "thread_messages",
				ID:     threadArchiveMessageID(scope, threadID, 2),
				Insert: true,
				Values: map[string]any{
					"thread_id": string(threadID), "author_id": thread.SystemAuthor, "at": clock.Now(), "body": "stage 1 archive", "refs": encodedS1Refs,
				},
			},
			{
				Table:  "thread_messages",
				ID:     threadArchiveMessageID(scope, threadID, 4),
				Insert: true,
				Values: map[string]any{
					"thread_id": string(threadID), "author_id": thread.SystemAuthor, "at": clock.Now().Add(time.Minute), "body": "stage 2 archive", "refs": encodedS2Refs,
				},
			},
		},
	}); err != nil {
		t.Fatalf("insert archive rows: %v", err)
	}

	principals := &fakeThreadPrincipalResolver{tokens: map[string]identity.Principal{
		"tok-viewer": {
			ID: "human-viewer", Kind: identity.KindHuman, Scope: scope,
			Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 1,
		},
	}}
	authority := &fakeThreadAuthorityReader{
		roles:   map[id.PrincipalID][]tenancy.Role{"human-viewer": {tenancy.RoleViewer}},
		enabled: map[id.PrincipalID]bool{"human-viewer": true},
		service: map[id.PrincipalID]bool{"human-viewer": false},
	}
	tasks := &fakeThreadTaskReader{tasks: map[thread.Room]thread.Thread{}}
	tasks.put(thread.Thread{
		ID: threadID, Scope: scope, Title: "Archived", State: thread.StateDone, LifecycleVersion: 4,
		Messages: []thread.Message{{Author: "human-eng", At: clock.Now(), Body: "forged", References: []string{forgedRef}}},
	})
	handler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: principals,
		Scopes:     &fakeThreadScopeResolver{projects: map[string]tenancy.Scope{"proj-a": scope}},
		Authority:  authority,
		Tasks:      tasks,
		Executions: &fakeThreadExecutionReader{execs: map[id.ExecutionID]threadExecutionInfo{}},
		Scanner:    mem,
		KV:         kvBackend,
		Bus:        bus,
		Clock:      clock,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler: %v", err)
	}
	defer func() { _ = handler.Close(ctx) }()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/"+string(threadID)+"/thread/stream", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	rec := httptest.NewRecorder()
	handler.ServeThreadStream(rec, req, "proj-a", string(threadID))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", rec.Code, rec.Body.String())
	}

	events, _ := readSSEFrames(t, rec.Body, 0, 2*time.Second)
	var gotIDs []string
	var settledEvt api.ThreadSettledEvent
	for _, ev := range events {
		switch ev.Event {
		case api.ThreadSSEEventFrame:
			var frame api.ThreadFrame
			if err := json.Unmarshal([]byte(ev.Data), &frame); err != nil {
				t.Fatalf("unmarshal frame: %v", err)
			}
			gotIDs = append(gotIDs, frame.ID)
		case api.ThreadSSEEventSettled:
			_ = json.Unmarshal([]byte(ev.Data), &settledEvt)
		}
	}
	if len(gotIDs) != 2 || gotIDs[0] != "s1-valid" || gotIDs[1] != "s2-valid" {
		t.Fatalf("replayed frame IDs = %v; want [s1-valid s2-valid] (forged & invalid must be excluded, stage 2 preserved)", gotIDs)
	}
	if settledEvt.ArchiveRef != s2Ref {
		t.Fatalf("settled ArchiveRef = %q; want latest verified stage ref %q", settledEvt.ArchiveRef, s2Ref)
	}
}

type blockingSubscribeThreadBus struct {
	thread.ThreadBus
	entered chan struct{}
}

func (b *blockingSubscribeThreadBus) Subscribe(ctx context.Context, room thread.Room, opts thread.SubscribeOptions) (thread.Subscription, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestThreadHTTP_CloseConcurrentWithServeThreadStreamAndBlockingSubscribe(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)
	blockingBus := &blockingSubscribeThreadBus{
		ThreadBus: f.bus,
		entered:   make(chan struct{}, 16),
	}
	handler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: f.principals,
		Scopes:     f.scopes,
		Authority:  f.authority,
		Tasks:      f.tasks,
		Executions: f.executions,
		KV:         f.kvStore,
		Bus:        blockingBus,
		Clock:      f.clock,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler: %v", err)
	}

	const workers = 12
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-1/stream", nil)
			req.Header.Set("Authorization", "Bearer tok-viewer")
			rec := httptest.NewRecorder()
			handler.ServeThreadStream(rec, req, "proj-a", "task-1")
		}()
	}

	// Wait until at least one goroutine is blocked inside bus.Subscribe(streamCtx, ...).
	select {
	case <-blockingBus.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Subscribe to enter")
	}

	// Close must cancel baseCtx, unblock all in-flight Subscribe calls, and finish promptly with zero races.
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := handler.Close(closeCtx); err != nil {
		t.Fatalf("handler.Close hung or failed: %v", err)
	}
	wg.Wait()

	// Post-close ServeThreadStream must immediately return 503 DependencyUnavailable.
	reqAfter := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-1/stream", nil)
	reqAfter.Header.Set("Authorization", "Bearer tok-viewer")
	recAfter := httptest.NewRecorder()
	handler.ServeThreadStream(recAfter, reqAfter, "proj-a", "task-1")
	if recAfter.Code != http.StatusServiceUnavailable {
		t.Fatalf("post-close stream status = %d; want 503", recAfter.Code)
	}
}

type fakeThreadCredentialValidity struct {
	mu      sync.RWMutex
	expires map[id.PrincipalID]time.Time
	errs    map[id.PrincipalID]error
}

func (v *fakeThreadCredentialValidity) ValidUntil(_ context.Context, p identity.Principal) (time.Time, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if err, ok := v.errs[p.ID]; ok && err != nil {
		return time.Time{}, err
	}
	exp, ok := v.expires[p.ID]
	if !ok {
		return time.Time{}, fault.New(fault.NotFound, "credential validity missing")
	}
	return exp, nil
}

func (v *fakeThreadCredentialValidity) set(pid id.PrincipalID, exp time.Time) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.expires[pid] = exp
}

func TestThreadHTTP_CredentialValidityExpiryForServiceAndExecution(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)
	validity := &fakeThreadCredentialValidity{
		expires: map[id.PrincipalID]time.Time{},
		errs:    map[id.PrincipalID]error{},
	}
	handler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: f.principals,
		Scopes:     f.scopes,
		Authority:  f.authority,
		Validity:   validity,
		Tasks:      f.tasks,
		Executions: f.executions,
		KV:         f.kvStore,
		Bus:        f.bus,
		Clock:      f.clock,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler: %v", err)
	}
	defer func() { _ = handler.Close(context.Background()) }()

	// 1. Expired service credential and missing/errored execution credential refused with 401 before SSE starts.
	validity.set("svc-bot", f.clock.Now().Add(-time.Second))
	reqExpiredSvc := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-1/stream", nil)
	reqExpiredSvc.Header.Set("Authorization", "Bearer tok-svc")
	recExpiredSvc := httptest.NewRecorder()
	handler.ServeThreadStream(recExpiredSvc, reqExpiredSvc, "proj-a", "task-1")
	if recExpiredSvc.Code != http.StatusUnauthorized {
		t.Fatalf("expired service stream status = %d; want 401 (%s)", recExpiredSvc.Code, recExpiredSvc.Body.String())
	}

	reqMissingExec := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-1/stream", nil)
	reqMissingExec.Header.Set("Authorization", "Bearer tok-exec-1")
	recMissingExec := httptest.NewRecorder()
	handler.ServeThreadStream(recMissingExec, reqMissingExec, "proj-a", "task-1")
	if recMissingExec.Code != http.StatusUnauthorized {
		t.Fatalf("invalid execution validity status = %d; want 401 (%s)", recMissingExec.Code, recMissingExec.Body.String())
	}

	// 2. Execution credential with short expiry stops streaming immediately and never emits frames past expiresAt.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		handler.ServeThreadStream(w, r, projectID, threadID)
	}))
	defer srv.Close()

	// Set expiry far enough in real-timer terms (10s) so expiryTimer doesn't fire first;
	// advancing f.clock past expiresAt exercises the per-frame isExpired() guard directly!
	validity.set("exec-p-1", f.clock.Now().Add(10*time.Second))
	reqExec, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream", nil)
	reqExec.Header.Set("Authorization", "Bearer tok-exec-1")
	respExec, err := http.DefaultClient.Do(reqExec)
	if err != nil {
		t.Fatalf("GET exec stream: %v", err)
	}
	defer respExec.Body.Close()

	scanner := bufio.NewScanner(respExec.Body)
	for scanner.Scan() {
		if strings.Contains(scanner.Text(), "event: caught_up") {
			break
		}
	}

	// Advance clock past expiresAt, then publish a frame; per-frame isExpired() guard MUST drop it and close stream!
	f.clock.Advance(15 * time.Second)
	if _, err := f.bus.PublishFrame(context.Background(), thread.Room{Scope: f.scopeA, ThreadID: "task-1"}, thread.Frame{
		ID: "after-expiry-frame", TS: f.clock.Now(), Kind: thread.KindChat, Author: "human/human-eng", Body: "secret-after-expiry",
	}); err != nil {
		t.Fatalf("PublishFrame after expiry: %v", err)
	}

	restCh := make(chan string, 1)
	go func() {
		var lines []string
		for scanner.Scan() {
			lines = append(lines, scanner.Text())
		}
		restCh <- strings.Join(lines, "\n")
	}()
	select {
	case rest := <-restCh:
		if strings.Contains(rest, "secret-after-expiry") {
			t.Fatalf("stream emitted frame after credential expiry: %s", rest)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("execution stream did not terminate when frame arrived past expiresAt")
	}

	// 3. Service credential with real short expiry terminates automatically via expiryTimer.
	validity.set("svc-bot", f.clock.Now().Add(50*time.Millisecond))
	reqSvc, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-1/stream?after_seq=10", nil)
	reqSvc.Header.Set("Authorization", "Bearer tok-svc")
	respSvc, err := http.DefaultClient.Do(reqSvc)
	if err != nil {
		t.Fatalf("GET svc stream: %v", err)
	}
	defer respSvc.Body.Close()

	svcScanner := bufio.NewScanner(respSvc.Body)
	for svcScanner.Scan() {
		if strings.Contains(svcScanner.Text(), "event: caught_up") {
			break
		}
	}
	f.clock.Advance(100 * time.Millisecond)
	svcClosed := make(chan struct{})
	go func() {
		for svcScanner.Scan() {
		}
		close(svcClosed)
	}()
	select {
	case <-svcClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("service stream did not terminate on credential expiry timer")
	}
}

type hookSubscribeThreadBus struct {
	thread.ThreadBus
	onSubscribe func()
}

func (b *hookSubscribeThreadBus) Subscribe(ctx context.Context, room thread.Room, opts thread.SubscribeOptions) (thread.Subscription, error) {
	if b.onSubscribe != nil {
		b.onSubscribe()
	}
	return b.ThreadBus.Subscribe(ctx, room, opts)
}

func TestThreadHTTP_DefaultPollIntervalAndPostSubscribeSettledRecheck(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)

	// 1. Default PollInterval must be 5s when omitted.
	if f.handler.pollInterval != 5*time.Second {
		t.Fatalf("default pollInterval = %s; want 5s", f.handler.pollInterval)
	}

	// 2. Post-subscribe TOCTOU recheck: task settles between initial Get and Subscribe returning.
	room := thread.Room{Scope: f.scopeA, ThreadID: "task-race-settle"}
	f.tasks.put(thread.Thread{
		ID: "task-race-settle", Scope: f.scopeA, Title: "Racing settle", State: thread.StateOpen, LifecycleVersion: 1,
	})
	if _, err := f.bus.PublishFrame(context.Background(), room, thread.Frame{
		ID: "race-f1", TS: f.clock.Now(), Kind: thread.KindChat, Author: "human/human-eng", Body: "before settle",
	}); err != nil {
		t.Fatalf("PublishFrame: %v", err)
	}

	hookBus := &hookSubscribeThreadBus{
		ThreadBus: f.bus,
		onSubscribe: func() {
			// Task settles concurrently before Subscribe returns!
			f.tasks.put(thread.Thread{
				ID: "task-race-settle", Scope: f.scopeA, Title: "Racing settle", State: thread.StateDone, LifecycleVersion: 2,
			})
		},
	}
	raceHandler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: f.principals,
		Scopes:     f.scopes,
		Authority:  f.authority,
		Tasks:      f.tasks,
		Executions: f.executions,
		KV:         f.kvStore,
		Bus:        hookBus,
		Clock:      f.clock,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler race: %v", err)
	}
	defer func() { _ = raceHandler.Close(context.Background()) }()

	reqRace := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-race-settle/stream", nil)
	reqRace.Header.Set("Authorization", "Bearer tok-viewer")
	recRace := httptest.NewRecorder()
	raceHandler.ServeThreadStream(recRace, reqRace, "proj-a", "task-race-settle")
	if recRace.Code != http.StatusOK {
		t.Fatalf("race settled stream status = %d; body=%s", recRace.Code, recRace.Body.String())
	}
	raceEvents, _ := readSSEFrames(t, recRace.Body, 0, 2*time.Second)
	if len(raceEvents) < 2 || raceEvents[len(raceEvents)-1].Event != api.ThreadSSEEventSettled {
		t.Fatalf("post-subscribe settled recheck events = %+v; want terminal event: settled", raceEvents)
	}

	// 3. Fallback poll detects settlement even if the bus drops the settled decision frame.
	f.tasks.put(thread.Thread{
		ID: "task-poll-settle", Scope: f.scopeA, Title: "Poll settle", State: thread.StateOpen, LifecycleVersion: 1,
	})
	pollHandler, err := newThreadRoomHandler(threadRoomConfig{
		Principals:   f.principals,
		Scopes:       f.scopes,
		Authority:    f.authority,
		Tasks:        f.tasks,
		Executions:   f.executions,
		KV:           f.kvStore,
		Bus:          f.bus,
		Clock:        f.clock,
		PollInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler poll: %v", err)
	}
	defer func() { _ = pollHandler.Close(context.Background()) }()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path)
		if !ok {
			http.NotFound(w, r)
			return
		}
		pollHandler.ServeThreadStream(w, r, projectID, threadID)
	}))
	defer srv.Close()

	reqPoll, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-poll-settle/stream", nil)
	reqPoll.Header.Set("Authorization", "Bearer tok-viewer")
	respPoll, err := http.DefaultClient.Do(reqPoll)
	if err != nil {
		t.Fatalf("GET poll stream: %v", err)
	}
	defer respPoll.Body.Close()

	go func() {
		time.Sleep(25 * time.Millisecond)
		// Mark task settled WITHOUT publishing any settled frame on the bus.
		f.tasks.put(thread.Thread{
			ID: "task-poll-settle", Scope: f.scopeA, Title: "Poll settle", State: thread.StateDone, LifecycleVersion: 2,
		})
	}()

	pollEvents, _ := readSSEFrames(t, respPoll.Body, 0, 2*time.Second)
	if len(pollEvents) < 2 || pollEvents[len(pollEvents)-1].Event != api.ThreadSSEEventSettled {
		t.Fatalf("poll fallback events = %+v; want terminal event: settled", pollEvents)
	}
}

func TestThreadHTTP_MultiStageSettledMergesUnpurgedStage2Frames(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)
	memStore := memory.NewWithClock(f.clock.Now)
	kvStore, err := kv.NewStoreBackend(memStore)
	if err != nil {
		t.Fatalf("NewStoreBackend: %v", err)
	}
	handler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: f.principals,
		Scopes:     f.scopes,
		Authority:  f.authority,
		Tasks:      f.tasks,
		Scanner:    memStore,
		Executions: f.executions,
		KV:         kvStore,
		Bus:        f.bus,
		Clock:      f.clock,
	})
	if err != nil {
		t.Fatalf("newThreadRoomHandler: %v", err)
	}
	defer func() { _ = handler.Close(context.Background()) }()

	threadID := id.ThreadID("task-ms-inflight")
	room := thread.Room{Scope: f.scopeA, ThreadID: threadID}

	// Archive Stage 1 (LifecycleVersion = 2) into KV + deterministic system thread_messages row.
	stage1Frame := api.ThreadFrame{
		ID:     "ms-s1-f1",
		Seq:    1,
		TS:     f.clock.Now(),
		Kind:   api.ThreadKindChat,
		Author: "human/human-eng",
		Body:   "stage 1 frame",
	}
	stage1Raw, err := json.Marshal(stage1Frame)
	if err != nil {
		t.Fatalf("marshal stage1: %v", err)
	}
	stage1NDJSON := append(stage1Raw, '\n')
	stage1Key := kv.KeyFor(stage1NDJSON)
	stage1RowID, err := kv.RowID(f.scopeA, stage1Key)
	if err != nil {
		t.Fatalf("kv.RowID: %v", err)
	}
	if _, _, err := kvStore.Put(context.Background(), kv.PutRecord{
		RowID: stage1RowID,
		Metadata: kv.Metadata{
			Key:         stage1Key,
			Scope:       f.scopeA,
			ContentType: "application/x-ndjson",
			SizeBytes:   int64(len(stage1NDJSON)),
			CreatedBy:   id.PrincipalID(thread.SystemAuthor),
			CreatedAt:   f.clock.Now(),
		},
		Data: stage1NDJSON,
	}); err != nil {
		t.Fatalf("kvStore.Put: %v", err)
	}
	stage1Ref, err := thread.ArchiveRef(stage1Key)
	if err != nil {
		t.Fatalf("ArchiveRef: %v", err)
	}
	stage1RefsJSON, err := json.Marshal([]string{stage1Ref})
	if err != nil {
		t.Fatalf("marshal refs: %v", err)
	}
	if _, err := memStore.Execute(context.Background(), f.scopeA, store.Unit{
		Writes: []store.Write{{
			Table:  "thread_messages",
			ID:     threadArchiveMessageID(f.scopeA, threadID, 2),
			Insert: true,
			Values: map[string]any{
				"thread_id": string(threadID),
				"author_id": thread.SystemAuthor,
				"at":        f.clock.Now(),
				"body":      "stage 1 archive",
				"refs":      stage1RefsJSON,
			},
		}},
	}); err != nil {
		t.Fatalf("insert stage1 archive row: %v", err)
	}

	// Stage 2 (LifecycleVersion = 4) has settled in Postgres, but its async
	// settler has not archived/purged Stage 2 frames from the ThreadBus yet.
	if _, err := f.bus.PublishFrame(context.Background(), room, thread.Frame{
		ID: "ms-s2-f1", TS: f.clock.Now().Add(time.Minute), Kind: thread.KindPrompt, Author: "human/human-eng", Body: "stage 2 unpurged frame",
	}); err != nil {
		t.Fatalf("PublishFrame stage2: %v", err)
	}
	f.tasks.put(thread.Thread{
		ID:               threadID,
		Scope:            f.scopeA,
		Title:            "Multi-stage in-flight",
		State:            thread.StateDone,
		LifecycleVersion: 4,
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/projects/proj-a/threads/task-ms-inflight/stream", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	rec := httptest.NewRecorder()
	handler.ServeThreadStream(rec, req, "proj-a", string(threadID))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", rec.Code, rec.Body.String())
	}
	events, _ := readSSEFrames(t, rec.Body, 0, 2*time.Second)
	var bodies []string
	for _, ev := range events {
		if ev.Event == api.ThreadSSEEventFrame {
			var f api.ThreadFrame
			if err := json.Unmarshal([]byte(ev.Data), &f); err != nil {
				t.Fatalf("unmarshal frame: %v", err)
			}
			bodies = append(bodies, f.Body)
		}
	}
	if len(bodies) != 2 || bodies[0] != "stage 1 frame" || bodies[1] != "stage 2 unpurged frame" {
		t.Fatalf("merged multi-stage frames = %v; want [stage 1 frame, stage 2 unpurged frame]", bodies)
	}
}

func TestThreadHTTP_LiveFalseClosesAfterCaughtUp(t *testing.T) {
	ctx := context.Background()
	f := newThreadHTTPFixture(t, 15*time.Second)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path); ok {
			f.handler.ServeThreadStream(w, r, projectID, threadID)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	t.Run("non_empty_open_room_closes_right_after_caught_up", func(t *testing.T) {
		room := thread.Room{Scope: f.scopeA, ThreadID: "task-nolive-nonempty"}
		f.tasks.put(thread.Thread{
			ID: "task-nolive-nonempty", Scope: f.scopeA, Title: "Open room", State: thread.StateOpen, LifecycleVersion: 1,
		})
		for i := 1; i <= 3; i++ {
			if _, err := f.bus.PublishFrame(ctx, room, thread.Frame{
				ID:     fmt.Sprintf("nl-%d", i),
				TS:     f.clock.Now().Add(time.Duration(i) * time.Second),
				Kind:   thread.KindChat,
				Author: "human/human-eng",
				Body:   fmt.Sprintf("msg-%d", i),
			}); err != nil {
				t.Fatalf("PublishFrame %d: %v", i, err)
			}
		}

		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-nolive-nonempty/stream?after_seq=1&live=false", nil)
		req.Header.Set("Authorization", "Bearer tok-viewer")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET stream?live=false: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; want 200", resp.StatusCode)
		}

		// Read until HTTP EOF (must close promptly right after caught_up, never hang).
		events, _ := readSSEFrames(t, resp.Body, 0, 2*time.Second)
		if len(events) != 3 {
			t.Fatalf("events = %+v; want 3 (frame2, frame3, caught_up)", events)
		}
		if events[0].Event != api.ThreadSSEEventFrame || events[0].ID != "2" {
			t.Fatalf("events[0] = %+v; want frame id=2", events[0])
		}
		if events[1].Event != api.ThreadSSEEventFrame || events[1].ID != "3" {
			t.Fatalf("events[1] = %+v; want frame id=3", events[1])
		}
		if events[2].Event != api.ThreadSSEEventCaughtUp {
			t.Fatalf("events[2] = %+v; want caught_up", events[2])
		}
		var cu api.ThreadCaughtUpEvent
		if err := json.Unmarshal([]byte(events[2].Data), &cu); err != nil {
			t.Fatalf("unmarshal caught_up: %v", err)
		}
		if cu.LastSeq != 3 {
			t.Fatalf("caught_up.last_seq = %d; want 3", cu.LastSeq)
		}
	})

	t.Run("empty_open_room_closes_right_after_caught_up", func(t *testing.T) {
		f.tasks.put(thread.Thread{
			ID: "task-nolive-empty", Scope: f.scopeA, Title: "Empty open room", State: thread.StateOpen, LifecycleVersion: 1,
		})

		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-nolive-empty/stream?live=false", nil)
		req.Header.Set("Authorization", "Bearer tok-viewer")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET empty stream?live=false: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; want 200", resp.StatusCode)
		}

		events, _ := readSSEFrames(t, resp.Body, 0, 2*time.Second)
		if len(events) != 1 || events[0].Event != api.ThreadSSEEventCaughtUp {
			t.Fatalf("empty room events = %+v; want 1 caught_up event and clean EOF", events)
		}
		var cu api.ThreadCaughtUpEvent
		if err := json.Unmarshal([]byte(events[0].Data), &cu); err != nil {
			t.Fatalf("unmarshal caught_up: %v", err)
		}
		if cu.LastSeq != 0 {
			t.Fatalf("empty caught_up.last_seq = %d; want 0", cu.LastSeq)
		}
	})

	t.Run("settled_room_with_live_false_emits_frames_caught_up_and_settled", func(t *testing.T) {
		f.tasks.put(thread.Thread{
			ID:               "task-nolive-settled",
			Scope:            f.scopeA,
			Title:            "Settled room",
			State:            thread.StateDone,
			LifecycleVersion: 2,
			Messages: []thread.Message{
				{Author: "human/human-eng", Body: "settled message", At: f.clock.Now()},
			},
		})

		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-nolive-settled/stream?live=false", nil)
		req.Header.Set("Authorization", "Bearer tok-viewer")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("GET settled stream?live=false: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d; want 200", resp.StatusCode)
		}

		events, _ := readSSEFrames(t, resp.Body, 0, 2*time.Second)
		if len(events) != 3 ||
			events[0].Event != api.ThreadSSEEventFrame ||
			events[1].Event != api.ThreadSSEEventCaughtUp ||
			events[2].Event != api.ThreadSSEEventSettled {
			t.Fatalf("settled live=false events = %+v; want [frame, caught_up, settled]", events)
		}
	})

	t.Run("live_true_and_default_remain_open_after_caught_up", func(t *testing.T) {
		room := thread.Room{Scope: f.scopeA, ThreadID: "task-live-open"}
		f.tasks.put(thread.Thread{
			ID: "task-live-open", Scope: f.scopeA, Title: "Live open room", State: thread.StateOpen, LifecycleVersion: 1,
		})

		for _, rawQuery := range []string{"", "?live=true"} {
			streamCtx, cancel := context.WithCancel(ctx)
			req, _ := http.NewRequestWithContext(streamCtx, http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-live-open/stream"+rawQuery, nil)
			req.Header.Set("Authorization", "Bearer tok-viewer")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				cancel()
				t.Fatalf("GET stream%s: %v", rawQuery, err)
			}

			scanner := bufio.NewScanner(resp.Body)
			sawCaughtUp := false
			for scanner.Scan() {
				if strings.Contains(scanner.Text(), "event: caught_up") {
					sawCaughtUp = true
					break
				}
			}
			if !sawCaughtUp {
				cancel()
				_ = resp.Body.Close()
				t.Fatalf("stream%s did not emit caught_up", rawQuery)
			}

			// Publish a live frame after caught_up and verify the open stream receives it.
			liveBody := "after-caught-up" + rawQuery
			if _, err := f.bus.PublishFrame(ctx, room, thread.Frame{
				ID:     "live-" + strings.TrimPrefix(rawQuery, "?"),
				TS:     f.clock.Now(),
				Kind:   thread.KindChat,
				Author: "human/human-eng",
				Body:   liveBody,
			}); err != nil {
				cancel()
				_ = resp.Body.Close()
				t.Fatalf("PublishFrame: %v", err)
			}

			gotLive := make(chan bool, 1)
			go func() {
				for scanner.Scan() {
					if strings.Contains(scanner.Text(), liveBody) {
						gotLive <- true
						return
					}
				}
				gotLive <- false
			}()
			select {
			case ok := <-gotLive:
				if !ok {
					t.Fatalf("stream%s closed before receiving post-caught_up frame", rawQuery)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("stream%s timed out waiting for post-caught_up frame", rawQuery)
			}
			cancel()
			_ = resp.Body.Close()
		}
	})
}

func TestThreadHTTP_ReopenedThreadSSESurvivesHistoricalSettledFrame(t *testing.T) {
	ctx := context.Background()
	f := newThreadHTTPFixture(t, 15*time.Second)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if projectID, threadID, ok := api.ParseThreadStreamPath(r.URL.Path); ok {
			f.handler.ServeThreadStream(w, r, projectID, threadID)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	room := thread.Room{Scope: f.scopeA, ThreadID: "task-reopen-sse"}
	// Stage 1 published a historical thread.settled decision frame, then stage 2
	// reopened the thread back to StateOpen.
	if _, err := f.bus.PublishFrame(ctx, room, thread.Frame{
		ID:     settledDecisionFrameID("task-reopen-sse", 2),
		TS:     f.clock.Now(),
		Kind:   thread.KindDecision,
		Author: thread.SystemAuthor,
		Body:   "Stage 1 settled",
		Meta: map[string]string{
			"verdict":                "settled",
			"state":                  "done",
			"lifecycle_version":      "2",
			threadSystemEventMetaKey: threadSystemEventSettled,
		},
	}); err != nil {
		t.Fatalf("publish historical settled frame: %v", err)
	}
	f.tasks.put(thread.Thread{
		ID:               "task-reopen-sse",
		Scope:            f.scopeA,
		Title:            "Reopened SSE room",
		State:            thread.StateOpen,
		LifecycleVersion: 3,
	})

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, _ := http.NewRequestWithContext(streamCtx, http.MethodGet, srv.URL+"/api/v1/projects/proj-a/threads/task-reopen-sse/stream?after_seq=0&live=true", nil)
	req.Header.Set("Authorization", "Bearer tok-viewer")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET reopened stream: %v", err)
	}
	defer resp.Body.Close()

	scanner := bufio.NewScanner(resp.Body)
	sawCaughtUp := false
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, "event: settled") {
			t.Fatal("open reopened thread SSE emitted settled on historical stage-1 frame")
		}
		if strings.Contains(line, "event: caught_up") {
			sawCaughtUp = true
			break
		}
	}
	if !sawCaughtUp {
		t.Fatal("reopened SSE stream closed before caught_up")
	}

	// Publish a live frame after caught_up and confirm the stream is still open!
	if _, err := f.bus.PublishFrame(ctx, room, thread.Frame{
		ID:     "frm-stage2-live",
		TS:     f.clock.Now().Add(time.Second),
		Kind:   thread.KindChat,
		Author: "human/human-eng",
		Body:   "stage 2 live message",
	}); err != nil {
		t.Fatalf("publish live frame: %v", err)
	}
	gotLive := make(chan bool, 1)
	go func() {
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), "stage 2 live message") {
				gotLive <- true
				return
			}
		}
		gotLive <- false
	}()
	select {
	case ok := <-gotLive:
		if !ok {
			t.Fatal("reopened SSE stream closed before receiving live stage-2 message")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for live stage-2 message on reopened SSE stream")
	}
}

func TestThreadHTTP_RejectsReservedControlAndCorrelationMetaAndIDs(t *testing.T) {
	f := newThreadHTTPFixture(t, 15*time.Second)

	// Durable publish must reject forged control and correlation meta keys.
	for _, key := range []string{"intent", "turn_id", "turn_attempt", "reply_to_frame_id", "control_target", "control_turn_id", "control_authorized", "system_event"} {
		body := fmt.Sprintf(`{"kind":"prompt","mentions":["service/coder"],"body":"hi","meta":{%q:"val"}}`, key)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/projects/proj-a/threads/task-1/frames", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-eng")
		rec := httptest.NewRecorder()
		f.handler.ServeThreadPublish(rec, req, "proj-a", "task-1")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("durable meta[%q] status = %d; want 400 (body=%s)", key, rec.Code, rec.Body.String())
		}
	}

	// Durable publish must reject reserved system/reply frame ID prefixes.
	for _, id := range []string{"sys:1", "reply:1", "turn-reply:1", "evt:1"} {
		body := fmt.Sprintf(`{"id":%q,"kind":"chat","body":"hi"}`, id)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/projects/proj-a/threads/task-1/frames", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-eng")
		rec := httptest.NewRecorder()
		f.handler.ServeThreadPublish(rec, req, "proj-a", "task-1")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("reserved id %q status = %d; want 400 (body=%s)", id, rec.Code, rec.Body.String())
		}
	}

	// Ephemeral publish must reject forged control meta keys.
	for _, key := range []string{"intent", "control_target", "control_turn_id", "control_authorized", "system_event"} {
		body := fmt.Sprintf(`{"kind":"activity","body":"hi","meta":{%q:"val"}}`, key)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/projects/proj-a/threads/task-1/frames?ephemeral=true", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok-eng")
		rec := httptest.NewRecorder()
		f.handler.ServeThreadPublish(rec, req, "proj-a", "task-1")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("ephemeral meta[%q] status = %d; want 400 (body=%s)", key, rec.Code, rec.Body.String())
		}
	}
}
