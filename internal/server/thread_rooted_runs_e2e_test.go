package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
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
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/bridges"
)

// TestThreadRootedRuns_DrivingScenarioEndToEnd proves the complete Section 1
// product scenario end to end over a real composed HTTP/SSE server:
//  1. Alice starts a coding pipeline (writer) on a thread.
//  2. While the pipeline runs, Alice posts `@service/coder @service/reviewer why did CI fail?`.
//     Both agents are admitted as disposable turns (zero synthetic `_kodema-turn-*`
//     pipelines or chat executions!).
//  3. Both coder and reviewer claim concurrently while the pipeline runs.
//  4. Alice queues a follow-up for coder before coder's first answer arrives;
//     FIFO prevents the follow-up from overtaking turn 1.
//  5. Bob (operator) stops reviewer via `turn.cancel`; neither coder nor the
//     pipeline stops, and reviewer's late completion is fenced!
//  6. Coder completes turn 1 -> reply materializes atomically -> coder claims
//     and completes follow-up turn 2 with turn 1's reply in room history.
//  7. A second concurrent writer start is refused with 409 naming the active
//     blocking writer, while an isolated read-only CI pipeline (`writes_work_ref: false`)
//     runs in parallel!
//  8. Required review resolves strictly via `execution.request.resolve`.
//  9. Two independent clients reloading the thread reconstruct identical
//     conversation frames (with compact tool summaries) and run/turn states.
func TestThreadRootedRuns_DrivingScenarioEndToEnd(t *testing.T) {
	checkReview159ThreadLifecycle(t, "original")
}

func TestReview159CancelWithParallelReader(t *testing.T) {
	checkReview159ThreadLifecycle(t, "cancel")
}

func TestReview159ReopenRoom(t *testing.T) {
	checkReview159ThreadLifecycle(t, "reopen")
}

func checkReview159ThreadLifecycle(t *testing.T, scenario string) {
	t.Helper()
	ctx := context.Background()
	tenantID := id.TenantID("tenant-scenario")
	projID := id.ProjectID("proj-scenario")
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projID}

	const (
		adminTok    = "dev-sc-admin"
		aliceTok    = "dev-sc-alice"
		bobTok      = "dev-sc-bob"
		reviewerTok = "dev-sc-reviewer"
		viewerTok   = "dev-sc-viewer"
	)

	clock := bridges.NewSystemClock()
	memStore := memory.NewWithClock(clock.Now)
	broker, err := newInProcessBroker(clock)
	if err != nil {
		t.Fatalf("newInProcessBroker: %v", err)
	}
	rt := newControlledRuntime()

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
		InstallationID: "inst-scenario-e2e",
		DataDir:        t.TempDir(),
		LoopInterval:   15 * time.Millisecond,
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Scenario Corp",
				ProjectID:      projID,
				ProjectName:    "Scenario App",
				AdminPrincipal: "admin-1",
			},
			Tokens: []DevToken{
				{Credential: adminTok, Principal: identity.Principal{ID: "admin-1", Kind: identity.KindHuman, Scope: tenancy.Scope{TenantID: tenantID}, Roles: []tenancy.Role{tenancy.RoleAdmin}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: aliceTok, Principal: identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: bobTok, Principal: identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleOperator}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: reviewerTok, Principal: identity.Principal{ID: "rev-human", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleReviewer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: viewerTok, Principal: identity.Principal{ID: "viewer-1", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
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
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	newClient := func(tok string) *client.HTTPTransport {
		t.Helper()
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       &staticEventStreamCredSource{kind: client.KindSession, token: tok, exp: time.Now().Add(time.Hour)},
			Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		}
	}
	adminCli := newClient(adminTok)
	aliceCli := newClient(aliceTok)
	bobCli := newClient(bobTok)
	reviewerCli := newClient(reviewerTok)
	viewerCli := newClient(viewerTok)

	invoke := func(tb testing.TB, tr *client.HTTPTransport, op string, input any, key string, expectedVer *uint64) json.RawMessage {
		tb.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			tb.Fatalf("marshal %s: %v", op, err)
		}
		res, err := tr.Invoke(ctx, api.Invocation{
			Operation: op,
			Request:   api.Request{Input: raw, IdempotencyKey: key, ExpectedVersion: expectedVer},
		})
		if err != nil {
			tb.Fatalf("invoke %s: %v", op, err)
		}
		return res.Body
	}

	// Grant project memberships for Alice (engineer), Bob (operator), rev-human (reviewer), viewer-1 (viewer).
	for _, m := range []struct {
		id    string
		roles []string
	}{
		{"alice", []string{"engineer"}},
		{"bob", []string{"operator"}},
		{"rev-human", []string{"reviewer"}},
		{"viewer-1", []string{"viewer"}},
	} {
		invoke(t, adminCli, "membership.grant", map[string]any{
			"project_id":   string(projID),
			"principal_id": m.id,
			"roles":        m.roles,
		}, "k-mem-"+m.id, nil)
	}

	// Provision two agent-capable services (coder, reviewer) and issue their credentials.
	provisionAgent := func(svcID string) *client.HTTPTransport {
		invoke(t, adminCli, "service.create", api.ServiceCreateRequest{
			ProjectID:    string(projID),
			ServiceID:    svcID,
			Roles:        []string{},
			Capabilities: []string{api.ServiceCapabilityAgent},
		}, "k-svc-create-"+svcID, nil)
		ver1 := uint64(1)
		raw := invoke(t, adminCli, "service.credential.issue", api.ServiceCredentialIssueRequest{
			ServiceID:  svcID,
			TTLSeconds: 3600,
		}, "k-svc-cred-"+svcID, &ver1)
		var issued api.ServiceCredentialIssueResult
		if err := json.Unmarshal(raw, &issued); err != nil || issued.Token == nil {
			t.Fatalf("issue cred %s: %v", svcID, err)
		}
		return newClient(*issued.Token)
	}
	coderCli := provisionAgent("coder")
	revBotCli := provisionAgent("reviewer")

	// Provision a non-agent git service (must never be invocable as a chatbot!).
	invoke(t, adminCli, "service.create", api.ServiceCreateRequest{
		ProjectID: string(projID),
		ServiceID: "git-svc",
		Roles:     []string{},
	}, "k-svc-create-git", nil)

	// Apply a coding writer pipeline (writes_work_ref: true, settles_thread: false) with a review request gate,
	// plus an independent read-only CI pipeline (writes_work_ref: false, settles_thread: false).
	codingYAML := `settles_thread: false
writes_work_ref: true
actions:
  - name: build
    image: busybox:latest
    commands: ["echo build"]
  - name: review
    request: role/reviewer
    timeout: 1h
    subject:
      operation: change.review
      resource: repo-1
`
	ciYAML := `settles_thread: false
writes_work_ref: false
actions:
  - name: lint
    image: busybox:latest
    commands: ["echo lint"]
`
	var codingPipe, ciPipe api.PipelineApplyResult
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{
		ProjectID: string(projID), Name: "coding", YAML: []byte(codingYAML),
	}, "k-pipe-coding", nil), &codingPipe)
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{
		ProjectID: string(projID), Name: "ci-readonly", YAML: []byte(ciYAML),
	}, "k-pipe-ci", nil), &ciPipe)

	// 1. Alice creates a thread and starts the coding writer pipeline.
	var created api.ThreadCreateAndStartResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.create_and_start", api.ThreadCreateAndStartRequest{
		ProjectID:  string(projID),
		Title:      "Fix flaky auth CI",
		PipelineID: codingPipe.PipelineID,
	}, "k-thr-start", nil), &created)
	writerExecID := id.ExecutionID(created.ExecutionID)

	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		return insp.State == "running"
	})

	// 2. While the coding pipeline runs, Alice asks `@service/coder @service/reviewer why did CI fail?`
	//    (and also mentions non-agent `service/git-svc` to prove non-agent integrations are unavailable).
	ack1, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID),
		ThreadID:  created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID:       "frm-alice-1",
			Kind:     api.ThreadKindPrompt,
			Mentions: []string{"@service/coder", "@service/reviewer", "@service/git-svc"},
			Body:     "Why did CI fail?",
		},
	})
	if err != nil {
		t.Fatalf("Alice publish frame 1: %v", err)
	}
	if ack1.DeliveryStatus != api.ThreadDeliveryStatusDelivered || ack1.Seq == 0 || len(ack1.Turns) != 3 {
		t.Fatalf("ack1 = %+v; want delivered with 3 target outcomes", ack1)
	}
	if ack1.Turns[0].Status != api.ThreadTurnStatusQueued || ack1.Turns[1].Status != api.ThreadTurnStatusQueued || ack1.Turns[2].Status != api.ThreadTurnStatusUnavailable {
		t.Fatalf("ack1.Turns = %+v; want [queued, queued, unavailable]", ack1.Turns)
	}
	coderTurn1 := ack1.Turns[0].TurnID
	reviewerTurn1 := ack1.Turns[1].TurnID

	// Verify ZERO synthetic `_kodema-turn-*` pipelines were created!
	var pipeList api.PipelineListResult
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.list", api.PipelineListRequest{ProjectID: string(projID)}, "", nil), &pipeList)
	for _, p := range pipeList.Pipelines {
		if strings.HasPrefix(p.Name, "_kodema-turn-") {
			t.Fatalf("found forbidden synthetic pipeline %q", p.Name)
		}
	}

	// 3. Both coder and reviewer discover their turns via service-only thread.inbox(kinds=["turn"]) and claim concurrently!
	checkInboxTurn := func(svcCli *client.HTTPTransport, wantTurnID string) {
		t.Helper()
		var ib api.ThreadInboxResult
		_ = json.Unmarshal(invoke(t, svcCli, "thread.inbox", api.ThreadInboxRequest{
			ProjectID: string(projID),
			Kinds:     []string{"turn"},
		}, "", nil), &ib)
		if len(ib.Items) != 1 || ib.Items[0].TurnID != wantTurnID {
			t.Fatalf("service inbox turns = %+v; want [%s]", ib.Items, wantTurnID)
		}
	}
	checkInboxTurn(coderCli, coderTurn1)
	checkInboxTurn(revBotCli, reviewerTurn1)

	coderClaim1, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn1})
	if err != nil {
		t.Fatalf("coder claim turn 1: %v", err)
	}
	revClaim1, err := client.TurnClaim(ctx, revBotCli, api.TurnClaimRequest{TurnID: reviewerTurn1})
	if err != nil {
		t.Fatalf("reviewer claim turn 1: %v", err)
	}

	// 4. Alice asks coder a follow-up BEFORE coder's first answer arrives!
	ack2, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID),
		ThreadID:  created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID:       "frm-alice-2",
			Kind:     api.ThreadKindPrompt,
			Mentions: []string{"@service/coder"},
			Body:     "Also check the retry backoff.",
		},
	})
	if err != nil || len(ack2.Turns) != 1 || ack2.Turns[0].Status != api.ThreadTurnStatusQueued {
		t.Fatalf("follow-up ack = (%+v, %v); want queued", ack2, err)
	}
	coderTurn2 := ack2.Turns[0].TurnID
	// Coder cannot claim follow-up turn 2 while turn 1 is still running!
	if _, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn2}); err == nil {
		t.Fatal("coder claimed follow-up turn 2 while turn 1 was still running")
	}

	// 5. Bob (operator) stops reviewer; neither coder nor the coding pipeline stops!
	if _, err := client.TurnCancel(ctx, bobCli, api.TurnCancelRequest{TurnID: reviewerTurn1, Reason: "bob stopped reviewer"}); err != nil {
		t.Fatalf("Bob cancel reviewer turn: %v", err)
	}
	// Reviewer's late completion is fenced!
	if _, err := client.TurnComplete(ctx, revBotCli, api.TurnCompleteRequest{
		TurnID: reviewerTurn1, Attempt: revClaim1.Turn.Attempt, ClaimToken: revClaim1.ClaimToken, Body: "late reviewer answer",
	}); err == nil {
		t.Fatal("cancelled reviewer turn unexpectedly completed")
	}

	// 6. Coder completes turn 1 with compact redacted tool summary -> then claims & completes follow-up turn 2!
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: coderTurn1, Attempt: coderClaim1.Turn.Attempt, ClaimToken: coderClaim1.ClaimToken,
		Body: "CI failed because TestAuth raced on shared fixture.",
		ToolSummaries: []api.ThreadToolSummary{
			{Name: "read_file", Detail: "auth_test.go", Status: "ok", DurationMS: 14},
		},
	}); err != nil {
		t.Fatalf("coder complete turn 1: %v", err)
	}
	var coderClaim2 api.TurnClaimResult
	eventually(t, 5*time.Second, func() bool {
		c, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn2})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("coder claim turn 2: %v", err)
		}
		coderClaim2 = c
		return true
	})
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: coderTurn2, Attempt: coderClaim2.Turn.Attempt, ClaimToken: coderClaim2.ClaimToken,
		Body: "Retry backoff is 100ms with jitter; safe after fixing TestAuth.",
	}); err != nil {
		t.Fatalf("coder complete turn 2: %v", err)
	}

	// 7. Single-writer conflict vs parallel read-only CI pipeline:
	//    Attempting to start a second writer execution while coding writer is running MUST fail with 409 naming writerExecID!
	var thrView api.ThreadReadResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &thrView)
	if thrView.WriterExecutionID != created.ExecutionID {
		t.Fatalf("thread.WriterExecutionID = %q; want %q", thrView.WriterExecutionID, created.ExecutionID)
	}
	lv := thrView.LifecycleVersion
	startWriterRaw, _ := json.Marshal(api.ThreadStartRequest{ThreadID: created.ThreadID, PipelineID: codingPipe.PipelineID})
	if _, err := aliceCli.Invoke(ctx, api.Invocation{
		Operation: "thread.start",
		Request:   api.Request{Input: startWriterRaw, IdempotencyKey: "k-conflict-writer", ExpectedVersion: &lv},
	}); err == nil {
		t.Fatal("second concurrent writer start unexpectedly succeeded")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.VersionConflict || !strings.Contains(err.Error(), created.ExecutionID) {
		t.Fatalf("second writer start err = %v; want version_conflict naming %s", err, created.ExecutionID)
	}

	// Meanwhile, an isolated read-only CI pipeline (writes_work_ref: false) CAN start & run concurrently with the writer!
	var ciStarted api.ThreadStartResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.start", api.ThreadStartRequest{
		ThreadID: created.ThreadID, PipelineID: ciPipe.PipelineID,
	}, "k-parallel-ci", &lv), &ciStarted)
	ciExecID := id.ExecutionID(ciStarted.ExecutionID)
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: ciStarted.ExecutionID}, "", nil), &insp)
		return insp.State == "running" && rt.startedFor(ciExecID) == 1
	})
	if scenario == "cancel" {
		var before, after api.ThreadReadResult
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &before)
		if before.CurrentExecution != created.ExecutionID || before.WriterExecutionID != created.ExecutionID {
			t.Fatalf("parallel reader clobbered active writer pointers: before current=%q writer=%q; want %q", before.CurrentExecution, before.WriterExecutionID, created.ExecutionID)
		}
		// A controller observation can advance an execution version between
		// planning and committing cancellation. Keep the same thread version
		// and key: a changed thread must not silently pass this test.
		raw, _ := json.Marshal(api.ThreadCancelRequest{ThreadID: created.ThreadID})
		eventually(t, 5*time.Second, func() bool {
			_, err := aliceCli.Invoke(ctx, api.Invocation{
				Operation: "thread.cancel",
				Request:   api.Request{Input: raw, IdempotencyKey: "k-test-cancel", ExpectedVersion: &before.LifecycleVersion},
			})
			if class, _ := fault.ClassOf(err); class == fault.VersionConflict {
				return false
			}
			if err != nil {
				t.Fatalf("cancel with parallel reader: %v", err)
			}
			return true
		})
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &after)
		var writer, reader api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &writer)
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: ciStarted.ExecutionID}, "", nil), &reader)
		t.Logf("thread before cancel current=%q writer=%q; after: state=%q writer_pointer=%q writer_state=%q reader_state=%q", before.CurrentExecution, before.WriterExecutionID, after.State, after.WriterExecutionID, writer.State, reader.State)
		if after.State != "cancelled" {
			t.Fatalf("after.State = %q; want cancelled", after.State)
		}
		if after.WriterExecutionID != "" {
			t.Errorf("after.WriterExecutionID = %q; want empty after writer cancelled", after.WriterExecutionID)
		}
		if writer.State != "cancelled" {
			t.Errorf("thread cancelled but active writer state=%q (orphaned!)", writer.State)
		}
		if reader.State != "cancelled" {
			t.Errorf("thread cancelled but parallel reader state=%q (orphaned!)", reader.State)
		}
		return
	}
	// Finish CI pipeline while coding writer is still active!
	rt.release(ciExecID, 0)
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: ciStarted.ExecutionID}, "", nil), &insp)
		return insp.State == "succeeded" && insp.Cleanup.State == "complete"
	})

	// 8. Advance coding pipeline to its required review gate; resolve strictly via execution.request.resolve!
	rt.release(writerExecID, 0)
	var reviewActionID string
	var reviewActionVer uint64
	var reviewExecVer uint64
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		if len(insp.Actions) != 2 || insp.Actions[1].State != "running" {
			return false
		}
		reviewActionID = insp.Actions[1].ActionID
		reviewActionVer = insp.Actions[1].Version
		reviewExecVer = insp.Version
		return true
	})
	// Alice (engineer, not reviewer) CANNOT resolve the reviewer request; human reviewer CAN!
	resolveReq, _ := json.Marshal(api.ExecutionRequestResolveRequest{
		ExecutionID: created.ExecutionID, ActionID: reviewActionID, ExpectedActionVersion: reviewActionVer, Decision: "pass",
	})
	if _, err := aliceCli.Invoke(ctx, api.Invocation{
		Operation: "execution.request.resolve",
		Request:   api.Request{Input: resolveReq, IdempotencyKey: "k-rev-alice", ExpectedVersion: &reviewExecVer},
	}); err == nil {
		t.Fatal("engineer without reviewer role resolved review gate")
	}
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		raw, _ := json.Marshal(api.ExecutionRequestResolveRequest{
			ExecutionID: created.ExecutionID, ActionID: insp.Actions[1].ActionID, ExpectedActionVersion: insp.Actions[1].Version, Decision: "pass",
		})
		ev := insp.Version
		_, err := reviewerCli.Invoke(ctx, api.Invocation{
			Operation: "execution.request.resolve",
			Request:   api.Request{Input: raw, IdempotencyKey: "k-rev-pass", ExpectedVersion: &ev},
		})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("reviewer resolve: %v", err)
		}
		return true
	})
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		return insp.State == "succeeded" && insp.Cleanup.State == "complete"
	})

	// 9. Reloading two independent clients (Alice & Viewer) reconstructs identical conversation & turn states!
	collectReplay := func(tr *client.HTTPTransport) ([]api.ThreadFrame, []api.TurnView) {
		t.Helper()
		var frames []api.ThreadFrame
		eventually(t, 5*time.Second, func() bool {
			frames = nil
			streamCtx, cancelStream := context.WithTimeout(ctx, 2*time.Second)
			defer cancelStream()
			stream, err := tr.StreamThread(streamCtx, client.ThreadStreamRequest{
				ProjectID: string(projID), ThreadID: created.ThreadID, AfterSeq: 0, IncludeLive: false,
			})
			if err != nil {
				return false
			}
			defer stream.Close()
			for {
				ev, err := stream.Next(streamCtx)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return false
				}
				if ev.Type == api.ThreadSSEEventFrame && ev.Frame != nil {
					frames = append(frames, *ev.Frame)
				}
				if ev.Type == api.ThreadSSEEventCaughtUp || ev.Type == api.ThreadSSEEventSettled {
					break
				}
			}
			var hasReply1, hasReply2, hasWriter, hasReader bool
			for _, f := range frames {
				if f.ID == "turn-reply:"+coderTurn1 {
					hasReply1 = true
				}
				if f.ID == "turn-reply:"+coderTurn2 {
					hasReply2 = true
				}
				if f.Meta["event"] == "execution.succeeded" {
					hasWriter = hasWriter || f.Meta["execution_id"] == created.ExecutionID
					hasReader = hasReader || f.Meta["execution_id"] == ciStarted.ExecutionID
				}
			}
			return hasReply1 && hasReply2 && hasWriter && hasReader
		})
		turnsRes, err := client.TurnList(ctx, tr, api.TurnListRequest{ThreadID: created.ThreadID, Limit: 50})
		if err != nil {
			t.Fatalf("TurnList: %v", err)
		}
		return frames, turnsRes.Turns
	}

	// Two emitter workers project committed events asynchronously. Compare
	// complete replays at the same room sequence, even if a late action frame
	// arrived between the clients' first two snapshots.
	var framesA, framesV []api.ThreadFrame
	var turnsA, turnsV []api.TurnView
	eventually(t, 5*time.Second, func() bool {
		framesA, turnsA = collectReplay(aliceCli)
		framesV, turnsV = collectReplay(viewerCli)
		return framesA[len(framesA)-1].Seq == framesV[len(framesV)-1].Seq
	})
	if len(framesA) != len(framesV) {
		t.Fatalf("reloaded frame counts diverged: alice=%d viewer=%d", len(framesA), len(framesV))
	}
	for i := range framesA {
		if framesA[i].ID != framesV[i].ID || framesA[i].Seq != framesV[i].Seq || framesA[i].Body != framesV[i].Body {
			t.Fatalf("frame[%d] mismatch between reloaded clients: %+v vs %+v", i, framesA[i], framesV[i])
		}
		if framesA[i].ID == "turn-reply:"+reviewerTurn1 {
			t.Fatal("cancelled reviewer turn leaked a reply frame into room history")
		}
		if framesA[i].ID == "turn-reply:"+coderTurn1 && len(framesA[i].ToolSummaries) != 1 {
			t.Fatalf("turn 1 reply missing compact tool_summaries: %+v", framesA[i])
		}
	}
	if len(turnsA) != 3 || len(turnsV) != 3 {
		t.Fatalf("reloaded turn counts = (%d, %d); want (3, 3)", len(turnsA), len(turnsV))
	}
	for i := range turnsA {
		if turnsA[i].TurnID != turnsV[i].TurnID || turnsA[i].State != turnsV[i].State {
			t.Fatalf("turn[%d] mismatch between reloaded clients: %+v vs %+v", i, turnsA[i], turnsV[i])
		}
	}
	if scenario == "reopen" {
		var before, after api.ThreadReadResult
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &before)
		invoke(t, aliceCli, "thread.complete", api.ThreadCompleteRequest{ThreadID: created.ThreadID}, "k-complete-stage", &before.LifecycleVersion)
		// Wait for asynchronous room settler to publish stage 1 thread.settled decision frame.
		eventually(t, 5*time.Second, func() bool {
			streamCtx, cancelStream := context.WithTimeout(ctx, 2*time.Second)
			defer cancelStream()
			stream, err := aliceCli.StreamThread(streamCtx, client.ThreadStreamRequest{
				ProjectID: string(projID), ThreadID: created.ThreadID, AfterSeq: 0, IncludeLive: false,
			})
			if err != nil {
				return false
			}
			defer stream.Close()
			for {
				ev, err := stream.Next(streamCtx)
				if err != nil {
					return false
				}
				if ev.Type == api.ThreadSSEEventFrame && ev.Frame != nil && ev.Frame.Meta["system_event"] == "thread.settled" {
					return true
				}
				if ev.Type == api.ThreadSSEEventSettled {
					return false
				}
			}
		})
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &before)
		// The parallel CI reader must not have changed the completed stage.
		if _, err := aliceCli.Invoke(ctx, api.Invocation{Operation: "thread.start", Request: api.Request{
			Input: startWriterRaw, IdempotencyKey: "k-repeat-stage", ExpectedVersion: &before.LifecycleVersion,
		}}); err == nil {
			t.Fatal("parallel reader redirected the completed stage")
		} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict {
			t.Fatal(err)
		}
		var next api.PipelineApplyResult
		_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{
			ProjectID: string(projID), Name: "followup", YAML: []byte(codingYAML),
		}, "k-followup", nil), &next)
		invoke(t, aliceCli, "thread.start", api.ThreadStartRequest{ThreadID: created.ThreadID, PipelineID: next.PipelineID}, "k-reopen-stage", &before.LifecycleVersion)
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &after)
		if after.State != "open" || after.SettledAt != nil || after.SettledReason != "" {
			t.Fatalf("reopened thread state=%q settled_at=%v settled_reason=%q; want open with nil settled_at/reason", after.State, after.SettledAt, after.SettledReason)
		}
		_, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{ProjectID: string(projID), ThreadID: created.ThreadID, Request: api.ThreadPublishRequest{ID: "frm-stage2", Kind: api.ThreadKindChat, Body: "New stage"}})
		if err != nil {
			t.Fatalf("reopened thread state=%s settled_at=%v post=%v", after.State, after.SettledAt, err)
		}
		// Replay live SSE stream from seq 0 across stage 1's historical thread.settled
		// frame: MUST NOT prematurely terminate and MUST deliver stage 2 live frames!
		liveCtx, cancelLive := context.WithTimeout(ctx, 5*time.Second)
		defer cancelLive()
		liveStream, err := aliceCli.StreamThread(liveCtx, client.ThreadStreamRequest{
			ProjectID: string(projID), ThreadID: created.ThreadID, AfterSeq: 0, IncludeLive: true,
		})
		if err != nil {
			t.Fatalf("StreamThread reopened: %v", err)
		}
		defer liveStream.Close()
		var sawHistoricalSettledFrame, sawStage2Frame, sawCaughtUp, sawLivePost bool
		for {
			ev, err := liveStream.Next(liveCtx)
			if err != nil {
				t.Fatalf("liveStream.Next on reopened thread failed (historicalSettled=%v stage2=%v caughtUp=%v livePost=%v): %v", sawHistoricalSettledFrame, sawStage2Frame, sawCaughtUp, sawLivePost, err)
			}
			if ev.Type == api.ThreadSSEEventSettled {
				t.Fatalf("reopened open thread SSE stream terminated prematurely with settled event: %+v", ev)
			}
			if ev.Type == api.ThreadSSEEventFrame && ev.Frame != nil {
				if ev.Frame.Meta["system_event"] == "thread.settled" {
					sawHistoricalSettledFrame = true
				}
				if ev.Frame.ID == "frm-stage2" {
					sawStage2Frame = true
				}
				if ev.Frame.ID == "frm-stage2-live" {
					sawLivePost = true
					break
				}
			}
			if ev.Type == api.ThreadSSEEventCaughtUp {
				sawCaughtUp = true
				if _, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{ProjectID: string(projID), ThreadID: created.ThreadID, Request: api.ThreadPublishRequest{ID: "frm-stage2-live", Kind: api.ThreadKindChat, Body: "Live after reopen"}}); err != nil {
					t.Fatalf("PublishThreadFrame live after reopen: %v", err)
				}
			}
		}
		if !sawHistoricalSettledFrame || !sawStage2Frame || !sawCaughtUp || !sawLivePost {
			t.Fatalf("reopen SSE replay flags = (historical=%v stage2=%v caughtUp=%v live=%v); want all true", sawHistoricalSettledFrame, sawStage2Frame, sawCaughtUp, sawLivePost)
		}
	}
}

// TestThreadRootedRuns_BrokerOutageAllowsPipelineAndRecoversPendingChat proves
// the Broker outage proof-table invariant:
//   - With the thread broker (NATS) completely unavailable:
//     1. Starting and advancing a governed pipeline still succeeds (no broker read required).
//     2. Resolving a request action still succeeds.
//     3. Asking and replying to a thread handoff still succeeds.
//     4. Posting chat returns `delivery_status: "pending"` with `seq: 0`, admits
//     exactly once (retries with same ID/key return the same turn ID), and
//     keeps the turn unclaimable until delivery is confirmed.
//     5. Cancelling a pending/queued turn still succeeds without NATS.
//   - When the broker recovers, pending deliveries drain without re-admission,
//     confirm the frame sequence, and unlock the waiting turn for claim & completion.
func TestThreadRootedRuns_BrokerOutageAllowsPipelineAndRecoversPendingChat(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-outage")
	projID := id.ProjectID("proj-outage")
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projID}

	const (
		adminTok    = "dev-out-admin"
		aliceTok    = "dev-out-alice"
		reviewerTok = "dev-out-reviewer"
	)

	clock := bridges.NewSystemClock()
	memStore := memory.NewWithClock(clock.Now)
	broker, err := newInProcessBroker(clock)
	if err != nil {
		t.Fatalf("newInProcessBroker: %v", err)
	}
	faultBus := &faultThreadBus{inner: newInMemoryThreadBus(clock), down: true}
	rt := newControlledRuntime()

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
		InstallationID: "inst-outage-e2e",
		DataDir:        t.TempDir(),
		LoopInterval:   15 * time.Millisecond,
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Outage Corp",
				ProjectID:      projID,
				ProjectName:    "Outage App",
				AdminPrincipal: "admin-1",
			},
			Tokens: []DevToken{
				{Credential: adminTok, Principal: identity.Principal{ID: "admin-1", Kind: identity.KindHuman, Scope: tenancy.Scope{TenantID: tenantID}, Roles: []tenancy.Role{tenancy.RoleAdmin}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: aliceTok, Principal: identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: reviewerTok, Principal: identity.Principal{ID: "rev-human", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleReviewer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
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
			ThreadBus:   faultBus,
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
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	newClient := func(tok string) *client.HTTPTransport {
		t.Helper()
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       &staticEventStreamCredSource{kind: client.KindSession, token: tok, exp: time.Now().Add(time.Hour)},
			Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		}
	}
	adminCli := newClient(adminTok)
	aliceCli := newClient(aliceTok)
	reviewerCli := newClient(reviewerTok)

	invoke := func(tb testing.TB, tr *client.HTTPTransport, op string, input any, key string, expectedVer *uint64) json.RawMessage {
		tb.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			tb.Fatalf("marshal %s: %v", op, err)
		}
		res, err := tr.Invoke(ctx, api.Invocation{
			Operation: op,
			Request:   api.Request{Input: raw, IdempotencyKey: key, ExpectedVersion: expectedVer},
		})
		if err != nil {
			tb.Fatalf("invoke %s: %v", op, err)
		}
		return res.Body
	}

	for _, m := range []struct {
		id    string
		roles []string
	}{
		{"alice", []string{"engineer"}},
		{"rev-human", []string{"reviewer"}},
	} {
		invoke(t, adminCli, "membership.grant", map[string]any{
			"project_id": string(projID), "principal_id": m.id, "roles": m.roles,
		}, "k-mem-"+m.id, nil)
	}

	// Provision an agent service.
	invoke(t, adminCli, "service.create", api.ServiceCreateRequest{
		ProjectID: string(projID), ServiceID: "coder", Roles: []string{}, Capabilities: []string{api.ServiceCapabilityAgent},
	}, "k-svc-coder", nil)
	ver1 := uint64(1)
	var issued api.ServiceCredentialIssueResult
	_ = json.Unmarshal(invoke(t, adminCli, "service.credential.issue", api.ServiceCredentialIssueRequest{
		ServiceID: "coder", TTLSeconds: 3600,
	}, "k-svc-cred", &ver1), &issued)
	coderCli := newClient(*issued.Token)

	pipeYAML := `settles_thread: false
actions:
  - name: build
    image: busybox:latest
    commands: ["echo build"]
  - name: review
    request: role/reviewer
    timeout: 1h
    subject:
      operation: change.review
      resource: repo-1
`
	var pipe api.PipelineApplyResult
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{
		ProjectID: string(projID), Name: "work", YAML: []byte(pipeYAML),
	}, "k-pipe-work", nil), &pipe)

	// 1. With ThreadBus completely DOWN, create thread, start pipeline, advance it, and resolve review!
	var created api.ThreadCreateAndStartResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.create_and_start", api.ThreadCreateAndStartRequest{
		ProjectID: string(projID), Title: "Work during broker outage", PipelineID: pipe.PipelineID,
	}, "k-thr-outage", nil), &created)
	execID := id.ExecutionID(created.ExecutionID)

	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		return insp.State == "running"
	})
	rt.release(execID, 0)
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		if len(insp.Actions) != 2 || insp.Actions[1].State != "running" {
			return false
		}
		raw, _ := json.Marshal(api.ExecutionRequestResolveRequest{
			ExecutionID: created.ExecutionID, ActionID: insp.Actions[1].ActionID, ExpectedActionVersion: insp.Actions[1].Version, Decision: "pass",
		})
		ev := insp.Version
		_, err := reviewerCli.Invoke(ctx, api.Invocation{
			Operation: "execution.request.resolve",
			Request:   api.Request{Input: raw, IdempotencyKey: "k-rev-outage", ExpectedVersion: &ev},
		})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("reviewer resolve outage: %v", err)
		}
		return true
	})
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		// Cleanup advances the predecessor version independently. Pin the
		// post-cleanup schedule for this outage test.
		return insp.State == "succeeded" && insp.Cleanup.State == "complete"
	})

	// 2. Ask and reply to a thread handoff while ThreadBus is STILL DOWN!
	var thrRead api.ThreadReadResult
	eventually(t, 5*time.Second, func() bool {
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &thrRead)
		return thrRead.WriterExecutionID == ""
	})
	var askRes api.ThreadAskResult
	eventually(t, 5*time.Second, func() bool {
		_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &thrRead)
		lv := thrRead.LifecycleVersion
		raw, _ := json.Marshal(api.ThreadAskRequest{
			ThreadID: created.ThreadID, Question: "Proceed with patch?", Assignment: "role/reviewer",
		})
		res, err := aliceCli.Invoke(ctx, api.Invocation{
			Operation: "thread.ask",
			Request:   api.Request{Input: raw, IdempotencyKey: "k-ask-outage", ExpectedVersion: &lv},
		})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("thread.ask during outage: %v", err)
		}
		_ = json.Unmarshal(res.Body, &askRes)
		return true
	})
	var replyRes api.ThreadReplyResult
	_ = json.Unmarshal(invoke(t, reviewerCli, "thread.reply", api.ThreadReplyRequest{
		ThreadID:                created.ThreadID,
		QuestionID:              askRes.QuestionID,
		ExpectedQuestionVersion: askRes.QuestionVersion,
		Answer:                  "Yes, go ahead.",
	}, "k-reply-outage", &askRes.LifecycleVersion), &replyRes)
	if replyRes.ExecutionID == "" {
		t.Fatal("thread.reply during broker outage did not queue replacement execution")
	}

	// 3. Post two chat prompts while ThreadBus is DOWN:
	//    - Frame 1 gets `delivery_status: "pending"`, `seq: 0`, and turn is NOT claimable yet.
	//    - Retrying Frame 1 with same frame ID returns the exact same turn ID (no duplicate admission).
	//    - Frame 2's turn can be cancelled even while ThreadBus is DOWN!
	ackPending, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID: "frm-outage-1", Kind: api.ThreadKindPrompt, Mentions: []string{"@service/coder"}, Body: "Summarize changes",
		},
	})
	if err != nil {
		t.Fatalf("publish during outage: %v", err)
	}
	if ackPending.DeliveryStatus != api.ThreadDeliveryStatusPending || ackPending.Seq != 0 || len(ackPending.Turns) != 1 || ackPending.Turns[0].Status != api.ThreadTurnStatusQueued {
		t.Fatalf("outage ack = %+v; want pending, seq=0, 1 queued turn", ackPending)
	}
	turn1ID := ackPending.Turns[0].TurnID

	// Duplicate retry returns the exact same turn without re-admitting.
	ackRetry, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID: "frm-outage-1", Kind: api.ThreadKindPrompt, Mentions: []string{"@service/coder"}, Body: "Summarize changes",
		},
	})
	if err != nil || len(ackRetry.Turns) != 1 || ackRetry.Turns[0].TurnID != turn1ID {
		t.Fatalf("retry ack = (%+v, %v); want same turn_id %s", ackRetry, err, turn1ID)
	}

	// Turn 1 is NOT claimable while originating frame delivery is pending!
	if _, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: turn1ID}); err == nil {
		t.Fatal("coder claimed turn while originating frame delivery was still pending")
	}

	// Second prompt admitted during outage can be cancelled without NATS!
	ackCancel, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID: "frm-outage-2", Kind: api.ThreadKindPrompt, Mentions: []string{"@service/coder"}, Body: "Cancel me",
		},
	})
	if err != nil || len(ackCancel.Turns) != 1 {
		t.Fatalf("publish 2 during outage = (%+v, %v)", ackCancel, err)
	}
	if _, err := client.TurnCancel(ctx, aliceCli, api.TurnCancelRequest{TurnID: ackCancel.Turns[0].TurnID, Reason: "cancelled during outage"}); err != nil {
		t.Fatalf("cancel turn during outage: %v", err)
	}

	// 4. Bring ThreadBus BACK UP -> drainer delivers pending frame without re-admission,
	//    making turn 1 claimable and completable!
	faultBus.mu.Lock()
	faultBus.down = false
	faultBus.mu.Unlock()

	var claimRes api.TurnClaimResult
	eventually(t, 5*time.Second, func() bool {
		c, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: turn1ID})
		if err != nil {
			return false
		}
		claimRes = c
		return true
	})
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: turn1ID, Attempt: claimRes.Turn.Attempt, ClaimToken: claimRes.ClaimToken, Body: "Recovered cleanly after outage.",
	}); err != nil {
		t.Fatalf("complete recovered turn: %v", err)
	}
	// Verify the recovered reply is delivered into the room!
	eventually(t, 5*time.Second, func() bool {
		frames, err := faultBus.inner.ReadFrames(ctx, threadRoomForTest(tenantID, projID, created.ThreadID), 0, 100)
		if err != nil {
			return false
		}
		var sawPrompt, sawReply bool
		for _, f := range frames {
			if f.ID == "frm-outage-1" {
				sawPrompt = true
			}
			if f.ID == "turn-reply:"+turn1ID {
				sawReply = true
			}
		}
		return sawPrompt && sawReply
	})
}

func threadRoomForTest(tenantID id.TenantID, projID id.ProjectID, threadID string) thread.Room {
	return thread.Room{Scope: tenancy.Scope{TenantID: tenantID, ProjectID: projID}, ThreadID: id.ThreadID(threadID)}
}

// TestThreadRootedRuns_RequiredAcceptanceScenario exercises the exact Phase 2
// acceptance scenario from docs/specs/thread-rooted-primitives.md:
//  1. Start an implementation writer (producing `implement.candidate`).
//  2. While it runs, send ONE message to coder and reviewer; queue a coder
//     follow-up before coder's first answer.
//  3. Cancel ONLY the reviewer; verify coder receives its previous answer and
//     answers the follow-up while the implementation writer continues.
//  4. Reconnect two independent clients (CLI & desktop) and compare timeline
//     frames, turn outcomes, and execution state.
//  5. Complete implementation (authorized review via execution.request.resolve
//     only), send ANOTHER successful chat turn, and start verification consuming
//     `implement.candidate` from the original implementation execution.
//  6. Confirm chat created zero pipeline definitions or executions and left
//     thread pipeline/inputs/initiator/current_execution/history intact.
func TestThreadRootedRuns_RequiredAcceptanceScenario(t *testing.T) {
	ctx := context.Background()
	tenantID := id.TenantID("tenant-accept")
	projID := id.ProjectID("proj-accept")
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projID}

	const (
		adminTok    = "dev-ac-admin"
		aliceTok    = "dev-ac-alice"
		bobTok      = "dev-ac-bob"
		reviewerTok = "dev-ac-reviewer"
		desktopTok  = "dev-ac-desktop"
	)

	clock := bridges.NewSystemClock()
	memStore := memory.NewWithClock(clock.Now)
	broker, err := newInProcessBroker(clock)
	if err != nil {
		t.Fatalf("newInProcessBroker: %v", err)
	}
	rt := newControlledRuntime()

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
		InstallationID: "inst-accept-e2e",
		DataDir:        t.TempDir(),
		LoopInterval:   15 * time.Millisecond,
		Dev: &DevelopmentConfig{
			Bootstrap: &Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Accept Corp",
				ProjectID:      projID,
				ProjectName:    "Accept App",
				AdminPrincipal: "admin-ac",
			},
			Tokens: []DevToken{
				{Credential: adminTok, Principal: identity.Principal{ID: "admin-ac", Kind: identity.KindHuman, Scope: tenancy.Scope{TenantID: tenantID}, Roles: []tenancy.Role{tenancy.RoleAdmin}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: aliceTok, Principal: identity.Principal{ID: "alice", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleEngineer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: bobTok, Principal: identity.Principal{ID: "bob", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleOperator}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: reviewerTok, Principal: identity.Principal{ID: "rev-human", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleReviewer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
				{Credential: desktopTok, Principal: identity.Principal{ID: "desktop-viewer", Kind: identity.KindHuman, Scope: scope, Roles: []tenancy.Role{tenancy.RoleViewer}, Enabled: true, Version: 1}, ExpiresAt: time.Now().Add(2 * time.Hour)},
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
	t.Cleanup(func() { _ = app.Close(context.Background()) })

	srv := httptest.NewServer(app.Handler())
	t.Cleanup(srv.Close)

	newClient := func(tok string) *client.HTTPTransport {
		t.Helper()
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       &staticEventStreamCredSource{kind: client.KindSession, token: tok, exp: time.Now().Add(time.Hour)},
			Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
		}
	}
	adminCli := newClient(adminTok)
	aliceCli := newClient(aliceTok)
	bobCli := newClient(bobTok)
	reviewerCli := newClient(reviewerTok)
	desktopCli := newClient(desktopTok)

	invoke := func(tb testing.TB, tr *client.HTTPTransport, op string, input any, key string, expectedVer *uint64) json.RawMessage {
		tb.Helper()
		raw, err := json.Marshal(input)
		if err != nil {
			tb.Fatalf("marshal %s: %v", op, err)
		}
		res, err := tr.Invoke(ctx, api.Invocation{
			Operation: op,
			Request:   api.Request{Input: raw, IdempotencyKey: key, ExpectedVersion: expectedVer},
		})
		if err != nil {
			tb.Fatalf("invoke %s: %v", op, err)
		}
		return res.Body
	}

	for _, m := range []struct {
		id    string
		roles []string
	}{
		{"alice", []string{"engineer"}},
		{"bob", []string{"operator"}},
		{"rev-human", []string{"reviewer"}},
		{"desktop-viewer", []string{"viewer"}},
	} {
		invoke(t, adminCli, "membership.grant", map[string]any{
			"project_id":   string(projID),
			"principal_id": m.id,
			"roles":        m.roles,
		}, "k-ac-mem-"+m.id, nil)
	}

	provisionAgent := func(svcID string) *client.HTTPTransport {
		t.Helper()
		invoke(t, adminCli, "service.create", api.ServiceCreateRequest{
			ProjectID:    string(projID),
			ServiceID:    svcID,
			Roles:        []string{},
			Capabilities: []string{api.ServiceCapabilityAgent},
		}, "k-ac-svc-"+svcID, nil)
		ver1 := uint64(1)
		var issued api.ServiceCredentialIssueResult
		_ = json.Unmarshal(invoke(t, adminCli, "service.credential.issue", api.ServiceCredentialIssueRequest{
			ServiceID:  svcID,
			TTLSeconds: 3600,
		}, "k-ac-tok-"+svcID, &ver1), &issued)
		if issued.Token == nil {
			t.Fatalf("issue cred %s: nil token", svcID)
		}
		return newClient(*issued.Token)
	}
	coderCli := provisionAgent("coder")
	revAgentCli := provisionAgent("reviewer")

	// Apply two real pipelines: implementation (writer with `implement.candidate` output + review gate)
	// and verification (consuming `candidate` input from `implement.candidate`).
	implementYAML := `settles_thread: false
writes_work_ref: true
inputs:
  - branch
actions:
  - name: implement
    image: busybox:latest
    commands: ["echo impl"]
    outputs:
      - candidate
  - name: review
    request: role/reviewer
    timeout: 1h
    subject:
      operation: change.review
      resource: repo-1
`
	verifyYAML := `settles_thread: false
writes_work_ref: false
inputs:
  - candidate
actions:
  - name: verify
    image: busybox:latest
    commands: ["echo verify"]
`
	var implPipe, verifyPipe api.PipelineApplyResult
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{ProjectID: string(projID), Name: "implement", YAML: []byte(implementYAML)}, "k-ac-pipe-impl", nil), &implPipe)
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.apply", api.PipelineApplyRequest{ProjectID: string(projID), Name: "verify", YAML: []byte(verifyYAML)}, "k-ac-pipe-verify", nil), &verifyPipe)

	// 1. Start implementation writer.
	var created api.ThreadCreateAndStartResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.create_and_start", api.ThreadCreateAndStartRequest{
		ProjectID:  string(projID),
		Title:      "Implement feature X",
		PipelineID: implPipe.PipelineID,
		Inputs:     map[string]string{"branch": "feat/x"},
	}, "k-ac-create", nil), &created)
	implExecID := id.ExecutionID(created.ExecutionID)

	var implActionID id.ActionID
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		if insp.State == "running" && len(insp.Actions) > 0 && insp.Actions[0].State == "running" {
			implActionID = id.ActionID(insp.Actions[0].ActionID)
			return true
		}
		return false
	})

	// Capture thread snapshot before chat turns so we can prove chat mutates NONE of it.
	var beforeChat api.ThreadReadResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &beforeChat)

	// 2. While implementation runs, send ONE message to coder and reviewer.
	ack1, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID:       "frm-ac-group",
			Kind:     api.ThreadKindPrompt,
			Mentions: []string{"@service/coder", "@service/reviewer"},
			Body:     "Why did the earlier unit test flake?",
		},
	})
	if err != nil || len(ack1.Turns) != 2 {
		t.Fatalf("grouped mention publish = (%+v, %v); want 2 turns", ack1, err)
	}
	coderTurn1 := ack1.Turns[0].TurnID
	reviewerTurn1 := ack1.Turns[1].TurnID

	// Queue a coder follow-up BEFORE coder's first answer arrives!
	ack2, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID:       "frm-ac-followup",
			Kind:     api.ThreadKindPrompt,
			Mentions: []string{"@service/coder"},
			Body:     "And which file should we inspect next?",
		},
	})
	if err != nil || len(ack2.Turns) != 1 {
		t.Fatalf("follow-up publish = (%+v, %v); want 1 turn", ack2, err)
	}
	coderTurn2 := ack2.Turns[0].TurnID

	// Claim coder turn 1 and reviewer turn 1 concurrently.
	coderClaim1, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn1})
	if err != nil {
		t.Fatalf("coder claim 1: %v", err)
	}
	revClaim1, err := client.TurnClaim(ctx, revAgentCli, api.TurnClaimRequest{TurnID: reviewerTurn1})
	if err != nil {
		t.Fatalf("reviewer claim 1: %v", err)
	}

	// 3. Cancel ONLY the reviewer; verify coder & writer continue unaffected.
	cancelRes, err := client.TurnCancel(ctx, bobCli, api.TurnCancelRequest{TurnID: reviewerTurn1, Reason: "not needed"})
	if err != nil || cancelRes.Turn.State != api.TurnStateCancelled {
		t.Fatalf("cancel reviewer = (%+v, %v); want cancelled", cancelRes, err)
	}
	if _, err := client.TurnComplete(ctx, revAgentCli, api.TurnCompleteRequest{
		TurnID: reviewerTurn1, Attempt: revClaim1.Turn.Attempt, ClaimToken: revClaim1.ClaimToken, Body: "stale reviewer output",
	}); err == nil {
		t.Fatal("cancelled reviewer completion unexpectedly succeeded")
	}

	// Coder completes turn 1 -> first answer delivered -> coder claims follow-up turn 2
	// and observes turn 1's answer in the room timeline!
	const coderAnswer1 = "Race in cache eviction under concurrent read."
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: coderTurn1, Attempt: coderClaim1.Turn.Attempt, ClaimToken: coderClaim1.ClaimToken, Body: coderAnswer1,
	}); err != nil {
		t.Fatalf("coder complete 1: %v", err)
	}

	var coderClaim2 api.TurnClaimResult
	eventually(t, 5*time.Second, func() bool {
		c, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn2})
		if err != nil {
			return false
		}
		coderClaim2 = c
		return true
	})

	// Confirm coder sees its previous answer in room history when claiming follow-up.
	var sawPrevAnswer bool
	streamCtx, cancelStream := context.WithTimeout(ctx, 2*time.Second)
	stream, err := coderCli.StreamThread(streamCtx, client.ThreadStreamRequest{
		ProjectID: string(projID), ThreadID: created.ThreadID, AfterSeq: 0, IncludeLive: false,
	})
	if err != nil {
		cancelStream()
		t.Fatalf("coder StreamThread: %v", err)
	}
	for {
		ev, err := stream.Next(streamCtx)
		if errors.Is(err, io.EOF) || ev.Type == api.ThreadSSEEventCaughtUp {
			break
		}
		if err != nil {
			break
		}
		if ev.Type == api.ThreadSSEEventFrame && ev.Frame != nil && ev.Frame.ID == "turn-reply:"+coderTurn1 && ev.Frame.Body == coderAnswer1 {
			sawPrevAnswer = true
		}
	}
	_ = stream.Close()
	cancelStream()
	if !sawPrevAnswer {
		t.Fatal("coder follow-up did not see previous answer in room timeline")
	}
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: coderTurn2, Attempt: coderClaim2.Turn.Attempt, ClaimToken: coderClaim2.ClaimToken, Body: "Check cache.go next.",
	}); err != nil {
		t.Fatalf("coder complete 2: %v", err)
	}

	// Implementation writer MUST still be running!
	var implMid api.ExecutionInspectResult
	_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &implMid)
	if implMid.State != "running" {
		t.Fatalf("implementation writer state = %q after reviewer cancel & coder chat; want running", implMid.State)
	}

	// 4. Reconnect two independent clients (CLI & desktop) and compare timeline + run states.
	readClientSnapshot := func(tr *client.HTTPTransport) ([]api.ThreadFrame, []api.TurnView, api.ThreadReadResult) {
		t.Helper()
		var frames []api.ThreadFrame
		eventually(t, 5*time.Second, func() bool {
			frames = nil
			sCtx, cancelS := context.WithTimeout(ctx, 2*time.Second)
			defer cancelS()
			st, err := tr.StreamThread(sCtx, client.ThreadStreamRequest{
				ProjectID: string(projID), ThreadID: created.ThreadID, AfterSeq: 0, IncludeLive: false,
			})
			if err != nil {
				return false
			}
			defer st.Close()
			for {
				ev, err := st.Next(sCtx)
				if errors.Is(err, io.EOF) || ev.Type == api.ThreadSSEEventCaughtUp {
					break
				}
				if err != nil {
					return false
				}
				if ev.Type == api.ThreadSSEEventFrame && ev.Frame != nil {
					frames = append(frames, *ev.Frame)
				}
			}
			for _, f := range frames {
				if f.ID == "turn-reply:"+coderTurn2 {
					return true
				}
			}
			return false
		})
		turns, err := client.TurnList(ctx, tr, api.TurnListRequest{ThreadID: created.ThreadID, Limit: 50})
		if err != nil {
			t.Fatalf("TurnList: %v", err)
		}
		var thr api.ThreadReadResult
		_ = json.Unmarshal(invoke(t, tr, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &thr)
		return frames, turns.Turns, thr
	}

	cliFrames, cliTurns, cliThread := readClientSnapshot(aliceCli)
	deskFrames, deskTurns, deskThread := readClientSnapshot(desktopCli)
	if len(cliFrames) != len(deskFrames) || len(cliTurns) != len(deskTurns) {
		t.Fatalf("CLI vs desktop diverged: frames=(%d,%d) turns=(%d,%d)", len(cliFrames), len(deskFrames), len(cliTurns), len(deskTurns))
	}
	for i := range cliFrames {
		if cliFrames[i].ID != deskFrames[i].ID || cliFrames[i].Seq != deskFrames[i].Seq || cliFrames[i].Body != deskFrames[i].Body {
			t.Fatalf("frame[%d] diverged: cli=%+v desktop=%+v", i, cliFrames[i], deskFrames[i])
		}
	}
	for i := range cliTurns {
		if cliTurns[i].TurnID != deskTurns[i].TurnID || cliTurns[i].State != deskTurns[i].State {
			t.Fatalf("turn[%d] diverged: cli=%+v desktop=%+v", i, cliTurns[i], deskTurns[i])
		}
	}
	if cliThread.CurrentExecution != created.ExecutionID || deskThread.CurrentExecution != created.ExecutionID ||
		cliThread.WriterExecutionID != created.ExecutionID || deskThread.WriterExecutionID != created.ExecutionID {
		t.Fatalf("reconnected thread execution mismatch: cli=%+v desktop=%+v", cliThread, deskThread)
	}

	// 5. Complete implementation: stage `implement.candidate`, exit container, and resolve review
	// strictly via authorized `execution.request.resolve`!
	const candidateSHA = "cand-sha-deadbeef01"
	if err := app.engine.SubmitOutputs(ctx, implExecID, implActionID, engine.Outputs{"candidate": candidateSHA}); err != nil {
		t.Fatalf("SubmitOutputs(implement.candidate): %v", err)
	}
	rt.release(implExecID, 0)

	var reviewActionID string
	var reviewActionVer, reviewExecVer uint64
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		if len(insp.Actions) != 2 || insp.Actions[1].State != "running" {
			return false
		}
		reviewActionID = insp.Actions[1].ActionID
		reviewActionVer = insp.Actions[1].Version
		reviewExecVer = insp.Version
		return true
	})

	// Unauthorized engineer CANNOT resolve review; chat messages CANNOT resolve review.
	unauthRaw, _ := json.Marshal(api.ExecutionRequestResolveRequest{
		ExecutionID: created.ExecutionID, ActionID: reviewActionID, ExpectedActionVersion: reviewActionVer, Decision: "pass",
	})
	if _, err := aliceCli.Invoke(ctx, api.Invocation{
		Operation: "execution.request.resolve",
		Request:   api.Request{Input: unauthRaw, IdempotencyKey: "k-ac-unauth-rev", ExpectedVersion: &reviewExecVer},
	}); err == nil {
		t.Fatal("unauthorized engineer resolved review request")
	}

	// Authorized reviewer resolves review via execution.request.resolve.
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		raw, _ := json.Marshal(api.ExecutionRequestResolveRequest{
			ExecutionID: created.ExecutionID, ActionID: insp.Actions[1].ActionID, ExpectedActionVersion: insp.Actions[1].Version, Decision: "pass",
		})
		ev := insp.Version
		_, err := reviewerCli.Invoke(ctx, api.Invocation{
			Operation: "execution.request.resolve",
			Request:   api.Request{Input: raw, IdempotencyKey: "k-ac-rev-pass", ExpectedVersion: &ev},
		})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("reviewer resolve: %v", err)
		}
		return true
	})
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: created.ExecutionID}, "", nil), &insp)
		return insp.State == "succeeded"
	})

	// 6. Send ANOTHER successful chat turn AFTER implementation completes.
	ack3, err := aliceCli.PublishThreadFrame(ctx, client.ThreadPublishOptions{
		ProjectID: string(projID), ThreadID: created.ThreadID,
		Request: api.ThreadPublishRequest{
			ID:       "frm-ac-post-impl",
			Kind:     api.ThreadKindPrompt,
			Mentions: []string{"@service/coder"},
			Body:     "Ready for verification?",
		},
	})
	if err != nil || len(ack3.Turns) != 1 {
		t.Fatalf("post-impl chat publish = (%+v, %v); want 1 turn", ack3, err)
	}
	coderTurn3 := ack3.Turns[0].TurnID
	var coderClaim3 api.TurnClaimResult
	eventually(t, 5*time.Second, func() bool {
		c, err := client.TurnClaim(ctx, coderCli, api.TurnClaimRequest{TurnID: coderTurn3})
		if err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				return false
			}
			t.Fatalf("coder claim 3: %v", err)
		}
		coderClaim3 = c
		return true
	})
	if _, err := client.TurnComplete(ctx, coderCli, api.TurnCompleteRequest{
		TurnID: coderTurn3, Attempt: coderClaim3.Turn.Attempt, ClaimToken: coderClaim3.ClaimToken, Body: "Yes, candidate is ready.",
	}); err != nil {
		t.Fatalf("coder complete 3: %v", err)
	}

	// Verify chat turns NEVER altered pipeline selection, inputs, initiator, current execution,
	// execution history, or thread lifecycle state, and created ZERO synthetic pipelines/executions!
	var afterChat api.ThreadReadResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.read", api.ThreadReadRequest{ThreadID: created.ThreadID}, "", nil), &afterChat)
	if afterChat.SelectedPipeline != beforeChat.SelectedPipeline ||
		afterChat.Initiator != beforeChat.Initiator ||
		afterChat.CurrentExecution != created.ExecutionID ||
		len(afterChat.ExecutionHistory) != 1 ||
		afterChat.Inputs["branch"] != "feat/x" ||
		afterChat.State != "open" {
		t.Fatalf("chat mutated thread invariants: before=%+v after=%+v", beforeChat, afterChat)
	}

	var pipeList api.PipelineListResult
	_ = json.Unmarshal(invoke(t, aliceCli, "pipeline.list", api.PipelineListRequest{ProjectID: string(projID)}, "", nil), &pipeList)
	if len(pipeList.Pipelines) != 2 {
		t.Fatalf("pipeline count = %d; want exactly 2 (implement + verify, zero synthetic chat pipelines)", len(pipeList.Pipelines))
	}
	var execList api.ExecutionListResult
	_ = json.Unmarshal(invoke(t, aliceCli, "execution.list", api.ExecutionListRequest{ProjectID: string(projID), ThreadID: created.ThreadID}, "", nil), &execList)
	if len(execList.Executions) != 1 {
		t.Fatalf("execution count before verify = %d; want 1 (zero chat executions)", len(execList.Executions))
	}

	// 7. Resolve `implement.candidate` from the thread's current implementation execution
	// and start verification consuming that exact candidate!
	var implDone api.ExecutionInspectResult
	_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: afterChat.CurrentExecution}, "", nil), &implDone)
	gotCandidate := implDone.Actions[0].Outputs["candidate"]
	if gotCandidate != candidateSHA {
		t.Fatalf("implement.candidate output = %q; want %q", gotCandidate, candidateSHA)
	}

	lv := afterChat.LifecycleVersion
	var verifyStarted api.ThreadStartResult
	_ = json.Unmarshal(invoke(t, aliceCli, "thread.start", api.ThreadStartRequest{
		ThreadID:   created.ThreadID,
		PipelineID: verifyPipe.PipelineID,
		Inputs:     map[string]string{"candidate": gotCandidate},
	}, "k-ac-verify", &lv), &verifyStarted)
	verifyExecID := id.ExecutionID(verifyStarted.ExecutionID)
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: verifyStarted.ExecutionID}, "", nil), &insp)
		return insp.State == "running" && insp.Inputs["candidate"] == candidateSHA
	})
	rt.release(verifyExecID, 0)
	eventually(t, 5*time.Second, func() bool {
		var insp api.ExecutionInspectResult
		_ = json.Unmarshal(invoke(t, aliceCli, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: verifyStarted.ExecutionID}, "", nil), &insp)
		return insp.State == "succeeded"
	})
}
