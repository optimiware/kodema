//go:build integration

package factorytest

import (
	"fmt"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	shelloidc "github.com/optimiware/kodema/internal/adapter/integration/oidc"
	identityfixture "github.com/optimiware/kodema/test/support/boundaries/identity"
	"github.com/optimiware/kodema/test/support/factory"
)

// Race the first bind through two HTTP callers. Keep the winning container
// alive through restart, then hold its actual Libpod stop during supersession.
func TestFactoryThreadWorkspaceRace(t *testing.T) {
	gate := factory.NewStopGate()
	h := startGitHarnessWith(t, factory.WithLiveGit(), factory.WithStopGate(gate))
	defer gate.Release()
	g := h.git
	token := h.engineerToken
	build := h.applyPipeline("race", []byte(fmt.Sprintf(`writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    image: %s
    timeout: 5m
    commands: ['while [ ! -e /workspace/git-release ]; do sleep 1; done']
    outputs: [commit]
    publishes_revision: {commit: commit}
`, g.EnsureWorkloadImage(t).RunnableReference)))
	thread := decodeResult[api.ThreadCreateResult](h.Harness, h.MustREST(token, "thread.create", api.ThreadCreateRequest{
		ProjectID: factory.ProjectID, Title: "Two concurrent first writers",
	}, nil, "create"))
	request := api.ThreadStartRequest{ThreadID: thread.ThreadID, PipelineID: build.PipelineID,
		ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "Start", RepositoryResourceID: g.ProjectResourceID, TargetRef: gitMainRef}}
	// A still-valid OIDC session and cached lifecycle grant no authority
	// after revocation, even before another writer has changed the thread.
	bob := h.OIDC.Mint(t, identityfixture.TokenSpec{Subject: "bob"})
	principal, err := shelloidc.PrincipalIDFor(h.OIDC.Issuer, "bob")
	if err != nil {
		t.Fatal(err)
	}
	h.MustREST(h.AdminToken, "membership.grant", api.MembershipGrantRequest{ProjectID: factory.ProjectID, PrincipalID: string(principal), Roles: []string{"engineer"}}, nil, "grant")
	h.MustREST(bob, "thread.read", api.ThreadReadRequest{ThreadID: thread.ThreadID}, nil, "")
	version := h.membershipVersion(t, string(principal))
	h.MustREST(h.AdminToken, "membership.revoke", api.MembershipRevokeRequest{ProjectID: factory.ProjectID, PrincipalID: string(principal)}, &version, "revoke")
	if _, refusal := h.REST(bob, "thread.start", request, &thread.LifecycleVersion, "revoked"); refusal.Code != api.CodeUnauthenticated || refusal.Details != nil {
		t.Fatalf("revoked engineer: %+v", refusal)
	}
	type outcome struct {
		key    string
		result api.Result
		err    api.Error
	}
	begin := make(chan struct{})
	results := make(chan outcome, 2)
	for _, key := range []string{"one", "two"} {
		go func() {
			<-begin
			result, err := h.REST(token, "thread.start", request, &thread.LifecycleVersion, key)
			results <- outcome{key, result, err}
		}()
	}
	close(begin)
	winner, loser := <-results, <-results
	if winner.err.Code != "" {
		winner, loser = loser, winner
	}
	// The companion uses TryLock while installing the first-bind fence.
	// If it was busy, the unchanged losing key must now conflict (not replay
	// or start a second execution) once the successful response is in hand.
	if loser.err.Code == api.CodeDependencyUnavailable {
		t.Logf("contested first observation: %s; retrying original losing key", loser.err.Code)
		_, loser.err = h.REST(token, "thread.start", request, &thread.LifecycleVersion, loser.key)
	}
	if winner.err.Code != "" || loser.err.Code != api.CodeVersionConflict {
		t.Fatalf("first writers: %+v / %+v", winner.err, loser.err)
	}
	first := decodeResult[api.ThreadStartResult](h.Harness, winner.result)
	h.Eventually(t, time.Minute, func() bool {
		container, err := h.RunningExecutionContainer(t.Context(), first.ExecutionID)
		return err == nil && container != ""
	})
	h.RestartController()
	g.RestartDuring(t, func() {
		replay := h.MustREST(token, "thread.start", request, &thread.LifecycleVersion, winner.key)
		if decodeResult[api.ThreadStartResult](h.Harness, replay) != first {
			t.Fatal("lost response replay changed admission with Git offline")
		}
		changed := request
		changed.ExpectedWorkCommit = new("")
		if _, err := h.REST(token, "thread.start", changed, &thread.LifecycleVersion, winner.key); err.Code != api.CodeChangedIdempotencyContent {
			t.Fatalf("changed guard: %+v", err)
		}
	})
	for key, want := range map[string]int64{winner.key: 1, loser.key: 0} {
		if n, err := h.ReceiptCount(t.Context(), key); err != nil || n != want {
			t.Fatalf("receipts for %s: %d, want %d (%v)", key, n, want, err)
		}
	}
	cur := decodeResult[api.ThreadReadResult](h.Harness, h.MustREST(token, "thread.read", api.ThreadReadRequest{ThreadID: thread.ThreadID}, nil, ""))
	if len(cur.Revisions) != 1 || len(cur.ExecutionHistory) != 1 || cur.WriterExecutionID != first.ExecutionID {
		t.Fatalf("expected one binding and writer: %+v", cur)
	}
	gate.Arm()
	next := decodeResult[api.ThreadRestartResult](h.Harness, h.MustREST(token, "thread.restart", api.ThreadRestartRequest{ThreadID: thread.ThreadID, Reason: "supersede"}, &cur.LifecycleVersion, "restart"))
	select {
	case <-gate.Reached():
	case <-time.After(time.Minute):
		t.Fatal("predecessor did not reach stop barrier")
	}
	view, ok := h.inspectExecution(t, next.ExecutionID)
	if !ok || view.State != "queued" || view.Actions[0].State != "pending" {
		t.Fatalf("dispatch before confirmed stop: %+v", view)
	}
	gate.Release()
	if old := h.waitExecutionTerminal(t, first.ExecutionID); old.State != "cancelled" {
		t.Fatal("predecessor not cancelled")
	}
	h.waitActionRunning(t, next.ExecutionID, "implement")
	cancelProtectedRefExecution(t, h, next.ExecutionID)
	h.waitExecutionTerminal(t, next.ExecutionID)
}
