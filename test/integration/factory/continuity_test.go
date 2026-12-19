//go:build integration

package factorytest

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/optimiware/kodema/api"
	shelloidc "github.com/optimiware/kodema/internal/adapter/integration/oidc"
	identityfixture "github.com/optimiware/kodema/test/support/boundaries/identity"
	"github.com/optimiware/kodema/test/support/factory"
)

// These are infrastructure probes, using ordinary work branches. Managed
// publication, revision numbers and adoption belong to the journey tests.
func TestFactoryLiveContinuity(t *testing.T) {
	h := startGitHarnessWith(t, factory.WithLiveGit())
	g := h.git
	repo := g.ProjectRepository
	base := g.RefCommit(t, repo, gitMainRef)
	if base == "" {
		t.Fatal("missing seeded main")
	}
	bob := h.OIDC.Mint(t, identityfixture.TokenSpec{Subject: "bob"})
	principal, err := shelloidc.PrincipalIDFor(h.OIDC.Issuer, "bob")
	if err != nil {
		t.Fatal(err)
	}
	h.MustREST(h.AdminToken, "membership.grant", api.MembershipGrantRequest{
		ProjectID: factory.ProjectID, PrincipalID: string(principal), Roles: []string{"engineer"},
	}, nil, "grant-bob")
	alice := h.engineerToken
	aliceDir := h.clone(t, alice, repo, "alice")
	bobDir := h.clone(t, bob, repo, "bob")
	moved := h.commit(t, aliceDir, "independent target")
	if _, code := h.push(aliceDir, alice, "HEAD:refs/heads/work/seed"); code != 0 {
		t.Fatal("Alice push refused")
	}
	g.SetRef(t, repo, gitMainRef, moved)
	// Bob's checkout predates the move: create a divergent work tip and
	// revoke the still-unexpired OIDC session's sole membership.
	divergent := h.commit(t, bobDir, "divergent")
	if _, code := h.push(bobDir, bob, "HEAD:"+gitWorkRef); code != 0 {
		t.Fatal("Bob push refused")
	}
	version := h.membershipVersion(t, string(principal))
	h.MustREST(h.AdminToken, "membership.revoke", api.MembershipRevokeRequest{
		ProjectID: factory.ProjectID, PrincipalID: string(principal),
	}, &version, "revoke-bob")
	if _, code := g.Clone(t, bob, repo, filepath.Join(t.TempDir(), "revoked")); code == 0 {
		t.Fatal("revoked Bob still has read access")
	}
	h.clone(t, h.ReviewerToken, repo, "reviewer")
	if _, code := h.push(bobDir, h.ReviewerToken, "HEAD:refs/heads/work/reviewer"); code == 0 {
		t.Fatal("reviewer wrote a work ref")
	}
	g.Restart(t)
	h.RestartController()
	if g.RefCommit(t, repo, gitWorkRef) != divergent {
		t.Fatal("lost divergent tip")
	}

	const agent = "agent-a"
	created := decodeResult[api.ServiceCreateResult](h.Harness, h.MustREST(h.ProjectToken, "service.create", api.ServiceCreateRequest{
		ProjectID: factory.ProjectID, ServiceID: agent, Roles: []string{"engineer"}, Capabilities: []string{"agent"},
	}, nil, "create-agent"))
	issued := decodeResult[api.ServiceCredentialIssueResult](h.Harness, h.MustREST(h.ProjectToken, "service.credential.issue", api.ServiceCredentialIssueRequest{
		ServiceID: agent, TTLSeconds: 3600,
	}, &created.Version, "issue-agent"))
	if issued.Token == nil {
		t.Fatal("no service credential")
	}
	token := *issued.Token
	const ref = "refs/heads/work/continuation"
	commands, err := g.WorkloadContinuationCommands(t, ref)
	if err != nil {
		t.Fatal(err)
	}
	yaml := marshalPipeline(t, pipelineDoc{Actions: []pipelineActionDoc{
		{Name: "implement", Request: "service/" + agent, Subject: map[string]any{"checkout": map[string]string{"from": "inputs.expected_base"}}, Outputs: []string{"candidate"}},
		{Name: "continue", Image: g.EnsureWorkloadImage(t).RunnableReference, Commands: commands},
	}})
	applied := h.applyPipeline("continuity", append([]byte("inputs: [repository, {key: expected_base, default: auto}]\n"), yaml...))
	start := api.PipelineStartRequest{ProjectID: factory.ProjectID, PipelineID: applied.PipelineID, Inputs: map[string]string{"repository": g.ProjectResourceID}}
	run := decodeResult[api.PipelineStartResult](h.Harness, h.MustREST(alice, "pipeline.start", start, &applied.Version, "live"))
	pending := h.waitActionRunning(t, run.ExecutionID, "implement")
	if pending.Inputs["expected_base"] != moved {
		t.Fatal("admission missed independent target move")
	}
	action := actionByName(t, pending, "implement")
	if action.Assignment != "service/"+agent || action.Subject == nil || len(action.Subject.Fields) != 1 || action.Subject.Fields[0].Value != moved {
		t.Fatal("service assignment did not carry the live target")
	}
	g.SetRef(t, repo, gitMainRef, base)
	dir := g.ColdCheckout(t, token, repo, action.Subject.Fields[0].Value)
	candidate := h.commit(t, dir, "service candidate")
	if _, code := h.push(dir, token, "HEAD:"+ref); code != 0 {
		t.Fatal("service push refused")
	}
	entry := h.waitJournal(t, ref, candidate)
	verified := h.verificationByID(t, entry.VerificationID)
	event := h.waitReportEvent(t, entry.VerificationID)
	if verified.ActorID != agent || verified.Result != "approved" || verified.BindingID != g.ProjectBindingID ||
		event.SourcePrincipal != g.ServiceID || event.SubjectID != g.ProjectResourceID || event.CausationID != entry.VerificationID || event.ReportType != "git.ref.updated" {
		t.Fatal("service update lacks verified report linkage")
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	if parents := g.CommitParents(t, repo, candidate); len(parents) != 1 || parents[0] != moved {
		t.Fatal("service used the new default tip instead of the admitted commit")
	}
	h.MustREST(token, "execution.request.resolve", api.ExecutionRequestResolveRequest{
		ExecutionID: run.ExecutionID, ActionID: action.ActionID, ExpectedActionVersion: action.Version,
		Decision: "pass", Outputs: map[string]string{"candidate": candidate},
	}, &pending.Version, "service-result")
	h.waitExecutionSucceeded(t, run.ExecutionID)
	tip := g.RefCommit(t, repo, ref)
	if parents := g.CommitParents(t, repo, tip); len(parents) != 1 || parents[0] != candidate {
		t.Fatal("container did not continue exact service SHA")
	}
	update := h.waitJournal(t, ref, tip)
	if h.verificationByID(t, update.VerificationID).ExecutionID != run.ExecutionID {
		t.Fatal("wrong container actor")
	}
	h.MustREST(h.ProjectToken, "service.credential.revoke", api.ServiceCredentialRevokeRequest{
		ServiceID: agent,
	}, &issued.Version, "revoke-agent")
	if _, code := g.Clone(t, token, repo, filepath.Join(t.TempDir(), "revoked-agent")); code == 0 {
		t.Fatal("revoked service credential still reads repository")
	}
	if leaks := g.ScanCredentialLeaks(t, token, basicValue(token), alice, bob); len(leaks) > 0 {
		t.Fatal("credential leaked to fixture storage")
	}
}
