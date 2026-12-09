package opsapp_test

import (
	"context"
	"encoding/base64"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func setupGitRepoAndReport(
	t *testing.T,
	h *harness,
	scope tenancy.Scope,
	adminToken, serviceID, svcToken, resourceID, repoName, defaultBranch string,
) {
	t.Helper()
	h.seedResource(t, scope, resourceID, 1)
	if _, err := h.invoke(t, adminToken, "service.create", jsonBody(t, map[string]any{
		"service_id": serviceID,
		"roles":      []string{"engineer"},
	}), map[string]string{"project": string(scope.ProjectID)}); err != nil {
		t.Fatalf("service.create: %v", err)
	}
	h.principals.principals[svcToken] = identity.Principal{
		ID:      id.PrincipalID(serviceID),
		Kind:    identity.KindService,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}
	if _, err := h.invoke(t, adminToken, "resource.binding.register", jsonBody(t, map[string]any{
		"binding_id":        "binding-" + resourceID,
		"resource_id":       resourceID,
		"enforcing_service": serviceID,
		"trusted_origins":   []string{"https://git.example.test"},
		"operations":        []string{"git.read", "git.ref.update"},
		"reportable_events": []string{"git.ref.updated"},
		"metadata": map[string]string{
			"kind":           "git",
			"repository":     repoName,
			"default_branch": defaultBranch,
		},
	}), map[string]string{"project": string(scope.ProjectID)}); err != nil {
		t.Fatalf("resource.binding.register: %v", err)
	}
}

func reportVerifiedGitPush(
	t *testing.T,
	h *harness,
	svcToken, resourceID, sourceEventID, ref, expectedBase, candidate string,
) {
	t.Helper()
	reportSubject := api.Subject{Fields: []api.SubjectField{
		{Name: "operation", Kind: "string", Value: "git.ref.update"},
		{Name: "resource", Kind: "string", Value: resourceID},
		{Name: "ref", Kind: "string", Value: ref},
		{Name: "expected_base", Kind: "string", Value: expectedBase},
		{Name: "candidate", Kind: "string", Value: candidate},
	}}
	verified, err := h.invoke(t, svcToken, "actor.verify", jsonBody(t, api.VerifyRequest{
		ResourceID:      resourceID,
		Operation:       "git.ref.update",
		ActorCredential: "actor-engineer",
		Subject:         reportSubject,
	}), nil)
	if err != nil {
		t.Fatalf("actor.verify %s: %v", sourceEventID, err)
	}
	var verifyResult api.VerifyResponse
	decodeResult(t, verified, &verifyResult)
	if _, err := h.invoke(t, svcToken, "resource.report", jsonBody(t, api.ReportRequest{
		ResourceID:     resourceID,
		SourceEventID:  sourceEventID,
		EventType:      "git.ref.updated",
		Operation:      "git.ref.update",
		VerificationID: verifyResult.VerificationID,
		Subject:        reportSubject,
	}), nil); err != nil {
		t.Fatalf("resource.report %s: %v", sourceEventID, err)
	}
}

func TestExpectedBaseAutoSnapshotsExactSHAAndOptionalInputsOmitFromSubject(t *testing.T) {
	const (
		resourceID = "git-shop-web"
		repoName   = "shop/web"
		serviceID  = "git-svc"
		svcToken   = "token-git-svc"
		refMain    = "refs/heads/main"
		shaBase1   = "1111111111111111111111111111111111111111"
		shaHead2   = "2222222222222222222222222222222222222222"
	)

	h := newHarness(t)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	setupGitRepoAndReport(t, h, scope, testToken, serviceID, svcToken, resourceID, repoName, "main")

	unifiedPipelineYAML := `inputs:
  - repository
  - key: target_ref
    default: refs/heads/main
  - key: expected_base
    default: auto
  - key: work_branch
    required: false
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      work_branch: {from: inputs.work_branch}
`

	// 1. Before any commit exists on main (unborn branch), expected_base: auto
	// must fail cleanly with NotFound at admission time.
	_, err := h.invokeKey(t, testToken, "pipeline.start", jsonBody(t, map[string]any{
		"yaml": base64.StdEncoding.EncodeToString([]byte(unifiedPipelineYAML)),
		"inputs": map[string]string{
			"repository": resourceID,
		},
	}), "start-unborn", map[string]string{"project": testProject})
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("unborn branch admission error = %v; want not_found", err)
	}

	// 2. Push initial commit shaBase1 to refs/heads/main.
	reportVerifiedGitPush(t, h, svcToken, resourceID, "git-push-1", refMain, "", shaBase1)

	// 3. Start unified pipeline supplying ONLY repository (relying on defaults for
	// target_ref and expected_base: auto, and omitting optional work_branch).
	started, err := h.invokeKey(t, testToken, "pipeline.start", jsonBody(t, map[string]any{
		"yaml": base64.StdEncoding.EncodeToString([]byte(unifiedPipelineYAML)),
		"inputs": map[string]string{
			"repository": resourceID,
		},
	}), "start-pinned-1", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("pipeline.start with expected_base auto: %v", err)
	}
	var startResult api.PipelineStartResult
	decodeResult(t, started, &startResult)

	// Stored execution inputs MUST record the exact snapshotted SHA, NOT "auto",
	// and MUST omit work_branch.
	inspected, err := h.invoke(t, testToken, "execution.inspect", `{}`, map[string]string{"execution": startResult.ExecutionID})
	if err != nil {
		t.Fatalf("execution.inspect: %v", err)
	}
	var view api.ExecutionInspectResult
	decodeResult(t, inspected, &view)
	if view.Inputs["expected_base"] != shaBase1 {
		t.Fatalf("stored execution inputs[expected_base] = %q; want pinned SHA %q", view.Inputs["expected_base"], shaBase1)
	}
	if view.Inputs["target_ref"] != refMain {
		t.Fatalf("stored execution inputs[target_ref] = %q; want %q", view.Inputs["target_ref"], refMain)
	}
	if _, exists := view.Inputs["work_branch"]; exists {
		t.Fatalf("omitted optional input work_branch leaked into stored execution inputs: %+v", view.Inputs)
	}

	// 4. Advance refs/heads/main to shaHead2 AFTER admission, then activate the
	// request action of the already-admitted execution through the real Kernel
	// reducer. The resolved approval subject MUST remain pinned to shaBase1 (NEVER
	// dynamically re-evaluated to shaHead2!) and MUST omit work_branch cleanly.
	reportVerifiedGitPush(t, h, svcToken, resourceID, "git-push-2", refMain, shaBase1, shaHead2)

	agg, err := h.execs.Load(context.Background(), scope, id.ExecutionID(startResult.ExecutionID))
	if err != nil {
		t.Fatalf("executions.Load: %v", err)
	}
	_, commit, err := flow.Reduce(agg, flow.ActivateFact{
		ExecutionID: agg.ID,
		ActionID:    agg.Actions[0].ID,
		At:          fixedNow,
	})
	if err != nil {
		t.Fatalf("flow.Reduce(ActivateFact): %v", err)
	}
	if commit == nil || commit.Subject == nil {
		t.Fatalf("expected commit with resolved subject, got %+v", commit)
	}
	fields := commit.Subject.Fields()
	if fields["expected_base"].Literal != shaBase1 {
		t.Fatalf("approval subject expected_base = %q; want admission-pinned SHA %q (must not re-evaluate to %q)",
			fields["expected_base"].Literal, shaBase1, shaHead2)
	}
	if _, exists := fields["work_branch"]; exists {
		t.Fatalf("approval subject unexpectedly included omitted optional work_branch: %+v", fields["work_branch"])
	}

	// 5. Starting the same pipeline WITH optional work_branch supplied includes
	// work_branch in the resolved approval subject AND snapshots the newer shaHead2.
	started2, err := h.invokeKey(t, testToken, "pipeline.start", jsonBody(t, map[string]any{
		"yaml": base64.StdEncoding.EncodeToString([]byte(unifiedPipelineYAML)),
		"inputs": map[string]string{
			"repository":  repoName, // lookup by metadata["repository"] also works
			"work_branch": "refs/heads/work/fix-7",
		},
	}), "start-pinned-2", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("pipeline.start with optional work_branch: %v", err)
	}
	var startResult2 api.PipelineStartResult
	decodeResult(t, started2, &startResult2)

	agg2, err := h.execs.Load(context.Background(), scope, id.ExecutionID(startResult2.ExecutionID))
	if err != nil {
		t.Fatalf("executions.Load #2: %v", err)
	}
	_, commit2, err := flow.Reduce(agg2, flow.ActivateFact{
		ExecutionID: agg2.ID,
		ActionID:    agg2.Actions[0].ID,
		At:          fixedNow,
	})
	if err != nil {
		t.Fatalf("flow.Reduce(ActivateFact) #2: %v", err)
	}
	fields2 := commit2.Subject.Fields()
	if fields2["expected_base"].Literal != shaHead2 {
		t.Fatalf("second execution expected_base = %q; want %q", fields2["expected_base"].Literal, shaHead2)
	}
	if fields2["work_branch"].Literal != "refs/heads/work/fix-7" {
		t.Fatalf("second execution work_branch = %q; want refs/heads/work/fix-7", fields2["work_branch"].Literal)
	}
}

func TestExpectedBaseAutoTaskCreateAndRestartSnapshotsFreshHeadPerAttempt(t *testing.T) {
	const (
		resourceID = "git-api"
		serviceID  = "git-svc"
		svcToken   = "token-git-svc"
		refMain    = "refs/heads/main"
		shaBase1   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		shaHead2   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)

	h := newHarness(t)
	scope := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	setupGitRepoAndReport(t, h, scope, testToken, serviceID, svcToken, resourceID, "acme/api", "main")
	reportVerifiedGitPush(t, h, svcToken, resourceID, "git-push-1", refMain, "", shaBase1)

	pipelineYAML := `inputs:
  - repository
  - key: expected_base
    default: auto
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      expected_base: {from: inputs.expected_base}
`
	appliedRes, err := h.invokeKey(t, testToken, "pipeline.apply", jsonBody(t, map[string]any{
		"name": "deliver",
		"yaml": base64.StdEncoding.EncodeToString([]byte(pipelineYAML)),
	}), "apply-deliver", map[string]string{"project": testProject, "pipeline": "deliver"})
	if err != nil {
		t.Fatalf("pipeline.apply: %v", err)
	}
	var applied api.PipelineApplyResult
	decodeResult(t, appliedRes, &applied)

	// Create and start task with explicit auto:refs/heads/main (as --expected-base-from-ref sends).
	createdRes, err := h.invokeKey(t, testToken, "task.create_and_start", jsonBody(t, map[string]any{
		"title":       "Deliver feature",
		"pipeline_id": applied.PipelineID,
		"inputs": map[string]string{
			"repository":    resourceID,
			"expected_base": "auto:refs/heads/main",
		},
	}), "task-start-1", map[string]string{"project": testProject})
	if err != nil {
		t.Fatalf("task.create_and_start: %v", err)
	}
	var created api.TaskCreateAndStartResult
	decodeResult(t, createdRes, &created)

	exec1Raw, err := h.invoke(t, testToken, "execution.inspect", `{}`, map[string]string{"execution": created.ExecutionID})
	if err != nil {
		t.Fatalf("execution.inspect exec1: %v", err)
	}
	var exec1 api.ExecutionInspectResult
	decodeResult(t, exec1Raw, &exec1)
	if exec1.Inputs["expected_base"] != shaBase1 {
		t.Fatalf("exec1 expected_base = %q; want %q", exec1.Inputs["expected_base"], shaBase1)
	}

	// Main advances to shaHead2. Restarting the task snapshots shaHead2 into exec2
	// while exec1 remains permanently pinned to shaBase1.
	reportVerifiedGitPush(t, h, svcToken, resourceID, "git-push-2", refMain, shaBase1, shaHead2)

	restartedRes, err := h.invokeVersion(t, testToken, "task.restart", jsonBody(t, map[string]any{
		"reason": "rebase onto latest main",
	}), created.LifecycleVersion, map[string]string{"task": created.TaskID})
	if err != nil {
		t.Fatalf("task.restart: %v", err)
	}
	var restarted api.TaskRestartResult
	decodeResult(t, restartedRes, &restarted)

	exec2Raw, err := h.invoke(t, testToken, "execution.inspect", `{}`, map[string]string{"execution": restarted.ExecutionID})
	if err != nil {
		t.Fatalf("execution.inspect exec2: %v", err)
	}
	var exec2 api.ExecutionInspectResult
	decodeResult(t, exec2Raw, &exec2)
	if exec2.Inputs["expected_base"] != shaHead2 {
		t.Fatalf("exec2 expected_base = %q; want %q", exec2.Inputs["expected_base"], shaHead2)
	}

	// Re-inspect exec1: still permanently pinned to shaBase1.
	exec1AgainRaw, err := h.invoke(t, testToken, "execution.inspect", `{}`, map[string]string{"execution": created.ExecutionID})
	if err != nil {
		t.Fatalf("execution.inspect exec1 again: %v", err)
	}
	var exec1Again api.ExecutionInspectResult
	decodeResult(t, exec1AgainRaw, &exec1Again)
	if exec1Again.Inputs["expected_base"] != shaBase1 {
		t.Fatalf("exec1 expected_base changed to %q; want %q", exec1Again.Inputs["expected_base"], shaBase1)
	}
}

func TestExpectedBaseAutoEnforcesCrossProjectIsolation(t *testing.T) {
	const (
		resourceID = "git-secret-repo"
		serviceID  = "git-svc"
		svcToken   = "token-git-svc"
		refMain    = "refs/heads/main"
		shaBase1   = "cccccccccccccccccccccccccccccccccccccccc"
	)

	h := newHarness(t)
	scopeA := tenancy.Scope{TenantID: testTenant, ProjectID: testProject}
	setupGitRepoAndReport(t, h, scopeA, testToken, serviceID, svcToken, resourceID, "team/secret", "main")
	reportVerifiedGitPush(t, h, svcToken, resourceID, "git-push-1", refMain, "", shaBase1)

	// Create a second project in the same tenant and grant a separate human principal access.
	const projectB = "project-b"
	const tokenB = "token-human-b"
	scopeB := tenancy.Scope{TenantID: testTenant, ProjectID: projectB}
	if _, err := h.invokeKey(t, "token-admin", "project.create", jsonBody(t, map[string]any{
		"project_id": projectB,
		"name":       "Project B",
	}), "create-project-b", map[string]string{"tenant": testTenant}); err != nil {
		t.Fatalf("project.create: %v", err)
	}
	h.seedMembership(t, scopeB, "mem-human-b", id.PrincipalID("human-b"), 1, tenancy.RoleEngineer)
	h.principals.principals[tokenB] = identity.Principal{
		ID:      id.PrincipalID("human-b"),
		Kind:    identity.KindHuman,
		Scope:   scopeB,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
		Version: 1,
	}

	doc := `inputs:
  - repository
  - key: expected_base
    default: auto
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      expected_base: {from: inputs.expected_base}
`
	// Project B MUST NOT be able to resolve project A's repository ref HEAD.
	_, err := h.invokeKey(t, tokenB, "pipeline.start", jsonBody(t, map[string]any{
		"yaml": base64.StdEncoding.EncodeToString([]byte(doc)),
		"inputs": map[string]string{
			"repository": resourceID,
		},
	}), "cross-project-auto", map[string]string{"project": projectB})
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("cross-project expected_base: auto error = %v; want not_found", err)
	}
}
