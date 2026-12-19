//go:build integration

package factorytest

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/test/support/factory"
)

// Use a held Podman workload so the test can separate the managed push,
// output PUT, controller restart and runtime-confirmed exit deterministically.
func TestFactoryContainerPublication(t *testing.T) {
	h := startGitHarnessWith(t, factory.WithLiveGit())
	g := h.git
	build := h.applyPipeline("publish-container", []byte(fmt.Sprintf(`writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    image: %s
    timeout: 20m
    commands: ['while [ ! -e /workspace/git-release ]; do sleep 1; done']
    outputs: [commit]
    publishes_revision: {commit: commit}
  - name: test
    image: %s
    commands: ['exit 1']
    checks_revision: {from: implement.outputs.commit}
`, g.EnsureWorkloadImage(t).RunnableReference, g.EnsureWorkloadImage(t).RunnableReference)))
	start := decodeResult[api.ThreadCreateAndStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.create_and_start", api.ThreadCreateAndStartRequest{
		ProjectID: factory.ProjectID, PipelineID: build.PipelineID, Title: "container",
		ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "publish", RepositoryResourceID: g.ProjectResourceID, TargetRef: gitMainRef},
	}, nil, "build"))
	read := func() api.ThreadReadResult {
		return decodeResult[api.ThreadReadResult](h.Harness, h.MustREST(h.engineerToken, "thread.read", api.ThreadReadRequest{ThreadID: start.ThreadID}, nil, ""))
	}
	var container string
	h.Eventually(t, time.Minute, func() bool {
		var err error
		container, err = h.RunningExecutionContainer(t.Context(), start.ExecutionID)
		return err == nil && container != ""
	})
	token, err := h.ExecutionCredential(t.Context(), start.ExecutionID, "implement")
	if err != nil {
		t.Fatal(err)
	}
	token = strings.TrimSpace(token)
	thread := read()
	dir := g.ColdCheckout(t, token, g.ProjectRepository, thread.CheckoutCommit)
	candidate := h.commit(t, dir, "managed container update")
	pending := h.waitActionRunning(t, start.ExecutionID, "implement")
	action := actionByName(t, pending, "implement")
	option := fmt.Sprintf("--push-option=kodema.work=%s:%s:%d", start.ExecutionID, action.ActionID, action.Version)
	if msg, code := h.push(dir, token, option, "--force-with-lease="+thread.WorkRef+":", candidate+":"+thread.WorkRef); code != 0 {
		t.Fatalf("managed push: %d %s", code, msg)
	}
	entry := h.waitJournal(t, thread.WorkRef, candidate)
	h.waitReportEvent(t, entry.VerificationID)
	pending = h.waitActionRunning(t, start.ExecutionID, "implement")
	h.MustREST(token, "execution.action.outputs", api.ExecutionActionOutputsRequest{ExecutionID: start.ExecutionID, ActionID: action.ActionID, Outputs: map[string]string{"commit": candidate}}, &pending.Version, "staged")
	h.RestartController()
	if got := read(); got.WorkCommit != "" || got.WorkRevision != 0 {
		t.Fatal("staging published")
	}
	if err := h.TouchContainerFile(t.Context(), container, gitWorkloadReleasePath); err != nil {
		t.Fatal(err)
	}
	terminal := h.waitExecutionTerminal(t, start.ExecutionID)
	if terminal.State != "failed" || terminal.Actions[0].State != "succeeded" || terminal.Actions[1].State != "failed" {
		t.Fatalf("wrong progression %+v %+v", terminal.Actions, terminal.Failure)
	}
	if got := read(); got.WorkRevision != 1 || got.WorkCommit != candidate || got.WorkExecutionID != start.ExecutionID || got.WorkActor == nil || got.WorkActor.ID != start.ExecutionID || got.WriterExecutionID != "" ||
		len(got.Checks) != 1 || got.Checks[0].Status != "failed" || !got.Checks[0].Current || got.Checks[0].WorkCommit != candidate {
		t.Fatalf("lost publication after failed check: %+v", got)
	}
}

func TestFactoryProducerPublication(t *testing.T) {
	h := startGitHarnessWith(t, factory.WithLiveGit())
	g := h.git
	const agent = "agent-a"
	created := decodeResult[api.ServiceCreateResult](h.Harness, h.MustREST(h.ProjectToken, "service.create", api.ServiceCreateRequest{
		ProjectID: factory.ProjectID, ServiceID: agent, Roles: []string{"engineer"}, Capabilities: []string{"agent"},
	}, nil, "create-agent"))
	issued := decodeResult[api.ServiceCredentialIssueResult](h.Harness, h.MustREST(h.ProjectToken, "service.credential.issue", api.ServiceCredentialIssueRequest{
		ServiceID: agent, TTLSeconds: 3600,
	}, &created.Version, "issue-agent"))
	token := *issued.Token
	build := h.applyPipeline("publish", []byte(`writes_work_ref: true
settles_thread: false
inputs:
  - {key: resource_id, from: thread.repository_resource_id, required: true}
  - {key: target_ref, from: thread.target_ref, required: true}
  - {key: expected_base, from: thread.expected_base, required: true}
actions:
  - name: implement
    request: service/agent-a
    subject: {mode: implement}
    outputs: [candidate, summary_key]
    publishes_revision: {commit: candidate, summary: summary_key}
  - name: review
    request: role/reviewer
    outputs: [report_key]
    subject:
      operation: git.ref.update
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: implement.outputs.candidate}
`))
	start := decodeResult[api.ThreadCreateAndStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.create_and_start", api.ThreadCreateAndStartRequest{
		ProjectID: factory.ProjectID, PipelineID: build.PipelineID, Title: "publication",
		ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "publish", RepositoryResourceID: g.ProjectResourceID, TargetRef: gitMainRef, AgentServiceID: agent},
	}, nil, "build"))
	read := func() api.ThreadReadResult {
		return decodeResult[api.ThreadReadResult](h.Harness, h.MustREST(h.engineerToken, "thread.read", api.ThreadReadRequest{ThreadID: start.ThreadID}, nil, ""))
	}
	pending := h.waitActionRunning(t, start.ExecutionID, "implement")
	action := actionByName(t, pending, "implement")
	thread := read()
	if thread.Pin() == nil || thread.WorkRevision != 0 || !thread.WorkRefUnborn || thread.WriterExecutionID != start.ExecutionID {
		t.Fatalf("missing reservation: %+v", thread)
	}
	dir := g.ColdCheckout(t, token, g.ProjectRepository, thread.CheckoutCommit)
	candidate := h.commit(t, dir, "managed service update")
	option := fmt.Sprintf("--push-option=kodema.work=%s:%s:%d", start.ExecutionID, action.ActionID, action.Version)
	if msg, code := h.push(dir, token, option, "--force-with-lease="+thread.WorkRef+":", candidate+":"+thread.WorkRef); code != 0 {
		t.Fatalf("managed push: %d %s", code, msg)
	}
	entry := h.waitJournal(t, thread.WorkRef, candidate)
	h.waitReportEvent(t, entry.VerificationID)
	h.RestartController()
	if got := read(); got.WorkRevision != 0 || got.WorkCommit != "" {
		t.Fatal("report or restart published unconfirmed work")
	}
	pending = h.waitActionRunning(t, start.ExecutionID, "implement")
	summary := decodeResult[api.KVPutResult](h.Harness, h.MustREST(token, "kv.put", api.KVPutRequest{ProjectID: factory.ProjectID, Text: new("summary")}, nil, "summary"))
	resolve := api.ExecutionRequestResolveRequest{ExecutionID: start.ExecutionID, ActionID: action.ActionID, ExpectedActionVersion: action.Version,
		Decision: "pass", Outputs: map[string]string{"candidate": candidate, "summary_key": "kv:sha256:" + strings.Repeat("a", 64)}}
	if _, err := h.REST(token, "execution.request.resolve", resolve, &pending.Version, "missing"); err.Code != api.CodeInvalidInput {
		t.Fatalf("missing summary: %+v", err)
	}
	resolve.Outputs["summary_key"] = summary.Key
	pass := func() api.ExecutionRequestResolveResult {
		return decodeResult[api.ExecutionRequestResolveResult](h.Harness, h.MustREST(token, "execution.request.resolve", resolve, &pending.Version, "pass"))
	}
	first := pass()
	if got := read(); got.WorkRevision != 1 || got.WorkCommit != candidate || got.WorkExecutionID != start.ExecutionID || got.WorkActionName != "implement" ||
		got.SummaryRef != summary.Key || got.WorkActor == nil || got.WorkActor.ID != agent || got.WriterExecutionID != start.ExecutionID {
		t.Fatalf("publication: %+v", got)
	}
	review := h.waitActionRunning(t, start.ExecutionID, "review")
	a := actionByName(t, review, "review")
	// The controller activates this successor independently of pass. Use
	// the request action guard, not an execution read spanning activation.
	if a.Stale == nil || *a.Stale {
		t.Fatalf("producer review: %+v", a)
	}
	note := strings.Repeat("雪", 1365) + "!"
	revise := api.ExecutionRequestResolveRequest{
		ExecutionID: start.ExecutionID, ActionID: a.ActionID, ExpectedActionVersion: a.Version, Decision: "revise", Note: note,
		Outputs: map[string]string{"report_key": summary.Key},
	}
	h.MustREST(h.ReviewerToken, "execution.request.resolve", revise, nil, "revise")
	h.MustREST(h.ReviewerToken, "execution.request.resolve", revise, nil, "revise")
	h.RestartController()
	reader := h.applyPipeline("read-revision", []byte(`writes_work_ref: false
settles_thread: false
inputs:
  - {key: candidate, from: thread.work_commit, required: true}
actions:
  - name: verify
    request: service/agent-a
    subject:
      candidate: {from: inputs.candidate}
    outputs: [candidate]
    checks_revision: {from: inputs.candidate}
`))
	after := read()
	if after.State != "open" || len(after.Revisions) != 2 || after.Revisions[0].Kind != "published" || after.Revisions[1].Kind != "bound" ||
		len(after.Checks) != 1 || after.Checks[0].Status != "failed" || after.Checks[0].ReviewedCandidate != candidate || !after.Checks[0].Current {
		t.Fatalf("review and history: %+v %+v", after.Checks, after.Revisions)
	}
	stage := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.start", api.ThreadStartRequest{
		ThreadID: start.ThreadID, PipelineID: reader.PipelineID, ThreadRunOptions: api.ThreadRunOptions{Intent: "stage"},
	}, &after.LifecycleVersion, "reader"))
	check := h.waitActionRunning(t, stage.ExecutionID, "verify")
	if check.WorkOrder == nil || check.WorkOrder.WorkExecutionID != start.ExecutionID || check.WorkOrder.WorkCommit != candidate || check.WorkOrder.SummaryRef != summary.Key {
		t.Fatal("reader lost the committed producer pin")
	}
	verify := actionByName(t, check, "verify")
	h.MustREST(token, "execution.request.resolve", api.ExecutionRequestResolveRequest{
		ExecutionID: stage.ExecutionID, ActionID: verify.ActionID, ExpectedActionVersion: verify.Version, Decision: "pass", Outputs: map[string]string{"candidate": thread.BaseCommit},
	}, nil, "check")
	h.waitExecutionSucceeded(t, stage.ExecutionID)
	if got := read(); got.WorkRevision != 1 || got.WorkCommit != candidate || got.SummaryRef != summary.Key || got.WriterExecutionID != "" || len(got.Messages) != 1 || got.WorkExecutionID != start.ExecutionID || len(got.ExecutionHistory) != 2 {
		t.Fatalf("after revise: %+v", got)
	} else if len(got.Checks) != 2 || !slices.ContainsFunc(got.Checks, func(c api.CandidateCheck) bool {
		return c.Kind == "check" && c.Status == "passed" && c.Current && c.WorkCommit == candidate && c.ExecutionID == stage.ExecutionID
	}) {
		t.Fatalf("incorrect verifier source: %+v", got.Checks)
	}
	const reviewYAML = `writes_work_ref: false
settles_thread: false
inputs:
  - {key: resource_id, from: thread.repository_resource_id, required: true}
  - {key: target_ref, from: thread.target_ref, required: true}
  - {key: expected_base, from: thread.expected_base, required: true}
  - {key: candidate, from: thread.work_commit, required: true}
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: inputs.candidate}
`
	advisory := h.applyPipeline("advisory", []byte(reviewYAML))
	governed := h.applyPipeline("governed", []byte(strings.Replace(reviewYAML, "writes_work_ref: false", "writes_work_ref: true", 1)))
	approve := func(name, pipelineID string) api.VerifyRequest {
		t.Helper()
		old := read()
		stage := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.start", api.ThreadStartRequest{
			ThreadID: start.ThreadID, PipelineID: pipelineID, ThreadRunOptions: api.ThreadRunOptions{Intent: "stage"},
		}, &old.LifecycleVersion, "start-"+name))
		req := actionByName(t, h.waitActionRunning(t, stage.ExecutionID, "review"), "review")
		pass := api.ExecutionRequestResolveRequest{
			ExecutionID: stage.ExecutionID, ActionID: req.ActionID, ExpectedActionVersion: req.Version, Decision: "pass",
		}
		if name == "reader" {
			checkLiveReview(t, h, read, pass, thread.BaseCommit, candidate)
			pass.AllowStale = true
		}
		answer := decodeResult[api.ExecutionRequestResolveResult](h.Harness, h.MustREST(h.ReviewerToken, "execution.request.resolve", pass, nil, "approve-"+name))
		if name == "reader" {
			g.SetRef(t, g.ProjectRepository, gitMainRef, thread.BaseCommit)
			// An authorized receipt hit never re-evaluates the changed target.
			h.MustREST(h.ReviewerToken, "execution.request.resolve", pass, nil, "approve-"+name)
		}
		h.waitExecutionSucceeded(t, stage.ExecutionID)
		if answer.DecisionID == "" || read().State != "open" {
			t.Fatal("intermediate review incorrectly settled or lost its decision")
		}
		return api.VerifyRequest{ActorCredential: token, ResourceID: g.ProjectResourceID, Operation: "git.ref.update", Subject: *req.Subject, Approval: "role/reviewer", DecisionID: answer.DecisionID}
	}
	ineligible := approve("reader", advisory.PipelineID)
	// Reports still name the moved target. Live Git is back at the base.
	eligible := approve("eligible", governed.PipelineID)
	gitToken := reportReplayServiceToken(t, h)
	old := read()
	pendingReview := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.start", api.ThreadStartRequest{
		ThreadID: start.ThreadID, PipelineID: advisory.PipelineID, ThreadRunOptions: api.ThreadRunOptions{Intent: "stage"},
	}, &old.LifecycleVersion, "advisory"))
	h.waitActionRunning(t, pendingReview.ExecutionID, "review")
	terminal := h.applyPipeline("publish-only", []byte(`writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    request: service/agent-a
    subject: {mode: implement}
    outputs: [candidate, summary_key]
    publishes_revision: {commit: candidate, summary: summary_key}
`))
	for _, mode := range []string{"reject", "unchanged", "advance"} {
		old := read()
		next := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.start", api.ThreadStartRequest{
			ThreadID: start.ThreadID, PipelineID: terminal.PipelineID, ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: mode, AgentServiceID: agent},
		}, &old.LifecycleVersion, "start-"+mode))
		run := h.waitActionRunning(t, next.ExecutionID, "implement")
		if run.WorkOrder == nil || run.WorkOrder.Instruction != mode || len(run.WorkOrder.Feedback) != 1 {
			t.Fatalf("missing or duplicated feedback: %+v", run.WorkOrder)
		}
		fb := run.WorkOrder.Feedback[0]
		if fb.Note != note || fb.WorkCommit != candidate || fb.WorkRevision != 1 || fb.ExecutionID != start.ExecutionID || fb.ActionName != "review" ||
			fb.Author.Kind != "human" || len(fb.References) != 1 || fb.References[0] != summary.Key {
			t.Fatal("wrong feedback subject, author, report or UTF-8 note")
		}
		step := actionByName(t, run, "implement")
		decision, sha := "pass", candidate
		switch mode {
		case "reject":
			decision = "fail"
		case "advance":
			if got := decodeResult[api.VerifyResponse](h.Harness, h.MustREST(gitToken, "actor.verify", eligible, nil, "exact")); !got.Approval {
				t.Fatal("exact C1 decision refused")
			}
			if _, err := h.REST(gitToken, "actor.verify", ineligible, nil, "reader-pass"); err.Code != api.CodeForbidden {
				t.Fatalf("reader authority: %v", err.Code)
			}
			sha = h.commit(t, dir, "second update")
			opt := fmt.Sprintf("--push-option=kodema.work=%s:%s:%d", next.ExecutionID, step.ActionID, step.Version)
			if msg, code := h.push(dir, token, opt, "--force-with-lease="+thread.WorkRef+":"+candidate, sha+":"+thread.WorkRef); code != 0 {
				t.Fatalf("second push: %d %s", code, msg)
			}
			report := h.waitJournal(t, thread.WorkRef, sha)
			h.waitReportEvent(t, report.VerificationID)
		}
		h.MustREST(token, "execution.request.resolve", api.ExecutionRequestResolveRequest{
			ExecutionID: next.ExecutionID, ActionID: step.ActionID, ExpectedActionVersion: step.Version, Decision: decision, Outputs: map[string]string{"candidate": sha},
		}, nil, "answer-"+mode)
		got := read()
		if got.WriterExecutionID != "" || got.WorkCommit != sha {
			t.Fatalf("terminal %s: %+v", mode, got)
		}
		if mode == "advance" {
			if got.WorkRevision != 2 || got.SummaryRef != "" || got.WorkExecutionID != next.ExecutionID {
				t.Fatal("new publication inherited previous summary or producer")
			}
		} else if got.WorkRevision != 1 || got.SummaryRef != summary.Key || got.WorkExecutionID != start.ExecutionID {
			t.Fatalf("%s changed publication", mode)
		}
	}
	for _, check := range read().Checks {
		if check.Current || check.WorkRevision != 1 || check.StaleReason != "stale_candidate" {
			t.Fatalf("inherited C1 result: %+v", check)
		}
	}
	stale := actionByName(t, h.waitActionRunning(t, pendingReview.ExecutionID, "review"), "review")
	if stale.Stale == nil || !*stale.Stale || stale.StaleReason != "stale_candidate" || stale.CurrentRefCommit != "" {
		t.Fatalf("inspection: %+v", stale)
	}
	inbox := decodeResult[api.ThreadInboxResult](h.Harness, h.MustREST(h.ReviewerToken, "thread.inbox", api.ThreadInboxRequest{ProjectID: factory.ProjectID}, nil, ""))
	if len(inbox.Items) != 1 || inbox.Items[0].ActionID != stale.ActionID || inbox.Items[0].StaleReason != "stale_candidate" || !inbox.Items[0].Stale {
		t.Fatalf("inbox: %+v", inbox)
	}
	for _, tip := range []string{thread.BaseCommit, candidate} {
		g.SetRef(t, g.ProjectRepository, gitMainRef, tip)
		for _, allow := range []bool{false, true} {
			if _, err := h.REST(h.ReviewerToken, "execution.request.resolve", api.ExecutionRequestResolveRequest{
				ExecutionID: pendingReview.ExecutionID, ActionID: stale.ActionID, ExpectedActionVersion: stale.Version, Decision: "pass", AllowStale: allow,
			}, nil, "override"); err.Code != api.CodeVersionConflict || err.Details == nil || err.Details.Reason != "stale_candidate" ||
				err.Details.CurrentRefCommit != "" || err.Details.WorkRevision == nil || *err.Details.WorkRevision != 2 || err.Details.RecordedWorkCommit == nil || *err.Details.RecordedWorkCommit != read().WorkCommit {
				t.Fatalf("stale pass: %+v", err)
			}
		}
	}
	g.SetRef(t, g.ProjectRepository, gitMainRef, thread.BaseCommit)
	currentApproval := approve("current", governed.PipelineID)
	old = read()
	fresh := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(h.engineerToken, "thread.start", api.ThreadStartRequest{
		ThreadID: start.ThreadID, PipelineID: terminal.PipelineID, ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "inspect C2", AgentServiceID: agent},
	}, &old.LifecycleVersion, "fresh"))
	if order := h.waitActionRunning(t, fresh.ExecutionID, "implement").WorkOrder; order == nil || order.WorkRevision != 2 || len(order.Feedback) != 0 {
		t.Fatal("C1 feedback leaked to C2")
	}
	if _, err := h.REST(gitToken, "actor.verify", eligible, nil, "obsolete"); err.Code != api.CodeVersionConflict && err.Code != api.CodeForbidden {
		t.Fatalf("obsolete decision: %v", err.Code)
	}
	if result := decodeResult[api.VerifyResponse](h.Harness, h.MustREST(gitToken, "actor.verify", currentApproval, nil, "current")); !result.Approval {
		t.Fatal("current C2 review refused")
	}
	binding := h.readBinding(t, g.ProjectBindingID)
	binding.Metadata["repository"] = "project-i04/remapped"
	h.MustREST(h.ProjectToken, "resource.binding.update", api.ResourceBindingUpdateRequest{
		BindingID: binding.BindingID, ResourceID: binding.ResourceID, EnforcingService: binding.EnforcingService, TrustedOrigins: binding.TrustedOrigins,
		Operations: binding.Operations, ReportableEvents: binding.ReportableEvents, Metadata: binding.Metadata,
	}, &binding.Version, "remap")
	if _, err := h.REST(gitToken, "actor.verify", currentApproval, nil, "remapped"); err.Code != api.CodeVersionConflict && err.Code != api.CodeForbidden {
		t.Fatalf("remapped approval: %v", err.Code)
	}
	g.SetRef(t, g.ProjectRepository, thread.WorkRef, thread.BaseCommit)
	if pass() != first || read().WorkRevision != 2 {
		t.Fatal("lost service receipt or repeated publication")
	}
}

func checkLiveReview(t *testing.T, h *gitHarness, read func() api.ThreadReadResult, pass api.ExecutionRequestResolveRequest, base, candidate string) {
	t.Helper()
	g := h.git
	gitToken := reportReplayServiceToken(t, h)
	move := func(old, next, key string) api.ReportRequest {
		t.Helper()
		subject := api.Subject{Fields: []api.SubjectField{
			{Name: "operation", Kind: "string", Value: "git.ref.update"}, {Name: "resource", Kind: "string", Value: g.ProjectResourceID},
			{Name: "ref", Kind: "string", Value: gitMainRef}, {Name: "expected_base", Kind: "string", Value: old}, {Name: "candidate", Kind: "string", Value: next},
		}}
		proof := decodeResult[api.VerifyResponse](h.Harness, h.MustREST(gitToken, "actor.verify", api.VerifyRequest{
			ResourceID: g.ProjectResourceID, Operation: "git.ref.update", Subject: subject, ActorCredential: h.engineerToken,
		}, nil, "observe-"+key))
		g.SetRef(t, g.ProjectRepository, gitMainRef, next)
		return api.ReportRequest{VerificationID: proof.VerificationID, ResourceID: g.ProjectResourceID, SourceEventID: key, Operation: "git.ref.update", Subject: subject, EventType: "git.ref.updated"}
	}
	first := move(base, candidate, "forward")
	second := move(candidate, base, "backward")
	for _, report := range []api.ReportRequest{second, first, first} {
		h.MustREST(gitToken, "resource.report", report, nil, report.SourceEventID)
	}
	assert := func(reason, tip string) {
		t.Helper()
		a := actionByName(t, h.waitActionRunning(t, pass.ExecutionID, "review"), "review")
		if a.Stale == nil || *a.Stale != (reason != "") || a.StaleReason != reason || a.CurrentRefCommit != tip {
			t.Fatalf("inspection: %+v", a)
		}
		inbox := decodeResult[api.ThreadInboxResult](h.Harness, h.MustREST(h.ReviewerToken, "thread.inbox", api.ThreadInboxRequest{ProjectID: factory.ProjectID}, nil, ""))
		if len(inbox.Items) != 1 || inbox.Items[0].ActionID != a.ActionID || inbox.Items[0].StaleReason != reason || inbox.Items[0].CurrentRefCommit != tip {
			t.Fatalf("inbox: %+v", inbox)
		}
		if !slices.ContainsFunc(read().Checks, func(c api.CandidateCheck) bool {
			return c.ExecutionID == pass.ExecutionID && c.Current == (reason == "") && c.StaleReason == reason && c.ExpectedBase == base
		}) {
			t.Fatalf("thread missing %q review", reason)
		}
	}
	assert("", "")
	g.SetRef(t, g.ProjectRepository, gitMainRef, strings.Repeat("0", 40))
	assert("unavailable", "")
	pass.AllowStale = true
	if _, err := h.REST(h.ReviewerToken, "execution.request.resolve", pass, nil, "offline"); err.Code != api.CodeDependencyUnavailable || err.Details != nil {
		t.Fatalf("unavailable: %+v", err)
	}
	g.SetRef(t, g.ProjectRepository, gitMainRef, candidate)
	assert("target_moved", candidate)
	pass.AllowStale = false
	if _, err := h.REST(h.ReviewerToken, "execution.request.resolve", pass, nil, "moved"); err.Code != api.CodeVersionConflict || err.Details == nil || err.Details.Reason != "target_moved" || err.Details.CurrentRefCommit != candidate {
		t.Fatalf("moved: %+v", err)
	}
}
