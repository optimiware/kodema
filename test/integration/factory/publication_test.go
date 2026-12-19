//go:build integration

package factorytest

import (
	"fmt"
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
	if got := read(); got.WorkRevision != 1 || got.WorkCommit != candidate || got.WorkExecutionID != start.ExecutionID || got.WorkActor == nil || got.WorkActor.ID != start.ExecutionID || got.WriterExecutionID != "" {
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
actions:
  - name: implement
    request: service/agent-a
    subject: {mode: implement}
    outputs: [candidate, summary_key]
    publishes_revision: {commit: candidate, summary: summary_key}
  - name: review
    request: role/reviewer
    subject:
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
	h.MustREST(h.ReviewerToken, "execution.request.resolve", api.ExecutionRequestResolveRequest{
		ExecutionID: start.ExecutionID, ActionID: a.ActionID, ExpectedActionVersion: a.Version, Decision: "revise", Note: "add a test",
	}, nil, "revise")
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
	}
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
		step := actionByName(t, run, "implement")
		decision, sha := "pass", candidate
		switch mode {
		case "reject":
			decision = "fail"
		case "advance":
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
	g.SetRef(t, g.ProjectRepository, thread.WorkRef, thread.BaseCommit)
	if pass() != first || read().WorkRevision != 2 {
		t.Fatal("lost service receipt or repeated publication")
	}
}
