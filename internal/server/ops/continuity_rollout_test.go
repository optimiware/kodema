package opsapp_test

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Exercise the composed router against a real selected pipeline. Dropping an
// option would silently start work, supersede a writer or poison the key.
func TestContinuityRolloutRejectsBeforeAdmission(t *testing.T) {
	h := newHarness(t)
	pipelineID := applyPipeline(t, h)
	project := map[string]string{"project": testProject}
	created, err := h.invoke(t, testToken, "thread.create", jsonBody(t, map[string]any{"title": "legacy", "pipeline_id": pipelineID}), project)
	if err != nil {
		t.Fatal(err)
	}
	var task api.ThreadCreateResult
	decodeResult(t, created, &task)
	thread := map[string]string{"thread": task.ThreadID}
	for _, input := range []string{`{"intent":"build","instruction":"one"}`, `{"intent":"build","references":[],"instruction":"one"}`, `{"intent":"build","instruction":"one","expected_work_commit":""}`, `{"intent":"build","instruction":"one","expected_work_revision":0}`} {
		_, err = h.invokeVersion(t, testToken, "thread.start", input, task.LifecycleVersion, thread)
		requireRolloutRefusal(t, err)
	}
	_, err = h.invoke(t, testToken, "thread.create_and_start", jsonBody(t, map[string]any{"title": "new", "intent": "build", "instruction": "one", "pipeline_id": pipelineID}), project)
	requireRolloutRefusal(t, err)
	run, err := h.invokeVersion(t, testToken, "thread.start", `{}`, task.LifecycleVersion, thread)
	if err != nil {
		t.Fatalf("legacy start after refusal: %v", err)
	}
	var start api.ThreadStartResult
	decodeResult(t, run, &start)
	_, err = h.invokeVersion(t, testToken, "thread.restart", `{"expected_work_commit":"","reason":"audit"}`, start.LifecycleVersion, thread)
	if class, _ := fault.ClassOf(err); class != fault.InvalidInput {
		t.Fatalf("generic restart accepted a coding guard: %v", err)
	}
	read, err := h.invoke(t, testToken, "thread.read", `{}`, thread)
	if err != nil {
		t.Fatal(err)
	}
	var result api.ThreadReadResult
	decodeResult(t, read, &result)
	if result.CurrentExecution != start.ExecutionID || result.LifecycleVersion != start.LifecycleVersion || len(result.ExecutionHistory) != 1 || result.Pin() != nil {
		t.Fatalf("legacy writer changed: %+v", result)
	}
}

func TestUnknownAttemptCannotStartSandboxOrVerify(t *testing.T) {
	h := newHarness(t)
	setUpVerifyBinding(t, h)
	attempt := &api.WorkAttempt{ExecutionID: "e", ActionID: "a", ExpectedActionVersion: 2}
	_, err := h.invoke(t, "token-service", "pipeline.start", jsonBody(t, api.PipelineStartRequest{
		WorkAttempt: attempt, YAML: []byte("actions:\n  - name: run\n    image: " + pinnedImage + "\n    commands: [echo]\n"),
	}), map[string]string{"project": testProject})
	if class, _ := fault.ClassOf(err); class != fault.NotFound {
		t.Fatalf("unknown sandbox parent: %v", err)
	}
	body := jsonBody(t, api.VerifyRequest{
		WorkAttempt: attempt, ActorCredential: "actor-execution", ResourceID: "resource-1", Operation: "git.ref.update",
		Subject: api.Subject{Fields: []api.SubjectField{
			{Name: "operation", Kind: "string", Value: "git.ref.update"}, {Name: "resource", Kind: "string", Value: "resource-1"},
			{Name: "ref", Kind: "string", Value: "refs/heads/work/t"}, {Name: "expected_base", Kind: "string", Value: ""},
			{Name: "candidate", Kind: "string", Value: strings.Repeat("a", 40)},
		}},
	})
	_, err = h.invoke(t, "token-service", "actor.verify", body, nil)
	if class, _ := fault.ClassOf(err); class != fault.Unauthenticated {
		t.Fatalf("unknown credential: %v", err)
	}
	// The claimed parent locator never replaces the server-resolved child.
	verifier := &capturingVerifier{}
	h.actorActions = &recordingActorActions{actions: map[string]id.ActionID{"actor-execution": "child-action"}}
	h.verifierSeam = verifier
	h.buildRouter(t)
	if _, err := h.invoke(t, "token-service", "actor.verify", body, nil); err != nil {
		t.Fatal(err)
	}
	if len(verifier.attempts) != 1 || verifier.attempts[0].ActionID != "child-action" ||
		verifier.attempts[0].WorkAttempt == nil || *verifier.attempts[0].WorkAttempt != *attempt {
		t.Fatal("parent locator confused with authenticated action")
	}
}

func requireRolloutRefusal(t *testing.T, err error) {
	t.Helper()
	if class, _ := fault.ClassOf(err); class != fault.UnsupportedCapability {
		t.Fatalf("want unsupported_capability before legacy handler, got %v", err)
	}
}
