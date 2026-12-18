package pipeline_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestInspectCodingStoredPolicy(t *testing.T) {
	for _, tc := range []struct {
		name string
		want pipeline.CodingPolicy
	}{
		{"container", pipeline.CodingPolicy{Coding: true, WritesWorkRef: true, BuildEligible: true, ProducerAction: "implement", NeedsExpectedBase: true}},
		{"service", pipeline.CodingPolicy{Coding: true, WritesWorkRef: true, BuildEligible: true, ProducerAction: "implement", ProducerServiceID: "agent-a"}},
		{"verify", pipeline.CodingPolicy{Coding: true}},
		{"delivery", pipeline.CodingPolicy{Coding: true, WritesWorkRef: true, CompletesThread: true, NeedsExpectedBase: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yaml := codingFixture(t, tc.name+".yaml")
			got, err := pipeline.InspectCoding(yaml)
			requireNoError(t, err, "inspect")
			if got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			rendered, err := pipeline.RenderPipelineYAML(yaml, pipeline.RenderOptions{})
			requireNoError(t, err, "render")
			if !bytes.Equal(rendered, yaml) {
				t.Fatal("plain YAML was rewritten")
			}
		})
	}
	plain := []byte("inputs: [work_commit]\nactions: [{name: test, image: build, commands: [run], outputs: [candidate]}]\n")
	policy, err := pipeline.InspectCoding(plain)
	requireNoError(t, err, "ordinary pipeline")
	if policy != (pipeline.CodingPolicy{WritesWorkRef: true, CompletesThread: true}) {
		t.Fatalf("names supplied coding authority: %+v", policy)
	}
}

func TestCodingAuthoringRefusals(t *testing.T) {
	const producer = `settles_thread: false
inputs: [{key: renamed, from: thread.checkout_commit}]
actions:
  - name: implement
    image: agent
    commands: [run]
    outputs: [result, note]
    publishes_revision: {commit: result, summary: note}
  - name: test
    image: check
    commands: [run]
    checks_revision: {from: implement.outputs.result}
`
	for _, tc := range []struct{ name, old, replacement string }{
		{"unknown", "thread.checkout_commit", "thread.writer_execution_id"},
		{"nested", "thread.checkout_commit", "thread.plan.ref"},
		{"interpolation", "thread.checkout_commit", `"${thread.work_commit}"`},
		{"expression", "thread.checkout_commit", "test.outputs.value"},
		{"null", "thread.checkout_commit", "null"},
		{"number", "key: renamed", "key: renamed, kind: number"},
		{"default", "key: renamed", `key: renamed, default: ""`},
		{"null-default", "key: renamed", "key: renamed, default: null"},
		{"duplicate-source", "key: renamed", "key: renamed, from: thread.base_commit"},
		{"aliases", "key: renamed", "key: renamed, name: other"},
		{"optional", "key: renamed", "key: renamed, optional: true, required: false"},
		{"string-required", "key: renamed", `key: renamed, required: "yes"`},
		{"string-writer", "inputs:", "writes_work_ref: yes\ninputs:"},
		{"string-policy", "settles_thread: false", "settles_thread: off"},
		{"duplicate-key", "inputs: [", "inputs: [renamed, "},
		{"top-level", "inputs:", "repository: redirect\ninputs:"},
		{"auto", "inputs: [", "inputs: [{key: expected_base, default: auto}, "},
		{"shadow", "key: renamed", "key: target_ref"},
		{"reader", "inputs:", "writes_work_ref: false\ninputs:"},
		{"completing", "settles_thread: false", "completes_thread: true"},
		{"no-policy", "settles_thread: false", ""},
		{"duplicate-producer", "checks_revision: {from: implement.outputs.result}", "outputs: [result]\n    publishes_revision: {commit: result}"},
		{"human-producer", "image: agent\n    commands: [run]", "request: role/reviewer\n    subject: {mode: review}"},
		{"dynamic-service", "image: agent\n    commands: [run]", "request: service/${agent}\n    subject: {mode: build}"},
		{"non-map", "{commit: result, summary: note}", "result"},
		{"null-commit", "commit: result", "commit: null"},
		{"missing-commit", "commit: result, ", ""},
		{"duplicate-commit", "summary: note", "commit: result"},
		{"unknown-field", "summary: note", "actor: note"},
		{"empty-summary", "summary: note", `summary: ""`},
		{"same-output", "summary: note", "summary: result"},
		{"undeclared-summary", "summary: note", "summary: missing"},
		{"undeclared-commit", "commit: result", "commit: candidate"},
		{"human-check", "image: check\n    commands: [run]", "request: role/reviewer\n    subject: {mode: review}"},
		{"check-self", "implement.outputs.result", "test.outputs.result"},
		{"forward", "actions:", "actions:\n  - {name: before, image: check, commands: [run], checks_revision: {from: implement.outputs.result}}"},
		{"check-producer", "image: agent", "image: agent\n    checks_revision: {from: inputs.renamed}"},
		{"check-wrong-output", "implement.outputs.result", "implement.outputs.note"},
		{"check-direct-thread", "implement.outputs.result", "thread.work_commit"},
		{"check-extra", "from: implement.outputs.result", "from: implement.outputs.result, extra: check"},
		{"check-stale-input", "implement.outputs.result", "inputs.renamed"},
		{"check-not-mapping", "{from: implement.outputs.result}", "implement.outputs.result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := strings.Replace(producer, tc.old, tc.replacement, 1)
			if doc == producer {
				t.Fatal("mutation did not apply")
			}
			_, err := pipeline.InspectCoding([]byte(doc))
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}
	for _, key := range []string{"resource_id", "resource", "repository", "repo_path", "work_ref", "work_revision", "target_ref", "expected_base"} {
		_, err := pipeline.Decode([]byte(strings.Replace(producer, "inputs: [", "inputs: ["+key+", ", 1)), pipeline.DefaultLimits)
		requireFaultClass(t, err, fault.InvalidInput)
	}
	verify := string(codingFixture(t, "verify.yaml"))
	for _, doc := range []string{
		strings.Replace(verify, "thread.work_commit, required: true", "thread.work_commit, required: false", 1),
		strings.Replace(verify, "inputs.candidate", "inputs.repo", 1),
		strings.Replace(verify, "inputs.candidate", "other.outputs.candidate", 1),
		"repository: git\nservice: push\non: {push: [refs/heads/main]}\ninputs: [{key: repository, from: thread.repository}]\n" +
			"actions: [{name: task, image: tool, commands: [run]}]\n",
		"repository: git\nservice: push\non: {push: [refs/heads/main]}\n" +
			strings.Replace(producer, "inputs: [{key: renamed, from: thread.checkout_commit}]", "", 1),
	} {
		_, err := pipeline.RenderPipelineYAML([]byte(doc), pipeline.RenderOptions{})
		requireFaultClass(t, err, fault.InvalidInput)
	}
}

func TestCodingAdmissionGuards(t *testing.T) {
	heads, registry := &fakeRefHeadResolver{}, &fakeResolver{}
	service, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: registry, RefHeads: heads})
	requireNoError(t, err, "admission")
	for _, tc := range []struct {
		name   string
		change func(*pipeline.AdmitRequest)
	}{
		{"no-context", func(r *pipeline.AdmitRequest) { r.Thread.Coding = nil }},
		{"no-thread", func(r *pipeline.AdmitRequest) { r.Thread.ThreadID = "" }},
		{"inline", func(r *pipeline.AdmitRequest) { r.Definition.ID = "" }},
		{"trigger", func(r *pipeline.AdmitRequest) { r.Definition.Push = &pipeline.PushTrigger{} }},
		{"generic", func(r *pipeline.AdmitRequest) { r.Definition.YAML = validPipelineYAML() }},
		{"no-intent", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Intent = "" }},
		{"stage-producer", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Intent = api.IntentStage }},
		{"delivery-producer", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Intent = api.IntentDelivery }},
		{"override-complete", func(r *pipeline.AdmitRequest) { r.CompletesThread = new(true) }},
		{"reader-build", func(r *pipeline.AdmitRequest) { *r = codingRequest(t, "verify", api.IntentBuild) }},
		{"reader-delivery", func(r *pipeline.AdmitRequest) {
			*r = codingRequest(t, "verify", api.IntentDelivery)
			r.CompletesThread = new(true)
		}},
		{"delivery-override", func(r *pipeline.AdmitRequest) {
			*r = codingRequest(t, "delivery", api.IntentDelivery)
			r.CompletesThread = new(false)
		}},
		{"stage-complete", func(r *pipeline.AdmitRequest) { *r = codingRequest(t, "delivery", api.IntentStage) }},
		{"missing-tip", func(r *pipeline.AdmitRequest) { r.Thread.Coding.ExpectedBase = "" }},
		{"optional-tip", func(r *pipeline.AdmitRequest) {
			r.Thread.Coding.ExpectedBase = ""
			r.Definition.YAML = bytes.ReplaceAll(r.Definition.YAML, []byte("thread.expected_base, required: true"), []byte("thread.expected_base"))
		}},
		{"different-object-format", func(r *pipeline.AdmitRequest) { r.Thread.Coding.ExpectedBase = strings.Repeat("c", 64) }},
		{"zero-base", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Pin.BaseCommit = strings.Repeat("0", 40) }},
		{"wrong-checkout", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Pin.CheckoutCommit = r.Thread.Coding.Pin.BaseCommit }},
		{"foreign-thread-ref", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Pin.WorkRef = "refs/heads/work/t2" }},
		{"invalid-recovery-ref", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Pin.WorkRef = "refs/heads/work/recovery.bad" }},
		{"published-unborn-original", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Pin.WorkRefUnborn = true }},
		{"oversized-title", func(r *pipeline.AdmitRequest) { r.Thread.Title = strings.Repeat("t", 4097) }},
		{"oversized-description", func(r *pipeline.AdmitRequest) { r.Thread.Description = strings.Repeat("d", api.ThreadMaxBodyBytes+1) }},
		{"untrusted-target", func(r *pipeline.AdmitRequest) { r.Inputs = map[id.InputKey]string{"expected_base": "auto"} }},
		{"untrusted-alias", func(r *pipeline.AdmitRequest) { r.Inputs = map[id.InputKey]string{"resource_id": "elsewhere"} }},
		{"metadata-shadow", func(r *pipeline.AdmitRequest) { r.Thread.Metadata = []byte(`{"repository":"redirect"}`) }},
		{"invalid-surrogate", func(r *pipeline.AdmitRequest) { r.Thread.Metadata = []byte(`{"label":"\udb00"}`) }},
		{"stale-feedback", func(r *pipeline.AdmitRequest) { r.Thread.Coding.Feedback[0].WorkRevision++ }},
		{"oversized-references", func(r *pipeline.AdmitRequest) {
			for len(r.Thread.References) <= api.ThreadMaxRefs {
				r.Thread.References = append(r.Thread.References, r.Thread.References[0])
			}
		}},
		{"invalid-ordinary-value", func(r *pipeline.AdmitRequest) { r.Inputs = map[id.InputKey]string{"suite": "one\x00two"} }},
		{"local-reference", func(r *pipeline.AdmitRequest) { r.Thread.References = []string{"/workspace/result"} }},
		{"oversized-text", func(r *pipeline.AdmitRequest) { r.Thread.Instruction = strings.Repeat("x", api.ThreadMaxBodyBytes+1) }},
		{"oversized-document", func(r *pipeline.AdmitRequest) { r.Thread.Instruction = strings.Repeat("\x01", api.ThreadMaxBodyBytes) }},
		{"oversized-subject", func(r *pipeline.AdmitRequest) {
			r.Thread.Instruction = strings.Repeat("x", api.MaxSubjectValueBytes+1)
			r.Definition.YAML = append(r.Definition.YAML, []byte("  - {name: ask, request: role/reviewer, subject: {task: {from: inputs.task}}}\n")...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := codingRequest(t, "container", api.IntentBuild)
			tc.change(&req)
			_, err := service.Admit(t.Context(), req)
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}
	if registry.callCount() != 0 || len(heads.calls) != 0 {
		t.Fatal("rejected coding inputs reached an external resolver")
	}
}

func TestCodingTemplatesAndProducerNamedInputs(t *testing.T) {
	const build = `settles_thread: false
actions:
  - name: inputs
    uses: kodema/opencode@v1
    with: {image: "registry.example.com/agent:1", prompt: "Do the task."}
    publishes_revision: {commit: commit}
  - name: test
    request: service/verifier
    subject: {commit: {from: inputs.outputs.commit}}
    checks_revision: {from: inputs.outputs.commit}
`
	rendered, err := pipeline.RenderPipelineYAML([]byte(build), pipeline.RenderOptions{})
	requireNoError(t, err, "single-action expansion")
	policy, err := pipeline.InspectCoding(rendered)
	requireNoError(t, err, "stored declaration")
	if policy.ProducerAction != "inputs" || !policy.BuildEligible || bytes.Contains(rendered, []byte("uses:")) {
		t.Fatalf("bad expansion: %s", rendered)
	}
	dir := t.TempDir()
	macro := "kind: template\ndescription: Test macro\n" + strings.TrimPrefix(build, "settles_thread: false\n")
	requireNoError(t, os.WriteFile(filepath.Join(dir, "build.yaml"), []byte(macro), 0o600), "macro")
	options := pipeline.RenderOptions{LocalBaseDir: dir}
	doc := `settles_thread: false
actions: [{name: step, uses: ./build.yaml}]
`
	flat, err := pipeline.RenderPipelineYAML([]byte(doc), options)
	requireNoError(t, err, "macro expansion")
	if bytes.Count(flat, []byte("step-inputs.outputs.commit")) != 2 {
		t.Fatalf("check and subject must point at the scoped producer: %s", flat)
	}
	_, err = pipeline.RenderPipelineYAML([]byte(strings.Replace(doc, "uses:", "publishes_revision: {commit: commit}, uses:", 1)), options)
	requireFaultClass(t, err, fault.InvalidInput)
	_, err = pipeline.RenderPipelineYAML([]byte(strings.Replace(build, "commit: commit", "commit: undeclared", 1)), options)
	requireFaultClass(t, err, fault.InvalidInput)
}
