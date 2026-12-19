package pipeline_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	testGoImage       = "registry.example.com/kodema/golang@sha256:1111111111111111111111111111111111111111111111111111111111111111"
	testNodeImage     = "registry.example.com/kodema/node@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	testOpenCodeImage = "registry.example.com/kodema/opencode@sha256:3333333333333333333333333333333333333333333333333333333333333333"
	testGitImage      = "registry.example.com/kodema/git-tools@sha256:4444444444444444444444444444444444444444444444444444444444444444"
)

func TestBuiltinTemplatesCatalogMetadata(t *testing.T) {
	builtins := pipeline.BuiltinTemplates()
	wantRefs := []string{
		"kodema/merge-main@v1",
		"kodema/opencode@v1",
		"kodema/review-gate@v1",
		"kodema/verify-go@v1",
		"kodema/verify-node@v1",
	}
	if len(builtins) != len(wantRefs) {
		t.Fatalf("BuiltinTemplates() len = %d; want %d", len(builtins), len(wantRefs))
	}
	for i, want := range wantRefs {
		got := builtins[i]
		if got.Ref != want {
			t.Errorf("builtins[%d].Ref = %q; want %q", i, got.Ref, want)
		}
		if strings.TrimSpace(got.Description) == "" {
			t.Errorf("builtin %q has empty description", got.Ref)
		}
		if got.Kind != pipeline.TemplateKindSingle {
			t.Errorf("builtin %q kind = %q; want %q", got.Ref, got.Kind, pipeline.TemplateKindSingle)
		}
		if len(got.Params) == 0 {
			t.Errorf("builtin %q has no params", got.Ref)
		}
		spec, ok := pipeline.LookupBuiltinTemplate(want)
		if !ok {
			t.Fatalf("LookupBuiltinTemplate(%q) = false", want)
		}
		if spec.Ref != want || strings.TrimSpace(spec.RawYAML) == "" {
			t.Fatalf("LookupBuiltinTemplate(%q) returned incomplete spec: %+v", want, spec)
		}
	}

	// Mutating returned catalog must not affect subsequent calls.
	builtins[0].Ref = "mutated"
	builtins[0].Params[0].Name = "mutated"
	fresh := pipeline.BuiltinTemplates()
	if fresh[0].Ref != wantRefs[0] || fresh[0].Params[0].Name == "mutated" {
		t.Fatal("BuiltinTemplates() leaked internal slice state")
	}
	if _, ok := pipeline.LookupBuiltinTemplate("kodema/nonexistent@v1"); ok {
		t.Fatal("LookupBuiltinTemplate accepted unknown ref")
	}
}

func TestCodingBuiltinRenderAndApply(t *testing.T) {
	const build = `writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    uses: kodema/opencode@v1
    with: {image: "` + testOpenCodeImage + `", coding: true}
    publishes_revision: {commit: commit}
  - name: verify
    uses: kodema/verify-go@v1
    with: {image: "` + testGoImage + `", coding: true, from: implement}
    checks_revision: {from: implement.outputs.commit}
`
	const stage = `writes_work_ref: false
settles_thread: false
inputs:
  - {key: candidate, from: thread.work_commit, required: true}
actions:
  - name: verify
    uses: kodema/verify-node@v1
    with: {image: "` + testNodeImage + `", coding: true}
    checks_revision: {from: inputs.candidate}
`
	const delivery = `writes_work_ref: true
settles_thread: true
inputs:
  - {key: candidate, from: thread.work_commit, required: true}
  - {key: target_tip, from: thread.expected_base, required: true}
actions:
  - name: integrate
    uses: kodema/merge-main@v1
    with: {image: "` + testGitImage + `", coding: true}
`
	for name, src := range map[string]string{"build": build, "stage": stage, "delivery": delivery} {
		t.Run(name, func(t *testing.T) {
			flat, err := pipeline.RenderPipelineYAML([]byte(src), pipeline.RenderOptions{})
			requireNoError(t, err, "render coding template")
			if bytes.Contains(flat, []byte("uses:")) || bytes.Contains(flat, []byte("{{")) {
				t.Fatalf("unexpanded coding template: %s", flat)
			}
			policy, err := pipeline.InspectCoding(flat)
			requireNoError(t, err, "inspect coding template")
			if !policy.Coding || policy.BuildEligible != (name == "build") || policy.CompletesThread != (name == "delivery") {
				t.Fatalf("incorrect policy: %+v", policy)
			}
			reader := &fakeReader{byNameFn: func(context.Context, tenancy.Scope, string) (pipeline.Definition, error) {
				return pipeline.Definition{}, fault.New(fault.NotFound, "not found")
			}}
			changes := &fakeChangePort{change: func(context.Context, pipeline.ChangeUnit) (pipeline.ChangeResult, error) {
				return pipeline.ChangeResult{PipelineID: "pipeline-tpl-1", Version: 1}, nil
			}}
			management, _, _ := newManagement(t, changes, reader)
			actor := humanActor("tenant-a", "project-a", "principal-engineer", tenancy.RoleEngineer)
			_, err = management.Apply(t.Context(), applyCommand(actor, name, []byte(src)))
			requireNoError(t, err, "apply coding template")
			if !bytes.Equal(capturedUnit(t, changes).YAML, flat) {
				t.Fatal("applied YAML differs from render")
			}
			doc, err := pipeline.Decode(flat, pipeline.DefaultLimits)
			requireNoError(t, err, "decode applied template")
			for _, action := range doc.Actions {
				cmds := action.Container.Commands
				const enabled = `if [ "true" = true ]; then set -- "$@" --coding`
				if !strings.Contains(cmds[0], enabled) {
					t.Fatalf("missing coding checkout: %s", cmds[0])
				}
				switch action.Name {
				case "implement":
					if !strings.Contains(cmds[1], "harness exec --coding --") || !strings.Contains(cmds[1], "KODEMA_CODING_CONTEXT") || !strings.Contains(cmds[2], enabled) {
						t.Fatalf("wrong producer: %s", cmds)
					}
				case "verify":
					from := ""
					if name == "build" {
						from = "implement"
					}
					if !envHasValue(action.Container.Env, "STEP_FROM", from) {
						t.Fatalf("wrong verify source, want %q", from)
					}
				case "integrate":
					if !envHasValue(action.Container.Env, "STEP_TARGET_REF", "@default") || !strings.Contains(cmds[1], `set -- "$@" --coding`) {
						t.Fatalf("unexpected delivery: %s", cmds)
					}
				}
			}
		})
	}
}

func TestAllBuiltinTemplatesRenderAndValidate(t *testing.T) {
	src := []byte(`inputs:
  - repository
  - resource_id
  - target_ref
  - expected_base
actions:
  - name: implement
    uses: kodema/opencode@v1
    with:
      image: ` + testOpenCodeImage + `
      prompt: "Implement feature with 'single' & \"double\" quotes and $HOME safely"
      model: anthropic/claude-sonnet-4-5
      repo: shop/web
      branch: main
      push_branch: work/feat-1
  - name: verify-go
    uses: kodema/verify-go@v1
    with:
      image: ` + testGoImage + `
      from: implement
      depth: 1
      command: "go test -race ./..."
      output_key: go_test_log
      max_bytes: 32768
  - name: verify-node
    uses: kodema/verify-node@v1
    with:
      image: ` + testNodeImage + `
      from: implement
      install_command: "npm ci"
      command: "npm test"
      output_key: node_test_log
  - name: review
    uses: kodema/review-gate@v1
    with:
      assignment: role/reviewer
      operation: git.ref.update
      resource:
        from: inputs.resource_id
      ref:
        from: inputs.target_ref
      expected_base:
        from: inputs.expected_base
      candidate:
        from: implement.outputs.commit
    subject:
      go_test_log:
        from: verify-go.outputs.go_test_log
      node_test_log:
        from: verify-node.outputs.node_test_log
  - name: merge
    uses: kodema/merge-main@v1
    with:
      image: ` + testGitImage + `
      from: implement
      target_ref: refs/heads/main
      rebase: true
      decision_id: dec-123
`)

	rendered, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{})
	requireNoError(t, err, "RenderPipelineYAML")
	if bytes.Contains(rendered, []byte("uses:")) {
		t.Fatalf("rendered YAML still contains uses:\n%s", rendered)
	}

	// Idempotent re-render.
	rerendered, err := pipeline.RenderPipelineYAML(rendered, pipeline.RenderOptions{})
	requireNoError(t, err, "RenderPipelineYAML idempotent")
	if !bytes.Equal(rendered, rerendered) {
		t.Fatalf("RenderPipelineYAML is not idempotent:\nfirst:\n%s\nsecond:\n%s", rendered, rerendered)
	}

	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	requireNoError(t, err, "Decode rendered")

	// Validate directly with Kernel definition.Validate (filling default timeouts if zero).
	if err := definition.Validate(decoded); err != nil {
		t.Fatalf("definition.Validate(rendered) = %v", err)
	}

	if len(decoded.Actions) != 5 {
		t.Fatalf("actions len = %d; want 5", len(decoded.Actions))
	}

	// Verify digest-pinned images on all container actions and exact Layer 1 CLI commands.
	for _, action := range decoded.Actions {
		if action.Container != nil {
			if _, err := pipeline.ParseImageReference(action.Container.Image); err != nil {
				t.Fatalf("action %q image %q is not digest-pinned: %v", action.Name, action.Container.Image, err)
			}
		}
	}

	// 1. opencode
	impl := decoded.Actions[0]
	if impl.Name != "implement" || impl.Container == nil {
		t.Fatalf("action 0 = %+v", impl)
	}
	implCmds := strings.Join(impl.Container.Commands, "\n")
	for _, want := range []string{"kodema step checkout", "kodema harness exec", "kodema step push-work"} {
		if !strings.Contains(implCmds, want) {
			t.Errorf("opencode commands missing %q:\n%s", want, implCmds)
		}
	}
	if !envHasValue(impl.Container.Env, "STEP_PROMPT", "Implement feature with 'single' & \"double\" quotes and $HOME safely") {
		t.Errorf("opencode env missing exact literal STEP_PROMPT: %+v", impl.Container.Env)
	}

	// 2. verify-go
	vgo := decoded.Actions[1]
	if vgo.Name != "verify-go" || vgo.Container == nil {
		t.Fatalf("action 1 = %+v", vgo)
	}
	vgoCmds := strings.Join(vgo.Container.Commands, "\n")
	for _, want := range []string{"kodema step checkout", "kodema step capture", "depth=1", "max_bytes=32768"} {
		if !strings.Contains(vgoCmds, want) {
			t.Errorf("verify-go commands missing %q:\n%s", want, vgoCmds)
		}
	}
	if len(vgo.Container.Outputs) != 1 || vgo.Container.Outputs[0] != "go_test_log" {
		t.Errorf("verify-go outputs = %v; want [go_test_log]", vgo.Container.Outputs)
	}

	// 3. verify-node
	vnode := decoded.Actions[2]
	if vnode.Name != "verify-node" || vnode.Container == nil {
		t.Fatalf("action 2 = %+v", vnode)
	}
	vnodeCmds := strings.Join(vnode.Container.Commands, "\n")
	for _, want := range []string{"kodema step checkout", "kodema step capture", "STEP_INSTALL_COMMAND"} {
		if !strings.Contains(vnodeCmds, want) {
			t.Errorf("verify-node commands missing %q:\n%s", want, vnodeCmds)
		}
	}

	// 4. review-gate
	review := decoded.Actions[3]
	if review.Name != "review" || review.Request == nil {
		t.Fatalf("action 3 = %+v", review)
	}
	if review.Request.Assignment != "role/reviewer" {
		t.Errorf("review assignment = %q; want role/reviewer", review.Request.Assignment)
	}
	fields := review.Request.Subject.Fields()
	if fields["operation"].Literal != "git.ref.update" {
		t.Errorf("review subject operation = %+v", fields["operation"])
	}
	if fields["resource"].Kind != definition.SubjectReference || !fields["resource"].Reference.Input || fields["resource"].Reference.Key != "resource_id" {
		t.Errorf("review subject resource = %+v", fields["resource"])
	}
	if fields["candidate"].Kind != definition.SubjectReference || fields["candidate"].Reference.Action != "implement" || fields["candidate"].Reference.Key != "commit" {
		t.Errorf("review subject candidate = %+v", fields["candidate"])
	}
	if fields["go_test_log"].Kind != definition.SubjectReference || fields["go_test_log"].Reference.Action != "verify-go" {
		t.Errorf("review subject go_test_log = %+v", fields["go_test_log"])
	}

	// 5. merge-main
	merge := decoded.Actions[4]
	if merge.Name != "merge" || merge.Container == nil {
		t.Fatalf("action 4 = %+v", merge)
	}
	mergeCmds := strings.Join(merge.Container.Commands, "\n")
	for _, want := range []string{"kodema step checkout", "kodema step merge", "rebase=true", "--target-ref", "--decision-id", "--rebase"} {
		if !strings.Contains(mergeCmds, want) {
			t.Errorf("merge-main commands missing %q:\n%s", want, mergeCmds)
		}
	}
	if len(merge.Container.Outputs) != 1 || merge.Container.Outputs[0] != "commit" {
		t.Errorf("merge-main outputs = %v; want [commit]", merge.Container.Outputs)
	}
}

func TestReviewGateOmitsUnsetOptionalSubjectFields(t *testing.T) {
	src := []byte(`actions:
  - name: build
    image: ` + testGoImage + `
    outputs: [candidate]
    commands:
      - echo abc > /kodema/outputs/build/candidate
  - name: approve
    uses: kodema/review-gate@v1
    with:
      operation: deployment.approve
      resource: deploy-repo-1
      candidate:
        from: build.outputs.candidate
`)
	rendered, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{})
	requireNoError(t, err, "RenderPipelineYAML review-gate minimal")
	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	requireNoError(t, err, "Decode review-gate minimal")
	fields := decoded.Actions[1].Request.Subject.Fields()
	if _, hasRef := fields["ref"]; hasRef {
		t.Errorf("expected omitted ref field to be absent, got %+v", fields["ref"])
	}
	if _, hasBase := fields["expected_base"]; hasBase {
		t.Errorf("expected omitted expected_base field to be absent, got %+v", fields["expected_base"])
	}
	if fields["resource"].Literal != "deploy-repo-1" {
		t.Errorf("resource = %+v; want deploy-repo-1", fields["resource"])
	}
}

func TestLocalTemplatesSingleMultiNestingAndOverrides(t *testing.T) {
	dir := t.TempDir()
	tplDir := filepath.Join(dir, "templates")
	if err := os.MkdirAll(tplDir, 0o755); err != nil {
		t.Fatalf("mkdir templates: %v", err)
	}

	// Single-action local template with native YAML node substitution (list, map, int, bool, string).
	singleTpl := `kind: template
description: Custom check with native YAML params
params:
  - name: image
    type: string
    required: true
  - name: caches
    type: list
    default: [go-mod]
  - name: resources
    type: map
    default:
      memory: 2Gi
      cpu: "1"
  - name: max_tokens
    type: int
    default: 50000
  - name: cmd
    type: string
    default: "echo ok"
action:
  image: "{{ params.image }}"
  timeout: 10m
  caches: "{{ params.caches }}"
  resources: "{{ params.resources }}"
  budget:
    max_tokens: "{{ params.max_tokens }}"
  env:
    BASE_ENV: from-template
    OVERRIDE_ME: template-val
  secrets:
    - TEMPLATE_SECRET
  outputs:
    - report
  commands:
    - "echo '{{ .NonParamGoTemplate }}' && {{ params.cmd }}"
`
	if err := os.WriteFile(filepath.Join(tplDir, "check.yaml"), []byte(singleTpl), 0o600); err != nil {
		t.Fatalf("write check.yaml: %v", err)
	}

	// Multi-action macro template that invokes both a local template and a built-in template
	// and wires sibling outputs.
	macroTpl := `kind: template
description: Build and review macro
params:
  - name: image
    type: string
    required: true
  - name: resource
    type: any
    required: true
actions:
  - name: check
    uses: ./check.yaml
    with:
      image: "{{ params.image }}"
      caches: [go-mod, go-build]
      resources:
        memory: 4Gi
        cpu: "2"
      max_tokens: 100000
      cmd: "go vet ./..."
  - name: gate
    uses: kodema/review-gate@v1
    with:
      resource: "{{ params.resource }}"
      candidate:
        from: check.outputs.report
`
	if err := os.WriteFile(filepath.Join(tplDir, "macro.yaml"), []byte(macroTpl), 0o600); err != nil {
		t.Fatalf("write macro.yaml: %v", err)
	}

	pipelineYAML := []byte(`actions:
  - name: solo
    uses: ./templates/check.yaml
    with:
      image: ` + testGoImage + `
    timeout: 25m
    env:
      OVERRIDE_ME: caller-val
      EXTRA_ENV: added
    secrets:
      - TEMPLATE_SECRET
      - CALLER_SECRET
    caches:
      - go-mod
      - custom-cache
    resources:
      memory: 8Gi
    budget:
      max_cost_usd: 2.5
    outputs:
      - report
      - extra_out
  - name: backend
    uses: ./templates/macro.yaml
    with:
      image: ` + testGoImage + `
      resource: git-shop-web
    env:
      MACRO_ENV: "1"
`)

	rendered, err := pipeline.RenderPipelineYAML(pipelineYAML, pipeline.RenderOptions{
		LocalBaseDir: dir,
	})
	requireNoError(t, err, "RenderPipelineYAML local single+macro")

	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	requireNoError(t, err, "Decode local rendered")
	if len(decoded.Actions) != 3 {
		t.Fatalf("actions len = %d; want 3 (solo, backend-check, backend-gate)", len(decoded.Actions))
	}

	// Verify solo action override merging and non-params braces untouched.
	solo := decoded.Actions[0]
	if solo.Name != "solo" || solo.Timeout != 25*time.Minute {
		t.Fatalf("solo name/timeout = %q/%s; want solo/25m", solo.Name, solo.Timeout)
	}
	if !envHasValue(solo.Container.Env, "BASE_ENV", "from-template") ||
		!envHasValue(solo.Container.Env, "OVERRIDE_ME", "caller-val") ||
		!envHasValue(solo.Container.Env, "EXTRA_ENV", "added") {
		t.Errorf("solo env merge unexpected: %+v", solo.Container.Env)
	}
	if len(solo.Container.Secrets) != 2 || solo.Container.Secrets[0] != "TEMPLATE_SECRET" || solo.Container.Secrets[1] != "CALLER_SECRET" {
		t.Errorf("solo secrets = %v; want [TEMPLATE_SECRET CALLER_SECRET]", solo.Container.Secrets)
	}
	if len(solo.Container.Caches) != 2 || solo.Container.Caches[0] != "go-mod" || solo.Container.Caches[1] != "custom-cache" {
		t.Errorf("solo caches = %v; want [go-mod custom-cache]", solo.Container.Caches)
	}
	if solo.Container.Resources == nil || solo.Container.Resources.Memory != "8Gi" || solo.Container.Resources.CPU != "1" {
		t.Errorf("solo resources = %+v; want memory=8Gi cpu=1", solo.Container.Resources)
	}
	if solo.Container.Budget == nil || solo.Container.Budget.MaxTokens != 50000 || solo.Container.Budget.MaxCostUSD != 2.5 {
		t.Errorf("solo budget = %+v; want max_tokens=50000 max_cost_usd=2.5", solo.Container.Budget)
	}
	if len(solo.Container.Outputs) != 2 || solo.Container.Outputs[0] != "report" || solo.Container.Outputs[1] != "extra_out" {
		t.Errorf("solo outputs = %v; want [report extra_out]", solo.Container.Outputs)
	}
	if !strings.Contains(solo.Container.Commands[0], "{{ .NonParamGoTemplate }}") {
		t.Errorf("non-param braces were altered: %q", solo.Container.Commands[0])
	}

	// Verify macro action scoping and sibling reference rewiring.
	bCheck := decoded.Actions[1]
	bGate := decoded.Actions[2]
	if bCheck.Name != "backend-check" || bGate.Name != "backend-gate" {
		t.Fatalf("macro action names = %q, %q; want backend-check, backend-gate", bCheck.Name, bGate.Name)
	}
	if !envHasValue(bCheck.Container.Env, "MACRO_ENV", "1") {
		t.Errorf("macro container override MACRO_ENV not applied: %+v", bCheck.Container.Env)
	}
	cand := bGate.Request.Subject.Fields()["candidate"]
	if cand.Kind != definition.SubjectReference || cand.Reference.Action != "backend-check" || cand.Reference.Key != "report" {
		t.Errorf("macro sibling reference not rewired: %+v; want backend-check.outputs.report", cand)
	}
}

func TestNestedTemplateDepthBoundsAndCycles(t *testing.T) {
	dir := t.TempDir()
	// Chain: t1 -> t2 -> t3 -> t4 (depth 4, allowed), and t0 -> t1 -> t2 -> t3 -> t4 (depth 5, rejected).
	writeFile := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	writeFile("t4.yaml", `kind: template
action:
  image: `+testGoImage+`
  commands: [echo depth4]
`)
	writeFile("t3.yaml", `kind: template
action:
  uses: ./t4.yaml
`)
	writeFile("t2.yaml", `kind: template
action:
  uses: ./t3.yaml
`)
	writeFile("t1.yaml", `kind: template
action:
  uses: ./t2.yaml
`)
	writeFile("t0.yaml", `kind: template
action:
  uses: ./t1.yaml
`)

	depth4 := []byte("actions:\n  - name: step\n    uses: ./t1.yaml\n")
	rendered, err := pipeline.RenderPipelineYAML(depth4, pipeline.RenderOptions{LocalBaseDir: dir})
	requireNoError(t, err, "depth 4 allowed")
	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	requireNoError(t, err, "decode depth 4")
	if decoded.Actions[0].Name != "step" || decoded.Actions[0].Container.Commands[0] != "echo depth4" {
		t.Fatalf("unexpected depth 4 action: %+v", decoded.Actions[0])
	}

	depth5 := []byte("actions:\n  - name: step\n    uses: ./t0.yaml\n")
	_, err = pipeline.RenderPipelineYAML(depth5, pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)

	// Direct cycle: a -> a
	writeFile("self.yaml", "kind: template\naction:\n  uses: ./self.yaml\n")
	_, err = pipeline.RenderPipelineYAML([]byte("actions:\n  - name: loop\n    uses: ./self.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)

	// Mutual cycle: ping -> pong -> ping
	writeFile("ping.yaml", "kind: template\naction:\n  uses: ./pong.yaml\n")
	writeFile("pong.yaml", "kind: template\naction:\n  uses: ./ping.yaml\n")
	_, err = pipeline.RenderPipelineYAML([]byte("actions:\n  - name: loop\n    uses: ./ping.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)
}

func TestLocalTemplatePathConfinementSecurity(t *testing.T) {
	parent := t.TempDir()
	baseDir := filepath.Join(parent, "project")
	if err := os.MkdirAll(filepath.Join(baseDir, "sub"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	outsideFile := filepath.Join(parent, "secret.yaml")
	outsideContent := "kind: template\naction:\n  image: " + testGoImage + "\n  commands: [echo escaped]\n"
	if err := os.WriteFile(outsideFile, []byte(outsideContent), 0o600); err != nil {
		t.Fatalf("write outside: %v", err)
	}
	insideFile := filepath.Join(baseDir, "inside.yaml")
	if err := os.WriteFile(insideFile, []byte(outsideContent), 0o600); err != nil {
		t.Fatalf("write inside: %v", err)
	}
	// Symlink escaping LocalBaseDir.
	if err := os.Symlink(outsideFile, filepath.Join(baseDir, "escape-link.yaml")); err != nil {
		t.Fatalf("symlink escape: %v", err)
	}
	// Symlink staying inside LocalBaseDir (allowed).
	if err := os.Symlink(insideFile, filepath.Join(baseDir, "safe-link.yaml")); err != nil {
		t.Fatalf("symlink safe: %v", err)
	}

	refusedRefs := []struct {
		name string
		ref  string
	}{
		{"parent traversal", "../secret.yaml"},
		{"nested parent traversal", "./sub/../../secret.yaml"},
		{"absolute path", outsideFile},
		{"symlink escape", "./escape-link.yaml"},
		{"missing file", "./does-not-exist.yaml"},
		{"directory", "./sub"},
		{"https url", "https://example.com/template.yaml"},
		{"file url", "file://" + outsideFile},
		{"bare relative without dot-slash", "inside.yaml"},
		{"unknown builtin", "kodema/unknown@v1"},
	}
	for _, tc := range refusedRefs {
		t.Run(tc.name, func(t *testing.T) {
			doc := []byte("actions:\n  - name: step\n    uses: " + tc.ref + "\n")
			_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: baseDir})
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}

	// Safe symlink inside LocalBaseDir succeeds.
	okDoc := []byte("actions:\n  - name: step\n    uses: ./safe-link.yaml\n")
	if _, err := pipeline.RenderPipelineYAML(okDoc, pipeline.RenderOptions{LocalBaseDir: baseDir}); err != nil {
		t.Fatalf("safe symlink inside LocalBaseDir rejected: %v", err)
	}
}

func TestServerSideManagementExpandsBuiltinsAndRefusesLocalTemplates(t *testing.T) {
	actor := humanActor("tenant-a", "project-a", "principal-engineer", tenancy.RoleEngineer)

	// 1. Built-in template in pipeline.apply expands to canonical flat YAML before storage.
	t.Run("apply expands builtin and stores canonical flat YAML", func(t *testing.T) {
		reader := &fakeReader{byNameFn: func(context.Context, tenancy.Scope, string) (pipeline.Definition, error) {
			return pipeline.Definition{}, fault.New(fault.NotFound, "not found")
		}}
		changes := &fakeChangePort{change: func(context.Context, pipeline.ChangeUnit) (pipeline.ChangeResult, error) {
			return pipeline.ChangeResult{PipelineID: "pipeline-tpl-1", Version: 1}, nil
		}}
		management, _, _ := newManagement(t, changes, reader)

		raw := []byte(`actions:
  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: ` + testGoImage + `
      command: "go test ./..."
`)
		_, err := management.Apply(t.Context(), applyCommand(actor, "verify-ci", raw))
		requireNoError(t, err, "Apply builtin template")

		unit := capturedUnit(t, changes)
		if bytes.Contains(unit.YAML, []byte("uses:")) {
			t.Fatalf("stored ChangeUnit.YAML still contains uses:\n%s", unit.YAML)
		}
		decoded, err := pipeline.Decode(unit.YAML, pipeline.DefaultLimits)
		requireNoError(t, err, "Decode stored canonical YAML")
		if len(decoded.Actions) != 1 || decoded.Actions[0].Name != "verify" || decoded.Actions[0].Container == nil {
			t.Fatalf("decoded stored pipeline unexpected: %+v", decoded)
		}
	})

	// 2. Local ./ template refused on server with invalid_input and CLI guidance.
	t.Run("apply refuses local template on server", func(t *testing.T) {
		reader := &fakeReader{}
		changes := &fakeChangePort{}
		management, _, _ := newManagement(t, changes, reader)

		raw := []byte("actions:\n  - name: step\n    uses: ./local.yaml\n")
		_, err := management.Apply(t.Context(), applyCommand(actor, "local-ci", raw))
		requireFaultClass(t, err, fault.InvalidInput)
		if !strings.Contains(err.Error(), "kodema pipeline apply") || !strings.Contains(err.Error(), "kodema pipeline render") {
			t.Fatalf("error %q should guide caller to expand locally via CLI", err.Error())
		}
		if changes.callCount() != 0 {
			t.Fatalf("change port was called despite local template refusal")
		}
	})

	// 3. pipeline.update expands built-in template and stores canonical flat YAML.
	t.Run("update expands builtin and stores canonical flat YAML", func(t *testing.T) {
		current := pipeline.Definition{ID: "pipeline-1", Name: "verify-ci", YAML: validPipelineYAML(), Version: 1}
		reader := &fakeReader{getFn: func(context.Context, tenancy.Scope, pipeline.PipelineID) (pipeline.Definition, error) {
			return cloneDefinition(current), nil
		}}
		changes := &fakeChangePort{change: func(context.Context, pipeline.ChangeUnit) (pipeline.ChangeResult, error) {
			return pipeline.ChangeResult{PipelineID: "pipeline-1", Version: 2}, nil
		}}
		management, _, _ := newManagement(t, changes, reader)

		raw := []byte(`actions:
  - name: verify
    uses: kodema/verify-node@v1
    with:
      image: ` + testNodeImage + `
`)
		_, err := management.Update(t.Context(), pipeline.UpdateCommand{
			Actor:           actor,
			Scope:           actor.Scope,
			PipelineID:      "pipeline-1",
			Name:            "verify-ci",
			YAML:            raw,
			ExpectedVersion: 1,
			CallerKey:       "caller-update-tpl",
			Content:         receiptContent(`{"pipeline":"pipeline-1"}`),
		})
		requireNoError(t, err, "Update builtin template")
		unit := capturedUnit(t, changes)
		if bytes.Contains(unit.YAML, []byte("uses:")) {
			t.Fatalf("updated ChangeUnit.YAML still contains uses:\n%s", unit.YAML)
		}
	})

	// 4. AdmissionService.Admit expands inline built-in template into canonical Snapshot YAML.
	t.Run("admit inline builtin stores canonical snapshot YAML", func(t *testing.T) {
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{resolve: func(_ context.Context, req pipeline.ResolveRequest) (pipeline.ResolvedImage, error) {
				parsed, err := pipeline.ParseImageReference(req.Reference)
				if err != nil {
					return pipeline.ResolvedImage{}, err
				}
				return pipeline.ResolvedImage{Reference: parsed.Reference, Digest: parsed.Digest}, nil
			}},
		})
		requireNoError(t, err, "NewAdmissionService")

		raw := []byte(`actions:
  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: ` + testGoImage + `
`)
		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          actor.Scope,
			Definition:     pipeline.Definition{YAML: raw},
			DefaultTimeout: 10 * time.Minute,
		})
		requireNoError(t, err, "Admit inline builtin")
		if bytes.Contains(res.Snapshot.YAMLBytes(), []byte("uses:")) {
			t.Fatalf("admitted snapshot YAML still contains uses:\n%s", res.Snapshot.YAMLBytes())
		}
	})
}

func TestTemplateSafetyAndValidationErrors(t *testing.T) {
	dir := t.TempDir()
	writeTpl := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	writeTpl("alias.yaml", "kind: template\ndefaults: &d\n  a: b\naction:\n  image: "+testGoImage+"\n  env: *d\n  commands: [echo hi]\n")
	writeTpl("merge.yaml", "kind: template\naction:\n  <<:\n    image: "+testGoImage+"\n  commands: [echo hi]\n")
	writeTpl("undef-param.yaml", "kind: template\nparams:\n  - name: image\n    required: true\naction:\n  image: \"{{ params.image }}\"\n  commands:\n    - \"echo {{ params.missing }}\"\n")
	writeTpl("nonscalar-interp.yaml", "kind: template\nparams:\n  - name: items\n    type: list\n    required: true\naction:\n  image: "+testGoImage+"\n  commands:\n    - \"echo {{ params.items }}\"\n")
	writeTpl("unknown-root.yaml", "kind: template\nweird: true\naction:\n  image: "+testGoImage+"\n  commands: [echo hi]\n")

	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "missing required param",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n",
		},
		{
			name: "unknown with param",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    with:\n      image: " + testGoImage + "\n      bogus: 123\n",
		},
		{
			name: "param type mismatch int gets string",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    with:\n      image: " + testGoImage + "\n      depth: \"not-an-int\"\n",
		},
		{
			name: "param type mismatch bool gets string",
			yaml: "actions:\n  - name: merge\n    uses: kodema/merge-main@v1\n    with:\n      image: " + testGitImage + "\n      rebase: \"yes\"\n",
		},
		{
			name: "param type mismatch list gets scalar",
			yaml: "actions:\n  - name: review\n    uses: kodema/review-gate@v1\n    with:\n      resource: git-repo-1\n      candidate: abc\n      outputs: approved\n",
		},
		{
			name: "unknown field on uses action",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    when: always\n    with:\n      image: " + testGoImage + "\n",
		},
		{
			name: "combine uses with commands",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    commands: [echo hi]\n    with:\n      image: " + testGoImage + "\n",
		},
		{
			name: "with without uses",
			yaml: "actions:\n  - name: verify\n    image: " + testGoImage + "\n    with:\n      foo: bar\n    commands: [echo hi]\n",
		},
		{
			name: "container override on request template",
			yaml: "actions:\n  - name: review\n    uses: kodema/review-gate@v1\n    env:\n      FOO: bar\n    with:\n      resource: git-repo-1\n      candidate: abc\n",
		},
		{
			name: "subject override on container template",
			yaml: "actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    subject:\n      foo: bar\n    with:\n      image: " + testGoImage + "\n",
		},
		{
			name: "yaml alias in pipeline",
			yaml: "x: &img " + testGoImage + "\nactions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    with:\n      image: *img\n",
		},
		{
			name: "yaml alias in template",
			yaml: "actions:\n  - name: verify\n    uses: ./alias.yaml\n",
		},
		{
			name: "yaml merge key in template",
			yaml: "actions:\n  - name: verify\n    uses: ./merge.yaml\n",
		},
		{
			name: "undefined param referenced in template",
			yaml: "actions:\n  - name: verify\n    uses: ./undef-param.yaml\n    with:\n      image: " + testGoImage + "\n",
		},
		{
			name: "non-scalar param interpolated in string",
			yaml: "actions:\n  - name: verify\n    uses: ./nonscalar-interp.yaml\n    with:\n      items: [a, b]\n",
		},
		{
			name: "unknown top-level key in template",
			yaml: "actions:\n  - name: verify\n    uses: ./unknown-root.yaml\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pipeline.RenderPipelineYAML([]byte(tc.yaml), pipeline.RenderOptions{LocalBaseDir: dir})
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}
}

func TestPlainPipelineBytesPreservedUnchanged(t *testing.T) {
	plain := []byte("# comment preserved\r\nactions:\r\n  - name: hello\r\n    image: " + testGoImage + "\r\n    commands:\r\n      - echo hi\r\n")
	out, err := pipeline.RenderPipelineYAML(plain, pipeline.RenderOptions{})
	requireNoError(t, err, "RenderPipelineYAML plain")
	if !bytes.Equal(out, plain) {
		t.Fatalf("plain YAML bytes altered:\ngot:  %q\nwant: %q", out, plain)
	}
}

func envHasValue(env []definition.EnvVar, name id.EnvName, value string) bool {
	for _, entry := range env {
		if entry.Name == name && entry.Value == value {
			return true
		}
	}
	return false
}

func TestCanonicalScalarInterpolationBoolAndInt(t *testing.T) {
	boolCases := []struct {
		raw  string
		want string
	}{
		{raw: "true", want: "rebase=true"},
		{raw: "True", want: "rebase=true"},
		{raw: "TRUE", want: "rebase=true"},
		{raw: "false", want: "rebase=false"},
		{raw: "False", want: "rebase=false"},
		{raw: "FALSE", want: "rebase=false"},
	}
	for _, tc := range boolCases {
		t.Run("merge-main rebase "+tc.raw, func(t *testing.T) {
			src := []byte("actions:\n  - name: merge\n    uses: kodema/merge-main@v1\n    with:\n      image: " + testGitImage + "\n      rebase: " + tc.raw + "\n")
			rendered, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{})
			requireNoError(t, err, "RenderPipelineYAML rebase "+tc.raw)
			decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
			requireNoError(t, err, "Decode rebase "+tc.raw)
			if err := definition.Validate(decoded); err != nil {
				t.Fatalf("definition.Validate(rebase=%s) = %v", tc.raw, err)
			}
			cmds := strings.Join(decoded.Actions[0].Container.Commands, "\n")
			if !strings.Contains(cmds, tc.want) {
				t.Fatalf("commands for rebase=%s missing %q:\n%s", tc.raw, tc.want, cmds)
			}
		})
	}

	t.Run("verify-go int canonicalization and negative guards", func(t *testing.T) {
		src := []byte("actions:\n  - name: verify\n    uses: kodema/verify-go@v1\n    with:\n      image: " + testGoImage + "\n      depth: +2\n      max_bytes: +4096\n")
		rendered, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{})
		requireNoError(t, err, "RenderPipelineYAML verify-go int")
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		requireNoError(t, err, "Decode verify-go int")
		cmds := strings.Join(decoded.Actions[0].Container.Commands, "\n")
		for _, want := range []string{"depth=2", "max_bytes=4096", "depth must be >= 0", "max_bytes must be >= 0"} {
			if !strings.Contains(cmds, want) {
				t.Fatalf("verify-go commands missing %q:\n%s", want, cmds)
			}
		}
	})

	t.Run("opencode and verify-node subshell cd", func(t *testing.T) {
		src := []byte("actions:\n  - name: agent\n    uses: kodema/opencode@v1\n    with:\n      image: " + testOpenCodeImage + "\n      workdir: relative/repo\n  - name: node\n    uses: kodema/verify-node@v1\n    with:\n      image: " + testNodeImage + "\n")
		rendered, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{})
		requireNoError(t, err, "RenderPipelineYAML opencode+verify-node")
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		requireNoError(t, err, "Decode opencode+verify-node")
		opencodeCmd2 := decoded.Actions[0].Container.Commands[1]
		if !strings.Contains(opencodeCmd2, "(\n") || !strings.Contains(opencodeCmd2, `cd -- "$STEP_WORKDIR"`) {
			t.Fatalf("opencode command 2 should wrap cd -- in a subshell:\n%s", opencodeCmd2)
		}
		nodeCmds := strings.Join(decoded.Actions[1].Container.Commands, "\n")
		for _, want := range []string{`cd -- "$STEP_WORKDIR"`, "depth must be >= 0", "max_bytes must be >= 0"} {
			if !strings.Contains(nodeCmds, want) {
				t.Fatalf("verify-node commands missing %q:\n%s", want, nodeCmds)
			}
		}
	})
}

func TestLocalTemplateOversizedSymlinkEscapeAndExpansionBombs(t *testing.T) {
	t.Run("oversized local template file rejected before parsing", func(t *testing.T) {
		dir := t.TempDir()
		// Create a file strictly larger than DefaultLimits.MaxYAMLBytes (1 MiB).
		oversized := append([]byte("kind: template\naction:\n  image: "+testGoImage+"\n  commands:\n    - echo "), bytes.Repeat([]byte("a"), pipeline.DefaultLimits.MaxYAMLBytes+64)...)
		if err := os.WriteFile(filepath.Join(dir, "huge.yaml"), oversized, 0o600); err != nil {
			t.Fatalf("write huge.yaml: %v", err)
		}
		doc := []byte("actions:\n  - name: step\n    uses: ./huge.yaml\n")
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)

		// Also verify custom tighter MaxYAMLBytes limit.
		smallLimits := pipeline.Limits{MaxYAMLBytes: 256, MaxDepth: 64}
		medium := append([]byte("kind: template\naction:\n  image: "+testGoImage+"\n  commands:\n    - echo "), bytes.Repeat([]byte("b"), 512)...)
		if err := os.WriteFile(filepath.Join(dir, "medium.yaml"), medium, 0o600); err != nil {
			t.Fatalf("write medium.yaml: %v", err)
		}
		_, err = pipeline.RenderPipelineYAML([]byte("actions:\n  - name: step\n    uses: ./medium.yaml\n"), pipeline.RenderOptions{
			LocalBaseDir: dir,
			Limits:       smallLimits,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("symlink to out-of-tree directory reports consistent confinement error", func(t *testing.T) {
		parent := t.TempDir()
		baseDir := filepath.Join(parent, "project")
		outsideDir := filepath.Join(parent, "outside-dir")
		if err := os.MkdirAll(baseDir, 0o755); err != nil {
			t.Fatalf("mkdir baseDir: %v", err)
		}
		if err := os.MkdirAll(outsideDir, 0o755); err != nil {
			t.Fatalf("mkdir outsideDir: %v", err)
		}
		if err := os.Symlink(outsideDir, filepath.Join(baseDir, "escape-dir.yaml")); err != nil {
			t.Fatalf("symlink outsideDir: %v", err)
		}
		if err := os.Symlink("/etc", filepath.Join(baseDir, "escape-etc.yaml")); err != nil {
			t.Fatalf("symlink /etc: %v", err)
		}
		if err := os.Symlink(filepath.Join(outsideDir, "missing.yaml"), filepath.Join(baseDir, "escape-dangling.yaml")); err != nil {
			t.Fatalf("symlink dangling: %v", err)
		}

		for _, ref := range []string{"./escape-dir.yaml", "./escape-etc.yaml", "./escape-dangling.yaml"} {
			doc := []byte("actions:\n  - name: step\n    uses: " + ref + "\n")
			_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: baseDir})
			requireFaultClass(t, err, fault.InvalidInput)
			if !strings.Contains(err.Error(), "escapes the allowed template directory") {
				t.Fatalf("ref %s error = %q; want confinement error", ref, err.Error())
			}
		}
	})

	t.Run("depth 1 string repetition bomb fails fast", func(t *testing.T) {
		dir := t.TempDir()
		// 200 KiB payload repeated 10x in one template command -> 2 MiB > 1 MiB limit.
		reps := strings.Repeat("{{ params.s }}", 10)
		tpl := "kind: template\nparams:\n  - name: s\n    type: string\n    required: true\naction:\n  image: " + testGoImage + "\n  commands:\n    - \"" + reps + "\"\n"
		if err := os.WriteFile(filepath.Join(dir, "repeat.yaml"), []byte(tpl), 0o600); err != nil {
			t.Fatalf("write repeat.yaml: %v", err)
		}
		payload := strings.Repeat("A", 200*1024)
		doc := []byte("actions:\n  - name: bomb\n    uses: ./repeat.yaml\n    with:\n      s: \"" + payload + "\"\n")
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("depth 4 multiplicative node expansion bomb fails fast", func(t *testing.T) {
		dir := t.TempDir()
		// 3 multiplicative delegation levels + leaf (depth 4): each level
		// duplicates the list 40x -> 40^3 * 3 = 192,000+ nodes > maxExpandedNodes.
		makeItems := func(expr string, count int) string {
			var b strings.Builder
			for range count {
				b.WriteString("        - \"" + expr + "\"\n")
			}
			return b.String()
		}
		leaf := "kind: template\nparams:\n  - name: x\n    type: any\n    required: true\naction:\n  image: " + testGoImage + "\n  commands:\n    - echo leaf\n"
		if err := os.WriteFile(filepath.Join(dir, "d4.yaml"), []byte(leaf), 0o600); err != nil {
			t.Fatalf("write d4: %v", err)
		}
		for lvl, next := range map[string]string{"d3.yaml": "./d4.yaml", "d2.yaml": "./d3.yaml", "d1.yaml": "./d2.yaml"} {
			body := "kind: template\nparams:\n  - name: x\n    type: any\n    required: true\naction:\n  uses: " + next + "\n  with:\n    x:\n" + makeItems("{{ params.x }}", 40)
			if err := os.WriteFile(filepath.Join(dir, lvl), []byte(body), 0o600); err != nil {
				t.Fatalf("write %s: %v", lvl, err)
			}
		}
		doc := []byte("actions:\n  - name: bomb\n    uses: ./d1.yaml\n    with:\n      x: [a, b]\n")
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("depth 4 multiplicative string expansion bomb fails fast", func(t *testing.T) {
		dir := t.TempDir()
		// 4 levels each repeating a 1 KiB string 10x -> 10^4 * 1 KiB = 10 MiB > 1 MiB.
		reps := strings.Repeat("{{ params.s }}", 10)
		leaf := "kind: template\nparams:\n  - name: s\n    type: string\n    required: true\naction:\n  image: " + testGoImage + "\n  commands:\n    - \"echo " + reps + "\"\n"
		if err := os.WriteFile(filepath.Join(dir, "s4.yaml"), []byte(leaf), 0o600); err != nil {
			t.Fatalf("write s4: %v", err)
		}
		for lvl, next := range map[string]string{"s3.yaml": "./s4.yaml", "s2.yaml": "./s3.yaml", "s1.yaml": "./s2.yaml"} {
			body := "kind: template\nparams:\n  - name: s\n    type: string\n    required: true\naction:\n  uses: " + next + "\n  with:\n    s: \"" + reps + "\"\n"
			if err := os.WriteFile(filepath.Join(dir, lvl), []byte(body), 0o600); err != nil {
				t.Fatalf("write %s: %v", lvl, err)
			}
		}
		seed := strings.Repeat("x", 1024)
		doc := []byte("actions:\n  - name: bomb\n    uses: ./s1.yaml\n    with:\n      s: \"" + seed + "\"\n")
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)
	})
}

func TestDuplicateMappingKeysRejectedEverywhere(t *testing.T) {
	t.Run("duplicate key in with map bypassed by subject override is rejected", func(t *testing.T) {
		doc := []byte(`actions:
  - name: review
    uses: kodema/review-gate@v1
    with:
      resource:
        dup: a
        dup: b
      candidate: abc123
    subject:
      resource: git-repo-1
`)
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{})
		requireFaultClass(t, err, fault.InvalidInput)
		if !strings.Contains(err.Error(), "duplicate key") {
			t.Fatalf("error = %q; want duplicate key error", err.Error())
		}
	})

	t.Run("duplicate key in template param default is rejected", func(t *testing.T) {
		dir := t.TempDir()
		tpl := `kind: template
params:
  - name: meta
    type: map
    default:
      dup: first
      dup: second
action:
  image: ` + testGoImage + `
  commands:
    - echo hi
`
		if err := os.WriteFile(filepath.Join(dir, "dup-default.yaml"), []byte(tpl), 0o600); err != nil {
			t.Fatalf("write dup-default.yaml: %v", err)
		}
		doc := []byte("actions:\n  - name: step\n    uses: ./dup-default.yaml\n    with:\n      meta:\n        clean: ok\n")
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)
		if !strings.Contains(err.Error(), "duplicate key") {
			t.Fatalf("error = %q; want duplicate key error", err.Error())
		}
	})

	t.Run("non-string mapping key in with map is rejected", func(t *testing.T) {
		doc := []byte(`actions:
  - name: review
    uses: kodema/review-gate@v1
    with:
      resource:
        123: value
      candidate: abc123
    subject:
      resource: git-repo-1
`)
		_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{})
		requireFaultClass(t, err, fault.InvalidInput)
	})
}

func TestMultiActionMacroExpansionFixes(t *testing.T) {
	t.Run("single-action wrapper around multi-action macro does not double-prefix", func(t *testing.T) {
		dir := t.TempDir()
		macro := `kind: template
actions:
  - name: a
    image: ` + testGoImage + `
    outputs: [out]
    commands: [echo a]
  - name: b
    request: role/reviewer
    subject:
      operation: deploy.approve
      resource: repo-1
      candidate:
        from: a.outputs.out
    outputs: [approved]
`
		wrapperNoName := `kind: template
action:
  uses: ./macro.yaml
`
		wrapperWithName := `kind: template
action:
  name: inner
  uses: ./macro.yaml
`
		for name, body := range map[string]string{
			"macro.yaml":             macro,
			"wrapper-no-name.yaml":   wrapperNoName,
			"wrapper-with-name.yaml": wrapperWithName,
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}

		// Wrapper without subNode name: foo -> foo-a, foo-b (NOT foo-foo-a, foo-foo-b).
		rendered, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: foo\n    uses: ./wrapper-no-name.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render wrapper-no-name")
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		requireNoError(t, err, "decode wrapper-no-name")
		if len(decoded.Actions) != 2 || decoded.Actions[0].Name != "foo-a" || decoded.Actions[1].Name != "foo-b" {
			t.Fatalf("wrapper-no-name action names = %v; want [foo-a foo-b]", []id.ActionName{decoded.Actions[0].Name, decoded.Actions[1].Name})
		}
		cand := decoded.Actions[1].Request.Subject.Fields()["candidate"]
		if cand.Kind != definition.SubjectReference || cand.Reference.Action != "foo-a" || cand.Reference.Key != "out" {
			t.Fatalf("wrapper-no-name candidate = %+v; want foo-a.outputs.out", cand)
		}

		// Wrapper with explicit inner name: foo -> foo-inner-a, foo-inner-b.
		rendered2, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: foo\n    uses: ./wrapper-with-name.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render wrapper-with-name")
		decoded2, err := pipeline.Decode(rendered2, pipeline.DefaultLimits)
		requireNoError(t, err, "decode wrapper-with-name")
		if len(decoded2.Actions) != 2 || decoded2.Actions[0].Name != "foo-inner-a" || decoded2.Actions[1].Name != "foo-inner-b" {
			t.Fatalf("wrapper-with-name action names = %v; want [foo-inner-a foo-inner-b]", []id.ActionName{decoded2.Actions[0].Name, decoded2.Actions[1].Name})
		}
		cand2 := decoded2.Actions[1].Request.Subject.Fields()["candidate"]
		if cand2.Kind != definition.SubjectReference || cand2.Reference.Action != "foo-inner-a" || cand2.Reference.Key != "out" {
			t.Fatalf("wrapper-with-name candidate = %+v; want foo-inner-a.outputs.out", cand2)
		}
	})

	t.Run("caller output reference is not hijacked by macro internal sibling with same name", func(t *testing.T) {
		dir := t.TempDir()
		macro := `kind: template
params:
  - name: upstream
    type: any
    required: true
actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands: [echo macro-check]
  - name: gate
    uses: kodema/review-gate@v1
    with:
      resource: git-repo-1
      candidate: "{{ params.upstream }}"
    subject:
      internal_commit:
        from: check.outputs.commit
`
		outer := `kind: template
params:
  - name: upstream
    type: any
    required: true
actions:
  - uses: ./macro.yaml
    with:
      upstream: "{{ params.upstream }}"
`
		if err := os.WriteFile(filepath.Join(dir, "macro.yaml"), []byte(macro), 0o600); err != nil {
			t.Fatalf("write macro.yaml: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "outer.yaml"), []byte(outer), 0o600); err != nil {
			t.Fatalf("write outer.yaml: %v", err)
		}

		for _, ref := range []string{"./macro.yaml", "./outer.yaml"} {
			doc := []byte(`actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands: [echo caller-check]
  - name: backend
    uses: ` + ref + `
    with:
      upstream:
        from: check.outputs.commit
`)
			rendered, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
			requireNoError(t, err, "render "+ref)
			decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
			requireNoError(t, err, "decode "+ref)
			if len(decoded.Actions) != 3 {
				t.Fatalf("%s actions len = %d; want 3", ref, len(decoded.Actions))
			}
			gate := decoded.Actions[2]
			if gate.Name != "backend-gate" {
				t.Fatalf("%s gate name = %q; want backend-gate", ref, gate.Name)
			}
			fields := gate.Request.Subject.Fields()
			// Caller-supplied reference MUST remain check.outputs.commit (NOT hijacked to backend-check).
			if fields["candidate"].Kind != definition.SubjectReference || fields["candidate"].Reference.Action != "check" || fields["candidate"].Reference.Key != "commit" {
				t.Fatalf("%s candidate hijacked: %+v; want check.outputs.commit", ref, fields["candidate"])
			}
			// Internal sibling reference MUST be rewired to backend-check.outputs.commit.
			if fields["internal_commit"].Kind != definition.SubjectReference || fields["internal_commit"].Reference.Action != "backend-check" || fields["internal_commit"].Reference.Key != "commit" {
				t.Fatalf("%s internal_commit not rewired: %+v; want backend-check.outputs.commit", ref, fields["internal_commit"])
			}
		}
	})

	t.Run("nested multi-action steps rewire subsequent outer sibling references (named and unnamed)", func(t *testing.T) {
		dir := t.TempDir()
		inner := `kind: template
actions:
  - name: build
    image: ` + testGoImage + `
    outputs: [artifact]
    commands: [echo build]
  - name: test
    image: ` + testGoImage + `
    outputs: [report]
    commands: [echo test]
`
		outerNamed := `kind: template
actions:
  - name: sub
    uses: ./inner.yaml
  - name: gate
    request: role/reviewer
    subject:
      operation: deploy.approve
      resource: repo-1
      artifact:
        from: sub-build.outputs.artifact
      report:
        from: sub-test.outputs.report
    outputs: [approved]
`
		outerUnnamed := `kind: template
actions:
  - uses: ./inner.yaml
  - name: gate
    request: role/reviewer
    subject:
      operation: deploy.approve
      resource: repo-1
      artifact:
        from: build.outputs.artifact
      report:
        from: test.outputs.report
    outputs: [approved]
`
		for name, body := range map[string]string{
			"inner.yaml":         inner,
			"outer-named.yaml":   outerNamed,
			"outer-unnamed.yaml": outerUnnamed,
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}

		// Named nested multi-action step.
		renderedNamed, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: app\n    uses: ./outer-named.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render outer-named")
		decodedNamed, err := pipeline.Decode(renderedNamed, pipeline.DefaultLimits)
		requireNoError(t, err, "decode outer-named")
		if len(decodedNamed.Actions) != 3 || decodedNamed.Actions[0].Name != "app-sub-build" || decodedNamed.Actions[1].Name != "app-sub-test" || decodedNamed.Actions[2].Name != "app-gate" {
			t.Fatalf("outer-named actions = %+v", decodedNamed.Actions)
		}
		namedFields := decodedNamed.Actions[2].Request.Subject.Fields()
		if namedFields["artifact"].Reference.Action != "app-sub-build" || namedFields["report"].Reference.Action != "app-sub-test" {
			t.Fatalf("outer-named gate refs not rewired: artifact=%+v report=%+v", namedFields["artifact"], namedFields["report"])
		}

		// Unnamed nested multi-action step.
		renderedUnnamed, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: app\n    uses: ./outer-unnamed.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render outer-unnamed")
		decodedUnnamed, err := pipeline.Decode(renderedUnnamed, pipeline.DefaultLimits)
		requireNoError(t, err, "decode outer-unnamed")
		if len(decodedUnnamed.Actions) != 3 || decodedUnnamed.Actions[0].Name != "app-build" || decodedUnnamed.Actions[1].Name != "app-test" || decodedUnnamed.Actions[2].Name != "app-gate" {
			t.Fatalf("outer-unnamed actions = %+v", decodedUnnamed.Actions)
		}
		unnamedFields := decodedUnnamed.Actions[2].Request.Subject.Fields()
		if unnamedFields["artifact"].Reference.Action != "app-build" || unnamedFields["report"].Reference.Action != "app-test" {
			t.Fatalf("outer-unnamed gate refs not rewired: artifact=%+v report=%+v", unnamedFields["artifact"], unnamedFields["report"])
		}
	})
}

func TestTemplateRequiresKindTemplate(t *testing.T) {
	dir := t.TempDir()
	// Plain pipeline file without `kind: template`.
	plainPipeline := "actions:\n  - name: build\n    image: " + testGoImage + "\n    commands: [echo hi]\n"
	if err := os.WriteFile(filepath.Join(dir, "other-pipeline.yaml"), []byte(plainPipeline), 0o600); err != nil {
		t.Fatalf("write other-pipeline.yaml: %v", err)
	}
	doc := []byte("actions:\n  - name: step\n    uses: ./other-pipeline.yaml\n")
	_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)
	if !strings.Contains(err.Error(), "kind: template") {
		t.Fatalf("error = %q; want message requiring kind: template", err.Error())
	}
}

func TestNestedSubdirectoryLocalTemplates(t *testing.T) {
	dir := t.TempDir()
	subDir := filepath.Join(dir, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	sibling := "kind: template\naction:\n  image: " + testGoImage + "\n  commands: [echo from-sibling]\n"
	aTpl := "kind: template\naction:\n  uses: ./sibling.yaml\n"
	escapeTpl := "kind: template\naction:\n  uses: ./../root.yaml\n"
	rootTpl := "kind: template\naction:\n  image: " + testGoImage + "\n  commands: [echo root]\n"

	for path, body := range map[string]string{
		filepath.Join(subDir, "sibling.yaml"): sibling,
		filepath.Join(subDir, "a.yaml"):       aTpl,
		filepath.Join(subDir, "escape.yaml"):  escapeTpl,
		filepath.Join(dir, "root.yaml"):       rootTpl,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}

	// ./sub/a.yaml -> ./sibling.yaml resolves relative to sub/ and succeeds.
	rendered, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: step\n    uses: ./sub/a.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
	requireNoError(t, err, "render nested subdir sibling")
	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	requireNoError(t, err, "decode nested subdir sibling")
	if decoded.Actions[0].Container.Commands[0] != "echo from-sibling" {
		t.Fatalf("command = %q; want echo from-sibling", decoded.Actions[0].Container.Commands[0])
	}

	// ./sub/escape.yaml -> ./../root.yaml is refused (parent traversal disallowed).
	_, err = pipeline.RenderPipelineYAML([]byte("actions:\n  - name: step\n    uses: ./sub/escape.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)
}

func TestMultiActionCallerReferenceOriginEdgeCases(t *testing.T) {
	t.Run("scalar from param is not hijacked by sibling step name", func(t *testing.T) {
		dir := t.TempDir()
		macro := `kind: template
params:
  - name: upstream_ref
    type: string
    required: true
actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands:
      - echo internal-check
  - name: gate
    request: role/reviewer
    timeout: 5m
    subject:
      caller_candidate:
        from: "{{ params.upstream_ref }}"
      internal_candidate:
        from: check.outputs.commit
`
		if err := os.WriteFile(filepath.Join(dir, "macro.yaml"), []byte(macro), 0o600); err != nil {
			t.Fatalf("write macro.yaml: %v", err)
		}
		doc := `actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands:
      - echo caller-check
  - name: backend
    uses: ./macro.yaml
    with:
      upstream_ref: check.outputs.commit
`
		rendered, err := pipeline.RenderPipelineYAML([]byte(doc), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render scalar from param macro")
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		requireNoError(t, err, "decode scalar from param macro")
		if len(decoded.Actions) != 3 {
			t.Fatalf("actions len = %d; want 3", len(decoded.Actions))
		}
		fields := decoded.Actions[2].Request.Subject.Fields()
		if fields["caller_candidate"].Reference.Action != "check" {
			t.Fatalf("caller_candidate hijacked: got %+v; want action=check", fields["caller_candidate"].Reference)
		}
		if fields["internal_candidate"].Reference.Action != "backend-check" {
			t.Fatalf("internal_candidate not rewired: got %+v; want action=backend-check", fields["internal_candidate"].Reference)
		}
	})

	t.Run("map param unpacked via mergeMappingField keeps caller origin depth", func(t *testing.T) {
		dir := t.TempDir()
		inner := `kind: template
params:
  - name: extra_subject
    type: map
    required: true
actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands:
      - echo inner-check
  - name: gate
    uses: kodema/review-gate@v1
    with:
      resource: repo-1
      candidate:
        from: check.outputs.commit
    subject: "{{ params.extra_subject }}"
`
		outer := `kind: template
params:
  - name: extra_subject
    type: map
    required: true
actions:
  - uses: ./inner.yaml
    with:
      extra_subject: "{{ params.extra_subject }}"
`
		if err := os.WriteFile(filepath.Join(dir, "inner.yaml"), []byte(inner), 0o600); err != nil {
			t.Fatalf("write inner.yaml: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dir, "outer.yaml"), []byte(outer), 0o600); err != nil {
			t.Fatalf("write outer.yaml: %v", err)
		}
		doc := `actions:
  - name: check
    image: ` + testGoImage + `
    outputs: [commit]
    commands:
      - echo caller-check
  - name: app
    uses: ./outer.yaml
    with:
      extra_subject:
        caller_ref:
          from: check.outputs.commit
`
		rendered, err := pipeline.RenderPipelineYAML([]byte(doc), pipeline.RenderOptions{LocalBaseDir: dir})
		requireNoError(t, err, "render unpacked map param macro")
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		requireNoError(t, err, "decode unpacked map param macro")
		if len(decoded.Actions) != 3 {
			t.Fatalf("actions len = %d; want 3", len(decoded.Actions))
		}
		fields := decoded.Actions[2].Request.Subject.Fields()
		if fields["caller_ref"].Reference.Action != "check" {
			t.Fatalf("caller_ref hijacked after mergeMappingField: got %+v; want action=check", fields["caller_ref"].Reference)
		}
		if fields["candidate"].Reference.Action != "app-check" {
			t.Fatalf("internal candidate not rewired: got %+v; want action=app-check", fields["candidate"].Reference)
		}
	})
}
