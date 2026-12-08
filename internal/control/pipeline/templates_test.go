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
