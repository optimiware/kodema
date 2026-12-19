package pipeline_test

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeGitTemplateFetcher struct {
	calls []pipeline.GitTemplateRequest
	fn    func(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error)
}

func (f *fakeGitTemplateFetcher) FetchGitTemplate(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
	f.calls = append(f.calls, req)
	return f.fn(ctx, scope, actor, req)
}

func gitTestScopeAndActor() (tenancy.Scope, authorize.Principal) {
	scope := tenancy.Scope{TenantID: id.TenantID("t-1"), ProjectID: id.ProjectID("p-1")}
	actor := authorize.Principal{
		ID:      id.PrincipalID("user-eng"),
		Kind:    identity.KindHuman,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
	}
	return scope, actor
}

func TestGitTemplateSingleMacroRelativeAndScriptsAutoPin(t *testing.T) {
	shaA := strings.Repeat("a", 40)
	shaB := strings.Repeat("b", 40)
	scope, actor := gitTestScopeAndActor()

	fetcher := &fakeGitTemplateFetcher{
		fn: func(_ context.Context, gotScope tenancy.Scope, gotActor authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
			if gotScope != scope || gotActor.ID != actor.ID {
				t.Fatalf("unexpected scope/actor: %+v %+v", gotScope, gotActor)
			}
			switch req.Repository {
			case "templates":
				if req.Ref != "v1" && req.Ref != shaA {
					return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "ref not found")
				}
				switch req.Path {
				case "ci/single.yaml":
					return pipeline.GitTemplateResult{
						ResolvedSHA: shaA,
						Content: []byte(`kind: template
params:
  - name: target
    default: "./..."
scripts:
  - path: bin
action:
  image: ` + testGoImage + `
  commands:
    - run-plugin {{ params.target }}
`),
					}, nil
				case "ci/macro.yaml":
					return pipeline.GitTemplateResult{
						ResolvedSHA: shaA,
						Content: []byte(`kind: template
params:
  - name: cmd
    required: true
scripts:
  - {}
actions:
  - name: prep
    uses: ./sub/helper.yaml
    with:
      cmd: "{{ params.cmd }}"
  - name: gate
    request: role/reviewer
    subject:
      operation: approval
      step: {from: prep.outputs.done}
  - name: finalize
    uses: ../shared/finish.yaml
`),
					}, nil
				case "ci/sub/helper.yaml":
					return pipeline.GitTemplateResult{
						ResolvedSHA: shaA,
						Content: []byte(`kind: template
params:
  - name: cmd
    required: true
action:
  image: ` + testGoImage + `
  scripts:
    - path: tools
  outputs: [done]
  commands:
    - "{{ params.cmd }}"
`),
					}, nil
				case "shared/finish.yaml":
					return pipeline.GitTemplateResult{
						ResolvedSHA: shaA,
						Content: []byte(`kind: template
action:
  image: ` + testGoImage + `
  commands:
    - finish-plugin
`),
					}, nil
				}
			case "platform/plugins":
				if req.Ref == "refs/tags/v2" && req.Path == "deploy.yaml" {
					return pipeline.GitTemplateResult{
						ResolvedSHA: shaB,
						Content: []byte(`kind: template
scripts:
  - repository: platform/plugins
  - repository: platform/common
    ref: refs/tags/v1
    path: lib
action:
  image: ` + testGoImage + `
  commands:
    - deploy-now
`),
					}, nil
				}
			}
			return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "not found: "+req.Repository+":"+req.Path+"@"+req.Ref)
		},
	}

	// Place a decoy local file at ./sub/helper.yaml to prove git:// NEVER reads
	// local workstation files even when LocalBaseDir is populated.
	localDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(localDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "sub", "helper.yaml"), []byte("kind: template\naction:\n  image: "+testNodeImage+"\n  commands: [local-hijack]\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	doc := []byte(`scripts:
  - platform/common@refs/tags/v1
actions:
  - name: unit
    uses: git://templates/ci/single.yaml@v1
    scripts:
      - repository: templates
        ref: ` + shaA + `
        path: bin
      - platform/extra@v3
  - name: flow
    uses: git://templates/ci/macro.yaml@v1
    with:
      cmd: echo hi
  - name: deploy
    uses: git://platform/plugins//deploy.yaml@refs/tags/v2
`)

	rendered, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{
		Context:      context.Background(),
		Scope:        scope,
		Actor:        actor,
		LocalBaseDir: localDir,
		GitTemplates: fetcher,
	})
	if err != nil {
		t.Fatalf("RenderPipelineYAML: %v", err)
	}
	if strings.Contains(string(rendered), "local-hijack") {
		t.Fatalf("git:// template read local workstation file:\n%s", rendered)
	}
	if strings.Contains(string(rendered), "uses:") {
		t.Fatalf("rendered output still contains uses:\n%s", rendered)
	}

	decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode rendered: %v\n%s", err, rendered)
	}
	if len(decoded.Actions) != 5 {
		t.Fatalf("actions len = %d; want 5\n%s", len(decoded.Actions), rendered)
	}

	// Action 0 ("unit"): template {path: bin} auto-pinned to templates@shaA,
	// deduped against caller's identical mount, merged with platform/extra@v3.
	unitScripts := decoded.Actions[0].Container.Scripts
	wantUnit := []definition.ScriptMount{
		{Repository: "templates", Ref: shaA, Path: "bin"},
		{Repository: "platform/extra", Ref: "refs/heads/v3"},
	}
	if len(unitScripts) != len(wantUnit) || unitScripts[0] != wantUnit[0] || unitScripts[1] != wantUnit[1] {
		t.Fatalf("unit scripts = %+v; want %+v", unitScripts, wantUnit)
	}

	// Action 1 ("flow-prep"): macro top-level {} auto-pinned to templates@shaA
	// + nested sub-template {path: tools} auto-pinned to templates@shaA.
	if decoded.Actions[1].Name != "flow-prep" {
		t.Fatalf("action[1].Name = %q; want flow-prep", decoded.Actions[1].Name)
	}
	prepScripts := decoded.Actions[1].Container.Scripts
	wantPrep := []definition.ScriptMount{
		{Repository: "templates", Ref: shaA},
		{Repository: "templates", Ref: shaA, Path: "tools"},
	}
	if len(prepScripts) != len(wantPrep) || prepScripts[0] != wantPrep[0] || prepScripts[1] != wantPrep[1] {
		t.Fatalf("flow-prep scripts = %+v; want %+v", prepScripts, wantPrep)
	}

	// Action 2 ("flow-gate"): request action receives NO scripts and rewired sibling ref.
	if decoded.Actions[2].Name != "flow-gate" || decoded.Actions[2].Request == nil {
		t.Fatalf("action[2] = %+v; want flow-gate request", decoded.Actions[2])
	}
	stepField := decoded.Actions[2].Request.Subject.Fields()["step"]
	if stepField.Reference.Action != "flow-prep" {
		t.Fatalf("rewired sibling ref = %+v; want flow-prep", stepField)
	}

	// Action 3 ("flow-finalize"): from ../shared/finish.yaml, gets macro's templates@shaA.
	if decoded.Actions[3].Name != "flow-finalize" {
		t.Fatalf("action[3].Name = %q; want flow-finalize", decoded.Actions[3].Name)
	}
	if len(decoded.Actions[3].Container.Scripts) != 1 || decoded.Actions[3].Container.Scripts[0] != (definition.ScriptMount{Repository: "templates", Ref: shaA}) {
		t.Fatalf("flow-finalize scripts = %+v", decoded.Actions[3].Container.Scripts)
	}

	// Action 4 ("deploy"): multi-segment repo platform/plugins auto-pinned to shaB + explicit external platform/common@refs/tags/v1.
	deployScripts := decoded.Actions[4].Container.Scripts
	wantDeploy := []definition.ScriptMount{
		{Repository: "platform/plugins", Ref: shaB},
		{Repository: "platform/common", Ref: "refs/tags/v1", Path: "lib"},
	}
	if len(deployScripts) != len(wantDeploy) || deployScripts[0] != wantDeploy[0] || deployScripts[1] != wantDeploy[1] {
		t.Fatalf("deploy scripts = %+v; want %+v", deployScripts, wantDeploy)
	}

	// Verify relative sub-templates fetched using the exact resolved 40-hex SHA.
	foundHelperAtSHA := false
	foundFinishAtSHA := false
	for _, call := range fetcher.calls {
		if call.Repository == "templates" && call.Path == "ci/sub/helper.yaml" && call.Ref == shaA {
			foundHelperAtSHA = true
		}
		if call.Repository == "templates" && call.Path == "shared/finish.yaml" && call.Ref == shaA {
			foundFinishAtSHA = true
		}
	}
	if !foundHelperAtSHA || !foundFinishAtSHA {
		t.Fatalf("relative git sub-templates did not fetch at resolved SHA %s: calls=%+v", shaA, fetcher.calls)
	}

	// Idempotency: re-rendering flat YAML preserves exact bytes.
	rerendered, err := pipeline.RenderPipelineYAML(rendered, pipeline.RenderOptions{})
	if err != nil {
		t.Fatalf("re-render: %v", err)
	}
	if !bytes.Equal(rendered, rerendered) {
		t.Fatalf("re-render changed bytes")
	}
}

func TestScriptShorthandUsesOnlyItsOwnOrigin(t *testing.T) {
	scope, actor := gitTestScopeAndActor()
	sha := strings.Repeat("c", 40)
	action := "  image: " + testGoImage + "\n  commands: [echo hi]\n"
	plain, err := pipeline.Decode([]byte("scripts: [templates]\nactions:\n- name: run\n"+action), pipeline.DefaultLimits)
	if err != nil || len(plain.Scripts) != 1 || plain.Scripts[0].Ref != definition.DefaultScriptRef {
		t.Fatalf("plain shorthand: %+v, %v", plain.Scripts, err)
	}
	for _, script := range []string{"templates", "other/repo", `{repository: templates, ref: ""}`} {
		fetcher := &fakeGitTemplateFetcher{fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
			return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\nscripts: [" + script + "]\naction:\n" + action)}, nil
		}}
		rendered, err := pipeline.RenderPipelineYAML([]byte("actions:\n- name: run\n  uses: git://templates/a.yaml@v1\n"),
			pipeline.RenderOptions{Scope: scope, Actor: actor, GitTemplates: fetcher})
		if script != "templates" {
			requireFaultClass(t, err, fault.InvalidInput)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		if err != nil {
			t.Fatal(err)
		}
		if got := decoded.Actions[0].Container.Scripts; len(got) != 1 || got[0].Ref != sha {
			t.Fatalf("template lost its own commit: %+v", got)
		}
	}
}

func TestGitTemplateScriptsValidationAndMaxFourCap(t *testing.T) {
	sha := strings.Repeat("c", 40)
	scope, actor := gitTestScopeAndActor()

	t.Run("omitting repository in local template is refused", func(t *testing.T) {
		dir := t.TempDir()
		tpl := `kind: template
scripts:
  - path: bin
action:
  image: ` + testGoImage + `
  commands: [echo hi]
`
		if err := os.WriteFile(filepath.Join(dir, "bad.yaml"), []byte(tpl), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: ./bad.yaml\n"), pipeline.RenderOptions{LocalBaseDir: dir})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("explicit external repository without ref in git template is refused", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
scripts:
  - repository: other/repo
action:
  image: ` + testGoImage + `
  commands: [echo hi]
`),
				}, nil
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("omitted repository with explicit ref inside git template binds to template repo", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
scripts:
  - ref: refs/tags/v2
    path: bin
action:
  image: ` + testGoImage + `
  commands: [echo hi]
`),
				}, nil
			},
		}
		rendered, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		if err != nil {
			t.Fatalf("RenderPipelineYAML: %v", err)
		}
		decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		want := definition.ScriptMount{Repository: "templates", Ref: "refs/tags/v2", Path: "bin"}
		if len(decoded.Actions[0].Container.Scripts) != 1 || decoded.Actions[0].Container.Scripts[0] != want {
			t.Fatalf("scripts = %+v; want %+v", decoded.Actions[0].Container.Scripts, want)
		}
	})

	t.Run("template scripts on request-only template are refused", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
scripts:
  - path: bin
action:
  request: role/reviewer
  subject:
    operation: review
`),
				}, nil
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: gate\n    uses: git://templates/req.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("merged pipeline + template + caller scripts enforce max 4 cap", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
scripts:
  - path: bin
  - repository: org/s2
    ref: refs/tags/v1
action:
  image: ` + testGoImage + `
  commands: [echo hi]
`),
				}, nil
			},
		}
		// 2 pipeline + 2 template (1 overlaps with pipeline) + 1 caller = 4 unique -> OK
		okDoc := []byte(`scripts:
  - org/s1@v1
  - org/s2@refs/tags/v1
actions:
  - name: build
    uses: git://templates/a.yaml@v1
    scripts:
      - org/s3@v1
`)
		if _, err := pipeline.RenderPipelineYAML(okDoc, pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		}); err != nil {
			t.Fatalf("4 deduplicated mounts should succeed: %v", err)
		}

		// 2 pipeline + 2 template (no overlap) + 1 caller = 5 -> REFUSED
		tooManyDoc := []byte(`scripts:
  - org/s1@v1
  - org/s4@v1
actions:
  - name: build
    uses: git://templates/a.yaml@v1
    scripts:
      - org/s3@v1
`)
		_, err := pipeline.RenderPipelineYAML(tooManyDoc, pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})
}

func TestGitTemplateSafetyRejections(t *testing.T) {
	sha := strings.Repeat("d", 40)
	scope, actor := gitTestScopeAndActor()

	t.Run("grammar and reserved repo rejections never call fetcher", func(t *testing.T) {
		badRefs := []string{
			"git://templates/a.yaml",                  // missing @ref
			"git://templates/a.yaml@",                 // empty ref
			"git://templates/a.yaml@v1@v2",            // multiple @
			"git://templates/a.yaml@HEAD",             // unpinned HEAD
			"git://templates/a.yaml@refs/pull/1/head", // unsupported refs namespace
			"git://templates/a.yaml@bad ref",          // whitespace
			"git://templates/a.txt@v1",                // non-yaml extension
			"git://templates/../secret.yaml@v1",       // traversal
			"git://templates/.git/config.yaml@v1",     // .git segment
			"git://templates/.GIT/config.yaml@v1",     // uppercase .GIT
			"git://templates/sub\\a.yaml@v1",          // backslash
			"git://templates//a//b.yaml@v1",           // empty segment in path
			"git://templates///a.yaml@v1",             // leading slash in path
			"git://admin/a.yaml@main",                 // reserved admin repo
			"git://admin/sub//a.yaml@main",            // reserved admin subrepo
			"git://Admin/a.yaml@main",                 // case variant admin
			"git://templates.git/a.yaml@main",         // .git suffix on repo
			"git://templates@v1",                      // missing path
			"git:///templates/a.yaml@v1",              // leading slash
			"git://templates/a.yaml\x00@v1",           // NUL byte
		}
		for _, ref := range badRefs {
			called := false
			fetcher := &fakeGitTemplateFetcher{
				fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
					called = true
					return pipeline.GitTemplateResult{}, nil
				},
			}
			doc := []byte("actions:\n  - name: step\n    uses: \"" + strings.ReplaceAll(ref, "\\", "\\\\") + "\"\n")
			if strings.ContainsRune(ref, 0) {
				doc = []byte("actions:\n  - name: step\n    uses: \"git://templates/a.yaml\\0@v1\"\n")
			}
			_, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{
				Scope: scope, Actor: actor, GitTemplates: fetcher,
			})
			requireFaultClass(t, err, fault.InvalidInput)
			if called {
				t.Fatalf("bad ref %q invoked GitTemplateFetcher", ref)
			}
		}
	})

	t.Run("relative path escape above repo root and .git segment inside git template", func(t *testing.T) {
		for _, badRel := range []string{"../../escape.yaml", "./.git/hook.yaml", "./sub/../../../escape.yaml", "./not-yaml.txt"} {
			fetcher := &fakeGitTemplateFetcher{
				fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
					if req.Path == "ci/root.yaml" {
						return pipeline.GitTemplateResult{
							ResolvedSHA: sha,
							Content:     []byte("kind: template\naction:\n  uses: " + badRel + "\n"),
						}, nil
					}
					t.Fatalf("unexpected fetch for escaped path %+v", req)
					return pipeline.GitTemplateResult{}, nil
				},
			}
			_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/ci/root.yaml@v1\n"), pipeline.RenderOptions{
				Scope: scope, Actor: actor, GitTemplates: fetcher,
			})
			requireFaultClass(t, err, fault.InvalidInput)
		}
	})

	t.Run("cycle detection across ref aliases and relative paths", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				switch req.Path {
				case "a.yaml":
					return pipeline.GitTemplateResult{
						ResolvedSHA: sha,
						Content:     []byte("kind: template\naction:\n  uses: git://templates/b.yaml@v1\n"),
					}, nil
				case "b.yaml":
					// Points back to a.yaml via relative path at the same resolved SHA!
					return pipeline.GitTemplateResult{
						ResolvedSHA: sha,
						Content:     []byte("kind: template\naction:\n  uses: ./a.yaml\n"),
					}, nil
				}
				return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "missing")
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@main\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
		if !strings.Contains(err.Error(), "cycle") {
			t.Fatalf("error = %v; want cycle message", err)
		}
	})

	t.Run("max depth 4 enforced across git chains", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				switch req.Path {
				case "d1.yaml":
					return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\naction:\n  uses: ./d2.yaml\n")}, nil
				case "d2.yaml":
					return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\naction:\n  uses: ./d3.yaml\n")}, nil
				case "d3.yaml":
					return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\naction:\n  uses: ./d4.yaml\n")}, nil
				case "d4.yaml":
					return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\naction:\n  image: " + testGoImage + "\n  commands: [ok]\n")}, nil
				case "d0.yaml":
					return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: []byte("kind: template\naction:\n  uses: ./d1.yaml\n")}, nil
				}
				return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "missing")
			},
		}
		// Depth 4: d1 -> d2 -> d3 -> d4 succeeds.
		if _, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: ok\n    uses: git://templates/d1.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		}); err != nil {
			t.Fatalf("depth 4 failed: %v", err)
		}
		// Depth 5: d0 -> d1 -> d2 -> d3 -> d4 refused.
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: deep\n    uses: git://templates/d0.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("oversized >64KiB git template content is rejected", func(t *testing.T) {
		oversized := append([]byte("kind: template\naction:\n  image: "+testGoImage+"\n  commands:\n    - "), bytes.Repeat([]byte("x"), pipeline.MaxGitTemplateBytes+10)...)
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{ResolvedSHA: sha, Content: oversized}, nil
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: big\n    uses: git://templates/big.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})

	t.Run("invalid non-40-hex ResolvedSHA fails closed", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: "not-a-sha",
					Content:     []byte("kind: template\naction:\n  image: " + testGoImage + "\n  commands: [ok]\n"),
				}, nil
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.DependencyUnavailable)
	})

	t.Run("missing GitTemplateFetcher fails closed", func(t *testing.T) {
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor,
		})
		requireFaultClass(t, err, fault.DependencyUnavailable)
	})

	t.Run("forbidden error from fetcher propagates as forbidden", func(t *testing.T) {
		fetcher := &fakeGitTemplateFetcher{
			fn: func(context.Context, tenancy.Scope, authorize.Principal, pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
				return pipeline.GitTemplateResult{}, fault.New(fault.Forbidden, "no read access")
			},
		}
		_, err := pipeline.RenderPipelineYAML([]byte("actions:\n  - name: a\n    uses: git://templates/a.yaml@v1\n"), pipeline.RenderOptions{
			Scope: scope, Actor: actor, GitTemplates: fetcher,
		})
		requireFaultClass(t, err, fault.Forbidden)
	})
}

func TestPreparePipelineYAMLDefersGitTemplatesAndPreservesPlain(t *testing.T) {
	dir := t.TempDir()
	wrapper := `kind: template
params:
  - name: target
    required: true
scripts:
  - repository: platform/local-helper
    ref: refs/tags/v1
action:
  uses: git://platform/templates//deploy.yaml@v1
  with:
    env: "{{ params.target }}"
`
	if err := os.WriteFile(filepath.Join(dir, "wrapper.yaml"), []byte(wrapper), 0o600); err != nil {
		t.Fatal(err)
	}

	// Plain YAML without uses: preserved byte-for-byte.
	plain := []byte("# comment kept verbatim\nactions:\n  - name: plain\n    image: " + testGoImage + "\n    commands: [echo ok]\n")
	outPlain, hasGit, err := pipeline.PreparePipelineYAML(plain, pipeline.RenderOptions{LocalBaseDir: dir})
	if err != nil {
		t.Fatalf("PreparePipelineYAML plain: %v", err)
	}
	if hasGit {
		t.Fatal("plain pipeline reported hasGit=true")
	}
	if !bytes.Equal(outPlain, plain) {
		t.Fatalf("plain pipeline bytes altered:\ngot:\n%s\nwant:\n%s", outPlain, plain)
	}

	// Mixed local wrapper -> git:// template expands local wrapper offline,
	// defers git://, and finishes cleanly on the server.
	src := []byte(`actions:
  - name: prod
    uses: ./wrapper.yaml
    with:
      target: production
    env:
      CALLER: "yes"
`)
	prepared, hasGit, err := pipeline.PreparePipelineYAML(src, pipeline.RenderOptions{LocalBaseDir: dir})
	if err != nil {
		t.Fatalf("PreparePipelineYAML mixed: %v", err)
	}
	if !hasGit {
		t.Fatal("mixed pipeline reported hasGit=false; want true")
	}
	if strings.Contains(string(prepared), "./wrapper.yaml") {
		t.Fatalf("prepared YAML still contains local wrapper:\n%s", prepared)
	}
	if !strings.Contains(string(prepared), "git://platform/templates//deploy.yaml@v1") {
		t.Fatalf("prepared YAML lost deferred git:// ref:\n%s", prepared)
	}

	// Now finish on server with a fake GitTemplateFetcher (LocalBaseDir empty!).
	sha := strings.Repeat("e", 40)
	scope, actor := gitTestScopeAndActor()
	fetcher := &fakeGitTemplateFetcher{
		fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
			if req.Repository != "platform/templates" || req.Path != "deploy.yaml" || req.Ref != "v1" {
				return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "unexpected")
			}
			return pipeline.GitTemplateResult{
				ResolvedSHA: sha,
				Content: []byte(`kind: template
params:
  - name: env
    required: true
scripts:
  - path: bin
action:
  image: ` + testGoImage + `
  commands:
    - deploy "{{ params.env }}"
`),
			}, nil
		},
	}
	finalYAML, err := pipeline.RenderPipelineYAML(prepared, pipeline.RenderOptions{
		Scope:        scope,
		Actor:        actor,
		GitTemplates: fetcher,
	})
	if err != nil {
		t.Fatalf("server RenderPipelineYAML: %v\nprepared:\n%s", err, prepared)
	}
	decoded, err := pipeline.Decode(finalYAML, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode final: %v\n%s", err, finalYAML)
	}
	if len(decoded.Actions) != 1 || decoded.Actions[0].Name != "prod" {
		t.Fatalf("final actions = %+v", decoded.Actions)
	}
	gotScripts := decoded.Actions[0].Container.Scripts
	if len(gotScripts) != 2 ||
		gotScripts[0] != (definition.ScriptMount{Repository: "platform/templates", Ref: sha, Path: "bin"}) ||
		gotScripts[1] != (definition.ScriptMount{Repository: "platform/local-helper", Ref: "refs/tags/v1"}) {
		t.Fatalf("final scripts = %+v", gotScripts)
	}
}

func TestManagementApplyUpdateRenderAndAdmissionWithGitTemplates(t *testing.T) {
	sha := strings.Repeat("f", 40)
	scope, actor := gitTestScopeAndActor()
	fetcher := &fakeGitTemplateFetcher{
		fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
			if req.Repository == "templates" && req.Path == "build.yaml" && req.Ref == "v1" {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
scripts:
  - path: bin
action:
  image: ` + testGoImage + `
  commands:
    - build-tool
`),
				}, nil
			}
			return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "not found")
		},
	}

	changes := &fakeChangePort{}
	reader := &fakeReader{
		byNameFn: func(context.Context, tenancy.Scope, string) (pipeline.Definition, error) {
			return pipeline.Definition{}, fault.New(fault.NotFound, "not found")
		},
		getFn: func(context.Context, tenancy.Scope, pipeline.PipelineID) (pipeline.Definition, error) {
			return pipeline.Definition{
				ID:      pipeline.PipelineID("pipe-1"),
				Name:    "ci",
				Version: 1,
				YAML:    []byte("actions:\n  - name: old\n    image: " + testGoImage + "\n    commands: [ok]\n"),
			}, nil
		},
	}
	mgmt, err := pipeline.NewManagement(pipeline.ManagementConfig{
		Clock:        fixedClock{now: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)},
		IDs:          &sequentialIDs{},
		Authorizer:   &fakeAuthorizer{},
		Authority:    &fakeAuthorityReader{},
		Changes:      changes,
		Reader:       reader,
		GitTemplates: fetcher,
	})
	if err != nil {
		t.Fatalf("NewManagement: %v", err)
	}

	src := []byte("actions:\n  - name: build\n    uses: git://templates/build.yaml@v1\n")

	// 1. Management.Render returns expanded flat YAML without committing.
	rendered, err := mgmt.Render(context.Background(), pipeline.RenderCommand{
		Actor: actor,
		Scope: scope,
		YAML:  src,
	})
	if err != nil {
		t.Fatalf("Management.Render: %v", err)
	}
	if changes.callCount() != 0 {
		t.Fatalf("Render committed %d units; want 0", changes.callCount())
	}
	if !strings.Contains(string(rendered), sha) || strings.Contains(string(rendered), "uses:") {
		t.Fatalf("Render output unexpected:\n%s", rendered)
	}

	// 2. Management.Apply stores expanded canonical flat YAML with pinned script SHA.
	_, err = mgmt.Apply(context.Background(), pipeline.ApplyCommand{
		Actor:     actor,
		Scope:     scope,
		Name:      "ci",
		YAML:      src,
		CallerKey: "apply-1",
		Content:   receipt.Content{MediaType: "application/json", Bytes: []byte(`{}`)},
	})
	if err != nil {
		t.Fatalf("Management.Apply: %v", err)
	}
	if changes.callCount() != 1 {
		t.Fatalf("Apply units = %d; want 1", changes.callCount())
	}
	if !bytes.Equal(changes.captured()[0].YAML, rendered) {
		t.Fatalf("Apply stored YAML != Render YAML")
	}

	// 2b. Management.Update also expands git:// templates cleanly.
	_, err = mgmt.Update(context.Background(), pipeline.UpdateCommand{
		Actor:           actor,
		Scope:           scope,
		PipelineID:      pipeline.PipelineID("pipe-1"),
		Name:            "ci",
		YAML:            src,
		ExpectedVersion: 1,
		CallerKey:       "update-1",
		Content:         receipt.Content{MediaType: "application/json", Bytes: []byte(`{}`)},
	})
	if err != nil {
		t.Fatalf("Management.Update: %v", err)
	}
	if changes.callCount() != 2 || !bytes.Equal(changes.captured()[1].YAML, rendered) {
		t.Fatalf("Update stored YAML mismatch")
	}

	// 2c. Server-side Render/Apply still refuses local ./ templates.
	_, err = mgmt.Render(context.Background(), pipeline.RenderCommand{
		Actor: actor,
		Scope: scope,
		YAML:  []byte("actions:\n  - name: local\n    uses: ./local.yaml\n"),
	})
	requireFaultClass(t, err, fault.InvalidInput)

	// 3. AdmissionService.Admit expands inline git:// template and resolves its auto-pinned script.
	scriptResolver := &fakeScriptResolver{
		fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error) {
			if len(mounts) != 1 || mounts[0].Repository != "templates" || mounts[0].Ref != sha || mounts[0].Path != "bin" {
				t.Fatalf("unexpected mounts at admission: %+v", mounts)
			}
			mounts[0].Commit = sha
			return mounts, nil
		},
	}
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
		Resolver:     &fakeResolver{},
		Scripts:      scriptResolver,
		GitTemplates: fetcher,
	})
	if err != nil {
		t.Fatalf("NewAdmissionService: %v", err)
	}
	res, err := admission.Admit(context.Background(), pipeline.AdmitRequest{
		Scope:          scope,
		Actor:          actor,
		Definition:     pipeline.Definition{YAML: src},
		DefaultTimeout: 5 * time.Minute,
	})
	if err != nil {
		t.Fatalf("AdmissionService.Admit: %v", err)
	}
	if len(res.Actions) != 1 || len(res.Actions[0].Container.Scripts) != 1 || res.Actions[0].Container.Scripts[0].Commit != sha {
		t.Fatalf("admitted actions = %+v", res.Actions)
	}
}

func TestPreparePipelineYAMLDeferredNamingGuards(t *testing.T) {
	dir := t.TempDir()

	// 1. Named local multi-action wrapper delegating to an unnamed git:// step must fail closed.
	macroPath := filepath.Join(dir, "macro-unnamed.yaml")
	if err := os.WriteFile(macroPath, []byte(`kind: template
actions:
  - uses: git://templates/build.yaml@v1
  - name: check
    image: alpine:3.20
    commands:
      - "true"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := pipeline.PreparePipelineYAML([]byte(`actions:
  - name: app
    uses: ./macro-unnamed.yaml
`), pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)
	if !strings.Contains(err.Error(), "requires an explicit step name") {
		t.Fatalf("unexpected error: %v", err)
	}

	// 1b. Named local multi-action wrapper with explicit step name on git:// succeeds and prefixes cleanly.
	macroNamedPath := filepath.Join(dir, "macro-named.yaml")
	if err := os.WriteFile(macroNamedPath, []byte(`kind: template
actions:
  - name: build
    uses: git://templates/build.yaml@v1
  - name: check
    image: alpine:3.20
    commands:
      - "true"
    env:
      OUT:
        from: build.outputs.sha
`), 0o600); err != nil {
		t.Fatal(err)
	}
	prepared, hasDeferred, err := pipeline.PreparePipelineYAML([]byte(`actions:
  - name: app
    uses: ./macro-named.yaml
`), pipeline.RenderOptions{LocalBaseDir: dir})
	if err != nil {
		t.Fatalf("PreparePipelineYAML named macro step: %v", err)
	}
	if !hasDeferred {
		t.Fatal("expected hasDeferred=true")
	}
	if !strings.Contains(string(prepared), "name: app-build") || !strings.Contains(string(prepared), "from: app-build.outputs.sha") {
		t.Fatalf("unexpected prepared YAML:\n%s", prepared)
	}

	// 2. Single-action local wrapper with hardcoded name + deferred git:// must fail when caller also supplies name.
	singleHardcodedPath := filepath.Join(dir, "single-hardcoded.yaml")
	if err := os.WriteFile(singleHardcodedPath, []byte(`kind: template
action:
  name: inner
  uses: git://templates/macro.yaml@v1
`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err = pipeline.PreparePipelineYAML([]byte(`actions:
  - name: outer
    uses: ./single-hardcoded.yaml
`), pipeline.RenderOptions{LocalBaseDir: dir})
	requireFaultClass(t, err, fault.InvalidInput)
	if !strings.Contains(err.Error(), "cannot combine a caller name with a hardcoded name") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestRenderPipelineYAMLGitTemplateDualKeyCache(t *testing.T) {
	const sha = "0123456789abcdef0123456789abcdef01234567"
	fetches := 0
	fetcher := &fakeGitTemplateFetcher{
		fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, req pipeline.GitTemplateRequest) (pipeline.GitTemplateResult, error) {
			fetches++
			if req.Repository == "templates" && req.Path == "leaf.yaml" && (req.Ref == "v1" || req.Ref == sha) {
				return pipeline.GitTemplateResult{
					ResolvedSHA: sha,
					Content: []byte(`kind: template
action:
  image: alpine:3.20
  commands:
    - echo leaf
`),
				}, nil
			}
			return pipeline.GitTemplateResult{}, fault.New(fault.NotFound, "not found")
		},
	}
	src := []byte("actions:\n  - name: a\n    uses: git://templates/leaf.yaml@v1\n  - name: b\n    uses: git://templates/leaf.yaml@" + sha + "\n")
	if _, err := pipeline.RenderPipelineYAML(src, pipeline.RenderOptions{
		Context:      context.Background(),
		Scope:        tenancy.Scope{TenantID: id.TenantID("t-1"), ProjectID: id.ProjectID("p-1")},
		Actor:        authorize.Principal{ID: id.PrincipalID("u-1"), Kind: identity.KindHuman, Enabled: true},
		GitTemplates: fetcher,
	}); err != nil {
		t.Fatalf("RenderPipelineYAML: %v", err)
	}
	if fetches != 1 {
		t.Fatalf("FetchGitTemplate calls = %d; want 1 (dual-key cache hit on resolved SHA)", fetches)
	}
}
