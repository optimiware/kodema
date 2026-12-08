package pipeline_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
)

type fakeScriptResolver struct {
	calls int
	fn    func(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error)
}

func (f *fakeScriptResolver) ResolveScripts(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error) {
	f.calls++
	if f.fn != nil {
		return f.fn(ctx, scope, actor, mounts)
	}
	out := make([]definition.ScriptMount, len(mounts))
	for i, m := range mounts {
		m.Commit = strings.Repeat("a", 40)
		if m.Path == "" {
			m.Path = "bin"
		}
		out[i] = m
	}
	return out, nil
}

func TestDecodeScriptsShorthandAndMapping(t *testing.T) {
	sha := strings.Repeat("b", 40)
	doc := []byte(`
scripts:
  - platform/toolkit
  - platform/extra@refs/heads/v2
actions:
  - name: build
    image: registry.example.com/tools/build:1.0
    scripts:
      - platform/extra@v2
      - platform/pinned@` + sha + `
      - repository: platform/custom
        ref: refs/tags/v1.0.0
        path: tools/ci
    commands:
      - deploy
`)
	p, err := pipeline.Decode(doc, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if len(p.Scripts) != 2 {
		t.Fatalf("pipeline scripts = %+v; want 2", p.Scripts)
	}
	if p.Scripts[0] != (definition.ScriptMount{Repository: "platform/toolkit", Ref: "refs/heads/main"}) {
		t.Fatalf("pipeline script[0] = %+v", p.Scripts[0])
	}
	if p.Scripts[1] != (definition.ScriptMount{Repository: "platform/extra", Ref: "refs/heads/v2"}) {
		t.Fatalf("pipeline script[1] = %+v", p.Scripts[1])
	}
	as := p.Actions[0].Container.Scripts
	if len(as) != 3 {
		t.Fatalf("action scripts = %+v; want 3", as)
	}
	if as[0] != (definition.ScriptMount{Repository: "platform/extra", Ref: "refs/heads/v2"}) {
		t.Fatalf("action script[0] = %+v", as[0])
	}
	if as[1] != (definition.ScriptMount{Repository: "platform/pinned", Ref: sha}) {
		t.Fatalf("action script[1] = %+v", as[1])
	}
	if as[2] != (definition.ScriptMount{Repository: "platform/custom", Ref: "refs/tags/v1.0.0", Path: "tools/ci"}) {
		t.Fatalf("action script[2] = %+v", as[2])
	}
}

func TestDecodeScriptsRefusals(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "request action cannot declare scripts",
			yaml: `
actions:
  - name: approve
    request: role/reviewer
    scripts:
      - platform/toolkit
    subject:
      item: x
`,
		},
		{
			name: "more than 4 merged mounts",
			yaml: `
scripts:
  - org/r1
  - org/r2
  - org/r3
actions:
  - name: build
    image: registry.example.com/app:1
    scripts:
      - org/r4
      - org/r5
    commands:
      - echo hi
`,
		},
		{
			name: "admin repo refused",
			yaml: `
actions:
  - name: build
    image: registry.example.com/app:1
    scripts:
      - admin
    commands:
      - echo hi
`,
		},
		{
			name: "path traversal refused",
			yaml: `
actions:
  - name: build
    image: registry.example.com/app:1
    scripts:
      - repository: platform/toolkit
        path: ../secrets
    commands:
      - echo hi
`,
		},
		{
			name: "unknown mapping field refused",
			yaml: `
actions:
  - name: build
    image: registry.example.com/app:1
    scripts:
      - repository: platform/toolkit
        extra: nope
    commands:
      - echo hi
`,
		},
		{
			name: "unsupported refs namespace refused",
			yaml: `
actions:
  - name: build
    image: registry.example.com/app:1
    scripts:
      - platform/toolkit@refs/pull/42
    commands:
      - echo hi
`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pipeline.Decode([]byte(tc.yaml), pipeline.DefaultLimits)
			if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
				t.Fatalf("Decode(%s) = (%v, %q); want invalid_input", tc.name, err, class)
			}
		})
	}
}

func TestAdmissionScriptsPinningAndFailClosed(t *testing.T) {
	scope := tenancy.Scope{TenantID: "t-1", ProjectID: "p-1"}
	actor := authorize.Principal{
		ID:      "prn-eng",
		Kind:    identity.KindHuman,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
	}
	yamlWithScripts := []byte(`
scripts:
  - platform/toolkit
actions:
  - name: step-a
    image: registry.example.com/tools/build:1.0
    commands:
      - echo a
  - name: step-b
    image: registry.example.com/tools/build:1.0
    scripts:
      - platform/toolkit
      - repository: platform/extra
        ref: refs/tags/v2
        path: custom
    commands:
      - echo b
`)
	yamlNoScripts := []byte(`
actions:
  - name: step-a
    image: registry.example.com/tools/build:1.0
    commands:
      - echo a
`)

	t.Run("pipeline without scripts succeeds when ScriptResolver is nil", func(t *testing.T) {
		svc, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}})
		if err != nil {
			t.Fatalf("NewAdmissionService: %v", err)
		}
		res, err := svc.Admit(context.Background(), pipeline.AdmitRequest{
			Scope:          scope,
			Actor:          actor,
			Definition:     pipeline.Definition{YAML: yamlNoScripts},
			DefaultTimeout: 5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("Admit without scripts failed: %v", err)
		}
		if len(res.Actions[0].Container.Scripts) != 0 {
			t.Fatalf("unexpected scripts: %+v", res.Actions[0].Container.Scripts)
		}
	})

	t.Run("pipeline with scripts fails closed with dependency_unavailable when ScriptResolver is nil", func(t *testing.T) {
		svc, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}})
		if err != nil {
			t.Fatalf("NewAdmissionService: %v", err)
		}
		_, err = svc.Admit(context.Background(), pipeline.AdmitRequest{
			Scope:          scope,
			Actor:          actor,
			Definition:     pipeline.Definition{YAML: yamlWithScripts},
			DefaultTimeout: 5 * time.Minute,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("Admit = (%v, %q); want dependency_unavailable", err, class)
		}
	})

	t.Run("pins commits and resolved paths across merged actions", func(t *testing.T) {
		commitA := strings.Repeat("1", 40)
		commitB := strings.Repeat("2", 40)
		var sawActor authorize.Principal
		sr := &fakeScriptResolver{
			fn: func(_ context.Context, _ tenancy.Scope, a authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error) {
				sawActor = a
				out := make([]definition.ScriptMount, len(mounts))
				for i, m := range mounts {
					if m.Repository == "platform/toolkit" {
						m.Commit = commitA
						m.Path = "bin"
					} else {
						m.Commit = commitB
					}
					out[i] = m
				}
				return out, nil
			},
		}
		svc, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}, Scripts: sr})
		if err != nil {
			t.Fatalf("NewAdmissionService: %v", err)
		}
		res, err := svc.Admit(context.Background(), pipeline.AdmitRequest{
			Scope:          scope,
			Actor:          actor,
			Definition:     pipeline.Definition{YAML: yamlWithScripts},
			DefaultTimeout: 5 * time.Minute,
		})
		if err != nil {
			t.Fatalf("Admit: %v", err)
		}
		if sawActor.ID != actor.ID {
			t.Fatalf("resolver saw actor %q; want %q", sawActor.ID, actor.ID)
		}
		if got := res.Actions[0].Container.Scripts; len(got) != 1 || got[0].Commit != commitA || got[0].Path != "bin" {
			t.Fatalf("step-a scripts = %+v; want commit=%s path=bin", got, commitA)
		}
		if got := res.Actions[1].Container.Scripts; len(got) != 2 || got[0].Commit != commitA || got[1].Commit != commitB || got[1].Path != "custom" {
			t.Fatalf("step-b scripts = %+v", got)
		}
	})

	t.Run("propagates forbidden not_found and invalid_input from ScriptResolver", func(t *testing.T) {
		for _, wantClass := range []fault.Class{fault.Forbidden, fault.NotFound, fault.InvalidInput} {
			sr := &fakeScriptResolver{
				fn: func(context.Context, tenancy.Scope, authorize.Principal, []definition.ScriptMount) ([]definition.ScriptMount, error) {
					return nil, fault.New(wantClass, "rejected: "+string(wantClass))
				},
			}
			svc, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}, Scripts: sr})
			if err != nil {
				t.Fatalf("NewAdmissionService: %v", err)
			}
			_, err = svc.Admit(context.Background(), pipeline.AdmitRequest{
				Scope:          scope,
				Actor:          actor,
				Definition:     pipeline.Definition{YAML: yamlWithScripts},
				DefaultTimeout: 5 * time.Minute,
			})
			if class, ok := fault.ClassOf(err); !ok || class != wantClass {
				t.Fatalf("wantClass=%s: got (%v, %q)", wantClass, err, class)
			}
		}
	})

	t.Run("refuses unpinned commit returned by ScriptResolver", func(t *testing.T) {
		sr := &fakeScriptResolver{
			fn: func(_ context.Context, _ tenancy.Scope, _ authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error) {
				return mounts, nil // forgot to set Commit!
			},
		}
		svc, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}, Scripts: sr})
		if err != nil {
			t.Fatalf("NewAdmissionService: %v", err)
		}
		_, err = svc.Admit(context.Background(), pipeline.AdmitRequest{
			Scope:          scope,
			Actor:          actor,
			Definition:     pipeline.Definition{YAML: yamlWithScripts},
			DefaultTimeout: 5 * time.Minute,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.DependencyUnavailable {
			t.Fatalf("unpinned commit = (%v, %q); want dependency_unavailable", err, class)
		}
	})
}
