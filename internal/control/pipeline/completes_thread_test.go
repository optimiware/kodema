package pipeline_test

import (
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestAdmissionCompletesThreadAndParentID(t *testing.T) {
	resolver := &fakeResolver{}
	admission := newAdmission(t, resolver, nil)
	scope := projectScope("tenant-a", "project-a")

	t.Run("default completes_thread is true when omitted", func(t *testing.T) {
		yamlDoc := []byte(`actions:
  - name: build
    image: registry.example.com/build:latest
    commands: [echo ok]
`)
		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          scope,
			Definition:     pipeline.Definition{Name: "default", YAML: yamlDoc},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "admit default")
		if !res.Snapshot.CompletesThreadOnSuccess() {
			t.Fatal("omitted completes_thread must default to true")
		}
	})

	t.Run("yaml completes_thread false is snapshotted", func(t *testing.T) {
		yamlDoc := []byte(`completes_thread: false
actions:
  - name: build
    image: registry.example.com/build:latest
    commands: [echo ok]
`)
		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          scope,
			Definition:     pipeline.Definition{Name: "stage", YAML: yamlDoc},
			Thread:         pipeline.ThreadContext{ThreadID: "task-child", ParentID: "task-parent", Title: "Child", Conversation: []byte("[]")},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "admit completes_thread=false")
		if res.Snapshot.CompletesThreadOnSuccess() {
			t.Fatal("expected CompletesThreadOnSuccess() == false from YAML")
		}
		if res.Snapshot.ParentID != id.ThreadID("task-parent") {
			t.Fatalf("snapshot ParentID = %q; want task-parent", res.Snapshot.ParentID)
		}
	})

	t.Run("request override takes precedence over yaml", func(t *testing.T) {
		yamlFalse := []byte(`completes_thread: false
actions:
  - name: build
    image: registry.example.com/build:latest
    commands: [echo ok]
`)
		overrideTrue := true
		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:           scope,
			Definition:      pipeline.Definition{Name: "stage", YAML: yamlFalse},
			CompletesThread: &overrideTrue,
			DefaultTimeout:  5 * time.Minute,
		})
		requireNoError(t, err, "admit override true")
		if !res.Snapshot.CompletesThreadOnSuccess() {
			t.Fatal("expected explicit true override to win over YAML false")
		}

		yamlDefault := []byte(`actions:
  - name: build
    image: registry.example.com/build:latest
    commands: [echo ok]
`)
		overrideFalse := false
		res2, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:           scope,
			Definition:      pipeline.Definition{Name: "stage", YAML: yamlDefault},
			CompletesThread: &overrideFalse,
			DefaultTimeout:  5 * time.Minute,
		})
		requireNoError(t, err, "admit override false")
		if res2.Snapshot.CompletesThreadOnSuccess() {
			t.Fatal("expected explicit false override to win over default true")
		}
	})

	t.Run("invalid non-boolean completes_thread is refused", func(t *testing.T) {
		for name, rawValue := range map[string]string{
			"string":       `"nope"`,
			"null":         "null",
			"tilde null":   "~",
			"empty scalar": "",
		} {
			t.Run(name, func(t *testing.T) {
				yamlBad := []byte("completes_thread: " + rawValue + `
actions:
  - name: build
    image: registry.example.com/build:latest
    commands: [echo ok]
`)
				_, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
					Scope:          scope,
					Definition:     pipeline.Definition{Name: "bad", YAML: yamlBad},
					DefaultTimeout: 5 * time.Minute,
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
					t.Fatalf("bad completes_thread (%s) err = %v; want invalid_input", name, err)
				}
			})
		}
	})
}
