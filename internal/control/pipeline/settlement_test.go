package pipeline_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
)

func TestSettlementOverride(t *testing.T) {
	admission := newAdmission(t, &fakeResolver{}, nil)
	for _, override := range []bool{false, true} {
		declared := !override
		yaml := fmt.Appendf(nil, "settles_thread: %t\nactions:\n  - name: build\n    image: registry.example.com/build:latest\n    commands: [echo ok]\n", declared)
		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope: projectScope("tenant-a", "project-a"), CompletesThread: &override,
			DefaultTimeout: time.Minute, Definition: pipeline.Definition{Name: "stage", YAML: yaml},
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Snapshot.CompletesThreadOnSuccess() != override {
			t.Fatalf("expected a single resolved policy %t", override)
		}
	}
}
