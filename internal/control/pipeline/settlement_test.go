package pipeline_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
)

func TestSettlementOverrideAndHistoricalDecode(t *testing.T) {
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
		if res.Snapshot.SettlesThread != nil || res.Snapshot.CompletesThreadOnSuccess() != override {
			t.Fatalf("expected a single resolved policy %t", override)
		}
		for _, resolved := range []*bool{nil, &override} {
			s, err := pipeline.NewSnapshot(pipeline.SnapshotInput{YAML: yaml, CompletesThread: resolved, SettlesThread: &declared})
			if err != nil || s.CompletesThreadOnSuccess() != (resolved != nil && override || resolved == nil && declared) {
				t.Fatalf("wrong historical policy for declared=%v resolved=%v: %v", declared, resolved, err)
			}
		}
	}
}
