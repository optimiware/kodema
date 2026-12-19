package opsapp_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/id"
)

// Seed a trusted observation at the internal seam, not through a public start.
// All four authoring fixtures go through the real apply, store and inspect paths.
func TestCodingInspectMatchesMountedAdmissionAfterEdit(t *testing.T) {
	const fixtures = "../../../docs/specs/fixtures/thread-continuity/"
	workOrder, err := os.ReadFile(fixtures + "work-order.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, intent   string
		observe, first bool
	}{
		{"container", api.IntentBuild, true, false},
		{"service", api.IntentBuild, false, true},
		{"verify", api.IntentStage, false, false},
		{"delivery", api.IntentDelivery, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			scope := h.principals.principals[testToken].Scope
			yaml, err := os.ReadFile(fixtures + tc.name + ".yaml")
			if err != nil {
				t.Fatal(err)
			}
			pipelineID := applyNamedPipeline(t, h, tc.name, string(yaml))
			var want api.ExecutionWorkOrder
			if err := json.Unmarshal(workOrder, &want); err != nil {
				t.Fatal(err)
			}
			want.Intent = tc.intent
			if !tc.observe {
				want.ExpectedBase = ""
			}
			if tc.first {
				want.WorkRevision, want.WorkCommit, want.WorkRefUnborn = 0, "", true
				want.CheckoutCommit = want.BaseCommit
				want.WorkOrigin, want.WorkExecutionID, want.WorkActionName, want.SummaryRef = "", "", "", ""
				want.WorkAt, want.WorkActor, want.Feedback = nil, nil, nil
			}
			admitted, err := h.admission.Admit(t.Context(), pipeline.AdmitRequest{
				Scope: scope, Definition: pipeline.Definition{ID: pipeline.PipelineID(pipelineID)},
				DefaultTimeout: time.Minute,
				Thread: pipeline.ThreadContext{
					ThreadID: id.ThreadID(want.ThreadID), ParentID: id.ThreadID(want.ParentID),
					Title: want.Title, Description: want.Description, Metadata: []byte(`{"priority":"normal"}`),
					Instruction: want.Instruction, HandoffAnswer: want.HandoffAnswer, References: want.References,
					Coding: &pipeline.ResolvedCodingContext{
						Intent: tc.intent, Pin: *want.Pin(), Feedback: want.Feedback, ExpectedBase: want.ExpectedBase,
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			const executionID = "seed-execution"
			_, err = h.tasks.Create(t.Context(), thread.CreateUnit{
				Owner: scope, ThreadID: admitted.Snapshot.ThreadID, Title: want.Title, Initiator: testEngineer, At: fixedNow,
				Start: &thread.StartUnit{
					// This inspect-only fixture supplies a historical WorkOrder.
					Guard: func(u *store.Unit) error {
						u.Locks = append(u.Locks, store.Lock{Table: "pipelines", IDs: []string{pipelineID},
							Expect: map[string]any{"yaml_sha256": admitted.Snapshot.YAMLSHA256[:]}})
						return nil
					},
					Owner: scope, ThreadID: admitted.Snapshot.ThreadID, PipelineID: admitted.PipelineID, ExpectedPipelineVersion: admitted.PipelineVersion,
					NewExecutionID: executionID, ExecutionPrincipal: "seed-executor", Initiator: testEngineer, InitiatorKind: identity.KindHuman,
					At: fixedNow, Snapshot: admitted.Snapshot, Actions: admitted.Actions,
				},
				Receipt: receipt.Record{
					ID: "seed", ContentHash: "sha256:" + strings.Repeat("a", 64), At: fixedNow,
					Key: receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID, PrincipalID: testEngineer,
						Operation: "thread.start", CallerKey: "seed"},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = invokeKeyVersion(t, h, testToken, "pipeline.update", jsonBody(t, map[string]any{
				"name": tc.name, "yaml": []byte(stageOneYAML),
			}), "edit", 1, map[string]string{"project": testProject, "pipeline": pipelineID})
			if err != nil {
				t.Fatal(err)
			}
			admitted.Snapshot.WorkOrder.Title = "edited"
			admitted.Snapshot.InputBindings["spoofed"] = "thread.work_commit"
			reader := testToken
			if tc.name == "service" {
				reader = "agent-token"
				if _, err := h.invokeKey(t, testToken, "service.create", `{"service_id":"agent-a","roles":[]}`, "agent", map[string]string{"project": testProject}); err != nil {
					t.Fatal(err)
				}
				h.principals.principals[reader] = identity.Principal{
					ID: "agent-a", Scope: scope, Kind: identity.KindService, Enabled: true, Version: 1,
				}
			}
			response, err := h.invoke(t, reader, "execution.inspect", `{}`, map[string]string{"execution": executionID})
			if err != nil {
				t.Fatal(err)
			}
			var result api.ExecutionInspectResult
			decodeResult(t, response, &result)
			if err := result.Validate(); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(result.WorkOrder, &want) || result.PipelineID != pipelineID ||
				result.StartedBy != testEngineer || result.CompletesThread == nil || *result.CompletesThread != (tc.intent == api.IntentDelivery) ||
				result.WritesWorkRef == nil || *result.WritesWorkRef != (tc.intent != api.IntentStage) ||
				result.InputBindings["spoofed"] != "" {
				t.Fatalf("wrong inspection: %s", response.Body)
			}
			switch tc.name {
			case "container":
				if result.Actions[0].PublishesRevision.Commit != "result" || result.Actions[1].ChecksRevision.From != "implement.outputs.result" ||
					result.Inputs["suite"] != "unit" || result.InputBindings["suite"] != "" {
					t.Fatal("container declaration or ordinary default lost")
				}
			case "service":
				if _, present := result.Inputs["previous"]; present || result.InputBindings["previous"] != "thread.work_commit" ||
					result.Actions[0].Assignment != "service/agent-a" || result.Actions[0].PublishesRevision.Summary != "summary_key" ||
					result.Actions[1].ChecksRevision.From != "implement.outputs.candidate" {
					t.Fatal("service assignment, missing binding or mapping lost")
				}
			case "verify":
				if result.Actions[0].ChecksRevision.From != "inputs.candidate" {
					t.Fatal("admitted check lost")
				}
			case "delivery":
				if result.Actions[0].ChecksRevision != nil || result.Actions[1].PublishesRevision != nil {
					t.Fatal("inferred revision declaration")
				}
			}
			loaded, err := h.execs.Load(t.Context(), scope, executionID)
			if err != nil {
				t.Fatal(err)
			}
			projected, err := result.WorkOrder.MarshalJSON()
			if err != nil {
				t.Fatal(err)
			}
			if loaded.Snapshot.YAMLDigest() != sha256.Sum256(yaml) || !bytes.Equal(loaded.Snapshot.YAML(), yaml) ||
				!maps.Equal(loaded.Snapshot.Inputs(), result.Inputs) ||
				!bytes.Equal(loaded.Snapshot.TaskFiles()[workspace.TaskWorkOrderFile], projected) {
				t.Fatal("inspected order, mounted order, inputs or exact YAML changed after edit")
			}
		})
	}
}
