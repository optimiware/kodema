package executionstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/workspace"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Construct the historical row independently of the new WorkOrder encoder:
// generic admission did not apply the smaller public inspection bounds.
func TestLoadHistoricalOpaqueWorkOrder(t *testing.T) {
	adapter, backend := newStore(t)
	scope := projectScope()
	yaml := []byte("actions: [{name: build, image: tool, commands: [run]}]\n")
	digest := sha256.Sum256(yaml)
	title := strings.Repeat("t", 4097)
	description := strings.Repeat("d", 49153)
	instruction := strings.Repeat("i", 49153)
	ref := strings.Repeat("r", 4097)
	metadata := map[string]string{"repository_resource_id": "org/repo"}
	legacy := map[string]any{
		"title": title, "description": description, "metadata": metadata,
		"repository_resource_id": "org/repo", "instruction": instruction, "references": []string{ref},
		"work_commit": "legacy opaque pointer", "plan_ref": "opaque",
	}
	actions := []pipeline.AdmittedAction{containerAction()}
	encoded, err := json.Marshal(map[string]any{
		"version": 1, "yaml": yaml, "pipeline_id": "pipe", "pipeline_version": 3, "actions": actions,
		"snapshot": map[string]any{
			"yaml_sha256": digest, "title": title, "description": description, "metadata": metadata,
			"thread_id": "t1", "parent_id": "parent", "conversation": []byte{}, "settles_thread": false,
			"work_order": legacy,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := snapshotdoc.ActionRows("historic", actions)
	if err != nil {
		t.Fatal(err)
	}
	_, err = backend.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{
		{Table: "executions", ID: "historic", Insert: true, Values: map[string]any{
			"pipeline_id": "pipe", "thread_id": "t1", "principal_id": "user-1", "state": "queued",
			"version": int64(1), "yaml_sha256": digest[:], "snapshot": encoded,
			"workspace_id": string(snapshotdoc.DeriveWorkspaceID("historic")), "created_at": testNow,
		}},
		{Table: "actions", ID: rows[0].ID, Insert: true, Values: rows[0].Values},
	}})
	if err != nil {
		t.Fatal(err)
	}
	view, err := adapter.Inspect(t.Context(), scope, "historic")
	if err != nil {
		t.Fatal(err)
	}
	if view.WorkOrder.Version != 0 || view.WorkOrder.Pin() != nil || view.WorkOrder.RepositoryResourceID != "org/repo" ||
		view.WorkOrder.Title != title || view.CompletesThread == nil || *view.CompletesThread {
		t.Fatal("historical order or completion policy changed")
	}
	loaded := loadExecution(t, adapter, scope, "historic")
	files := loaded.Snapshot.TaskFiles()
	var file workspace.TaskWorkOrder
	if err := json.Unmarshal(files[workspace.TaskWorkOrderFile], &file); err != nil {
		t.Fatal(err)
	}
	want := *view.WorkOrder
	want.Version, want.ThreadID, want.ParentID = 1, "t1", "parent"
	if !reflect.DeepEqual(file, want) || file.Instruction != instruction || file.Description != description ||
		len(file.References) != 1 || file.References[0] != ref || string(files[workspace.TaskTitleFile]) != title {
		t.Fatal("v1 task file did not restore historical contents")
	}
	if api.ExecutionWorkOrder(file).Validate() == nil {
		t.Fatal("historical data must not weaken the public projection bounds")
	}
}

type codingImageResolver struct{}

func (codingImageResolver) Resolve(_ context.Context, req pipeline.ResolveRequest) (pipeline.ResolvedImage, error) {
	return pipeline.ResolvedImage{Reference: req.Reference, Digest: "sha256:" + strings.Repeat("a", 64)}, nil
}

func TestLegacyWorkOrderRejectsCodingDataAndConflictingIdentities(t *testing.T) {
	for _, marker := range []string{
		`"base_commit":""`, `"work_revision":0`, `"work_ref_unborn":false`,
		`"work_actor":null`, `"feedback":[]`, `"intent":"build"`, `"repository":"org/repo"`,
	} {
		for _, prefix := range []string{`{`, `{"version":1,"thread_id":"t1",`} {
			var w pipeline.WorkOrder
			if err := json.Unmarshal([]byte(prefix+marker+`}`), &w); err == nil {
				t.Errorf("accepted coding marker %s on legacy order", marker)
			}
		}
	}
	for _, raw := range []string{`{"version":0}`, `{"version":null}`, `{"version":1,"version":1,"thread_id":"t1"}`, `{"version":9}`} {
		var w pipeline.WorkOrder
		if err := json.Unmarshal([]byte(raw), &w); err == nil {
			t.Errorf("accepted invalid work order discriminator %s", raw)
		}
	}
	for _, order := range []pipeline.WorkOrder{
		{Version: 1, ThreadID: "other", ParentID: "parent"},
		{Version: 1, ThreadID: "t1", ParentID: "other"},
		{CodingRevision: &api.CodingRevision{}},
	} {
		_, err := pipeline.NewSnapshot(pipeline.SnapshotInput{
			ThreadID: "t1", ParentID: "parent", YAML: []byte("legacy"), WorkOrder: &order,
		})
		requireClass(t, err, fault.InvalidInput)
	}
}

func seededAdmission(t *testing.T, name string) snapshotdoc.Admitted {
	t.Helper()
	const root = "../../../../../docs/specs/fixtures/thread-continuity/"
	yaml, err := os.ReadFile(root + name + ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(root + "work-order.json")
	if err != nil {
		t.Fatal(err)
	}
	var w api.ExecutionWorkOrder
	if err := json.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	ctx := pipeline.ResolvedCodingContext{Intent: api.IntentStage, Pin: *w.Pin()}
	if name == "service" {
		ctx.Intent = api.IntentBuild
		ctx.Pin = api.CodingPin{
			RepositoryResourceID: w.RepositoryResourceID, Repository: w.Repository, WorkRef: w.WorkRef,
			CodingRevision: api.CodingRevision{RepositoryBindingVersion: w.RepositoryBindingVersion,
				BaseCommit: w.BaseCommit, TargetRef: w.TargetRef, CheckoutCommit: w.BaseCommit, WorkRefUnborn: true},
		}
	}
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: codingImageResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	scope := projectScope()
	got, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
		Scope: scope, DefaultTimeout: time.Minute,
		Definition: pipeline.Definition{ID: pipelineIDFor(scope), Version: 3, YAML: yaml},
		Thread:     pipeline.ThreadContext{ThreadID: "t1", Title: "Title <&>", Description: "task\n", Coding: &ctx},
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshotdoc.Admitted{PipelineID: got.PipelineID, PipelineVersion: got.PipelineVersion, Snapshot: got.Snapshot, Actions: got.Actions,
		StartedBy: "alice", StartedByKind: "human"}
}

func TestCodingQueueRequiresAdmittedOwner(t *testing.T) {
	admitted := seededAdmission(t, "service")
	for _, owner := range []id.ThreadID{"", "another-thread"} {
		if writes, err := admitted.Queue("exec-1", "worker", owner, time.Now()); err == nil || len(writes) != 0 {
			t.Fatalf("queued an admitted coding order under %q", owner)
		}
	}
}

func TestCodingImmutableInventory(t *testing.T) {
	for _, name := range []string{"service", "verify"} {
		t.Run(name, func(t *testing.T) {
			admitted := seededAdmission(t, name)
			doc, err := snapshotdoc.Encode(admitted)
			if err != nil {
				t.Fatal(err)
			}
			// Simulate JSONB object reordering, whitespace and unescaped HTML.
			var object map[string]any
			if err := json.Unmarshal(doc, &object); err != nil {
				t.Fatal(err)
			}
			var reordered bytes.Buffer
			enc := json.NewEncoder(&reordered)
			enc.SetIndent("", "  ")
			enc.SetEscapeHTML(false)
			if err := enc.Encode(object); err != nil {
				t.Fatal(err)
			}
			restored, err := snapshotdoc.Decode(reordered.Bytes())
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(restored.Snapshot.InputBindings, admitted.Snapshot.InputBindings) ||
				!reflect.DeepEqual(restored.Actions, admitted.Actions) || !reflect.DeepEqual(restored.Snapshot.WorkOrder, admitted.Snapshot.WorkOrder) {
				t.Fatal("JSONB reformatting changed the coding declaration inventory")
			}
			type mutation struct {
				name, before, after string
				mutate              func(*snapshotdoc.Admitted)
			}
			cases := []mutation{
				{"missing-starter", `"started_by":"alice",`, ``, func(a *snapshotdoc.Admitted) { a.StartedBy = "" }},
				{"missing-kind", `,"started_by_kind":"human"`, ``, func(a *snapshotdoc.Admitted) { a.StartedByKind = "" }},
				{"invalid-kind", `"started_by_kind":"human"`, `"started_by_kind":"execution"`, func(a *snapshotdoc.Admitted) { a.StartedByKind = "execution" }},
				{"null-kind", `"started_by_kind":"human"`, `"started_by_kind":null`, nil},
				{"change-input", `"repo":"shop/cart"`, `"repo":"elsewhere"`, func(a *snapshotdoc.Admitted) { a.Snapshot.Inputs["repo"] = "elsewhere" }},
				{"invent-ordinary-input", `"repo":"shop/cart"`, `"repo":"shop/cart","extra":"injected"`, func(a *snapshotdoc.Admitted) { a.Snapshot.Inputs["extra"] = "injected" }},
				{"invent-consistent-binding", `"repo":"thread.repository"`, `"repo":"thread.repository","unused":"thread.plan_ref"`, func(a *snapshotdoc.Admitted) { a.Snapshot.InputBindings["unused"] = "thread.plan_ref" }},
				{"missing-completion", `"completes_thread":false,`, ``, func(a *snapshotdoc.Admitted) { a.Snapshot.CompletesThread = nil }},
				{"null-completion", `"completes_thread":false`, `"completes_thread":null`, nil},
				{"duplicate-binding", `"repo":"thread.repository"`, `"repo":"thread.repository","repo":"thread.repository"`, nil},
				{"invalid-ref", `"work_ref":"refs/heads/work/t1"`, `"work_ref":"refs/heads/work/t2"`, func(a *snapshotdoc.Admitted) { a.Snapshot.WorkOrder.WorkRef = "refs/heads/work/t2" }},
				{"legacy-envelope", `{"version":2,"yaml"`, `{"version":1,"yaml"`, nil},
				{"missing-order-version", `"version":2,"thread_id"`, `"thread_id"`, nil},
			}
			if name == "service" {
				cases = append(cases,
					mutation{"drop-checkout", `"checkout":"thread.checkout_commit",`, ``, func(a *snapshotdoc.Admitted) { delete(a.Snapshot.InputBindings, "checkout") }},
					mutation{"equal-base", `"checkout":"thread.checkout_commit"`, `"checkout":"thread.base_commit"`, func(a *snapshotdoc.Admitted) { a.Snapshot.InputBindings["checkout"] = "thread.base_commit" }},
					mutation{"drop-absent", `"previous":"thread.work_commit",`, ``, func(a *snapshotdoc.Admitted) { delete(a.Snapshot.InputBindings, "previous") }},
					mutation{"drop-summary", `,"summary":"summary_key"`, ``, func(a *snapshotdoc.Admitted) { a.Actions[0].PublishesRevision.Summary = "" }},
					mutation{"change-assignee", `"assignment":"service/agent-a"`, `"assignment":"service/other"`, func(a *snapshotdoc.Admitted) { a.Actions[0].Request.Assignment = "service/other" }},
					mutation{"drop-check", `"checks_revision":{"from":"implement.outputs.candidate"},`, ``, func(a *snapshotdoc.Admitted) { a.Actions[1].ChecksRevision = nil }},
					mutation{"null-summary", `"summary":"summary_key"`, `"summary":null`, nil},
					mutation{"duplicate-commit", `"commit":"candidate"`, `"commit":"candidate","commit":"candidate"`, nil},
					mutation{"unknown-producer", `"commit":"candidate"`, `"commit":"candidate","extra":true`, nil},
				)
			} else {
				cases = append(cases,
					mutation{"missing-writer", `"writes_work_ref":false,`, ``, func(a *snapshotdoc.Admitted) { a.Snapshot.WritesWorkRef = nil }},
					mutation{"writer-upgrade", `"writes_work_ref":false`, `"writes_work_ref":true`, func(a *snapshotdoc.Admitted) { a.Snapshot.WritesWorkRef = new(true) }},
					mutation{"null-writer", `"writes_work_ref":false`, `"writes_work_ref":null`, nil},
					mutation{"null-check", `"checks_revision":{"from":"inputs.candidate"}`, `"checks_revision":null`, nil},
					mutation{"unknown-check", `"from":"inputs.candidate"`, `"from":"inputs.candidate","unknown":"test"`, nil},
					mutation{"duplicate-check", `"from":"inputs.candidate"`, `"from":"inputs.candidate","from":"inputs.candidate"`, nil},
				)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					bad := bytes.Replace(doc, []byte(tc.before), []byte(tc.after), 1)
					if bytes.Equal(doc, bad) || !json.Valid(bad) {
						t.Fatal("mutation did not produce different, valid JSON")
					}
					_, err := snapshotdoc.Decode(bad)
					requireClass(t, err, fault.InternalFailure)
					if tc.mutate != nil {
						copy, err := snapshotdoc.Decode(doc)
						if err != nil {
							t.Fatal(err)
						}
						tc.mutate(&copy)
						_, err = snapshotdoc.Encode(copy)
						requireClass(t, err, fault.InvalidInput)
					}
				})
			}
			t.Run("strip-all-coding-data", func(t *testing.T) {
				snapshot := object["snapshot"].(map[string]any)
				delete(snapshot, "work_order")
				delete(snapshot, "input_bindings")
				for _, action := range object["actions"].([]any) {
					delete(action.(map[string]any), "checks_revision")
					delete(action.(map[string]any), "publishes_revision")
				}
				bad, err := json.Marshal(object)
				if err != nil {
					t.Fatal(err)
				}
				_, err = snapshotdoc.Decode(bad)
				requireClass(t, err, fault.InternalFailure)
				restored.Snapshot.WorkOrder, restored.Snapshot.InputBindings = nil, nil
				for i := range restored.Actions {
					restored.Actions[i].RevisionDeclarations = pipeline.RevisionDeclarations{}
				}
				_, err = snapshotdoc.Encode(restored)
				requireClass(t, err, fault.InvalidInput)
			})
		})
	}
}

func TestCodingServiceAdmissionMustMatchRows(t *testing.T) {
	for _, change := range []string{"assignment", "missing-check", "wrong-thread", "missing-thread"} {
		t.Run(change, func(t *testing.T) {
			admission := seededAdmission(t, "service")
			adapter, backend := newStore(t)
			scope := projectScope()
			seedPipeline(t, backend, scope, 3)
			// Seed the full coding envelope rather than routing a thread
			// snapshot through the standalone start adapter.
			doc, err := snapshotdoc.Encode(admission)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := snapshotdoc.ActionRows("service-run", admission.Actions)
			if err != nil {
				t.Fatal(err)
			}
			writes := []store.Write{{Table: "executions", ID: "service-run", Insert: true, Values: map[string]any{
				"pipeline_id": string(admission.PipelineID), "thread_id": "t1", "principal_id": "exec-principal-1",
				"state": "queued", "version": int64(1), "yaml_sha256": admission.Snapshot.YAMLSHA256[:],
				"snapshot": doc, "workspace_id": string(snapshotdoc.DeriveWorkspaceID("service-run")), "created_at": testNow,
			}}}
			for _, row := range rows {
				writes = append(writes, store.Write{Table: "actions", ID: row.ID, Insert: true, Values: row.Values})
			}
			if _, err := backend.Execute(t.Context(), scope, store.Unit{Writes: writes}); err != nil {
				t.Fatal(err)
			}
			view, err := adapter.Inspect(t.Context(), scope, "service-run")
			if err != nil || len(view.Actions) != 2 || view.Actions[0].Assignment.String() != "service/agent-a" {
				t.Fatalf("valid service admission: %v", err)
			}
			write := store.Write{Table: "executions", ID: "service-run", ExpectVersion: 1}
			switch change {
			case "assignment":
				write.Table, write.ID = "actions", string(view.Actions[0].ID)
				write.Values = map[string]any{"request_assignment": []byte(`{"kind":"service","service_id":"different"}`)}
			case "missing-check":
				write.Table, write.ID, write.Delete = "actions", string(view.Actions[1].ID), true
			case "wrong-thread":
				write.Values = map[string]any{"thread_id": "t2"}
			case "missing-thread":
				write.Values = map[string]any{"thread_id": nil}
			}
			if _, err := backend.Execute(t.Context(), scope, store.Unit{Writes: []store.Write{write}}); err != nil {
				t.Fatal(err)
			}
			_, err = adapter.Inspect(t.Context(), scope, "service-run")
			requireClass(t, err, fault.InternalFailure)
			_, err = adapter.Load(t.Context(), scope, "service-run")
			requireClass(t, err, fault.InternalFailure)
		})
	}
}
