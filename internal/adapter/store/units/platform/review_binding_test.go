package platform_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/fault"
)

type reviewResolver struct{}

func (reviewResolver) Resolve(_ context.Context, r pipeline.ResolveRequest) (pipeline.ResolvedImage, error) {
	return pipeline.ResolvedImage{Reference: r.Reference, Digest: "sha256:" + strings.Repeat("a", 64)}, nil
}

func reviewBinding(t *testing.T, s *memoryStoreAlias, repo string, created time.Time) {
	t.Helper()
	mustInsert(t, s, testScope(), "resource_bindings", testBinding, map[string]any{
		"version": 7, "service_id": string(testService), "resource_id": testResource, "created_at": created,
		"operations": []byte(`["git.read","git.ref.update"]`), "reportable_events": []byte(`["git.ref.updated"]`),
		"origins": []byte(`["https://git.example.com"]`), "metadata": []byte(`{"repository":"` + repo + `"}`),
	})
}

func seedCodingApproval(t *testing.T, s *memoryStoreAlias) verify.RecordUnit {
	t.Helper()
	ctx, scope := t.Context(), testScope()
	seedService(t, s, scope, testService, "enabled")
	reviewBinding(t, s, "shop/cart", fixedNow)
	mustInsert(t, s, scope, "threads", "t1", map[string]any{"state": "open", "lifecycle_version": 1, "content_version": 1, "title": "thread", "initiator_id": "alice", "created_at": fixedNow})
	b, err := s.Read(ctx, scope, "resource_bindings", testBinding)
	if err != nil {
		t.Fatal(err)
	}
	f := store.CodingFence{ThreadID: "t1", Binding: b, Pin: coding.Pin{RepositoryResourceID: testResource, RepositoryBindingVersion: 7,
		Repository: "shop/cart", TargetRef: "refs/heads/main", BaseCommit: canonicalApprovalBase, WorkRef: "refs/heads/work/t1", WorkRefUnborn: true}}
	var bind, adopt store.Unit
	if err := f.Bind(&bind); err != nil {
		t.Fatal(err)
	}
	mustExecute(t, s, scope, bind)
	f, err = readers.ReadCodingFence(ctx, s, scope, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Adopt(&adopt, 1, "alice", canonicalApprovalCandidate, fixedNow); err != nil {
		t.Fatal(err)
	}
	mustExecute(t, s, scope, adopt)
	f, err = readers.ReadCodingFence(ctx, s, scope, "t1")
	if err != nil {
		t.Fatal(err)
	}
	yaml, err := os.ReadFile("../../../../../docs/specs/fixtures/thread-continuity/delivery.yaml")
	if err != nil {
		t.Fatal(err)
	}
	admitter, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: reviewResolver{}})
	if err != nil {
		t.Fatal(err)
	}
	a, err := admitter.Admit(ctx, pipeline.AdmitRequest{Scope: scope, DefaultTimeout: time.Minute, Definition: pipeline.Definition{ID: "delivery", Version: 1, YAML: yaml},
		Thread: pipeline.ThreadContext{ThreadID: "t1", Title: "thread", Coding: &pipeline.ResolvedCodingContext{Intent: "delivery", ExpectedBase: canonicalApprovalBase, Pin: *thread.Thread{Pin: f.Pin}.CodingPin()}}})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: a.Snapshot, Actions: a.Actions, PipelineID: a.PipelineID, PipelineVersion: 1, StartedBy: "alice", StartedByKind: "human"})
	if err != nil {
		t.Fatal(err)
	}
	mustInsert(t, s, scope, "executions", string(testExecution), map[string]any{"pipeline_id": "delivery", "thread_id": "t1", "state": "running", "version": 1,
		"principal_id": string(testPrincipal), "snapshot": raw, "yaml_sha256": a.Snapshot.YAMLSHA256[:], "created_at": fixedNow})
	u := recordUnit(t)
	u.Record.MatchedRequestID = snapshotdoc.DeriveActionID(testExecution, 0)
	u.Record.Subject = approvalAttempt(testResource).Subject
	seedActionSubject(t, s, scope, u.Record.MatchedRequestID, testExecution, canonicalStoredRequestSubject(testResource))
	seedContainerActionAt(t, s, scope, testAction, testExecution, 1, "integrate", "running", fixedNow.Add(time.Hour))
	return u
}

func TestCodingApprovalFencesOriginalBinding(t *testing.T) {
	for _, mode := range []string{"original", "remap", "recreate", "race"} {
		t.Run(mode, func(t *testing.T) {
			s := newStore()
			u := seedCodingApproval(t, s)
			replace := func() {
				deleteRow(t, s, testScope(), "resource_bindings", testBinding, 7)
				reviewBinding(t, s, "shop/cart", fixedNow.Add(time.Minute))
			}
			hooks := map[string]func(store.Row) error{}
			switch mode {
			case "remap":
				mustExecute(t, s, testScope(), store.Unit{Writes: []store.Write{{Table: "resource_bindings", ID: testBinding, ExpectVersion: 7,
					Values: map[string]any{"metadata": []byte(`{"repository":"shop/other"}`)}}}})
				// The verifier saw the new binding and its current version.
				for i, r := range u.Authority {
					if r.Check == authorize.CheckBindingVersion {
						u.Authority[i].ExpectedVersion = 8
					}
				}
			case "recreate":
				replace()
			case "race":
				hooks["resource_bindings"] = func(store.Row) error { delete(hooks, "resource_bindings"); replace(); return nil }
			}
			_, err := hookedAdapter(t, s, hooks).Record(t.Context(), u)
			if mode == "original" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			requireClass(t, err, fault.VersionConflict)
			if len(hooks) != 0 {
				t.Fatal("replacement hook did not run")
			}
			_, err = s.Read(t.Context(), testScope(), "verifications", string(u.Record.ID))
			requireClass(t, err, fault.NotFound)
		})
	}
}
