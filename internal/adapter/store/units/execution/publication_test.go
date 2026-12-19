package executionstore

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/verify"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/engine/testkit"
	"github.com/optimiware/kodema/internal/fault"
)

type publicationFixture struct {
	t             *testing.T
	f             store.CodingFence
	tip           string
	lag, forged   bool
	reads, proofs int
	restored      bool
}

func (p *publicationFixture) HasAppliedWorkUpdate(_ context.Context, q verify.AppliedWorkQuery, staged uint64) (bool, error) {
	if staged < 5 || q.Lease.WorkAttempt.ExpectedActionVersion != 0 || q.Candidate != "" {
		p.t.Fatal("invalid no-op proof query")
	}
	if p.lag {
		return false, fault.New(fault.DependencyUnavailable, "proof unavailable")
	}
	return p.restored, nil
}

func (p *publicationFixture) WithObservation(_ context.Context, q observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	p.reads++
	if q.Source != observation.ParentSettlement || q.Actor.ExecutionID != "e1" || !q.FenceReceives || q.RequireDescendant != (p.tip != p.f.Pin.WorkCommit) {
		p.t.Fatalf("wrong observation %+v", q)
	}
	_, err := decide(observation.GitObservation{Fence: p.f, WorkTip: p.tip, Authority: []store.Lock{{Table: "executions", IDs: []string{"e1"}, ExpectVersion: q.Actor.Version}}})
	return err
}
func (p *publicationFixture) ReadAppliedWorkUpdate(context.Context, verify.AppliedWorkQuery) (api.AppliedWorkUpdate, bool, error) {
	p.t.Fatal("container used current version for proof")
	return api.AppliedWorkUpdate{}, false, nil
}
func (p *publicationFixture) RecoverStagedWorkUpdate(_ context.Context, q verify.AppliedWorkQuery, version uint64) (api.AppliedWorkUpdate, bool, error) {
	p.proofs++
	if q.Lease.WorkAttempt.ExpectedActionVersion != 0 || version < 5 || q.Lease.OldTip != p.f.Pin.WorkCommit || q.Lease.CheckoutCommit != p.f.Pin.CheckoutCommit() {
		p.t.Fatal("wrong staged proof query")
	}
	a := q.Lease.WorkAttempt
	a.ExpectedActionVersion = 2
	if p.forged {
		a.ActionID = "other"
	}
	return api.AppliedWorkUpdate{WorkAttempt: a, Actor: api.Actor{Kind: "execution", ID: "e1"},
		RepositoryResourceID: q.ResourceID, RepositoryBindingVersion: q.Lease.RepositoryBindingVersion, WorkRevision: q.Lease.WorkRevision,
		Candidate: q.Candidate, OldTip: q.Lease.OldTip, WorkRef: q.WorkRef, VerificationID: "verified", SourceEventID: "source", EventID: "reported"}, !p.lag, nil
}

func TestContainerPublication(t *testing.T) {
	for _, tc := range []string{"ok", "lag", "missing", "invalid", "base", "wrong-tip", "forged", "failed", "unchanged", "unchanged-lag", "unchanged-summary", "unchanged-restored", "replacement", "deadline"} {
		t.Run(tc, func(t *testing.T) {
			ctx, scope := t.Context(), projectScope()
			now := testNow
			s, db := newStoreWithClock(t, func() time.Time { return now })
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			write := func(u store.Unit) { t.Helper(); _, err := db.Execute(ctx, scope, u); must(err) }
			read := func() store.Row { r, err := db.Read(ctx, scope, "threads", "t1"); must(err); return r }
			write(store.Unit{Writes: []store.Write{
				{Table: "resource_bindings", ID: "binding", Insert: true, Values: map[string]any{"resource_id": "repo", "version": int64(1), "service_id": "git", "created_at": now,
					"origins": []byte(`["https://example.org"]`), "operations": []byte(`["git.read","git.ref.update"]`), "reportable_events": []byte(`["git.ref.updated"]`), "metadata": []byte(`{"repository":"shop/cart"}`)}},
				{Table: "threads", ID: "t1", Insert: true, Values: map[string]any{"state": "open", "lifecycle_version": int64(1), "plan_revision": int64(0), "work_revision": int64(0)}},
			}})
			binding, err := db.Read(ctx, scope, "resource_bindings", "binding")
			must(err)
			base, candidate := strings.Repeat("a", 40), strings.Repeat("b", 40)
			f := store.CodingFence{ThreadID: "t1", Binding: binding, Pin: coding.Pin{RepositoryResourceID: "repo", Repository: "shop/cart", RepositoryBindingVersion: 1,
				BaseCommit: base, TargetRef: "refs/heads/main", WorkRef: "refs/heads/work/t1", WorkRefUnborn: true}}
			var bind store.Unit
			must(f.Bind(&bind))
			write(bind)
			f.Pin.RepositoryBindingID = "binding"
			copy(f.Pin.RepositoryBindingSHA256[:], read().Values["repository_binding_sha256"].([]byte))
			if strings.HasPrefix(tc, "unchanged") {
				var adopt store.Unit
				if _, err := f.Adopt(&adopt, 1, "alice", candidate, now); err != nil {
					t.Fatal(err)
				}
				write(adopt)
				f.Pin.WorkRevision, f.Pin.WorkCommit, f.Pin.WorkRefUnborn = 1, candidate, false
				f.Pin.WorkAt, f.Pin.WorkOrigin, f.Pin.WorkActor = &now, "adoption", &coding.Actor{Kind: "human", ID: "alice"}
			}
			admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: codingImageResolver{}})
			must(err)
			yaml := []byte(`writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    image: registry.example.com/agent:1
    commands: [run]
    outputs: [commit, summary]
    publishes_revision: {commit: commit, summary: summary}
`)
			plan, err := admission.Admit(ctx, pipeline.AdmitRequest{Scope: scope, DefaultTimeout: time.Minute, Definition: pipeline.Definition{ID: "build", Version: 1, YAML: yaml},
				Thread: pipeline.ThreadContext{ThreadID: "t1", Title: "title", Description: "task", Coding: &pipeline.ResolvedCodingContext{Intent: "build", Pin: *thread.Thread{Pin: f.Pin}.CodingPin()}}})
			must(err)
			doc, err := snapshotdoc.Encode(snapshotdoc.Admitted{Snapshot: plan.Snapshot, Actions: plan.Actions, PipelineID: "build", PipelineVersion: 1, StartedBy: "alice", StartedByKind: "human"})
			must(err)
			rows, err := snapshotdoc.ActionRows("e1", plan.Actions)
			must(err)
			values := rows[0].Values
			values["version"], values["state"], values["deadline"] = int64(5), "running", now.Add(time.Minute)
			output := engine.Outputs{"commit": candidate}
			switch tc {
			case "invalid":
				output["commit"] = strings.Repeat("0", 40)
			case "base":
				output["commit"] = base
			case "unchanged-summary":
				output["summary"] = string(kv.KeyFor([]byte("summary")))
			}
			if tc != "missing" {
				data, err := encodeJSON(output)
				must(err)
				values["staged_outputs"], values["staged_outputs_set"] = data, true
			}
			writer := "e1"
			if tc == "replacement" {
				writer = "e2"
			}
			write(store.Unit{Writes: []store.Write{
				{Table: "executions", ID: "e1", Insert: true, Values: map[string]any{"thread_id": "t1", "pipeline_id": "build", "principal_id": "parent", "state": "running", "version": int64(7),
					"snapshot": doc, "yaml_sha256": plan.Snapshot.YAMLSHA256[:], "workspace_id": "workspace", "created_at": now}},
				{Table: "actions", ID: rows[0].ID, Insert: true, Values: values},
				{Table: "threads", ID: "t1", Values: map[string]any{"writer_execution_id": writer, "current_execution_id": writer}, Expect: map[string]any{"state": "open"}},
			}})
			p := &publicationFixture{t: t, f: f, tip: candidate, lag: tc == "lag" || tc == "unchanged-lag", forged: tc == "forged", restored: tc == "unchanged-restored"}
			if tc == "wrong-tip" {
				p.tip = strings.Repeat("c", 40)
			}
			objects, err := kv.NewStoreBackend(db)
			must(err)
			restart := func() *Engine {
				_, state := NewPublishing(db, db, db.Controller(), thread.Publisher{Git: p, Proofs: p, Objects: objects,
					ProofLock: func(api.AppliedWorkUpdate) (store.Lock, error) {
						return store.Lock{Table: "executions", IDs: []string{"e1"}}, nil
					}})
				return state
			}
			e := restart()
			current := loadExecution(t, s, scope, "e1")
			code := 0
			if tc == "failed" {
				code = 1
			}
			exit := engine.ExitedObservation(code, engine.ConfirmedStop("done"))
			reduce := func() flow.Commit {
				_, c, err := flow.Reduce(current, flow.ObserveFact{ExecutionID: "e1", ActionID: current.Actions[0].ID, Observation: exit, At: testNow})
				must(err)
				return *c
			}
			c := reduce()
			if tc == "ok" {
				forged := c
				forged.Output.Values = engine.Outputs{"commit": base}
				if _, err := e.Commit(ctx, forged); err == nil || p.reads != 0 {
					t.Fatal("accepted a forged output promotion")
				}
				forged = c
				forged.ActionID = "another-action"
				if _, err := e.Commit(ctx, forged); err == nil || p.reads != 0 {
					t.Fatal("accepted a forged producer action")
				}
			}
			if tc == "deadline" {
				now = now.Add(time.Minute)
			}
			got, err := e.Commit(ctx, c)
			if tc == "replacement" || tc == "deadline" {
				if err == nil || read().Values["writer_execution_id"] != writer || read().Values["work_revision"] != int64(0) {
					t.Fatal("lost writer or deadline race")
				}
				return
			}
			if p.lag {
				requireClass(t, err, fault.DependencyUnavailable)
				if unfinishedScan(t, e, now)["e1"] || !unfinishedScan(t, e, now.Add(100*time.Millisecond))["e1"] {
					t.Fatal("proof retry was not deferred for one backoff interval")
				}
				p.lag = false
				e = restart()
				current, err = e.Load(ctx, "e1")
				must(err)
				exit = current.Actions[0].Container.Observation
				if !exit.StopConfirmed() || !current.Actions[0].StagedOutputsSet || read().Values["work_revision"] != int64(f.Pin.WorkRevision) {
					t.Fatal("lost pending evidence")
				}
				c = reduce()
				// The replacement runtime has never seen this workload.
				fixture := testkit.NewFixture(now)
				must(fixture.Workspace.Retain(ctx, current.WorkspaceID))
				recovered := reconcile.New(e, fixture.Runtime, fixture.Workspace, fixture.Clock)
				got, err = recovered.Reconcile(ctx, current.ID)
			}
			must(err)
			if read().Values["writer_execution_id"] != nil || got.Actions[0].StagedOutputsSet {
				t.Fatal("writer or staging retained")
			}
			switch tc {
			case "ok", "lag", "unchanged", "unchanged-lag":
				if got.State != engine.ExecutionSucceeded || read().Values["work_revision"] != int64(1) || got.Actions[0].Outputs["commit"] != candidate {
					t.Fatal("missing success")
				}
				if strings.HasPrefix(tc, "unchanged") && (p.proofs != 0 || read().Values["work_origin"] != "adoption") {
					t.Fatal("no-op rewrote provenance")
				}
				before := p.reads
				_, err = e.Commit(ctx, c)
				must(err)
				if p.reads != before {
					t.Fatal("replay consulted Git")
				}
			default:
				if got.State != engine.ExecutionFailed || got.Failure == nil || tc != "failed" && got.Failure.Reason != "invalid_publication" || read().Values["work_revision"] != int64(f.Pin.WorkRevision) {
					t.Fatalf("invalid success %+v", got.Failure)
				}
			}
			if tc == "ok" || tc == "invalid" || tc == "missing" {
				e = restart()
				before := p.reads
				retry := c
				retry.At = c.At.In(time.FixedZone("other", 3600))
				original, err := e.Commit(ctx, retry)
				must(err)
				if !reflect.DeepEqual(original, got) {
					t.Fatal("receipt lost original result")
				}
				for _, change := range []func(*flow.Commit){
					func(c *flow.Commit) { c.ExpectedExecutionVersion++ },
					func(c *flow.Commit) { c.ExpectedActionVersion++ },
					func(c *flow.Commit) { c.NextExecutionState = engine.ExecutionRunning },
					func(c *flow.Commit) { c.InvalidateCredential = false },
					func(c *flow.Commit) { c.Output.Values = engine.Outputs{} },
					func(c *flow.Commit) {
						o := *c.Observation
						o.Proof = "omitted by exited observation wire encoding"
						c.Observation = &o
					},
					func(c *flow.Commit) { c.At = c.At.Add(time.Nanosecond) },
					func(c *flow.Commit) { c.Cleanup = nil },
					func(c *flow.Commit) { c.PendingCancellations = []flow.ActionUpdate{} },
				} {
					changed := c
					change(&changed)
					_, err := e.Commit(ctx, changed)
					requireClass(t, err, fault.ChangedIdempotencyContent)
				}
				if p.reads != before {
					t.Fatal("receipt retry contacted Git")
				}
			}
			publications := 0
			for _, record := range db.Events(scope) {
				if record.Envelope.Type == event.TypeThreadRevisionPublished {
					publications++
					var change api.RevisionChange
					must(json.Unmarshal(record.Envelope.Data, &change))
					must(change.Validate())
					if change.Pin.WorkCommit != candidate || change.VerificationID != "verified" || change.SourceEventID != "source" || change.Pin.WorkExecutionID != "e1" {
						t.Fatal("publication event lost provenance")
					}
				}
			}
			want := 0
			if tc == "ok" || tc == "lag" {
				want = 1
			}
			if publications != want || len(db.Audit(scope)) != want {
				t.Fatalf("publications %d audit %d want %d", publications, len(db.Audit(scope)), want)
			}
		})
	}
}

func TestContainerReceiptIdentity(t *testing.T) {
	c := flow.Commit{ExecutionID: "e", ActionID: "a", At: testNow,
		Output: flow.OutputChange{Action: flow.OutputPromote, Values: engine.Outputs{"ref": "work", "commit": "value"}}}
	first, err := containerReceipt(projectScope(), "producer", c)
	if err != nil {
		t.Fatal(err)
	}
	c.Output.Values = engine.Outputs{"commit": "value", "ref": "work"}
	c.At = c.At.In(time.FixedZone("offset", -7*3600))
	again, err := containerReceipt(projectScope(), "producer", c)
	if err != nil || first.ContentHash != again.ContentHash || first.ID != again.ID {
		t.Fatal("unstable container identity", err)
	}
	other, err := containerReceipt(otherScope(), "producer", c)
	if err != nil || other.ID == first.ID || other.Key == first.Key {
		t.Fatal("unscoped container identity", err)
	}
}
