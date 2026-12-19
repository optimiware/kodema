//go:build component

package postgrescomponent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	storepg "github.com/optimiware/kodema/internal/adapter/store/postgres"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/platform"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/id"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

func TestProducerPublicationPostgreSQL(t *testing.T) {
	for _, mode := range []string{"container", "service", "sandbox", "published", "rotated"} {
		t.Run(mode, func(t *testing.T) { managedReceive(t, mode, true) })
	}
}

type publicationGit struct {
	observedGit
	tip string
}

func (g *publicationGit) ObserveGit(_ context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	if !q.RequireDescendant || !q.FenceReceives || g.tip == "" {
		return api.GitObservationResult{}, errors.New("unexpected observation")
	}
	return api.GitObservationResult{GitObservationRequest: q, ObjectFormat: "sha1", Retained: true, Found: true, Descendant: true, Commit: g.tip}, nil
}

type publicationDB struct {
	store.Executor
	before func()
	lose   bool
}

func (d *publicationDB) Execute(ctx context.Context, scope tenancy.Scope, u store.Unit) (store.UnitResult, error) {
	if len(u.Writes) == 0 {
		return d.Executor.Execute(ctx, scope, u)
	}
	if d.before != nil {
		d.before()
	}
	r, err := d.Executor.Execute(ctx, scope, u)
	if err == nil && d.lose {
		return store.UnitResult{}, errors.New("lost commit acknowledgment")
	}
	return r, err
}

func publishApplied(t *testing.T, shard *pgtest.Shard, db *storepg.Store, mode string, proof api.AppliedWorkUpdate) {
	ctx, scope := t.Context(), platformScope()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err, pgtest.CauseText(err))
		}
	}
	sql := func(q string) { t.Helper(); _, err := pgtest.ExecSQL(ctx, shard.Admin(), q); must(err) }
	shard.SeedActionNamed(ctx, scope, string(snapshotdoc.DeriveActionID("e1", 1)), "e1", "test", 1, "pending", 1)
	if mode == "container" {
		sql(`UPDATE actions SET staged_outputs=jsonb_build_object('result',repeat('1',40)),staged_outputs_set=true,version=5 WHERE execution_id='e1' AND index=0`)
	} else {
		sql(`UPDATE actions SET request_subject='{"mode":{"kind":"literal","literal":"implement"}}' WHERE execution_id='e1' AND index=0`)
	}
	if mode == "sandbox" {
		sql(`UPDATE executions SET state='succeeded' WHERE id='c2'`)
	}
	g := &publicationGit{observedGit: observedGit{db: db, scope: scope, serviceID: "service-a"}, tip: proof.Candidate}
	principals, err := identitystore.New(identitystore.Config{Executor: db, Scanner: db, Clock: g})
	must(err)
	proofs, err := platform.NewEvidenceReader(db)
	must(err)
	objects, err := kv.NewStoreBackend(db)
	must(err)
	hook := &publicationDB{Executor: db}
	controller := adapterController(t, shard)
	if _, err := controller.Read(ctx, "threads", "t1"); err == nil {
		t.Fatal("controller can read threads")
	}
	if _, err := controller.Execute(ctx, "e1", store.Unit{Writes: []store.Write{{Table: "threads", ID: "t1", Values: map[string]any{"writer_execution_id": nil}}}}); err == nil {
		t.Fatal("controller can write threads")
	}
	s, state := executionstore.NewPublishing(hook, db, controller, thread.Publisher{Git: &readers.CodingGit{DB: db, Scanner: db, Live: g, Principals: principals, Now: g.Now}, Proofs: proofs, ProofLock: platform.AppliedWorkLock, Objects: objects})
	current, err := s.Load(ctx, scope, "e1")
	must(err)
	a := current.Actions[0]
	var submit func() error
	now := time.Now().UTC().Truncate(time.Microsecond)
	if mode == "container" {
		_, commit, err := flow.Reduce(current, flow.ObserveFact{ExecutionID: "e1", ActionID: a.ID, Observation: engine.ExitedObservation(0, engine.ConfirmedStop("stopped")), At: now})
		must(err)
		submit = func() error { _, err := state.Commit(ctx, *commit); return err }
	} else {
		service, err := request.NewService(request.Config{Clock: integrationClock{now: now}, IDs: &integrationIDs{receipt: 100, event: 100}, Authorizer: allowAuthorizer{}, Authority: confirmAuthority{}, State: s, Activations: s, Resolutions: s})
		must(err)
		cmd := request.ResolveCommand{Scope: scope, Actor: identity.Principal{ID: "agent-a", Kind: identity.KindService, Scope: scope, Enabled: true, Version: 1},
			ExecutionID: "e1", ActionID: a.ID, ExpectedActionVersion: a.Version, Decision: request.DecisionPass, Response: engine.Outputs{id.OutputKey("candidate"): proof.Candidate}}
		submit = func() error { _, err := service.Resolve(ctx, cmd); return err }
	}
	check := func(count int) {
		t.Helper()
		for _, q := range []string{`SELECT count(*) FROM audit WHERE operation='thread.revision.published'`, `SELECT count(*) FROM events WHERE type='thread.revision.published'`,
			`SELECT count(*) FROM actions WHERE execution_id='e1' AND index=0 AND state='succeeded' AND outputs IS NOT NULL AND staged_outputs IS NULL`} {
			n, err := pgtest.ScalarInt(ctx, shard.Admin(), q)
			must(err)
			if int(n) != count {
				t.Fatalf("%s: %d want %d", q, n, count)
			}
		}
		f, err := readers.ReadCodingFence(ctx, db, scope, "t1")
		must(err)
		if f.Pin.WorkRevision != proof.WorkRevision+uint64(count) || count == 1 && (f.Pin.WorkCommit != proof.Candidate || f.Pin.WorkExecutionID != "e1" ||
			f.Pin.WorkActionName != "implement" || mode != "container" && f.Pin.WorkActor.ID != "agent-a") {
			t.Fatalf("incomplete revision %+v", f.Pin)
		}
	}
	race := func(change, restore string) {
		t.Helper()
		fired := false
		hook.before = func() { fired = true; sql(change) }
		err := submit()
		hook.before = nil
		sql(restore)
		if !fired || err == nil {
			t.Fatalf("race %s: fired=%v err=%v", change, fired, err)
		}
		check(0)
	}
	race(`UPDATE actions SET deadline=now() WHERE execution_id='e1' AND index=0`, `UPDATE actions SET deadline=now()+interval '10 minutes' WHERE execution_id='e1' AND index=0`)
	race(`UPDATE threads SET writer_execution_id=NULL`, `UPDATE threads SET writer_execution_id='e1'`)
	race(`UPDATE executions SET state='cancelled' WHERE id='e1'`, `UPDATE executions SET state='running' WHERE id='e1'`)
	if mode == "sandbox" {
		race(`UPDATE executions SET work_child_id='c1' WHERE id='e1'`, `UPDATE executions SET work_child_id='c2' WHERE id='e1'`)
	}
	if mode == "service" {
		race(`UPDATE services SET version=2 WHERE id='agent-a'`, `UPDATE services SET version=1 WHERE id='agent-a'`)
		race(`UPDATE actions SET request_assignment='{"kind":"service","service_id":"other"}' WHERE execution_id='e1' AND index=0`,
			`UPDATE actions SET request_assignment='{"kind":"service","service_id":"agent-a"}' WHERE execution_id='e1' AND index=0`)
	}
	if mode == "published" {
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- submit() }()
		}
		must(<-done)
		must(<-done)
	} else {
		hook.lose = true
		err = submit()
		hook.lose = false
		if mode == "container" && err == nil {
			t.Fatal("lost acknowledgment not surfaced")
		}
	}
	check(1)
	g.tip = ""
	must(submit())
	check(1)
	if mode == "service" {
		sql(`UPDATE services SET version=2,token_nonce=NULL,token_expires_at=NULL WHERE id='agent-a'`)
		if err := submit(); err == nil {
			t.Fatal("revoked principal replayed a protected receipt")
		}
		check(1)
	}
}
