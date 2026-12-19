//go:build integration

package factorytest

import (
	"fmt"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/test/support/factory"
	pgtest "github.com/optimiware/kodema/test/support/infrastructure/postgres"
)

func TestFactoryRevisionRepair(t *testing.T) {
	h := startGitHarnessWith(t, factory.WithLiveGit())
	g, human := h.git, h.engineerToken
	const agent = "agent-a"
	created := decodeResult[api.ServiceCreateResult](h.Harness, h.MustREST(h.ProjectToken, "service.create", api.ServiceCreateRequest{
		ProjectID: factory.ProjectID, ServiceID: agent, Roles: []string{"engineer"}, Capabilities: []string{"agent"},
	}, nil, "create-agent"))
	token := *decodeResult[api.ServiceCredentialIssueResult](h.Harness, h.MustREST(h.ProjectToken, "service.credential.issue", api.ServiceCredentialIssueRequest{
		ServiceID: agent, TTLSeconds: 3600,
	}, &created.Version, "issue-agent")).Token
	build := h.applyPipeline("repair", []byte(`writes_work_ref: true
settles_thread: false
actions:
  - name: implement
    request: service/agent-a
    subject: {mode: implement}
    outputs: [candidate, summary]
    publishes_revision: {commit: candidate, summary: summary}
`))
	summary := decodeResult[api.KVPutResult](h.Harness, h.MustREST(token, "kv.put", api.KVPutRequest{ProjectID: factory.ProjectID, Text: new("published summary")}, nil, "summary"))
	for _, mode := range []string{"adopt", "reset", "deleted", "first", "unborn"} {
		options := api.ThreadRunOptions{Intent: "build", Instruction: mode, AgentServiceID: agent, RepositoryResourceID: g.ProjectResourceID, TargetRef: gitMainRef}
		start := decodeResult[api.ThreadCreateAndStartResult](h.Harness, h.MustREST(human, "thread.create_and_start", api.ThreadCreateAndStartRequest{
			ProjectID: factory.ProjectID, PipelineID: build.PipelineID, Title: mode, ThreadRunOptions: options,
		}, nil, mode))
		read := func() api.ThreadReadResult {
			return decodeResult[api.ThreadReadResult](h.Harness, h.MustREST(human, "thread.read", api.ThreadReadRequest{ThreadID: start.ThreadID}, nil, ""))
		}
		options.RepositoryResourceID, options.TargetRef = "", ""
		next := api.ThreadStartRequest{ThreadID: start.ThreadID, PipelineID: build.PipelineID, ThreadRunOptions: options}
		push := func(run api.ExecutionInspectResult) string {
			t.Helper()
			w := run.WorkOrder
			dir := g.ColdCheckout(t, token, g.ProjectRepository, w.CheckoutCommit)
			sha := h.commit(t, dir, "interrupted "+run.ExecutionID)
			a := actionByName(t, run, "implement")
			opt := fmt.Sprintf("--push-option=kodema.work=%s:%s:%d", run.ExecutionID, a.ActionID, a.Version)
			old := w.WorkCommit
			if w.WorkRefUnborn {
				old = ""
			}
			if msg, code := h.push(dir, token, opt, "--force-with-lease="+w.WorkRef+":"+old, sha+":"+w.WorkRef); code != 0 {
				t.Fatalf("%s push: %d %s", mode, code, msg)
			}
			entry := h.waitJournal(t, w.WorkRef, sha)
			h.waitReportEvent(t, entry.VerificationID)
			return sha
		}
		run := h.waitActionRunning(t, start.ExecutionID, "implement")
		if mode != "first" && mode != "unborn" {
			c1 := push(run)
			a := actionByName(t, run, "implement")
			h.MustREST(token, "execution.request.resolve", api.ExecutionRequestResolveRequest{
				ExecutionID: start.ExecutionID, ActionID: a.ActionID, ExpectedActionVersion: a.Version, Decision: "pass",
				Outputs: map[string]string{"candidate": c1, "summary": summary.Key},
			}, nil, mode+"-pass")
			h.waitExecutionSucceeded(t, start.ExecutionID)
			old := read()
			if old.WorkCommit != c1 || old.WorkRevision != 1 {
				t.Fatal("first publication lost")
			}
			id := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(human, "thread.start", next, &old.LifecycleVersion, mode+"-continue")).ExecutionID
			run = h.waitActionRunning(t, id, "implement")
		}
		old := read()
		tip := push(run)
		h.RestartController()
		op := api.OperationResetRevision
		if mode == "adopt" || mode == "first" {
			op = api.OperationAdoptRevision
		}
		req := api.RevisionRepairRequest{ThreadID: start.ThreadID, RepositoryResourceID: g.ProjectResourceID, RepositoryBindingVersion: old.RepositoryBindingVersion,
			WorkRef: old.WorkRef, ExpectedWorkCommit: old.WorkCommit, ExpectedWorkRevision: old.WorkRevision, ObservedWorkCommit: tip, Reason: "Reviewed interrupted " + mode}
		if _, e := h.REST(human, op, req, &old.LifecycleVersion, mode+"-active"); e.Code != api.CodeVersionConflict || e.Details == nil || e.Details.Reason != "writer_active" {
			t.Fatalf("active writer: %+v", e)
		}
		run = h.waitActionRunning(t, run.ExecutionID, "implement")
		h.MustREST(human, "execution.cancel", api.ExecutionCancelRequest{ExecutionID: run.ExecutionID}, &run.Version, mode+"-cancel")
		h.waitExecutionTerminal(t, run.ExecutionID)
		h.Eventually(t, time.Minute, func() bool {
			n, err := pgtest.ScalarInt(t.Context(), h.Postgres.Admin(), `SELECT count(*) FROM cleanup WHERE execution_id=$1 AND state='complete'`, run.ExecutionID)
			return err == nil && n == 1
		})
		if mode == "deleted" {
			g.SetRef(t, g.ProjectRepository, old.WorkRef, "0000000000000000000000000000000000000000")
			req.ObservedWorkCommit = ""
		}
		current := read()
		if current.WorkCommit != old.WorkCommit || current.WorkRevision != old.WorkRevision || current.WriterExecutionID != "" {
			t.Fatalf("interruption changed revision: %+v", current)
		}
		version := current.LifecycleVersion
		for operation, body := range map[string]any{"thread.start": next, "thread.restart": api.ThreadRestartRequest{ThreadID: start.ThreadID, PipelineID: build.PipelineID, ThreadRunOptions: options}} {
			_, e := h.REST(human, operation, body, &version, mode+"-drift")
			if e.Code != api.CodeRevisionDrift || e.Details == nil || *e.Details.RecordedWorkCommit != old.WorkCommit || *e.Details.ObservedWorkCommit != req.ObservedWorkCommit {
				t.Fatalf("%s %s drift: %+v", mode, operation, e)
			}
		}
		for _, who := range []string{token, h.ReviewerToken} {
			if _, e := h.REST(who, op, req, &version, mode+"-denied"); e.Code != api.CodeForbidden || e.Details != nil {
				t.Fatalf("unauthorized repair: %+v", e)
			}
		}
		stale := req
		stale.ObservedWorkCommit = old.BaseCommit
		if _, e := h.REST(human, op, stale, &version, mode+"-moved"); e.Code != api.CodeVersionConflict || e.Details == nil || e.Details.Reason != "stale_observation" {
			t.Fatalf("stale observation: %+v", e)
		}
		key := mode + "-repair"
		got := decodeResult[api.RevisionRepairResult](h.Harness, h.MustREST(human, op, req, &version, key))
		h.RestartController()
		replayed := decodeResult[api.RevisionRepairResult](h.Harness, h.MustMCP(human, op, req, &version, key))
		if !reflect.DeepEqual(got, replayed) || got.LifecycleVersion != version+1 || !reflect.DeepEqual(read().Pin(), &got.CodingPin) {
			t.Fatalf("replay %v / %v", got, replayed)
		}
		if _, e := h.REST(human, op, stale, &version, key); e.Code != api.CodeChangedIdempotencyContent {
			t.Fatalf("changed replay: %+v", e)
		}
		if op == api.OperationAdoptRevision {
			if got.WorkRevision != old.WorkRevision+1 || got.WorkCommit != tip || got.WorkExecutionID != "" || got.SummaryRef != "" || got.WorkOrigin != "adoption" || got.WorkActor.Kind != "human" || got.WorkRefUnborn {
				t.Fatalf("bad adoption: %+v", got)
			}
		} else {
			if !regexp.MustCompile(`^refs/heads/work/recovery\.[0-9a-f]{32}$`).MatchString(got.WorkRef) || !got.WorkRefUnborn || got.WorkRevision != old.WorkRevision ||
				got.CheckoutCommit != old.CheckoutCommit || got.SummaryRef != old.SummaryRef || got.WorkExecutionID != old.WorkExecutionID ||
				g.RefCommit(t, g.ProjectRepository, got.WorkRef) != "" || g.RefCommit(t, g.ProjectRepository, old.WorkRef) != req.ObservedWorkCommit {
				t.Fatalf("destructive reset: %+v", got)
			}
		}
		pgtest.RequireRowCount(t, t.Context(), h.Postgres.Admin(), `SELECT count(*) FROM audit WHERE operation=$1 AND detail::jsonb->>'reason'=$2
			AND detail::jsonb->>'previous_work_ref'=$3 AND detail::jsonb->'pin'->>'work_ref'=$4 AND actor=detail::jsonb->'actor'->>'id'
			AND detail::jsonb->>'observed_work_commit'=$5`, 1, "repair audit", op, req.Reason, old.WorkRef, got.WorkRef, req.ObservedWorkCommit)
		pgtest.RequireRowCount(t, t.Context(), h.Postgres.Admin(), `SELECT count(*) FROM events WHERE subject_id=$1 AND type IN ('thread.revision.adopted','thread.revision.reset')`, 1, "repair event", start.ThreadID)
		pgtest.RequireRowCount(t, t.Context(), h.Postgres.Admin(), `SELECT count(*) FROM actions WHERE execution_id=$1 AND state='succeeded'`, 0, "retroactive success", run.ExecutionID)
		pgtest.RequireRowCount(t, t.Context(), h.Postgres.Admin(), `SELECT count(*) FROM approval_decisions`, 0, "manufactured approval")
		fresh := decodeResult[api.ThreadStartResult](h.Harness, h.MustREST(human, "thread.start", next, &got.LifecycleVersion, mode+"-fresh"))
		resumed := h.waitActionRunning(t, fresh.ExecutionID, "implement")
		if w := resumed.WorkOrder; w.CheckoutCommit != got.CheckoutCommit || w.WorkRef != got.WorkRef || w.WorkRefUnborn != got.WorkRefUnborn {
			t.Fatal("fresh Build lost repair")
		}
		if mode == "reset" {
			push(resumed)
			if g.RefCommit(t, g.ProjectRepository, old.WorkRef) != tip {
				t.Fatal("replacement push lost divergent work")
			}
		}
	}
}
