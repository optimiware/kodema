//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/test/e2e/internal/harness"
	"github.com/optimiware/kodema/test/e2e/internal/smoke"
)

// This scenario owns project defaults and runs before the parallel proofs.
func TestE2E_AC22ThreadWorkspace(t *testing.T) {
	testThreadWorkspace(t, false)
}

const (
	firstInstruction = "Implement empty cart handling"
	followUp         = "Address review"
	revisionNote     = "Cover empty carts with a regression test"
)

func testThreadWorkspace(t *testing.T, reverse bool) {
	i, repo := requireProtectedRepository(t, "ThreadWorkspace", gitSlotProtectedTask)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	started := time.Now().UTC()
	admin := i.smokeToken(t, harness.PersonaAdmin)
	alice := i.smokeToken(t, harness.PersonaEngineer)
	reviewer := i.smokeToken(t, harness.PersonaReviewer)
	git := i.newHostGit(t, harness.PersonaEngineer, "observer")
	url := smokeRepositoryURL(i.config.GitURL(), repo.Name)
	base := git.lsRemote(ctx, t, url, protectedTargetRef)
	if base == "" {
		t.Fatal("continuity requires a seeded protected main")
	}
	agent := "builder-" + i.runID
	service := installedServiceToken(ctx, t, i, "builder", agent, []string{"agent"})
	// Before Build, Explore must snapshot an authorized branch once without
	// binding the thread or asking the service to fill in the checkout.
	unbound := decodeResult[api.ThreadCreateResult](t, i.smokeCall(ctx, t, alice, api.MethodPost, "thread.create",
		api.ThreadCreateRequest{ProjectID: i.projectID, Title: "Explore " + i.runID}, i.key("before-build"), nil))
	tr := i.workspaceClient(t, alice)
	frame, err := tr.PublishThreadFrame(ctx, client.ThreadPublishOptions{ProjectID: i.projectID, ThreadID: unbound.ThreadID,
		Request: api.ThreadPublishRequest{ID: i.key("source"), Kind: "chat", Body: "Inspect main", Mentions: []string{"service/" + agent},
			Meta: map[string]string{"repository": repo.Name, "base_ref": protectedTargetRef}}})
	if err != nil || len(frame.Turns) != 1 {
		t.Fatalf("pre-Build Explore: %v %+v", err, frame.Turns)
	}
	turnID := frame.Turns[0].TurnID
	beforeClaim, err := client.TurnRead(ctx, tr, api.TurnReadRequest{TurnID: turnID})
	pin := beforeClaim.Turn.PinnedContext
	if err != nil || pin == nil || pin.WorkCommit != base || pin.RepositoryResourceID != repo.ResourceID || pin.CodingRevision != nil {
		t.Fatalf("turn did not freeze the checkout at submission: %v %+v", err, pin)
	}
	claimed, err := client.TurnClaim(ctx, i.workspaceClient(t, service), api.TurnClaimRequest{TurnID: turnID, ClaimNonce: i.key("source-claim")})
	if err != nil || !reflect.DeepEqual(claimed.Turn.PinnedContext, pin) || i.smokeTaskRead(ctx, t, alice, unbound.ThreadID).CodingRevision != nil {
		t.Fatalf("claim changed the checkout or bound the thread: %v", err)
	}
	if _, err := client.TurnCancel(ctx, tr, api.TurnCancelRequest{TurnID: turnID, Reason: "Inspection complete"}); err != nil {
		t.Fatal(err)
	}
	put := func(label, text string) string {
		return decodeResult[api.KVPutResult](t, i.smokeCall(ctx, t, alice, api.MethodPost, "kv.put", api.KVPutRequest{ProjectID: i.projectID, Text: &text}, i.key(label), nil)).Key
	}
	summaries := []string{put("summary", "Implemented empty cart handling"), put("summary-test", "Added empty cart regression coverage")}
	plan := put("plan", "Test an empty cart")
	apply := func(label, yaml string) string {
		return i.smokeApplyPipeline(ctx, t, alice, label+"-"+i.runID, []byte(yaml), i.key("apply-"+label)).PipelineID
	}
	servicePipeline := apply("service", fmt.Sprintf(serviceBuild, agent))
	first := servicePipeline
	second := apply("container", fmt.Sprintf(containerBuild, i.image, i.projectID, summaries[1], summaries[0]))
	if reverse {
		first, second = second, first
	}
	verify := apply("verify", fmt.Sprintf(readerStage, i.image, "checks_revision: {from: inputs.candidate}"))
	reader := apply("reader", fmt.Sprintf(readerStage, i.image, ""))
	delivery := apply("delivery", fmt.Sprintf(deliveryPipeline, i.image))
	reviewReader := apply("advisory", "writes_work_ref: false\nsettles_thread: false\n"+reviewSubject)
	defaults := decodeResult[api.CodingDefaultsResult](t, i.smokeCall(ctx, t, admin, api.MethodGet, api.OperationCodingDefaultsRead, api.CodingDefaultsRequest{ProjectID: i.projectID}, "", nil))
	configured := decodeResult[api.CodingDefaultsResult](t, i.smokeCall(ctx, t, admin, api.MethodPut, api.OperationCodingDefaultsSet, api.CodingDefaultsSetRequest{
		ProjectID: i.projectID, CodingDefaults: api.CodingDefaults{DefaultCodingPipelineID: first, DefaultRepositoryResourceID: repo.ResourceID, DefaultTargetRef: protectedTargetRef},
	}, i.key("defaults"), &defaults.CodingDefaultsVersion))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if defaults.CodingDefaults != nil {
			i.smokeCall(ctx, t, admin, api.MethodPut, api.OperationCodingDefaultsSet, api.CodingDefaultsSetRequest{ProjectID: i.projectID, CodingDefaults: *defaults.CodingDefaults}, i.key("restore"), &configured.CodingDefaultsVersion)
		} else {
			i.smokeCall(ctx, t, admin, api.MethodDelete, api.OperationCodingDefaultsClear, api.CodingDefaultsRequest{ProjectID: i.projectID}, i.key("restore"), &configured.CodingDefaultsVersion)
		}
	})
	request := api.ThreadCreateAndStartRequest{ProjectID: i.projectID, Title: "Cart " + i.runID, ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: firstInstruction}}
	create := func() api.ThreadCreateAndStartResult {
		return decodeResult[api.ThreadCreateAndStartResult](t, i.smokeCall(ctx, t, alice, api.MethodPost, "thread.create_and_start", request, i.key("create"), nil))
	}
	created := create()
	id := created.ThreadID
	wait := func(token harness.Secret, execution string) api.ExecutionInspectResult {
		t.Helper()
		view := i.smokeWaitComplete(ctx, t, token, execution, 4*time.Minute)
		if view.State != "succeeded" {
			smokeDumpLogs(t, i, token, view)
		}
		requireSucceeded(t, view)
		return view
	}
	build := func(execution, checkout, instruction string, persona harness.Persona, asService bool, revision uint64) (api.ExecutionInspectResult, api.ThreadReadResult) {
		t.Helper()
		token := i.smokeToken(t, persona)
		summary := summaries[revision-1]
		want := api.Actor{Kind: "execution", ID: execution}
		if asService {
			want = api.Actor{Kind: "service", ID: agent}
			i.servicePublish(ctx, t, service, execution, url, summary)
		}
		view := wait(token, execution)
		raw, err := json.Marshal(view)
		if err != nil || harness.ScanCredentials(string(raw), i.writer.Secrets...) != nil {
			t.Fatal("unsafe execution projection")
		}
		w := view.WorkOrder
		if view.StartedBy != smokePersonaPrincipal(t, i, persona) || w == nil || w.Version != 2 || w.CodingRevision == nil ||
			w.CheckoutCommit != checkout || w.BaseCommit != base || w.Instruction != instruction || w.WorkRevision != revision-1 ||
			w.RepositoryResourceID != repo.ResourceID || w.TargetRef != protectedTargetRef || w.Repository != repo.Name {
			t.Fatalf("wrong initiator or admission pin for %s: %s %+v", execution, view.StartedBy, w)
		}
		pin := i.smokeTaskRead(ctx, t, token, id)
		if pin.CodingRevision == nil || pin.State != "open" || pin.WriterExecutionID != "" || pin.WorkRevision != revision ||
			pin.WorkActionName != "implement" || pin.WorkExecutionID != execution || pin.WorkActor == nil || *pin.WorkActor != want ||
			pin.SummaryRef != summary || pin.WorkCommit != actionByName(t, view, "implement").Outputs["candidate"] ||
			len(pin.Revisions) != int(revision)+1 || pin.Revisions[0].Kind != "published" || pin.Revisions[0].VerificationID == "" || pin.Revisions[0].SourceEventID == "" {
			t.Fatalf("wrong publication at revision %d: %+v", revision, pin)
		}
		dir := t.TempDir()
		git.init(ctx, t, dir)
		if git.fetch(ctx, t, dir, url, pin.WorkRef) != pin.WorkCommit || git.parent(ctx, t, dir, "FETCH_HEAD") != checkout {
			t.Fatal("served work tip or actual checkout parent disagrees with publication")
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		t.Logf("B=%s C%d=%s %s/%s execution=%s action=%s", base, revision, pin.WorkCommit, want.Kind, want.ID, execution, pin.WorkActionName)
		return view, pin
	}
	b1, c1 := build(created.ExecutionID, base, firstInstruction, harness.PersonaEngineer, !reverse, 1)
	if b1.PipelineID != first || !b1.WorkOrder.WorkRefUnborn {
		t.Fatal("defaults or first checkout not honored")
	}
	workspaceRestart(ctx, t, reverse)
	if create() != created {
		t.Fatal("lost-response replay changed admission")
	}
	fresh := startLive(t)
	bob := fresh.smokeToken(t, harness.PersonaBob)
	if bob == alice {
		t.Fatal("expected independent engineer identities")
	}
	read := func() api.ThreadReadResult { return fresh.smokeTaskRead(ctx, t, bob, id) }
	fresh.compareWorkspace(ctx, t, bob, c1)
	turns := fresh.exploreWorkspace(ctx, t, bob, c1, plan, url)
	start := func(label, intent, pipeline, instruction string) string {
		cur := read()
		return fresh.smokeTaskStart(ctx, t, bob, api.ThreadStartRequest{ThreadID: id, PipelineID: pipeline, ThreadRunOptions: api.ThreadRunOptions{Intent: intent, Instruction: instruction, ExpectedWorkCommit: &cur.WorkCommit, ExpectedWorkRevision: &cur.WorkRevision}}, &cur.LifecycleVersion, i.key(label)).ExecutionID
	}
	check := start("verify", "stage", verify, "")
	wait(bob, check)
	unrelated := start("reader", "stage", reader, "")
	wait(bob, unrelated)
	review := func(label, decision string, pin api.ThreadReadResult) api.ExecutionInspectResult {
		execution := start(label, "delivery", delivery, "")
		waiting := i.smokeWaitActionRunning(ctx, t, bob, execution, "review", time.Minute)
		action := actionByName(t, waiting, "review")
		item := i.smokeWaitRequestInbox(ctx, t, reviewer, execution, action.ActionID, time.Minute)
		if err := smoke.CheckSubjectExact(item.Subject, map[string]string{"operation": "git.ref.update", "resource": repo.ResourceID, "ref": protectedTargetRef, "candidate": pin.WorkCommit, "expected_base": base}); err != nil {
			t.Fatal(err)
		}
		if git.lsRemote(ctx, t, url, protectedTargetRef) != base {
			t.Fatal("delivery before approval")
		}
		resolve := api.ExecutionRequestResolveRequest{ExecutionID: execution, ActionID: action.ActionID, ExpectedActionVersion: item.Version, Decision: "pass"}
		_, err := i.invoke(ctx, bob, api.MethodPost, "execution.request.resolve", resolve, i.key(label+"-forbidden"), nil)
		workspaceRefusal(t, err, 403, "")
		resolve.Decision = decision
		if decision == "revise" {
			resolve.Note = revisionNote
		}
		resolved := i.smokeResolve(ctx, t, reviewer, resolve, i.key(label+"-resolve"))
		if (decision == "pass") != (resolved.DecisionID != "") {
			t.Fatalf("wrong approval evidence for %s", decision)
		}
		if decision == "pass" {
			final := wait(bob, execution)
			pass := actionByName(t, final, "review")
			if pass.ActionID != action.ActionID || pass.DecisionID != resolved.DecisionID ||
				smoke.CheckDecisionActor(pass, "pass", smokePersonaPrincipal(t, i, harness.PersonaReviewer)) != nil {
				t.Fatal("settled approval does not match the fresh reviewer response")
			}
			return final
		}
		return i.smokeWaitComplete(ctx, t, bob, execution, time.Minute)
	}
	revised := review("revise", "revise", c1)
	before := read()
	if before.WorkCommit != c1.WorkCommit || before.WorkRevision != 1 || before.PlanRef != plan || actionByName(t, revised, "review").Decision != "revise" {
		t.Fatal("revise lost C1 or plan")
	}
	for _, e := range before.Checks {
		if e.ExecutionID == unrelated {
			t.Fatal("unrelated success became a check")
		}
	}
	requireWorkspaceEvidence(t, before, c1, "check", check, "")
	denied := api.ThreadStartRequest{ThreadID: id, PipelineID: second, ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: followUp}}
	_, err = i.invoke(ctx, i.smokeToken(t, harness.PersonaOperator), api.MethodPost, "thread.start", denied, i.key("operator"), &before.LifecycleVersion)
	workspaceRefusal(t, err, 403, "")
	// Hold an independent C1 review through the new writer's publication.
	oldReader := start("pending-review", "stage", reviewReader, "")
	oldReview := actionByName(t, i.smokeWaitActionRunning(ctx, t, bob, oldReader, "review", time.Minute), "review")
	b2, c2 := build(start("follow-up", "build", second, followUp), c1.WorkCommit, followUp, harness.PersonaBob, reverse, 2)
	w := b2.WorkOrder
	if b2.PipelineID != second || w.PlanRef != plan || w.SummaryRef != c1.SummaryRef || len(w.Feedback) != 1 ||
		w.Feedback[0].Note != revisionNote || w.Feedback[0].WorkCommit != c1.WorkCommit || w.Feedback[0].ExecutionID != revised.ExecutionID ||
		w.Feedback[0].Author.ID != smokePersonaPrincipal(t, i, harness.PersonaReviewer) {
		t.Fatalf("wrong restored feedback: %+v", w)
	}
	for _, old := range []api.ExecutionInspectResult{b1, revised} {
		if !reflect.DeepEqual(old.WorkOrder, i.smokeInspect(ctx, t, bob, old.ExecutionID).WorkOrder) {
			t.Fatal("mutated historical WorkOrder")
		}
	}
	for _, turn := range turns {
		got, err := client.TurnRead(ctx, fresh.workspaceClient(t, bob), api.TurnReadRequest{TurnID: turn.TurnID})
		if err != nil || !reflect.DeepEqual(got.Turn.PinnedContext, turn.PinnedContext) {
			t.Fatalf("mutated Explore pin: %v", err)
		}
	}
	for _, e := range c2.Checks {
		if e.WorkCommit == c1.WorkCommit && e.Current {
			t.Fatal("C1 evidence current on C2")
		}
	}
	requireWorkspaceEvidence(t, c2, c1, "check", check, "stale_candidate")
	fresh.compareWorkspace(ctx, t, bob, c2)
	_, err = i.invoke(ctx, reviewer, api.MethodPost, "execution.request.resolve", api.ExecutionRequestResolveRequest{
		ExecutionID: oldReader, ActionID: oldReview.ActionID, ExpectedActionVersion: oldReview.Version, Decision: "pass", AllowStale: true,
	}, i.key("obsolete-pass"), nil)
	workspaceRefusal(t, err, 409, "stale_candidate")
	i.smokeCleanupExecution(t, bob, oldReader)
	c2 = read()
	denied.ExpectedWorkCommit = &c1.WorkCommit
	denied.ExpectedWorkRevision = &c1.WorkRevision
	_, err = i.invoke(ctx, alice, api.MethodPost, "thread.start", denied, i.key("stale"), &c2.LifecycleVersion)
	workspaceRefusal(t, err, 409, "stale_candidate")
	verifyC2 := wait(bob, start("verify-c2", "stage", verify, ""))
	if verifyC2.WorkOrder.WorkCommit != c2.WorkCommit || len(verifyC2.WorkOrder.Feedback) != 0 {
		t.Fatal("C2 verification inherited C1 feedback")
	}
	final := review("approve", "pass", c2)
	done := i.smokeWaitThreadState(ctx, t, bob, id, "done", time.Minute)
	if git.lsRemote(ctx, t, url, protectedTargetRef) != c2.WorkCommit {
		t.Fatal("protected main did not advance to C2")
	}
	report := i.smokeWaitReport(ctx, t, bob, smoke.ReportWant{Resource: repo.ResourceID, Ref: protectedTargetRef, ExpectedBase: base, Candidate: c2.WorkCommit, ServiceID: i.config.GitServiceID(), CorrelationID: final.ExecutionID}, time.Minute)
	pass := actionByName(t, final, "review")
	var applied struct {
		Effect string                `json:"effect_verification_id"`
		Result string                `json:"observed_result"`
		Proof  api.GitUpdateEvidence `json:"git_evidence"`
	}
	if err := json.Unmarshal(report.Data, &applied); err != nil {
		t.Fatal(err)
	}
	proof := applied.Proof
	if err := smoke.CheckApprovalLink(proof, pass); err != nil {
		t.Fatal(err)
	}
	if applied.Result != "applied" || applied.Effect != report.CausationID || proof.Validate() != nil ||
		proof.Mode != "exact" || proof.ReviewedBase != base || proof.ReviewedCandidate != c2.WorkCommit ||
		proof.ApprovalVerificationID != report.CausationID || proof.ApprovalRole != "reviewer" {
		t.Fatalf("Git did not use the fresh C2 approval: %+v", applied)
	}
	requireWorkspaceEvidence(t, done, c1, "check", check, "stale_candidate")
	requireWorkspaceEvidence(t, done, c2, "check", verifyC2.ExecutionID, "")
	// The exact update just moved main from B to C2. Its approval of B→C2
	// remains a passed historical decision, not authority to push again.
	for kind, reason := range map[string]string{"review": "target_moved", "delivery": ""} {
		e := requireWorkspaceEvidence(t, done, c2, kind, final.ExecutionID, reason)
		if e.ActionName != pass.Name || e.DecisionID != pass.DecisionID || e.ExpectedBase != base ||
			e.ReviewedCandidate != c2.WorkCommit || kind == "delivery" && e.AppliedCandidate != c2.WorkCommit {
			t.Fatalf("wrong C2 %s projection: %+v", kind, e)
		}
	}
	fresh.compareWorkspace(ctx, t, bob, done)
	reopened := start("reopen", "build", servicePipeline, "Continue after delivery")
	i.smokeWaitActionRunning(ctx, t, bob, reopened, "implement", time.Minute)
	if cur := read(); cur.State != "open" || cur.WorkCommit != c2.WorkCommit || cur.WriterExecutionID != reopened {
		t.Fatal("reopen did not preserve C2")
	}
	i.interruptedPush(ctx, t, bob, service, reopened, url, c2)
	name, probe := "ThreadWorkspace", "TestE2E_AC22ThreadWorkspace"
	if reverse {
		name, probe = "ReverseWorkspace", "TestReleaseSmoke-ReverseWorkspace"
	}
	for n, run := range []api.ExecutionInspectResult{b1, b2} {
		pin := []api.ThreadReadResult{c1, c2}[n]
		i.recordScenario(t, fmt.Sprintf("%sC%d", name, n+1), probe, &run, started, time.Now().UTC(), map[string]any{
			"thread_id": id, "candidate": pin.WorkCommit, "expected_base": run.WorkOrder.CheckoutCommit,
			"actor": pin.WorkActor.ID, "action_id": actionByName(t, run, "implement").ActionID,
		})
	}
	evidence := map[string]any{
		"thread_id": id, "expected_base": base, "candidate": c2.WorkCommit, "target_ref": protectedTargetRef,
		"verification_id": report.CausationID, "report_id": report.ID,
		"action_id": pass.ActionID, "decision_id": pass.DecisionID, "decision": pass.Decision, "actor": pass.Actor,
		"c1_check_execution_id": check, "c2_check_execution_id": verifyC2.ExecutionID,
	}
	if proof.MatchedRequestID != "" {
		evidence["request_id"] = proof.MatchedRequestID
	}
	i.recordScenario(t, name, probe, &final, started, time.Now().UTC(), evidence)
}

func requireWorkspaceEvidence(t *testing.T, view, pin api.ThreadReadResult, kind, execution, staleReason string) api.CandidateCheck {
	t.Helper()
	for _, e := range view.Checks {
		if e.ExecutionID != execution || e.Kind != kind {
			continue
		}
		if e.Current != (staleReason == "") || e.StaleReason != staleReason || e.Status != "passed" ||
			e.RepositoryResourceID != pin.RepositoryResourceID || e.WorkCommit != pin.WorkCommit ||
			e.WorkRevision != pin.WorkRevision || e.TargetRef != pin.TargetRef {
			t.Fatalf("incorrect %s evidence: %+v", kind, e)
		}
		return e
	}
	t.Fatalf("missing %s for %s at revision %d", kind, execution, pin.WorkRevision)
	return api.CandidateCheck{}
}

// The disposable wrapper owns the processes. External installations only
// reconnect the clients; their operator controls process restarts.
func workspaceRestart(ctx context.Context, t *testing.T, reverse bool) {
	t.Helper()
	if pipe := os.Getenv("KODEMA_SMOKE_CHECKPOINT"); pipe != "" {
		phase := "forward"
		if reverse {
			phase = "reverse"
		}
		f, err := os.OpenFile(pipe, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, err = fmt.Fprintln(f, phase)
		if closeErr := f.Close(); err != nil || closeErr != nil {
			t.Fatalf("restart signal: %v %v", err, closeErr)
		}
		_, _, err = smoke.Wait(ctx, 250*time.Millisecond, 3*time.Minute, "component restart", func(context.Context) (bool, error) {
			_, err := os.Stat(filepath.Join(filepath.Dir(pipe), phase+".ready"))
			if os.IsNotExist(err) {
				return false, nil
			}
			return err == nil, err
		}, func(ready bool) bool { return ready })
		if err != nil {
			t.Fatal(err)
		}
	}
}

func workspaceRefusal(t *testing.T, err error, status int, reason string) *api.ContinuityErrorDetails {
	t.Helper()
	var e *harness.APIError
	var public api.Error
	if !errors.As(err, &e) || e.Status != status || json.Unmarshal(e.Raw, &public) != nil || reason != "" && (public.Details == nil || public.Details.Reason != reason) {
		t.Fatalf("expected HTTP %d %s; got %v", status, reason, err)
	}
	return public.Details
}

func (i *live) workspaceClient(t *testing.T, token harness.Secret) *client.HTTPTransport {
	rt, err := harness.NewVerifiedTransport(i.config)
	if err != nil {
		t.Fatal(err)
	}
	return &client.HTTPTransport{BaseURL: i.config.APIURL, RoundTripper: rt, Retry: client.RetryPolicy{MaxAttempts: 3, BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}, Source: staticCredentialSource{token: token, expiry: time.Now().Add(time.Hour)}}
}

func (i *live) compareWorkspace(ctx context.Context, t *testing.T, token harness.Secret, rest api.ThreadReadResult) {
	t.Helper()
	var out bytes.Buffer
	code := cli.Run(ctx, cli.Config{ServerURL: i.config.APIURL, Output: cli.OutputJSON}, []string{"thread", "show", rest.ThreadID}, cli.Ports{Client: i.workspaceClient(t, token), Out: &out, Err: &bytes.Buffer{}})
	var got api.ThreadReadResult
	if code != cli.ExitSuccess || json.Unmarshal(out.Bytes(), &got) != nil || !reflect.DeepEqual(got, rest) {
		t.Fatalf("thread show disagrees with desktop REST projection for revision %d (exit %d)", rest.WorkRevision, code)
	}
	if err := harness.ScanCredentials(out.String(), i.writer.Secrets...); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, "node", "testdata/smoke/read-thread.mjs", i.config.APIURL, rest.ThreadID, i.config.CAPEM, i.config.TLSServerName)
	cmd.Env = []string{}
	cmd.Stdin = bytes.NewReader([]byte(token))
	data, err := cmd.Output()
	var desktop api.ThreadReadResult
	if err != nil || json.Unmarshal(data, &desktop) != nil || !reflect.DeepEqual(got, desktop) {
		t.Fatalf("desktop SDK disagrees with CLI at revision %d (Node 22 and built sdk/ts required): %v", rest.WorkRevision, err)
	}
}

// Each service gets a new private HOME, token file and detached repository.
func (i *live) serviceCheckout(ctx context.Context, t *testing.T, token harness.Secret, url, checkout string) *hostGit {
	g := i.newHostGit(t, harness.PersonaEngineer, "agent")
	g.tokenFile = filepath.Join(g.root, "service")
	g.secrets = append(g.secrets, token)
	if err := os.WriteFile(g.tokenFile, []byte(token), 0600); err != nil {
		t.Fatal(err)
	}
	g.init(ctx, t, g.dir)
	if g.fetch(ctx, t, g.dir, url, checkout) != checkout {
		t.Fatal("service failed to fetch pin")
	}
	g.mustRun(ctx, t, g.dir, "checkout", "--detach", "FETCH_HEAD")
	if g.revParse(ctx, t, g.dir, "HEAD") != checkout {
		t.Fatal("service checkout mismatch")
	}
	return g
}

func (i *live) servicePublish(ctx context.Context, t *testing.T, token harness.Secret, execution, url, summary string) {
	view := i.smokeWaitActionRunning(ctx, t, token, execution, "implement", time.Minute)
	w := view.WorkOrder
	a := actionByName(t, view, "implement")
	g := i.serviceCheckout(ctx, t, token, url, w.CheckoutCommit)
	file, content := "cart-"+w.ThreadID+".sh", `if [ "$#" = 0 ]; then echo empty; else echo items; fi`+"\n"
	if w.WorkRevision == 1 {
		if len(w.Feedback) != 1 || w.Feedback[0].Note != revisionNote {
			t.Fatal("service did not receive review")
		}
		obj, err := client.KVGet(ctx, i.workspaceClient(t, token), i.projectID, w.PlanRef)
		if err != nil || string(obj.Data) != "Test an empty cart" {
			t.Fatal("service could not restore plan")
		}
		content = `test "$(sh ` + file + `)" = empty` + "\n"
		file = "test-" + file
	}
	candidate := pushWorkspace(ctx, t, g, url, view, file, content)
	i.smokeResolve(ctx, t, token, api.ExecutionRequestResolveRequest{ExecutionID: execution, ActionID: a.ActionID, ExpectedActionVersion: a.Version, Decision: "pass", Outputs: map[string]string{"candidate": candidate, "summary": summary}}, i.key("publish-"+execution))
}

func pushWorkspace(ctx context.Context, t *testing.T, g *hostGit, url string, view api.ExecutionInspectResult, file, content string) string {
	w := view.WorkOrder
	a := actionByName(t, view, "implement")
	candidate := g.commit(ctx, t, g.dir, file, content, w.Instruction)
	g.mustRun(ctx, t, g.dir, "push", "-o", fmt.Sprintf("kodema.work=%s:%s:%d", view.ExecutionID, a.ActionID, a.Version), "--force-with-lease="+w.WorkRef+":"+w.WorkCommit, url, candidate+":"+w.WorkRef)
	if err := os.RemoveAll(g.root); err != nil {
		t.Fatal(err)
	}
	return candidate
}

// Lose the service after the managed push, before it can report success.
// Stop the abandoned request, inspect drift and deliberately retain C2.
func (i *live) interruptedPush(ctx context.Context, t *testing.T, bob, service harness.Secret, execution, url string, c2 api.ThreadReadResult) {
	view := i.smokeInspect(ctx, t, service, execution)
	g := i.serviceCheckout(ctx, t, service, url, view.WorkOrder.CheckoutCommit)
	tip := pushWorkspace(ctx, t, g, url, view, "interrupted-"+c2.ThreadID, "unfinished")
	i.smokeCleanupExecution(t, bob, execution)
	cur := i.smokeTaskRead(ctx, t, bob, c2.ThreadID)
	if cur.WorkCommit != c2.WorkCommit || cur.WorkRevision != 2 || cur.WriterExecutionID != "" {
		t.Fatal("abandoned push changed C2")
	}
	_, err := i.invoke(ctx, bob, api.MethodPost, "thread.start", api.ThreadStartRequest{ThreadID: c2.ThreadID, ThreadRunOptions: api.ThreadRunOptions{Intent: "build", Instruction: "Continue"}}, i.key("drift"), &cur.LifecycleVersion)
	d := workspaceRefusal(t, err, 412, "work_ref_mismatch")
	if d.ObservedWorkCommit == nil || *d.ObservedWorkCommit != tip || d.RecordedWorkCommit == nil || *d.RecordedWorkCommit != c2.WorkCommit {
		t.Fatal("incorrect drift evidence")
	}
	req := api.RevisionRepairRequest{ThreadID: c2.ThreadID, RepositoryResourceID: c2.RepositoryResourceID, RepositoryBindingVersion: c2.RepositoryBindingVersion, WorkRef: c2.WorkRef, ExpectedWorkCommit: c2.WorkCommit, ExpectedWorkRevision: 2, ObservedWorkCommit: tip, Reason: "Preserve delivered change and isolate interrupted push"}
	reset := func() api.RevisionRepairResult {
		return decodeResult[api.RevisionRepairResult](t, i.smokeCall(ctx, t, bob, api.MethodPost, api.OperationResetRevision, req, i.key("reset"), &cur.LifecycleVersion))
	}
	repaired := reset()
	if !reflect.DeepEqual(reset(), repaired) || repaired.WorkRef == c2.WorkRef || !repaired.WorkRefUnborn || repaired.WorkCommit != c2.WorkCommit || repaired.WorkRevision != 2 || i.newHostGit(t, harness.PersonaBob, "recovery").lsRemote(ctx, t, url, c2.WorkRef) != tip {
		t.Fatal("reset lost or adopted the interrupted push")
	}
}

func (i *live) exploreWorkspace(ctx context.Context, t *testing.T, bob harness.Secret, c1 api.ThreadReadResult, plan, url string) []api.TurnView {
	agents := map[string]harness.Secret{}
	var mentions []string
	for _, label := range []string{"plan", "inspect"} {
		id := label + "-" + i.runID
		agents[id] = installedServiceToken(ctx, t, i, label, id, []string{"agent"})
		mentions = append(mentions, "service/"+id)
	}
	tr := i.workspaceClient(t, bob)
	result, err := tr.PublishThreadFrame(ctx, client.ThreadPublishOptions{ProjectID: i.projectID, ThreadID: c1.ThreadID, Request: api.ThreadPublishRequest{ID: i.key("explore"), Kind: "chat", Body: "Inspect the cart", Mentions: mentions, Meta: map[string]string{"mode": "plan"}}})
	if err != nil || len(result.Turns) != 2 {
		t.Fatalf("Explore: %v %+v", err, result.Turns)
	}
	var turns []api.TurnView
	var survivor api.TurnClaimResult
	for _, outcome := range result.Turns {
		token := agents[outcome.ServiceID]
		claim, err := client.TurnClaim(ctx, i.workspaceClient(t, token), api.TurnClaimRequest{TurnID: outcome.TurnID, ClaimNonce: i.key(outcome.ServiceID)})
		if err != nil || claim.Turn.PinnedContext == nil || claim.Turn.PinnedContext.CheckoutCommit != c1.WorkCommit {
			t.Fatalf("claim %s: %v", outcome.Status, err)
		}
		g := i.serviceCheckout(ctx, t, token, url, claim.Turn.PinnedContext.CheckoutCommit)
		if err := os.RemoveAll(g.root); err != nil {
			t.Fatal(err)
		}
		turns = append(turns, claim.Turn)
		survivor = claim
	}
	if result, err := client.TurnCancel(ctx, tr, api.TurnCancelRequest{TurnID: turns[0].TurnID, Reason: "Use one plan"}); err != nil || result.Turn.State != "cancelled" {
		t.Fatalf("cancel sibling: %s, %v", result.Turn.State, err)
	}
	s := survivor.Turn
	complete, err := client.TurnComplete(ctx, i.workspaceClient(t, agents[s.ServiceID]), api.TurnCompleteRequest{TurnID: s.TurnID, Attempt: s.Attempt, ClaimToken: survivor.ClaimToken, Body: "Plan ready", PlanRef: plan, ExpectedPlanRevision: &s.PinnedContext.PlanRevision})
	if err != nil || complete.Turn.State != "done" {
		t.Fatalf("remaining Explore: %v", err)
	}
	return turns
}

const serviceBuild = `writes_work_ref: true
settles_thread: false
inputs:
  - {key: checkout, from: thread.checkout_commit, required: true}
actions:
  - name: implement
    request: service/%s
    subject: {mode: implement}
    timeout: 5m
    outputs: [candidate, summary]
    publishes_revision: {commit: candidate, summary: summary}
`

const containerBuild = `writes_work_ref: true
settles_thread: false
inputs:
  - {key: checkout, from: thread.checkout_commit, required: true}
  - {key: instruction, from: thread.instruction, required: true}
  - {key: plan, from: thread.plan_ref}
actions:
  - name: implement
    image: %s
    timeout: 5m
    outputs: [candidate, summary]
    publishes_revision: {commit: candidate, summary: summary}
    commands:
      - |
        test ! -e repo
        kodema step checkout /workspace/repo --coding
        test "$(git -C repo rev-parse HEAD)" = "$(cat /kodema/inputs/checkout)"
        file="cart-$KODEMA_THREAD.sh"
        if test -f /kodema/inputs/plan; then
          kodema kv get "$(cat /kodema/inputs/plan)" --project %s --out /workspace/plan
          test "$(cat plan)" = 'Test an empty cart'
          grep -Fq 'Cover empty carts with a regression test' /kodema/thread/work_order.json
          summary=%s
          echo 'test "$(sh '"$file"')" = empty' > "repo/test-$file"
          (cd repo && sh "test-$file")
          git -C repo add "test-$file"
        else
          summary=%s
          echo 'if [ "$#" = 0 ]; then echo empty; else echo items; fi' > "repo/$file"
          git -C repo add "$file"
        fi
        git -C repo -c user.name=builder -c user.email=builder@example.invalid commit -m "Cart change"
        kodema step push-work /workspace/repo --coding --summary-ref "$summary"
`

const readerStage = `writes_work_ref: false
settles_thread: false
inputs:
  - {key: candidate, from: thread.work_commit, required: true}
  - {key: revision, from: thread.work_revision, required: true}
actions:
  - name: inspect
    image: %s
    %s
    commands:
      - kodema step checkout /workspace/repo --coding
      - test "$(git -C repo rev-parse HEAD)" = "$(cat /kodema/inputs/candidate)"
      - git -C repo fsck --strict --no-dangling
      - test "$(sh repo/cart-$KODEMA_THREAD.sh)" = empty
      - if test "$(cat /kodema/inputs/revision)" = 2; then (cd repo && sh "test-cart-$KODEMA_THREAD.sh"); fi
`

const reviewSubject = `inputs:
  - {key: resource_id, from: thread.repository_resource_id, required: true}
  - {key: target_ref, from: thread.target_ref, required: true}
  - {key: expected_base, from: thread.expected_base, required: true}
  - {key: candidate, from: thread.work_commit, required: true}
actions:
  - name: review
    request: role/reviewer
    timeout: 5m
    subject:
      operation: git.ref.update
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: inputs.candidate}
`

const deliveryPipeline = "writes_work_ref: true\nsettles_thread: true\n" + reviewSubject + `  - name: integrate
    image: %s
    outputs: [commit]
    commands:
      - kodema step checkout /workspace/repo --coding
      - kodema step merge /workspace/repo --coding
`
