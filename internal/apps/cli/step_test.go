package cli_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/apps/cli/userlandfs"
)

type stepKVRecorder struct {
	mu          sync.Mutex
	stored      map[string][]byte
	contentType map[string]string
	failPut     error
	putCalls    int
}

func newStepKVTransport(t *testing.T, rec *stepKVRecorder) *scriptedTransport {
	t.Helper()
	if rec.stored == nil {
		rec.stored = make(map[string][]byte)
	}
	if rec.contentType == nil {
		rec.contentType = make(map[string]string)
	}
	now := time.Date(2026, 11, 21, 12, 0, 0, 0, time.UTC)
	return &scriptedTransport{
		respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "principal.whoami":
				body, _ := json.Marshal(api.PrincipalWhoamiResult{
					PrincipalID: "exec-1",
					Kind:        "workload",
					TenantID:    "tenant-1",
					ProjectID:   "proj-workload",
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			case "kv.put":
				rec.mu.Lock()
				rec.putCalls++
				failErr := rec.failPut
				rec.mu.Unlock()
				if failErr != nil {
					return api.Result{}, failErr
				}
				var req api.KVPutRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					t.Fatalf("unmarshal kv.put: %v", err)
				}
				data, _, err := req.DecodeBytes()
				if err != nil {
					t.Fatalf("DecodeBytes: %v", err)
				}
				sum := sha256.Sum256(data)
				key := api.KVKeyPrefix + hex.EncodeToString(sum[:])
				rec.mu.Lock()
				rec.stored[key] = append([]byte(nil), data...)
				rec.contentType[key] = req.ContentType
				rec.mu.Unlock()
				body, _ := json.Marshal(api.KVPutResult{
					Key:         key,
					ProjectID:   req.ProjectID,
					SizeBytes:   int64(len(data)),
					ContentType: req.ContentType,
					CreatedAt:   now,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			default:
				t.Fatalf("unexpected operation %q", inv.Operation)
				return api.Result{}, nil
			}
		},
	}
}

func stepEnvMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestCodingStepRealGit(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) { testCodingStep(t, format) })
	}
}

func testCodingStep(t *testing.T, format string) {
	base, root, dir, seed := t.TempDir(), t.TempDir(), t.TempDir(), t.TempDir()
	bare := filepath.Join(base, "shop/cart")
	runGitMust(t, "", "init", "--object-format="+format, "--bare", "-b", "main", bare)
	runGitMust(t, bare, "config", "receive.advertisePushOptions", "true")
	hook := filepath.Join(bare, "hooks/pre-receive")
	writeHook := func(script string) {
		t.Helper()
		if err := os.WriteFile(hook, []byte("#!/bin/sh\necho \"$GIT_PUSH_OPTION_0\" >> attempts\n"+script+"\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	writeHook("exit 0")
	runGitMust(t, seed, "init", "--object-format="+format, "-b", "main")
	mustWriteStepFile(t, filepath.Join(seed, "tool"), "#!/bin/sh\nexit 0\n")
	runGitMust(t, seed, "add", "--chmod=+x", "tool")
	commit := func(path, msg string) string {
		t.Helper()
		mustWriteStepFile(t, filepath.Join(path, "code"), msg)
		runGitMust(t, path, "add", "code")
		runGitMust(t, path, "-c", "user.name=Test", "-c", "user.email=t@example.org", "commit", "-m", msg)
		return strings.TrimSpace(runGitMust(t, path, "rev-parse", "HEAD"))
	}
	b0 := commit(seed, "base")
	runGitMust(t, seed, "push", bare, "HEAD:main")
	w := api.ExecutionWorkOrder{Version: 2, ThreadID: "t1", Intent: "build", Title: "cart", Description: "edit", Metadata: map[string]string{}, Repository: "shop/cart", RepositoryResourceID: "git-cart", WorkRef: "refs/heads/work/t1", CodingRevision: &api.CodingRevision{RepositoryBindingVersion: 3, TargetRef: "refs/heads/main", BaseCommit: b0, CheckoutCommit: b0, WorkRefUnborn: true}}
	producer := api.ExecutionAction{ActionID: "a1", Kind: "container", Name: "implement", State: "running", Version: 7, PublishesRevision: &api.RevisionMapping{Commit: "result"}}
	ex := api.ExecutionInspectResult{ExecutionID: "e1", ThreadID: "t1", Version: 2, State: "running", Cleanup: api.ExecutionCleanup{State: "none"}, WorkOrder: &w, Actions: []api.ExecutionAction{producer}}
	staged := 0
	kv := &stepKVRecorder{}
	store := newStepKVTransport(t, kv)
	tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "principal.whoami":
			return api.Result{Body: json.RawMessage(`{"kind":"workload","project_id":"proj"}`)}, nil
		case "execution.inspect":
			body, err := json.Marshal(ex)
			return api.Result{Body: body}, err
		case "execution.action.outputs":
			staged++
			return api.Result{}, &api.Error{Code: api.CodeInvalidInput, Message: "staging refused"}
		case "kv.get":
			return codingKV(t, inv, "summary", "proj")
		case "kv.put":
			return store.Invoke(t.Context(), inv)
		default:
			t.Fatalf("unexpected operation %s", inv.Operation)
			return api.Result{}, nil
		}
	}}
	var deps cli.CommandDeps
	run := func(success bool, op string, flags ...string) {
		t.Helper()
		data, err := json.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		mustWriteStepFile(t, filepath.Join(root, "thread/work_order.json"), string(data))
		deps.Env = stepEnvMap(map[string]string{"KODEMA_GIT_URL": "file://" + base, "KODEMA_ACTION": ex.Actions[ex.CurrentAction].Name, "KODEMA_EXECUTION": ex.ExecutionID, "KODEMA_THREAD": w.ThreadID})
		var stderr bytes.Buffer
		args := append([]string{"step", op, dir, "--root", root, "--coding"}, flags...)
		code := cli.RunWithDeps(t.Context(), cli.Config{}, args, cli.Ports{Files: userlandfs.FileSystem{}, Client: tr, Out: io.Discard, Err: &stderr}, deps)
		if (code == 0) != success || !success && stderr.Len() == 0 {
			t.Fatalf("%v exit %d: %s", args, code, &stderr)
		}
	}
	tip := func() string {
		return strings.TrimSpace(runGitMust(t, bare, "for-each-ref", "--format=%(objectname)", w.WorkRef))
	}
	run(true, "checkout")
	if tip() != "" || strings.TrimSpace(runGitMust(t, dir, "rev-parse", "HEAD")) != b0 {
		t.Fatal("wrong initial checkout")
	}
	run(false, "push-work")
	run(false, "checkout", "--commit", b0)
	run(false, "checkout", "--repo", "other")
	c1 := commit(dir, "one")
	runGitMust(t, bare, "update-ref", w.WorkRef, b0)
	run(false, "push-work")
	if tip() != b0 {
		t.Fatal("concurrent creator overwritten")
	}
	runGitMust(t, bare, "update-ref", "-d", w.WorkRef)
	kv.failPut = errors.New("checkpoint unavailable")
	run(false, "push-work")
	if tip() != "" {
		t.Fatal("pushed without a durable checkpoint")
	}
	kv.failPut = nil
	run(true, "push-work")
	result := filepath.Join(root, "outputs/implement/result")
	if tip() != c1 || mustReadStepFile(t, result) != c1 || !strings.HasSuffix(mustReadStepFile(t, filepath.Join(bare, "attempts")), "kodema.work=e1:a1:7\n") {
		t.Fatal("missing candidate or attempt")
	}
	if len(kv.stored) != 1 {
		t.Fatal("missing immutable attempt")
	}
	for _, data := range kv.stored {
		var proposal struct {
			Attempt   api.WorkAttempt `json:"work_attempt"`
			Old       *string         `json:"old_tip"`
			Candidate string          `json:"candidate"`
			Checkout  string          `json:"checkout_commit"`
			Ref       string          `json:"work_ref"`
		}
		if json.Unmarshal(data, &proposal) != nil || proposal.Attempt.ExpectedActionVersion != 7 || proposal.Old == nil || *proposal.Old != "" || proposal.Candidate != c1 || proposal.Ref != w.WorkRef || proposal.Checkout != b0 {
			t.Fatalf("incorrect checkpoint: %s", data)
		}
	}
	run(false, "push-work") // already up to date is not evidence
	if w.WorkRevision != 0 {
		t.Fatal("output is not settlement")
	}
	// Fixture settlement: only the next execution has the new admission.
	now := time.Now().UTC()
	w.WorkRevision, w.WorkCommit, w.CheckoutCommit, w.WorkRefUnborn = 1, c1, c1, false
	w.WorkOrigin, w.WorkAt, w.WorkActor, w.WorkExecutionID, w.WorkActionName = "producer", &now, &api.Actor{Kind: "execution", ID: "e1"}, "e1", "implement"
	ex.ExecutionID = "e2"
	ex.Actions[0].ActionID = "a2"
	commit(seed, "moved")
	runGitMust(t, seed, "push", bare, "HEAD:main")
	dir, root = t.TempDir(), t.TempDir()
	run(true, "checkout")
	run(true, "push-work") // unchanged populated ref
	if mustReadStepFile(t, filepath.Join(dir, "code")) != "one" {
		t.Fatal("followed moved target")
	}
	runGitMust(t, dir, "remote", "set-url", "origin", bare)
	run(false, "checkout")
	runGitMust(t, dir, "remote", "set-url", "origin", "file://"+bare)
	runGitMust(t, dir, "config", "core.fileMode", "false")
	if err := os.Chmod(filepath.Join(dir, "tool"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := runGitMust(t, dir, "status", "--porcelain"); got != "" {
		t.Fatalf("expected ordinary status to hide mode change, got %q", got)
	}
	run(false, "checkout")
	if err := os.Chmod(filepath.Join(dir, "tool"), 0o755); err != nil {
		t.Fatal(err)
	}
	run(true, "checkout")
	mustWriteStepFile(t, filepath.Join(dir, "code"), "dirty")
	run(false, "checkout")
	runGitMust(t, dir, "update-index", "--assume-unchanged", "code")
	run(false, "checkout")
	runGitMust(t, dir, "update-index", "--no-assume-unchanged", "code")
	runGitMust(t, dir, "checkout", "-f", "--detach", b0)
	run(false, "checkout")
	run(false, "push-work")
	runGitMust(t, dir, "checkout", "--detach", c1)
	mid := commit(dir, "intervening")
	runGitMust(t, dir, "push", "origin", "HEAD:refs/heads/other")
	c2 := commit(dir, "two")
	for _, other := range []string{mid, b0, ""} {
		if other == "" {
			runGitMust(t, bare, "update-ref", "-d", w.WorkRef)
		} else {
			runGitMust(t, bare, "update-ref", w.WorkRef, other)
		}
		run(false, "push-work")
		if tip() != other {
			t.Fatal("refreshed lease")
		}
	}
	runGitMust(t, bare, "update-ref", w.WorkRef, c1)
	writeHook("exit 1")
	run(false, "push-work")
	if tip() != c1 {
		t.Fatal("denied push moved ref")
	}
	writeHook("exit 0")
	// Simulate the transport losing the response after native CAS. Count
	// actual invocations, not hook calls (a second push may be up to date).
	pushCalls := 0
	deps.GitRun = func(ctx context.Context, path string, args []string) (string, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = path
		out, err := cmd.Output()
		for _, arg := range args {
			if arg == "push" {
				pushCalls++
				return "", io.ErrUnexpectedEOF
			}
		}
		return string(out), err
	}
	root = t.TempDir()
	run(false, "push-work")
	deps.GitRun = nil
	if pushCalls != 1 || tip() != c2 || w.WorkCommit != c1 {
		t.Fatal("lost response must leave divergent Git state with no retry")
	}
	if _, err := os.Stat(filepath.Join(root, "outputs/implement/result")); !os.IsNotExist(err) {
		t.Fatal("ambiguous push emitted a result")
	}
	// Independent fixture: successful receive, refused output staging.
	runGitMust(t, bare, "update-ref", w.WorkRef, c1)
	ex.Actions[0].PublishesRevision.Summary = "summary_key"
	summary := fmt.Sprintf("%s%x", api.KVKeyPrefix, sha256.Sum256([]byte("summary")))
	run(true, "push-work", "--summary-ref", summary)
	if tip() != c2 {
		t.Fatal("wrong candidate")
	}
	outputDir := filepath.Join(root, "outputs/implement")
	if mustReadStepFile(t, filepath.Join(outputDir, "summary_key")) != summary {
		t.Fatal("summary not mapped")
	}
	code := cli.RunWithDeps(t.Context(), cli.Config{ServerURL: "https://kodema.test"}, []string{"output", "push", "--dir", outputDir}, cli.Ports{Files: userlandfs.FileSystem{}, Client: tr}, deps)
	if code != cli.ExitFailure || staged != 1 || tip() != c2 || w.WorkCommit != c1 {
		t.Fatal("failed staging did not preserve drift")
	}
	// Independent successful settlement supplies the mounted output across a wait.
	ex.Actions[0].State = "succeeded"
	ex.Actions[0].Outputs = map[string]string{"result": c2, "summary_key": summary}
	ex.Actions = append(ex.Actions, api.ExecutionAction{ActionID: "wait", Index: 1, Kind: "request", Name: "wait", State: "succeeded", Version: 2, Assignment: "role/reviewer"}, api.ExecutionAction{ActionID: "a3", Index: 2, Kind: "container", Name: "test", State: "running", Version: 1, ChecksRevision: &api.RevisionCheck{From: "implement.outputs.result"}})
	ex.CurrentAction = 2
	run(false, "checkout")
	run(false, "checkout", "--from", "test")
	run(true, "checkout", "--from", "implement")
	dir = t.TempDir()
	run(true, "checkout", "--from", "implement")
	if mustReadStepFile(t, filepath.Join(dir, "code")) != "two" {
		t.Fatal("tested original revision")
	}
	for _, bad := range []string{"", c2[:12], strings.Repeat("0", len(c2))} {
		ex.Actions[0].Outputs = map[string]string{"branch": w.WorkRef, "result": bad}
		mustWriteStepFile(t, filepath.Join(root, "outputs/implement/result"), bad)
		run(false, "checkout", "--from", "implement")
	}
	ex.Actions[0].Outputs = map[string]string{"result": c2}
	mustWriteStepFile(t, filepath.Join(root, "outputs/implement/result"), c2)
	runGitMust(t, bare, "update-ref", w.WorkRef, c1)
	runGitMust(t, bare, "reflog", "expire", "--expire=now", "--all")
	runGitMust(t, bare, "gc", "--prune=now")
	run(false, "checkout", "--from", "implement")
	// A human reset rotates the ref but does not replace the published pin.
	ex.Actions, ex.CurrentAction = []api.ExecutionAction{producer}, 0
	ex.ExecutionID = "e3"
	w.WorkRef, w.WorkRefUnborn = "refs/heads/work/recovery."+strings.Repeat("a", 32), true
	dir, root = t.TempDir(), t.TempDir()
	run(true, "checkout")
	run(false, "push-work")
	next := commit(dir, "rotated")
	run(true, "push-work")
	if tip() != next {
		t.Fatal("rotated ref must be created with an absence lease")
	}
	w.WorkRefUnborn = false
	w.WorkCommit, w.CheckoutCommit, w.WorkRevision = next, next, 2
	w.Intent, w.ExpectedBase = api.IntentDelivery, b0
	ex.InputBindings = map[string]string{"candidate": "thread.work_commit", "target_tip": "thread.expected_base"}
	ex.Inputs = map[string]string{"candidate": next, "target_tip": b0}
	ex.Actions[0].PublishesRevision = nil
	run(false, "merge", "--target-ref", "other")
	run(false, "merge") // moved target
	mustWriteStepFile(t, filepath.Join(root, "inputs/decision_id"), "dec-untrusted")
	for _, tc := range []struct {
		name, input, option string
		flags               []string
		refuse              bool
	}{
		{name: "absent"},
		{name: "admitted", input: "dec-cross-1", option: "kodema.decision_id=dec-cross-1"},
		{name: "explicit", input: "dec-cross-1", flags: []string{"--decision-id", "dec-flag"}, option: "kodema.decision_id=dec-flag"},
		{name: "invalid input", input: "bad=id", refuse: true},
		{name: "empty input", refuse: true},
		{name: "invalid flag", input: "dec-cross-1", flags: []string{"--decision-id", "bad=id"}, refuse: true},
		{name: "empty flag", input: "dec-cross-1", flags: []string{"--decision-id", ""}, refuse: true},
	} {
		t.Run("delivery "+tc.name, func(t *testing.T) {
			runGitMust(t, bare, "update-ref", w.TargetRef, b0)
			delete(ex.Inputs, "decision_id")
			if tc.name != "absent" {
				ex.Inputs["decision_id"] = tc.input
			}
			log := filepath.Join(bare, "attempts")
			before := mustReadStepFile(t, log)
			run(!tc.refuse, "merge", tc.flags...)
			wantTip, wantLog := b0, before
			if !tc.refuse {
				wantTip, wantLog = next, before+tc.option+"\n"
			}
			if got := strings.TrimSpace(runGitMust(t, bare, "rev-parse", w.TargetRef)); got != wantTip {
				t.Fatalf("target %s, want %s", got, wantTip)
			}
			if got := mustReadStepFile(t, log); got != wantLog {
				t.Fatalf("receive log %q, want %q", got, wantLog)
			}
		})
	}
}

func codingKV(t *testing.T, inv api.Invocation, text, project string) (api.Result, error) {
	t.Helper()
	var req api.KVGetRequest
	if err := json.Unmarshal(inv.Request.Input, &req); err != nil || req.ProjectID != "proj" {
		t.Fatalf("unexpected KV scope %v: %v", req, err)
	}
	body, err := json.Marshal(api.KVGetResult{Key: req.Key, ProjectID: project, CreatedBy: "bob", CreatedAt: time.Now().UTC(), ContentType: "text/plain", SizeBytes: int64(len(text)), DataBase64: base64.StdEncoding.EncodeToString([]byte(text))})
	return api.Result{Body: body}, err
}

type codingMount struct {
	userlandfs.FileSystem
	order []byte
}

func (m codingMount) ReadRegularFile(name string, limit int64) ([]byte, error) {
	if name != "/kodema/thread/work_order.json" || int64(len(m.order)) > limit {
		return nil, errors.New("unexpected mount read")
	}
	return m.order, nil
}

func TestCodingHarnessContext(t *testing.T) {
	var w api.ExecutionWorkOrder
	if err := json.Unmarshal([]byte(mustReadStepFile(t, "../../../docs/specs/fixtures/thread-continuity/work-order.json")), &w); err != nil {
		t.Fatal(err)
	}
	dir, base := t.TempDir(), t.TempDir()
	runGitMust(t, dir, "init")
	runGitMust(t, dir, "remote", "add", "origin", base+"/"+w.Repository)
	runGitMust(t, dir, "-c", "user.name=Test", "-c", "user.email=t@example.org", "commit", "--allow-empty", "-m", "fixture")
	runGitMust(t, dir, "checkout", "--detach")
	t.Chdir(dir)
	oid := strings.TrimSpace(runGitMust(t, dir, "rev-parse", "HEAD"))
	w.WorkCommit, w.CheckoutCommit, w.Feedback[0].WorkCommit = oid, oid, oid
	w.Metadata["secret"] = "not-for-context"
	w.References = append(w.References, "https://example.org/inert", w.References[0])
	ex := api.ExecutionInspectResult{ExecutionID: "e2", ThreadID: w.ThreadID, State: "running", Version: 3, Cleanup: api.ExecutionCleanup{State: "none"}, WorkOrder: &w, Actions: []api.ExecutionAction{
		{ActionID: "a2", Name: "implement", Kind: "container", State: "running", Version: 1, PublishesRevision: &api.RevisionMapping{Commit: "result"}},
	}}
	deps := cli.CommandDeps{Env: stepEnvMap(map[string]string{"KODEMA_THREAD": w.ThreadID, "KODEMA_ACTION": "implement", "KODEMA_EXECUTION": "e2", "KODEMA_PROJECT": "wrong", "KODEMA_GIT_URL": base})}
	payloads := map[string]string{w.PlanRef: "plan", w.SummaryRef: "summary", w.References[0]: "intent", w.References[1]: "question"}
	report := w.Feedback[0].References[0]
	payloads[report] = "report"
	mode := ""
	tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
		switch inv.Operation {
		case "principal.whoami":
			return api.Result{Body: json.RawMessage(`{"kind":"workload","project_id":"proj"}`)}, nil
		case "execution.inspect":
			body, err := json.Marshal(ex)
			return api.Result{Body: body}, err
		case "kv.get":
			var req api.KVGetRequest
			if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
				t.Fatal(err)
			}
			text, ok := payloads[req.Key]
			if !ok {
				t.Fatalf("unexpected fetch: %s", req.Key)
			}
			project := "proj"
			if req.Key == report && mode == "wrong-report" {
				text = "unrelated review"
			}
			if req.Key == w.SummaryRef {
				switch mode {
				case "missing":
					return api.Result{}, errors.New("missing summary")
				case "digest":
					text = "wrong object"
				case "scope":
					project = "other"
				}
			}
			return codingKV(t, inv, text, project)
		default:
			t.Fatalf("unexpected operation %s", inv.Operation)
			return api.Result{}, nil
		}
	}}
	run := func() string {
		t.Helper()
		raw, err := json.Marshal(w)
		if err != nil {
			t.Fatal(err)
		}
		if mode == "mismatch" {
			raw = bytes.ReplaceAll(raw, []byte("shop/cart"), []byte("shop/other"))
		}
		var out, stderr bytes.Buffer
		ports := cli.Ports{Files: codingMount{order: raw}, Client: tr, Out: &out, Err: &stderr}
		args := []string{"harness", "exec", "--coding", "--", "sh", "-ec", `echo "$KODEMA_CODING_CONTEXT"; cat "$KODEMA_CODING_CONTEXT"`}
		code := cli.RunWithDeps(t.Context(), cli.Config{ServerURL: "https://kodema.test"}, args, ports, deps)
		if mode != "" {
			if code == 0 || out.Len() > 0 {
				t.Fatalf("harness ran with %s", mode)
			}
			return ""
		}
		if code != 0 {
			t.Fatalf("harness failed: %s", &stderr)
		}
		path, data, ok := strings.Cut(out.String(), "\n")
		if _, err := os.Stat(path); !ok || !os.IsNotExist(err) {
			t.Fatal("context file leaked")
		}
		return data
	}
	first := run()
	if first != run() || strings.Contains(first, "not-for-context") || !strings.Contains(first, `"feedback_data"`) || !strings.Contains(first, `"handoff_answer":"Use the public API."`) || !strings.Contains(first, `"instruction":"Add the regression test`) || strings.Count(first, `"text":"intent"`) != 2 || !strings.Contains(first, `"text":"plan"`) || !strings.Contains(first, `"text":"summary"`) || !strings.Contains(first, "https://example.org/inert") {
		t.Fatalf("wrong coding context: %s", first)
	}
	if !strings.Contains(first, `"role":"review_report","ref":"`+report+`","text":"report"`) {
		t.Fatal("container did not restore the admitted review report")
	}
	for _, mode = range []string{"missing", "digest", "scope", "mismatch", "wrong-report"} {
		run()
	}
}

func TestStepHelpTopics(t *testing.T) {
	cases := [][]string{
		{"help", "step"},
		{"step", "--help"},
		{"step", "in", "--help"},
		{"step", "out", "--help"},
		{"step", "checkout", "--help"},
		{"step", "capture", "--help"},
		{"step", "push-work", "--help"},
		{"step", "merge", "--help"},
		{"help", "step", "push-work"},
		{"help", "step", "capture"},
	}
	for _, args := range cases {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			ports, out, errOut := testPorts(nil)
			code := cli.Run(context.Background(), cli.Config{}, args, ports)
			if code != cli.ExitSuccess {
				t.Fatalf("%v exit=%d stderr=%q", args, code, errOut.String())
			}
			if !strings.Contains(out.String(), "Usage:") {
				t.Fatalf("%v help output missing Usage:\n%s", args, out.String())
			}
		})
	}
}

func TestStepInReadsInputsOutputsDefaultsAndStripsOneNewline(t *testing.T) {
	root := t.TempDir()
	mustWriteStepFile(t, filepath.Join(root, "inputs", "repository"), "shop/web\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "crlf"), "hello\r\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "multi_nl"), "line1\n\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "no_nl"), "exact")
	mustWriteStepFile(t, filepath.Join(root, "outputs", "code", "commit"), "abcdef123456\n")
	mustWriteStepFile(t, filepath.Join(root, "outputs", "ai-review", "decision_id"), "dec-99\r\n")

	runIn := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, append([]string{"step", "in"}, args...), ports, cli.CommandDeps{})
		return code, out.String(), errOut.String()
	}

	// Plain input key (positional before flags).
	if code, out, errOut := runIn("repository", "--root", root); code != cli.ExitSuccess || out != "shop/web" {
		t.Fatalf("repository: code=%d out=%q err=%q", code, out, errOut)
	}
	// Flags before positional.
	if code, out, errOut := runIn("--root", root, "crlf"); code != cli.ExitSuccess || out != "hello" {
		t.Fatalf("crlf: code=%d out=%q err=%q", code, out, errOut)
	}
	// Strips at most one trailing newline.
	if code, out, errOut := runIn("multi_nl", "--root", root); code != cli.ExitSuccess || out != "line1\n" {
		t.Fatalf("multi_nl: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runIn("no_nl", "--root", root); code != cli.ExitSuccess || out != "exact" {
		t.Fatalf("no_nl: code=%d out=%q err=%q", code, out, errOut)
	}
	// action.key form.
	if code, out, errOut := runIn("code.commit", "--root", root); code != cli.ExitSuccess || out != "abcdef123456" {
		t.Fatalf("code.commit: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runIn("ai-review.decision_id", "--root", root); code != cli.ExitSuccess || out != "dec-99" {
		t.Fatalf("ai-review.decision_id: code=%d out=%q err=%q", code, out, errOut)
	}
	// Missing key with --default (non-empty and empty string).
	if code, out, errOut := runIn("missing_key", "--default", "fallback", "--root", root); code != cli.ExitSuccess || out != "fallback" {
		t.Fatalf("missing default: code=%d out=%q err=%q", code, out, errOut)
	}
	if code, out, errOut := runIn("ai-review.missing", "--default", "", "--root", root); code != cli.ExitSuccess || out != "" {
		t.Fatalf("empty default: code=%d out=%q err=%q", code, out, errOut)
	}
	// --default with value "--help" should not trigger help.
	if code, out, errOut := runIn("missing_key", "--default", "--help", "--root", root); code != cli.ExitSuccess || out != "--help" {
		t.Fatalf("default --help: code=%d out=%q err=%q", code, out, errOut)
	}
	// Existing file ignores --default.
	if code, out, errOut := runIn("repository", "--default", "ignored", "--root", root); code != cli.ExitSuccess || out != "shop/web" {
		t.Fatalf("existing ignores default: code=%d out=%q err=%q", code, out, errOut)
	}
	// Missing key without --default returns non-zero error.
	if code, _, errOut := runIn("missing_key", "--root", root); code == cli.ExitSuccess || errOut == "" {
		t.Fatalf("missing without default should fail: code=%d err=%q", code, errOut)
	}
}

func TestStepInAndOutRejectPathTraversalAndInvalidIdentifiers(t *testing.T) {
	root := t.TempDir()
	badInKeys := []string{
		"",
		".",
		"..",
		"../etc/passwd",
		"a/b",
		`a\b`,
		"a.b.c",
		"..foo",
		"act..key",
		"UPPER",
		"act.UPPER",
		"-leading",
		"act.-leading",
		"foo\x00bar",
		"foo\nbar",
	}
	for _, key := range badInKeys {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"step", "in", key, "--root", root}, ports, cli.CommandDeps{})
		if code != cli.ExitUsage {
			t.Fatalf("step in %q: exit=%d want %d (err=%q)", key, code, cli.ExitUsage, errOut.String())
		}
	}

	badActions := []string{"", "..", "../escape", "a/b", `a\b`, "UPPER", "-bad", "bad--name", "bad\x00"}
	for _, action := range badActions {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"step", "out", "summary", "ok", "--root", root}, ports, cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": action}),
		})
		if code != cli.ExitUsage {
			t.Fatalf("step out with KODEMA_ACTION=%q: exit=%d want %d (err=%q)", action, code, cli.ExitUsage, errOut.String())
		}
	}

	badOutKeys := []string{"", ".", "..", "../escape", "a/b", `a\b`, "a.b", "UPPER", "-k", "k\x00"}
	for _, key := range badOutKeys {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"step", "out", key, "ok", "--root", root}, ports, cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "build"}),
		})
		if code != cli.ExitUsage {
			t.Fatalf("step out key=%q: exit=%d want %d (err=%q)", key, code, cli.ExitUsage, errOut.String())
		}
	}
}

func TestStepOutLiteralFileStdinKVAndMutualExclusion(t *testing.T) {
	root := t.TempDir()
	rec := &stepKVRecorder{}
	transport := newStepKVTransport(t, rec)
	cfg := testConfig()
	cfg.Project = ""
	deps := cli.CommandDeps{
		Env: stepEnvMap(map[string]string{
			"KODEMA_ACTION":    "implement",
			"KODEMA_EXECUTION": "exec-1",
		}),
	}

	// 1. Literal value (positional before flags) and 0755 parent directory.
	var out, errOut bytes.Buffer
	ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
	code := cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "summary", "done", "--root", root}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out literal exit=%d err=%q", code, errOut.String())
	}
	dirInfo, err := os.Stat(filepath.Join(root, "outputs", "implement"))
	if err != nil {
		t.Fatalf("stat output dir: %v", err)
	}
	if dirInfo.Mode().Perm() != 0o755 {
		t.Fatalf("output dir mode = %04o; want 0755", dirInfo.Mode().Perm())
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "summary")); got != "done" {
		t.Fatalf("summary = %q; want done", got)
	}

	// 2. --from-file.
	srcFile := filepath.Join(t.TempDir(), "notes.txt")
	mustWriteStepFile(t, srcFile, "from file body\n")
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "notes", "--from-file", srcFile, "--root", root}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out --from-file exit=%d err=%q", code, errOut.String())
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "notes")); got != "from file body\n" {
		t.Fatalf("notes = %q", got)
	}

	// 3. --stdin.
	ports.In = bytes.NewBufferString("piped value")
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "--root", root, "--stdin", "piped"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out --stdin exit=%d err=%q", code, errOut.String())
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "piped")); got != "piped value" {
		t.Fatalf("piped = %q", got)
	}

	// 4. --kv with default content-type (text/plain; charset=utf-8).
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "report_key", "big report", "--kv", "--root", root}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out --kv exit=%d err=%q", code, errOut.String())
	}
	kvKey := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "report_key"))
	if !api.ValidKVKey(kvKey) {
		t.Fatalf("report_key = %q; want valid kv key", kvKey)
	}
	if string(rec.stored[kvKey]) != "big report" {
		t.Fatalf("stored KV bytes = %q; want %q", string(rec.stored[kvKey]), "big report")
	}
	if rec.contentType[kvKey] != "text/plain; charset=utf-8" {
		t.Fatalf("content-type = %q; want text/plain; charset=utf-8", rec.contentType[kvKey])
	}

	// 5. --kv with explicit --content-type and --from-file.
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "md_key", "--from-file", srcFile, "--kv", "--content-type", "text/markdown", "--root", root}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out --kv --content-type exit=%d err=%q", code, errOut.String())
	}
	mdKey := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "md_key"))
	if rec.contentType[mdKey] != "text/markdown" {
		t.Fatalf("content-type = %q; want text/markdown", rec.contentType[mdKey])
	}

	// 6. Leading-dash literal value after "--".
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "--root", root, "dash_val", "--", "-value"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("step out key -- -value exit=%d err=%q", code, errOut.String())
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "dash_val")); got != "-value" {
		t.Fatalf("dash_val = %q; want -value", got)
	}

	// 7. --from-file --kv rejects oversized files and non-regular files (directories/symlinks) without invoking KV.
	rec.mu.Lock()
	putsBefore := rec.putCalls
	rec.mu.Unlock()

	oversizedPath := filepath.Join(t.TempDir(), "oversized.bin")
	if err := os.WriteFile(oversizedPath, make([]byte, api.MaxKVValueBytes+10), 0o644); err != nil {
		t.Fatalf("write oversized file: %v", err)
	}
	errOut.Reset()
	if c := cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "too_big", "--from-file", oversizedPath, "--kv", "--root", root}, ports, deps); c != cli.ExitFailure {
		t.Fatalf("oversized --from-file --kv exit=%d want %d (err=%q)", c, cli.ExitFailure, errOut.String())
	}
	if !strings.Contains(errOut.String(), "exceeds maximum allowed size") {
		t.Fatalf("oversized error = %q; want size limit error", errOut.String())
	}

	dirPath := t.TempDir()
	errOut.Reset()
	if c := cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "dir_file", "--from-file", dirPath, "--kv", "--root", root}, ports, deps); c != cli.ExitFailure {
		t.Fatalf("directory --from-file --kv exit=%d want %d (err=%q)", c, cli.ExitFailure, errOut.String())
	}

	linkPath := filepath.Join(t.TempDir(), "link.txt")
	if err := os.Symlink(srcFile, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	errOut.Reset()
	if c := cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "link_file", "--from-file", linkPath, "--kv", "--root", root}, ports, deps); c != cli.ExitFailure {
		t.Fatalf("symlink --from-file --kv exit=%d want %d (err=%q)", c, cli.ExitFailure, errOut.String())
	}

	// Control runes in --from-file are rejected with ExitUsage.
	errOut.Reset()
	if c := cli.RunWithDeps(context.Background(), cfg, []string{"step", "out", "ctrl_file", "--from-file", "bad\npath", "--root", root}, ports, deps); c != cli.ExitUsage {
		t.Fatalf("control-rune --from-file exit=%d want %d (err=%q)", c, cli.ExitUsage, errOut.String())
	}

	rec.mu.Lock()
	putsAfter := rec.putCalls
	rec.mu.Unlock()
	if putsAfter != putsBefore {
		t.Fatalf("kv.put calls changed from %d to %d on rejected --from-file --kv", putsBefore, putsAfter)
	}

	// 8. Mutual exclusion & missing source errors.
	badCases := [][]string{
		{"step", "out", "k", "--root", root},
		{"step", "out", "k", "lit", "--from-file", srcFile, "--root", root},
		{"step", "out", "k", "lit", "--stdin", "--root", root},
		{"step", "out", "k", "--from-file", srcFile, "--stdin", "--root", root},
	}
	for _, args := range badCases {
		errOut.Reset()
		if c := cli.RunWithDeps(context.Background(), cfg, args, ports, deps); c != cli.ExitUsage {
			t.Fatalf("%v exit=%d want %d (err=%q)", args, c, cli.ExitUsage, errOut.String())
		}
	}
}

func TestStepCaptureFailsFastBeforeRunningChild(t *testing.T) {
	root := t.TempDir()
	rec := &stepKVRecorder{}
	transport := newStepKVTransport(t, rec)
	cfg := testConfig()

	childRan := false
	deps := cli.CommandDeps{
		StepExec: func(context.Context, string, []string, io.Reader, io.Writer, io.Writer) (int, error) {
			childRan = true
			return 0, nil
		},
	}

	// Missing KODEMA_ACTION.
	var out, errOut bytes.Buffer
	ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
	code := cli.RunWithDeps(context.Background(), cfg, []string{"step", "capture", "test_log", "--root", root, "--", "echo", "hi"}, ports, deps)
	if code != cli.ExitUsage || childRan {
		t.Fatalf("missing KODEMA_ACTION: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}

	// Invalid output key.
	deps.Env = stepEnvMap(map[string]string{"KODEMA_ACTION": "test", "KODEMA_EXECUTION": "exec-1"})
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "capture", "../bad", "--root", root, "--", "echo", "hi"}, ports, deps)
	if code != cli.ExitUsage || childRan {
		t.Fatalf("invalid key: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}

	// --max-bytes <= 0.
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "capture", "test_log", "--max-bytes", "0", "--root", root, "--", "echo", "hi"}, ports, deps)
	if code != cli.ExitUsage || childRan {
		t.Fatalf("zero max-bytes: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "capture", "test_log", "--max-bytes", "-5", "--root", root, "--", "echo", "hi"}, ports, deps)
	if code != cli.ExitUsage || childRan {
		t.Fatalf("negative max-bytes: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}

	// Control rune in --workdir fails fast.
	code = cli.RunWithDeps(context.Background(), cfg, []string{"step", "capture", "test_log", "--workdir", "bad\ndir", "--root", root, "--", "echo", "hi"}, ports, deps)
	if code != cli.ExitUsage || childRan {
		t.Fatalf("control-rune workdir: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}

	// Missing project and KODEMA_EXECUTION fails fast before running child.
	noProjCfg := cfg
	noProjCfg.Project = ""
	noProjDeps := deps
	noProjDeps.Env = stepEnvMap(map[string]string{"KODEMA_ACTION": "test"})
	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), noProjCfg, []string{"step", "capture", "test_log", "--root", root, "--", "echo", "hi"}, ports, noProjDeps)
	if code != cli.ExitFailure || childRan {
		t.Fatalf("missing project/execution: code=%d childRan=%v err=%q", code, childRan, errOut.String())
	}
	if !strings.Contains(errOut.String(), "KODEMA_EXECUTION") {
		t.Fatalf("missing project error = %q; want project/KODEMA_EXECUTION hint", errOut.String())
	}
}

func TestStepCaptureTeeBoundedTruncationAndExactExitCodePreservation(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig()
	cfg.Project = ""

	t.Run("tees stdout and stderr, passes child flags untouched, truncates cleanly", func(t *testing.T) {
		rec := &stepKVRecorder{}
		transport := newStepKVTransport(t, rec)
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}

		var gotDir string
		var gotArgs []string
		deps := cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "verify", "KODEMA_EXECUTION": "exec-1"}),
			StepExec: func(_ context.Context, dir string, argv []string, _ io.Reader, stdout, stderr io.Writer) (int, error) {
				gotDir = dir
				gotArgs = append([]string(nil), argv...)
				// Write concurrently from stdout and stderr to exercise race safety.
				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.WriteString(stdout, "STDOUT-0123456789-EXTRA-STREAMED\n")
				}()
				go func() {
					defer wg.Done()
					_, _ = io.WriteString(stderr, "STDERR-ABCDEFGHIJ-EXTRA-STREAMED\n")
				}()
				wg.Wait()
				return 0, nil
			},
		}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"step", "capture", "test_log",
			"--workdir", "/work/repo",
			"--max-bytes", "20",
			"--content-type", "text/plain",
			"--root", root,
			"--", "go", "test", "-race", "-v", "--help", "./...",
		}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("capture exit=%d err=%q", code, errOut.String())
		}
		if gotDir != "/work/repo" {
			t.Fatalf("workdir = %q; want /work/repo", gotDir)
		}
		wantArgs := []string{"go", "test", "-race", "-v", "--help", "./..."}
		if strings.Join(gotArgs, "|") != strings.Join(wantArgs, "|") {
			t.Fatalf("child args = %v; want %v", gotArgs, wantArgs)
		}
		// Full live output must still be streamed to ports.Out and ports.Err despite --max-bytes 20.
		if out.String() != "STDOUT-0123456789-EXTRA-STREAMED\n" {
			t.Fatalf("stdout = %q", out.String())
		}
		if errOut.String() != "STDERR-ABCDEFGHIJ-EXTRA-STREAMED\n" {
			t.Fatalf("stderr = %q", errOut.String())
		}
		kvKey := mustReadStepFile(t, filepath.Join(root, "outputs", "verify", "test_log"))
		if !api.ValidKVKey(kvKey) {
			t.Fatalf("invalid kv key %q", kvKey)
		}
		captured := string(rec.stored[kvKey])
		wantNotice := "\n[kodema step capture: output truncated after 20 bytes]\n"
		if !strings.HasSuffix(captured, wantNotice) {
			t.Fatalf("captured = %q; want truncation suffix %q", captured, wantNotice)
		}
		if len(captured)-len(wantNotice) != 20 {
			t.Fatalf("stored prefix len = %d; want 20", len(captured)-len(wantNotice))
		}
		if rec.contentType[kvKey] != "text/plain" {
			t.Fatalf("content-type = %q; want text/plain", rec.contentType[kvKey])
		}
	})

	t.Run("real exec preserves non-zero exit code 42 and still uploads KV + writes output", func(t *testing.T) {
		rec := &stepKVRecorder{}
		transport := newStepKVTransport(t, rec)
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
		workDir := t.TempDir()
		deps := cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "test", "KODEMA_EXECUTION": "exec-1"}),
		}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"step", "capture", "fail_log",
			"--workdir", workDir,
			"--root", root,
			"--", "sh", "-c", "pwd; echo 'failing out'; echo 'failing err' >&2; exit 42",
		}, ports, deps)
		if code != 42 {
			t.Fatalf("exit code = %d; want 42 (stderr=%q)", code, errOut.String())
		}
		if !strings.Contains(out.String(), "failing out") || !strings.Contains(out.String(), workDir) {
			t.Fatalf("stdout = %q; want pwd and failing out", out.String())
		}
		if !strings.Contains(errOut.String(), "failing err") {
			t.Fatalf("stderr = %q; want failing err", errOut.String())
		}
		kvKey := mustReadStepFile(t, filepath.Join(root, "outputs", "test", "fail_log"))
		if !api.ValidKVKey(kvKey) {
			t.Fatalf("fail_log = %q; want valid KV key", kvKey)
		}
		captured := string(rec.stored[kvKey])
		if !strings.Contains(captured, "failing out") || !strings.Contains(captured, "failing err") {
			t.Fatalf("captured KV = %q; want both stdout and stderr", captured)
		}
		if rec.contentType[kvKey] != "text/plain; charset=utf-8" {
			t.Fatalf("content-type = %q; want text/plain; charset=utf-8", rec.contentType[kvKey])
		}
	})

	t.Run("child failure plus KV upload failure logs warning and preserves child exit code 7", func(t *testing.T) {
		rec := &stepKVRecorder{failPut: errors.New("kv service unavailable")}
		transport := newStepKVTransport(t, rec)
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
		deps := cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "test", "KODEMA_EXECUTION": "exec-1"}),
			StepExec: func(_ context.Context, _ string, _ []string, _ io.Reader, stdout, _ io.Writer) (int, error) {
				_, _ = io.WriteString(stdout, "boom\n")
				return 7, nil
			},
		}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"step", "capture", "broken_log", "--root", root, "--", "false",
		}, ports, deps)
		if code != 7 {
			t.Fatalf("exit code = %d; want 7", code)
		}
		if !strings.Contains(errOut.String(), "kv service unavailable") {
			t.Fatalf("stderr = %q; want KV upload failure warning", errOut.String())
		}
	})

	t.Run("child success plus KV upload failure returns failure", func(t *testing.T) {
		rec := &stepKVRecorder{failPut: errors.New("kv down")}
		transport := newStepKVTransport(t, rec)
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
		deps := cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "test", "KODEMA_EXECUTION": "exec-1"}),
			StepExec: func(_ context.Context, _ string, _ []string, _ io.Reader, stdout, _ io.Writer) (int, error) {
				_, _ = io.WriteString(stdout, "all good\n")
				return 0, nil
			},
		}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"step", "capture", "ok_log", "--root", root, "--", "true",
		}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit code = %d; want %d", code, cli.ExitFailure)
		}
	})

	t.Run("non-existent binary returns failure", func(t *testing.T) {
		rec := &stepKVRecorder{}
		transport := newStepKVTransport(t, rec)
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Client: transport, Out: &out, Err: &errOut}
		deps := cli.CommandDeps{
			Env: stepEnvMap(map[string]string{"KODEMA_ACTION": "test", "KODEMA_EXECUTION": "exec-1"}),
		}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"step", "capture", "missing_bin_log", "--root", root, "--", "kodema-definitely-does-not-exist-binary-xyz",
		}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit code = %d; want %d (stderr=%q)", code, cli.ExitFailure, errOut.String())
		}
		if !strings.Contains(errOut.String(), "failed to run") {
			t.Fatalf("stderr = %q; want launch failure message", errOut.String())
		}
	})
}

func TestStepGitArgumentInjectionAndValidationRefusals(t *testing.T) {
	root := t.TempDir()
	mustWriteStepFile(t, filepath.Join(root, "inputs", "repository"), "shop/web\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "decision_id"), "dec-valid-1\n")
	baseDeps := cli.CommandDeps{
		Env: stepEnvMap(map[string]string{
			"KODEMA_ACTION":  "work",
			"KODEMA_THREAD":  "task-1",
			"KODEMA_GIT_URL": "https://git.example.com/git",
		}),
		GitRun: func(context.Context, string, []string) (string, error) {
			t.Fatal("git runner must not be invoked for invalid arguments")
			return "", nil
		},
	}

	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"checkout leading-dash dir", []string{"step", "checkout", "--root", root, "--", "-evil"}, nil},
		{"checkout traversal repo", []string{"step", "checkout", "/tmp/x", "--repo", "../secret", "--root", root}, nil},
		{"checkout leading-dash branch", []string{"step", "checkout", "/tmp/x", "--branch", "-evil", "--root", root}, nil},
		{"checkout refs/heads/--track branch", []string{"step", "checkout", "/tmp/x", "--branch", "refs/heads/--track", "--root", root}, nil},
		{"checkout refs/heads/-evil branch", []string{"step", "checkout", "/tmp/x", "--branch", "refs/heads/-evil", "--root", root}, nil},
		{"checkout plus refspec branch", []string{"step", "checkout", "/tmp/x", "--branch", "+refs/heads/main", "--root", root}, nil},
		{"checkout trailing dot ref", []string{"step", "checkout", "/tmp/x", "--ref", "refs/heads/foo.", "--root", root}, nil},
		{"checkout at-sign ref", []string{"step", "checkout", "/tmp/x", "--ref", "refs/heads/a@b", "--root", root}, nil},
		{"checkout invalid commit", []string{"step", "checkout", "/tmp/x", "--commit", "not-a-sha!", "--root", root}, nil},
		{"checkout negative depth", []string{"step", "checkout", "/tmp/x", "--depth", "-1", "--root", root}, nil},
		{"checkout ext git url", []string{"step", "checkout", "/tmp/x", "--root", root}, map[string]string{"KODEMA_GIT_URL": "ext::sh -c evil"}},
		{"push-work missing task without branch", []string{"step", "push-work", "/tmp/x", "--root", root}, map[string]string{"KODEMA_ACTION": "push", "KODEMA_GIT_URL": "https://git.example.com/git"}},
		{"push-work slash in task", []string{"step", "push-work", "/tmp/x", "--root", root}, map[string]string{"KODEMA_ACTION": "push", "KODEMA_THREAD": "a/b", "KODEMA_GIT_URL": "https://git.example.com/git"}},
		{"push-work dotdot in task", []string{"step", "push-work", "/tmp/x", "--root", root}, map[string]string{"KODEMA_ACTION": "push", "KODEMA_THREAD": "a..b", "KODEMA_GIT_URL": "https://git.example.com/git"}},
		{"push-work leading-dash task", []string{"step", "push-work", "/tmp/x", "--root", root}, map[string]string{"KODEMA_ACTION": "push", "KODEMA_THREAD": "-evil", "KODEMA_GIT_URL": "https://git.example.com/git"}},
		{"push-work whitespace task", []string{"step", "push-work", "/tmp/x", "--root", root}, map[string]string{"KODEMA_ACTION": "push", "KODEMA_THREAD": "task 1", "KODEMA_GIT_URL": "https://git.example.com/git"}},
		{"push-work leading-dash branch", []string{"step", "push-work", "/tmp/x", "--branch", "-o=evil", "--root", root}, nil},
		{"push-work refs/heads/--track branch", []string{"step", "push-work", "/tmp/x", "--branch", "refs/heads/--track", "--root", root}, nil},
		{"merge leading-dash decision-id", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--decision-id", "-evil", "--root", root}, nil},
		{"merge traversal decision-id", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--decision-id", "../evil", "--root", root}, nil},
		{"merge equals decision-id", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--decision-id", "a=b", "--root", root}, nil},
		{"merge explicit empty decision-id", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--decision-id", "", "--root", root}, nil},
		{"merge whitespace decision-id", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--decision-id", "dec 1", "--root", root}, nil},
		{"merge missing candidate", []string{"step", "merge", "/tmp/x", "--root", root}, nil},
		{"merge leading-dash target-ref", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--target-ref", "-evil", "--root", root}, nil},
		{"merge refs/heads/-evil target-ref", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--target-ref", "refs/heads/-evil", "--root", root}, nil},
		{"merge plus target-ref", []string{"step", "merge", "/tmp/x", "--branch", "work/1", "--target-ref", "+refs/heads/main", "--root", root}, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			deps := baseDeps
			if tc.env != nil {
				deps.Env = stepEnvMap(tc.env)
			}
			var out, errOut bytes.Buffer
			ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
			code := cli.RunWithDeps(context.Background(), cli.Config{}, tc.args, ports, deps)
			if code == cli.ExitSuccess {
				t.Fatalf("%v unexpectedly succeeded", tc.args)
			}
		})
	}
}

func TestStepCheckoutPushWorkAndMergeRealGitIntegration(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	// Create a local bare repository tree under bareRoot/shop/web
	bareRoot := t.TempDir()
	bareRepo := filepath.Join(bareRoot, "shop", "web")
	if err := os.MkdirAll(filepath.Dir(bareRepo), 0o755); err != nil {
		t.Fatalf("mkdir bare parent: %v", err)
	}
	runGitMust(t, "", "init", "--bare", "-b", "main", bareRepo)
	runGitMust(t, bareRepo, "config", "receive.advertisePushOptions", "true")

	// Install a pre-receive hook recording push options so we can assert
	// `-o kodema.decision_id=<id>` reaches the remote on merge.
	pushOptLog := filepath.Join(bareRepo, "received-push-options.txt")
	hookPath := filepath.Join(bareRepo, "hooks", "pre-receive")
	hookScript := fmt.Sprintf("#!/bin/sh\n{\n  echo \"COUNT=${GIT_PUSH_OPTION_COUNT:-0}\"\n  echo \"OPT0=${GIT_PUSH_OPTION_0:-}\"\n} > %q\n", pushOptLog)
	if err := os.WriteFile(hookPath, []byte(hookScript), 0o755); err != nil {
		t.Fatalf("write pre-receive hook: %v", err)
	}

	gitBaseURL := "file://" + filepath.ToSlash(bareRoot)
	repoURL := gitBaseURL + "/shop/web"

	// Seed two commits on main so shallow --depth 1 is distinguishable from full history.
	seedDir := filepath.Join(t.TempDir(), "seed")
	runGitMust(t, "", "init", "-b", "main", seedDir)
	mustWriteStepFile(t, filepath.Join(seedDir, "a.txt"), "v1\n")
	runGitMust(t, seedDir, "add", "a.txt")
	runGitMust(t, seedDir, "-c", "user.name=Dev", "-c", "user.email=dev@example.com", "commit", "-m", "initial")
	mustWriteStepFile(t, filepath.Join(seedDir, "a.txt"), "v2\n")
	runGitMust(t, seedDir, "add", "a.txt")
	runGitMust(t, seedDir, "-c", "user.name=Dev", "-c", "user.email=dev@example.com", "commit", "-m", "second")
	mainCommit := strings.TrimSpace(runGitMust(t, seedDir, "rev-parse", "HEAD"))
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/main")

	root := t.TempDir()
	mustWriteStepFile(t, filepath.Join(root, "inputs", "repository"), "shop/web\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "target_ref"), "refs/heads/main\n")

	runStep := func(env map[string]string, args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		deps := cli.CommandDeps{
			Env: stepEnvMap(env),
			// Strip global git config so rebase tests prove built-in identity fallback works.
			Environ: func() []string {
				return []string{
					"PATH=" + os.Getenv("PATH"),
					"HOME=" + filepath.Join(t.TempDir(), "empty-home"),
					"GIT_CONFIG_NOSYSTEM=1",
				}
			},
		}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, append([]string{"step"}, args...), ports, deps)
		return code, out.String(), errOut.String()
	}

	// 1. step checkout with --depth 1 using inputs/target_ref.
	shallowDir := filepath.Join(t.TempDir(), "shallow")
	code, _, errOut := runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", shallowDir, "--depth", "1", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("shallow checkout exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, shallowDir, "rev-parse", "HEAD")); got != mainCommit {
		t.Fatalf("shallow checkout HEAD = %s; want %s", got, mainCommit)
	}
	if count := strings.TrimSpace(runGitMust(t, shallowDir, "rev-list", "--count", "HEAD")); count != "1" {
		t.Fatalf("shallow commit count = %s; want 1", count)
	}

	// 2. Make a work commit and push via `step push-work` (default branch refs/heads/work/$KODEMA_THREAD).
	workDir := filepath.Join(t.TempDir(), "work")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", workDir, "--branch", "main", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("work checkout exit=%d err=%q", code, errOut)
	}
	mustWriteStepFile(t, filepath.Join(workDir, "feature.txt"), "hello feature\n")
	runGitMust(t, workDir, "add", "feature.txt")
	runGitMust(t, workDir, "-c", "user.name=Agent", "-c", "user.email=agent@example.com", "commit", "-m", "add feature")
	workCommit := strings.TrimSpace(runGitMust(t, workDir, "rev-parse", "HEAD"))

	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_THREAD":  "task-42",
		"KODEMA_ACTION":  "implement",
	}, "push-work", workDir, "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("push-work exit=%d err=%q", code, errOut)
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "branch")); got != "refs/heads/work/task-42" {
		t.Fatalf("implement.branch = %q; want refs/heads/work/task-42", got)
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "implement", "commit")); got != workCommit {
		t.Fatalf("implement.commit = %q; want %s", got, workCommit)
	}
	if got := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/work/task-42")); got != workCommit {
		t.Fatalf("remote work branch = %s; want %s", got, workCommit)
	}

	// 3. `step checkout --from implement` checks out exact commit from implement.{branch,commit}.
	verifyDir := filepath.Join(t.TempDir(), "verify")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", verifyDir, "--from", "implement", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("checkout --from implement exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, verifyDir, "rev-parse", "HEAD")); got != workCommit {
		t.Fatalf("verify HEAD = %s; want %s", got, workCommit)
	}

	// Also verify fallback to `<action>.candidate` when `<action>.commit` is absent.
	mustWriteStepFile(t, filepath.Join(root, "outputs", "alt", "branch"), "refs/heads/work/task-42\n")
	mustWriteStepFile(t, filepath.Join(root, "outputs", "alt", "candidate"), workCommit+"\n")
	altDir := filepath.Join(t.TempDir(), "alt")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", altDir, "--from", "alt", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("checkout --from alt exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, altDir, "rev-parse", "HEAD")); got != workCommit {
		t.Fatalf("alt HEAD = %s; want %s", got, workCommit)
	}

	// 4. `step merge` fast-forward with decision_id from inputs/decision_id.
	mustWriteStepFile(t, filepath.Join(root, "inputs", "decision_id"), "dec-ff-001\n")
	mergeDir := filepath.Join(t.TempDir(), "merge-ff")
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "merge-ff",
	}, "merge", mergeDir, "--from", "implement", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge ff exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main")); got != workCommit {
		t.Fatalf("main after ff merge = %s; want %s", got, workCommit)
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "merge-ff", "commit")); got != workCommit {
		t.Fatalf("merge-ff.commit = %q; want %s", got, workCommit)
	}
	hookLog := mustReadStepFile(t, pushOptLog)
	if !strings.Contains(hookLog, "COUNT=1") || !strings.Contains(hookLog, "OPT0=kodema.decision_id=dec-ff-001") {
		t.Fatalf("pre-receive push options = %q; want kodema.decision_id=dec-ff-001", hookLog)
	}

	// 5. Diverge main and a second work branch, verify ff-only fails and `--rebase` succeeds with default identity.
	divergeWorkDir := filepath.Join(t.TempDir(), "diverge-work")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", divergeWorkDir, "--branch", "main", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("diverge checkout exit=%d err=%q", code, errOut)
	}
	mustWriteStepFile(t, filepath.Join(divergeWorkDir, "work2.txt"), "from work2\n")
	runGitMust(t, divergeWorkDir, "add", "work2.txt")
	runGitMust(t, divergeWorkDir, "-c", "user.name=Agent", "-c", "user.email=agent@example.com", "commit", "-m", "work2")
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "code-two",
	}, "push-work", divergeWorkDir, "--branch", "work/task-99", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("push-work work2 exit=%d err=%q", code, errOut)
	}
	work2OrigCommit := mustReadStepFile(t, filepath.Join(root, "outputs", "code-two", "commit"))

	// Advance main independently with a disjoint file.
	advanceDir := filepath.Join(t.TempDir(), "advance-main")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", advanceDir, "--branch", "main", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("advance checkout exit=%d err=%q", code, errOut)
	}
	mustWriteStepFile(t, filepath.Join(advanceDir, "other.txt"), "main moved\n")
	runGitMust(t, advanceDir, "add", "other.txt")
	runGitMust(t, advanceDir, "-c", "user.name=Other", "-c", "user.email=other@example.com", "commit", "-m", "advance main")
	runGitMust(t, advanceDir, "push", "--", repoURL, "HEAD:refs/heads/main")
	advancedMain := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main"))

	// Without --rebase, fast-forward merge must fail cleanly.
	mergeFailDir := filepath.Join(t.TempDir(), "merge-fail")
	code, _, _ = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "merge-fail",
	}, "merge", mergeFailDir, "--from", "code-two", "--root", root)
	if code == cli.ExitSuccess {
		t.Fatal("expected non-fast-forward merge without --rebase to fail")
	}

	// Remove inputs/decision_id and supply decision_id via `<from>.decision_id`.
	if err := os.Remove(filepath.Join(root, "inputs", "decision_id")); err != nil {
		t.Fatalf("remove inputs/decision_id: %v", err)
	}
	mustWriteStepFile(t, filepath.Join(root, "outputs", "code-two", "decision_id"), "dec-rebase-777\n")

	mergeRebaseDir := filepath.Join(t.TempDir(), "merge-rebase")
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "merge-rebase",
	}, "merge", mergeRebaseDir, "--from", "code-two", "--rebase", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge --rebase exit=%d err=%q", code, errOut)
	}
	rebasedMain := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main"))
	if rebasedMain == work2OrigCommit || rebasedMain == advancedMain {
		t.Fatalf("expected new rebased commit SHA, got %s (orig=%s main=%s)", rebasedMain, work2OrigCommit, advancedMain)
	}
	if got := mustReadStepFile(t, filepath.Join(root, "outputs", "merge-rebase", "commit")); got != rebasedMain {
		t.Fatalf("merge-rebase.commit = %q; want %s", got, rebasedMain)
	}
	// Parent of rebased commit must be advancedMain.
	if parent := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", rebasedMain+"^")); parent != advancedMain {
		t.Fatalf("rebased parent = %s; want %s", parent, advancedMain)
	}
	hookLog = mustReadStepFile(t, pushOptLog)
	if !strings.Contains(hookLog, "COUNT=1") || !strings.Contains(hookLog, "OPT0=kodema.decision_id=dec-rebase-777") {
		t.Fatalf("pre-receive push options after rebase = %q; want kodema.decision_id=dec-rebase-777", hookLog)
	}

	// 6. push-work --no-outputs requires no KODEMA_ACTION and writes nothing.
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
	}, "push-work", divergeWorkDir, "--branch", "work/no-out", "--no-outputs", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("push-work --no-outputs exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/work/no-out")); got != work2OrigCommit {
		t.Fatalf("remote work/no-out = %s; want %s", got, work2OrigCommit)
	}

	// 7. Commit-only checkout (without --branch or --ref) and default-branch checkout (no inputs/ref or target_ref).
	commitOnlyDir := filepath.Join(t.TempDir(), "commit-only")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", commitOnlyDir, "--commit", workCommit, "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("commit-only checkout exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, commitOnlyDir, "rev-parse", "HEAD")); got != workCommit {
		t.Fatalf("commit-only HEAD = %s; want %s", got, workCommit)
	}

	// Default-branch checkout when no target_ref/ref input exists.
	cleanRoot := t.TempDir()
	mustWriteStepFile(t, filepath.Join(cleanRoot, "inputs", "repository"), "shop/web\n")
	defaultDir := filepath.Join(t.TempDir(), "default-branch")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", defaultDir, "--root", cleanRoot)
	if code != cli.ExitSuccess {
		t.Fatalf("default-branch checkout exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, defaultDir, "rev-parse", "HEAD")); got != rebasedMain {
		t.Fatalf("default-branch HEAD = %s; want %s", got, rebasedMain)
	}

	// --from action with no branch/commit/candidate outputs must fail instead of checking out default branch.
	emptyFromDir := filepath.Join(t.TempDir(), "empty-from")
	code, _, _ = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", emptyFromDir, "--from", "missing-action", "--root", cleanRoot)
	if code == cli.ExitSuccess {
		t.Fatal("checkout --from missing-action unexpectedly succeeded")
	}

	// 8. merge --no-outputs requires no KODEMA_ACTION and writes no output file.
	mergeNoOutDir := filepath.Join(t.TempDir(), "merge-no-out")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"merge", mergeNoOutDir, "--commit", rebasedMain, "--no-outputs", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge --no-outputs exit=%d err=%q", code, errOut)
	}

	// 9. Repeated step checkout into the SAME directory (shared /workspace multi-action pipeline):
	//    Action 1: --branch main (full)
	//    Action 2: --from implement --depth 1 (shallow into existing git dir)
	//    Action 3: default branch (unshallow back to full history)
	sharedDir := filepath.Join(t.TempDir(), "shared-workspace-repo")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", sharedDir, "--branch", "main", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("shared Action 1 checkout exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "HEAD")); got != rebasedMain {
		t.Fatalf("shared Action 1 HEAD = %s; want %s", got, rebasedMain)
	}
	if shallow := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "--is-shallow-repository")); shallow != "false" {
		t.Fatalf("shared Action 1 shallow = %q; want false", shallow)
	}
	// Leave a dirty tracked modification to verify subsequent checkout cleans cleanly.
	mustWriteStepFile(t, filepath.Join(sharedDir, "a.txt"), "dirty local edit\n")

	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", sharedDir, "--from", "implement", "--depth", "1", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("shared Action 2 checkout --from implement --depth 1 exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "HEAD")); got != workCommit {
		t.Fatalf("shared Action 2 HEAD = %s; want %s", got, workCommit)
	}
	if shallow := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "--is-shallow-repository")); shallow != "true" {
		t.Fatalf("shared Action 2 shallow = %q; want true", shallow)
	}
	if count := strings.TrimSpace(runGitMust(t, sharedDir, "rev-list", "--count", "HEAD")); count != "1" {
		t.Fatalf("shared Action 2 commit count = %s; want 1", count)
	}

	// Action 3: default branch (using cleanRoot without inputs/target_ref) restores full history.
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", sharedDir, "--root", cleanRoot)
	if code != cli.ExitSuccess {
		t.Fatalf("shared Action 3 default-branch checkout exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "HEAD")); got != rebasedMain {
		t.Fatalf("shared Action 3 HEAD = %s; want %s", got, rebasedMain)
	}
	if shallow := strings.TrimSpace(runGitMust(t, sharedDir, "rev-parse", "--is-shallow-repository")); shallow != "false" {
		t.Fatalf("shared Action 3 shallow = %q; want false", shallow)
	}
	if count := strings.TrimSpace(runGitMust(t, sharedDir, "rev-list", "--count", "HEAD")); count == "1" {
		t.Fatalf("shared Action 3 commit count = %s; want full history (>1)", count)
	}

	// 10. step checkout refuses existing non-empty non-Git directory without running git init.
	nonGitDir := filepath.Join(t.TempDir(), "non-git-dir")
	mustWriteStepFile(t, filepath.Join(nonGitDir, "existing.txt"), "keep me\n")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", nonGitDir, "--branch", "main", "--root", root)
	if code == cli.ExitSuccess {
		t.Fatal("checkout into non-empty non-Git directory unexpectedly succeeded")
	}
	if _, statErr := os.Stat(filepath.Join(nonGitDir, ".git")); !os.IsNotExist(statErr) {
		t.Fatalf("checkout must not initialize .git in non-empty non-Git dir (stat err=%v)", statErr)
	}

	// 11. step checkout --from <action> --ref <ref> honors explicit --ref instead of <from>.branch.
	runGitMust(t, bareRepo, "tag", "v1.0", mainCommit)
	mustWriteStepFile(t, filepath.Join(root, "outputs", "branch-only", "branch"), "refs/heads/work/task-42\n")
	refOverrideDir := filepath.Join(t.TempDir(), "ref-override")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", refOverrideDir, "--from", "branch-only", "--ref", "refs/tags/v1.0", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("checkout --from --ref exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, refOverrideDir, "rev-parse", "HEAD")); got != mainCommit {
		t.Fatalf("checkout --from --ref HEAD = %s; want tag commit %s", got, mainCommit)
	}
}

func TestStepShallowMergeAndCommitFallbackRealGitIntegration(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	bareRoot := t.TempDir()
	bareRepo := filepath.Join(bareRoot, "shop", "web")
	if err := os.MkdirAll(filepath.Dir(bareRepo), 0o755); err != nil {
		t.Fatalf("mkdir bare parent: %v", err)
	}
	runGitMust(t, "", "init", "--bare", "-b", "main", bareRepo)
	// Disable allowAnySHA1InWant so commit-only fallback path is exercised.
	runGitMust(t, bareRepo, "config", "uploadpack.allowAnySHA1InWant", "false")

	gitBaseURL := "file://" + filepath.ToSlash(bareRoot)
	repoURL := gitBaseURL + "/shop/web"

	// Seed 3 commits on main: c1 -> c2 -> c3.
	seedDir := filepath.Join(t.TempDir(), "seed")
	runGitMust(t, "", "init", "-b", "main", seedDir)
	var mainCommits []string
	for i := 1; i <= 3; i++ {
		mustWriteStepFile(t, filepath.Join(seedDir, "a.txt"), fmt.Sprintf("v%d\n", i))
		runGitMust(t, seedDir, "add", "a.txt")
		runGitMust(t, seedDir, "-c", "user.name=Dev", "-c", "user.email=dev@example.com", "commit", "-m", fmt.Sprintf("c%d", i))
		mainCommits = append(mainCommits, strings.TrimSpace(runGitMust(t, seedDir, "rev-parse", "HEAD")))
	}
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/main")

	root := t.TempDir()
	mustWriteStepFile(t, filepath.Join(root, "inputs", "repository"), "shop/web\n")
	mustWriteStepFile(t, filepath.Join(root, "inputs", "target_ref"), "refs/heads/main\n")

	runStep := func(env map[string]string, args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
		deps := cli.CommandDeps{
			Env: stepEnvMap(env),
			Environ: func() []string {
				return []string{
					"PATH=" + os.Getenv("PATH"),
					"HOME=" + filepath.Join(t.TempDir(), "empty-home"),
					"GIT_CONFIG_NOSYSTEM=1",
				}
			},
		}
		code := cli.RunWithDeps(context.Background(), cli.Config{}, append([]string{"step"}, args...), ports, deps)
		return code, out.String(), errOut.String()
	}

	// 1. step checkout --depth 1 --commit <older-sha> with allowAnySHA1InWant=false.
	olderCommit := mainCommits[0]
	fallbackDir := filepath.Join(t.TempDir(), "fallback-commit")
	code, _, errOut := runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", fallbackDir, "--depth", "1", "--commit", olderCommit, "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("checkout --depth 1 --commit older exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, fallbackDir, "rev-parse", "HEAD")); got != olderCommit {
		t.Fatalf("fallback commit HEAD = %s; want %s", got, olderCommit)
	}

	// Also exercise fallback when repo is ALREADY shallow (--branch main --depth 1 --commit <older-sha>).
	shallowFallbackDir := filepath.Join(t.TempDir(), "shallow-fallback-commit")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", shallowFallbackDir, "--branch", "main", "--depth", "1", "--commit", olderCommit, "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("checkout --branch main --depth 1 --commit older exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, shallowFallbackDir, "rev-parse", "HEAD")); got != olderCommit {
		t.Fatalf("shallow fallback commit HEAD = %s; want %s", got, olderCommit)
	}

	// 2. step checkout --depth 1 followed by step merge (fast-forward).
	runGitMust(t, seedDir, "checkout", "-b", "work/shallow-ff")
	mustWriteStepFile(t, filepath.Join(seedDir, "ff.txt"), "fast-forward work\n")
	runGitMust(t, seedDir, "add", "ff.txt")
	runGitMust(t, seedDir, "-c", "user.name=Agent", "-c", "user.email=agent@example.com", "commit", "-m", "ff commit")
	ffCommit := strings.TrimSpace(runGitMust(t, seedDir, "rev-parse", "HEAD"))
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/work/shallow-ff")

	shallowFFDir := filepath.Join(t.TempDir(), "shallow-ff")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", shallowFFDir, "--branch", "work/shallow-ff", "--depth", "1", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("shallow checkout work/shallow-ff exit=%d err=%q", code, errOut)
	}
	if shallow := strings.TrimSpace(runGitMust(t, shallowFFDir, "rev-parse", "--is-shallow-repository")); shallow != "true" {
		t.Fatalf("expected shallow repo before ff merge, got %q", shallow)
	}
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "land-ff",
	}, "merge", shallowFFDir, "--branch", "work/shallow-ff", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge ff from shallow repo exit=%d err=%q", code, errOut)
	}
	if got := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main")); got != ffCommit {
		t.Fatalf("main after shallow ff merge = %s; want %s", got, ffCommit)
	}

	// 3. step checkout --depth 1 followed by step merge --rebase (disjoint advance on main).
	runGitMust(t, seedDir, "checkout", "-b", "work/shallow-rebase", ffCommit)
	mustWriteStepFile(t, filepath.Join(seedDir, "rebase_work.txt"), "rebased work\n")
	runGitMust(t, seedDir, "add", "rebase_work.txt")
	runGitMust(t, seedDir, "-c", "user.name=Agent", "-c", "user.email=agent@example.com", "commit", "-m", "rebase work")
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/work/shallow-rebase")

	// Advance main with a disjoint file.
	runGitMust(t, seedDir, "checkout", "-B", "main", ffCommit)
	mustWriteStepFile(t, filepath.Join(seedDir, "disjoint.txt"), "main disjoint advance\n")
	runGitMust(t, seedDir, "add", "disjoint.txt")
	runGitMust(t, seedDir, "-c", "user.name=Other", "-c", "user.email=other@example.com", "commit", "-m", "disjoint main")
	disjointMain := strings.TrimSpace(runGitMust(t, seedDir, "rev-parse", "HEAD"))
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/main")

	shallowRebaseDir := filepath.Join(t.TempDir(), "shallow-rebase")
	code, _, errOut = runStep(map[string]string{"KODEMA_GIT_URL": gitBaseURL},
		"checkout", shallowRebaseDir, "--branch", "work/shallow-rebase", "--depth", "1", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("shallow checkout work/shallow-rebase exit=%d err=%q", code, errOut)
	}
	if shallow := strings.TrimSpace(runGitMust(t, shallowRebaseDir, "rev-parse", "--is-shallow-repository")); shallow != "true" {
		t.Fatalf("expected shallow repo before rebase merge, got %q", shallow)
	}
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "land-rebase",
	}, "merge", shallowRebaseDir, "--branch", "work/shallow-rebase", "--rebase", "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge --rebase from shallow repo exit=%d err=%q", code, errOut)
	}
	rebasedMain := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main"))
	if parent := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", rebasedMain+"^")); parent != disjointMain {
		t.Fatalf("rebased parent = %s; want %s", parent, disjointMain)
	}

	// 4. step merge --rebase conflict path aborts cleanly and leaves no in-progress rebase state.
	runGitMust(t, seedDir, "checkout", "-b", "work/conflict", ffCommit)
	mustWriteStepFile(t, filepath.Join(seedDir, "a.txt"), "conflicting branch edit\n")
	runGitMust(t, seedDir, "add", "a.txt")
	runGitMust(t, seedDir, "-c", "user.name=Agent", "-c", "user.email=agent@example.com", "commit", "-m", "conflict branch")
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/work/conflict")

	runGitMust(t, seedDir, "fetch", "--", repoURL, "+refs/heads/main:refs/remotes/origin/main")
	runGitMust(t, seedDir, "checkout", "-B", "main", rebasedMain)
	mustWriteStepFile(t, filepath.Join(seedDir, "a.txt"), "conflicting main edit\n")
	runGitMust(t, seedDir, "add", "a.txt")
	runGitMust(t, seedDir, "-c", "user.name=Other", "-c", "user.email=other@example.com", "commit", "-m", "conflict main")
	runGitMust(t, seedDir, "push", "--", repoURL, "HEAD:refs/heads/main")

	conflictDir := filepath.Join(t.TempDir(), "merge-conflict")
	code, _, _ = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "land-conflict",
	}, "merge", conflictDir, "--branch", "work/conflict", "--rebase", "--root", root)
	if code == cli.ExitSuccess {
		t.Fatal("expected conflicting merge --rebase to fail")
	}
	if _, err := os.Stat(filepath.Join(conflictDir, ".git", "rebase-merge")); !os.IsNotExist(err) {
		t.Fatalf("rebase-merge directory remained after conflict abort (err=%v)", err)
	}
	if _, err := os.Stat(filepath.Join(conflictDir, ".git", "rebase-apply")); !os.IsNotExist(err) {
		t.Fatalf("rebase-apply directory remained after conflict abort (err=%v)", err)
	}
	if status := strings.TrimSpace(runGitMust(t, conflictDir, "status", "--porcelain")); status != "" {
		t.Fatalf("conflictDir git status not clean after rebase --abort: %q", status)
	}

	// 5. Parent-repo hijack protection: step merge into an empty subdirectory inside a parent Git repo
	//    initializes its own repo without touching the parent repo, and refuses a non-empty non-Git subdir.
	parentRepo := filepath.Join(t.TempDir(), "parent-repo")
	runGitMust(t, "", "init", "-b", "parent-main", parentRepo)
	mustWriteStepFile(t, filepath.Join(parentRepo, "parent.txt"), "parent content\n")
	runGitMust(t, parentRepo, "add", "parent.txt")
	runGitMust(t, parentRepo, "-c", "user.name=Parent", "-c", "user.email=parent@example.com", "commit", "-m", "parent init")
	parentHead := strings.TrimSpace(runGitMust(t, parentRepo, "rev-parse", "HEAD"))

	// Empty subdir inside parentRepo: must initialize as its own independent repo.
	emptySubdir := filepath.Join(parentRepo, "merge-scratch")
	if err := os.MkdirAll(emptySubdir, 0o755); err != nil {
		t.Fatalf("mkdir emptySubdir: %v", err)
	}
	conflictMain := strings.TrimSpace(runGitMust(t, bareRepo, "rev-parse", "refs/heads/main"))
	code, _, errOut = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "land-sub",
	}, "merge", emptySubdir, "--commit", conflictMain, "--root", root)
	if code != cli.ExitSuccess {
		t.Fatalf("merge in empty subdir exit=%d err=%q", code, errOut)
	}
	if _, err := os.Stat(filepath.Join(emptySubdir, ".git")); err != nil {
		t.Fatalf("expected emptySubdir/.git to be created: %v", err)
	}
	if got := strings.TrimSpace(runGitMust(t, parentRepo, "rev-parse", "HEAD")); got != parentHead {
		t.Fatalf("parent repo HEAD was modified: got %s want %s", got, parentHead)
	}
	if got := strings.TrimSpace(runGitMust(t, parentRepo, "rev-parse", "--abbrev-ref", "HEAD")); got != "parent-main" {
		t.Fatalf("parent repo branch was modified: got %q want parent-main", got)
	}
	if refs := strings.TrimSpace(runGitMust(t, parentRepo, "for-each-ref", "refs/kodema/")); refs != "" {
		t.Fatalf("parent repo received kodema refs: %q", refs)
	}

	// Non-empty non-Git subdir inside parentRepo: must refuse cleanly.
	nonEmptySubdir := filepath.Join(parentRepo, "non-empty-sub")
	mustWriteStepFile(t, filepath.Join(nonEmptySubdir, "keep.txt"), "do not touch\n")
	code, _, _ = runStep(map[string]string{
		"KODEMA_GIT_URL": gitBaseURL,
		"KODEMA_ACTION":  "land-sub-bad",
	}, "merge", nonEmptySubdir, "--commit", conflictMain, "--root", root)
	if code == cli.ExitSuccess {
		t.Fatal("merge in non-empty non-Git subdir inside parent repo unexpectedly succeeded")
	}
	if _, err := os.Stat(filepath.Join(nonEmptySubdir, ".git")); !os.IsNotExist(err) {
		t.Fatalf("merge must not create .git in non-empty non-Git subdir (err=%v)", err)
	}
}

func TestStepPushWorkAndMergeDefaultDirWithMockedGitRunner(t *testing.T) {
	t.Chdir(t.TempDir())
	root := t.TempDir()
	mustWriteStepFile(t, filepath.Join(root, "inputs", "repository"), "acme/api\n")
	const fakeSHA = "0123456789abcdef0123456789abcdef01234567"

	var calls []struct {
		dir  string
		args []string
	}
	deps := cli.CommandDeps{
		Env: stepEnvMap(map[string]string{
			"KODEMA_GIT_URL": "https://git.kodema.local/git/",
			"KODEMA_THREAD":  "t-100",
			"KODEMA_ACTION":  "push",
		}),
		GitRun: func(_ context.Context, dir string, args []string) (string, error) {
			calls = append(calls, struct {
				dir  string
				args []string
			}{dir: dir, args: append([]string(nil), args...)})
			if len(args) >= 2 && args[0] == "rev-parse" && args[1] == "--verify" {
				return fakeSHA + "\n", nil
			}
			return "", nil
		},
	}

	var out, errOut bytes.Buffer
	ports := cli.Ports{Files: userlandfs.FileSystem{}, Out: &out, Err: &errOut}
	code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"step", "push-work", "--root", root}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("push-work default dir exit=%d err=%q", code, errOut.String())
	}
	if len(calls) != 2 {
		t.Fatalf("git calls = %d; want 2 (%+v)", len(calls), calls)
	}
	if calls[0].dir != "." || calls[1].dir != "." {
		t.Fatalf("expected default dir '.', got %+v", calls)
	}
	wantPush := []string{"push", "--", "https://git.kodema.local/git/acme/api", "HEAD:refs/heads/work/t-100"}
	if strings.Join(calls[1].args, "|") != strings.Join(wantPush, "|") {
		t.Fatalf("push args = %v; want %v", calls[1].args, wantPush)
	}

	// Verify merge with omitted dir defaults to "." and passes -o kodema.decision_id=<id>.
	calls = nil
	deps.Env = stepEnvMap(map[string]string{
		"KODEMA_GIT_URL": "https://git.kodema.local/git",
		"KODEMA_ACTION":  "land",
	})
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{
		"step", "merge", "--branch", "work/t-100", "--decision-id", "dec-mock-9", "--root", root,
	}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("merge default dir exit=%d err=%q", code, errOut.String())
	}
	last := calls[len(calls)-1]
	if last.dir != "." {
		t.Fatalf("merge push dir = %q; want '.'", last.dir)
	}
	wantMergePush := []string{"push", "-o", "kodema.decision_id=dec-mock-9", "--", "https://git.kodema.local/git/acme/api", "HEAD:refs/heads/main"}
	if strings.Join(last.args, "|") != strings.Join(wantMergePush, "|") {
		t.Fatalf("merge push args = %v; want %v", last.args, wantMergePush)
	}
}

func runGitMust(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v (dir=%q): %v\n%s", args, dir, err, string(out))
	}
	return string(out)
}

func mustWriteStepFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func mustReadStepFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}
