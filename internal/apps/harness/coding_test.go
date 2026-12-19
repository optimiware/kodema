package harness

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

func gitTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_AUTHOR_NAME=Test", "GIT_COMMITTER_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com", "GIT_COMMITTER_EMAIL=test@example.com")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

type codingFixture struct {
	*mockHandler
	manager      *GitWorktreeManager
	store        *FileStateStore
	remote, seed string
	w            *api.ExecutionWorkOrder
	turns        *turnTestHandler
}

func newCodingFixture(t *testing.T) *codingFixture {
	t.Helper()
	root := t.TempDir()
	remote := filepath.Join(root, "app")
	seed := t.TempDir()
	gitTest(t, root, "init", "--bare", "app")
	gitTest(t, remote, "config", "receive.advertisePushOptions", "true")
	gitTest(t, seed, "init", "-b", "main")
	gitTest(t, seed, "remote", "add", "origin", "file://"+remote)
	if err := os.WriteFile(filepath.Join(seed, ".gitignore"), []byte("ignored\n"), 0600); err != nil {
		t.Fatal(err)
	}
	gitTest(t, seed, "add", "-A")
	gitTest(t, seed, "commit", "-m", "base")
	base := gitTest(t, seed, "rev-parse", "HEAD")
	gitTest(t, seed, "commit", "--allow-empty", "-m", "newer")
	gitTest(t, seed, "push", "origin", "main")
	executor, err := servicekit.NewOSGitExecutor(servicekit.OSGitExecutorConfig{})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewGitWorktreeManager(GitWorktreeConfig{RemoteBaseURL: "file://" + root, StateDirectory: t.TempDir(), Executor: executor})
	if err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w := &api.ExecutionWorkOrder{Version: 2, ThreadID: "t1", Title: "Coding", Description: "Description", Metadata: map[string]string{}, Intent: "build", Instruction: "Fix checkout", HandoffAnswer: "Use the API", Repository: "app", RepositoryResourceID: "repo", WorkRef: "refs/heads/work/t1", CodingRevision: &api.CodingRevision{RepositoryBindingVersion: 1, TargetRef: "refs/heads/main", BaseCommit: base, CheckoutCommit: base, WorkRefUnborn: true}}
	h := newMockHandler()
	deadline := time.Now().UTC().Add(time.Minute)
	subject := makeSubject("mode", "implement", "repository", "app", "resource", "repo", "checkout_commit", base, "work_ref", w.WorkRef, "work_revision", "0", "work_ref_unborn", "true")
	action := api.ExecutionAction{ActionID: "a1", Name: "implement", Kind: "request", State: "running", Assignment: "service/coder", Version: 3, Deadline: &deadline, Subject: subject, PublishesRevision: &api.RevisionMapping{Commit: "sha", Summary: "report"}}
	h.inboxItems = []api.InboxItem{{Kind: servicekit.RequestInboxKind, ThreadID: "t1", ExecutionID: "e1", ActionID: "a1", Assignment: action.Assignment, Version: 3, At: deadline, Subject: subject, Outputs: []string{"sha", "report"}}}
	h.executions["e1"] = api.ExecutionInspectResult{ExecutionID: "e1", ThreadID: "t1", State: "running", Version: 4, Cleanup: api.ExecutionCleanup{State: "none"}, WritesWorkRef: new(true), CompletesThread: new(false), WorkOrder: w, Actions: []api.ExecutionAction{action}}
	return &codingFixture{mockHandler: h, manager: manager, store: store, remote: remote, seed: seed, w: w}
}

func (f *codingFixture) Invoke(ctx context.Context, inv api.Invocation) (api.Result, error) {
	if inv.Operation == "resource.binding.list" {
		raw, err := json.Marshal(api.ResourceBindingListResult{Bindings: []api.ResourceBindingView{{BindingID: "b1", ResourceID: "repo", Version: 1, EnforcingService: "git", TrustedOrigins: []string{f.manager.remoteBaseURL}, Operations: []string{"git.ref.update"}, ReportableEvents: []string{"git.ref.updated"}, Metadata: map[string]string{"repository": "app"}}}})
		return api.Result{Operation: inv.Operation, Body: raw}, err
	}
	if f.turns != nil && inv.Operation != OperationKVPut && inv.Operation != OperationKVGet {
		return f.turns.Invoke(ctx, inv)
	}
	return f.mockHandler.Invoke(ctx, inv)
}

func (f *codingFixture) adapter(t *testing.T, drv *fakeDriver) *Adapter {
	t.Helper()
	a, err := NewAdapter(AdapterConfig{ServiceID: "coder", TenantID: "tenant", ProjectID: "project", Handler: f, Driver: drv, Store: f.store, Worktrees: f.manager, Clock: fixedClock{now: time.Now().UTC()}})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func (f *codingFixture) kv(text string) string {
	key := fmt.Sprintf("kv:sha256:%x", sha256.Sum256([]byte(text)))
	f.kvStore[key] = []byte(text)
	return key
}

func TestCodingRestoreAndPublish(t *testing.T) {
	f := newCodingFixture(t)
	stale, err := f.manager.Prepare(t.Context(), "app", "t1", DefaultBaseRef)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".gitignore", "ignored", "untracked"} {
		if err = os.WriteFile(filepath.Join(stale.WorktreePath, name), []byte("stale"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	f.w.References = []string{f.kv("reference contents")}
	f.w.PlanRef = f.kv("selected plan")
	f.w.PlanRevision = 1
	if err = f.store.SaveTask(t.Context(), ThreadState{TenantID: "tenant", ProjectID: "project", ThreadID: "t1", SessionID: "other-provider", UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	var dir string
	drv := &fakeDriver{name: "claude", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		dir = r.Workdir
		if dir == stale.WorktreePath || !r.FreshSession || r.SessionID != "" || gitTest(t, dir, "rev-parse", "HEAD") != f.w.BaseCommit || gitTest(t, dir, "status", "--porcelain", "--ignored") != "" {
			t.Fatal("restored mutable state")
		}
		for _, text := range []string{"reference contents", "selected plan", "Fix checkout", "Use the API"} {
			if !strings.Contains(r.Prompt, text) {
				t.Fatalf("missing %s", text)
			}
		}
		return TurnResult{SessionID: "new", Text: "implemented"}, os.WriteFile(filepath.Join(dir, "fix"), []byte("ok"), 0600)
	}}
	a := f.adapter(t, drv)
	if err = a.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.resolves) != 1 || f.resolves[0].Decision != "pass" {
		t.Fatalf("resolution %+v", f.resolves)
	}
	sha := f.resolves[0].Outputs["sha"]
	if sha != gitTest(t, f.remote, "rev-parse", f.w.WorkRef) || gitTest(t, f.remote, "rev-parse", sha+"^") != f.w.BaseCommit || !api.ValidKVKey(f.resolves[0].Outputs["report"]) {
		t.Fatalf("wrong candidate %+v", f.resolves)
	}
	if _, err = os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("checkout not cleaned")
	}
	st, _, err := f.store.LoadTask(t.Context(), "tenant", "project", "t1")
	if err != nil || st.SessionID != "other-provider" {
		t.Fatal("provider state polluted")
	}
}

type crashStore struct {
	StateStore
	stage string
}

type pushCounter struct {
	servicekit.GitCommandExecutor
	count      int
	beforePush func()
}

func (c *pushCounter) Run(ctx context.Context, cmd servicekit.GitCommand) (servicekit.GitCommandResult, error) {
	if slices.Contains(cmd.Args, "push") {
		c.count++
		if c.beforePush != nil {
			c.beforePush()
		}
	}
	return c.GitCommandExecutor.Run(ctx, cmd)
}

// Observe contention using an independent file descriptor. Signal only
// after recovery has seen the live intent and reached its lock boundary.
type observingRecoveryStore struct {
	*FileStateStore
	contended chan error
}

func (s observingRecoveryStore) LockPush(ctx context.Context, tenant id.TenantID, project id.ProjectID, executionID, actionID string) (ActionRecord, func(), error) {
	file, err := os.Open(s.actionPath(tenant, project, executionID, actionID) + ".push.lock")
	if err == nil {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		_ = file.Close()
	}
	s.contended <- err
	return s.FileStateStore.LockPush(ctx, tenant, project, executionID, actionID)
}

func TestManagedLivePushExcludesRecovery(t *testing.T) {
	f := newCodingFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	paused, resume := make(chan struct{}), make(chan struct{})
	counter := &pushCounter{GitCommandExecutor: f.manager.executor, beforePush: func() {
		close(paused)
		select {
		case <-resume:
		case <-ctx.Done():
		}
	}}
	f.manager.executor = counter
	driver := &fakeDriver{name: "codex", fn: func(_ context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
	}}
	writer := f.adapter(t, driver)
	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.RunOnce(ctx) }()
	select {
	case <-paused:
	case err := <-writerDone:
		t.Fatalf("writer exited before Git: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other, err := NewFileStateStore(filepath.Dir(f.store.actionsDir))
	if err != nil {
		t.Fatal(err)
	}
	intent, _, err := other.LoadAction(ctx, "tenant", "project", "e1", "a1")
	if err != nil || intent.Stage != ActionStagePushIntent {
		t.Fatalf("expected live intent: %s %v", intent.Stage, err)
	}
	// A second action can proceed even while this one is inside Git.
	_, unlock, err := other.LockPush(ctx, "tenant", "project", "e1", "a2")
	if err != nil {
		t.Fatal(err)
	}
	unlock()
	contended := make(chan error, 1)
	recovery := f.adapter(t, driver)
	recovery.store = observingRecoveryStore{other, contended}
	recoveryDone := make(chan error, 1)
	go func() { recoveryDone <- recovery.RunOnce(ctx) }()
	select {
	case err := <-contended:
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("live writer not holding action lock: %v", err)
		}
	case err := <-recoveryDone:
		t.Fatalf("recovery bypassed live writer: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	close(resume)
	if err = <-writerDone; err != nil {
		t.Fatal(err)
	}
	if err = <-recoveryDone; err != nil {
		t.Fatal(err)
	}
	final, _, err := other.LoadAction(ctx, "tenant", "project", "e1", "a1")
	if err != nil || !final.Resolved || !final.Pushed || final.Candidate != intent.Candidate || counter.count != 1 || len(driver.reqs) != 1 ||
		len(f.resolves) != 1 || f.resolves[0].Decision != servicekit.DecisionPass || f.resolves[0].Outputs["sha"] != intent.Candidate {
		t.Fatalf("live push misclassified: stage=%s pushes=%d resolves=%+v err=%v", final.Stage, counter.count, f.resolves, err)
	}
}

func TestManagedCheckpointInterleavedAdapters(t *testing.T) {
	for _, tc := range []struct {
		crashAt     string
		losingError error
	}{
		{ActionStagePushed, errors.New("temporary transport failure")},
		{ActionStageOutputsReady, errors.New("temporary transport failure")},
		{ActionStageResolved, errors.New("temporary transport failure")},
		{ActionStagePushed, ErrNonTransientTurn},
		{ActionStageOutputsReady, ErrNonTransientTurn},
		{ActionStageResolved, ErrNonTransientTurn},
		{ActionStageOutputsReady, ErrBudgetExceeded},
	} {
		crashAt := tc.crashAt
		t.Run(crashAt+"/"+tc.losingError.Error(), func(t *testing.T) {
			f := newCodingFixture(t)
			counter := &pushCounter{GitCommandExecutor: f.manager.executor}
			f.manager.executor = counter
			reopen := func() *FileStateStore {
				s, err := NewFileStateStore(filepath.Dir(f.store.actionsDir))
				if err != nil {
					t.Fatal(err)
				}
				return s
			}
			winner := &fakeDriver{name: "codex", fn: func(_ context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
			}}
			// Both workers have loaded an empty checkpoint. Let the winner
			// push and crash before the loser's provider returns its error.
			loser := f.adapter(t, &fakeDriver{name: "claude", fn: func(ctx context.Context, _ TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				a := f.adapter(t, winner)
				a.store = crashStore{reopen(), crashAt}
				if err := a.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "crash") {
					t.Fatalf("expected crash: %v", err)
				}
				return TurnResult{}, tc.losingError
			}})
			loser.maxTurnAttempts = 1
			if err := loser.RunOnce(t.Context()); !errors.Is(err, servicekit.ErrStaleVersion) {
				t.Fatalf("stale failure write: %v", err)
			}
			for _, r := range f.resolves {
				if r.Decision != servicekit.DecisionPass {
					t.Fatalf("loser submitted remote failure: %+v", r)
				}
			}
			s := reopen()
			current, found, err := s.LoadAction(t.Context(), "tenant", "project", "e1", "a1")
			if err != nil || !found || current.Lease == nil || current.Candidate != gitTest(t, f.remote, "rev-parse", f.w.WorkRef) {
				t.Fatal("checkpoint lost")
			}
			if err = s.SaveAction(t.Context(), current); !errors.Is(err, servicekit.ErrStaleVersion) {
				t.Fatal("duplicate checkpoint accepted")
			}
			stale := current
			stale.Stage, stale.Resolved, stale.Lease = ActionStageResolved, true, nil
			if err = s.SaveAction(t.Context(), stale); !errors.Is(err, servicekit.ErrStaleVersion) {
				t.Fatal("terminal overwrite accepted")
			}
			if current.Stage == ActionStagePushIntent {
				changed := current
				changed.Stage, changed.Pushed = ActionStagePushed, true
				changed.Candidate = strings.Repeat("b", 40)
				if err = s.SaveAction(t.Context(), changed); !errors.Is(err, servicekit.ErrStaleVersion) {
					t.Fatal("candidate replacement accepted")
				}
				changed.Candidate = current.Candidate
				lease := *current.Lease
				lease.WorkAttempt.ExpectedActionVersion++
				changed.Lease = &lease
				if err = s.SaveAction(t.Context(), changed); !errors.Is(err, servicekit.ErrStaleVersion) {
					t.Fatal("lease replacement accepted")
				}
			}
			restarted := f.adapter(t, winner)
			restarted.store = reopen()
			if err = restarted.RunOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if counter.count != 1 || len(winner.reqs) != 1 {
				t.Fatal("restart repeated provider or push")
			}
			if crashAt == ActionStagePushed {
				if len(f.resolves) != 1 || f.resolves[0].Decision != "fail" || !strings.Contains(f.resolves[0].Note, "revision_drift") {
					t.Fatalf("lost ambiguity: %+v", f.resolves)
				}
			} else if f.resolves[0].Outputs["sha"] != current.Candidate {
				t.Fatal("wrong resumed candidate")
			}
		})
	}
}

type crashAfterFailureClaim struct{ StateStore }

func (s crashAfterFailureClaim) SaveAction(ctx context.Context, record ActionRecord) error {
	if err := s.StateStore.SaveAction(ctx, record); err != nil {
		return err
	}
	if record.Stage == ActionStageFailureReady {
		return errors.New("crash after claim")
	}
	return nil
}

func TestFailureClaimWinsBeforeRemoteResolution(t *testing.T) {
	f := newCodingFixture(t)
	counter := &pushCounter{GitCommandExecutor: f.manager.executor}
	f.manager.executor = counter
	failing := &fakeDriver{name: "claude", fn: func(context.Context, TurnRequest, func(TurnEvent)) (TurnResult, error) {
		return TurnResult{}, fmt.Errorf("%w: permanent rejection", ErrNonTransientTurn)
	}}
	// The successful provider started first, but cannot push after another
	// worker persisted a failure and died just before request resolution.
	late := f.adapter(t, &fakeDriver{name: "codex", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		a := f.adapter(t, failing)
		a.store = crashAfterFailureClaim{f.store}
		if err := a.RunOnce(ctx); err == nil || !strings.Contains(err.Error(), "crash after claim") {
			t.Fatalf("expected crash: %v", err)
		}
		return TurnResult{Text: "late success"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
	}})
	if err := late.RunOnce(t.Context()); !errors.Is(err, servicekit.ErrStaleVersion) {
		t.Fatalf("late success: %v", err)
	}
	if len(f.resolves) != 0 || counter.count != 0 {
		t.Fatal("remote effect before restart")
	}
	store, err := NewFileStateStore(filepath.Dir(f.store.actionsDir))
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := store.LoadAction(t.Context(), "tenant", "project", "e1", "a1")
	if err != nil || record.Stage != ActionStageFailureReady || !strings.Contains(record.Failure.Note, "permanent rejection") {
		t.Fatalf("lost claim: %v", err)
	}
	restarted := f.adapter(t, failing)
	restarted.store = store
	if err = restarted.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = restarted.RunOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(failing.reqs) != 1 || counter.count != 0 || len(f.resolves) != 1 || f.resolves[0].Decision != servicekit.DecisionFail || f.resolves[0].Note != record.Failure.Note {
		t.Fatalf("wrong failure replay: %+v", f.resolves)
	}
}

func TestCodingDocumentBudgetsRoundTrip(t *testing.T) {
	f := newCodingFixture(t)
	text := strings.Repeat("界", 110000)
	f.turns = newTurnTestHandler()
	h := f.turns
	now := time.Now().UTC()
	w := f.w
	h.turns["plan"] = api.TurnView{
		TurnID: "plan", ThreadID: w.ThreadID, ServiceID: "coder", InvokedBy: "alice", FrameID: "frame1", Mode: "plan", SessionPolicy: "fresh", Prompt: "replace plan", State: api.TurnStateQueued, Version: 1, CreatedAt: now, UpdatedAt: now, Deadline: now.Add(time.Minute),
		PinnedContext: &api.TurnPinnedContext{CodingRevision: w.CodingRevision, Repository: w.Repository, RepositoryResourceID: w.RepositoryResourceID, WorkRef: w.WorkRef, PlanRef: f.kv("old " + text), PlanRevision: 1},
	}
	h.inbox = []api.InboxItem{{Kind: TurnInboxKind, TurnID: "plan", ThreadID: w.ThreadID, Assignment: "service/coder", Version: 1, At: now.Add(time.Minute)}}
	drv := &fakeDriver{name: "claude", fn: func(_ context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		if r.ReadOnly {
			if !strings.Contains(r.Prompt, "old 界") {
				t.Fatal("lost oversized existing plan")
			}
			return TurnResult{Text: "new " + text}, nil
		}
		if !strings.Contains(r.Prompt, "new 界") {
			t.Fatal("missing replacement plan")
		}
		return TurnResult{Text: "summary " + text}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
	}}
	a := f.adapter(t, drv)
	if err := a.RunOnce(t.Context()); err != nil || len(h.completeCalls) != 1 {
		t.Fatalf("plan: %v %+v", err, h.failCalls)
	}
	w.PlanRef = h.completeCalls[0].PlanRef
	w.PlanRevision = 2
	f.turns = nil
	if err := a.RunOnce(t.Context()); err != nil || len(f.resolves) != 1 {
		t.Fatalf("build: %v %+v", err, f.resolves)
	}
	pin := w.Pin()
	pin.SummaryRef = f.resolves[0].Outputs["report"]
	restored, err := a.codingContext(t.Context(), pin, []string{f.kv("ref " + text)}, nil)
	if err != nil || !utf8.ValidString(restored) || len(restored) > maxPromptBlobBytes || !strings.Contains(restored, "ref 界") {
		t.Fatalf("restore: %v, %d bytes", err, len(restored))
	}
	for _, key := range []string{pin.PlanRef, pin.SummaryRef} {
		data := f.kvStore[key]
		if !utf8.Valid(data) || len(data) > maxCodingDocumentBytes || !strings.HasSuffix(string(data), "[truncated]\n") || !strings.Contains(restored, string(data)) {
			t.Fatalf("unrestorable document %s (%d bytes)", key, len(data))
		}
	}
}

func (s crashStore) SaveAction(ctx context.Context, r ActionRecord) error {
	if r.Stage == s.stage {
		return errors.New("crash")
	}
	return s.StateStore.SaveAction(ctx, r)
}

func TestCodingCrashRecovery(t *testing.T) {
	for _, stage := range []string{ActionStagePushIntent, ActionStagePushed, ActionStageOutputsReady} {
		t.Run(stage, func(t *testing.T) {
			f := newCodingFixture(t)
			drv := &fakeDriver{name: "codex", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
			}}
			a := f.adapter(t, drv)
			a.store = crashStore{f.store, stage}
			if err := a.RunOnce(t.Context()); err == nil || !strings.Contains(err.Error(), "crash") {
				t.Fatalf("missing crash: %v %+v", err, f.resolves)
			}
			if stage == ActionStagePushIntent {
				if gitTest(t, f.remote, "branch", "--list", "work/t1") != "" {
					t.Fatal("push without intent")
				}
				return
			}
			before := gitTest(t, f.remote, "rev-parse", f.w.WorkRef)
			if err := f.adapter(t, drv).RunOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(drv.reqs) != 1 || len(f.resolves) != 1 || gitTest(t, f.remote, "rev-parse", f.w.WorkRef) != before {
				t.Fatal("replayed provider or Git")
			}
			if stage == ActionStagePushed && f.resolves[0].Decision != "fail" || stage == ActionStageOutputsReady && f.resolves[0].Outputs["sha"] != before {
				t.Fatal(f.resolves)
			}
		})
	}
}

func TestCodingRefusals(t *testing.T) {
	for _, failure := range []string{"wrong_repo", "missing_object", "missing_context", "wrong_digest", "lease_loss", "unassigned"} {
		t.Run(failure, func(t *testing.T) {
			f := newCodingFixture(t)
			switch failure {
			case "wrong_repo":
				f.w.Repository = "other"
			case "missing_object":
				f.w.BaseCommit = strings.Repeat("b", 40)
				f.w.CheckoutCommit = f.w.BaseCommit
				f.inboxItems[0].Subject.Fields[3].Value = f.w.BaseCommit
			case "missing_context":
				f.w.References = []string{"kv:sha256:" + strings.Repeat("c", 64)}
			case "wrong_digest":
				key := f.kv("data")
				f.w.References = []string{key}
				f.kvStore[key] = []byte("wrong")
			case "unassigned":
				f.executions["e1"].Actions[0].Assignment = "service/other"
			}
			drv := &fakeDriver{name: "claude", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				if failure != "lease_loss" {
					t.Fatal("provider called")
				}
				gitTest(t, f.seed, "push", "origin", f.w.BaseCommit+":"+f.w.WorkRef)
				return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
			}}
			if err := f.adapter(t, drv).RunOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if failure == "unassigned" {
				if len(f.resolves) != 0 {
					t.Fatal("answered other service")
				}
				return
			}
			if len(f.resolves) != 1 || f.resolves[0].Decision != "fail" {
				t.Fatal(f.resolves)
			}
			if failure == "lease_loss" && gitTest(t, f.remote, "rev-parse", f.w.WorkRef) != f.w.BaseCommit {
				t.Fatal("overwrote competing tip")
			}
		})
	}
}

func TestCodingAssignmentChangesDuringTurn(t *testing.T) {
	f := newCodingFixture(t)
	drv := &fakeDriver{name: "claude", fn: func(_ context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
		f.executions["e1"].Actions[0].Assignment = "service/replacement"
		return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(r.Workdir, "fix"), []byte("ok"), 0600)
	}}
	if err := f.adapter(t, drv).RunOnce(t.Context()); !errors.Is(err, servicekit.ErrStaleVersion) {
		t.Fatal(err)
	}
	if len(f.resolves) != 0 || gitTest(t, f.remote, "branch", "--list", "work/t1") != "" {
		t.Fatal("stale service wrote candidate")
	}
}

func TestCodingColdSHA256AndMissingOrigin(t *testing.T) {
	f := newCodingFixture(t)
	root := filepath.Dir(f.remote)
	gitTest(t, root, "init", "--object-format=sha256", "large")
	repo := filepath.Join(root, "large")
	gitTest(t, repo, "commit", "--allow-empty", "-m", "root")
	sha := gitTest(t, repo, "rev-parse", "HEAD")
	co, err := f.manager.PrepareReadOnly(t.Context(), "large", sha, "turn")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = co.Cleanup() }()
	ws, err := NewReadOnlyWorkspace(co.Dir, sha)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ws.GitDiff(t.Context(), "", ""); err != nil {
		t.Fatal(err)
	}
	if err = os.Rename(repo, repo+"-offline"); err != nil {
		t.Fatal(err)
	}
	if _, err = f.manager.PrepareReadOnly(t.Context(), "large", sha, "turn"); err == nil {
		t.Fatal("restored offline origin from local cache")
	}
}
