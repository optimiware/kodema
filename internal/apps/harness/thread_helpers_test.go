package harness

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

func TestParseGitDiffNumstat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		input       string
		wantFiles   int
		wantAdded   int
		wantDeleted int
	}{
		{
			name:        "empty diff",
			input:       "",
			wantFiles:   0,
			wantAdded:   0,
			wantDeleted: 0,
		},
		{
			name:        "normal files",
			input:       "12\t3\tinternal/app.go\n42\t0\tinternal/new.go\n0\t15\tinternal/old.go\n",
			wantFiles:   3,
			wantAdded:   54,
			wantDeleted: 18,
		},
		{
			name:        "binary files counted with zero line counts",
			input:       "-\t-\tassets/logo.png\n5\t2\tREADME.md\n-\t-\tassets/icon.ico\n",
			wantFiles:   3,
			wantAdded:   5,
			wantDeleted: 2,
		},
		{
			name:        "renames and CRLF line endings",
			input:       "4\t2\tsrc/{old.go => new.go}\r\n0\t0\ta.txt => b.txt\r\n\r\n",
			wantFiles:   2,
			wantAdded:   4,
			wantDeleted: 2,
		},
		{
			name:        "malformed lines ignored safely",
			input:       "not-a-numstat-line\n-1\t2\tneg.go\nabc\tdef\tbad.go\n3\t1\tgood.go\n",
			wantFiles:   1,
			wantAdded:   3,
			wantDeleted: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			files, added, deleted := ParseGitDiffNumstat(tc.input)
			if files != tc.wantFiles || added != tc.wantAdded || deleted != tc.wantDeleted {
				t.Fatalf("ParseGitDiffNumstat() = (%d, %d, %d), want (%d, %d, %d)",
					files, added, deleted, tc.wantFiles, tc.wantAdded, tc.wantDeleted)
			}
		})
	}
}

func TestGitWorktreeCommitAndPushPopulatesDiffStats(t *testing.T) {
	t.Parallel()

	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}

	tmpDir := t.TempDir()
	remoteRoot := filepath.Join(tmpDir, "remotes")
	originBare := filepath.Join(remoteRoot, "org", "repo.git")
	seedDir := filepath.Join(tmpDir, "seed")
	stateDir := filepath.Join(tmpDir, "state")

	if err := os.MkdirAll(filepath.Dir(originBare), 0o700); err != nil {
		t.Fatalf("mkdir remote parent: %v", err)
	}
	if err := os.MkdirAll(seedDir, 0o700); err != nil {
		t.Fatalf("mkdir seed: %v", err)
	}

	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test Author",
			"GIT_AUTHOR_EMAIL=test@example.invalid",
			"GIT_COMMITTER_NAME=Test Author",
			"GIT_COMMITTER_EMAIL=test@example.invalid",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}

	if err := os.MkdirAll(originBare, 0o700); err != nil {
		t.Fatalf("mkdir bare repo: %v", err)
	}
	runGit(originBare, "init", "--bare")
	runGit(seedDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(seedDir, "hello.txt"), []byte("line1\nline2\nline3\n"), 0o600); err != nil {
		t.Fatalf("write seed file: %v", err)
	}
	runGit(seedDir, "add", "-A")
	runGit(seedDir, "commit", "-m", "initial commit")
	baseSHA := runGit(seedDir, "rev-parse", "HEAD")
	runGit(seedDir, "remote", "add", "origin", originBare)
	runGit(seedDir, "push", "origin", "HEAD:refs/heads/main")

	gitExec, err := servicekit.NewOSGitExecutor(servicekit.OSGitExecutorConfig{})
	if err != nil {
		t.Fatalf("NewOSGitExecutor: %v", err)
	}
	mgr, err := NewGitWorktreeManager(GitWorktreeConfig{
		RemoteBaseURL:  "file://" + remoteRoot,
		StateDirectory: stateDir,
		Executor:       gitExec,
	})
	if err != nil {
		t.Fatalf("NewGitWorktreeManager: %v", err)
	}

	ctx := context.Background()
	checkout, err := mgr.Prepare(ctx, "org/repo.git", "task-diff-1", "refs/heads/main")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if checkout.BaseCommit != baseSHA {
		t.Fatalf("checkout.BaseCommit = %q, want %q", checkout.BaseCommit, baseSHA)
	}

	// Push with no changes yet -> BaseCommit == Candidate, zero diff stats.
	noopRes, err := mgr.CommitAndPush(ctx, checkout, "noop")
	if err != nil {
		t.Fatalf("CommitAndPush (noop): %v", err)
	}
	if noopRes.Committed {
		t.Fatalf("noopRes.Committed = true, want false")
	}
	if noopRes.BaseCommit != baseSHA || noopRes.Candidate != baseSHA {
		t.Fatalf("noopRes commits = (base=%q, candidate=%q), want both %q", noopRes.BaseCommit, noopRes.Candidate, baseSHA)
	}
	if noopRes.FilesChanged != 0 || noopRes.LinesAdded != 0 || noopRes.LinesDeleted != 0 {
		t.Fatalf("noopRes stats = (%d, %d, %d), want (0, 0, 0)", noopRes.FilesChanged, noopRes.LinesAdded, noopRes.LinesDeleted)
	}

	// Modify text file (-1, +2), add new text file (+3), add binary file (0/0).
	if err := os.WriteFile(filepath.Join(checkout.WorktreePath, "hello.txt"), []byte("line1\nline2-updated\nline3\nline4\n"), 0o600); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(checkout.WorktreePath, "added.txt"), []byte("a\nb\nc\n"), 0o600); err != nil {
		t.Fatalf("write added.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(checkout.WorktreePath, "blob.bin"), []byte{0x00, 0x01, 0x02, 0xff, 0xfe}, 0o600); err != nil {
		t.Fatalf("write blob.bin: %v", err)
	}

	pushRes, err := mgr.CommitAndPush(ctx, checkout, "apply diff stats test changes")
	if err != nil {
		t.Fatalf("CommitAndPush: %v", err)
	}
	if !pushRes.Committed {
		t.Fatalf("pushRes.Committed = false, want true")
	}
	if pushRes.BaseCommit != baseSHA {
		t.Fatalf("pushRes.BaseCommit = %q, want %q", pushRes.BaseCommit, baseSHA)
	}
	if pushRes.Candidate == "" || pushRes.Candidate == baseSHA {
		t.Fatalf("pushRes.Candidate = %q, want new commit SHA != %q", pushRes.Candidate, baseSHA)
	}
	if pushRes.FilesChanged != 3 || pushRes.LinesAdded != 5 || pushRes.LinesDeleted != 1 {
		t.Fatalf("pushRes stats = (files=%d, added=%d, deleted=%d), want (3, 5, 1)",
			pushRes.FilesChanged, pushRes.LinesAdded, pushRes.LinesDeleted)
	}
}

type fakeGitExecFunc func(ctx context.Context, cmd servicekit.GitCommand) (servicekit.GitCommandResult, error)

func (f fakeGitExecFunc) Run(ctx context.Context, cmd servicekit.GitCommand) (servicekit.GitCommandResult, error) {
	return f(ctx, cmd)
}

func TestGitWorktreeCommitAndPushNumstatFailureIsBestEffort(t *testing.T) {
	t.Parallel()

	stateDir := t.TempDir()
	baseSHA := strings.Repeat("a", 40)
	headSHA := strings.Repeat("b", 40)

	var seenDiff bool
	execFn := fakeGitExecFunc(func(_ context.Context, cmd servicekit.GitCommand) (servicekit.GitCommandResult, error) {
		argsStr := strings.Join(cmd.Args, " ")
		switch {
		case strings.Contains(argsStr, "status --porcelain"):
			return servicekit.GitCommandResult{ExitCode: 0}, nil
		case strings.Contains(argsStr, "rev-parse HEAD"):
			return servicekit.GitCommandResult{ExitCode: 0, Stdout: []byte(headSHA + "\n")}, nil
		case strings.Contains(argsStr, "push --porcelain"):
			return servicekit.GitCommandResult{ExitCode: 0}, nil
		case strings.Contains(argsStr, "diff --numstat"):
			seenDiff = true
			return servicekit.GitCommandResult{ExitCode: 128, Stderr: []byte("fatal: bad object")}, errors.New("diff failed")
		default:
			return servicekit.GitCommandResult{ExitCode: 0}, nil
		}
	})

	mgr, err := NewGitWorktreeManager(GitWorktreeConfig{
		RemoteBaseURL:  "file://" + stateDir,
		StateDirectory: stateDir,
		Executor:       execFn,
	})
	if err != nil {
		t.Fatalf("NewGitWorktreeManager: %v", err)
	}

	repo := "org/repo.git"
	threadID := "task-best-effort"
	checkout := WorktreeCheckout{
		Repository:   repo,
		ThreadID:     threadID,
		Branch:       "refs/heads/work/" + threadID,
		WorktreePath: filepath.Join(mgr.worktreesDir, safeRepoSlug(repo), threadID),
		BaseCommit:   baseSHA,
	}

	res, err := mgr.CommitAndPush(context.Background(), checkout, "test")
	if err != nil {
		t.Fatalf("CommitAndPush returned error on numstat failure: %v", err)
	}
	if !seenDiff {
		t.Fatalf("expected git diff --numstat to be invoked")
	}
	if res.BaseCommit != baseSHA || res.Candidate != headSHA {
		t.Fatalf("res commits = (base=%q, candidate=%q), want (%q, %q)", res.BaseCommit, res.Candidate, baseSHA, headSHA)
	}
	if res.FilesChanged != 0 || res.LinesAdded != 0 || res.LinesDeleted != 0 {
		t.Fatalf("res stats = (%d, %d, %d), want (0, 0, 0)", res.FilesChanged, res.LinesAdded, res.LinesDeleted)
	}
}

func TestThreadRoutingQuietByDefaultAndMentionBoundaries(t *testing.T) {
	t.Parallel()

	t.Run("FrameAddressesService mentions and body boundaries", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name      string
			frame     api.ThreadFrame
			serviceID string
			want      bool
		}{
			{
				name:      "exact mention",
				frame:     api.ThreadFrame{Mentions: []string{"web"}},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "service prefix mention",
				frame:     api.ThreadFrame{Mentions: []string{"service/web"}},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "at mention",
				frame:     api.ThreadFrame{Mentions: []string{"@web"}},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "serviceID normalized when passed with service prefix",
				frame:     api.ThreadFrame{Mentions: []string{"web"}},
				serviceID: "service/web",
				want:      true,
			},
			{
				name:      "body at mention with trailing period",
				frame:     api.ThreadFrame{Body: "Please check this @web."},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "body at mention in parens",
				frame:     api.ThreadFrame{Body: "cc (@web) for review"},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "prefix boundary rejects @web2",
				frame:     api.ThreadFrame{Body: "Hey @web2 please handle this"},
				serviceID: "web",
				want:      false,
			},
			{
				name:      "prefix boundary rejects @web-api and @web_v2",
				frame:     api.ThreadFrame{Body: "Ask @web-api or @web_v2"},
				serviceID: "web",
				want:      false,
			},
			{
				name:      "email does not trigger mention",
				frame:     api.ThreadFrame{Body: "contact alice@web.example for info"},
				serviceID: "web",
				want:      false,
			},
			{
				name:      "scans past prefix mismatch to later exact mention",
				frame:     api.ThreadFrame{Body: "@web2 handed off to @web: take over"},
				serviceID: "web",
				want:      true,
			},
			{
				name:      "empty service ID never matches",
				frame:     api.ThreadFrame{Mentions: []string{"web"}, Body: "@web"},
				serviceID: "",
				want:      false,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				if got := FrameAddressesService(tc.frame, tc.serviceID); got != tc.want {
					t.Fatalf("FrameAddressesService(%+v, %q) = %v, want %v", tc.frame, tc.serviceID, got, tc.want)
				}
			})
		}
	})

	t.Run("ShouldIncludeInMemory", func(t *testing.T) {
		t.Parallel()
		for _, kind := range []string{
			api.ThreadKindChat,
			api.ThreadKindPrompt,
			api.ThreadKindAgent,
			api.ThreadKindDiff,
			api.ThreadKindCI,
			api.ThreadKindDecision,
		} {
			if !ShouldIncludeInMemory(api.ThreadFrame{Kind: kind}) {
				t.Fatalf("ShouldIncludeInMemory(%q) = false, want true", kind)
			}
		}
		for _, kind := range []string{api.ThreadLiveKindDelta, api.ThreadLiveKindPresence, api.ThreadLiveKindActivity, "", "unknown"} {
			if ShouldIncludeInMemory(api.ThreadFrame{Kind: kind}) {
				t.Fatalf("ShouldIncludeInMemory(%q) = true, want false", kind)
			}
		}
	})
}

func TestClassifyControlIntent(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		frame      api.ThreadFrame
		serviceID  string
		turnID     string
		wantIntent ControlIntent
		wantBody   string
	}{
		{
			name: "server-authorized steer for matching target and turn",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "  use table-driven tests instead  ",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-1",
					"intent":          "steer",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentSteer,
			wantBody:   "use table-driven tests instead",
		},
		{
			name: "server-authorized pause for matching target and turn",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "hold off until CI is green\n",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-1",
					"intent":          "PAUSE",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentPause,
			wantBody:   "hold off until CI is green",
		},
		{
			name: "untrusted human meta.intent rejected",
			frame: api.ThreadFrame{
				Kind:     api.ThreadKindPrompt,
				Author:   "human/alice",
				Mentions: []string{"service/coder"},
				Body:     "/steer do something else",
				Meta:     map[string]string{"intent": "steer"},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "forged service author rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "service/other",
				Body:   "stop now",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-1",
					"intent":          "pause",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "forged execution author rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "execution/exec-1",
				Body:   "steer",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-1",
					"intent":          "steer",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "untargeted system frame rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "pause all",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_turn_id": "turn-1",
					"intent":          "pause",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "wrong target service rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "pause reviewer",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/reviewer",
					"control_turn_id": "turn-1",
					"intent":          "pause",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "stale turn id rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "stale steer",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-old",
					"intent":          "steer",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "quoted command in body rejected",
			frame: api.ThreadFrame{
				Kind:     api.ThreadKindChat,
				Author:   "human/alice",
				Mentions: []string{"service/coder"},
				Body:     "> /pause @service/coder please stop",
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
		{
			name: "unknown intent rejected",
			frame: api.ThreadFrame{
				Kind:   api.ThreadKindDecision,
				Author: "system",
				Body:   "unknown",
				Meta: map[string]string{
					"system_event":    "turn.control",
					"control_target":  "service/coder",
					"control_turn_id": "turn-1",
					"intent":          "cancel_all",
				},
			},
			serviceID:  "coder",
			turnID:     "turn-1",
			wantIntent: IntentNone,
			wantBody:   "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotIntent, gotBody := ClassifyControlIntentForTurn(tc.frame, tc.serviceID, tc.turnID)
			if gotIntent != tc.wantIntent || gotBody != tc.wantBody {
				t.Fatalf("ClassifyControlIntentForTurn() = (%q, %q), want (%q, %q)",
					gotIntent, gotBody, tc.wantIntent, tc.wantBody)
			}
		})
	}
}

func TestBuildThreadMemoryContext(t *testing.T) {
	t.Parallel()

	t.Run("empty and non-renderable frames return empty string", func(t *testing.T) {
		t.Parallel()
		if got := BuildThreadMemoryContext(nil, 0); got != "" {
			t.Fatalf("expected empty string for nil frames, got %q", got)
		}
		frames := []api.ThreadFrame{
			{Seq: 1, Kind: api.ThreadKindChat, Author: "user/a", Body: "   "},
			{Seq: 2, Kind: api.ThreadLiveKindDelta, Author: "service/x", Body: "ephemeral"},
		}
		if got := BuildThreadMemoryContext(frames, 1024); got != "" {
			t.Fatalf("expected empty string for non-renderable frames, got %q", got)
		}
	})

	t.Run("keeps newest frames in chronological order within budget", func(t *testing.T) {
		t.Parallel()
		frames := []api.ThreadFrame{
			{Seq: 1, Kind: api.ThreadKindChat, Author: "user/alice", Body: "oldest message one that should be dropped"},
			{Seq: 2, Kind: api.ThreadKindPrompt, Author: "user/bob", Body: "middle prompt two that should be dropped"},
			{Seq: 3, Kind: api.ThreadKindDiff, Author: "service/coder", Refs: []string{"commit://abcdef123456"}, Meta: map[string]string{"files": "2"}},
			{Seq: 4, Kind: api.ThreadKindAgent, Author: "service/coder", Body: "newest agent reply with token=sk-secret1234567890123456"},
		}

		budget := 210
		got := BuildThreadMemoryContext(frames, budget)
		if got == "" {
			t.Fatalf("expected non-empty context")
		}
		if len(got) > budget {
			t.Fatalf("len(got) = %d exceeds budget %d:\n%s", len(got), budget, got)
		}
		if !strings.HasPrefix(got, "## Live Thread Room Context\n\n") {
			t.Fatalf("missing markdown header: %q", got)
		}
		if strings.Contains(got, "[seq #1]") || strings.Contains(got, "[seq #2]") {
			t.Fatalf("expected oldest frames to be dropped, got:\n%s", got)
		}
		idx3 := strings.Index(got, "[seq #3]")
		idx4 := strings.Index(got, "[seq #4]")
		if idx3 < 0 || idx4 < 0 || idx3 >= idx4 {
			t.Fatalf("expected seq #3 before seq #4, got:\n%s", got)
		}
		if strings.Contains(got, "sk-secret1234567890123456") {
			t.Fatalf("secret leaked in memory context: %q", got)
		}
		if !strings.Contains(got, "[REDACTED]") {
			t.Fatalf("expected redaction marker in memory context: %q", got)
		}
	})

	t.Run("truncates oversized single frame cleanly on UTF-8 boundaries", func(t *testing.T) {
		t.Parallel()
		// 4-byte emojis repeated to exceed budget.
		body := strings.Repeat("🚀", 200)
		frames := []api.ThreadFrame{
			{Seq: 7, Kind: api.ThreadKindChat, Author: "user/alice", Body: body},
		}

		budget := 120
		got := BuildThreadMemoryContext(frames, budget)
		if len(got) > budget {
			t.Fatalf("len(got) = %d exceeds budget %d", len(got), budget)
		}
		if !utf8.ValidString(got) {
			t.Fatalf("truncated memory context is not valid UTF-8")
		}
		if !strings.Contains(got, "[seq #7] chat (user/alice):") {
			t.Fatalf("missing frame prefix in %q", got)
		}
		if !strings.HasSuffix(got, "...") {
			t.Fatalf("expected ellipsis suffix in truncated context, got %q", got)
		}
	})
}

func TestDeltaCoalescerCoalescingSplittingRedactionAndLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("coalesces burst redacts split secrets and flushes cleanly on Close", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var published []api.ThreadPublishRequest

		c := NewDeltaCoalescer(DeltaCoalescerConfig{
			FlushInterval: 50 * time.Millisecond,
			Meta: map[string]string{
				"execution_id": "exec-1",
				"note":         "Authorization: Bearer supersecretvalue1234",
			},
			Publish: func(_ context.Context, req api.ThreadPublishRequest) error {
				if err := req.Validate(true); err != nil {
					t.Errorf("published delta failed Validate(true): %v", err)
				}
				mu.Lock()
				published = append(published, req)
				mu.Unlock()
				return nil
			},
		})

		// Push a burst with a secret split across adjacent tokens.
		c.Push("Step 1: ")
		c.Push("using key sk-abcdefghijklmnop")
		c.Push("qrstuvwxyz done.")

		if err := c.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		// Repeated Close and post-Close Push must be no-ops.
		c.Push("ignored after close")
		if err := c.Close(context.Background()); err != nil {
			t.Fatalf("second Close: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(published) != 1 {
			t.Fatalf("expected 1 coalesced delta frame, got %d: %+v", len(published), published)
		}
		got := published[0]
		if got.Kind != api.ThreadLiveKindDelta {
			t.Fatalf("Kind = %q, want %q", got.Kind, api.ThreadLiveKindDelta)
		}
		if strings.Contains(got.Body, "sk-abcdefghijklmnopqrstuvwxyz") {
			t.Fatalf("secret leaked in delta body: %q", got.Body)
		}
		if !strings.Contains(got.Body, "[REDACTED]") {
			t.Fatalf("expected redacted placeholder in body: %q", got.Body)
		}
		if strings.Contains(got.Meta["note"], "supersecretvalue1234") {
			t.Fatalf("secret leaked in delta meta: %+v", got.Meta)
		}
		if got.Meta["execution_id"] != "exec-1" {
			t.Fatalf("Meta[execution_id] = %q, want exec-1", got.Meta["execution_id"])
		}
	})

	t.Run("splits oversized UTF-8 and JSON-heavy payloads within live wire limits", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		var published []api.ThreadPublishRequest

		c := NewDeltaCoalescer(DeltaCoalescerConfig{
			FlushInterval: time.Hour, // manual flush only
			MaxChunkBytes: MaxDeltaChunkBytes,
			Meta:          map[string]string{"mode": "implement"},
			Publish: func(_ context.Context, req api.ThreadPublishRequest) error {
				if err := req.Validate(true); err != nil {
					t.Errorf("published delta chunk failed Validate(true): %v", err)
				}
				mu.Lock()
				published = append(published, req)
				mu.Unlock()
				return nil
			},
		})
		defer func() { _ = c.Close(context.Background()) }()

		// Mix multi-byte runes and characters that expand when JSON-escaped (\n, ").
		payload := strings.Repeat("日本語\"line\"\n", 1500)
		c.Push(payload)
		if err := c.Flush(context.Background()); err != nil {
			t.Fatalf("Flush: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(published) < 3 {
			t.Fatalf("expected payload to split into multiple chunks, got %d", len(published))
		}
		var reassembled strings.Builder
		for i, req := range published {
			if !utf8.ValidString(req.Body) {
				t.Fatalf("chunk %d is not valid UTF-8", i)
			}
			if len(req.Body) > MaxDeltaChunkBytes {
				t.Fatalf("chunk %d len = %d > MaxDeltaChunkBytes %d", i, len(req.Body), MaxDeltaChunkBytes)
			}
			reassembled.WriteString(req.Body)
		}
		if reassembled.String() != payload {
			t.Fatalf("reassembled chunks differ from original payload (got %d bytes, want %d bytes)", reassembled.Len(), len(payload))
		}
	})

	t.Run("concurrent Push Flush Close is race-free and stops goroutine", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		var totalBytes int
		c := NewDeltaCoalescer(DeltaCoalescerConfig{
			FlushInterval: 10 * time.Millisecond,
			MaxChunkBytes: 64,
			Publish: func(_ context.Context, req api.ThreadPublishRequest) error {
				mu.Lock()
				totalBytes += len(req.Body)
				mu.Unlock()
				return nil
			},
		})

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					c.Push("token ")
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 10; i++ {
				_ = c.Flush(context.Background())
				time.Sleep(time.Millisecond)
			}
		}()
		wg.Wait()

		if err := c.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		select {
		case <-c.done:
		default:
			t.Fatalf("background goroutine did not stop before Close returned")
		}

		mu.Lock()
		gotBytes := totalBytes
		mu.Unlock()
		wantBytes := 8 * 50 * len("token ")
		if gotBytes != wantBytes {
			t.Fatalf("published %d bytes, want %d bytes", gotBytes, wantBytes)
		}
	})

	t.Run("timer flushes buffered text automatically without explicit Flush", func(t *testing.T) {
		t.Parallel()
		gotCh := make(chan api.ThreadPublishRequest, 4)
		c := NewDeltaCoalescer(DeltaCoalescerConfig{
			FlushInterval: 20 * time.Millisecond,
			Publish: func(_ context.Context, req api.ThreadPublishRequest) error {
				gotCh <- req
				return nil
			},
		})
		defer func() { _ = c.Close(context.Background()) }()

		c.Push("hello ")
		c.Push("world")

		select {
		case req := <-gotCh:
			if req.Body != "hello world" {
				t.Fatalf("timer-flushed Body = %q, want %q", req.Body, "hello world")
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for timer-driven delta flush")
		}
	})

	t.Run("Close returns promptly when Publish hangs until context is cancelled", func(t *testing.T) {
		t.Parallel()

		pubStarted := make(chan struct{}, 1)
		pubDone := make(chan struct{})
		c := NewDeltaCoalescer(DeltaCoalescerConfig{
			FlushInterval: 10 * time.Millisecond,
			MaxChunkBytes: 8,
			Publish: func(pubCtx context.Context, _ api.ThreadPublishRequest) error {
				select {
				case pubStarted <- struct{}{}:
				default:
				}
				defer close(pubDone)
				<-pubCtx.Done()
				return pubCtx.Err()
			},
		})

		// Push enough bytes to trigger an immediate background flush into the hung Publish.
		c.Push("12345678")
		select {
		case <-pubStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for background Publish to start")
		}

		shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		start := time.Now()
		err := c.Close(shortCtx)
		elapsed := time.Since(start)

		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close(shortCtx) err = %v; want context.DeadlineExceeded", err)
		}
		if elapsed > 500*time.Millisecond {
			t.Fatalf("Close(shortCtx) took %v; expected prompt return bounded by shortCtx", elapsed)
		}
		select {
		case <-pubDone:
		default:
			t.Fatal("in-flight Publish did not observe loopCtx cancellation before Close returned")
		}
		select {
		case <-c.done:
		default:
			t.Fatal("background coalescer goroutine did not exit before Close returned")
		}
	})
}

func TestThreadFrameBuilders(t *testing.T) {
	t.Parallel()

	t.Run("BuildPresenceRequest", func(t *testing.T) {
		t.Parallel()
		req := BuildPresenceRequest("thinking", "exec-42", "implement")
		if err := req.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed: %v", err)
		}
		if req.Kind != api.ThreadLiveKindPresence {
			t.Fatalf("Kind = %q, want %q", req.Kind, api.ThreadLiveKindPresence)
		}
		if req.Meta["status"] != "thinking" || req.Meta["execution_id"] != "exec-42" || req.Meta["mode"] != "implement" {
			t.Fatalf("unexpected Meta: %+v", req.Meta)
		}

		// Redacts secrets in meta fields.
		redacted := BuildPresenceRequest("token=sk-secret1234567890123456", "exec-42", "chat")
		if err := redacted.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed on redacted presence: %v", err)
		}
		if strings.Contains(redacted.Meta["status"], "sk-secret1234567890123456") {
			t.Fatalf("secret leaked in presence meta: %+v", redacted.Meta)
		}
	})

	t.Run("BuildDiffRequest", func(t *testing.T) {
		t.Parallel()
		baseSHA := strings.Repeat("1", 40)
		headSHA := strings.Repeat("2", 40)
		req := BuildDiffRequest("refs/heads/work/task-9", baseSHA, headSHA, 3, 45, 12, "diff:exec-1:act-1")
		if err := req.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed: %v", err)
		}
		if req.Kind != api.ThreadKindDiff {
			t.Fatalf("Kind = %q, want %q", req.Kind, api.ThreadKindDiff)
		}
		if req.ID != "diff:exec-1:act-1" {
			t.Fatalf("ID = %q, want diff:exec-1:act-1", req.ID)
		}
		if len(req.Refs) != 1 || req.Refs[0] != "commit://"+headSHA {
			t.Fatalf("Refs = %v, want [commit://%s]", req.Refs, headSHA)
		}
		if req.Meta["branch"] != "refs/heads/work/task-9" ||
			req.Meta["base"] != baseSHA ||
			req.Meta["head"] != headSHA ||
			req.Meta["files"] != "3" ||
			req.Meta["added"] != "45" ||
			req.Meta["deleted"] != "12" {
			t.Fatalf("unexpected Meta: %+v", req.Meta)
		}
		if !strings.Contains(req.Body, "+45/-12") || !strings.Contains(req.Body, "3 files changed") {
			t.Fatalf("unexpected diff body: %q", req.Body)
		}
	})

	t.Run("BuildAgentRequest converts KV ref redacts secrets and bounds body", func(t *testing.T) {
		t.Parallel()
		digest := strings.Repeat("a", 64)
		canonicalKey := api.KVKeyPrefix + digest
		wantURI := api.ThreadKVURIPrefix + digest

		// Oversized multi-byte UTF-8 body with embedded secret.
		hugeBody := "Authorization: Bearer supersecret987654321\n" + strings.Repeat("界", 20000)
		req := BuildAgentRequest(hugeBody, canonicalKey, ModeImplement, "sess-123", "agent:exec-1:act-1")
		if err := req.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed: %v", err)
		}
		if req.Kind != api.ThreadKindAgent {
			t.Fatalf("Kind = %q, want %q", req.Kind, api.ThreadKindAgent)
		}
		if req.ID != "agent:exec-1:act-1" {
			t.Fatalf("ID = %q, want agent:exec-1:act-1", req.ID)
		}
		if len(req.Body) > api.ThreadMaxBodyBytes {
			t.Fatalf("len(req.Body) = %d > ThreadMaxBodyBytes %d", len(req.Body), api.ThreadMaxBodyBytes)
		}
		if !utf8.ValidString(req.Body) {
			t.Fatalf("req.Body is not valid UTF-8")
		}
		if strings.Contains(req.Body, "supersecret987654321") {
			t.Fatalf("secret leaked in agent body")
		}
		if !strings.Contains(req.Body, "[REDACTED]") {
			t.Fatalf("expected redacted secret in agent body")
		}
		if len(req.Refs) != 1 || req.Refs[0] != wantURI {
			t.Fatalf("Refs = %v, want [%s]", req.Refs, wantURI)
		}
		if req.Meta["mode"] != string(ModeImplement) || req.Meta["session_id"] != "sess-123" {
			t.Fatalf("unexpected Meta: %+v", req.Meta)
		}

		// Invalid KV key is omitted from Refs; NUL bytes are stripped cleanly.
		req2 := BuildAgentRequest("hello\x00world", "not-a-kv-key", ModeChat, "sess-2", "")
		if err := req2.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed on req2: %v", err)
		}
		if len(req2.Refs) != 0 {
			t.Fatalf("expected empty Refs for invalid KV key, got %v", req2.Refs)
		}
		if req2.Body != "helloworld" {
			t.Fatalf("req2.Body = %q, want helloworld", req2.Body)
		}

		// Pathological JSON-escaping body (every byte expands to 2 bytes in JSON) still passes Validate(false).
		jsonHeavy := strings.Repeat("\n", api.ThreadMaxBodyBytes)
		req3 := BuildAgentRequest(jsonHeavy, canonicalKey, ModeImplement, "sess-3", "agent:heavy")
		if err := req3.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed on JSON-heavy body: %v", err)
		}

		// Optional AgentTurnStats populates execution_id, duration_ms, tool_count, and command_count.
		req4 := BuildAgentRequest("Done", canonicalKey, ModeImplement, "sess-4", "agent:stats", AgentTurnStats{
			ExecutionID:  "exec-stats-1",
			DurationMs:   1250,
			ToolCount:    5,
			CommandCount: 2,
		})
		if err := req4.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed on req4: %v", err)
		}
		if req4.Meta["mode"] != string(ModeImplement) ||
			req4.Meta["session_id"] != "sess-4" ||
			req4.Meta["execution_id"] != "exec-stats-1" ||
			req4.Meta["duration_ms"] != "1250" ||
			req4.Meta["tool_count"] != "5" ||
			req4.Meta["command_count"] != "2" {
			t.Fatalf("unexpected stats Meta: %+v", req4.Meta)
		}
		if len(req4.Meta) > api.ThreadMaxMetaEntries {
			t.Fatalf("len(req4.Meta) = %d > ThreadMaxMetaEntries %d", len(req4.Meta), api.ThreadMaxMetaEntries)
		}

		// Negative stats clamp to 0 and secrets in execution_id are redacted.
		req5 := BuildAgentRequest("Done", "", ModeChat, "sess-5", "agent:clamp", AgentTurnStats{
			ExecutionID:  "exec-sk-secret1234567890abcdef",
			DurationMs:   -10,
			ToolCount:    -1,
			CommandCount: -2,
		})
		if err := req5.Validate(false); err != nil {
			t.Fatalf("Validate(false) failed on req5: %v", err)
		}
		if req5.Meta["duration_ms"] != "0" || req5.Meta["tool_count"] != "0" || req5.Meta["command_count"] != "0" {
			t.Fatalf("negative stats did not clamp to 0: %+v", req5.Meta)
		}
		if strings.Contains(req5.Meta["execution_id"], "sk-secret1234567890abcdef") {
			t.Fatalf("secret leaked in execution_id meta: %+v", req5.Meta)
		}
	})

	t.Run("BuildActivityRequest redacts secrets bounds body and validates", func(t *testing.T) {
		t.Parallel()

		req := BuildActivityRequest(ActivityFrameInput{
			ExecutionID: "exec-act-1",
			ActionID:    "act-1",
			Mode:        ModeChat,
			Phase:       "tool_use",
			Tool:        "bash",
			ToolID:      "call-7",
			Status:      "running",
			Seq:         3,
			Detail:      "go test ./internal/apps/harness/...",
		})
		if err := req.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed: %v", err)
		}
		if req.Kind != api.ThreadLiveKindActivity {
			t.Fatalf("Kind = %q, want %q", req.Kind, api.ThreadLiveKindActivity)
		}
		wantMeta := map[string]string{
			"execution_id": "exec-act-1",
			"action_id":    "act-1",
			"mode":         "chat",
			"phase":        "tool_use",
			"tool":         "bash",
			"tool_id":      "call-7",
			"status":       "running",
			"seq":          "3",
		}
		for k, want := range wantMeta {
			if got := req.Meta[k]; got != want {
				t.Fatalf("Meta[%q] = %q, want %q (all meta: %+v)", k, got, want, req.Meta)
			}
		}
		if req.Body != "go test ./internal/apps/harness/..." {
			t.Fatalf("Body = %q, want command preview", req.Body)
		}

		// Oversized multi-byte UTF-8 body with secrets and NUL bytes is redacted, truncated to <= 2 KiB, and valid UTF-8.
		secretBody := "Authorization: Bearer supersecret987654321\x00 " + strings.Repeat("🚀", 800)
		reqHuge := BuildActivityRequest(ActivityFrameInput{
			ExecutionID: "exec-1",
			ActionID:    "act-1",
			Mode:        ModeImplement,
			Phase:       "tool_use",
			Tool:        "token=sk-secrettool1234567890abcd",
			ToolID:      "id-hturn.0123456789abcdef0123456789abcdef",
			Status:      "running",
			Seq:         1,
			Detail:      secretBody,
		})
		if err := reqHuge.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed on oversized activity: %v", err)
		}
		if len(reqHuge.Body) > MaxActivityBodyBytes {
			t.Fatalf("len(reqHuge.Body) = %d > MaxActivityBodyBytes %d", len(reqHuge.Body), MaxActivityBodyBytes)
		}
		if !utf8.ValidString(reqHuge.Body) {
			t.Fatalf("reqHuge.Body is not valid UTF-8")
		}
		if !strings.HasSuffix(reqHuge.Body, "...") {
			t.Fatalf("expected ellipsis suffix on truncated activity body, got tail %q", reqHuge.Body[len(reqHuge.Body)-16:])
		}
		if strings.Contains(reqHuge.Body, "supersecret987654321") {
			t.Fatalf("secret leaked in activity body: %q", reqHuge.Body)
		}
		if !strings.Contains(reqHuge.Body, "[REDACTED]") {
			t.Fatalf("expected redaction placeholder in activity body: %q", reqHuge.Body)
		}
		if strings.Contains(reqHuge.Meta["tool"], "sk-secrettool1234567890abcd") {
			t.Fatalf("secret leaked in tool meta: %+v", reqHuge.Meta)
		}
		if strings.Contains(reqHuge.Meta["tool_id"], "0123456789abcdef0123456789abcdef") {
			t.Fatalf("secret leaked in tool_id meta: %+v", reqHuge.Meta)
		}

		// Pathological JSON-escaping body (6x expansion per byte) and oversized meta still obey api.ThreadMaxLiveBytes.
		reqEsc := BuildActivityRequest(ActivityFrameInput{
			ExecutionID: strings.Repeat("\x1b", 600),
			ActionID:    strings.Repeat("\x1b", 600),
			Mode:        ModeFix,
			Phase:       "error",
			Tool:        strings.Repeat("\x1b", 600),
			ToolID:      strings.Repeat("\x1b", 600),
			Status:      "error",
			Seq:         9,
			Detail:      strings.Repeat("\x1b", 3000),
		})
		if err := reqEsc.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed on JSON-heavy activity frame: %v", err)
		}
		if !utf8.ValidString(reqEsc.Body) {
			t.Fatalf("reqEsc.Body is not valid UTF-8")
		}
		encoded, err := json.Marshal(reqEsc)
		if err != nil {
			t.Fatalf("json.Marshal(reqEsc): %v", err)
		}
		if len(encoded) > api.ThreadMaxLiveBytes {
			t.Fatalf("encoded live activity = %d bytes > ThreadMaxLiveBytes %d", len(encoded), api.ThreadMaxLiveBytes)
		}

		// Empty optional fields (tool, tool_id, seq <= 0) are cleanly omitted.
		reqMinimal := BuildActivityRequest(ActivityFrameInput{
			ExecutionID: "exec-min",
			ActionID:    "act-min",
			Mode:        ModePlan,
			Phase:       "progress",
			Status:      "running",
			Detail:      "analyzing architecture",
		})
		if err := reqMinimal.Validate(true); err != nil {
			t.Fatalf("Validate(true) failed on minimal activity frame: %v", err)
		}
		for _, absent := range []string{"tool", "tool_id", "seq"} {
			if _, exists := reqMinimal.Meta[absent]; exists {
				t.Fatalf("expected Meta[%q] to be omitted, got %+v", absent, reqMinimal.Meta)
			}
		}
	})
}

func TestBuildTranscriptStatsStepsCapAndRedaction(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	steps := make([]TranscriptStep, 0, MaxTranscriptSteps+35)
	for i := 1; i <= MaxTranscriptSteps+35; i++ {
		steps = append(steps, TranscriptStep{
			Seq:    i,
			Phase:  "tool_use",
			Tool:   "bash",
			ToolID: "call-sk-secret1234567890abcdef",
			Detail: "export API_KEY=sk-stepsecret1234567890abcdef && go test ./...",
			Status: "running",
			TS:     now.Format(time.RFC3339),
		})
	}

	tr := buildTranscript("codex", now, transcriptInput{
		ExecutionID:  "exec-tr-1",
		ActionID:     "act-tr-1",
		ThreadID:     "thread-tr-1",
		Mode:         ModeChat,
		SessionID:    "sess-tr-1",
		Prompt:       "Inspect tests",
		Response:     "All tests pass",
		Status:       TurnStatusCompleted,
		DurationMs:   2345,
		ToolCount:    235,
		CommandCount: 120,
		Steps:        steps,
	})

	if tr.DurationMs != 2345 || tr.ToolCount != 235 || tr.CommandCount != 120 {
		t.Fatalf("unexpected transcript metrics: duration=%d tools=%d commands=%d", tr.DurationMs, tr.ToolCount, tr.CommandCount)
	}
	if len(tr.Steps) != MaxTranscriptSteps {
		t.Fatalf("len(tr.Steps) = %d; want cap %d", len(tr.Steps), MaxTranscriptSteps)
	}
	raw, err := json.Marshal(tr)
	if err != nil {
		t.Fatalf("json.Marshal(tr): %v", err)
	}
	encoded := string(raw)
	for _, secret := range []string{"sk-secret1234567890abcdef", "sk-stepsecret1234567890abcdef"} {
		if strings.Contains(encoded, secret) {
			t.Fatalf("transcript JSON leaked secret %q: %s", secret, encoded)
		}
	}
	for _, field := range []string{`"duration_ms":2345`, `"tool_count":235`, `"command_count":120`, `"steps":[`} {
		if !strings.Contains(encoded, field) {
			t.Fatalf("transcript JSON missing %s", field)
		}
	}
}

func TestIsCommandTool(t *testing.T) {
	t.Parallel()

	cases := []struct {
		tool string
		want bool
	}{
		{"bash", true},
		{"Bash", true},
		{"  SHELL  ", true},
		{"exec", true},
		{"run_command", true},
		{"sandbox_exec", true},
		{"command_execution", true},
		{"sandbox.bash", true},
		{"mcp__sandbox__bash", true},
		{"sandbox_bash", true},
		{"sandbox/shell", true},
		{"sandbox:exec", true},
		{"Read", false},
		{"read_file", false},
		{"Edit", false},
		{"sandbox.read_file", false},
		{"bash_helper", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := isCommandTool(tc.tool); got != tc.want {
			t.Errorf("isCommandTool(%q) = %v, want %v", tc.tool, got, tc.want)
		}
	}
}
