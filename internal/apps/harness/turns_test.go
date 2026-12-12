package harness

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
)

func TestReadOnlyWorkspaceConfinementSymlinksAndPinnedGit(t *testing.T) {
	t.Parallel()

	// Plain chat without Git works cleanly.
	noRepo, err := NewReadOnlyWorkspace("", "")
	if err != nil {
		t.Fatalf("NewReadOnlyWorkspace empty: %v", err)
	}
	if noRepo.HasRepository() {
		t.Fatal("empty workspace should report HasRepository() == false")
	}

	// Build a temporary Git repo with an escaping symlink and a secret outside the root.
	outsideDir := t.TempDir()
	secretFile := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretFile, []byte("TOP_SECRET_CREDENTIAL"), 0o600); err != nil {
		t.Fatalf("write outside secret: %v", err)
	}

	repoDir := t.TempDir()
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "hello.go"), []byte("package main\n// token=sk-secret12345678901234567890\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatalf("write hello.go: %v", err)
	}
	runGit("add", "hello.go")
	runGit("commit", "-m", "commit 1")
	pinnedSHA := runGit("rev-parse", "HEAD")

	// Advance HEAD AFTER pinning (simulating a concurrent writer advancing the ref!).
	if err := os.WriteFile(filepath.Join(repoDir, "later.txt"), []byte("writer advanced ref\n"), 0o644); err != nil {
		t.Fatalf("write later.txt: %v", err)
	}
	runGit("add", "later.txt")
	runGit("commit", "-m", "commit 2")

	// Create an escaping symlink inside the workspace.
	if err := os.Symlink(secretFile, filepath.Join(repoDir, "escape.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	ws, err := NewReadOnlyWorkspace(repoDir, pinnedSHA)
	if err != nil {
		t.Fatalf("NewReadOnlyWorkspace: %v", err)
	}

	// 1. Confined ReadFile succeeds and redacts secrets.
	content, err := ws.ReadFile("hello.go", 4096)
	if err != nil {
		t.Fatalf("ReadFile(hello.go): %v", err)
	}
	if strings.Contains(content, "sk-secret12345678901234567890") {
		t.Fatalf("ReadFile leaked unredacted secret: %s", content)
	}

	// 2. Escaping symlink, parent traversal, absolute path, and .git/config MUST ALL FAIL!
	for _, bad := range []string{"escape.txt", "../secret.txt", secretFile, ".git/config", ".git/HEAD"} {
		if _, err := ws.ReadFile(bad, 4096); err == nil {
			t.Fatalf("ReadFile(%q) unexpectedly succeeded; must be refused", bad)
		}
	}

	// 3. Glob & Grep work inside root and skip escaping symlinks and .git.
	matches, err := ws.Glob("*.go", 50)
	if err != nil || len(matches) != 1 || matches[0] != "hello.go" {
		t.Fatalf("Glob(*.go) = (%v, %v); want [hello.go]", matches, err)
	}
	grepHits, err := ws.Grep("func main", 50)
	if err != nil || len(grepHits) != 1 {
		t.Fatalf("Grep = (%v, %v); want 1 hit", grepHits, err)
	}

	// 4. GitLog sees strictly the pinned commit (NOT commit 2 from the concurrent writer!).
	logOut, err := ws.GitLog(context.Background(), 10)
	if err != nil {
		t.Fatalf("GitLog: %v", err)
	}
	if !strings.Contains(logOut, "commit 1") || strings.Contains(logOut, "commit 2") {
		t.Fatalf("GitLog = %q; must see pinned commit 1 and NOT later commit 2", logOut)
	}
}

func TestDriverReadOnlyPolicyAllSupportedDrivers(t *testing.T) {
	t.Parallel()
	for _, drv := range []string{"opencode", "claude", "codex", "pi"} {
		if got := DriverReadOnlyPolicy(drv); got != ReadOnlyPolicyConfinedTools {
			t.Fatalf("DriverReadOnlyPolicy(%q) = %q; want confined_tools", drv, got)
		}
	}
	if got := DriverReadOnlyPolicy("custom-text-driver"); got != ReadOnlyPolicyTextOnly {
		t.Fatalf("DriverReadOnlyPolicy(custom) = %q; want text_only", got)
	}
}

func TestBuildDisposableTurnPromptExcludesLaterQueuedPrompts(t *testing.T) {
	t.Parallel()
	frames := []api.ThreadFrame{
		{ID: "frm-1", Seq: 1, Kind: api.ThreadKindChat, Author: "human/alice", Body: "First question?"},
		{ID: "frm-2", Seq: 2, Kind: api.ThreadKindChat, Author: "human/alice", Body: "Follow-up question sent while first is running!"},
		{ID: "turn-reply:t1", Seq: 3, Kind: api.ThreadKindAgent, Author: "service/coder", Body: "Answer to first question.", Meta: map[string]string{"reply_to_frame_id": "frm-1"}},
	}

	// Prompt for Turn 1 (initiating frame frm-1) MUST NOT see later queued prompt frm-2!
	p1 := BuildDisposableTurnPrompt(api.TurnView{
		TurnID:  "t1",
		FrameID: "frm-1",
		Mode:    "chat",
		Prompt:  "First question?",
	}, "Fix CI", "Check auth", frames[:2])
	if strings.Contains(p1, "Follow-up question") {
		t.Fatalf("Turn 1 prompt leaked later queued prompt frm-2:\n%s", p1)
	}

	// Prompt for Turn 2 (initiating frame frm-2) MUST see Turn 1's completed answer!
	p2 := BuildDisposableTurnPrompt(api.TurnView{
		TurnID:  "t2",
		FrameID: "frm-2",
		Mode:    "chat",
		Prompt:  "Follow-up question sent while first is running!",
	}, "Fix CI", "Check auth", frames)
	if !strings.Contains(p2, "Answer to first question.") {
		t.Fatalf("Turn 2 prompt missing prior completed answer:\n%s", p2)
	}
}

func TestLoopbackProxyDisposableTurnForwardsExclusiveTurnHeaders(t *testing.T) {
	t.Parallel()
	var gotTurn, gotClaim, gotExec, gotAction string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTurn = r.Header.Get("X-Kodema-Turn")
		gotClaim = r.Header.Get("X-Kodema-Turn-Claim")
		gotExec = r.Header.Get("X-Kodema-Execution")
		gotAction = r.Header.Get("X-Kodema-Action")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	}))
	defer upstream.Close()

	proxy, err := NewLLMProxy(LLMProxyConfig{
		KodemaURL:           upstream.URL,
		Credentials:         staticCredSource{token: "kodsvc.coder.test"},
		RequirePerTurnToken: true,
	})
	if err != nil {
		t.Fatalf("NewLLMProxy: %v", err)
	}
	origin, err := proxy.Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = proxy.Close(context.Background()) }()

	binding, unregister := proxy.RegisterDisposableTurn(context.Background(), "turn-99", "kodturn.secretclaim0123456789abcdef0123456789abcdef")
	defer unregister()

	req, _ := http.NewRequest(http.MethodPost, origin+binding.TurnPrefix+"/llm/openai/v1/responses", strings.NewReader(`{"model":"gpt-5.4"}`))
	req.Header.Set("Authorization", "Bearer "+binding.Token)
	// Attempt to spoof execution/turn headers from driver side — proxy MUST strip them!
	req.Header.Set("X-Kodema-Execution", "exec-spoofed")
	req.Header.Set("X-Kodema-Turn", "turn-spoofed")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy call: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d; want 200", resp.StatusCode)
	}
	if gotTurn != "turn-99" || gotClaim != "kodturn.secretclaim0123456789abcdef0123456789abcdef" {
		t.Fatalf("forwarded turn headers = (%q, %q)", gotTurn, gotClaim)
	}
	if gotExec != "" || gotAction != "" {
		t.Fatalf("disposable turn leaked execution headers (%q, %q)", gotExec, gotAction)
	}
}

type staticCredSource struct {
	token string
}

func (s staticCredSource) Credential(_ context.Context) (client.Credential, error) {
	return client.Credential{Kind: client.KindSession, Token: s.token, ExpiresAt: time.Now().Add(time.Hour)}, nil
}
