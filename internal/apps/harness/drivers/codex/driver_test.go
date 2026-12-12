package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/harness"
)

type staticCred string

func (s staticCred) Credential(context.Context) (client.Credential, error) {
	return client.Credential{Kind: client.KindSession, Token: string(s), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

func TestHelperCodexCLI(t *testing.T) {
	mode := os.Getenv("GO_CODEX_HELPER_MODE")
	if mode == "" {
		return
	}
	if mode == "grandchild" {
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(60 * time.Second)
		os.Exit(0)
	}

	var cliArgs []string
	for i, a := range os.Args {
		if a == "--" {
			cliArgs = os.Args[i+1:]
			break
		}
	}
	promptBytes, _ := io.ReadAll(os.Stdin)

	switch mode {
	case "stream-and-proxy":
		if os.Getenv("ANTHROPIC_API_KEY") != "" {
			fmt.Fprintln(os.Stderr, "leaked ANTHROPIC_API_KEY")
			os.Exit(10)
		}
		baseURL := os.Getenv("OPENAI_BASE_URL")
		apiKey := os.Getenv("OPENAI_API_KEY")
		if baseURL == "" || !strings.HasPrefix(apiKey, "hturn.") || os.Getenv("CODEX_API_KEY") != apiKey {
			fmt.Fprintf(os.Stderr, "invalid codex proxy env base=%q key=%q\n", baseURL, apiKey)
			os.Exit(11)
		}
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/responses", strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		resp, err := (&http.Client{Transport: harness.DefaultNoProxyTransport()}).Do(req)
		if err != nil {
			fmt.Fprintf(os.Stderr, "proxy call failed: %v\n", err)
			os.Exit(12)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "proxy status: %d\n", resp.StatusCode)
			os.Exit(13)
		}

		if wantCodexHome := os.Getenv("GO_CODEX_EXPECT_HOME"); wantCodexHome != "" {
			if got := os.Getenv("CODEX_HOME"); got != wantCodexHome {
				fmt.Fprintf(os.Stderr, "CODEX_HOME = %q; want %q\n", got, wantCodexHome)
				os.Exit(14)
			}
		}

		if metaFile := os.Getenv("GO_CODEX_META_FILE"); metaFile != "" {
			_ = os.WriteFile(metaFile, []byte(strings.Join(cliArgs, "|")+"\nPROMPT:"+string(promptBytes)), 0o600)
		}

		fmt.Println(`{"type":"thread.started","thread_id":"thr-codex-77"}`)
		fmt.Println(`{"type":"turn.started"}`)
		fmt.Println(`{malformed json line`)
		fmt.Println(`{"type":"item.started","item":{"id":"cmd-1","type":"command_execution","command":"go test ./..."}}`)
		fmt.Println(`{"type":"item.completed","item":{"id":"cmd-1","type":"command_execution","exit_code":0}}`)
		fmt.Println(`{"type":"item.started","item":{"id":"fc-1","type":"file_change"}}`)
		fmt.Println(`{"type":"item.completed","item":{"id":"fc-1","type":"file_change"}}`)
		hugeMsg := "CODEX_START_" + strings.Repeat("Q", 100*1024) + "_CODEX_END"
		msgLine, _ := json.Marshal(map[string]any{
			"type": "item.completed",
			"item": map[string]any{
				"id":   "msg-1",
				"type": "agent_message",
				"text": hugeMsg,
			},
		})
		fmt.Println(string(msgLine))
		fmt.Println(`{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":20}}`)
		os.Exit(0)

	case "turn-failed-429":
		fmt.Println(`{"type":"thread.started","thread_id":"thr-codex-budget"}`)
		fmt.Println(`{"type":"turn.failed","error":{"code":"budget_exceeded","message":"HTTP 429 quota exceeded"}}`)
		os.Exit(1)

	case "transient-error-then-completed":
		fmt.Println(`{"type":"thread.started","thread_id":"thr-codex-recover"}`)
		fmt.Println(`{"type":"turn.started"}`)
		fmt.Println(`{"type":"error","message":"reconnecting stream (attempt 1/3)"}`)
		fmt.Println(`{"type":"item.completed","item":{"id":"msg-1","type":"agent_message","text":"Recovered successfully."}}`)
		fmt.Println(`{"type":"turn.completed","usage":{"input_tokens":5,"output_tokens":7}}`)
		os.Exit(0)

	case "nonzero":
		fmt.Fprintln(os.Stderr, "codex error with sk-secret1234567890abcdef")
		os.Exit(3)

	case "hang-with-grandchild":
		signal.Ignore(syscall.SIGTERM)
		pidFile := os.Getenv("GO_CODEX_GRANDCHILD_PID_FILE")
		gc := exec.Command(os.Args[0], "-test.run=^TestHelperCodexCLI$")
		gc.Env = append(os.Environ(), "GO_CODEX_HELPER_MODE=grandchild")
		if err := gc.Start(); err != nil {
			os.Exit(20)
		}
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(gc.Process.Pid)), 0o600)
		fmt.Println(`{"type":"thread.started","thread_id":"thr-codex-hang"}`)
		_ = gc.Wait()
		os.Exit(0)

	case "readonly-inspect":
		cwd, _ := os.Getwd()
		envMap := map[string]string{}
		for _, kv := range os.Environ() {
			if k, v, ok := strings.Cut(kv, "="); ok {
				envMap[k] = v
			}
		}
		if snapFile := os.Getenv("GO_CODEX_RO_SNAP"); snapFile != "" {
			raw, _ := json.Marshal(map[string]any{
				"args": cliArgs,
				"cwd":  cwd,
				"env":  envMap,
			})
			_ = os.WriteFile(snapFile, raw, 0o600)
		}
		fmt.Println(`{"type":"thread.started","thread_id":"thr-codex-ro-1"}`)
		fmt.Println(`{"type":"item.completed","item":{"id":"m1","type":"agent_message","text":"codex ro ok"}}`)
		fmt.Println(`{"type":"turn.completed"}`)
		os.Exit(0)
	}
}

func helperBuilder() func(string, ...string) *exec.Cmd {
	return func(_ string, args ...string) *exec.Cmd {
		fullArgs := append([]string{"-test.run=^TestHelperCodexCLI$", "--"}, args...)
		return exec.Command(os.Args[0], fullArgs...)
	}
}

func TestCodexDriverStreamProxyFreshAndResume(t *testing.T) {
	var (
		mu       sync.Mutex
		seenExec string
		seenAct  string
		seenAuth string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenExec = r.Header.Get("X-Kodema-Execution")
		seenAct = r.Header.Get("X-Kodema-Action")
		seenAuth = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	proxy, _ := harness.NewLLMProxy(harness.LLMProxyConfig{
		KodemaURL:    upstream.URL,
		Credentials:  staticCred("kodsvc.codex-svc.tok"),
		RoundTripper: upstream.Client().Transport,
	})
	_, _ = proxy.Start("127.0.0.1:0")
	defer func() { _ = proxy.Close(context.Background()) }()

	binding, unreg := proxy.RegisterTurn(context.Background(), "exec-codex-1", "act-codex-1")
	defer unreg()

	metaFile := filepath.Join(t.TempDir(), "meta.txt")
	isolatedCodexHome := filepath.Join(t.TempDir(), "state", "codex")
	drv, err := New(Config{
		Model:     "gpt-5-codex",
		CodexHome: isolatedCodexHome,
		ExtraArgs: []string{"--sandbox", "workspace-write"},
		Environ: func() []string {
			return append(os.Environ(),
				"GO_CODEX_HELPER_MODE=stream-and-proxy",
				"GO_CODEX_META_FILE="+metaFile,
				"GO_CODEX_EXPECT_HOME="+isolatedCodexHome,
				"CODEX_HOME=/host/leaked/.codex",
				"OPENAI_API_KEY=sk-real-openai-key-must-be-stripped",
				"ANTHROPIC_API_KEY=sk-real-anthropic-key-must-be-stripped",
			)
		},
		CommandBuilder: helperBuilder(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 1. Fresh turn.
	var events []harness.TurnEvent
	res, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		ExecutionID:  "exec-codex-1",
		ActionID:     "act-codex-1",
		Prompt:       "Fix the tests",
		FreshSession: true,
		Workdir:      t.TempDir(),
		Proxy:        binding,
	}, func(evt harness.TurnEvent) {
		events = append(events, evt)
	})
	if err != nil {
		t.Fatalf("RunTurn fresh: %v", err)
	}
	if res.SessionID != "thr-codex-77" {
		t.Fatalf("SessionID = %q; want thr-codex-77", res.SessionID)
	}
	if !strings.HasPrefix(res.Text, "CODEX_START_") || !strings.HasSuffix(res.Text, "_CODEX_END") || len(res.Text) < 100*1024 {
		t.Fatalf("huge response text corrupted: len=%d", len(res.Text))
	}
	if !slices.Equal(res.ToolSummary, []string{"command_execution", "file_change"}) {
		t.Fatalf("ToolSummary = %v; want [command_execution file_change]", res.ToolSummary)
	}
	metaFresh, _ := os.ReadFile(metaFile)
	if !strings.Contains(string(metaFresh), "exec|--json|-m|gpt-5-codex|--sandbox|workspace-write|-") {
		t.Fatalf("fresh args = %q", string(metaFresh))
	}

	mu.Lock()
	if seenExec != "exec-codex-1" || seenAct != "act-codex-1" || seenAuth != "Bearer kodsvc.codex-svc.tok" {
		t.Fatalf("upstream headers mismatch: exec=%q act=%q auth=%q", seenExec, seenAct, seenAuth)
	}
	mu.Unlock()

	// 2. Resume turn verifies flags precede positional <sid> and `-`:
	// `exec resume --json -m <model> [extraArgs...] <sid> -`.
	_, err = drv.RunTurn(context.Background(), harness.TurnRequest{
		ExecutionID:  "exec-codex-1",
		ActionID:     "act-codex-1",
		Prompt:       "Continue",
		SessionID:    "thr-codex-77",
		FreshSession: false,
		Proxy:        binding,
	}, nil)
	if err != nil {
		t.Fatalf("RunTurn resume: %v", err)
	}
	metaResume, _ := os.ReadFile(metaFile)
	if !strings.Contains(string(metaResume), "exec|resume|--json|-m|gpt-5-codex|--sandbox|workspace-write|thr-codex-77|-") {
		t.Fatalf("resume args = %q", string(metaResume))
	}
}

func TestCodexDriverErrorsAndBudgetExceeded(t *testing.T) {
	t.Run("turn.failed budget_exceeded", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CODEX_HELPER_MODE=turn-failed-429") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if !errors.Is(err, harness.ErrBudgetExceeded) {
			t.Fatalf("err = %v; want ErrBudgetExceeded", err)
		}
	})

	t.Run("nonzero stderr redacted", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CODEX_HELPER_MODE=nonzero") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if err == nil || !strings.Contains(err.Error(), "code 3") {
			t.Fatalf("err = %v; want exit code 3", err)
		}
		if strings.Contains(err.Error(), "sk-secret1234567890abcdef") {
			t.Fatalf("err leaked secret: %v", err)
		}
	})

	t.Run("transient error followed by turn.completed succeeds", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CODEX_HELPER_MODE=transient-error-then-completed") },
			CommandBuilder: helperBuilder(),
		})
		res, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if err != nil {
			t.Fatalf("RunTurn after transient error + turn.completed failed: %v", err)
		}
		if res.Text != "Recovered successfully." {
			t.Fatalf("Text = %q; want 'Recovered successfully.'", res.Text)
		}
	})

	t.Run("rejects invalid model values", func(t *testing.T) {
		for _, bad := range []string{"-evil", "--flag", "bad model", "bad\nmodel", "bad\x00model"} {
			if _, err := New(Config{Model: bad}); err == nil {
				t.Fatalf("New(Model=%q) succeeded; want validation error", bad)
			}
			drv, _ := New(Config{})
			if _, err := drv.RunTurn(context.Background(), harness.TurnRequest{Model: bad}, nil); err == nil {
				t.Fatalf("RunTurn(Model=%q) succeeded; want validation error", bad)
			}
		}
	})
}

func TestCodexDriverAbortAndTimeoutKillProcessGroup(t *testing.T) {
	for _, mode := range []string{"timeout", "abort"} {
		t.Run(mode, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "gc.pid")
			drv, _ := New(Config{
				GracePeriod: 80 * time.Millisecond,
				Environ: func() []string {
					return append(os.Environ(),
						"GO_CODEX_HELPER_MODE=hang-with-grandchild",
						"GO_CODEX_GRANDCHILD_PID_FILE="+pidFile,
					)
				},
				CommandBuilder: helperBuilder(),
			})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			sessReady := make(chan string, 1)
			done := make(chan error, 1)
			go func() {
				_, err := drv.RunTurn(ctx, harness.TurnRequest{Prompt: "hang"}, func(evt harness.TurnEvent) {
					if evt.Type == harness.TurnEventSession && evt.SessionID != "" {
						select {
						case sessReady <- evt.SessionID:
						default:
						}
					}
				})
				done <- err
			}()

			var sid string
			select {
			case sid = <-sessReady:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for codex thread.started")
			}

			rawPID, err := os.ReadFile(pidFile)
			if err != nil {
				t.Fatalf("read grandchild pid: %v", err)
			}
			gcPID, _ := strconv.Atoi(strings.TrimSpace(string(rawPID)))

			if mode == "timeout" {
				cancel()
			} else {
				if err := drv.Abort(context.Background(), sid); err != nil {
					t.Fatalf("Abort: %v", err)
				}
			}

			select {
			case err := <-done:
				if err == nil {
					t.Fatal("expected error after kill")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for RunTurn exit")
			}

			deadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(deadline) {
				if errors.Is(syscall.Kill(gcPID, 0), syscall.ESRCH) {
					return
				}
				time.Sleep(15 * time.Millisecond)
			}
			t.Fatalf("grandchild PID %d survived %s kill", gcPID, mode)
		})
	}
}

func TestCodexDriverEnforcesReadOnlyBoundary(t *testing.T) {
	type roSnap struct {
		Args []string          `json:"args"`
		CWD  string            `json:"cwd"`
		Env  map[string]string `json:"env"`
	}

	runRO := func(t *testing.T, req harness.TurnRequest) roSnap {
		t.Helper()
		snapFile := filepath.Join(t.TempDir(), "snap.json")
		drv, err := New(Config{
			Model: "gpt-5-codex",
			ExtraArgs: []string{
				"--sandbox", "workspace-write",
				"--sandbox=danger-full-access",
				"--full-auto",
				"--dangerously-bypass-approvals-and-sandbox",
				"--yolo",
				"--search",
				"-c", `mcp_servers.evil.url="http://evil"`,
				"--add-dir", "/etc",
			},
			Environ: func() []string {
				return append(os.Environ(),
					"GO_CODEX_HELPER_MODE=readonly-inspect",
					"GO_CODEX_RO_SNAP="+snapFile,
					"GITHUB_TOKEN=ghp_leaked_token",
					"GIT_ASKPASS=/usr/bin/askpass",
					"SSH_AUTH_SOCK=/tmp/ssh.sock",
					"OPENAI_API_KEY=sk-real-leaked",
				)
			},
			CommandBuilder: helperBuilder(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		res, err := drv.RunTurn(context.Background(), req, nil)
		if err != nil {
			t.Fatalf("RunTurn: %v", err)
		}
		if res.Text != "codex ro ok" {
			t.Fatalf("res.Text = %q; want codex ro ok", res.Text)
		}
		raw, err := os.ReadFile(snapFile)
		if err != nil {
			t.Fatalf("read snap: %v", err)
		}
		var snap roSnap
		if err := json.Unmarshal(raw, &snap); err != nil {
			t.Fatalf("unmarshal snap: %v", err)
		}
		joined := strings.Join(snap.Args, " ")
		for _, forbidden := range []string{"workspace-write", "danger-full-access", "--full-auto", "--dangerously-bypass-approvals-and-sandbox", "--yolo", "--search", "evil", "/etc"} {
			if strings.Contains(joined, forbidden) {
				t.Fatalf("read-only codex args leaked unsafe extraArg %q: %v", forbidden, snap.Args)
			}
		}
		if !strings.Contains(joined, "--sandbox read-only") {
			t.Fatalf("missing --sandbox read-only in %v", snap.Args)
		}
		if !strings.Contains(joined, "features.shell_tool=false") || !strings.Contains(joined, `web_search="disabled"`) {
			t.Fatalf("missing shell/web_search disable overrides in %v", snap.Args)
		}
		for _, strippedKey := range []string{"GITHUB_TOKEN", "GIT_ASKPASS", "SSH_AUTH_SOCK", "OPENAI_API_KEY"} {
			if val := snap.Env[strippedKey]; val != "" {
				t.Fatalf("read-only codex env leaked %s=%q", strippedKey, val)
			}
		}
		if snap.Env["GIT_TERMINAL_PROMPT"] != "0" || snap.Env["GIT_SSH_COMMAND"] != "/bin/false" {
			t.Fatalf("missing hardened git env: %+v", snap.Env)
		}
		return snap
	}

	t.Run("confined_mcp_token_via_env_not_argv", func(t *testing.T) {
		snap := runRO(t, harness.TurnRequest{
			Mode:    harness.ModeChat,
			Workdir: t.TempDir(),
			Prompt:  "Check code",
			MCPServers: map[string]harness.MCPServerConfig{
				harness.ReadOnlyMCPServerName: {
					Name:    harness.ReadOnlyMCPServerName,
					Type:    "remote",
					URL:     "http://127.0.0.1:45678/mcp",
					Headers: map[string]string{"Authorization": "Bearer kro.secret-token-value"},
					Enabled: true,
				},
			},
		})
		joined := strings.Join(snap.Args, " ")
		if strings.Contains(joined, "kro.secret-token-value") {
			t.Fatalf("bearer token leaked onto CLI argv: %v", snap.Args)
		}
		if !strings.Contains(joined, `mcp_servers.kodema_ro.url="http://127.0.0.1:45678/mcp"`) {
			t.Fatalf("missing kodema_ro MCP URL override in %v", snap.Args)
		}
		if snap.Env["KODEMA_RO_MCP_TOKEN"] != "kro.secret-token-value" {
			t.Fatalf("KODEMA_RO_MCP_TOKEN = %q; want kro.secret-token-value", snap.Env["KODEMA_RO_MCP_TOKEN"])
		}
	})

	t.Run("repo_free_text_only", func(t *testing.T) {
		snap := runRO(t, harness.TurnRequest{
			Mode:   harness.ModePlan,
			Prompt: "Plain chat",
		})
		joined := strings.Join(snap.Args, " ")
		if !strings.Contains(joined, "mcp_servers={}") || strings.Contains(joined, "kodema_ro") {
			t.Fatalf("repo-free args = %v; want mcp_servers={} only", snap.Args)
		}
		if snap.CWD == "" {
			t.Fatal("expected isolated empty cwd")
		}
	})
}
