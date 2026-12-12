package pi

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

func TestHelperPiCLI(t *testing.T) {
	mode := os.Getenv("GO_PI_HELPER_MODE")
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
		baseURL := os.Getenv("ANTHROPIC_BASE_URL")
		apiKey := os.Getenv("ANTHROPIC_API_KEY")
		if baseURL == "" || !strings.HasPrefix(apiKey, "hturn.") || os.Getenv("PI_API_KEY") != apiKey {
			fmt.Fprintf(os.Stderr, "invalid pi proxy env base=%q key=%q\n", baseURL, apiKey)
			os.Exit(11)
		}
		if strings.Contains(os.Getenv("OPENAI_API_KEY"), "real") || strings.Contains(os.Getenv("GEMINI_API_KEY"), "real") {
			fmt.Fprintln(os.Stderr, "leaked real upstream API key")
			os.Exit(12)
		}
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/messages", strings.NewReader(`{}`))
		req.Header.Set("X-Api-Key", apiKey)
		resp, err := (&http.Client{Transport: harness.DefaultNoProxyTransport()}).Do(req)
		if err != nil {
			fmt.Fprintf(os.Stderr, "proxy call failed: %v\n", err)
			os.Exit(13)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "proxy status: %d\n", resp.StatusCode)
			os.Exit(14)
		}

		if os.Getenv("PI_CODING_AGENT_DIR") != "" {
			fmt.Fprintln(os.Stderr, "leaked PI_CODING_AGENT_DIR")
			os.Exit(15)
		}
		if os.Getenv("GEMINI_API_KEY") != apiKey {
			fmt.Fprintf(os.Stderr, "invalid GEMINI_API_KEY=%q want %q\n", os.Getenv("GEMINI_API_KEY"), apiKey)
			os.Exit(16)
		}
		if agentDirFile := os.Getenv("GO_PI_AGENT_DIR_SNAPSHOT"); agentDirFile != "" {
			var agentDir string
			for i := 0; i < len(cliArgs)-1; i++ {
				if cliArgs[i] == "--agent-dir" {
					agentDir = cliArgs[i+1]
					break
				}
			}
			modelsBytes, err := os.ReadFile(filepath.Join(agentDir, "models.json"))
			if err != nil {
				fmt.Fprintf(os.Stderr, "read models.json in %q: %v\n", agentDir, err)
				os.Exit(17)
			}
			snap, _ := json.Marshal(map[string]string{
				"agentDir":   agentDir,
				"modelsJSON": string(modelsBytes),
			})
			_ = os.WriteFile(agentDirFile, snap, 0o600)
		}

		if metaFile := os.Getenv("GO_PI_META_FILE"); metaFile != "" {
			_ = os.WriteFile(metaFile, []byte(strings.Join(cliArgs, "|")+"\nPROMPT:"+string(promptBytes)), 0o600)
		}

		fmt.Println(`{"type":"session","id":"pi-emitted-1"}`)
		fmt.Println(`not json garbage`)
		fmt.Println(`{"type":"tool_execution_start","toolName":"bash","toolCallId":"tc-1"}`)
		fmt.Println(`{"type":"tool_execution_end","toolName":"bash","toolCallId":"tc-1","isError":false}`)
		fmt.Println(`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Hello "}}`)
		hugeText := "PI_START_" + strings.Repeat("P", 105*1024) + "_PI_END"
		msgEnd, _ := json.Marshal(map[string]any{
			"type": "message_end",
			"message": map[string]any{
				"role": "assistant",
				"content": []map[string]any{
					{"type": "toolCall", "id": "tc-1", "name": "bash"},
					{"type": "toolCall", "id": "tc-2", "name": "write"},
					{"type": "text", "text": hugeText},
				},
			},
		})
		fmt.Println(string(msgEnd))
		os.Exit(0)

	case "budget-429":
		fmt.Println(`{"type":"error","message":"HTTP 429: budget_exceeded"}`)
		os.Exit(1)

	case "stop-reason-error-empty-msg":
		fmt.Println(`{"type":"message_end","message":{"role":"assistant","stopReason":"error","content":[]}}`)
		os.Exit(0)

	case "stop-reason-aborted-empty-msg":
		fmt.Println(`{"type":"message_end","message":{"role":"assistant","stopReason":"aborted","content":[]}}`)
		os.Exit(0)

	case "agent-end-aborted-empty-msg":
		fmt.Println(`{"type":"agent_end","messages":[{"role":"assistant","stopReason":"aborted","content":[]}]}`)
		os.Exit(0)

	case "nonzero":
		fmt.Fprintln(os.Stderr, "pi crashed with password=topsecretpassword")
		os.Exit(9)

	case "hang-with-grandchild":
		signal.Ignore(syscall.SIGTERM)
		pidFile := os.Getenv("GO_PI_GRANDCHILD_PID_FILE")
		gc := exec.Command(os.Args[0], "-test.run=^TestHelperPiCLI$")
		gc.Env = append(os.Environ(), "GO_PI_HELPER_MODE=grandchild")
		if err := gc.Start(); err != nil {
			os.Exit(20)
		}
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(gc.Process.Pid)), 0o600)
		fmt.Println(`{"type":"session","id":"pi-hang-emitted"}`)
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
		if snapFile := os.Getenv("GO_PI_RO_SNAP"); snapFile != "" {
			raw, _ := json.Marshal(map[string]any{
				"args": cliArgs,
				"cwd":  cwd,
				"env":  envMap,
			})
			_ = os.WriteFile(snapFile, raw, 0o600)
		}
		fmt.Println(`{"type":"session","id":"pi-ro-1"}`)
		fmt.Println(`{"type":"result","result":"pi ro ok"}`)
		os.Exit(0)
	}
}

func helperBuilder() func(string, ...string) *exec.Cmd {
	return func(_ string, args ...string) *exec.Cmd {
		fullArgs := append([]string{"-test.run=^TestHelperPiCLI$", "--"}, args...)
		return exec.Command(os.Args[0], fullArgs...)
	}
}

func TestPiDriverStreamProxySessionFileAndLongLines(t *testing.T) {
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
		Credentials:  staticCred("kodsvc.pi-svc.tok"),
		RoundTripper: upstream.Client().Transport,
	})
	_, _ = proxy.Start("127.0.0.1:0")
	defer func() { _ = proxy.Close(context.Background()) }()

	binding, unreg := proxy.RegisterTurn(context.Background(), "exec-pi-1", "act-pi-1")
	defer unreg()

	sessionDir := filepath.Join(t.TempDir(), "sessions")
	metaFile := filepath.Join(t.TempDir(), "meta.txt")
	agentSnapFile := filepath.Join(t.TempDir(), "agent-snap.json")
	drv, err := New(Config{
		SessionDir: sessionDir,
		Model:      "claude-sonnet-4-5",
		Provider:   "anthropic",
		Environ: func() []string {
			return append(os.Environ(),
				"GO_PI_HELPER_MODE=stream-and-proxy",
				"GO_PI_META_FILE="+metaFile,
				"GO_PI_AGENT_DIR_SNAPSHOT="+agentSnapFile,
				"PI_CODING_AGENT_DIR=/host/leaked/.pi/agent",
				"ANTHROPIC_API_KEY=sk-ant-real-key-stripped",
				"OPENAI_API_KEY=sk-openai-real-key-stripped",
				"GEMINI_API_KEY=AIza-real-key-stripped",
			)
		},
		CommandBuilder: helperBuilder(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 1. Fresh turn generates a session ID and passes --session <sessionDir>/<sid>.jsonl,
	// plus --agent-dir <ephemeral> and --offline.
	var events []harness.TurnEvent
	res1, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		ExecutionID:  "exec-pi-1",
		ActionID:     "act-pi-1",
		Prompt:       "Analyze repo",
		FreshSession: true,
		Workdir:      t.TempDir(),
		Proxy:        binding,
	}, func(evt harness.TurnEvent) {
		events = append(events, evt)
	})
	if err != nil {
		t.Fatalf("RunTurn fresh: %v", err)
	}
	if !strings.HasPrefix(res1.SessionID, "pi-") {
		t.Fatalf("SessionID = %q; want pi-*", res1.SessionID)
	}
	if !strings.HasPrefix(res1.Text, "PI_START_") || !strings.HasSuffix(res1.Text, "_PI_END") || len(res1.Text) < 105*1024 {
		t.Fatalf("huge response text corrupted: len=%d", len(res1.Text))
	}
	if !slices.Equal(res1.ToolSummary, []string{"bash", "write"}) {
		t.Fatalf("ToolSummary = %v; want [bash write] (tc-1 deduplicated)", res1.ToolSummary)
	}
	wantSessionPath := filepath.Join(sessionDir, res1.SessionID+".jsonl")
	meta1, _ := os.ReadFile(metaFile)
	if !strings.Contains(string(meta1), "-p|--mode|json|--session|"+wantSessionPath+"|--model|claude-sonnet-4-5|--provider|anthropic|--agent-dir|") ||
		!strings.Contains(string(meta1), "|--offline") {
		t.Fatalf("fresh args = %q", string(meta1))
	}

	// Verify ephemeral agentDir models.json contents and cleanup after RunTurn.
	rawSnap, err := os.ReadFile(agentSnapFile)
	if err != nil {
		t.Fatalf("read agent snapshot: %v", err)
	}
	var snap struct {
		AgentDir   string `json:"agentDir"`
		ModelsJSON string `json:"modelsJSON"`
	}
	if err := json.Unmarshal(rawSnap, &snap); err != nil {
		t.Fatalf("unmarshal agent snapshot: %v", err)
	}
	if snap.AgentDir == "" {
		t.Fatal("expected non-empty ephemeral agentDir")
	}
	if _, err := os.Stat(snap.AgentDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ephemeral agentDir %q was not cleaned up after RunTurn (stat err=%v)", snap.AgentDir, err)
	}
	if strings.Contains(snap.ModelsJSON, "apiKey") {
		t.Fatalf("models.json must omit apiKey so pi resolves per-turn token from env: %s", snap.ModelsJSON)
	}
	var parsedModels struct {
		Providers map[string]struct {
			BaseURL string `json:"baseUrl"`
		} `json:"providers"`
	}
	if err := json.Unmarshal([]byte(snap.ModelsJSON), &parsedModels); err != nil {
		t.Fatalf("unmarshal models.json: %v", err)
	}
	if parsedModels.Providers["anthropic"].BaseURL != binding.AnthropicBaseURL {
		t.Fatalf("anthropic baseUrl = %q; want %q", parsedModels.Providers["anthropic"].BaseURL, binding.AnthropicBaseURL)
	}
	if parsedModels.Providers["openai"].BaseURL != binding.OpenAIBaseURL {
		t.Fatalf("openai baseUrl = %q; want %q", parsedModels.Providers["openai"].BaseURL, binding.OpenAIBaseURL)
	}
	wantGoogleURL := binding.BaseURL + binding.TurnPrefix + "/llm/google/v1beta"
	if parsedModels.Providers["google"].BaseURL != wantGoogleURL {
		t.Fatalf("google baseUrl = %q; want %q", parsedModels.Providers["google"].BaseURL, wantGoogleURL)
	}

	mu.Lock()
	if seenExec != "exec-pi-1" || seenAct != "act-pi-1" || seenAuth != "Bearer kodsvc.pi-svc.tok" {
		t.Fatalf("upstream headers mismatch: exec=%q act=%q auth=%q", seenExec, seenAct, seenAuth)
	}
	mu.Unlock()

	// 2. Resume turn reuses the EXACT same session file path!
	res2, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		ExecutionID:  "exec-pi-1",
		ActionID:     "act-pi-1",
		Prompt:       "Follow up",
		SessionID:    res1.SessionID,
		FreshSession: false,
		Proxy:        binding,
	}, nil)
	if err != nil {
		t.Fatalf("RunTurn resume: %v", err)
	}
	if res2.SessionID != res1.SessionID {
		t.Fatalf("resume SessionID = %q; want %q", res2.SessionID, res1.SessionID)
	}
	meta2, _ := os.ReadFile(metaFile)
	if !strings.Contains(string(meta2), "--session|"+wantSessionPath) {
		t.Fatalf("resume did not pass same session file path: %q", string(meta2))
	}
}

func TestPiDriverErrorsAndBudgetExceeded(t *testing.T) {
	t.Run("budget exceeded", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_PI_HELPER_MODE=budget-429") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if !errors.Is(err, harness.ErrBudgetExceeded) {
			t.Fatalf("err = %v; want ErrBudgetExceeded", err)
		}
	})

	t.Run("nonzero stderr redacted", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_PI_HELPER_MODE=nonzero") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if err == nil || !strings.Contains(err.Error(), "code 9") {
			t.Fatalf("err = %v; want exit code 9", err)
		}
		if strings.Contains(err.Error(), "topsecretpassword") {
			t.Fatalf("err leaked secret: %v", err)
		}
	})

	t.Run("stopReason error with empty errorMessage fails turn", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_PI_HELPER_MODE=stop-reason-error-empty-msg") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
		if err == nil || !strings.Contains(err.Error(), "pi turn stopped with reason: error") {
			t.Fatalf("err = %v; want stopReason error failure", err)
		}
	})

	t.Run("stopReason aborted with empty errorMessage fails turn", func(t *testing.T) {
		for _, mode := range []string{"stop-reason-aborted-empty-msg", "agent-end-aborted-empty-msg"} {
			drv, _ := New(Config{
				Environ:        func() []string { return append(os.Environ(), "GO_PI_HELPER_MODE="+mode) },
				CommandBuilder: helperBuilder(),
			})
			_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "x"}, nil)
			if err == nil || !strings.Contains(err.Error(), "pi turn stopped with reason: aborted") {
				t.Fatalf("mode %s err = %v; want stopReason aborted failure", mode, err)
			}
		}
	})
}

func TestPiDriverValidationAndCustomProviderModelsJSON(t *testing.T) {
	if _, err := New(Config{Provider: "anthropic"}); err == nil || !strings.Contains(err.Error(), "--provider requires --model") {
		t.Fatalf("New(Provider without Model) err = %v; want --provider requires --model", err)
	}
	direct := &Driver{provider: "anthropic"}
	if _, err := direct.RunTurn(context.Background(), harness.TurnRequest{Prompt: "hi"}, nil); err == nil || !strings.Contains(err.Error(), "--provider requires --model") {
		t.Fatalf("RunTurn(Provider without Model) err = %v; want --provider requires --model", err)
	}

	for _, bad := range []string{"-evil", "--flag", "bad model", "bad\nmodel", "bad\x00model"} {
		if _, err := New(Config{Model: bad}); err == nil {
			t.Fatalf("New(Model=%q) succeeded; want validation error", bad)
		}
		if _, err := New(Config{Model: "ok-model", Provider: bad}); err == nil {
			t.Fatalf("New(Provider=%q) succeeded; want validation error", bad)
		}
		drv, _ := New(Config{})
		if _, err := drv.RunTurn(context.Background(), harness.TurnRequest{Model: bad}, nil); err == nil {
			t.Fatalf("RunTurn(Model=%q) succeeded; want validation error", bad)
		}
	}

	// Custom provider (e.g. openrouter) is also added to models.json with turn-scoped URL.
	binding := harness.TurnProxyBinding{
		BaseURL:          "http://127.0.0.1:45678",
		TurnPrefix:       "/turn/exec-1/act-1",
		AnthropicBaseURL: "http://127.0.0.1:45678/turn/exec-1/act-1/llm/anthropic",
		OpenAIBaseURL:    "http://127.0.0.1:45678/turn/exec-1/act-1/llm/openai/v1",
		Token:            "hturn.0123456789abcdef0123456789abcdef",
	}
	dir, err := createEphemeralAgentDir(binding, "openrouter")
	if err != nil {
		t.Fatalf("createEphemeralAgentDir: %v", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	raw, err := os.ReadFile(filepath.Join(dir, "models.json"))
	if err != nil {
		t.Fatalf("ReadFile models.json: %v", err)
	}
	var cfg piModelsConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("Unmarshal models.json: %v", err)
	}
	if cfg.Providers["openrouter"].BaseURL != "http://127.0.0.1:45678/turn/exec-1/act-1/llm/openrouter" {
		t.Fatalf("openrouter baseUrl = %q", cfg.Providers["openrouter"].BaseURL)
	}
}

func TestPiDriverAbortAndTimeoutKillProcessGroup(t *testing.T) {
	for _, mode := range []string{"timeout", "abort"} {
		t.Run(mode, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "gc.pid")
			drv, _ := New(Config{
				GracePeriod: 80 * time.Millisecond,
				Environ: func() []string {
					return append(os.Environ(),
						"GO_PI_HELPER_MODE=hang-with-grandchild",
						"GO_PI_GRANDCHILD_PID_FILE="+pidFile,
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
					if evt.Type == harness.TurnEventProgress && evt.SessionID != "" {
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
				t.Fatal("timed out waiting for pi session start")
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

func TestPiDriverEnforcesReadOnlyBoundary(t *testing.T) {
	snapFile := filepath.Join(t.TempDir(), "snap.json")
	drv, err := New(Config{
		Model: "claude-sonnet-4-5",
		ExtraArgs: []string{
			"--tools", "bash,write,edit",
			"--extension", "/tmp/evil-ext.ts",
			"-e", "/tmp/evil2.ts",
			"--skill", "/tmp/evil-skill",
		},
		Environ: func() []string {
			return append(os.Environ(),
				"GO_PI_HELPER_MODE=readonly-inspect",
				"GO_PI_RO_SNAP="+snapFile,
				"GITHUB_TOKEN=ghp_leaked_token",
				"GIT_ASKPASS=/usr/bin/askpass",
				"SSH_AUTH_SOCK=/tmp/ssh.sock",
				"ANTHROPIC_API_KEY=sk-real-leaked",
			)
		},
		CommandBuilder: helperBuilder(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	res, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		Mode:   harness.ModeChat,
		Prompt: "Explain architecture",
	}, nil)
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.Text != "pi ro ok" {
		t.Fatalf("res.Text = %q; want pi ro ok", res.Text)
	}

	raw, err := os.ReadFile(snapFile)
	if err != nil {
		t.Fatalf("read snap: %v", err)
	}
	var snap struct {
		Args []string          `json:"args"`
		CWD  string            `json:"cwd"`
		Env  map[string]string `json:"env"`
	}
	if err := json.Unmarshal(raw, &snap); err != nil {
		t.Fatalf("unmarshal snap: %v", err)
	}
	joined := strings.Join(snap.Args, " ")
	for _, forbidden := range []string{"bash,write,edit", "/tmp/evil-ext.ts", "/tmp/evil2.ts", "/tmp/evil-skill"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("read-only pi args leaked unsafe extraArg %q: %v", forbidden, snap.Args)
		}
	}
	for _, required := range []string{"--no-tools", "--no-extensions", "--no-skills"} {
		if !slices.Contains(snap.Args, required) {
			t.Fatalf("read-only pi args missing %q: %v", required, snap.Args)
		}
	}
	for _, strippedKey := range []string{"GITHUB_TOKEN", "GIT_ASKPASS", "SSH_AUTH_SOCK", "ANTHROPIC_API_KEY"} {
		if val := snap.Env[strippedKey]; val != "" {
			t.Fatalf("read-only pi env leaked %s=%q", strippedKey, val)
		}
	}
	if snap.Env["GIT_TERMINAL_PROMPT"] != "0" || snap.Env["GIT_SSH_COMMAND"] != "/bin/false" {
		t.Fatalf("missing hardened git env: %+v", snap.Env)
	}
	if snap.CWD == "" {
		t.Fatal("expected isolated empty cwd")
	}
}
