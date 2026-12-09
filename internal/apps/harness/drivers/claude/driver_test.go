package claude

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

// TestHelperClaudeCLI emulates the `claude` binary hermetically inside `go test`.
func TestHelperClaudeCLI(t *testing.T) {
	mode := os.Getenv("GO_CLAUDE_HELPER_MODE")
	if mode == "" {
		return
	}
	if mode == "grandchild" {
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(60 * time.Second)
		os.Exit(0)
	}

	// Arguments passed to the fake binary appear after "--".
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
		// Verify proxy env wiring and call the loopback proxy directly!
		if os.Getenv("OPENAI_API_KEY") != "" {
			fmt.Fprintln(os.Stderr, "leaked OPENAI_API_KEY")
			os.Exit(10)
		}
		baseURL := os.Getenv("ANTHROPIC_BASE_URL")
		apiKey := os.Getenv("ANTHROPIC_API_KEY")
		if baseURL == "" || !strings.HasPrefix(apiKey, "hturn.") {
			fmt.Fprintf(os.Stderr, "invalid proxy env base=%q key=%q\n", baseURL, apiKey)
			os.Exit(11)
		}
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/messages", strings.NewReader(`{"model":"claude"}`))
		req.Header.Set("X-Api-Key", apiKey)
		resp, err := (&http.Client{Transport: harness.DefaultNoProxyTransport()}).Do(req)
		if err != nil {
			fmt.Fprintf(os.Stderr, "proxy call error: %v\n", err)
			os.Exit(12)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Fprintf(os.Stderr, "proxy status: %d\n", resp.StatusCode)
			os.Exit(13)
		}

		// Record observed args & stdin for assertion.
		if metaFile := os.Getenv("GO_CLAUDE_META_FILE"); metaFile != "" {
			_ = os.WriteFile(metaFile, []byte(strings.Join(cliArgs, "|")+"\nPROMPT:"+string(promptBytes)), 0o600)
		}

		// Emit realistic stream-json: init, malformed line, huge >100KB assistant block, tool_use, tool_result, result.
		fmt.Println(`{"type":"system","subtype":"init","session_id":"claude-sess-42"}`)
		fmt.Println(`not valid json at all -- partial log line`)
		hugeText := "LONG_PREFIX_" + strings.Repeat("Z", 110*1024) + "_LONG_SUFFIX"
		b, _ := json.Marshal(map[string]any{
			"type":       "assistant",
			"session_id": "claude-sess-42",
			"message": map[string]any{
				"role": "assistant",
				"content": []map[string]any{
					{"type": "tool_use", "id": "tu-1", "name": "Read"},
					{"type": "tool_use", "id": "tu-2", "name": "Edit"},
					{"type": "text", "text": hugeText},
				},
			},
		})
		fmt.Println(string(b))
		fmt.Println(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu-1","is_error":false}]}}`)
		resLine, _ := json.Marshal(map[string]any{
			"type":       "result",
			"subtype":    "success",
			"is_error":   false,
			"session_id": "claude-sess-42",
			"result":     hugeText,
		})
		fmt.Println(string(resLine))
		os.Exit(0)

	case "nonzero-error":
		fmt.Fprintln(os.Stderr, "fatal auth failure with Authorization: Bearer secret-cli-token-xyz")
		os.Exit(7)

	case "budget-429":
		fmt.Println(`{"type":"system","subtype":"init","session_id":"claude-sess-budget"}`)
		fmt.Println(`{"type":"result","subtype":"error_during_execution","is_error":true,"result":"API returned status 429: budget_exceeded"}`)
		os.Exit(1)

	case "result-errors-array":
		fmt.Println(`{"type":"system","subtype":"init","session_id":"claude-sess-errs"}`)
		fmt.Println(`{"type":"result","subtype":"error_during_execution","is_error":true,"errors":["first diagnostic","second diagnostic"]}`)
		os.Exit(1)

	case "hang-with-grandchild":
		signal.Ignore(syscall.SIGTERM)
		pidFile := os.Getenv("GO_CLAUDE_GRANDCHILD_PID_FILE")
		gc := exec.Command(os.Args[0], "-test.run=^TestHelperClaudeCLI$")
		gc.Env = append(os.Environ(), "GO_CLAUDE_HELPER_MODE=grandchild")
		if err := gc.Start(); err != nil {
			os.Exit(20)
		}
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(gc.Process.Pid)), 0o600)
		fmt.Println(`{"type":"system","subtype":"init","session_id":"claude-sess-hang"}`)
		_ = gc.Wait()
		os.Exit(0)
	}
}

func helperBuilder(extraEnv ...string) func(string, ...string) *exec.Cmd {
	return func(_ string, args ...string) *exec.Cmd {
		fullArgs := append([]string{"-test.run=^TestHelperClaudeCLI$", "--"}, args...)
		cmd := exec.Command(os.Args[0], fullArgs...)
		cmd.Env = extraEnv
		return cmd
	}
}

func TestClaudeDriverStreamProxyResumeAndLongLines(t *testing.T) {
	var (
		mu             sync.Mutex
		seenExec       string
		seenAct        string
		seenAuth       string
		seenUpstreamAK string
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seenExec = r.Header.Get("X-Kodema-Execution")
		seenAct = r.Header.Get("X-Kodema-Action")
		seenAuth = r.Header.Get("Authorization")
		seenUpstreamAK = r.Header.Get("X-Api-Key")
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"msg-1"}`)
	}))
	defer upstream.Close()

	proxy, err := harness.NewLLMProxy(harness.LLMProxyConfig{
		KodemaURL:    upstream.URL,
		Credentials:  staticCred("kodsvc.claude-svc.tok"),
		RoundTripper: upstream.Client().Transport,
	})
	if err != nil {
		t.Fatalf("NewLLMProxy: %v", err)
	}
	if _, err := proxy.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("proxy.Start: %v", err)
	}
	defer func() { _ = proxy.Close(context.Background()) }()

	binding, unreg := proxy.RegisterTurn(context.Background(), "exec-claude-1", "act-claude-1")
	defer unreg()

	metaFile := filepath.Join(t.TempDir(), "meta.txt")
	drv, err := New(Config{
		Model:     "claude-sonnet-4-5",
		ExtraArgs: []string{"--permission-mode", "bypassPermissions"},
		Environ: func() []string {
			return append(os.Environ(),
				"GO_CLAUDE_HELPER_MODE=stream-and-proxy",
				"GO_CLAUDE_META_FILE="+metaFile,
				"ANTHROPIC_API_KEY=sk-ant-real-leaked-key-should-be-stripped",
				"OPENAI_API_KEY=sk-openai-should-be-stripped",
			)
		},
		CommandBuilder: helperBuilder(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var events []harness.TurnEvent
	res, err := drv.RunTurn(context.Background(), harness.TurnRequest{
		ExecutionID:  "exec-claude-1",
		ActionID:     "act-claude-1",
		Prompt:       "Inspect and edit main.go",
		SessionID:    "prior-sess-99",
		FreshSession: false,
		Workdir:      t.TempDir(),
		Proxy:        binding,
	}, func(evt harness.TurnEvent) {
		events = append(events, evt)
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if res.SessionID != "claude-sess-42" {
		t.Fatalf("SessionID = %q; want claude-sess-42", res.SessionID)
	}
	if !strings.HasPrefix(res.Text, "LONG_PREFIX_") || !strings.HasSuffix(res.Text, "_LONG_SUFFIX") || len(res.Text) < 110*1024 {
		t.Fatalf("huge response text truncated/corrupted: len=%d", len(res.Text))
	}
	if !slices.Equal(res.ToolSummary, []string{"Read", "Edit"}) {
		t.Fatalf("ToolSummary = %v; want [Read Edit]", res.ToolSummary)
	}

	// Verify CLI args included --resume prior-sess-99, --model, extra args, and prompt via stdin.
	metaBytes, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatalf("ReadFile meta: %v", err)
	}
	meta := string(metaBytes)
	for _, want := range []string{"-p|--output-format|stream-json|--verbose|--resume|prior-sess-99|--model|claude-sonnet-4-5|--permission-mode|bypassPermissions", "PROMPT:Inspect and edit main.go"} {
		if !strings.Contains(meta, want) {
			t.Fatalf("meta %q missing %q", meta, want)
		}
	}

	// Verify proxy attributed upstream call and stripped ephemeral key.
	mu.Lock()
	if seenExec != "exec-claude-1" || seenAct != "act-claude-1" || seenAuth != "Bearer kodsvc.claude-svc.tok" || seenUpstreamAK != "" {
		t.Fatalf("unexpected upstream headers: exec=%q act=%q auth=%q x-api-key=%q", seenExec, seenAct, seenAuth, seenUpstreamAK)
	}
	mu.Unlock()

	// Verify onEvent saw session + tool_use events.
	var sawSess, sawRead bool
	for _, e := range events {
		if e.Type == harness.TurnEventSession && e.SessionID == "claude-sess-42" {
			sawSess = true
		}
		if e.Type == harness.TurnEventToolUse && e.ToolName == "Read" {
			sawRead = true
		}
	}
	if !sawSess || !sawRead {
		t.Fatalf("missing expected events (sawSess=%v, sawRead=%v)", sawSess, sawRead)
	}
}

func TestClaudeDriverErrorsAndBudgetExceeded(t *testing.T) {
	t.Run("non-zero exit redacts stderr", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CLAUDE_HELPER_MODE=nonzero-error") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "hi"}, nil)
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "code 7") {
			t.Fatalf("err = %v; want exit code 7", err)
		}
		if strings.Contains(err.Error(), "secret-cli-token-xyz") {
			t.Fatalf("err leaked secret from stderr: %v", err)
		}
	})

	t.Run("budget exceeded classified", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CLAUDE_HELPER_MODE=budget-429") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "hi"}, nil)
		if !errors.Is(err, harness.ErrBudgetExceeded) {
			t.Fatalf("err = %v; want ErrBudgetExceeded", err)
		}
	})

	t.Run("result errors array included when result is empty", func(t *testing.T) {
		drv, _ := New(Config{
			Environ:        func() []string { return append(os.Environ(), "GO_CLAUDE_HELPER_MODE=result-errors-array") },
			CommandBuilder: helperBuilder(),
		})
		_, err := drv.RunTurn(context.Background(), harness.TurnRequest{Prompt: "hi"}, nil)
		if err == nil || !strings.Contains(err.Error(), "first diagnostic; second diagnostic") {
			t.Fatalf("err = %v; want joined errors diagnostic", err)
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

func TestClaudeDriverAbortAndTimeoutKillProcessGroup(t *testing.T) {
	for _, mode := range []string{"timeout", "abort"} {
		t.Run(mode, func(t *testing.T) {
			pidFile := filepath.Join(t.TempDir(), "gc.pid")
			drv, _ := New(Config{
				GracePeriod: 80 * time.Millisecond,
				Environ: func() []string {
					return append(os.Environ(),
						"GO_CLAUDE_HELPER_MODE=hang-with-grandchild",
						"GO_CLAUDE_GRANDCHILD_PID_FILE="+pidFile,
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
				t.Fatal("timed out waiting for claude session init")
			}

			rawPID, err := os.ReadFile(pidFile)
			if err != nil {
				t.Fatalf("read grandchild pid: %v", err)
			}
			gcPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
			if err != nil || gcPID <= 0 {
				t.Fatalf("invalid grandchild pid %q", string(rawPID))
			}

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
