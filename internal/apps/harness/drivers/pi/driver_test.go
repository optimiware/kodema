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
	drv, err := New(Config{
		SessionDir: sessionDir,
		Model:      "claude-sonnet-4-5",
		Provider:   "anthropic",
		Environ: func() []string {
			return append(os.Environ(),
				"GO_PI_HELPER_MODE=stream-and-proxy",
				"GO_PI_META_FILE="+metaFile,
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

	// 1. Fresh turn generates a session ID and passes --session <sessionDir>/<sid>.jsonl.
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
	if !strings.Contains(string(meta1), "-p|--mode|json|--session|"+wantSessionPath+"|--model|claude-sonnet-4-5|--provider|anthropic") {
		t.Fatalf("fresh args = %q", string(meta1))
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
