package harness

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/optimiware/kodema/client"
)

type staticTestCred string

func (s staticTestCred) Credential(context.Context) (client.Credential, error) {
	return client.Credential{
		Kind:      client.KindSession,
		Token:     string(s),
		ExpiresAt: time.Now().Add(time.Hour),
	}, nil
}

func newTestProxy(t *testing.T, kodemaURL, localKey string, rt http.RoundTripper) (*LLMProxy, string) {
	t.Helper()
	p, err := NewLLMProxy(LLMProxyConfig{
		KodemaURL:    kodemaURL,
		Credentials:  staticTestCred("kodsvc.harness-1.secretmac"),
		LocalAPIKey:  localKey,
		RoundTripper: rt,
	})
	if err != nil {
		t.Fatalf("NewLLMProxy: %v", err)
	}
	baseURL, err := p.Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		_ = p.Close(context.Background())
	})
	return p, baseURL
}

func TestLLMProxyPerTurnTokenIsolationAndHeaderRewriting(t *testing.T) {
	type seenReq struct {
		path   string
		auth   string
		execID string
		actID  string
		apiKey string
	}
	var (
		mu   sync.Mutex
		seen []seenReq
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, seenReq{
			path:   r.URL.Path,
			auth:   r.Header.Get("Authorization"),
			execID: r.Header.Get("X-Kodema-Execution"),
			actID:  r.Header.Get("X-Kodema-Action"),
			apiKey: r.Header.Get("X-Api-Key"),
		})
		mu.Unlock()
		if r.Header.Get("X-Kodema-Execution") == "exec-turn-1" && strings.Contains(r.URL.Path, "budget") {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"code":"budget_exceeded","message":"limit reached"}`)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	p, proxyURL := newTestProxy(t, upstream.URL, "shared-static-key", upstream.Client().Transport)
	clientHTTP := &http.Client{Transport: DefaultNoProxyTransport()}

	// Register two concurrent turns with unique ephemeral tokens.
	b1, unreg1 := p.RegisterTurn(context.Background(), "exec-turn-1", "act-turn-1")
	defer unreg1()
	b2, unreg2 := p.RegisterTurn(context.Background(), "exec-turn-2", "act-turn-2")
	defer unreg2()

	if b1.Token == "" || b2.Token == "" || b1.Token == b2.Token {
		t.Fatalf("expected distinct non-empty per-turn tokens, got %q and %q", b1.Token, b2.Token)
	}
	if b1.AnthropicBaseURL != proxyURL+"/turn/exec-turn-1/act-turn-1/llm/anthropic" {
		t.Fatalf("AnthropicBaseURL = %q", b1.AnthropicBaseURL)
	}
	if b2.OpenAIBaseURL != proxyURL+"/turn/exec-turn-2/act-turn-2/llm/openai/v1" {
		t.Fatalf("OpenAIBaseURL = %q", b2.OpenAIBaseURL)
	}

	// 1. Turn 1 hits its Anthropic endpoint with X-Api-Key: b1.Token -> attributed to exec-turn-1/act-turn-1.
	req1, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
	req1.Header.Set("X-Api-Key", b1.Token)
	resp1, err := clientHTTP.Do(req1)
	if err != nil {
		t.Fatalf("req1: %v", err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("req1 status = %d; want 200", resp1.StatusCode)
	}

	// 2. Turn 2 hits plain /llm/openai/v1/chat/completions with Bearer b2.Token (even while 2 turns are active!)
	// -> uniquely attributed to exec-turn-2/act-turn-2 via per-turn token isolation.
	req2, _ := http.NewRequest(http.MethodPost, proxyURL+"/llm/openai/v1/chat/completions", strings.NewReader(`{}`))
	req2.Header.Set("Authorization", "Bearer "+b2.Token)
	resp2, err := clientHTTP.Do(req2)
	if err != nil {
		t.Fatalf("req2: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("req2 status = %d; want 200", resp2.StatusCode)
	}

	// 3. Cross-turn mismatch: Turn 2's token attempting Turn 1's path -> 403 Forbidden!
	reqCross, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
	reqCross.Header.Set("X-Api-Key", b2.Token)
	respCross, err := clientHTTP.Do(reqCross)
	if err != nil {
		t.Fatalf("reqCross: %v", err)
	}
	_ = respCross.Body.Close()
	if respCross.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-turn status = %d; want 403", respCross.StatusCode)
	}

	// 4. Static shared key without turn path / session header during concurrent turns -> 409 Conflict!
	reqAmbig, _ := http.NewRequest(http.MethodPost, proxyURL+"/llm/openai/v1/chat/completions", strings.NewReader(`{}`))
	reqAmbig.Header.Set("Authorization", "Bearer shared-static-key")
	respAmbig, err := clientHTTP.Do(reqAmbig)
	if err != nil {
		t.Fatalf("reqAmbig: %v", err)
	}
	_ = respAmbig.Body.Close()
	if respAmbig.StatusCode != http.StatusConflict {
		t.Fatalf("ambiguous multi-turn static key status = %d; want 409", respAmbig.StatusCode)
	}

	// 5. HTTP 429 on Turn 1 marks ONLY b1.IsBudgetExceeded() true, not b2.
	req429, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/budget", strings.NewReader(`{}`))
	req429.Header.Set("X-Api-Key", b1.Token)
	resp429, err := clientHTTP.Do(req429)
	if err != nil {
		t.Fatalf("req429: %v", err)
	}
	_ = resp429.Body.Close()
	if resp429.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("req429 status = %d; want 429", resp429.StatusCode)
	}
	if !b1.IsBudgetExceeded() {
		t.Fatal("expected b1.IsBudgetExceeded() == true after 429")
	}
	if b2.IsBudgetExceeded() {
		t.Fatal("b2.IsBudgetExceeded() must remain false")
	}

	// 6. Verify upstream received live kodsvc. auth, stripped ephemeral key, and exact turn headers.
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 3 {
		t.Fatalf("upstream saw %d requests; want 3", len(seen))
	}
	if seen[0].path != "/llm/anthropic/v1/messages" || seen[0].execID != "exec-turn-1" || seen[0].actID != "act-turn-1" || seen[0].auth != "Bearer kodsvc.harness-1.secretmac" || seen[0].apiKey != "" {
		t.Fatalf("unexpected upstream req 0: %+v", seen[0])
	}
	if seen[1].path != "/llm/openai/v1/chat/completions" || seen[1].execID != "exec-turn-2" || seen[1].actID != "act-turn-2" || seen[1].auth != "Bearer kodsvc.harness-1.secretmac" || seen[1].apiKey != "" {
		t.Fatalf("unexpected upstream req 1: %+v", seen[1])
	}

	// 7. After unreg1(), Turn 1's ephemeral token is immediately revoked -> 401.
	unreg1()
	reqAfter, _ := http.NewRequest(http.MethodPost, proxyURL+"/llm/anthropic/v1/messages", strings.NewReader(`{}`))
	reqAfter.Header.Set("X-Api-Key", b1.Token)
	respAfter, err := clientHTTP.Do(reqAfter)
	if err != nil {
		t.Fatalf("reqAfter: %v", err)
	}
	_ = respAfter.Body.Close()
	if respAfter.StatusCode != http.StatusUnauthorized {
		t.Fatalf("revoked per-turn token status = %d; want 401", respAfter.StatusCode)
	}
}

func TestLLMProxyCancelsInFlightStreamOnTurnCancel(t *testing.T) {
	var upstreamCancelled atomic.Bool
	started := make(chan struct{})
	upstreamDone := make(chan struct{})
	defer close(upstreamDone)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		close(started)
		select {
		case <-r.Context().Done():
			upstreamCancelled.Store(true)
		case <-upstreamDone:
		}
	}))
	defer upstream.Close()

	p, _ := newTestProxy(t, upstream.URL, "", upstream.Client().Transport)
	turnCtx, cancelTurn := context.WithCancel(context.Background())
	binding, unreg := p.RegisterTurn(turnCtx, "exec-cancel-1", "act-cancel-1")
	defer unreg()

	clientHTTP := &http.Client{Transport: DefaultNoProxyTransport()}
	done := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, binding.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
		req.Header.Set("X-Api-Key", binding.Token)
		resp, err := clientHTTP.Do(req)
		if resp != nil {
			_, err = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
		done <- err
	}()

	<-started
	cancelTurn()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for cancelled proxy request to return")
	}

	deadline := time.Now().Add(2 * time.Second)
	for !upstreamCancelled.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !upstreamCancelled.Load() {
		t.Fatal("expected upstream request context to cancel when turn context cancelled")
	}
}

func TestLLMProxyRejectsNonLoopbackAndTraversal(t *testing.T) {
	p, err := NewLLMProxy(LLMProxyConfig{
		KodemaURL:   "http://127.0.0.1:8080",
		Credentials: staticTestCred("kodsvc.harness-1.tok"),
	})
	if err != nil {
		t.Fatalf("NewLLMProxy: %v", err)
	}
	for _, bad := range []string{"0.0.0.0:0", "192.0.2.1:0", "example.com:8080"} {
		if _, err := p.Start(bad); err == nil {
			t.Fatalf("Start(%q) succeeded; want loopback error", bad)
		}
	}
}
