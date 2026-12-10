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

func TestLLMProxyRequirePerTurnTokenRejectsStaticKey(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer upstream.Close()

	p, err := NewLLMProxy(LLMProxyConfig{
		KodemaURL:           upstream.URL,
		Credentials:         staticTestCred("kodsvc.cli-1.tok"),
		LocalAPIKey:         "static-shared-secret-key",
		RequirePerTurnToken: true,
		RoundTripper:        upstream.Client().Transport,
	})
	if err != nil {
		t.Fatalf("NewLLMProxy: %v", err)
	}
	proxyURL, err := p.Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = p.Close(context.Background()) }()

	b1, unreg1 := p.RegisterTurn(context.Background(), "exec-strict-1", "act-strict-1")
	defer unreg1()
	b2, unreg2 := p.RegisterTurn(context.Background(), "exec-strict-2", "act-strict-2")
	defer unreg2()

	clientHTTP := &http.Client{Transport: DefaultNoProxyTransport()}

	// 1. Static LocalAPIKey MUST be rejected with 401 on both plain and turn-scoped paths.
	for _, targetURL := range []string{
		proxyURL + "/llm/anthropic/v1/messages",
		b1.AnthropicBaseURL + "/v1/messages",
	} {
		req, _ := http.NewRequest(http.MethodPost, targetURL, strings.NewReader(`{}`))
		req.Header.Set("Authorization", "Bearer static-shared-secret-key")
		resp, err := clientHTTP.Do(req)
		if err != nil {
			t.Fatalf("static key req %s: %v", targetURL, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("static key req %s status = %d; want 401", targetURL, resp.StatusCode)
		}
	}

	// 2. Cross-turn forging (Turn 2 token against Turn 1 path or Turn 1 headers) -> 403 Forbidden.
	reqCrossPath, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
	reqCrossPath.Header.Set("X-Api-Key", b2.Token)
	respCrossPath, err := clientHTTP.Do(reqCrossPath)
	if err != nil {
		t.Fatalf("cross path req: %v", err)
	}
	_ = respCrossPath.Body.Close()
	if respCrossPath.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-turn path status = %d; want 403", respCrossPath.StatusCode)
	}

	reqCrossHdr, _ := http.NewRequest(http.MethodPost, proxyURL+"/llm/anthropic/v1/messages", strings.NewReader(`{}`))
	reqCrossHdr.Header.Set("X-Api-Key", b2.Token)
	reqCrossHdr.Header.Set("X-Kodema-Execution", "exec-strict-1")
	reqCrossHdr.Header.Set("X-Kodema-Action", "act-strict-1")
	respCrossHdr, err := clientHTTP.Do(reqCrossHdr)
	if err != nil {
		t.Fatalf("cross header req: %v", err)
	}
	_ = respCrossHdr.Body.Close()
	if respCrossHdr.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-turn header status = %d; want 403", respCrossHdr.StatusCode)
	}

	// 3. Matching active turn token succeeds -> 200 OK.
	reqOK, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/messages", strings.NewReader(`{}`))
	reqOK.Header.Set("X-Api-Key", b1.Token)
	respOK, err := clientHTTP.Do(reqOK)
	if err != nil {
		t.Fatalf("valid turn token req: %v", err)
	}
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("valid turn token status = %d; want 200", respOK.StatusCode)
	}
}

func TestLLMProxy429DistinguishesBudgetExceededFromProviderRateLimit(t *testing.T) {
	largeRateLimitBody := `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"` + strings.Repeat("retry-later-", 500) + `"}}`
	budgetBody := `{"code":"budget_exceeded","message":"execution token budget reached"}`

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/llm/anthropic/v1/rate-limit":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, largeRateLimitBody)
		case "/llm/anthropic/v1/budget":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, budgetBody)
		case "/llm/anthropic/v1/budget-header":
			w.Header().Set("X-Kodema-Error", "budget_exceeded")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"message":"limit hit"}`)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"ok":true}`)
		}
	}))
	defer upstream.Close()

	p, _ := newTestProxy(t, upstream.URL, "", upstream.Client().Transport)
	clientHTTP := &http.Client{Transport: DefaultNoProxyTransport()}

	b1, unreg1 := p.RegisterTurn(context.Background(), "exec-429-1", "act-429-1")
	defer unreg1()
	b2, unreg2 := p.RegisterTurn(context.Background(), "exec-429-2", "act-429-2")
	defer unreg2()

	// 1. Transient provider 429 (>4 KiB body) must NOT set BudgetExceeded and must stream body verbatim.
	reqRL, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/rate-limit", strings.NewReader(`{}`))
	reqRL.Header.Set("X-Api-Key", b1.Token)
	respRL, err := clientHTTP.Do(reqRL)
	if err != nil {
		t.Fatalf("rate-limit req: %v", err)
	}
	gotRLBody, _ := io.ReadAll(respRL.Body)
	_ = respRL.Body.Close()
	if respRL.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("rate-limit status = %d; want 429", respRL.StatusCode)
	}
	if string(gotRLBody) != largeRateLimitBody {
		t.Fatalf("rate-limit body mismatch: got len %d, want len %d", len(gotRLBody), len(largeRateLimitBody))
	}
	if b1.IsBudgetExceeded() {
		t.Fatal("transient provider 429 rate_limit_exceeded must NOT mark BudgetExceeded")
	}

	// 2. Kodema JSON budget_exceeded 429 MUST set BudgetExceeded and preserve body verbatim.
	reqBudget, _ := http.NewRequest(http.MethodPost, b1.AnthropicBaseURL+"/v1/budget", strings.NewReader(`{}`))
	reqBudget.Header.Set("X-Api-Key", b1.Token)
	respBudget, err := clientHTTP.Do(reqBudget)
	if err != nil {
		t.Fatalf("budget req: %v", err)
	}
	gotBudgetBody, _ := io.ReadAll(respBudget.Body)
	_ = respBudget.Body.Close()
	if respBudget.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("budget status = %d; want 429", respBudget.StatusCode)
	}
	if string(gotBudgetBody) != budgetBody {
		t.Fatalf("budget body = %q; want %q", string(gotBudgetBody), budgetBody)
	}
	if !b1.IsBudgetExceeded() {
		t.Fatal("Kodema 429 budget_exceeded must set b1.IsBudgetExceeded() == true")
	}

	// 3. Kodema X-Kodema-Error: budget_exceeded header on 429 MUST set BudgetExceeded.
	reqHdr, _ := http.NewRequest(http.MethodPost, b2.AnthropicBaseURL+"/v1/budget-header", strings.NewReader(`{}`))
	reqHdr.Header.Set("X-Api-Key", b2.Token)
	respHdr, err := clientHTTP.Do(reqHdr)
	if err != nil {
		t.Fatalf("budget-header req: %v", err)
	}
	_ = respHdr.Body.Close()
	if respHdr.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("budget-header status = %d; want 429", respHdr.StatusCode)
	}
	if !b2.IsBudgetExceeded() {
		t.Fatal("X-Kodema-Error: budget_exceeded 429 must set b2.IsBudgetExceeded() == true")
	}
}

func TestLLMProxyClassifiesNonTransientUpstreamErrors(t *testing.T) {
	largeBody := `{"code":"dependency_unavailable","message":"the configured model provider credential is unavailable","pad":"` + strings.Repeat("x", 5000) + `"}`
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/llm/opencode/v1/missing-cred":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, largeBody)
		case "/llm/opencode/v1/transient-503":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `{"code":"dependency_unavailable","message":"the configured model provider is unreachable"}`)
		case "/llm/opencode/v1/auth-401":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"error":{"type":"authentication_error","message":"invalid api key sk-secret1234567890abcdef"}}`)
		case "/llm/opencode/v1/ok":
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"ok":true}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"code":"not_found","message":"the requested model provider is not configured in this project"}`)
		}
	}))
	defer upstream.Close()

	p, _ := newTestProxy(t, upstream.URL, "", upstream.Client().Transport)
	clientHTTP := &http.Client{Transport: DefaultNoProxyTransport()}

	b1, unreg1 := p.RegisterTurn(context.Background(), "exec-nt-1", "act-nt-1")
	defer unreg1()

	// 1. Transient 503 ("provider is unreachable") must NOT set non-transient error.
	reqTrans, _ := http.NewRequest(http.MethodPost, b1.OpenCodeBaseURL+"/transient-503", strings.NewReader(`{}`))
	reqTrans.Header.Set("Authorization", "Bearer "+b1.Token)
	respTrans, err := clientHTTP.Do(reqTrans)
	if err != nil {
		t.Fatalf("transient-503 req: %v", err)
	}
	_, _ = io.ReadAll(respTrans.Body)
	_ = respTrans.Body.Close()
	if detail, ok := b1.LastNonTransientError(); ok {
		t.Fatalf("transient 503 unexpectedly marked non-transient: %q", detail)
	}

	// 2. Kodema 503 missing provider credential (>4 KiB body) MUST set non-transient error and stream body verbatim.
	reqCred, _ := http.NewRequest(http.MethodPost, b1.OpenCodeBaseURL+"/missing-cred", strings.NewReader(`{}`))
	reqCred.Header.Set("Authorization", "Bearer "+b1.Token)
	respCred, err := clientHTTP.Do(reqCred)
	if err != nil {
		t.Fatalf("missing-cred req: %v", err)
	}
	gotBody, _ := io.ReadAll(respCred.Body)
	_ = respCred.Body.Close()
	if string(gotBody) != largeBody {
		t.Fatalf("missing-cred body length = %d; want %d verbatim", len(gotBody), len(largeBody))
	}
	detail, ok := b1.LastNonTransientError()
	if !ok || !strings.Contains(detail, "the configured model provider credential is unavailable") {
		t.Fatalf("LastNonTransientError = (%q, %v); want missing provider credential", detail, ok)
	}

	// 3. Subsequent 200 OK clears non-transient state.
	reqOK, _ := http.NewRequest(http.MethodPost, b1.OpenCodeBaseURL+"/ok", strings.NewReader(`{}`))
	reqOK.Header.Set("Authorization", "Bearer "+b1.Token)
	respOK, err := clientHTTP.Do(reqOK)
	if err != nil {
		t.Fatalf("ok req: %v", err)
	}
	_, _ = io.ReadAll(respOK.Body)
	_ = respOK.Body.Close()
	if detail, ok := b1.LastNonTransientError(); ok {
		t.Fatalf("200 OK did not clear LastNonTransientError: %q", detail)
	}

	// 4. Upstream 401 records redacted non-transient error.
	req401, _ := http.NewRequest(http.MethodPost, b1.OpenCodeBaseURL+"/auth-401", strings.NewReader(`{}`))
	req401.Header.Set("Authorization", "Bearer "+b1.Token)
	resp401, err := clientHTTP.Do(req401)
	if err != nil {
		t.Fatalf("auth-401 req: %v", err)
	}
	_, _ = io.ReadAll(resp401.Body)
	_ = resp401.Body.Close()
	detail, ok = b1.LastNonTransientError()
	if !ok || !strings.Contains(detail, "HTTP 401") {
		t.Fatalf("401 LastNonTransientError = (%q, %v); want HTTP 401", detail, ok)
	}
	if strings.Contains(detail, "sk-secret1234567890abcdef") {
		t.Fatalf("401 detail leaked secret: %q", detail)
	}
}
