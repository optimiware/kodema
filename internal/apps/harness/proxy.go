package harness

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
	"github.com/optimiware/kodema/internal/id"
)

// LLMProxyConfig configures the local loopback attribution reverse proxy that
// bridges harness LLM requests (OpenCode, Claude Code, Codex, Pi) to
// `$KODEMA_URL/llm/{provider}/*`, injecting the live `kodsvc.` credential plus
// `X-Kodema-Execution` and `X-Kodema-Action`, enforcing strict per-turn token
// and session isolation, and cancelling in-flight upstream requests immediately
// when the active turn is cancelled.
type LLMProxyConfig struct {
	ListenAddr          string
	KodemaURL           string
	Credentials         client.CredentialSource
	LocalAPIKey         string
	RequirePerTurnToken bool
	RoundTripper        http.RoundTripper
	Clock               servicekit.Clock
}

type proxyTurnBinding struct {
	executionID     string
	actionID        string
	turnID          string
	turnClaim       string
	ctx             context.Context
	token           string
	budgetExceeded  atomic.Bool
	nonTransientErr atomic.Value // string; "" when cleared
}

// LLMProxy is a loopback-only HTTP reverse proxy that attaches Kodema service
// credentials and execution/action attribution headers to harness LLM requests.
type LLMProxy struct {
	defaultListenAddr   string
	kodemaBase          *url.URL
	creds               client.CredentialSource
	localAPIKey         string
	requirePerTurnToken bool
	client              *http.Client
	clock               servicekit.Clock

	server *http.Server

	mu       sync.RWMutex
	baseURL  string
	turns    map[string]*proxyTurnBinding // "exec/action" -> binding
	sessions map[string]*proxyTurnBinding // sessionID -> binding
}

var errProxyRedirectRefused = errors.New("harness llm proxy refuses redirects")

// DefaultNoProxyTransport clones http.DefaultTransport with Proxy explicitly
// disabled so ambient HTTP_PROXY/HTTPS_PROXY environment variables are never
// inherited by local loopback or Kodema service HTTP clients.
func DefaultNoProxyTransport() *http.Transport {
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr := base.Clone()
		tr.Proxy = nil
		return tr
	}
	return &http.Transport{Proxy: nil}
}

// NewLLMProxy validates configuration and creates an unbound loopback proxy.
// Call Start to begin listening on a loopback socket.
func NewLLMProxy(config LLMProxyConfig) (*LLMProxy, error) {
	rawBase := strings.TrimSpace(config.KodemaURL)
	if rawBase == "" {
		return nil, fmt.Errorf("harness LLM proxy requires KodemaURL")
	}
	parsed, err := url.Parse(rawBase)
	if err != nil {
		return nil, fmt.Errorf("parse KodemaURL: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("harness LLM proxy KodemaURL must be an http(s) URL")
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("harness LLM proxy KodemaURL must not embed credentials")
	}
	if config.Credentials == nil {
		return nil, fmt.Errorf("harness LLM proxy requires a credential source")
	}
	localKey := strings.TrimSpace(config.LocalAPIKey)
	if localKey == "" {
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, fmt.Errorf("generate harness LLM proxy local API key: %w", err)
		}
		localKey = "hproxy." + hex.EncodeToString(raw[:])
	}
	rt := config.RoundTripper
	if rt == nil {
		rt = DefaultNoProxyTransport()
	}
	p := &LLMProxy{
		defaultListenAddr:   strings.TrimSpace(config.ListenAddr),
		kodemaBase:          parsed,
		creds:               config.Credentials,
		localAPIKey:         localKey,
		requirePerTurnToken: config.RequirePerTurnToken,
		client: &http.Client{
			Transport: rt,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errProxyRedirectRefused
			},
		},
		clock:    config.Clock,
		turns:    make(map[string]*proxyTurnBinding),
		sessions: make(map[string]*proxyTurnBinding),
	}
	p.server = &http.Server{
		Handler:           p,
		ReadHeaderTimeout: 15 * time.Second,
	}
	return p, nil
}

// LocalAPIKey returns the shared secret accepted on static-config loopback
// requests (e.g. OpenCode) via `Authorization: Bearer <key>`, `x-api-key: <key>`,
// or `x-goog-api-key: <key>`.
func (p *LLMProxy) LocalAPIKey() string {
	if p == nil {
		return ""
	}
	return p.localAPIKey
}

// BaseURL returns the bound loopback proxy origin (http://127.0.0.1:<port>)
// after Start has succeeded.
func (p *LLMProxy) BaseURL() string {
	if p == nil {
		return ""
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.baseURL
}

// Start binds a loopback listener (requiring loopback host and verified
// loopback bound IP) and serves traffic in the background. Call Close to stop
// cleanly.
func (p *LLMProxy) Start(listenAddr string) (string, error) {
	listenAddr = strings.TrimSpace(listenAddr)
	if listenAddr == "" {
		listenAddr = p.defaultListenAddr
	}
	if listenAddr == "" {
		listenAddr = "127.0.0.1:0"
	}
	host, _, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("invalid harness LLM proxy listen address %q: %w", listenAddr, err)
	}
	if host != "localhost" {
		ip := net.ParseIP(host)
		if ip == nil || !ip.IsLoopback() {
			return "", fmt.Errorf("harness LLM proxy must listen on loopback only, got %q", host)
		}
	}
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return "", fmt.Errorf("listen harness LLM proxy: %w", err)
	}
	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok || tcpAddr.IP == nil || !tcpAddr.IP.IsLoopback() {
		_ = ln.Close()
		return "", fmt.Errorf("harness LLM proxy bound non-loopback address %q", ln.Addr().String())
	}
	origin := "http://" + ln.Addr().String()
	p.mu.Lock()
	p.baseURL = origin
	p.mu.Unlock()
	go func() {
		_ = p.server.Serve(ln)
	}()
	return origin, nil
}

// Close shuts down the loopback reverse proxy cleanly.
func (p *LLMProxy) Close(ctx context.Context) error {
	if p == nil || p.server == nil {
		return nil
	}
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	}
	return p.server.Shutdown(ctx)
}

// RegisterTurn binds an active turn's attribution, cancellation context, and a
// unique ephemeral 256-bit per-turn proxy token. The returned TurnProxyBinding
// gives CLI drivers isolated per-turn endpoints and credentials; the returned
// unregister func revokes the token and removes all bindings when the turn ends.
func (p *LLMProxy) RegisterTurn(turnCtx context.Context, executionID, actionID string) (TurnProxyBinding, func()) {
	if p == nil {
		return TurnProxyBinding{}, func() {}
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(fmt.Errorf("generate per-turn proxy token: %w", err))
	}
	turnToken := "hturn." + hex.EncodeToString(raw[:])

	key := executionID + "/" + actionID
	binding := &proxyTurnBinding{
		executionID: executionID,
		actionID:    actionID,
		ctx:         turnCtx,
		token:       turnToken,
	}

	p.mu.Lock()
	p.turns[key] = binding
	origin := p.baseURL
	p.mu.Unlock()

	turnPrefix := fmt.Sprintf("/turn/%s/%s", executionID, actionID)
	var anthropicBase, openAIBase, openCodeBase string
	if origin != "" {
		anthropicBase = origin + turnPrefix + "/llm/anthropic"
		openAIBase = origin + turnPrefix + "/llm/openai/v1"
		openCodeBase = origin + turnPrefix + "/llm/opencode/v1"
	}
	info := TurnProxyBinding{
		BaseURL:          origin,
		TurnPrefix:       turnPrefix,
		AnthropicBaseURL: anthropicBase,
		OpenAIBaseURL:    openAIBase,
		OpenCodeBaseURL:  openCodeBase,
		Token:            turnToken,
		BudgetExceeded:   binding.budgetExceeded.Load,
		NonTransientError: func() string {
			v, _ := binding.nonTransientErr.Load().(string)
			return v
		},
	}

	unregister := func() {
		p.mu.Lock()
		if p.turns[key] == binding {
			delete(p.turns, key)
		}
		for sessID, sessBinding := range p.sessions {
			if sessBinding == binding {
				delete(p.sessions, sessID)
			}
		}
		p.mu.Unlock()
	}
	return info, unregister
}

// RegisterDisposableTurn binds a disposable read-only agent turn's claim proof
// (turnID + claimToken), cancellation context, and a unique ephemeral 256-bit
// per-turn proxy token. Outbound requests forward ONLY X-Kodema-Turn and
// X-Kodema-Turn-Claim (never execution/action headers).
func (p *LLMProxy) RegisterDisposableTurn(turnCtx context.Context, turnID, claimToken string) (TurnProxyBinding, func()) {
	if p == nil {
		return TurnProxyBinding{}, func() {}
	}
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(fmt.Errorf("generate per-turn proxy token: %w", err))
	}
	turnToken := "hturn." + hex.EncodeToString(raw[:])

	key := "dturn/" + turnID
	binding := &proxyTurnBinding{
		turnID:    turnID,
		turnClaim: claimToken,
		ctx:       turnCtx,
		token:     turnToken,
	}

	p.mu.Lock()
	p.turns[key] = binding
	origin := p.baseURL
	p.mu.Unlock()

	turnPrefix := fmt.Sprintf("/dturn/%s", turnID)
	var anthropicBase, openAIBase, openCodeBase string
	if origin != "" {
		anthropicBase = origin + turnPrefix + "/llm/anthropic"
		openAIBase = origin + turnPrefix + "/llm/openai/v1"
		openCodeBase = origin + turnPrefix + "/llm/opencode/v1"
	}
	info := TurnProxyBinding{
		BaseURL:          origin,
		TurnPrefix:       turnPrefix,
		AnthropicBaseURL: anthropicBase,
		OpenAIBaseURL:    openAIBase,
		OpenCodeBaseURL:  openCodeBase,
		Token:            turnToken,
		BudgetExceeded:   binding.budgetExceeded.Load,
		NonTransientError: func() string {
			v, _ := binding.nonTransientErr.Load().(string)
			return v
		},
	}

	unregister := func() {
		p.mu.Lock()
		if p.turns[key] == binding {
			delete(p.turns, key)
		}
		for sessID, sessBinding := range p.sessions {
			if sessBinding == binding {
				delete(p.sessions, sessID)
			}
		}
		p.mu.Unlock()
	}
	return info, unregister
}

// BindDisposableTurnSession associates an active harness session ID with an
// already registered disposable turn so inbound requests route deterministically.
func (p *LLMProxy) BindDisposableTurnSession(sessionID, turnID string) func() {
	if p == nil {
		return func() {}
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return func() {}
	}
	key := "dturn/" + turnID
	p.mu.Lock()
	binding, ok := p.turns[key]
	if !ok {
		p.mu.Unlock()
		return func() {}
	}
	if p.sessions == nil {
		p.sessions = make(map[string]*proxyTurnBinding)
	}
	p.sessions[sessionID] = binding
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		if p.sessions[sessionID] == binding {
			delete(p.sessions, sessionID)
		}
		p.mu.Unlock()
	}
}

// BindSession associates an active harness session ID (e.g. X-OpenCode-Session)
// with an already registered (executionID, actionID) turn so inbound requests
// route deterministically even under concurrent turns.
func (p *LLMProxy) BindSession(sessionID, executionID, actionID string) func() {
	if p == nil {
		return func() {}
	}
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return func() {}
	}
	key := executionID + "/" + actionID
	p.mu.Lock()
	binding, ok := p.turns[key]
	if !ok {
		p.mu.Unlock()
		return func() {}
	}
	if p.sessions == nil {
		p.sessions = make(map[string]*proxyTurnBinding)
	}
	p.sessions[sessionID] = binding
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		if p.sessions[sessionID] == binding {
			delete(p.sessions, sessionID)
		}
		p.mu.Unlock()
	}
}

// ServeHTTP authenticates inbound loopback callers (via unique per-turn
// ephemeral token OR shared LocalAPIKey), validates the path strictly against
// traversal, resolves attribution (failing closed on cross-turn mismatches or
// ambiguous multi-turn unattributed calls), strips local/ephemeral auth
// headers, and forwards to Kodema's `/llm/{provider}/*` endpoint with live
// `kodsvc.` auth and `X-Kodema-Execution` / `X-Kodema-Action` headers.
func (p *LLMProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	tokenBinding, err := p.authenticateLocalCaller(r.Header)
	if err != nil {
		writeProxyJSONError(w, http.StatusUnauthorized, api.CodeUnauthenticated, err.Error())
		return
	}

	binding, upstreamPath, status, code, msg := p.resolveTurnAndPath(r, tokenBinding)
	if status != 0 {
		writeProxyJSONError(w, status, code, msg)
		return
	}
	if binding.ctx.Err() != nil {
		writeProxyJSONError(w, http.StatusRequestTimeout, api.CodeDeadlineExpired, "attributed Kodema turn is no longer active")
		return
	}

	now := time.Now()
	if p.clock != nil {
		now = p.clock.Now()
	}
	bearer, err := client.Bearer(r.Context(), p.creds, now)
	if err != nil {
		writeProxyJSONError(w, http.StatusUnauthorized, api.CodeUnauthenticated, "service credential is unavailable")
		return
	}

	// Bind outbound request lifecycle to BOTH caller request context and active
	// turn cancellation context so turn cancel/timeout aborts in-flight calls.
	outCtx, cancelOut := context.WithCancel(r.Context())
	defer cancelOut()
	stopTurnCancel := context.AfterFunc(binding.ctx, cancelOut)
	defer stopTurnCancel()

	target := *p.kodemaBase
	target.Path = strings.TrimRight(p.kodemaBase.Path, "/") + upstreamPath
	target.RawPath = ""
	target.RawQuery = r.URL.RawQuery

	outReq, err := http.NewRequestWithContext(outCtx, r.Method, target.String(), r.Body)
	if err != nil {
		writeProxyJSONError(w, http.StatusInternalServerError, api.CodeInternalFailure, "failed to construct upstream LLM request")
		return
	}
	reqConnHeaders := parseConnectionTokens(r.Header)
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if isStrippedProxyRequestHeader(lower) || reqConnHeaders[lower] {
			continue
		}
		for _, v := range values {
			outReq.Header.Add(name, v)
		}
	}
	outReq.Header.Set("Authorization", bearer)
	if binding.turnID != "" {
		outReq.Header.Set("X-Kodema-Turn", binding.turnID)
		outReq.Header.Set("X-Kodema-Turn-Claim", binding.turnClaim)
	} else {
		outReq.Header.Set("X-Kodema-Execution", binding.executionID)
		outReq.Header.Set("X-Kodema-Action", binding.actionID)
	}
	outReq.ContentLength = r.ContentLength

	resp, err := p.client.Do(outReq)
	if err != nil {
		if binding.ctx.Err() != nil || outCtx.Err() != nil {
			writeProxyJSONError(w, http.StatusRequestTimeout, api.CodeDeadlineExpired, "attributed LLM request cancelled")
			return
		}
		writeProxyJSONError(w, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "Kodema LLM proxy is unreachable")
		return
	}
	defer func() { _ = resp.Body.Close() }()

	bodyReader := io.Reader(resp.Body)
	if resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices {
		binding.nonTransientErr.Store("")
	} else if resp.StatusCode == http.StatusTooManyRequests || shouldInspectUpstreamErrorStatus(resp.StatusCode) {
		var peekBuf [4096]byte
		n, peekErr := io.ReadFull(resp.Body, peekBuf[:])
		peeked := peekBuf[:n]
		if resp.StatusCode == http.StatusTooManyRequests {
			if isKodemaBudgetExceeded429(resp.Header, peeked) {
				binding.budgetExceeded.Store(true)
			}
		} else if detail, ok := classifyUpstreamNonTransientError(resp.StatusCode, peeked); ok {
			binding.nonTransientErr.Store(detail)
		}
		if peekErr == nil || errors.Is(peekErr, io.EOF) || errors.Is(peekErr, io.ErrUnexpectedEOF) {
			bodyReader = io.MultiReader(bytes.NewReader(peeked), resp.Body)
		} else {
			if binding.ctx.Err() != nil {
				writeProxyJSONError(w, http.StatusRequestTimeout, api.CodeDeadlineExpired, "attributed LLM request cancelled")
				return
			}
			bodyReader = io.MultiReader(bytes.NewReader(peeked), proxyErrReader{err: peekErr})
		}
	}

	respConnHeaders := parseConnectionTokens(resp.Header)
	for name, values := range resp.Header {
		lower := strings.ToLower(name)
		if isStrippedProxyResponseHeader(lower) || respConnHeaders[lower] {
			continue
		}
		for _, v := range values {
			w.Header().Add(name, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	flusher, canFlush := w.(http.Flusher)
	if canFlush {
		flusher.Flush()
	}

	buf := make([]byte, 32*1024)
	for {
		n, readErr := bodyReader.Read(buf)
		if n > 0 {
			if binding.ctx.Err() != nil {
				panic(http.ErrAbortHandler)
			}
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}
		if readErr == io.EOF {
			if binding.ctx.Err() != nil {
				panic(http.ErrAbortHandler)
			}
			return
		}
		if readErr != nil {
			panic(http.ErrAbortHandler)
		}
	}
}

type proxyErrReader struct {
	err error
}

func (r proxyErrReader) Read([]byte) (int, error) {
	return 0, r.err
}

// isKodemaBudgetExceeded429 reports whether an upstream HTTP 429 response
// represents a terminal Kodema budget_exceeded rejection rather than a
// transient provider rate-limit 429.
func isKodemaBudgetExceeded429(header http.Header, bodyPrefix []byte) bool {
	if strings.EqualFold(strings.TrimSpace(header.Get("X-Kodema-Error")), api.CodeBudgetExceeded) {
		return true
	}
	var env struct {
		Code  string          `json:"code"`
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(bodyPrefix, &env) == nil {
		if strings.EqualFold(strings.TrimSpace(env.Code), api.CodeBudgetExceeded) {
			return true
		}
		if len(env.Error) > 0 {
			var errStr string
			if json.Unmarshal(env.Error, &errStr) == nil &&
				strings.Contains(strings.ToLower(errStr), api.CodeBudgetExceeded) {
				return true
			}
			var errObj struct {
				Code    string `json:"code"`
				Type    string `json:"type"`
				Message string `json:"message"`
			}
			if json.Unmarshal(env.Error, &errObj) == nil {
				if strings.EqualFold(strings.TrimSpace(errObj.Code), api.CodeBudgetExceeded) ||
					strings.EqualFold(strings.TrimSpace(errObj.Type), api.CodeBudgetExceeded) ||
					strings.Contains(strings.ToLower(errObj.Message), api.CodeBudgetExceeded) {
					return true
				}
			}
		}
	}
	return strings.Contains(strings.ToLower(string(bodyPrefix)), api.CodeBudgetExceeded)
}

// authenticateLocalCaller extracts and validates the presented local API key.
// If the key matches an active per-turn ephemeral token, it returns that exact
// *proxyTurnBinding (strict per-turn credential isolation). If
// RequirePerTurnToken is false and the key matches the shared LocalAPIKey, it
// returns (nil, nil). Otherwise it fails closed.
func (p *LLMProxy) authenticateLocalCaller(header http.Header) (*proxyTurnBinding, error) {
	if p == nil || (!p.requirePerTurnToken && p.localAPIKey == "") {
		return nil, errors.New("local LLM proxy authentication is not configured")
	}
	var bearer string
	for _, value := range header.Values("Authorization") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if len(trimmed) < len("Bearer ") || !strings.EqualFold(trimmed[:len("Bearer ")], "Bearer ") {
			return nil, errors.New("invalid Authorization header for local LLM proxy: expected Bearer token")
		}
		tok := strings.TrimSpace(trimmed[len("Bearer "):])
		if tok == "" {
			return nil, errors.New("invalid Authorization header for local LLM proxy: expected Bearer token")
		}
		if bearer != "" && subtle.ConstantTimeCompare([]byte(bearer), []byte(tok)) != 1 {
			return nil, errors.New("conflicting Authorization headers presented to local LLM proxy")
		}
		bearer = tok
	}

	var apiKey string
	for _, value := range header.Values("X-Api-Key") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if apiKey != "" && subtle.ConstantTimeCompare([]byte(apiKey), []byte(trimmed)) != 1 {
			return nil, errors.New("conflicting X-Api-Key headers presented to local LLM proxy")
		}
		apiKey = trimmed
	}

	var googHeader string
	for _, value := range header.Values("X-Goog-Api-Key") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if googHeader != "" && subtle.ConstantTimeCompare([]byte(googHeader), []byte(trimmed)) != 1 {
			return nil, errors.New("conflicting X-Goog-Api-Key headers presented to local LLM proxy")
		}
		googHeader = trimmed
	}

	var presented string
	for _, candidate := range []string{bearer, apiKey, googHeader} {
		if candidate == "" {
			continue
		}
		if presented != "" && subtle.ConstantTimeCompare([]byte(presented), []byte(candidate)) != 1 {
			return nil, errors.New("conflicting credential headers presented to local LLM proxy")
		}
		presented = candidate
	}
	if presented == "" {
		return nil, errors.New("missing local LLM proxy API key: supply Authorization: Bearer, X-Api-Key, or X-Goog-Api-Key")
	}

	// First check active per-turn ephemeral tokens by scanning all active
	// bindings in constant time without early exit (no hash-table timing leak
	// and no weak sensitive-data hashing).
	var turnBinding *proxyTurnBinding
	p.mu.RLock()
	for _, b := range p.turns {
		if subtle.ConstantTimeCompare([]byte(presented), []byte(b.token)) == 1 {
			turnBinding = b
		}
	}
	p.mu.RUnlock()
	if turnBinding != nil {
		return turnBinding, nil
	}

	if p.requirePerTurnToken {
		return nil, errors.New("mismatched local LLM proxy per-turn token")
	}

	// Fall back to shared LocalAPIKey (used by static-config harnesses such as OpenCode).
	if subtle.ConstantTimeCompare([]byte(presented), []byte(p.localAPIKey)) == 1 {
		return nil, nil
	}
	return nil, errors.New("mismatched local LLM proxy API key")
}

func (p *LLMProxy) resolveTurnAndPath(r *http.Request, tokenBinding *proxyTurnBinding) (*proxyTurnBinding, string, int, string, string) {
	if r == nil || r.URL == nil {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid LLM proxy request URL"
	}
	if r.URL.Fragment != "" {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "fragments are not permitted on LLM proxy paths"
	}
	if strings.ContainsAny(r.URL.RawQuery, "\r\n\x00") {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "query string contains invalid control characters"
	}
	for _, encoded := range []string{r.URL.EscapedPath(), r.URL.RawPath} {
		lower := strings.ToLower(encoded)
		if strings.Contains(lower, "%2f") || strings.Contains(lower, "%5c") || strings.Contains(lower, "%00") {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "LLM proxy path contains an encoded path separator or NUL byte"
		}
	}

	path := r.URL.Path
	if r.URL.RawPath != "" && hasUnsafeProxyPath(r.URL.RawPath) {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "LLM proxy raw path contains invalid characters or relative segments"
	}
	if hasUnsafeProxyPath(path) {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "LLM proxy path contains invalid characters or relative segments"
	}

	p.mu.RLock()
	defer p.mu.RUnlock()

	sessVals := r.Header.Values("X-OpenCode-Session")

	// Explicit path-scoped routing for disposable turns: /dturn/{turnID}/llm/{provider}/...
	if strings.HasPrefix(path, "/dturn/") {
		rest := strings.TrimPrefix(path, "/dturn/")
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) != 2 {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid disposable-turn LLM proxy path"
		}
		turnID, llmPath := parts[0], "/"+parts[1]
		if !id.Valid(turnID) {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid turn id in disposable-turn LLM proxy path"
		}
		if err := validateProxyLLMPath(llmPath); err != nil {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, err.Error()
		}
		binding, ok := p.turns["dturn/"+turnID]
		if !ok {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "no active disposable Kodema turn for LLM proxy request"
		}
		if tokenBinding != nil && tokenBinding != binding {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "per-turn proxy token does not match disposable-turn LLM proxy path"
		}
		if len(sessVals) > 0 {
			if status, code, msg := p.verifySessionBindingHeader(sessVals, binding, "X-OpenCode-Session header does not match disposable-turn LLM proxy path"); status != 0 {
				return nil, "", status, code, msg
			}
		}
		return binding, llmPath, 0, "", ""
	}

	// Explicit path-scoped routing: /turn/{exec}/{action}/llm/{provider}/...
	if strings.HasPrefix(path, "/turn/") {
		rest := strings.TrimPrefix(path, "/turn/")
		parts := strings.SplitN(rest, "/", 3)
		if len(parts) != 3 {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid turn-scoped LLM proxy path"
		}
		execID, actID, llmPath := parts[0], parts[1], "/"+parts[2]
		if _, err := id.ParseExecutionID(execID); err != nil {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid execution id in turn-scoped LLM proxy path"
		}
		if _, err := id.ParseActionID(actID); err != nil {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, "invalid action id in turn-scoped LLM proxy path"
		}
		if err := validateProxyLLMPath(llmPath); err != nil {
			return nil, "", http.StatusBadRequest, api.CodeInvalidInput, err.Error()
		}
		binding, ok := p.turns[execID+"/"+actID]
		if !ok {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "no active attributed Kodema turn for LLM proxy request"
		}
		if tokenBinding != nil && tokenBinding != binding {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "per-turn proxy token does not match turn-scoped LLM proxy path"
		}
		if len(sessVals) > 0 {
			if status, code, msg := p.verifySessionBindingHeader(sessVals, binding, "X-OpenCode-Session header does not match turn-scoped LLM proxy path"); status != 0 {
				return nil, "", status, code, msg
			}
		}
		return binding, llmPath, 0, "", ""
	}

	if err := validateProxyLLMPath(path); err != nil {
		return nil, "", http.StatusBadRequest, api.CodeInvalidInput, err.Error()
	}

	// Explicit header attribution override if provided (partial or conflicting
	// attribution headers always fail closed).
	execVals := r.Header.Values("X-Kodema-Execution")
	actVals := r.Header.Values("X-Kodema-Action")
	if len(execVals) > 0 || len(actVals) > 0 {
		execHdr, okExec := singleTrimmedProxyHeader(execVals)
		actHdr, okAct := singleTrimmedProxyHeader(actVals)
		if !okExec || !okAct {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "explicit LLM proxy attribution requires single X-Kodema-Execution and X-Kodema-Action headers"
		}
		binding, ok := p.turns[execHdr+"/"+actHdr]
		if !ok {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "no active attributed Kodema turn matches attribution headers"
		}
		if tokenBinding != nil && tokenBinding != binding {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "per-turn proxy token does not match attribution headers"
		}
		if len(sessVals) > 0 {
			if status, code, msg := p.verifySessionBindingHeader(sessVals, binding, "X-OpenCode-Session header does not match active attribution headers"); status != 0 {
				return nil, "", status, code, msg
			}
		}
		return binding, path, 0, "", ""
	}

	// If authenticated via unique per-turn token, route directly to its exact turn!
	if tokenBinding != nil {
		if len(sessVals) > 0 {
			if status, code, msg := p.verifySessionBindingHeader(sessVals, tokenBinding, "X-OpenCode-Session header does not match per-turn proxy token"); status != 0 {
				return nil, "", status, code, msg
			}
		}
		return tokenBinding, path, 0, "", ""
	}

	if len(sessVals) > 0 {
		sessHdr, okSess := singleTrimmedProxyHeader(sessVals)
		if !okSess {
			return nil, "", http.StatusForbidden, api.CodeForbidden, "explicit LLM proxy session attribution requires a single non-empty X-OpenCode-Session header"
		}
		if binding, ok := p.sessions[sessHdr]; ok {
			return binding, path, 0, "", ""
		}
		return nil, "", http.StatusForbidden, api.CodeForbidden, "no active attributed Kodema turn matches X-OpenCode-Session header"
	}

	// Implicit attribution is permitted ONLY when exactly one turn is active.
	switch len(p.turns) {
	case 0:
		return nil, "", http.StatusForbidden, api.CodeForbidden, "no active attributed Kodema turn for LLM proxy request"
	case 1:
		for _, binding := range p.turns {
			return binding, path, 0, "", ""
		}
	default:
		return nil, "", http.StatusConflict, api.CodeVersionConflict, "ambiguous LLM proxy request: multiple active Kodema turns require per-turn token, X-OpenCode-Session, explicit turn routing, or attribution headers"
	}
	return nil, "", http.StatusForbidden, api.CodeForbidden, "no active attributed Kodema turn for LLM proxy request"
}

func (p *LLMProxy) verifySessionBindingHeader(sessVals []string, expected *proxyTurnBinding, mismatchMsg string) (int, string, string) {
	sessHdr, okSess := singleTrimmedProxyHeader(sessVals)
	if !okSess {
		return http.StatusForbidden, api.CodeForbidden, "explicit LLM proxy session attribution requires a single non-empty X-OpenCode-Session header"
	}
	sessBinding, okSessBind := p.sessions[sessHdr]
	if !okSessBind || sessBinding != expected {
		return http.StatusForbidden, api.CodeForbidden, mismatchMsg
	}
	return 0, "", ""
}

func hasUnsafeProxyPath(rawPath string) bool {
	if rawPath == "" || rawPath[0] != '/' {
		return true
	}
	for i := 0; i < len(rawPath); i++ {
		ch := rawPath[i]
		if ch < 0x20 || ch == 0x7f || ch == '\\' || ch == '@' {
			return true
		}
	}
	for _, seg := range strings.Split(rawPath[1:], "/") {
		if seg == "" || seg == "." || seg == ".." {
			return true
		}
	}
	return false
}

func validateProxyLLMPath(rawPath string) error {
	if !strings.HasPrefix(rawPath, "/llm/") {
		return fmt.Errorf("LLM proxy path must start with /llm/")
	}
	rest := strings.TrimPrefix(rawPath, "/llm/")
	provider, upstreamRel, ok := strings.Cut(rest, "/")
	if !ok || provider == "" || upstreamRel == "" {
		return fmt.Errorf("LLM proxy path must include provider and upstream path")
	}
	if _, err := id.ParseActionName(provider); err != nil {
		return fmt.Errorf("LLM proxy provider name %q is invalid", provider)
	}
	for i := 0; i < len(upstreamRel); i++ {
		ch := upstreamRel[i]
		if ch < 0x20 || ch == 0x7f || ch == '\\' || ch == '@' {
			return fmt.Errorf("LLM proxy upstream path contains invalid characters")
		}
	}
	for _, segment := range strings.Split(upstreamRel, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return fmt.Errorf("LLM proxy upstream path contains an empty or relative segment")
		}
	}
	return nil
}

func singleTrimmedProxyHeader(values []string) (string, bool) {
	var found string
	for _, v := range values {
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return "", false
		}
		if found != "" {
			return "", false
		}
		found = trimmed
	}
	return found, found != ""
}

func parseConnectionTokens(header http.Header) map[string]bool {
	var tokens map[string]bool
	for _, value := range header.Values("Connection") {
		for _, part := range strings.Split(value, ",") {
			token := strings.ToLower(strings.TrimSpace(part))
			if token == "" {
				continue
			}
			if tokens == nil {
				tokens = make(map[string]bool)
			}
			tokens[token] = true
		}
	}
	return tokens
}

func isStrippedProxyRequestHeader(lower string) bool {
	switch lower {
	case "authorization",
		"x-api-key",
		"x-goog-api-key",
		"x-kodema-execution",
		"x-kodema-action",
		"x-kodema-turn",
		"x-kodema-turn-claim",
		"x-opencode-session",
		"host",
		"cookie",
		"proxy-authorization",
		"proxy-authenticate",
		"proxy-connection",
		"connection",
		"keep-alive",
		"transfer-encoding",
		"upgrade",
		"te",
		"trailer":
		return true
	default:
		return false
	}
}

func isStrippedProxyResponseHeader(lower string) bool {
	switch lower {
	case "connection",
		"keep-alive",
		"transfer-encoding",
		"upgrade",
		"te",
		"trailer",
		"proxy-connection",
		"proxy-authenticate",
		"proxy-authorization",
		"content-length":
		return true
	default:
		return false
	}
}

func writeProxyJSONError(w http.ResponseWriter, status int, code, message string) {
	body, _ := json.Marshal(api.Error{Code: code, Message: message})
	w.Header().Set("Content-Type", api.MediaType)
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
