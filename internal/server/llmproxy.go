package server

// Streaming credential-injecting LLM proxy for external coding agents.
//
// Workloads running inside container actions authenticate with their mounted
// Kodema execution credential (`Authorization: Bearer kodex...`,
// `x-api-key: kodex...`, or `x-goog-api-key: kodex...`) against
// `/llm/{provider}/{upstream_path...}` (such as `POST /llm/anthropic/v1/messages`,
// `POST /llm/openai/v1/responses`, or `POST /llm/google/v1beta/models/gemini-2.5-flash:generateContent`).
//
// Before any upstream connection is opened or any secret is resolved, the proxy
// authenticates the caller, requires an active workload execution principal,
// re-reads current execution/action state and `ExecConfiguredModels` authority,
// enforces the active action's remaining deadline, strips the caller's Kodema
// credential, resolves the provider secret through the gateway secret policy in
// the execution's scope, and streams response chunks (including SSE
// `text/event-stream` events) immediately without following redirects.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/platform"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/secret"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/server/bridges"
)

const (
	// llmProxyPathPrefix is the HTTP path prefix of the streaming LLM proxy.
	llmProxyPathPrefix = "/llm/"
	// headerLLMProxyExecution carries the execution ID attributed to a service
	// LLM proxy call (required for kodsvc. execution calls, stripped before upstream).
	headerLLMProxyExecution = "X-Kodema-Execution"
	// headerLLMProxyAction carries the active request action ID attributed to a
	// service LLM proxy call (required for kodsvc. execution calls, stripped before upstream).
	headerLLMProxyAction = "X-Kodema-Action"
	// headerLLMProxyTurn carries the active disposable turn ID attributed to a
	// service LLM proxy call (required for kodsvc. turn calls, stripped before upstream).
	headerLLMProxyTurn = "X-Kodema-Turn"
	// headerLLMProxyTurnClaim carries the unguessable active claim proof for a
	// service turn LLM proxy call (stripped before upstream, never logged).
	headerLLMProxyTurnClaim = "X-Kodema-Turn-Claim"
	// operationLLMProxyInvoke is the registry operation whose execution
	// permission (ExecConfiguredModels) and live authority checks govern
	// workload LLM proxy access.
	operationLLMProxyInvoke authorize.OperationName = "model.invoke"
	// maxLLMProxyResponseBytes bounds one streamed upstream response body.
	maxLLMProxyResponseBytes int64 = 64 << 20
	// defaultLLMProxyWatchInterval is how often an open stream re-checks that
	// its execution and container/request action remain active and within deadline.
	defaultLLMProxyWatchInterval = 100 * time.Millisecond
	// maxLLMProxyTurnWatchInterval caps turn watch polling so claim revocation,
	// cancellation, reassignment, service disablement, and lease expiry cut off
	// well within 3 seconds even when notifications are dropped.
	maxLLMProxyTurnWatchInterval = 1 * time.Second
	// llmProxyRevalidateTimeout bounds one live-stream revalidation DB check so
	// a slow check cannot blow past the 3-second cutoff window.
	llmProxyRevalidateTimeout = 1 * time.Second
)

var errLLMProxyRedirectRefused = errors.New("llm proxy refuses upstream redirects")

// llmProxyDependencies is the complete set of trusted configuration and
// injected boundaries one enabled LLM proxy needs.
type llmProxyDependencies struct {
	Config         *ModelsConfig
	Profile        Profile
	InstallationID string
	Controller     store.Controller
	Executions     gateway.ExecutionReader
	Turns          *turn.Service
	Principals     authorize.CurrentPrincipal
	Authority      authorize.AuthorityReader
	Lookup         secret.NameLookup
	Cipher         secret.EnvelopeCipher
	Store          store.Executor
	Scanner        store.Scanner
	BudgetTracker  *gateway.BudgetTracker
	NewUsageID     func() (gateway.UsageID, error)
	NewEventID     func() (id.EventID, error)
	OnBudgetEvent  func(tenancy.Scope)
	Clock          Clock
	Transport      http.RoundTripper
	WatchInterval  time.Duration
}

type resolvedProvider struct {
	name               string
	baseURL            *url.URL
	secretName         id.SecretName
	useXAPIKey         bool
	useXGoogAPIKey     bool
	explicitAuthHeader bool
	anthropicVersion   string
	maxRequestBytes    int
	timeout            time.Duration
}

// disabledLLMProxyHandler fails closed with 404 when no providers are enabled.
type disabledLLMProxyHandler struct{}

func (disabledLLMProxyHandler) ServeHTTP(writer http.ResponseWriter, _ *http.Request) {
	writeHTTPError(writer, fault.New(fault.NotFound, "the optional LLM proxy is not enabled"))
}

// llmProxyHandler serves `/llm/{provider}/{upstream_path...}` for active
// workload executions holding ExecConfiguredModels and for enabled project
// services holding an active attributed `request: service/<id>` action.
type llmProxyHandler struct {
	providers     map[providerScopeKey]resolvedProvider
	principals    authorize.CurrentPrincipal
	authority     authorize.AuthorityReader
	controller    store.Controller
	executions    gateway.ExecutionReader
	turns         *turn.Service
	secrets       secret.Resolver
	store         store.Executor
	budgets       *gateway.BudgetTracker
	newUsageID    func() (gateway.UsageID, error)
	client        *http.Client
	clock         Clock
	watchInterval time.Duration
}

// admittedLLMCaller carries the verified execution/action or turn attribution
// and deadline for one authorized LLM proxy call (either workload kodex. or
// attributed service kodsvc.).
type admittedLLMCaller struct {
	Principal   identity.Principal
	ThreadID    id.ThreadID
	ExecutionID id.ExecutionID
	ActionID    id.ActionID
	TurnID      turn.TurnID
	TurnClaim   string
	Deadline    time.Time
	ServiceMode bool
	TurnMode    bool
}

// newLLMProxyHandler validates and constructs the optional streaming LLM proxy.
// When Config is nil or declares no Providers, the returned handler answers 404
// and adopts no transport.
func newLLMProxyHandler(deps llmProxyDependencies) (http.Handler, func(context.Context) error, error) {
	if deps.Config == nil {
		return disabledLLMProxyHandler{}, nil, nil
	}
	if err := deps.Config.validate(deps.Profile); err != nil {
		return nil, nil, err
	}
	if len(deps.Config.Providers) == 0 {
		return disabledLLMProxyHandler{}, nil, nil
	}
	switch {
	case deps.InstallationID == "":
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires an installation id")
	case deps.Controller == nil && deps.Executions == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires a controller or execution reader")
	case deps.Principals == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires a principal resolver")
	case deps.Authority == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires an authority reader")
	case deps.Lookup == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires a secret name lookup")
	case deps.Cipher == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires an envelope cipher")
	case deps.Clock == nil:
		return nil, nil, fault.New(fault.InvalidInput, "LLM proxy requires a clock")
	}

	policy, err := bridges.NewGatewayNamePolicy(llmProxySecretRules(deps.Config))
	if err != nil {
		return nil, nil, err
	}
	secrets, err := secret.NewResolver(secret.ResolverConfig{
		InstallationID: deps.InstallationID,
		Policy:         policy,
		Lookup:         deps.Lookup,
		Cipher:         deps.Cipher,
	})
	if err != nil {
		return nil, nil, err
	}

	executions := deps.Executions
	if executions == nil {
		permissions, err := bridges.NewPermissionSource(authorize.ExecConfiguredModels, deps.Clock)
		if err != nil {
			return nil, nil, err
		}
		reader, err := platform.NewExecutionReader(deps.Controller, permissions)
		if err != nil {
			return nil, nil, err
		}
		executions = reader
	}

	providers := make(map[providerScopeKey]resolvedProvider, len(deps.Config.Providers))
	for _, entry := range deps.Config.Providers {
		baseURL, err := deriveProviderBaseURL(entry.BaseURL, entry.Endpoint)
		if err != nil {
			return nil, nil, err
		}
		useXAPIKey := providerUsesXAPIKey(entry, baseURL)
		useXGoogAPIKey := providerUsesXGoogAPIKey(entry, baseURL)
		explicitAuthHeader := strings.TrimSpace(entry.AuthHeader) != ""
		anthropicVersion := strings.TrimSpace(entry.AnthropicVersion)
		if anthropicVersion == "" && entry.Name == "anthropic" {
			anthropicVersion = DefaultAnthropicVersion
		}
		maxReq := entry.MaxRequestBytes
		if maxReq == 0 {
			maxReq = DefaultLLMProxyMaxRequestBytes
		}
		providers[providerScopeKey{scope: entry.Scope, name: entry.Name}] = resolvedProvider{
			name:               entry.Name,
			baseURL:            baseURL,
			secretName:         entry.SecretName,
			useXAPIKey:         useXAPIKey,
			useXGoogAPIKey:     useXGoogAPIKey,
			explicitAuthHeader: explicitAuthHeader,
			anthropicVersion:   anthropicVersion,
			maxRequestBytes:    maxReq,
			timeout:            entry.Timeout,
		}
	}

	transport := deps.Transport
	var stop func(context.Context) error
	if transport == nil {
		transport, stop = deps.Config.transportFor()
	}
	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errLLMProxyRedirectRefused
		},
	}

	watchInterval := deps.WatchInterval
	if watchInterval <= 0 {
		watchInterval = defaultLLMProxyWatchInterval
	}

	budgets := deps.BudgetTracker
	if budgets == nil {
		var budgetErr error
		budgets, budgetErr = newSharedBudgetTracker(deps.Config, deps.Store, deps.Scanner, deps.Clock, deps.NewEventID, deps.OnBudgetEvent)
		if budgetErr != nil {
			return nil, nil, budgetErr
		}
	} else if deps.Clock != nil {
		budgets.SetClockIfUnset(deps.Clock.Now)
	}

	return &llmProxyHandler{
		providers:     providers,
		principals:    deps.Principals,
		authority:     deps.Authority,
		controller:    deps.Controller,
		executions:    executions,
		turns:         deps.Turns,
		secrets:       secrets,
		store:         deps.Store,
		budgets:       budgets,
		newUsageID:    deps.NewUsageID,
		client:        client,
		clock:         deps.Clock,
		watchInterval: watchInterval,
	}, stop, nil
}

func providerUsesXAPIKey(entry ModelProviderConfig, baseURL *url.URL) bool {
	switch strings.ToLower(strings.TrimSpace(entry.AuthHeader)) {
	case "x-api-key":
		return true
	case "authorization", "x-goog-api-key":
		return false
	}
	if entry.Name == "anthropic" {
		return true
	}
	host := strings.ToLower(baseURL.Hostname())
	return host == "api.anthropic.com" || strings.HasSuffix(host, ".anthropic.com")
}

func providerUsesXGoogAPIKey(entry ModelProviderConfig, baseURL *url.URL) bool {
	switch strings.ToLower(strings.TrimSpace(entry.AuthHeader)) {
	case "x-goog-api-key":
		return true
	case "authorization", "x-api-key":
		return false
	}
	if entry.Name == "google" || entry.Name == "gemini" {
		return true
	}
	host := strings.ToLower(baseURL.Hostname())
	return host == "generativelanguage.googleapis.com"
}

func isAnthropicMessagesPath(upstreamPath string) bool {
	return upstreamPath == "/messages" ||
		upstreamPath == "/v1/messages" ||
		upstreamPath == "/messages/count_tokens" ||
		upstreamPath == "/v1/messages/count_tokens"
}

func isGeminiActionPath(upstreamPath string) bool {
	trimmed := upstreamPath
	for _, prefix := range []string{"/v1beta/", "/v1alpha/", "/v1/"} {
		if strings.HasPrefix(trimmed, prefix) {
			trimmed = "/" + strings.TrimPrefix(trimmed, prefix)
			break
		}
	}
	if trimmed == "/interactions" || strings.HasPrefix(trimmed, "/interactions/") {
		return true
	}
	if !strings.HasPrefix(trimmed, "/models/") {
		return false
	}
	rest := strings.TrimPrefix(trimmed, "/models/")
	return strings.Contains(rest, ":")
}

func (handler *llmProxyHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if handler == nil || request == nil || request.URL == nil {
		writeHTTPError(writer, fault.New(fault.NotFound, "the optional LLM proxy is not enabled"))
		return
	}
	if request.Method != http.MethodPost && request.Method != http.MethodGet {
		writeHTTPError(writer, fault.New(fault.NotFound, "no operation is bound to this method and path"))
		return
	}
	if request.URL.Fragment != "" {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "fragments are not permitted on LLM proxy paths"))
		return
	}
	if strings.ContainsAny(request.URL.RawQuery, "\r\n\x00") {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "query string contains invalid control characters"))
		return
	}
	lowerEscaped := strings.ToLower(request.URL.EscapedPath())
	if strings.Contains(lowerEscaped, "%2f") || strings.Contains(lowerEscaped, "%5c") || strings.Contains(lowerEscaped, "%00") {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "LLM proxy upstream path contains an encoded path separator"))
		return
	}

	providerName, upstreamPath, err := parseLLMProxyPath(request.URL.Path)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	credential, err := extractLLMProxyCredential(request.Header)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	if queryContainsLLMCredential(request.URL.RawQuery, credential) {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "workload credentials must not be sent in query parameters"))
		return
	}

	ctx := request.Context()
	if ctx.Err() != nil {
		writeHTTPError(writer, llmProxyDeadlineFault())
		return
	}

	admitted, scope, err := handler.authenticateAndAuthorize(ctx, credential, request.Header)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	provider, ok := handler.lookupProvider(scope, providerName)
	if !ok {
		writeHTTPError(writer, fault.New(fault.NotFound, "the requested model provider is not configured in this project"))
		return
	}

	var body []byte
	if request.Body != nil {
		data, readErr := io.ReadAll(io.LimitReader(request.Body, int64(provider.maxRequestBytes)+1))
		if readErr != nil {
			if ctx.Err() != nil {
				writeHTTPError(writer, llmProxyDeadlineFault())
				return
			}
			writeHTTPError(writer, fault.New(fault.InvalidInput, "LLM proxy request body could not be read"))
			return
		}
		if len(data) > provider.maxRequestBytes {
			writeLLMProxyEntityTooLarge(writer)
			return
		}
		body = data
	}

	if ctx.Err() != nil {
		writeHTTPError(writer, llmProxyDeadlineFault())
		return
	}

	trackUsage := request.Method == http.MethodPost && handler.store != nil && handler.newUsageID != nil
	var (
		requestedModel     string
		budgetHold         *gateway.BudgetHold
		upstreamDispatched bool
	)
	if request.Method == http.MethodPost {
		requestedModel = extractRequestedModel(body)
		if handler.budgets != nil {
			modelLabel, upstreamModel := formatProxyUsageModels(provider.name, requestedModel, "")
			var budgetErr error
			budgetHold, budgetErr = handler.budgets.Acquire(ctx, gateway.BudgetCheckRequest{
				Scope:         scope,
				PrincipalID:   admitted.Principal.ID,
				ThreadID:      admitted.ThreadID,
				ExecutionID:   admitted.ExecutionID,
				ActionID:      admitted.ActionID,
				TurnID:        string(admitted.TurnID),
				Model:         modelLabel,
				UpstreamModel: upstreamModel,
			})
			if budgetErr != nil {
				writeHTTPError(writer, budgetErr)
				return
			}
			defer func() {
				if upstreamDispatched {
					budgetHold.Reconcile()
				} else {
					budgetHold.Release()
				}
			}()
		}
		body = ensureOpenAIStreamIncludeUsage(upstreamPath, body)
	}

	providerSecret, err := handler.resolveProviderSecret(ctx, scope, provider.secretName)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	now := handler.clock.Now()
	if now.IsZero() {
		writeHTTPError(writer, fault.New(fault.InternalFailure, "LLM proxy clock returned no usable time"))
		return
	}
	remaining := admitted.Deadline.Sub(now)
	if remaining <= 0 {
		writeHTTPError(writer, llmProxyDeadlineFault())
		return
	}
	if provider.timeout > 0 && provider.timeout < remaining {
		remaining = provider.timeout
	}

	callCtx, cancel := context.WithTimeout(ctx, remaining)
	var stopWatch func()
	switch {
	case admitted.TurnMode:
		stopWatch = handler.startServiceTurnWatch(callCtx, cancel, credential, admitted.Principal.ID, admitted.TurnID, admitted.TurnClaim, admitted.Deadline, scope)
	case admitted.ServiceMode:
		stopWatch = handler.startServiceRequestWatch(callCtx, cancel, credential, admitted.Principal.ID, admitted.ExecutionID, admitted.ActionID, admitted.Deadline, scope)
	default:
		stopWatch = handler.startExecutionWatch(callCtx, cancel, admitted.Principal.ID, admitted.ExecutionID, admitted.ActionID, admitted.Deadline, scope)
	}
	defer stopWatch()
	// Deferred last so it runs first: stopWatch waits for the watcher, whose
	// in-flight reads end only when callCtx is cancelled.
	defer cancel()

	targetURL, err := joinLLMProviderURL(provider.baseURL, upstreamPath, request.URL.RawQuery)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	var bodyReader io.Reader
	if len(body) > 0 || request.Method == http.MethodPost {
		bodyReader = bytes.NewReader(body)
	}
	outbound, err := http.NewRequestWithContext(callCtx, request.Method, targetURL, bodyReader)
	if err != nil {
		writeHTTPError(writer, fault.New(fault.InternalFailure, "LLM proxy request could not be constructed"))
		return
	}
	if bodyReader != nil {
		outbound.ContentLength = int64(len(body))
	}

	copySafeOutboundHeaders(outbound.Header, request.Header, credential)
	inboundGoogOnly := hasNonEmptyHeaderValue(request.Header, "X-Goog-Api-Key") &&
		!hasNonEmptyHeaderValue(request.Header, "Authorization") &&
		!hasNonEmptyHeaderValue(request.Header, "X-Api-Key")
	// Multi-protocol gateways such as OpenCode Zen (/zen/v1) serve Anthropic
	// Messages (/messages) alongside OpenAI and Gemini endpoints under one base
	// URL, requiring x-api-key + anthropic-version on /messages, x-goog-api-key
	// on Gemini calls (including calls arriving via loopback proxies with
	// Authorization: Bearer), and Bearer auth on /chat/completions and
	// /responses. Respect an explicit AuthHeader when pinned by the operator.
	autoGemini := !provider.useXAPIKey && !provider.useXGoogAPIKey && !provider.explicitAuthHeader &&
		(inboundGoogOnly || isGeminiActionPath(upstreamPath))
	dualAnthropicMessages := !provider.useXAPIKey && !provider.useXGoogAPIKey && !provider.explicitAuthHeader && !autoGemini && isAnthropicMessagesPath(upstreamPath)
	switch {
	case provider.useXGoogAPIKey:
		outbound.Header.Set("x-goog-api-key", providerSecret)
	case provider.useXAPIKey:
		outbound.Header.Set("x-api-key", providerSecret)
	case autoGemini:
		outbound.Header.Set("x-goog-api-key", providerSecret)
	default:
		outbound.Header.Set("Authorization", "Bearer "+providerSecret)
		if dualAnthropicMessages {
			outbound.Header.Set("x-api-key", providerSecret)
		}
	}
	if outbound.Header.Get("anthropic-version") == "" {
		if provider.anthropicVersion != "" {
			outbound.Header.Set("anthropic-version", provider.anthropicVersion)
		} else if dualAnthropicMessages {
			outbound.Header.Set("anthropic-version", DefaultAnthropicVersion)
		}
	}

	upstreamDispatched = true
	response, err := handler.client.Do(outbound)
	if err != nil {
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		if errors.Is(err, errLLMProxyRedirectRefused) {
			if trackUsage {
				handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageFailed, api.ChatUsage{})
			}
			writeHTTPError(writer, fault.New(fault.DependencyUnavailable, "the configured model provider returned a redirect, which is refused"))
			return
		}
		if callCtx.Err() != nil || ctx.Err() != nil {
			if trackUsage {
				handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageUncertain, api.ChatUsage{})
			}
			writeHTTPError(writer, llmProxyDeadlineFault())
			return
		}
		if trackUsage {
			handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageFailed, api.ChatUsage{})
		}
		writeHTTPError(writer, fault.New(fault.DependencyUnavailable, "the configured model provider is unreachable"))
		return
	}
	if response == nil || response.Body == nil {
		if trackUsage {
			handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageUncertain, api.ChatUsage{})
		}
		writeHTTPError(writer, fault.New(fault.DependencyUnavailable, "the configured model provider returned no response"))
		return
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode >= 300 && response.StatusCode <= 399 {
		if trackUsage {
			handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageFailed, api.ChatUsage{})
		}
		writeHTTPError(writer, fault.New(fault.DependencyUnavailable, "the configured model provider returned a redirect, which is refused"))
		return
	}

	if callCtx.Err() != nil {
		if trackUsage {
			handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageUncertain, api.ChatUsage{})
		}
		writeHTTPError(writer, llmProxyDeadlineFault())
		return
	}

	copySafeResponseHeaders(writer.Header(), response.Header, providerSecret)
	contentType := response.Header.Get("Content-Type")
	if isEventStream(contentType) {
		if writer.Header().Get("Cache-Control") == "" {
			writer.Header().Set("Cache-Control", "no-cache")
		}
		writer.Header().Set("X-Accel-Buffering", "no")
	}

	var usageTracker *llmProxyUsageTracker
	if trackUsage && response.StatusCode >= 200 && response.StatusCode <= 299 {
		usageTracker = newLLMProxyUsageTracker(contentType)
	}

	flusher, canFlush := writer.(http.Flusher)
	writer.WriteHeader(response.StatusCode)
	if canFlush {
		flusher.Flush()
	}

	// The status is already sent, so a truncated stream aborts the response
	// instead of ending it as a clean EOF.
	buffer := make([]byte, 32*1024)
	redactor := newStreamSecretRedactor(providerSecret)
	var total int64
	for {
		n, readErr := response.Body.Read(buffer)
		if n > 0 {
			if callCtx.Err() != nil {
				if trackUsage {
					responseModel, _, _ := usageTracker.Finish()
					handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
				}
				panic(http.ErrAbortHandler)
			}
			total += int64(n)
			if total > maxLLMProxyResponseBytes {
				if trackUsage {
					responseModel, _, _ := usageTracker.Finish()
					handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
				}
				panic(http.ErrAbortHandler)
			}
			chunk := redactor.Process(buffer[:n])
			if len(chunk) > 0 {
				if usageTracker != nil {
					usageTracker.Observe(chunk)
				}
				if _, writeErr := writer.Write(chunk); writeErr != nil {
					if trackUsage {
						responseModel, _, _ := usageTracker.Finish()
						handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
					}
					return
				}
				if canFlush {
					flusher.Flush()
				}
			}
		}
		if readErr == io.EOF {
			// The provider sees the deadline or the cancellation too, and
			// may end its response cleanly because of it, so an end that
			// follows them is not proof the response is complete.
			if callCtx.Err() != nil {
				if trackUsage {
					responseModel, _, _ := usageTracker.Finish()
					handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
				}
				panic(http.ErrAbortHandler)
			}
			if tail := redactor.Flush(); len(tail) > 0 {
				if usageTracker != nil {
					usageTracker.Observe(tail)
				}
				if _, writeErr := writer.Write(tail); writeErr != nil {
					if trackUsage {
						responseModel, _, _ := usageTracker.Finish()
						handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
					}
					return
				}
				if canFlush {
					flusher.Flush()
				}
			}
			if trackUsage {
				if response.StatusCode >= 200 && response.StatusCode <= 299 {
					responseModel, usage, hasUsage := usageTracker.Finish()
					if hasUsage {
						handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageSucceeded, usage)
					} else {
						handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
					}
				} else {
					handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, "", gateway.UsageFailed, api.ChatUsage{})
				}
			}
			return
		}
		if readErr != nil {
			if trackUsage {
				responseModel, _, _ := usageTracker.Finish()
				handler.recordUsage(ctx, scope, admitted, provider.name, requestedModel, responseModel, gateway.UsageUncertain, api.ChatUsage{})
			}
			panic(http.ErrAbortHandler)
		}
	}
}

var llmProxyRedactedBytes = []byte("[REDACTED]")

// streamSecretRedactor redacts occurrences of a provider secret across
// arbitrary chunk read boundaries while holding back at most the longest
// trailing suffix that is a non-empty proper prefix of the secret. Normal
// chunks that do not end in a prefix of the secret are emitted immediately.
type streamSecretRedactor struct {
	secret  []byte
	pending []byte
}

func newStreamSecretRedactor(providerSecret string) *streamSecretRedactor {
	if providerSecret == "" {
		return &streamSecretRedactor{}
	}
	return &streamSecretRedactor{secret: []byte(providerSecret)}
}

func (r *streamSecretRedactor) Process(chunk []byte) []byte {
	if len(r.secret) == 0 || len(chunk) == 0 {
		return chunk
	}
	var input []byte
	hadPending := len(r.pending) > 0
	if hadPending {
		input = make([]byte, len(r.pending)+len(chunk))
		copy(input, r.pending)
		copy(input[len(r.pending):], chunk)
		r.pending = r.pending[:0]
	} else {
		input = chunk
	}

	var out []byte
	matched := false
	for {
		idx := bytes.Index(input, r.secret)
		if idx < 0 {
			break
		}
		matched = true
		out = append(out, input[:idx]...)
		out = append(out, llmProxyRedactedBytes...)
		input = input[idx+len(r.secret):]
	}

	hold := 0
	maxHold := min(len(input), len(r.secret)-1)
	for k := maxHold; k >= 1; k-- {
		if bytes.Equal(input[len(input)-k:], r.secret[:k]) {
			hold = k
			break
		}
	}
	emit := input[:len(input)-hold]
	if hold > 0 {
		r.pending = append(r.pending[:0], input[len(input)-hold:]...)
	}
	if !matched {
		return emit
	}
	return append(out, emit...)
}

func (r *streamSecretRedactor) Flush() []byte {
	if len(r.pending) == 0 {
		return nil
	}
	tail := append([]byte(nil), r.pending...)
	r.pending = r.pending[:0]
	return tail
}

func (handler *llmProxyHandler) recordUsage(
	ctx context.Context,
	scope tenancy.Scope,
	admitted admittedLLMCaller,
	providerName string,
	requestedModel string,
	responseModel string,
	outcome gateway.UsageOutcome,
	usage api.ChatUsage,
) {
	if handler == nil || handler.store == nil || handler.newUsageID == nil || handler.clock == nil {
		return
	}
	usageID, err := handler.newUsageID()
	if err != nil || usageID == "" {
		return
	}
	now := handler.clock.Now()
	if now.IsZero() {
		return
	}
	known := outcome == gateway.UsageSucceeded
	if !known {
		usage = api.ChatUsage{}
	}
	modelLabel, upstreamModel := formatProxyUsageModels(providerName, requestedModel, responseModel)
	record := gateway.UsageRecord{
		ID:            usageID,
		Scope:         scope,
		PrincipalID:   admitted.Principal.ID,
		ThreadID:      admitted.ThreadID,
		ExecutionID:   admitted.ExecutionID,
		ActionID:      admitted.ActionID,
		TurnID:        string(admitted.TurnID),
		Model:         modelLabel,
		UpstreamModel: upstreamModel,
		Outcome:       outcome,
		UsageKnown:    known,
		Usage:         usage,
		At:            now,
	}
	unit, err := record.Unit()
	if err != nil {
		return
	}
	usageCtx, cancelUsage := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelUsage()
	_, _ = handler.store.Execute(usageCtx, scope, unit)
}

func (handler *llmProxyHandler) authenticateAndAuthorize(
	ctx context.Context,
	credential string,
	header http.Header,
) (admittedLLMCaller, tenancy.Scope, error) {
	principal, err := handler.principals.Resolve(ctx, credential)
	if err != nil {
		if ctx.Err() != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, llmProxyDeadlineFault()
		}
		return admittedLLMCaller{}, tenancy.Scope{}, fault.Wrap(fault.Unauthenticated, "the presented credential could not be verified", err)
	}
	if err := principal.Validate(); err != nil {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.Wrap(fault.Unauthenticated, "the presented credential did not verify a usable principal", err)
	}
	switch principal.Kind {
	case identity.KindExecution:
		if principal.ExecutionID == "" {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Unauthenticated, "an execution credential did not verify an execution identity")
		}
		if !principal.Scope.ProjectScoped() {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "workload execution is not project scoped")
		}

		admitted, err := handler.executions.ReadExecution(ctx, principal.ExecutionID)
		if err != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, classifyLLMProxyAuthError(ctx, err)
		}
		if admitted.ExecutionID != principal.ExecutionID ||
			admitted.Principal.ID != principal.ID ||
			admitted.Principal.Scope != principal.Scope {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "the admitted execution does not match the presented principal")
		}

		scope := admitted.Principal.Scope
		decision, err := authorize.AuthorizeExecution(admitted, operationLLMProxyInvoke, scope)
		if err != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, classifyLLMProxyAuthError(ctx, err)
		}
		if decision != authorize.DecisionAllow {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "the execution does not hold the configured_models grant in this project")
		}
		if admitted.ActionID == "" || admitted.Deadline.IsZero() {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "an execution without an active bounded container action cannot invoke a configured model")
		}

		if err := handler.refreshExecutionAuthority(ctx, admitted.Principal.ID, admitted.ExecutionID, admitted.ActionID, admitted.Deadline, scope); err != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, err
		}
		var execThreadID id.ThreadID
		if row, rowErr := handler.readScopedRow(ctx, scope, "executions", string(admitted.ExecutionID)); rowErr == nil {
			if rawThread, ok := row.Values["thread_id"].(string); ok {
				execThreadID = id.ThreadID(rawThread)
			}
		}
		return admittedLLMCaller{
			Principal:   admitted.Principal,
			ThreadID:    execThreadID,
			ExecutionID: admitted.ExecutionID,
			ActionID:    admitted.ActionID,
			Deadline:    admitted.Deadline,
		}, scope, nil

	case identity.KindService:
		return handler.authorizeAttributedService(ctx, principal, header)

	default:
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "the LLM proxy accepts only workload execution or attributed service credentials")
	}
}

func (handler *llmProxyHandler) authorizeAttributedService(
	ctx context.Context,
	principal identity.Principal,
	header http.Header,
) (admittedLLMCaller, tenancy.Scope, error) {
	if !principal.Enabled {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "the service account is disabled")
	}
	if !principal.Scope.ProjectScoped() {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service LLM proxy access requires a project-scoped service account")
	}

	hasExecHeader := len(header.Values(headerLLMProxyExecution)) > 0 || len(header.Values(headerLLMProxyAction)) > 0
	hasTurnHeader := len(header.Values(headerLLMProxyTurn)) > 0 || len(header.Values(headerLLMProxyTurnClaim)) > 0
	if hasExecHeader && hasTurnHeader {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service LLM proxy call cannot mix execution/action and turn attribution headers")
	}

	if hasTurnHeader {
		if handler.turns == nil {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "turn LLM proxy attribution is not enabled")
		}
		rawTurn, ok := extractSingleTrimmedHeader(header, headerLLMProxyTurn)
		if !ok {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service turn LLM proxy calls require a single X-Kodema-Turn header")
		}
		rawClaim, ok := extractSingleTrimmedHeader(header, headerLLMProxyTurnClaim)
		if !ok {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service turn LLM proxy calls require a single X-Kodema-Turn-Claim header")
		}
		turnID, err := turn.ParseTurnID(rawTurn)
		if err != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "X-Kodema-Turn header is malformed")
		}
		activeTurn, err := handler.turns.VerifyActiveClaim(ctx, principal, principal.Scope, turnID, rawClaim)
		if err != nil {
			return admittedLLMCaller{}, tenancy.Scope{}, err
		}
		// Bound the admitted call by the turn's hard deadline, NOT the initial
		// renewable LeaseExpiresAt: live heartbeats extend LeaseExpiresAt in
		// the store and startServiceTurnWatch revalidates the live lease on
		// every tick via VerifyActiveClaim.
		return admittedLLMCaller{
			Principal:   principal,
			ThreadID:    activeTurn.ThreadID,
			TurnID:      activeTurn.ID,
			TurnClaim:   rawClaim,
			Deadline:    activeTurn.Deadline,
			ServiceMode: true,
			TurnMode:    true,
		}, principal.Scope, nil
	}

	rawExecution, ok := extractSingleTrimmedHeader(header, headerLLMProxyExecution)
	if !ok {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service LLM proxy calls require a single X-Kodema-Execution header (or X-Kodema-Turn + X-Kodema-Turn-Claim)")
	}
	rawAction, ok := extractSingleTrimmedHeader(header, headerLLMProxyAction)
	if !ok {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "service LLM proxy calls require a single X-Kodema-Action header")
	}
	executionID, err := id.ParseExecutionID(rawExecution)
	if err != nil {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "X-Kodema-Execution header is malformed")
	}
	actionID, err := id.ParseActionID(rawAction)
	if err != nil {
		return admittedLLMCaller{}, tenancy.Scope{}, fault.New(fault.Forbidden, "X-Kodema-Action header is malformed")
	}
	deadline, err := handler.verifyServiceRequestAttribution(ctx, principal.Scope, principal.ID, executionID, actionID)
	if err != nil {
		return admittedLLMCaller{}, tenancy.Scope{}, err
	}
	var execThreadID id.ThreadID
	if row, rowErr := handler.readScopedRow(ctx, principal.Scope, "executions", string(executionID)); rowErr == nil {
		if rawThread, ok := row.Values["thread_id"].(string); ok {
			execThreadID = id.ThreadID(rawThread)
		}
	}
	return admittedLLMCaller{
		Principal:   principal,
		ThreadID:    execThreadID,
		ExecutionID: executionID,
		ActionID:    actionID,
		Deadline:    deadline,
		ServiceMode: true,
	}, principal.Scope, nil
}

// verifyServiceRequestAttribution fails closed unless the named execution is
// running in the exact same (tenant, project) scope, the named action belongs
// to that execution, is an active running request action assigned to
// service/<servicePrincipalID>, has not reached its deadline, and live service/
// execution/action authority checks still hold.
func (handler *llmProxyHandler) verifyServiceRequestAttribution(
	ctx context.Context,
	scope tenancy.Scope,
	servicePrincipalID id.PrincipalID,
	executionID id.ExecutionID,
	actionID id.ActionID,
) (time.Time, error) {
	execRow, err := handler.readScopedRow(ctx, scope, "executions", string(executionID))
	if err != nil {
		return time.Time{}, err
	}
	execState, _ := execRow.Values["state"].(string)
	if execState != "running" {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed execution is not running")
	}

	actionRow, err := handler.readScopedRow(ctx, scope, "actions", string(actionID))
	if err != nil {
		return time.Time{}, err
	}
	rowExecID, _ := actionRow.Values["execution_id"].(string)
	if rowExecID != string(executionID) {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed action does not belong to the named execution")
	}
	actionKind, _ := actionRow.Values["kind"].(string)
	if actionKind != "request" {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed action is not a request action")
	}
	actionState, _ := actionRow.Values["state"].(string)
	if actionState != "running" {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action is not running")
	}
	if decision, ok := actionRow.Values["request_decision"].(string); ok && decision != "" {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action is already resolved")
	}
	deadline, ok := actionRow.Values["deadline"].(time.Time)
	if !ok || deadline.IsZero() {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action has no active deadline")
	}
	now := handler.clock.Now()
	if now.IsZero() {
		return time.Time{}, fault.New(fault.InternalFailure, "LLM proxy clock returned no usable time")
	}
	if !now.Before(deadline) {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action deadline has passed")
	}

	var assignment request.Assignment
	switch rawAssignment := actionRow.Values["request_assignment"].(type) {
	case []byte:
		if len(rawAssignment) == 0 || json.Unmarshal(rawAssignment, &assignment) != nil {
			return time.Time{}, fault.New(fault.Forbidden, "the attributed request action has an invalid assignment")
		}
	case string:
		if rawAssignment == "" || json.Unmarshal([]byte(rawAssignment), &assignment) != nil {
			return time.Time{}, fault.New(fault.Forbidden, "the attributed request action has an invalid assignment")
		}
	default:
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action has no assignment")
	}
	if !assignment.Valid() || assignment.Kind != request.AssignmentService || string(assignment.ServiceID) != string(servicePrincipalID) {
		return time.Time{}, fault.New(fault.Forbidden, "the attributed request action is not assigned to this service")
	}

	if err := handler.refreshServiceAuthority(ctx, servicePrincipalID, executionID, actionID, deadline, scope); err != nil {
		return time.Time{}, err
	}
	return deadline, nil
}

func (handler *llmProxyHandler) readScopedRow(
	ctx context.Context,
	scope tenancy.Scope,
	table string,
	rowID string,
) (store.Row, error) {
	if handler.store != nil {
		row, err := handler.store.Read(ctx, scope, table, rowID)
		if err != nil {
			if ctx.Err() != nil {
				return store.Row{}, llmProxyDeadlineFault()
			}
			if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
				return store.Row{}, fault.New(fault.Forbidden, "the attributed execution or action is not available in this project")
			}
			return store.Row{}, classifyLLMProxyAuthError(ctx, err)
		}
		if !rowMatchesScope(row, scope, false) {
			return store.Row{}, fault.New(fault.Forbidden, "the attributed execution or action is outside this project")
		}
		return row, nil
	}
	if handler.controller == nil {
		return store.Row{}, fault.New(fault.Forbidden, "attributed service execution state cannot be verified")
	}
	row, err := handler.controller.Read(ctx, table, rowID)
	if err != nil {
		if ctx.Err() != nil {
			return store.Row{}, llmProxyDeadlineFault()
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return store.Row{}, fault.New(fault.Forbidden, "the attributed execution or action is not available in this project")
		}
		return store.Row{}, classifyLLMProxyAuthError(ctx, err)
	}
	if !rowMatchesScope(row, scope, true) {
		return store.Row{}, fault.New(fault.Forbidden, "the attributed execution or action is outside this project")
	}
	return row, nil
}

func rowMatchesScope(row store.Row, scope tenancy.Scope, requireExplicit bool) bool {
	if rawTenant, present := row.Values["tenant_id"]; present && rawTenant != nil {
		tenant, ok := rawTenant.(string)
		if !ok || tenant != string(scope.TenantID) {
			return false
		}
	} else if requireExplicit {
		return false
	}
	if rawProject, present := row.Values["project_id"]; present && rawProject != nil {
		project, ok := rawProject.(string)
		if !ok || project != string(scope.ProjectID) {
			return false
		}
	} else if requireExplicit {
		return false
	}
	return true
}

func (handler *llmProxyHandler) refreshServiceAuthority(
	ctx context.Context,
	servicePrincipalID id.PrincipalID,
	executionID id.ExecutionID,
	actionID id.ActionID,
	deadline time.Time,
	scope tenancy.Scope,
) error {
	reads := []authorize.AuthorityRead{
		{
			Operation:   operationLLMProxyInvoke,
			Check:       authorize.CheckServiceEnabled,
			Scope:       scope,
			PrincipalID: servicePrincipalID,
			TargetID:    string(servicePrincipalID),
		},
		{
			Operation:   operationLLMProxyInvoke,
			Check:       authorize.CheckExecutionRunning,
			Scope:       scope,
			PrincipalID: servicePrincipalID,
			TargetID:    string(executionID),
		},
		{
			Operation:   operationLLMProxyInvoke,
			Check:       authorize.CheckActionDeadline,
			Scope:       scope,
			PrincipalID: servicePrincipalID,
			TargetID:    string(actionID),
		},
	}
	facts, err := handler.authority.Read(ctx, reads)
	if err != nil {
		if ctx.Err() != nil {
			return llmProxyDeadlineFault()
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return fault.New(fault.Forbidden, "attributed service authority is no longer active")
		}
		if _, ok := fault.ClassOf(err); ok {
			return err
		}
		return fault.Wrap(fault.InternalFailure, "current model authority could not be read", err)
	}
	if ctx.Err() != nil {
		return llmProxyDeadlineFault()
	}
	if err := authorize.Confirm(reads, facts); err != nil {
		return fault.New(fault.Forbidden, "attributed service authority check failed")
	}
	if !deadline.IsZero() && !handler.clock.Now().Before(deadline) {
		return fault.New(fault.Forbidden, "the attributed request action deadline has passed")
	}
	return nil
}

func (handler *llmProxyHandler) startServiceRequestWatch(
	ctx context.Context,
	cancel context.CancelFunc,
	credential string,
	servicePrincipalID id.PrincipalID,
	executionID id.ExecutionID,
	actionID id.ActionID,
	deadline time.Time,
	scope tenancy.Scope,
) func() {
	done := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(handler.watchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !deadline.IsZero() && !handler.clock.Now().Before(deadline) {
					cancel()
					return
				}
				principal, err := handler.principals.Resolve(ctx, credential)
				if err != nil || !principal.Enabled || principal.Kind != identity.KindService ||
					principal.ID != servicePrincipalID || principal.Scope != scope {
					cancel()
					return
				}
				if _, err := handler.verifyServiceRequestAttribution(ctx, scope, servicePrincipalID, executionID, actionID); err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(done)
			wg.Wait()
		})
	}
}

func (handler *llmProxyHandler) startServiceTurnWatch(
	ctx context.Context,
	cancel context.CancelFunc,
	credential string,
	servicePrincipalID id.PrincipalID,
	turnID turn.TurnID,
	claimToken string,
	deadline time.Time,
	scope tenancy.Scope,
) func() {
	interval := handler.watchInterval
	if interval <= 0 {
		interval = defaultLLMProxyWatchInterval
	}
	if interval > maxLLMProxyTurnWatchInterval {
		interval = maxLLMProxyTurnWatchInterval
	}
	done := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !deadline.IsZero() && !handler.clock.Now().Before(deadline) {
					cancel()
					return
				}
				checkCtx, checkCancel := context.WithTimeout(ctx, llmProxyRevalidateTimeout)
				principal, err := handler.principals.Resolve(checkCtx, credential)
				if err != nil || !principal.Enabled || principal.Kind != identity.KindService ||
					principal.ID != servicePrincipalID || principal.Scope != scope {
					checkCancel()
					cancel()
					return
				}
				if handler.turns == nil {
					checkCancel()
					cancel()
					return
				}
				if _, err := handler.turns.VerifyActiveClaim(checkCtx, principal, scope, turnID, claimToken); err != nil {
					checkCancel()
					cancel()
					return
				}
				checkCancel()
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(done)
			wg.Wait()
		})
	}
}

func extractSingleTrimmedHeader(header http.Header, name string) (string, bool) {
	values := header.Values(name)
	var found string
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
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

func (handler *llmProxyHandler) refreshExecutionAuthority(
	ctx context.Context,
	principalID id.PrincipalID,
	executionID id.ExecutionID,
	actionID id.ActionID,
	deadline time.Time,
	scope tenancy.Scope,
) error {
	operation, ok := authorize.LookupOperation(operationLLMProxyInvoke)
	if !ok {
		return fault.New(fault.InternalFailure, "model.invoke is not registered")
	}
	reads := make([]authorize.AuthorityRead, 0, len(operation.Authority))
	for _, check := range operation.Authority {
		read := authorize.AuthorityRead{
			Operation:   operation.Name,
			Required:    operation.Requires,
			Check:       check,
			Scope:       scope,
			PrincipalID: principalID,
		}
		switch check {
		case authorize.CheckExecutionRunning:
			read.TargetID = string(executionID)
		case authorize.CheckActionDeadline:
			read.TargetID = string(actionID)
		}
		reads = append(reads, read)
	}
	facts, err := handler.authority.Read(ctx, reads)
	if err != nil {
		if ctx.Err() != nil {
			return llmProxyDeadlineFault()
		}
		if _, ok := fault.ClassOf(err); ok {
			return err
		}
		return fault.Wrap(fault.InternalFailure, "current model authority could not be read", err)
	}
	if ctx.Err() != nil {
		return llmProxyDeadlineFault()
	}
	if err := authorize.Confirm(reads, facts); err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.Forbidden {
			for _, fact := range facts {
				if fact.Allowed {
					continue
				}
				if fact.Check == authorize.CheckActionDeadline {
					return llmProxyDeadlineFault()
				}
				break
			}
		}
		return err
	}
	if !deadline.IsZero() && !handler.clock.Now().Before(deadline) {
		return llmProxyDeadlineFault()
	}
	return nil
}

func (handler *llmProxyHandler) startExecutionWatch(
	ctx context.Context,
	cancel context.CancelFunc,
	principalID id.PrincipalID,
	executionID id.ExecutionID,
	actionID id.ActionID,
	deadline time.Time,
	scope tenancy.Scope,
) func() {
	done := make(chan struct{})
	var once sync.Once
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(handler.watchInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !deadline.IsZero() && !handler.clock.Now().Before(deadline) {
					cancel()
					return
				}
				admitted, err := handler.executions.ReadExecution(ctx, executionID)
				if err != nil {
					cancel()
					return
				}
				if admitted.ExecutionID != executionID ||
					admitted.Principal.ID != principalID ||
					admitted.ActionID != actionID {
					cancel()
					return
				}
				decision, err := authorize.AuthorizeExecution(admitted, operationLLMProxyInvoke, scope)
				if err != nil || decision != authorize.DecisionAllow {
					cancel()
					return
				}
				if err := handler.refreshExecutionAuthority(ctx, principalID, executionID, actionID, admitted.Deadline, scope); err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() {
		once.Do(func() {
			close(done)
			wg.Wait()
		})
	}
}

func (handler *llmProxyHandler) lookupProvider(scope tenancy.Scope, name string) (resolvedProvider, bool) {
	if provider, ok := handler.providers[providerScopeKey{scope: scope, name: name}]; ok {
		return provider, true
	}
	if scope.ProjectID != "" {
		tenantScope := tenancy.Scope{TenantID: scope.TenantID}
		if provider, ok := handler.providers[providerScopeKey{scope: tenantScope, name: name}]; ok {
			return provider, true
		}
	}
	return resolvedProvider{}, false
}

func (handler *llmProxyHandler) resolveProviderSecret(ctx context.Context, scope tenancy.Scope, name id.SecretName) (string, error) {
	resolved, err := handler.secrets.Resolve(ctx, secret.ResolveRequest{
		Scope: scope,
		Names: []id.SecretName{name},
	})
	if err != nil {
		if ctx.Err() != nil {
			return "", llmProxyDeadlineFault()
		}
		return "", fault.Wrap(fault.DependencyUnavailable, "the configured model provider credential is unavailable", err)
	}
	if len(resolved) != 1 || resolved[0].Name != name || resolved[0].Value == "" {
		return "", fault.New(fault.DependencyUnavailable, "the configured model provider credential is unavailable")
	}
	if resolved[0].Scope.TenantID != scope.TenantID ||
		(resolved[0].Scope.ProjectID != "" && resolved[0].Scope.ProjectID != scope.ProjectID) {
		return "", fault.New(fault.DependencyUnavailable, "the configured model provider credential was resolved outside its scope")
	}
	if err := secret.DefaultBounds.CheckValue(len(resolved[0].Value)); err != nil {
		return "", fault.Wrap(fault.DependencyUnavailable, "the configured model provider credential is unusable", err)
	}
	return resolved[0].Value, nil
}

func queryContainsLLMCredential(rawQuery, credential string) bool {
	if rawQuery == "" {
		return false
	}
	containsSecret := func(s string) bool {
		if credential != "" && strings.Contains(s, credential) {
			return true
		}
		return strings.Contains(s, token.ExecutionPrefix) || strings.Contains(s, token.ServicePrefix)
	}
	if containsSecret(rawQuery) {
		return true
	}
	if unescaped, err := url.QueryUnescape(rawQuery); err == nil && containsSecret(unescaped) {
		return true
	}
	values, _ := url.ParseQuery(rawQuery)
	for key, vals := range values {
		if containsSecret(key) {
			return true
		}
		for _, v := range vals {
			if containsSecret(v) {
				return true
			}
		}
	}
	return false
}

func parseLLMProxyPath(rawPath string) (string, string, error) {
	if !strings.HasPrefix(rawPath, llmProxyPathPrefix) {
		return "", "", fault.New(fault.NotFound, "no operation is bound to this method and path")
	}
	rest := strings.TrimPrefix(rawPath, llmProxyPathPrefix)
	provider, upstreamRel, ok := strings.Cut(rest, "/")
	if !ok || provider == "" || upstreamRel == "" {
		return "", "", fault.New(fault.NotFound, "no operation is bound to this method and path")
	}
	if _, err := id.ParseActionName(provider); err != nil {
		return "", "", fault.New(fault.NotFound, "the requested model provider is not configured in this project")
	}
	for index := 0; index < len(upstreamRel); index++ {
		ch := upstreamRel[index]
		if ch < 0x20 || ch == 0x7f || ch == '\\' || ch == '@' {
			return "", "", fault.New(fault.InvalidInput, "LLM proxy upstream path contains invalid characters")
		}
	}
	segments := strings.Split(upstreamRel, "/")
	for _, segment := range segments {
		if segment == "" || segment == "." || segment == ".." {
			return "", "", fault.New(fault.InvalidInput, "LLM proxy upstream path contains an empty or relative segment")
		}
	}
	return provider, "/" + upstreamRel, nil
}

func hasNonEmptyHeaderValue(header http.Header, name string) bool {
	for _, value := range header.Values(name) {
		if strings.TrimSpace(value) != "" {
			return true
		}
	}
	return false
}

func extractLLMProxyCredential(header http.Header) (string, error) {
	var bearer string
	for _, value := range header.Values("Authorization") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		extracted := bearerToken(trimmed)
		if extracted == "" {
			return "", fault.New(fault.Unauthenticated, "authorization header must use the Bearer scheme")
		}
		if bearer != "" && bearer != extracted {
			return "", fault.New(fault.Unauthenticated, "conflicting credentials were presented")
		}
		bearer = extracted
	}

	var anthropicHeader string
	for _, value := range header.Values("X-Api-Key") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if anthropicHeader != "" && anthropicHeader != trimmed {
			return "", fault.New(fault.Unauthenticated, "conflicting credentials were presented")
		}
		anthropicHeader = trimmed
	}

	var googHeader string
	for _, value := range header.Values("X-Goog-Api-Key") {
		trimmed := strings.TrimSpace(value)
		if trimmed == "" {
			continue
		}
		if googHeader != "" && googHeader != trimmed {
			return "", fault.New(fault.Unauthenticated, "conflicting credentials were presented")
		}
		googHeader = trimmed
	}

	var credential string
	for _, candidate := range []string{bearer, anthropicHeader, googHeader} {
		if candidate == "" {
			continue
		}
		if credential != "" && credential != candidate {
			return "", fault.New(fault.Unauthenticated, "conflicting credentials were presented")
		}
		credential = candidate
	}
	if credential != "" {
		return credential, nil
	}
	return "", fault.New(fault.Unauthenticated, "no credential was presented")
}

func joinLLMProviderURL(base *url.URL, upstreamPath, rawQuery string) (string, error) {
	if base == nil {
		return "", fault.New(fault.InternalFailure, "provider base URL is missing")
	}
	basePath := strings.TrimSuffix(base.Path, "/")
	relPath := upstreamPath
	if strings.HasSuffix(basePath, "/v1") && (relPath == "/v1" || strings.HasPrefix(relPath, "/v1/")) {
		relPath = strings.TrimPrefix(relPath, "/v1")
	}
	target := *base
	target.Path = basePath + relPath
	target.RawPath = ""
	target.RawQuery = rawQuery
	target.Fragment = ""
	return target.String(), nil
}

var strippedOutboundHeaders = map[string]bool{
	// The transport negotiates and decodes gzip itself, so a caller cannot
	// pick an encoding that hides the body from the response redaction scan.
	"Accept-Encoding":     true,
	"Authorization":       true,
	"X-Api-Key":           true,
	"X-Goog-Api-Key":      true,
	"X-Kodema-Execution":  true,
	"X-Kodema-Action":     true,
	"X-Kodema-Turn":       true,
	"X-Kodema-Turn-Claim": true,
	"Proxy-Authorization": true,
	"Proxy-Authenticate":  true,
	"Cookie":              true,
	"Connection":          true,
	"Keep-Alive":          true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
	"Host":                true,
	"Content-Length":      true,
}

var strippedResponseHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
	"Content-Length":      true,
	"Set-Cookie":          true,
	"Www-Authenticate":    true,
	"Location":            true,
}

func copySafeOutboundHeaders(dst, src http.Header, callerCredential string) {
	connectionHop := connectionScopedHeaders(src)
	for rawName, values := range src {
		canonical := textproto.CanonicalMIMEHeaderKey(rawName)
		if strippedOutboundHeaders[canonical] || connectionHop[canonical] {
			continue
		}
		for _, value := range values {
			if strings.ContainsAny(value, "\r\n\x00") {
				continue
			}
			if (callerCredential != "" && strings.Contains(value, callerCredential)) ||
				strings.Contains(value, token.ExecutionPrefix) ||
				strings.Contains(value, token.ServicePrefix) ||
				strings.Contains(value, turn.ClaimTokenPrefix) {
				continue
			}
			dst.Add(canonical, value)
		}
	}
}

func copySafeResponseHeaders(dst, src http.Header, providerSecret string) {
	connectionHop := connectionScopedHeaders(src)
	for rawName, values := range src {
		canonical := textproto.CanonicalMIMEHeaderKey(rawName)
		if strippedResponseHeaders[canonical] || connectionHop[canonical] {
			continue
		}
		for _, value := range values {
			if strings.ContainsAny(value, "\r\n\x00") {
				continue
			}
			if providerSecret != "" && strings.Contains(value, providerSecret) {
				value = strings.ReplaceAll(value, providerSecret, "[REDACTED]")
			}
			dst.Add(canonical, value)
		}
	}
}

func connectionScopedHeaders(header http.Header) map[string]bool {
	hop := make(map[string]bool)
	for _, value := range header.Values("Connection") {
		for tokenName := range strings.SplitSeq(value, ",") {
			trimmed := strings.TrimSpace(tokenName)
			if trimmed != "" {
				hop[textproto.CanonicalMIMEHeaderKey(trimmed)] = true
			}
		}
	}
	return hop
}

func isEventStream(contentType string) bool {
	mediaType, _, _ := strings.Cut(contentType, ";")
	return strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream")
}

func classifyLLMProxyAuthError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return llmProxyDeadlineFault()
	}
	if _, ok := fault.ClassOf(err); ok {
		return err
	}
	return fault.Wrap(fault.InternalFailure, "LLM proxy authorization failed", err)
}

func llmProxyDeadlineFault() error {
	return fault.New(fault.DeadlineExpired, "model invocation deadline expired")
}

func writeLLMProxyEntityTooLarge(writer http.ResponseWriter) {
	publicError := api.Error{
		Code:    api.CodeInvalidInput,
		Message: "LLM proxy request exceeds the configured request bound",
	}
	body, err := json.Marshal(publicError)
	if err != nil {
		body = []byte(`{"code":"invalid_input","message":"LLM proxy request exceeds the configured request bound"}`)
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.WriteHeader(http.StatusRequestEntityTooLarge)
	_, _ = writer.Write(body)
}
