package httpapi

// Operational health routes. They are a fixed, unauthenticated wrapper around
// the composed public handler:
//
//   - HealthPath is process liveness. It answers 200 whenever the process can
//     serve a request and calls no dependency, so a database, broker or KMS
//     outage never restarts a healthy process.
//   - ReadinessPath is dependency readiness. It answers 200 only when the
//     composition is started, not closing and every injected check succeeds,
//     otherwise 503. The two fixed bodies never carry an error text, a version
//     or secret material.
//   - MetricsPath is the operations metrics exposition. It answers 200 with the
//     source's bounded text or 503 with a fixed body; the source's error text is
//     never rendered.
//
// All routes accept exactly GET and HEAD; every other method gets 405 and
// every other path (including a query variant) is delegated to the composed
// handler, so public operations keep their authentication and routing. The
// wrapper refuses construction with an incomplete configuration or with a
// reserved path (the composed MCP route) that would collide with any route.

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/optimiware/kodema/internal/fault"
)

// Operational route paths.
const (
	HealthPath    = "/healthz"
	ReadinessPath = "/readyz"
	MetricsPath   = "/metrics"
)

// Fixed operational bodies. They are the entire response: no dependency error
// text, build version or secret can reach a probe client. The metrics body is
// supplied by the composition's bounded source.
const (
	HealthBody               = "ok\n"
	ReadinessBody            = "ready\n"
	ReadinessUnavailableBody = "not ready\n"
	MetricsUnavailableBody   = "metrics unavailable\n"
	methodNotAllowedBody     = "method not allowed\n"
)

// MetricsSource renders the bounded operations metrics exposition. It receives
// a context already bounded by the wrapper's timeout and must not retain it.
// The returned bytes are the complete response body.
type MetricsSource func(context.Context) ([]byte, error)

// ReadinessCheck is one dependency probe. A non-nil error makes the process
// not ready. The check receives a context already bounded by the readiness
// budget and the request context, and must not retain it.
type ReadinessCheck func(context.Context) error

// HealthConfig configures the operational wrapper. Inner, Started and Closing
// are required, and Timeout must be positive. Checks and Metrics are optional
// (a composition without declared dependencies is ready once started, and one
// without an operations source mounts no metrics route). Reserved paths are
// routes the composed handler must keep; a collision with any operational path
// is refused.
type HealthConfig struct {
	Inner         http.Handler
	Started       func() bool
	Closing       func() bool
	Checks        []ReadinessCheck
	Metrics       MetricsSource
	Timeout       time.Duration
	ReservedPaths []string
}

type healthHandler struct {
	inner   http.Handler
	started func() bool
	closing func() bool
	checks  []ReadinessCheck
	metrics MetricsSource
	timeout time.Duration
}

// NewHealthHandler builds the operational wrapper around the composed public
// handler.
func NewHealthHandler(config HealthConfig) (http.Handler, error) {
	if config.Inner == nil {
		return nil, fault.New(fault.InvalidInput, "operational handler requires a composed inner handler")
	}
	if config.Started == nil {
		return nil, fault.New(fault.InvalidInput, "operational handler requires a started checker")
	}
	if config.Closing == nil {
		return nil, fault.New(fault.InvalidInput, "operational handler requires a closing checker")
	}
	if config.Timeout <= 0 {
		return nil, fault.New(fault.InvalidInput, "operational handler requires a positive timeout")
	}
	checks := make([]ReadinessCheck, len(config.Checks))
	for index, check := range config.Checks {
		if check == nil {
			return nil, fault.New(fault.InvalidInput, "operational handler readiness check is nil")
		}
		checks[index] = check
	}
	for _, path := range config.ReservedPaths {
		if path == HealthPath || path == ReadinessPath || path == MetricsPath {
			return nil, fault.New(fault.InvalidInput,
				"operational handler reserved path collides with the operational routes")
		}
	}
	return &healthHandler{
		inner:   config.Inner,
		started: config.Started,
		closing: config.Closing,
		checks:  checks,
		metrics: config.Metrics,
		timeout: config.Timeout,
	}, nil
}

// ServeHTTP delegates everything except enabled, exact operational paths.
func (handler *healthHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request == nil || request.URL == nil ||
		request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		handler.inner.ServeHTTP(writer, request)
		return
	}
	path := request.URL.Path
	if path != HealthPath && path != ReadinessPath && (path != MetricsPath || handler.metrics == nil) {
		handler.inner.ServeHTTP(writer, request)
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		writeProbe(writer, request, http.StatusMethodNotAllowed, methodNotAllowedBody)
		return
	}
	switch path {
	case HealthPath:
		// Liveness deliberately consults no state or dependency.
		writeProbe(writer, request, http.StatusOK, HealthBody)
	case ReadinessPath:
		if handler.ready(request.Context()) {
			writeProbe(writer, request, http.StatusOK, ReadinessBody)
		} else {
			writeProbe(writer, request, http.StatusServiceUnavailable, ReadinessUnavailableBody)
		}
	case MetricsPath:
		handler.serveMetrics(writer, request)
	}
}

// serveMetrics answers the operations metrics route. The source is bounded by
// the same operational timeout as readiness; a failed or timed-out collection
// is the fixed 503 body, never adapter error text.
func (handler *healthHandler) serveMetrics(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := context.WithTimeout(request.Context(), handler.timeout)
	defer cancel()
	type result struct {
		body []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		body, err := handler.metrics(ctx)
		done <- result{body, err}
	}()
	select {
	case collected := <-done:
		if collected.err == nil && ctx.Err() == nil {
			writeOperational(writer, request, http.StatusOK, "text/plain; version=0.0.4; charset=utf-8", collected.body)
			return
		}
	case <-ctx.Done():
	}
	writeProbe(writer, request, http.StatusServiceUnavailable, MetricsUnavailableBody)
}

// ready waits for all checks under one budget. Shutdown may start while
// dependencies are being probed, so recheck state before reporting success.
func (handler *healthHandler) ready(parent context.Context) bool {
	if handler.closing() || !handler.started() {
		return false
	}
	if len(handler.checks) == 0 {
		return parent.Err() == nil
	}
	ctx, cancel := context.WithTimeout(parent, handler.timeout)
	defer cancel()

	results := make(chan bool, len(handler.checks))
	for _, check := range handler.checks {
		go func() { results <- check(ctx) == nil }()
	}

	healthy := true
	for range handler.checks {
		select {
		case ok := <-results:
			healthy = healthy && ok
		case <-ctx.Done():
			return false
		}
	}
	return healthy && ctx.Err() == nil && handler.started() && !handler.closing()
}

func writeProbe(writer http.ResponseWriter, request *http.Request, status int, body string) {
	writeOperational(writer, request, status, "text/plain; charset=utf-8", []byte(body))
}

// writeOperational writes a probe or metrics body. HEAD keeps the status and headers
// with no body, matching GET parity; every response is explicitly uncacheable.
func writeOperational(writer http.ResponseWriter, request *http.Request, status int, contentType string, body []byte) {
	writer.Header().Set("Content-Type", contentType)
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
	writer.WriteHeader(status)
	if request.Method == http.MethodHead {
		return
	}
	_, _ = writer.Write(body)
}
