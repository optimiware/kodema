package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// ThreadPublishOptions configures one thread room frame publication.
type ThreadPublishOptions struct {
	ProjectID string
	TaskID    string
	Ephemeral bool
	Request   api.ThreadPublishRequest
}

// ThreadStreamRequest selects one task's live thread room SSE stream.
type ThreadStreamRequest struct {
	ProjectID   string
	TaskID      string
	AfterSeq    uint64
	IncludeLive bool
}

// ThreadStreamEvent is one decoded SSE event from GET /api/v1/projects/{project}/tasks/{task}/thread/stream.
type ThreadStreamEvent struct {
	Type     string                       // api.ThreadSSEEventFrame | Live | CaughtUp | Settled | LiveOverflow
	Frame    *api.ThreadFrame             // set when Type == api.ThreadSSEEventFrame
	Live     *api.ThreadLiveFrame         // set when Type == api.ThreadSSEEventLive
	CaughtUp *api.ThreadCaughtUpEvent     // set when Type == api.ThreadSSEEventCaughtUp
	Settled  *api.ThreadSettledEvent      // set when Type == api.ThreadSSEEventSettled
	Overflow *api.ThreadLiveOverflowEvent // set when Type == api.ThreadSSEEventLiveOverflow
}

// ThreadStream yields decoded thread room events in monotonic sequence order.
// When the room settles, Next delivers the Settled event and subsequent calls
// return io.EOF without reconnecting.
type ThreadStream interface {
	Next(ctx context.Context) (ThreadStreamEvent, error)
	Close() error
}

// ThreadPublisher publishes room or ephemeral live frames to a task thread room.
type ThreadPublisher interface {
	PublishThreadFrame(ctx context.Context, opts ThreadPublishOptions) (api.ThreadPublishResult, error)
}

// ThreadStreamer opens a live SSE stream to a task thread room.
type ThreadStreamer interface {
	StreamThread(ctx context.Context, request ThreadStreamRequest) (ThreadStream, error)
}

// ThreadClient combines ThreadPublisher and ThreadStreamer. *HTTPTransport implements it.
type ThreadClient interface {
	ThreadPublisher
	ThreadStreamer
}

var (
	_ ThreadPublisher = (*HTTPTransport)(nil)
	_ ThreadStreamer  = (*HTTPTransport)(nil)
	_ ThreadClient    = (*HTTPTransport)(nil)
)

// PublishThreadFrame publishes one durable room frame or ephemeral live frame to
// POST /api/v1/projects/{project}/tasks/{task}/thread (with ?ephemeral=true when
// opts.Ephemeral is set).
//
// Transient dependency failures (network errors or HTTP 503 dependency_unavailable)
// are retried with bounded exponential backoff only when !opts.Ephemeral and
// opts.Request.ID is non-empty (mapping to JetStream Nats-Msg-Id deduplication).
// Ephemeral frames, frames without a client-supplied ID, and non-retryable errors
// (such as 400/401/403/404/409) are never retried.
func (transport *HTTPTransport) PublishThreadFrame(ctx context.Context, opts ThreadPublishOptions) (api.ThreadPublishResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return api.ThreadPublishResult{}, err
	}

	body, target, err := transport.prepareThreadPublish(opts)
	if err != nil {
		return api.ThreadPublishResult{}, err
	}

	now := time.Now
	if transport.Now != nil {
		now = transport.Now
	}
	sleep := transport.Sleep
	idempotent := !opts.Ephemeral && opts.Request.ID != ""

	var lastErr error
	for attempt := 1; attempt <= transport.Retry.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return api.ThreadPublishResult{}, err
		}
		header, err := Bearer(ctx, transport.Source, now())
		if err != nil {
			return api.ThreadPublishResult{}, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
		if err != nil {
			return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "cannot build the thread publish request")
		}
		request.Header.Set("Content-Type", api.MediaType)
		request.Header.Set("Accept", api.MediaType)
		request.Header.Set("Authorization", header)
		request.ContentLength = int64(len(body))

		response, err := transport.RoundTripper.RoundTrip(request)
		if err != nil {
			if contextErr := ctx.Err(); contextErr != nil {
				return api.ThreadPublishResult{}, contextErr
			}
			lastErr = fault.New(fault.DependencyUnavailable, "the thread room endpoint is unavailable")
			if !RetryAllowed(fault.CodeDependencyUnavailable, true, idempotent) || attempt == transport.Retry.MaxAttempts {
				return api.ThreadPublishResult{}, lastErr
			}
			if waitErr := wait(ctx, sleep, transport.Retry, attempt); waitErr != nil {
				return api.ThreadPublishResult{}, waitErr
			}
			continue
		}

		if response == nil || response.StatusCode != api.HTTPStatusSuccess {
			_, failure, retryable := transport.decode("thread.publish", response, true, idempotent)
			if contextErr := ctx.Err(); contextErr != nil {
				return api.ThreadPublishResult{}, contextErr
			}
			lastErr = failure
			if !retryable || attempt == transport.Retry.MaxAttempts {
				return api.ThreadPublishResult{}, failure
			}
			if waitErr := wait(ctx, sleep, transport.Retry, attempt); waitErr != nil {
				return api.ThreadPublishResult{}, waitErr
			}
			continue
		}

		result, err := transport.decodeThreadPublishResponse(response)
		if err != nil {
			if contextErr := ctx.Err(); contextErr != nil {
				return api.ThreadPublishResult{}, contextErr
			}
			return api.ThreadPublishResult{}, err
		}
		return result, nil
	}
	return api.ThreadPublishResult{}, lastErr
}

func (transport *HTTPTransport) prepareThreadPublish(opts ThreadPublishOptions) ([]byte, *url.URL, error) {
	if transport == nil {
		return nil, nil, fault.New(fault.InvalidInput, "the HTTP transport is nil")
	}
	path, err := api.TaskThreadPath(opts.ProjectID, opts.TaskID)
	if err != nil {
		return nil, nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	if err := opts.Request.Validate(opts.Ephemeral); err != nil {
		return nil, nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	if transport.RoundTripper == nil {
		return nil, nil, fault.New(fault.InvalidInput, "the HTTP transport has no RoundTripper")
	}
	if transport.Source == nil {
		return nil, nil, fault.New(fault.InvalidInput, "the HTTP transport has no credential source")
	}
	if err := transport.Retry.Validate(); err != nil {
		return nil, nil, fault.New(fault.InvalidInput, err.Error())
	}
	base, err := parseBaseURL(transport.BaseURL)
	if err != nil {
		return nil, nil, fault.New(fault.InvalidInput, err.Error())
	}
	body, err := json.Marshal(opts.Request)
	if err != nil {
		return nil, nil, fault.New(fault.InvalidInput, "the thread publish request is not encodable")
	}
	target := *base
	target.Path = strings.TrimSuffix(base.Path, "/") + path
	target.RawPath = ""
	if opts.Ephemeral {
		query := url.Values{}
		query.Set("ephemeral", "true")
		target.RawQuery = query.Encode()
	}
	return body, &target, nil
}

func (transport *HTTPTransport) decodeThreadPublishResponse(response *http.Response) (api.ThreadPublishResult, error) {
	if response.Body != nil {
		defer func() { _ = response.Body.Close() }()
	}
	max := transport.MaxResponseBytes
	if max <= 0 {
		max = api.MaxOperationResponseBytes("thread.publish")
	}
	data, err := readBounded(response.Body, max)
	if err != nil {
		return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "the response body is unreadable or oversized")
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "the thread publish response is not a valid JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	var result api.ThreadPublishResult
	if err := decoder.Decode(&result); err != nil {
		return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "the thread publish response is not valid JSON")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "the thread publish response contains trailing data")
	}
	return result, nil
}

// StreamThread connects to GET /api/v1/projects/{project}/tasks/{task}/thread/stream
// and returns a sequence-resuming, deduplicating ThreadStream.
//
// Authentication, authorization, scope visibility, and parameter errors fail
// immediately during StreamThread. Clean or transient EOFs before the room
// settles reconnect transparently using Last-Event-ID, after_seq, and a freshly
// read credential from Source. The initial caught_up event is delivered to the
// caller; redundant caught_up events after transparent reconnects advance the
// tracked sequence without re-delivering duplicate caught_up notifications.
// Once a settled event is received, it is delivered to the caller, the
// underlying response body is closed, and subsequent Next calls return io.EOF
// without reconnecting.
func (transport *HTTPTransport) StreamThread(ctx context.Context, request ThreadStreamRequest) (ThreadStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if transport == nil {
		return nil, fault.New(fault.InvalidInput, "the HTTP transport is nil")
	}
	path, err := api.TaskThreadStreamPath(request.ProjectID, request.TaskID)
	if err != nil {
		return nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	if transport.RoundTripper == nil {
		return nil, fault.New(fault.InvalidInput, "the HTTP transport has no RoundTripper")
	}
	if transport.Source == nil {
		return nil, fault.New(fault.InvalidInput, "the HTTP transport has no credential source")
	}
	base, err := parseBaseURL(transport.BaseURL)
	if err != nil {
		return nil, fault.New(fault.InvalidInput, err.Error())
	}

	retry := transport.Retry
	if retry.MaxAttempts <= 0 {
		retry = RetryPolicy{MaxAttempts: 3, BaseDelay: defaultStreamBaseDly, MaxDelay: defaultStreamMaxDly}
	} else if err := retry.Validate(); err != nil {
		return nil, fault.New(fault.InvalidInput, err.Error())
	}

	streamCtx, cancel := context.WithCancel(context.Background())
	stream := &httpThreadStream{
		transport:   transport,
		base:        base,
		path:        path,
		includeLive: request.IncludeLive,
		retry:       retry,
		lastSeq:     request.AfterSeq,
		seenIDs:     make(map[string]struct{}),
		streamCtx:   streamCtx,
		cancel:      cancel,
	}

	// Establish the initial connection synchronously so permanent refusals
	// (400/401/403/404) surface immediately from StreamThread.
	if err := stream.connectInitial(ctx); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

type httpThreadStream struct {
	transport   *HTTPTransport
	base        *url.URL
	path        string
	includeLive bool
	retry       RetryPolicy

	lastSeq              uint64
	seenIDs              map[string]struct{}
	deliveredCaughtUp    bool
	zeroEventDisconnects int

	streamCtx context.Context
	cancel    context.CancelFunc

	mu         sync.Mutex
	closed     bool
	settled    bool
	body       io.ReadCloser
	bodyCancel context.CancelFunc
	scanner    *bufio.Scanner
}

func (stream *httpThreadStream) Close() error {
	stream.mu.Lock()
	if stream.closed {
		stream.mu.Unlock()
		return nil
	}
	stream.closed = true
	body := stream.body
	bodyCancel := stream.bodyCancel
	stream.body = nil
	stream.bodyCancel = nil
	stream.scanner = nil
	stream.mu.Unlock()

	stream.cancel()
	if bodyCancel != nil {
		bodyCancel()
	}
	if body != nil {
		return body.Close()
	}
	return nil
}

func (stream *httpThreadStream) markSettled() {
	stream.mu.Lock()
	stream.settled = true
	body := stream.body
	bodyCancel := stream.bodyCancel
	stream.body = nil
	stream.bodyCancel = nil
	stream.scanner = nil
	stream.mu.Unlock()

	stream.cancel()
	if bodyCancel != nil {
		bodyCancel()
	}
	if body != nil {
		_ = body.Close()
	}
}

func (stream *httpThreadStream) isClosed() bool {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	return stream.closed
}

func (stream *httpThreadStream) isSettled() bool {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	return stream.settled
}

func (stream *httpThreadStream) setBody(body io.ReadCloser, bodyCancel context.CancelFunc) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 8192), maxSSELineBytes)

	stream.mu.Lock()
	if stream.closed || stream.settled {
		stream.mu.Unlock()
		if bodyCancel != nil {
			bodyCancel()
		}
		_ = body.Close()
		return context.Canceled
	}
	previous := stream.body
	previousCancel := stream.bodyCancel
	stream.body = body
	stream.bodyCancel = bodyCancel
	stream.scanner = scanner
	stream.mu.Unlock()

	if previousCancel != nil {
		previousCancel()
	}
	if previous != nil {
		_ = previous.Close()
	}
	return nil
}

func (stream *httpThreadStream) closeCurrentBody() {
	stream.mu.Lock()
	body := stream.body
	bodyCancel := stream.bodyCancel
	stream.body = nil
	stream.bodyCancel = nil
	stream.scanner = nil
	stream.mu.Unlock()
	if bodyCancel != nil {
		bodyCancel()
	}
	if body != nil {
		_ = body.Close()
	}
}

func (stream *httpThreadStream) currentScanner() *bufio.Scanner {
	stream.mu.Lock()
	defer stream.mu.Unlock()
	return stream.scanner
}

func (stream *httpThreadStream) connectInitial(ctx context.Context) error {
	var lastErr error
	for attempt := 1; attempt <= stream.retry.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err, retryable := stream.dial(ctx, false)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		lastErr = err
		if !retryable || attempt == stream.retry.MaxAttempts {
			return err
		}
		if waitErr := stream.waitReconnect(ctx, stream.retry, attempt); waitErr != nil {
			return waitErr
		}
	}
	return lastErr
}

func (stream *httpThreadStream) reconnect(ctx context.Context) error {
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if stream.isClosed() || stream.isSettled() {
			return io.EOF
		}
		attempt++
		err, retryable := stream.dial(ctx, true)
		if err == nil {
			return nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if stream.isClosed() || stream.isSettled() {
			return io.EOF
		}
		if !retryable {
			return err
		}
		policy := stream.retry
		if policy.BaseDelay <= 0 {
			policy.BaseDelay = defaultStreamBaseDly
		}
		if policy.MaxDelay <= 0 {
			policy.MaxDelay = defaultStreamMaxDly
		}
		if waitErr := stream.waitReconnect(ctx, policy, attempt); waitErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if stream.isClosed() || stream.isSettled() {
				return io.EOF
			}
			return waitErr
		}
	}
}

func (stream *httpThreadStream) waitReconnect(ctx context.Context, policy RetryPolicy, failedAttempt int) error {
	waitCtx, cancelWait := context.WithCancel(stream.streamCtx)
	stop := context.AfterFunc(ctx, cancelWait)
	defer func() {
		stop()
		cancelWait()
	}()
	return wait(waitCtx, stream.transport.Sleep, policy, failedAttempt)
}

func (stream *httpThreadStream) dial(ctx context.Context, isReconnect bool) (error, bool) {
	now := time.Now
	if stream.transport.Now != nil {
		now = stream.transport.Now
	}
	header, err := Bearer(ctx, stream.transport.Source, now())
	if err != nil {
		return err, false
	}

	target := *stream.base
	target.Path = strings.TrimSuffix(stream.base.Path, "/") + stream.path
	target.RawPath = ""
	query := url.Values{}
	if stream.lastSeq > 0 {
		query.Set("after_seq", strconv.FormatUint(stream.lastSeq, 10))
	}
	if stream.includeLive {
		query.Set("live", "true")
	} else {
		query.Set("live", "false")
	}
	target.RawQuery = query.Encode()

	reqCtx, reqCancel := context.WithCancel(stream.streamCtx)
	stopDialCancel := context.AfterFunc(ctx, reqCancel)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target.String(), nil)
	if err != nil {
		stopDialCancel()
		reqCancel()
		return fault.New(fault.InternalFailure, "cannot build the thread stream request"), false
	}
	req.Header.Set("Accept", api.EventStreamMediaType)
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("Authorization", header)
	if isReconnect && stream.lastSeq > 0 {
		req.Header.Set("Last-Event-ID", strconv.FormatUint(stream.lastSeq, 10))
	}

	response, err := stream.transport.RoundTripper.RoundTrip(req)
	if err != nil {
		stopDialCancel()
		reqCancel()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr, false
		}
		return fault.New(fault.DependencyUnavailable, "the thread stream endpoint is unavailable"), true
	}
	if response == nil {
		stopDialCancel()
		reqCancel()
		return fault.New(fault.InternalFailure, "the HTTP transport returned no response"), false
	}
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		stopDialCancel()
		reqCancel()
		if response.Body != nil {
			_ = response.Body.Close()
		}
		return fault.New(fault.InternalFailure, "redirect responses are never followed"), false
	}
	if response.StatusCode != http.StatusOK {
		defer reqCancel()
		defer stopDialCancel()
		_, failure, retryable := stream.transport.decode("thread.stream", response, false, false)
		return failure, retryable
	}
	mediaType, _, mediaErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mediaErr != nil || !strings.EqualFold(mediaType, api.EventStreamMediaType) {
		stopDialCancel()
		reqCancel()
		if response.Body != nil {
			_ = response.Body.Close()
		}
		return fault.New(fault.InternalFailure, "the thread stream response is not text/event-stream"), false
	}
	if response.Body == nil {
		stopDialCancel()
		reqCancel()
		return fault.New(fault.InternalFailure, "the thread stream response has no body"), false
	}
	stopDialCancel()
	if err := stream.setBody(response.Body, reqCancel); err != nil {
		return err, false
	}
	return nil, false
}

func (stream *httpThreadStream) recordSeq(rawID string) {
	seq, err := strconv.ParseUint(strings.TrimSpace(rawID), 10, 64)
	if err != nil || seq == 0 {
		return
	}
	if seq > stream.lastSeq {
		stream.lastSeq = seq
	}
}

func (stream *httpThreadStream) backoffZeroEventDisconnect(ctx context.Context) error {
	stream.zeroEventDisconnects++
	if stream.zeroEventDisconnects <= 1 {
		return nil
	}
	policy := stream.retry
	if policy.BaseDelay <= 0 {
		policy.BaseDelay = defaultStreamBaseDly
	}
	if policy.MaxDelay <= 0 {
		policy.MaxDelay = defaultStreamMaxDly
	}
	err := stream.waitReconnect(ctx, policy, stream.zeroEventDisconnects-1)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if stream.isClosed() || stream.isSettled() {
			return io.EOF
		}
		return err
	}
	return nil
}

func (stream *httpThreadStream) Next(ctx context.Context) (ThreadStreamEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return ThreadStreamEvent{}, err
		}
		if stream.isClosed() || stream.isSettled() {
			return ThreadStreamEvent{}, io.EOF
		}

		scanner := stream.currentScanner()
		if scanner == nil {
			if err := stream.reconnect(ctx); err != nil {
				return ThreadStreamEvent{}, err
			}
			continue
		}

		// Close the active body if ctx is cancelled while blocked in Scan().
		stopCancel := context.AfterFunc(ctx, func() {
			stream.closeCurrentBody()
		})
		evt, ok, err := readNextThreadSSEEvent(scanner, stream.recordSeq)
		stopCancel()

		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ThreadStreamEvent{}, ctxErr
			}
			if stream.isClosed() || stream.isSettled() {
				return ThreadStreamEvent{}, io.EOF
			}
			stream.closeCurrentBody()
			if errors.Is(err, errMalformedSSEPayload) {
				return ThreadStreamEvent{}, fault.Wrap(fault.InternalFailure, "the thread stream payload is invalid", err)
			}
			if errors.Is(err, bufio.ErrTooLong) {
				return ThreadStreamEvent{}, fault.Wrap(fault.InternalFailure, "the thread stream line exceeds maximum size", err)
			}
			if waitErr := stream.backoffZeroEventDisconnect(ctx); waitErr != nil {
				return ThreadStreamEvent{}, waitErr
			}
			if reconnectErr := stream.reconnect(ctx); reconnectErr != nil {
				return ThreadStreamEvent{}, reconnectErr
			}
			continue
		}
		if !ok {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ThreadStreamEvent{}, ctxErr
			}
			if stream.isClosed() || stream.isSettled() {
				return ThreadStreamEvent{}, io.EOF
			}
			stream.closeCurrentBody()
			if waitErr := stream.backoffZeroEventDisconnect(ctx); waitErr != nil {
				return ThreadStreamEvent{}, waitErr
			}
			if reconnectErr := stream.reconnect(ctx); reconnectErr != nil {
				return ThreadStreamEvent{}, reconnectErr
			}
			continue
		}

		switch evt.Type {
		case api.ThreadSSEEventFrame:
			frame := evt.Frame
			if frame.Seq > 0 && frame.Seq <= stream.lastSeq {
				continue
			}
			if frame.ID != "" {
				if _, dup := stream.seenIDs[frame.ID]; dup {
					if frame.Seq > stream.lastSeq {
						stream.lastSeq = frame.Seq
					}
					continue
				}
			}
			stream.zeroEventDisconnects = 0
			if frame.Seq > stream.lastSeq {
				stream.lastSeq = frame.Seq
			}
			if frame.ID != "" {
				if len(stream.seenIDs) >= maxClientSeenEvents {
					clear(stream.seenIDs)
				}
				stream.seenIDs[frame.ID] = struct{}{}
			}
			return evt, nil

		case api.ThreadSSEEventLive, api.ThreadSSEEventLiveOverflow:
			stream.zeroEventDisconnects = 0
			return evt, nil

		case api.ThreadSSEEventCaughtUp:
			if evt.CaughtUp.LastSeq > stream.lastSeq {
				stream.lastSeq = evt.CaughtUp.LastSeq
			}
			if stream.deliveredCaughtUp {
				continue
			}
			stream.deliveredCaughtUp = true
			stream.zeroEventDisconnects = 0
			return evt, nil

		case api.ThreadSSEEventSettled:
			if evt.Settled.LastSeq > stream.lastSeq {
				stream.lastSeq = evt.Settled.LastSeq
			}
			stream.zeroEventDisconnects = 0
			stream.markSettled()
			return evt, nil
		}
	}
}

func readNextThreadSSEEvent(scanner *bufio.Scanner, onSeq func(string)) (ThreadStreamEvent, bool, error) {
	var (
		eventID   string
		eventType string
		dataLines []string
	)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if len(dataLines) == 0 {
				if eventID != "" && onSeq != nil {
					onSeq(eventID)
				}
				eventID = ""
				eventType = ""
				continue
			}
			payload := strings.Join(dataLines, "\n")
			evt, err := decodeThreadSSEEvent(eventType, eventID, payload)
			if err != nil {
				return ThreadStreamEvent{}, false, err
			}
			return evt, true, nil
		}
		if strings.HasPrefix(line, ":") {
			// SSE comment / keepalive frame.
			continue
		}
		field, value, found := strings.Cut(line, ":")
		if !found {
			field = line
			value = ""
		} else if strings.HasPrefix(value, " ") {
			value = value[1:]
		}
		switch field {
		case "id":
			if !strings.ContainsRune(value, 0) {
				eventID = value
			}
		case "event":
			eventType = value
		case "data":
			dataLines = append(dataLines, value)
		}
	}
	if err := scanner.Err(); err != nil {
		return ThreadStreamEvent{}, false, err
	}
	return ThreadStreamEvent{}, false, nil
}

func decodeThreadSSEEvent(eventType, eventID, payload string) (ThreadStreamEvent, error) {
	if eventType == "" {
		eventType = api.ThreadSSEEventFrame
	}
	switch eventType {
	case api.ThreadSSEEventFrame:
		var frame api.ThreadFrame
		if err := json.Unmarshal([]byte(payload), &frame); err != nil {
			return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, err)
		}
		if frame.Seq == 0 && eventID != "" {
			if seq, err := strconv.ParseUint(strings.TrimSpace(eventID), 10, 64); err == nil {
				frame.Seq = seq
			}
		}
		return ThreadStreamEvent{
			Type:  api.ThreadSSEEventFrame,
			Frame: &frame,
		}, nil

	case api.ThreadSSEEventLive:
		var live api.ThreadLiveFrame
		if err := json.Unmarshal([]byte(payload), &live); err != nil {
			return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, err)
		}
		return ThreadStreamEvent{
			Type: api.ThreadSSEEventLive,
			Live: &live,
		}, nil

	case api.ThreadSSEEventCaughtUp:
		var caughtUp api.ThreadCaughtUpEvent
		if err := json.Unmarshal([]byte(payload), &caughtUp); err != nil {
			return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, err)
		}
		return ThreadStreamEvent{
			Type:     api.ThreadSSEEventCaughtUp,
			CaughtUp: &caughtUp,
		}, nil

	case api.ThreadSSEEventSettled:
		var settled api.ThreadSettledEvent
		if err := json.Unmarshal([]byte(payload), &settled); err != nil {
			return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, err)
		}
		return ThreadStreamEvent{
			Type:    api.ThreadSSEEventSettled,
			Settled: &settled,
		}, nil

	case api.ThreadSSEEventLiveOverflow:
		var overflow api.ThreadLiveOverflowEvent
		if err := json.Unmarshal([]byte(payload), &overflow); err != nil {
			return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, err)
		}
		return ThreadStreamEvent{
			Type:     api.ThreadSSEEventLiveOverflow,
			Overflow: &overflow,
		}, nil

	default:
		return ThreadStreamEvent{}, errors.Join(errMalformedSSEPayload, errors.New("unknown thread SSE event type"))
	}
}
