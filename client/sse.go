package client

import (
	"bufio"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

const (
	maxSSELineBytes      = 512 << 10
	maxClientSeenEvents  = 4096
	defaultStreamBaseDly = 100 * time.Millisecond
	defaultStreamMaxDly  = 5 * time.Second
)

// Project and thread streams use different cursor formats and query parameters.
type sseSubscription interface {
	parameters(reconnect bool) (query url.Values, lastEventID string)
	recordCursor(string)
}

// Next owns the cursor and scanner. Close may run concurrently, including
// during a dial, a blocking read, or a reconnect delay.
type sseStream struct {
	transport *HTTPTransport
	target    *url.URL
	operation string
	sub       sseSubscription
	retry     RetryPolicy
	idleEOFs  int

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	body   *sseBody
}

type sseBody struct {
	io.ReadCloser
	scanner *bufio.Scanner
	cancel  context.CancelFunc
}

func (transport *HTTPTransport) openSSE(ctx context.Context, path, operation string, sub sseSubscription) (*sseStream, error) {
	if transport == nil || transport.RoundTripper == nil {
		return nil, fault.New(fault.InvalidInput, "the HTTP transport has no RoundTripper")
	}
	if transport.Source == nil {
		return nil, fault.New(fault.InvalidInput, "the HTTP transport has no credential source")
	}
	target, err := parseBaseURL(transport.BaseURL)
	if err != nil {
		return nil, fault.New(fault.InvalidInput, err.Error())
	}
	target.Path = strings.TrimSuffix(target.Path, "/") + path
	target.RawPath = ""
	retry := transport.Retry
	if retry.MaxAttempts <= 0 {
		retry = RetryPolicy{MaxAttempts: 3, BaseDelay: defaultStreamBaseDly, MaxDelay: defaultStreamMaxDly}
	} else if err := retry.Validate(); err != nil {
		return nil, fault.New(fault.InvalidInput, err.Error())
	}

	stream := &sseStream{transport: transport, target: target, operation: operation, sub: sub, retry: retry}
	stream.ctx, stream.cancel = context.WithCancel(context.Background())
	if err := stream.connect(ctx, false); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

func (stream *sseStream) Close() error {
	stream.cancel()
	return stream.closeBody(nil)
}

// A cancellation callback from a previous Next must not close a new connection.
func (stream *sseStream) closeBody(expected *sseBody) error {
	stream.mu.Lock()
	body := stream.body
	if body == nil || (expected != nil && body != expected) {
		stream.mu.Unlock()
		return nil
	}
	stream.body = nil
	stream.mu.Unlock()
	body.cancel()
	return body.Close()
}

func (stream *sseStream) stopped(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if stream.ctx.Err() != nil {
		return io.EOF
	}
	return nil
}

// Initial connection attempts are bounded. Once established, the subscription
// resumes across transient failures until the caller cancels or closes it.
func (stream *sseStream) connect(ctx context.Context, reconnect bool) error {
	dialCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(stream.ctx, cancel)
	defer stop()
	defer cancel()

	for attempt := 1; ; attempt++ {
		if err := stream.stopped(ctx); err != nil {
			return err
		}
		delay := attempt - 1
		if reconnect && attempt == 1 {
			// Retry the first EOF immediately, but don't spin on empty streams.
			delay = stream.idleEOFs - 1
		}
		if delay > 0 {
			if err := wait(dialCtx, stream.transport.Sleep, stream.retry, delay); err != nil {
				return stream.stopped(ctx)
			}
		}
		err, retryable := stream.dial(dialCtx, reconnect)
		if err == nil {
			return nil
		}
		if stopped := stream.stopped(ctx); stopped != nil {
			return stopped
		}
		if !retryable || (!reconnect && attempt >= stream.retry.MaxAttempts) {
			return err
		}
	}
}

func (stream *sseStream) dial(ctx context.Context, reconnect bool) (error, bool) {
	header, err := stream.transport.bearer(ctx)
	if err != nil {
		return err, false
	}
	query, lastID := stream.sub.parameters(reconnect)
	stream.target.RawQuery = query.Encode()

	// After a successful dial the body belongs to the stream, not the context
	// of the call that happened to open it.
	reqCtx, cancel := context.WithCancel(stream.ctx)
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, stream.target.String(), nil)
	if err != nil {
		cancel()
		return fault.New(fault.InternalFailure, "cannot build the stream request"), false
	}
	req.Header.Set("Accept", api.EventStreamMediaType)
	req.Header.Set("Cache-Control", "no-cache")
	req.Header.Set("Authorization", header)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}

	response, err := stream.transport.RoundTripper.RoundTrip(req)
	if err != nil {
		cancel()
		return fault.New(fault.DependencyUnavailable, "the stream endpoint is unavailable"), true
	}
	if response == nil || response.StatusCode != http.StatusOK {
		defer cancel()
		_, failure, retryable := stream.transport.readResponse(response, api.MaxOperationResponseBytes(stream.operation), false, false)
		return failure, retryable
	}
	if response.Body == nil {
		cancel()
		return fault.New(fault.InternalFailure, "the stream response has no body"), false
	}
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != api.EventStreamMediaType {
		cancel()
		_ = response.Body.Close()
		return fault.New(fault.InternalFailure, "the stream response is not text/event-stream"), false
	}

	scanner := bufio.NewScanner(response.Body)
	scanner.Buffer(make([]byte, 0, 8192), maxSSELineBytes)
	stream.mu.Lock()
	if err := stream.stopped(ctx); err != nil {
		stream.mu.Unlock()
		cancel()
		_ = response.Body.Close()
		return err, false
	}
	stream.body = &sseBody{ReadCloser: response.Body, scanner: scanner, cancel: cancel}
	stream.mu.Unlock()
	if stream.operation == "event.subscribe" {
		stream.sub.recordCursor(strings.TrimSpace(response.Header.Get("X-Kodema-Event-Cursor")))
	}
	return nil, false
}

func (stream *sseStream) nextFrame(ctx context.Context) (sseFrame, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := stream.stopped(ctx); err != nil {
			return sseFrame{}, err
		}
		stream.mu.Lock()
		body := stream.body
		stream.mu.Unlock()
		if body == nil {
			if err := stream.connect(ctx, true); err != nil {
				return sseFrame{}, err
			}
			continue
		}
		stop := context.AfterFunc(ctx, func() { _ = stream.closeBody(body) })
		frame, ok, err := readNextSSEFrame(body.scanner, stream.sub.recordCursor)
		stop()
		if ok {
			return frame, nil
		}
		_ = stream.closeBody(body)
		if stopped := stream.stopped(ctx); stopped != nil {
			return sseFrame{}, stopped
		}
		if errors.Is(err, bufio.ErrTooLong) {
			return sseFrame{}, fault.Wrap(fault.InternalFailure, "the stream line exceeds maximum size", err)
		}
		stream.idleEOFs++
	}
}

// A replayed ID can have a newer sequence; advance the resume position even
// though the caller should not receive that event twice.
type ssePosition struct {
	lastSeq uint64
	seenIDs map[string]struct{}
}

func (pos *ssePosition) duplicate(seq uint64, id string) bool {
	if seq > 0 && seq <= pos.lastSeq {
		return true
	}
	pos.lastSeq = max(pos.lastSeq, seq)
	if id == "" {
		return false
	}
	if _, seen := pos.seenIDs[id]; seen {
		return true
	}
	if pos.seenIDs == nil {
		pos.seenIDs = make(map[string]struct{})
	} else if len(pos.seenIDs) >= maxClientSeenEvents {
		clear(pos.seenIDs)
	}
	pos.seenIDs[id] = struct{}{}
	return false
}

type sseFrame struct {
	id        string
	eventType string
	payload   string
}

// readNextSSEFrame reads the next complete SSE data frame from scanner,
// skipping comment/keepalive lines while reporting any empty-data frame id
// via onEmptyID so idle streams preserve their resume cursor/sequence across
// reconnects. Returns (frame, true, nil) on a data frame, (zero, false, nil)
// on clean EOF, or (zero, false, err) on scanner error.
func readNextSSEFrame(scanner *bufio.Scanner, onEmptyID func(string)) (sseFrame, bool, error) {
	var (
		eventID   string
		eventType string
		dataLines []string
	)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if len(dataLines) == 0 {
				if eventID != "" && onEmptyID != nil {
					onEmptyID(eventID)
				}
				eventID = ""
				eventType = ""
				continue
			}
			return sseFrame{
				id:        eventID,
				eventType: eventType,
				payload:   strings.Join(dataLines, "\n"),
			}, true, nil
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
		return sseFrame{}, false, err
	}
	return sseFrame{}, false, nil
}
