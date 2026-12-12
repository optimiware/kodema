package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// ThreadPublishOptions configures one thread room frame publication.
type ThreadPublishOptions struct {
	ProjectID string
	ThreadID  string
	Ephemeral bool
	Request   api.ThreadPublishRequest
}

// ThreadStreamRequest selects one task's live thread room SSE stream.
type ThreadStreamRequest struct {
	ProjectID   string
	ThreadID    string
	AfterSeq    uint64
	IncludeLive bool
}

// ThreadStreamEvent is one decoded SSE event from GET /api/v1/projects/{project}/threads/{thread}/stream.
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
// POST /api/v1/projects/{project}/threads/{thread}/frames (with ?ephemeral=true when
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

	data, err := transport.sendJSON(ctx, jsonRequest{
		method: http.MethodPost, target: target, body: body,
		mutation: true, hasKey: !opts.Ephemeral && opts.Request.ID != "",
		limit: api.MaxOperationResponseBytes("thread.publish"),
	})
	if err != nil {
		return api.ThreadPublishResult{}, err
	}
	var result api.ThreadPublishResult
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' || json.Unmarshal(trimmed, &result) != nil {
		return api.ThreadPublishResult{}, fault.New(fault.InternalFailure, "the thread publish response is not a valid JSON object")
	}
	return result, nil
}

func (transport *HTTPTransport) prepareThreadPublish(opts ThreadPublishOptions) ([]byte, *url.URL, error) {
	if transport == nil {
		return nil, nil, fault.New(fault.InvalidInput, "the HTTP transport is nil")
	}
	path, err := api.ThreadFramesPath(opts.ProjectID, opts.ThreadID)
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

// StreamThread connects to GET /api/v1/projects/{project}/threads/{thread}/stream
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
	path, err := api.ThreadStreamPath(request.ProjectID, request.ThreadID)
	if err != nil {
		return nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	stream := &httpThreadStream{
		ssePosition: ssePosition{lastSeq: request.AfterSeq},
		includeLive: request.IncludeLive,
	}
	stream.sseStream, err = transport.openSSE(ctx, path, "thread.stream", stream)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

type httpThreadStream struct {
	*sseStream
	ssePosition
	includeLive       bool
	deliveredCaughtUp bool
}

func (stream *httpThreadStream) parameters(reconnect bool) (url.Values, string) {
	query := url.Values{"live": {strconv.FormatBool(stream.includeLive)}}
	if stream.lastSeq > 0 {
		query.Set("after_seq", strconv.FormatUint(stream.lastSeq, 10))
	}
	if reconnect {
		return query, query.Get("after_seq")
	}
	return query, ""
}

func (stream *httpThreadStream) recordCursor(rawID string) {
	if seq, err := strconv.ParseUint(strings.TrimSpace(rawID), 10, 64); err == nil {
		stream.lastSeq = max(stream.lastSeq, seq)
	}
}

func (stream *httpThreadStream) Next(ctx context.Context) (ThreadStreamEvent, error) {
	for {
		frame, err := stream.nextFrame(ctx)
		if err != nil {
			return ThreadStreamEvent{}, err
		}
		evt, err := decodeThreadSSEEvent(frame.eventType, frame.id, frame.payload)
		if err != nil {
			_ = stream.closeBody(nil)
			return ThreadStreamEvent{}, fault.Wrap(fault.InternalFailure, "the thread stream payload is invalid", err)
		}
		switch evt.Type {
		case api.ThreadSSEEventFrame:
			if stream.duplicate(evt.Frame.Seq, evt.Frame.ID) {
				continue
			}
		case api.ThreadSSEEventCaughtUp:
			stream.lastSeq = max(stream.lastSeq, evt.CaughtUp.LastSeq)
			if stream.deliveredCaughtUp {
				continue
			}
			stream.deliveredCaughtUp = true
		case api.ThreadSSEEventSettled:
			_ = stream.Close()
		}
		stream.idleEOFs = 0
		return evt, nil
	}
}

func decodeThreadSSEEvent(eventType, eventID, payload string) (ThreadStreamEvent, error) {
	if eventType == "" {
		eventType = api.ThreadSSEEventFrame
	}
	switch eventType {
	case api.ThreadSSEEventFrame:
		var frame api.ThreadFrame
		if err := json.Unmarshal([]byte(payload), &frame); err != nil {
			return ThreadStreamEvent{}, err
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
			return ThreadStreamEvent{}, err
		}
		return ThreadStreamEvent{
			Type: api.ThreadSSEEventLive,
			Live: &live,
		}, nil

	case api.ThreadSSEEventCaughtUp:
		var caughtUp api.ThreadCaughtUpEvent
		if err := json.Unmarshal([]byte(payload), &caughtUp); err != nil {
			return ThreadStreamEvent{}, err
		}
		return ThreadStreamEvent{
			Type:     api.ThreadSSEEventCaughtUp,
			CaughtUp: &caughtUp,
		}, nil

	case api.ThreadSSEEventSettled:
		var settled api.ThreadSettledEvent
		if err := json.Unmarshal([]byte(payload), &settled); err != nil {
			return ThreadStreamEvent{}, err
		}
		return ThreadStreamEvent{
			Type:    api.ThreadSSEEventSettled,
			Settled: &settled,
		}, nil

	case api.ThreadSSEEventLiveOverflow:
		var overflow api.ThreadLiveOverflowEvent
		if err := json.Unmarshal([]byte(payload), &overflow); err != nil {
			return ThreadStreamEvent{}, err
		}
		return ThreadStreamEvent{
			Type:     api.ThreadSSEEventLiveOverflow,
			Overflow: &overflow,
		}, nil

	default:
		return ThreadStreamEvent{}, errors.New("unknown thread SSE event type")
	}
}
