package client

import (
	"context"
	"encoding/json"
	"net/url"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// EventStreamRequest selects one project's live HTTP SSE event stream.
type EventStreamRequest struct {
	ProjectID string
	Since     string
	Types     []string
}

// EventStream yields decoded project events in strictly monotonic order.
type EventStream interface {
	Next(ctx context.Context) (api.StreamEvent, error)
	Close() error
}

// EventStreamer opens a live project event stream. HTTPTransport implements
// EventStreamer alongside Transport.
type EventStreamer interface {
	StreamEvents(ctx context.Context, request EventStreamRequest) (EventStream, error)
}

var _ EventStreamer = (*HTTPTransport)(nil)

// StreamEvents connects to GET /api/v1/projects/{project}/events/stream and
// returns a cursor-resuming, deduplicating EventStream. Authentication,
// authorization, scope visibility, and parameter errors fail immediately during
// StreamEvents; subsequent EOFs (for example on server credential-expiry close)
// or transient network drops reconnect transparently using Last-Event-ID and a
// freshly read credential from Source.
func (transport *HTTPTransport) StreamEvents(ctx context.Context, request EventStreamRequest) (EventStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path, err := api.ProjectEventStreamPath(request.ProjectID)
	if err != nil {
		return nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	var initialSeq uint64
	if request.Since != "" {
		seq, err := api.DecodeEventCursor(request.Since)
		if err != nil {
			return nil, fault.New(fault.InvalidInput, publicMessage(err))
		}
		initialSeq = seq
	}
	if err := api.ValidateEventTypes(request.Types); err != nil {
		return nil, fault.New(fault.InvalidInput, publicMessage(err))
	}
	stream := &httpEventStream{
		ssePosition: ssePosition{lastSeq: initialSeq},
		types:       append([]string(nil), request.Types...),
		lastCursor:  request.Since,
	}
	stream.sseStream, err = transport.openSSE(ctx, path, "event.subscribe", stream)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

type httpEventStream struct {
	*sseStream
	ssePosition
	types      []string
	lastCursor string
}

func (stream *httpEventStream) parameters(reconnect bool) (url.Values, string) {
	query := url.Values{"type": stream.types}
	if reconnect {
		return query, stream.lastCursor
	}
	if stream.lastCursor != "" {
		query.Set("since", stream.lastCursor)
	}
	return query, ""
}

func (stream *httpEventStream) recordCursor(cursor string) {
	if cursor == "" {
		return
	}
	if seq, err := api.DecodeEventCursor(cursor); err == nil {
		if stream.lastCursor == "" || seq > stream.lastSeq {
			stream.lastCursor = cursor
		}
		if seq > stream.lastSeq {
			stream.lastSeq = seq
		}
		return
	}
	stream.lastCursor = cursor
}

func (stream *httpEventStream) Next(ctx context.Context) (api.StreamEvent, error) {
	for {
		frame, err := stream.nextFrame(ctx)
		if err != nil {
			return api.StreamEvent{}, err
		}
		var evt api.StreamEvent
		if err := json.Unmarshal([]byte(frame.payload), &evt); err != nil {
			_ = stream.closeBody(nil)
			return api.StreamEvent{}, fault.Wrap(fault.InternalFailure, "the event stream payload is invalid", err)
		}
		if evt.Cursor == "" {
			evt.Cursor = frame.id
		}
		if evt.Type == "" {
			evt.Type = frame.eventType
		}
		if evt.Cursor != "" && (evt.Sequence == 0 || evt.Sequence > stream.lastSeq) {
			stream.lastCursor = evt.Cursor
		}
		if stream.duplicate(evt.Sequence, evt.ID) {
			continue
		}
		stream.idleEOFs = 0
		return evt, nil
	}
}
