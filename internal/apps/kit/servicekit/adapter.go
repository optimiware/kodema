package servicekit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/id"
)

// DefaultRescanInterval is the periodic current-request rescan period when the
// configuration does not supply one.
const DefaultRescanInterval = 30 * time.Second

// RequestInboxKind is the only served inbox kind a service adapter may answer.
// Waiting-task and failed-task items are scoped to human operators.
const RequestInboxKind = "request"

// publicCodecs is the served operation codec table. Every adapter request
// and result crosses the public wire through the real codec, so the adapter can
// never invent a private vocabulary or accept an unknown field.
var publicCodecs = func() map[string]api.OperationCodec {
	codecs := make(map[string]api.OperationCodec, len(api.OperationCodecs()))
	for _, codec := range api.OperationCodecs() {
		codecs[codec.Operation] = codec
	}
	return codecs
}()

// NewAdapter validates a complete adapter configuration. It starts nothing.
func NewAdapter(config AdapterConfig) (*Adapter, error) {
	if !config.Kind.Valid() {
		return nil, fmt.Errorf("service kind %q is unknown", config.Kind)
	}
	if config.Kind == KindMergeCoordinator && config.HandleRequest == nil {
		return nil, fmt.Errorf("merge coordinator handler is required")
	}
	if _, err := id.ParsePrincipalID(string(config.ServiceID)); err != nil {
		return nil, fmt.Errorf("adapter service identity %q is invalid: %w", config.ServiceID, err)
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return nil, fmt.Errorf("adapter tenant %q is invalid: %w", config.TenantID, err)
	}
	if _, err := id.ParseProjectID(string(config.ProjectID)); err != nil {
		return nil, fmt.Errorf("adapter project %q is invalid: %w", config.ProjectID, err)
	}
	if config.Handler == nil {
		return nil, fmt.Errorf("adapter handler is required")
	}
	if config.Events == nil {
		return nil, fmt.Errorf("adapter event source is required")
	}
	if config.Clock == nil {
		return nil, fmt.Errorf("adapter clock is required")
	}
	if config.RescanInterval < 0 {
		return nil, fmt.Errorf("adapter rescan interval is negative")
	}
	rescan := config.RescanInterval
	if rescan == 0 {
		rescan = DefaultRescanInterval
	}
	if config.Kind == KindTimer && config.Schedule <= 0 {
		return nil, fmt.Errorf("timer adapter needs a positive schedule")
	}
	return &Adapter{
		kind:          config.Kind,
		serviceID:     config.ServiceID,
		tenant:        config.TenantID,
		project:       config.ProjectID,
		handler:       config.Handler,
		events:        config.Events,
		stream:        config.Stream,
		wakeCh:        make(chan struct{}, 1),
		clock:         config.Clock,
		schedule:      config.Schedule,
		rescan:        rescan,
		preScan:       config.PreScan,
		handleRequest: config.HandleRequest,
		skipExpired:   config.SkipExpired,
	}, nil
}

// Kind reports the adapter kind.
func (adapter *Adapter) Kind() ServiceKind { return adapter.kind }

// Run performs a startup scan and then rescans periodically (and immediately on
// live SSE project event hints when Stream is configured) until ctx is done.
// Cancellation is a clean stop and returns nil. A startup scan failure is
// returned; a notification-drain failure is non-fatal because notifications are
// only hints, so Run keeps scanning while the event source is unavailable.
func (adapter *Adapter) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := adapter.RunOnce(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		var notificationFailure *eventSourceError
		if !errors.As(err, &notificationFailure) {
			return err
		}
	}
	runCtx, cancelRun := context.WithCancel(ctx)
	var streamWG sync.WaitGroup
	if adapter.stream != nil {
		streamWG.Add(1)
		go func() {
			defer streamWG.Done()
			adapter.runEventStreamLoop(runCtx)
		}()
	}
	defer func() {
		cancelRun()
		streamWG.Wait()
	}()
	ticker := time.NewTicker(adapter.rescan)
	defer ticker.Stop()
	for {
		select {
		case <-runCtx.Done():
			return nil
		case <-adapter.wakeCh:
			// Events are hints only: wake and perform a normal authoritative
			// inbox scan and revalidation pass.
			_ = adapter.RunOnce(runCtx)
		case <-ticker.C:
			// A periodic failure is retried by the next pass with the same
			// stable key; notifications are only hints.
			_ = adapter.RunOnce(runCtx)
		}
	}
}

func (adapter *Adapter) triggerWake() {
	if adapter.wakeCh == nil {
		return
	}
	select {
	case adapter.wakeCh <- struct{}{}:
	default:
	}
}

const (
	defaultStreamInitialBackoff = 100 * time.Millisecond
	defaultStreamMaxBackoff     = 5 * time.Second
)

// runEventStreamLoop maintains a live SSE subscription with reconnect backoff
// and Last-Event-ID resume. Every received event is treated strictly as a hint
// that wakes the periodic inbox scan loop; events never grant authority.
func (adapter *Adapter) runEventStreamLoop(ctx context.Context) {
	backoff := defaultStreamInitialBackoff
	waitBackoff := func() bool {
		timer := time.NewTimer(backoff)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			backoff = min(backoff*2, defaultStreamMaxBackoff)
			return true
		}
	}

	var lastCursor string
	for {
		if ctx.Err() != nil {
			return
		}
		stream, err := adapter.stream.StreamEvents(ctx, client.EventStreamRequest{
			ProjectID: string(adapter.project),
			Since:     lastCursor,
			Types: []string{
				"action.requested",
				"action.transition",
				"request.resolved",
				"execution.cancelled",
			},
		})
		if err != nil {
			if ctx.Err() != nil || !waitBackoff() {
				return
			}
			continue
		}
		// Reconcile once upon (re)connect in case requests arrived during a gap.
		adapter.triggerWake()

		for {
			evt, nextErr := stream.Next(ctx)
			if nextErr != nil {
				_ = stream.Close()
				break
			}
			backoff = defaultStreamInitialBackoff
			if evt.Cursor != "" {
				lastCursor = evt.Cursor
			}
			adapter.triggerWake()
		}
		if ctx.Err() != nil || !waitBackoff() {
			return
		}
	}
}

// RunOnce performs one notification drain and one paginated current-inbox scan.
// A drain failure never skips the scan: notifications are hints, and a retained
// request must still be resolved while the event source is unavailable. It
// processes every candidate even when an earlier one fails and returns the
// first scan error after the pass, otherwise the drain error.
func (adapter *Adapter) RunOnce(ctx context.Context) error {
	notificationErr := DrainEventSource(ctx, adapter.events)
	var firstErr error
	if adapter.preScan != nil {
		if err := adapter.preScan(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	cursor := ""
	seen := make(map[string]bool)
	for {
		page, err := adapter.scanInbox(ctx, cursor)
		if err != nil {
			return err
		}
		for _, item := range page.Items {
			if !adapter.inScope(item) {
				continue
			}
			if err := adapter.consider(ctx, item); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		next := page.NextCursor
		if next == "" || seen[next] {
			break
		}
		seen[next] = true
		cursor = next
	}
	if firstErr != nil {
		return firstErr
	}
	if notificationErr != nil {
		return &eventSourceError{err: notificationErr}
	}
	return nil
}

// eventSourceError marks a notification-drain failure. Notifications never own
// an exclusive grant, so Run treats this class as retryable and keeps scanning.
type eventSourceError struct{ err error }

func (failure *eventSourceError) Error() string {
	return "event source: " + failure.err.Error()
}

func (failure *eventSourceError) Unwrap() error { return failure.err }

// DrainEventSource polls every retained page. Notifications are hints only:
// they never cause a resolve and never grant assignment authority.
func DrainEventSource(ctx context.Context, source EventSource) error {
	cursor := ""
	seen := make(map[string]bool)
	for {
		page, err := source.Poll(ctx, cursor)
		if err != nil {
			return err
		}
		next := page.Next.NextCursor
		if next == "" || next == cursor || seen[next] {
			return nil
		}
		seen[next] = true
		cursor = next
	}
}

// scanInbox requests one positive page of current request items through the
// served thread.inbox operation.
func (adapter *Adapter) scanInbox(ctx context.Context, cursor string) (api.ThreadInboxResult, error) {
	request := api.ThreadInboxRequest{
		ProjectID: string(adapter.project),
		Kinds:     []string{RequestInboxKind},
		Page:      &api.Page{Limit: api.DefaultPageLimit, Cursor: cursor},
	}
	decoded, err := InvokePublicOperation(ctx, adapter.handler, OperationInbox, request, nil, "")
	if err != nil {
		return api.ThreadInboxResult{}, err
	}
	page, ok := decoded.(api.ThreadInboxResult)
	if !ok {
		return api.ThreadInboxResult{}, fmt.Errorf("thread.inbox returned an unexpected %T", decoded)
	}
	return page, nil
}

// InvokePublicOperation crosses the served public boundary with the public
// operation codec: the request is strictly encoded, the result operation
// identity is validated and the result is strictly decoded.
func InvokePublicOperation(ctx context.Context, handler api.Handler, operation string, request any, expectedVersion *uint64, idempotencyKey string) (any, error) {
	codec, ok := publicCodecs[operation]
	if !ok {
		return nil, fmt.Errorf("operation %q has no public codec", operation)
	}
	input, err := codec.EncodeRequest(request)
	if err != nil {
		return nil, fmt.Errorf("encode %s request: %w", operation, err)
	}
	result, err := handler.Invoke(ctx, api.Invocation{
		Operation: operation,
		Request: api.Request{
			Input:           input,
			ExpectedVersion: expectedVersion,
			IdempotencyKey:  idempotencyKey,
		},
	})
	if err != nil {
		return nil, err
	}
	if result.Operation != operation {
		return nil, fmt.Errorf("operation %q returned a result for %q", operation, result.Operation)
	}
	decoded, err := codec.DecodeResult(result.Body)
	if err != nil {
		return nil, fmt.Errorf("decode %s result: %w", operation, err)
	}
	return decoded, nil
}

// inScope reports whether the adapter may answer the inbox item at all: only an
// exact request assignment to its own service identity. A human role, a foreign
// service and a near-miss service id are filtered before any inspection.
func (adapter *Adapter) inScope(item api.InboxItem) bool {
	return item.Kind == RequestInboxKind &&
		item.Assignment == "service/"+string(adapter.serviceID)
}

// consider revalidates one scanned request against current execution state and,
// when its action is still current, answers it with the current execution and
// action versions.
func (adapter *Adapter) consider(ctx context.Context, scanned api.InboxItem) error {
	if adapter.skipExpired {
		// The inbox item's At is the action deadline. An elapsed deadline is
		// never answerable and must cause no effect.
		if !adapter.clock.Now().Before(scanned.At) {
			return nil
		}
	}
	current, err := InspectExecution(ctx, adapter.handler, scanned.ExecutionID)
	if err != nil {
		var publicErr *api.Error
		if errors.As(err, &publicErr) && publicErr.Code == api.CodeNotFound {
			return nil
		}
		return err
	}
	if current.ExecutionID != scanned.ExecutionID || current.State != "running" {
		return nil
	}
	action, ok := CurrentAction(current, scanned.ActionID)
	if !ok {
		// The scanned action is no longer the current request.
		return nil
	}
	if action.Decision != "" || action.State != "running" {
		// The request is already answered or no longer answerable.
		return nil
	}
	if action.Version < scanned.Version {
		return fmt.Errorf("%w: current action version %d is behind scanned version %d", ErrStaleVersion, action.Version, scanned.Version)
	}
	if adapter.handleRequest != nil {
		return adapter.handleRequest(ctx, scanned, current, action, RequestResolver{
			Pass: func(resolveCtx context.Context, outputs map[string]string) error {
				return adapter.resolve(resolveCtx, scanned, current, action, DecisionPass, outputs, "")
			},
			Fail: func(resolveCtx context.Context, note string) error {
				return adapter.resolve(resolveCtx, scanned, current, action, DecisionFail, nil, SanitizeDiagnosticNote(note))
			},
		})
	}
	return adapter.resolve(ctx, scanned, current, action, DecisionPass, nil, "")
}

// CurrentAction returns the inspected action with the exact scanned identity.
func CurrentAction(inspected api.ExecutionInspectResult, actionID string) (api.ExecutionAction, bool) {
	for _, action := range inspected.Actions {
		if action.ActionID == actionID {
			return action, true
		}
	}
	return api.ExecutionAction{}, false
}

// InspectExecution reads current execution state through the served
// execution.inspect operation.
func InspectExecution(ctx context.Context, handler api.Handler, executionID string) (api.ExecutionInspectResult, error) {
	decoded, err := InvokePublicOperation(ctx, handler, OperationInspect, api.ExecutionInspectRequest{
		ExecutionID: executionID,
	}, nil, "")
	if err != nil {
		return api.ExecutionInspectResult{}, err
	}
	inspected, ok := decoded.(api.ExecutionInspectResult)
	if !ok {
		return api.ExecutionInspectResult{}, fmt.Errorf("execution.inspect returned an unexpected %T", decoded)
	}
	return inspected, nil
}

// resolve settles the current request with the current action version in the
// action-only body and the current execution version in the shared envelope.
// The responder and email adapters submit no response outputs: choosing their
// values is an explicit service-supplied response policy that is a separately
// specified decision boundary. Custom handlers supply either a passing decision
// with exactly the observed values their assignment declared, or a failing
// decision carrying a sanitized diagnostic note and no downstream outputs.
func (adapter *Adapter) resolve(ctx context.Context, scanned api.InboxItem, current api.ExecutionInspectResult, action api.ExecutionAction, decision string, outputs map[string]string, note string) error {
	switch decision {
	case DecisionPass:
		note = ""
	case DecisionFail:
		outputs = nil
		note = SanitizeDiagnosticNote(note)
	default:
		return fmt.Errorf("unsupported service request decision %q", decision)
	}
	request := api.ExecutionRequestResolveRequest{
		ExecutionID:           scanned.ExecutionID,
		ActionID:              scanned.ActionID,
		ExpectedActionVersion: action.Version,
		Decision:              decision,
		Outputs:               outputs,
		Note:                  note,
	}
	expected := current.Version
	_, err := InvokePublicOperation(ctx, adapter.handler, OperationResolve, request, &expected, adapter.idempotencyKey(scanned, current, action))
	if err == nil {
		return nil
	}
	var publicErr *api.Error
	if errors.As(err, &publicErr) {
		switch publicErr.Code {
		case api.CodeVersionConflict:
			return fmt.Errorf("%w: %v", ErrStaleVersion, err)
		case api.CodeChangedIdempotencyContent:
			return fmt.Errorf("%w: %v", ErrChangedContent, err)
		}
	}
	return err
}

// idempotencyKey derives the stable key for one scanned request. A timer keys by
// its truncated schedule window so two timers in the same window never collide;
// every kind keys by the exact execution identity and both observed versions, so
// redelivery reuses the key while a newer current version changes it.
func (adapter *Adapter) idempotencyKey(scanned api.InboxItem, current api.ExecutionInspectResult, action api.ExecutionAction) string {
	scope := strings.Join([]string{
		string(adapter.kind),
		scanned.ExecutionID,
		scanned.ActionID,
		strconv.FormatUint(current.Version, 10),
		strconv.FormatUint(action.Version, 10),
	}, ":")
	if adapter.kind == KindTimer {
		window := adapter.clock.Now().Truncate(adapter.schedule)
		scope = strconv.FormatInt(window.Unix(), 10) + ":" + scope
	}
	sum := sha256.Sum256([]byte(scope))
	return fmt.Sprintf("%s:v%d:%s", adapter.kind, action.Version, hex.EncodeToString(sum[:])[:32])
}
