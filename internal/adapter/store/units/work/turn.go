package work

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const maxTurnVersionRetry = 5

// ScopeLister returns the known project scopes for background delivery draining
// and turn reaping across tenants/projects.
type ScopeLister func(ctx context.Context) ([]tenancy.Scope, error)

// Turns adapts turn.Store onto the neutral store.Executor and store.Scanner
// seams so both memory and PostgreSQL stores execute identical atomic units.
type Turns struct {
	executor store.Executor
	scanner  store.Scanner
	scopes   ScopeLister
}

var (
	_ turn.Store              = (*Turns)(nil)
	_ turn.DeliveryLeaseStore = (*Turns)(nil)
	_ turn.PendingRoomLister  = (*Turns)(nil)
)

// NewTurns constructs a validated Turns store adapter. scopes may be nil when
// cross-scope background scans are not needed (or supplied dynamically).
func NewTurns(executor store.Executor, scanner store.Scanner, scopes ScopeLister) (*Turns, error) {
	if executor == nil || scanner == nil {
		return nil, fault.New(fault.InternalFailure, "turn store adapter requires an executor and a scanner")
	}
	return &Turns{
		executor: executor,
		scanner:  scanner,
		scopes:   scopes,
	}, nil
}

// GetThreadMeta reads the thread row metadata required for atomic admission
// and plan revision CAS.
func (t *Turns) GetThreadMeta(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (turn.ThreadMeta, error) {
	meta, _, err := t.readThreadMetaRow(ctx, scope, threadID)
	return meta, err
}

func (t *Turns) readThreadMetaRow(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (turn.ThreadMeta, store.Row, error) {
	row, err := t.executor.Read(ctx, scope, "threads", string(threadID))
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	stateText, err := stringColumn(row.Values, "state")
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	contentVer, err := uintColumn(row.Values, "content_version")
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	lifecycleVer, err := uintColumn(row.Values, "lifecycle_version")
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	nextSeq, err := uintColumn(row.Values, "next_admission_seq")
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	pin, err := readers.CodingPin(row)
	if err != nil {
		return turn.ThreadMeta{}, store.Row{}, err
	}
	settledAt, _ := optionalTimeColumn(row.Values, "settled_at")
	return turn.ThreadMeta{
		ID:               threadID,
		Scope:            scope,
		State:            thread.State(stateText),
		ContentVersion:   contentVer,
		LifecycleVersion: lifecycleVer,
		NextAdmissionSeq: nextSeq,
		PinnedContext:    pin,
		SettledAt:        settledAt,
	}, row, nil
}

// threadAdmissionExpect returns the CAS expectation for serializing turn room
// admission/delivery against threads without touching lifecycle_version.
// Pre-0013 or legacy memory-seeded rows whose next_admission_seq column is
// NULL fall back to guarding on content_version.
func threadAdmissionExpect(row store.Row, expectedNextSeq, expectedContentVersion uint64) map[string]any {
	if expectedNextSeq == 0 && row.Values["next_admission_seq"] == nil {
		return map[string]any{"content_version": int64(expectedContentVersion)}
	}
	return map[string]any{"next_admission_seq": int64(expectedNextSeq)}
}

// A handoff leaves the room writable for existing turns. A closed room may
// not receive even a stale proposal's reply. Recheck this on every retry.
func expectWritableRoom(row store.Row, expect map[string]any) error {
	state := thread.State(textValue(row, "state"))
	if (state != thread.StateOpen && state != thread.StateWaiting) || row.Values["settled_at"] != nil || row.Values["purged_at"] != nil {
		return fault.New(fault.VersionConflict, "thread room is read-only")
	}
	expect["state"], expect["settled_at"], expect["purged_at"] = string(state), nil, nil
	return nil
}

// Worker mutations that don't reserve room sequence numbers still fence
// closure. Only room state is consulted here, never a new checkout.
func (t *Turns) workerRoomLock(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) (store.Lock, error) {
	row, err := t.executor.Read(ctx, scope, "threads", string(threadID))
	if err != nil {
		return store.Lock{}, err
	}
	lock := store.Lock{Table: "threads", IDs: []string{string(threadID)}, Expect: make(map[string]any)}
	if err := expectWritableRoom(row, lock.Expect); err != nil {
		return store.Lock{}, err
	}
	return lock, nil
}

func turnAgentLock(agent service.ServiceID, version uint64) store.Lock {
	return store.Lock{
		Table: "services", IDs: []string{string(agent)}, ExpectVersion: version,
		Expect: map[string]any{"state": string(service.StateEnabled)},
	}
}

// Guard the snapshot itself as well as the claim version. Damage between
// decoding and committing must not authorize a claim or select a plan.
func expectTurnPin(expect map[string]any, pin turn.PinnedContext) error {
	if pin.BaseCommit == "" {
		return nil
	}
	raw, err := json.Marshal(turn.PinView(pin))
	if err != nil {
		return fault.Wrap(fault.InternalFailure, "cannot encode turn snapshot", err)
	}
	expect["pinned_context"] = raw
	return nil
}

// guardTurnPin always takes a relational observation. Never address a binding
// using a turn's JSON. CodingFence.Guard adds WorkExpectation, plan revision
// and the exact scoped binding row, including same-version replacements.
func (t *Turns) guardTurnPin(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, pin turn.PinnedContext, expect map[string]any, u *store.Unit) error {
	expect["plan_revision"] = int64(pin.PlanRevision)
	if pin.BaseCommit == "" {
		// A first Build may race a legacy admission or plan proposal.
		expect["base_commit"] = nil
		return nil
	}
	binding, err := t.executor.Read(ctx, scope, "resource_bindings", pin.RepositoryBindingID)
	if err != nil {
		return err
	}
	fence := store.CodingFence{ThreadID: threadID, Pin: pin, Binding: binding}
	if err := fence.Guard(u); err != nil {
		return err
	}
	expect["plan_ref"] = nullableText(pin.PlanRef)
	expect["summary_ref"] = nullableText(pin.SummaryRef)
	return nil
}

func matchesRunningClaim(cur turn.Turn, expectedAttempt int, expectedClaimHash [32]byte) bool {
	return cur.State == turn.StateRunning &&
		cur.Attempt == expectedAttempt &&
		bytes.Equal(cur.ClaimTokenHash, expectedClaimHash[:])
}

// The lock checks the absolute deadline and the write checks the lease,
// both against the store transaction clock. A valid heartbeat may advance
// the row version but neither an expired nor a superseded claim can write.
func runningClaimWrite(cur turn.Turn, expectedAttempt int, expectedClaimHash [32]byte) (store.Lock, store.Write) {
	expect := map[string]any{
		"state":            string(turn.StateRunning),
		"attempt":          int64(expectedAttempt),
		"claim_token_hash": expectedClaimHash[:],
		"thread_id":        string(cur.ThreadID),
		"service_id":       string(cur.ServiceID),
	}
	lock := store.Lock{
		Table: store.TurnsTable, IDs: []string{string(cur.ID)}, ExpectVersion: cur.Version,
		Expect: expect, Deadline: &store.DeadlineGuard{Column: "deadline"},
	}
	write := store.Write{
		Table: store.TurnsTable, ID: string(cur.ID), ExpectVersion: cur.Version,
		Expect: expect, Deadline: &store.DeadlineGuard{Column: "lease_expires_at"},
	}
	return lock, write
}

// GetTurn reads one turn row in scope.
func (t *Turns) GetTurn(ctx context.Context, scope tenancy.Scope, turnID turn.TurnID) (turn.Turn, error) {
	row, err := t.executor.Read(ctx, scope, store.TurnsTable, string(turnID))
	if err != nil {
		return turn.Turn{}, err
	}
	return decodeTurnRow(scope, row)
}

// ListTurns queries turns in scope filtered by optional thread_id, service_id,
// and active-only state. When filter.IncludeAll is true, all matching pages are
// returned without truncation; otherwise up to filter.Limit rows (default 100)
// are returned across as many store scan pages as needed.
func (t *Turns) ListTurns(ctx context.Context, scope tenancy.Scope, filter turn.ListFilter) ([]turn.Turn, error) {
	limit := filter.Limit
	if !filter.IncludeAll && limit <= 0 {
		limit = 100
	}
	equals := map[string]any{}
	if filter.ThreadID != "" {
		equals["thread_id"] = string(filter.ThreadID)
	}
	if filter.ServiceID != "" {
		equals["service_id"] = string(filter.ServiceID)
	}
	var out []turn.Turn
	cursor := ""
	for filter.IncludeAll || len(out) < limit {
		pageLimit := store.MaxQueryLimit
		if !filter.IncludeAll && !filter.ActiveOnly {
			if remaining := limit - len(out); remaining < pageLimit {
				pageLimit = remaining
			}
		}
		page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   store.TurnsTable,
			Equals:  equals,
			OrderBy: []store.Order{{Column: "admission_seq"}, {Column: "id"}},
			After:   cursor,
			Limit:   pageLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			decoded, err := decodeTurnRow(scope, row)
			if err != nil {
				return nil, err
			}
			if filter.ActiveOnly && decoded.State.Terminal() {
				continue
			}
			out = append(out, decoded)
			if !filter.IncludeAll && len(out) >= limit {
				break
			}
		}
		if !page.HasMore || page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
			break
		}
		cursor = page.Next
	}
	return out, nil
}

// ListAllActiveTurns scans active (queued/running) turns across all known
// project scopes for deadline and expired-lease reaping. When limit <= 0, all
// active turns across all scopes and pages are returned.
func (t *Turns) ListAllActiveTurns(ctx context.Context, limit int) ([]turn.Turn, error) {
	if t.scopes == nil {
		return nil, nil
	}
	scopes, err := t.scopes(ctx)
	if err != nil {
		return nil, err
	}
	var out []turn.Turn
	for _, scope := range scopes {
		if !scope.ProjectScoped() {
			continue
		}
		filter := turn.ListFilter{ActiveOnly: true, IncludeAll: limit <= 0}
		if limit > 0 {
			remaining := limit - len(out)
			if remaining <= 0 {
				break
			}
			filter.Limit = remaining
		}
		batch, err := t.ListTurns(ctx, scope, filter)
		if err != nil {
			return nil, err
		}
		out = append(out, batch...)
	}
	return out, nil
}

// GetDeliveryByFrame looks up a room delivery intent by (scope, threadID, frameID).
func (t *Turns) GetDeliveryByFrame(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, frameID string) (turn.Delivery, bool, error) {
	page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
		Table: store.ThreadDeliveriesTable,
		Equals: map[string]any{
			"thread_id": string(threadID),
			"frame_id":  frameID,
		},
		Limit: 1,
	})
	if err != nil {
		return turn.Delivery{}, false, err
	}
	if len(page.Rows) == 0 {
		return turn.Delivery{}, false, nil
	}
	decoded, err := decodeDeliveryRow(scope, page.Rows[0])
	if err != nil {
		return turn.Delivery{}, false, err
	}
	return decoded, true, nil
}

// HasPendingReplyDelivery reports whether the given (thread, service) lane has
// a committed turn reply whose durable room delivery has not yet been confirmed.
func (t *Turns) HasPendingReplyDelivery(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, serviceID service.ServiceID) (bool, error) {
	return hasPendingReplyDelivery(ctx, t.scanner, scope, threadID, serviceID)
}

func hasPendingReplyDelivery(
	ctx context.Context,
	scanner store.Scanner,
	scope tenancy.Scope,
	threadID id.ThreadID,
	serviceID service.ServiceID,
) (bool, error) {
	page, err := scanner.Query(ctx, scope, store.ScanQuery{
		Table: store.ThreadDeliveriesTable,
		Equals: map[string]any{
			"thread_id": string(threadID),
			"state":     string(turn.DeliveryStatePending),
			"kind":      string(turn.DeliveryKindReply),
			"actor_id":  string(serviceID),
		},
		Limit: 1,
	})
	if err != nil {
		return false, err
	}
	return len(page.Rows) > 0, nil
}

// ListPendingDeliveries lists pending deliveries for one thread (or all threads
// in scope when threadID == "") ordered ascending by admission_order. When
// limit <= 0, all pages are returned without truncation.
func (t *Turns) ListPendingDeliveries(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, limit int) ([]turn.Delivery, error) {
	equals := map[string]any{"state": string(turn.DeliveryStatePending)}
	if threadID != "" {
		equals["thread_id"] = string(threadID)
	}
	var out []turn.Delivery
	cursor := ""
	for limit <= 0 || len(out) < limit {
		pageLimit := store.MaxQueryLimit
		if limit > 0 {
			if remaining := limit - len(out); remaining < pageLimit {
				pageLimit = remaining
			}
		}
		page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   store.ThreadDeliveriesTable,
			Equals:  equals,
			OrderBy: []store.Order{{Column: "admission_order"}, {Column: "id"}},
			After:   cursor,
			Limit:   pageLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			decoded, err := decodeDeliveryRow(scope, row)
			if err != nil {
				return nil, err
			}
			out = append(out, decoded)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
		if !page.HasMore || page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
			break
		}
		cursor = page.Next
	}
	return out, nil
}

// ListAllPendingDeliveries scans pending deliveries across all known project
// scopes for background crash-recovery draining. When limit <= 0, all pending
// deliveries across all scopes and pages are returned.
func (t *Turns) ListAllPendingDeliveries(ctx context.Context, limit int) ([]turn.Delivery, error) {
	if t.scopes == nil {
		return nil, nil
	}
	scopes, err := t.scopes(ctx)
	if err != nil {
		return nil, err
	}
	var out []turn.Delivery
	for _, scope := range scopes {
		if !scope.ProjectScoped() {
			continue
		}
		remaining := 0
		if limit > 0 {
			remaining = limit - len(out)
			if remaining <= 0 {
				break
			}
		}
		batch, err := t.ListPendingDeliveries(ctx, scope, "", remaining)
		if err != nil {
			return nil, err
		}
		out = append(out, batch...)
	}
	return out, nil
}

// ListPendingRooms scans all known project scopes and pages for pending
// deliveries and returns every distinct room in deterministic first-seen order
// without decoding staged frame payloads.
func (t *Turns) ListPendingRooms(ctx context.Context) ([]thread.Room, error) {
	if t.scopes == nil {
		return nil, nil
	}
	scopes, err := t.scopes(ctx)
	if err != nil {
		return nil, err
	}
	seen := make(map[thread.Room]struct{})
	var rooms []thread.Room
	for _, scope := range scopes {
		if !scope.ProjectScoped() {
			continue
		}
		cursor := ""
		for {
			page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
				Table:   store.ThreadDeliveriesTable,
				Equals:  map[string]any{"state": string(turn.DeliveryStatePending)},
				OrderBy: []store.Order{{Column: "admission_order"}, {Column: "id"}},
				After:   cursor,
				Limit:   store.MaxQueryLimit,
			})
			if err != nil {
				return nil, err
			}
			for _, row := range page.Rows {
				tid, err := stringColumn(row.Values, "thread_id")
				if err != nil || tid == "" {
					continue
				}
				room := thread.Room{Scope: scope, ThreadID: id.ThreadID(tid)}
				if _, ok := seen[room]; ok {
					continue
				}
				seen[room] = struct{}{}
				rooms = append(rooms, room)
			}
			if !page.HasMore || page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
				break
			}
			cursor = page.Next
		}
	}
	return rooms, nil
}

// CountPendingDeliveries returns the number of pending delivery rows in scope.
func (t *Turns) CountPendingDeliveries(ctx context.Context, scope tenancy.Scope) (int, error) {
	count := 0
	cursor := ""
	for {
		page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   store.ThreadDeliveriesTable,
			Equals:  map[string]any{"state": string(turn.DeliveryStatePending)},
			OrderBy: []store.Order{{Column: "id"}},
			After:   cursor,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return 0, err
		}
		count += len(page.Rows)
		if page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
			break
		}
		cursor = page.Next
	}
	return count, nil
}

// CommitAdmit atomically writes the thread row lock/update, the delivery intent,
// all admitted turn rows, and audit/events in one transaction.
func (t *Turns) CommitAdmit(ctx context.Context, unit turn.AdmitUnit) error {
	locks, err := authorityLocks(ctx, t.executor, t.scanner, unit.Authority, authorityContext{})
	if err != nil {
		return err
	}
	// Serialize per-thread admission under the thread row lock guarded on
	// next_admission_seq (does NOT bump lifecycle_version!). For pre-0013 or
	// legacy memory-seeded rows whose next_admission_seq is unset, guard on
	// content_version instead.
	threadRow, err := t.executor.Read(ctx, unit.Scope, "threads", string(unit.ThreadID))
	if err != nil {
		return err
	}
	threadExpect := threadAdmissionExpect(threadRow, unit.ExpectedNextSeq, unit.ExpectedContentVersion)
	if err := expectWritableRoom(threadRow, threadExpect); err != nil {
		return err
	}
	if len(unit.Turns) > 0 && threadExpect["state"] != string(thread.StateOpen) {
		return fault.New(fault.VersionConflict, "thread no longer accepts this admission")
	}
	locks = append(locks, store.Lock{
		Table:  "threads",
		IDs:    []string{string(unit.ThreadID)},
		Expect: threadExpect,
	})

	deliveryValues, err := encodeDeliveryValues(unit.Delivery)
	if err != nil {
		return err
	}

	writes := make([]store.Write, 0, 2+len(unit.Turns))
	writes = append(writes, store.Write{
		Table:  "threads",
		ID:     string(unit.ThreadID),
		Expect: threadExpect,
		Values: map[string]any{
			"next_admission_seq": int64(unit.NextAdmissionSeq),
			"last_activity_at":   unit.At,
		},
	})
	writes = append(writes, store.Write{
		Table:  store.ThreadDeliveriesTable,
		ID:     unit.Delivery.ID,
		Insert: true,
		Values: deliveryValues,
	})
	for _, tr := range unit.Turns {
		turnValues, err := encodeTurnValues(tr)
		if err != nil {
			return err
		}
		writes = append(writes, store.Write{
			Table:  store.TurnsTable,
			ID:     string(tr.ID),
			Insert: true,
			Values: turnValues,
		})
	}

	commit := store.Unit{
		Locks:  locks,
		Writes: writes,
		Audit:  unit.Audit,
		Events: unit.Events,
	}
	if len(unit.Turns) > 0 {
		if err := t.guardTurnPin(ctx, unit.Scope, unit.ThreadID, unit.ExpectedPin, threadExpect, &commit); err != nil {
			return err
		}
		for _, tr := range unit.Turns {
			commit.Locks = append(commit.Locks, turnAgentLock(tr.ServiceID, unit.ServiceVersions[tr.ServiceID]))
		}
	}
	_, err = t.executor.Execute(ctx, unit.Scope, commit)
	return err
}

// CommitMarkDelivered atomically records broker acknowledgement, clears staged
// payload bytes (NULL), and sets input_confirmed=true on linked queued turns.
func (t *Turns) CommitMarkDelivered(ctx context.Context, unit turn.MarkDeliveredUnit) error {
	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		var locks []store.Lock
		var writes []store.Write

		locks = append(locks, store.Lock{
			Table:  store.ThreadDeliveriesTable,
			IDs:    []string{unit.DeliveryID},
			Expect: map[string]any{"state": string(turn.DeliveryStatePending)},
		})
		writes = append(writes, store.Write{
			Table:  store.ThreadDeliveriesTable,
			ID:     unit.DeliveryID,
			Expect: map[string]any{"state": string(turn.DeliveryStatePending)},
			Values: map[string]any{
				"state":        string(turn.DeliveryStateDelivered),
				"broker_seq":   int64(unit.BrokerSeq),
				"payload":      nil, // clear staged chat bytes immediately on ack
				"last_error":   nil,
				"delivered_at": unit.At,
			},
		})

		// Confirm queued turns created by this input frame (if still queued).
		sortedTurnIDs := append([]turn.TurnID(nil), unit.TurnIDs...)
		slices.Sort(sortedTurnIDs)
		for _, tid := range sortedTurnIDs {
			row, readErr := t.executor.Read(ctx, unit.Scope, store.TurnsTable, string(tid))
			if readErr != nil {
				if class, _ := fault.ClassOf(readErr); class == fault.NotFound {
					continue // a purge may already have removed the disposable row
				}
				return readErr
			}
			cur, decErr := decodeTurnRow(unit.Scope, row)
			if decErr != nil {
				return decErr
			}
			if cur.InputConfirmed || cur.State.Terminal() {
				continue
			}
			locks = append(locks, store.Lock{
				Table:         store.TurnsTable,
				IDs:           []string{string(tid)},
				ExpectVersion: cur.Version,
			})
			writes = append(writes, store.Write{
				Table:         store.TurnsTable,
				ID:            string(tid),
				ExpectVersion: cur.Version,
				Values: map[string]any{
					"input_confirmed": true,
					"updated_at":      unit.At,
				},
			})
		}

		_, err := t.executor.Execute(ctx, unit.Scope, store.Unit{
			Locks:  locks,
			Writes: writes,
			Events: unit.Events,
		})
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			// Check if already delivered by another replica.
			row, readErr := t.executor.Read(ctx, unit.Scope, store.ThreadDeliveriesTable, unit.DeliveryID)
			if readErr == nil {
				if st, _ := stringColumn(row.Values, "state"); st == string(turn.DeliveryStateDelivered) {
					return nil
				}
			}
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "mark delivered contention exceeded retry limit")
}

// AcquireDeliveryLease claims a short-lived optimistic lease on a pending
// delivery row using the row's (state, attempts, delivered_at) columns so
// concurrent replicas do not race PublishFrame on the same room head. While
// state='pending', delivered_at stores the lease expiry timestamp and is
// overwritten with the confirmation timestamp on CommitMarkDelivered or cleared
// on ReleaseDeliveryLease. If a holder crashes, any replica can steal the lease
// once now >= lease expiry.
func (t *Turns) AcquireDeliveryLease(
	ctx context.Context,
	scope tenancy.Scope,
	deliveryID string,
	now time.Time,
	leaseDuration time.Duration,
) (int, bool, error) {
	if leaseDuration <= 0 {
		leaseDuration = 10 * time.Second
	}
	row, err := t.executor.Read(ctx, scope, store.ThreadDeliveriesTable, deliveryID)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return 0, false, nil
		}
		return 0, false, err
	}
	curState, _ := stringColumn(row.Values, "state")
	if curState != string(turn.DeliveryStatePending) {
		return 0, false, nil
	}
	nowUTC := now.UTC()
	leaseUntil, _ := optionalTimeColumn(row.Values, "delivered_at")
	if leaseUntil != nil && nowUTC.Before(leaseUntil.UTC()) {
		return 0, false, nil
	}
	curAttempts, _ := intColumn(row.Values, "attempts")
	nextAttempts := curAttempts + 1
	// Truncate to microsecond precision so memory and PostgreSQL timestamptz
	// comparisons match identically on subsequent CAS guards.
	leaseExpiresAt := nowUTC.Add(leaseDuration).Truncate(time.Microsecond)

	expect := map[string]any{
		"state":        string(turn.DeliveryStatePending),
		"attempts":     int64(curAttempts),
		"delivered_at": nil,
	}
	if leaseUntil != nil {
		expect["delivered_at"] = *leaseUntil
	}
	_, err = t.executor.Execute(ctx, scope, store.Unit{
		Locks: []store.Lock{{
			Table:  store.ThreadDeliveriesTable,
			IDs:    []string{deliveryID},
			Expect: expect,
		}},
		Writes: []store.Write{{
			Table:  store.ThreadDeliveriesTable,
			ID:     deliveryID,
			Expect: expect,
			Values: map[string]any{
				"attempts":     int64(nextAttempts),
				"delivered_at": leaseExpiresAt,
			},
		}},
	})
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			return 0, false, nil
		}
		return 0, false, err
	}
	return nextAttempts, true, nil
}

// ReleaseDeliveryLease releases a held delivery lease guarded by leaseAttempt
// and optionally records last_error for diagnostics so immediate retries do not
// wait for lease expiry.
func (t *Turns) ReleaseDeliveryLease(
	ctx context.Context,
	scope tenancy.Scope,
	deliveryID string,
	leaseAttempt int,
	errMsg string,
) error {
	values := map[string]any{
		"delivered_at": nil,
	}
	if errMsg != "" {
		values["last_error"] = nullableText(turn.BoundUTF8(errMsg, 512))
	}
	_, err := t.executor.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table: store.ThreadDeliveriesTable,
			ID:    deliveryID,
			Expect: map[string]any{
				"state":    string(turn.DeliveryStatePending),
				"attempts": int64(leaseAttempt),
			},
			Values: values,
		}},
	})
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && (class == fault.NotFound || class == fault.VersionConflict) {
			return nil
		}
		return err
	}
	return nil
}

// RecordDeliveryAttemptError increments delivery attempts, clears any pending
// lease timestamp, and stores a bounded safe error string for operator
// diagnostics.
func (t *Turns) RecordDeliveryAttemptError(ctx context.Context, scope tenancy.Scope, deliveryID string, errMsg string) error {
	row, err := t.executor.Read(ctx, scope, store.ThreadDeliveriesTable, deliveryID)
	if err != nil {
		return err
	}
	curState, _ := stringColumn(row.Values, "state")
	if curState != string(turn.DeliveryStatePending) {
		return nil
	}
	curAttempts, _ := intColumn(row.Values, "attempts")
	_, err = t.executor.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  store.ThreadDeliveriesTable,
			ID:     deliveryID,
			Expect: map[string]any{"state": string(turn.DeliveryStatePending), "attempts": int64(curAttempts)},
			Values: map[string]any{
				"attempts":     int64(curAttempts + 1),
				"delivered_at": nil,
				"last_error":   nullableText(turn.BoundUTF8(errMsg, 512)),
			},
		}},
	})
	return err
}

// CommitClaim atomically transitions a turn to running (or reclaims an expired
// lease), guarded by expected version/state/attempt and the partial unique
// turns_running_lane index.
func (t *Turns) CommitClaim(ctx context.Context, unit turn.ClaimUnit) error {
	expect := map[string]any{
		"state": string(unit.ExpectedState), "attempt": int64(unit.ExpectedAttempt),
		"thread_id": string(unit.ThreadID), "service_id": string(unit.ServiceID),
	}
	if err := expectTurnPin(expect, unit.ExpectedPin); err != nil {
		return err
	}
	// Compare the exact value the timestamptz column will store. Otherwise
	// a sub-microsecond remainder can admit a lease already at expiry.
	unit.LeaseExpiresAt = unit.LeaseExpiresAt.Truncate(time.Microsecond)
	if unit.LeaseExpiresAt.IsZero() || !unit.LeaseExpiresAt.After(unit.ClaimedAt) {
		return fault.New(fault.InvalidInput, "claim requires a future lease")
	}
	window := &store.DeadlineGuard{Column: "deadline", Before: unit.LeaseExpiresAt}
	if unit.ExpectedState == turn.StateRunning {
		if unit.ExpectedLease == nil || unit.ExpectedLease.IsZero() || unit.ExpectedLease.After(unit.ClaimedAt) {
			return fault.New(fault.VersionConflict, "reclaim requires an observed expired lease")
		}
		expect["lease_expires_at"] = *unit.ExpectedLease
		window.NotBefore = *unit.ExpectedLease
	}
	room, err := t.workerRoomLock(ctx, unit.Scope, unit.ThreadID)
	if err != nil {
		return err
	}
	locks := []store.Lock{
		room,
		turnAgentLock(unit.ServiceID, unit.ServiceVersion),
		{Table: store.TurnsTable, IDs: []string{string(unit.TurnID)}, ExpectVersion: unit.ExpectedVersion, Expect: expect,
			Deadline: window},
	}
	values := map[string]any{
		"state":            string(turn.StateRunning),
		"attempt":          int64(unit.NextAttempt),
		"claim_token_hash": unit.ClaimTokenHash[:],
		"claimed_at":       unit.ClaimedAt,
		"lease_expires_at": unit.LeaseExpiresAt,
		"updated_at":       unit.At,
	}
	if unit.PinnedContext != nil {
		if unit.ExpectedAttempt != 0 || unit.ExpectedPin.BaseCommit != "" || unit.PinnedContext.BaseCommit != "" ||
			unit.PinnedContext.PlanRevision != unit.ExpectedPin.PlanRevision {
			return fault.New(fault.InvalidInput, "only first claims may supplement legacy turn context")
		}
		room.Expect["base_commit"] = nil
		encodedPinned, err := json.Marshal(turn.PinView(*unit.PinnedContext))
		if err != nil {
			return fault.Wrap(fault.InternalFailure, "failed to encode pinned context", err)
		}
		values["pinned_context"] = encodedPinned
	}
	_, err = t.executor.Execute(ctx, unit.Scope, store.Unit{
		Locks: locks,
		Writes: []store.Write{{
			Table:         store.TurnsTable,
			ID:            string(unit.TurnID),
			ExpectVersion: unit.ExpectedVersion,
			Expect:        expect,
			Values:        values,
		}},
		Events: unit.Events,
	})
	return err
}

// CommitHeartbeat extends lease_expires_at for an active fenced claim, retrying
// cleanly if only the row version moved while the exact attempt & claim hash
// remain active.
func (t *Turns) CommitHeartbeat(ctx context.Context, unit turn.HeartbeatUnit) error {
	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		cur, err := t.GetTurn(ctx, unit.Scope, unit.TurnID)
		if err != nil {
			return err
		}
		if !matchesRunningClaim(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash) {
			return fault.New(fault.VersionConflict, "turn claim is no longer active")
		}
		room, err := t.workerRoomLock(ctx, unit.Scope, cur.ThreadID)
		if err != nil {
			return err
		}
		if cur.LeaseExpiresAt != nil && unit.NextLeaseExpiresAt.Before(*cur.LeaseExpiresAt) {
			return fault.New(fault.VersionConflict, "a later heartbeat already renewed the claim")
		}
		lock, write := runningClaimWrite(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash)
		write.Values = map[string]any{"lease_expires_at": unit.NextLeaseExpiresAt, "updated_at": unit.At}
		_, err = t.executor.Execute(ctx, unit.Scope, store.Unit{
			Locks:  []store.Lock{room, turnAgentLock(cur.ServiceID, unit.ServiceVersion), lock},
			Writes: []store.Write{write},
		})
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "heartbeat contention exceeded retry limit")
}

// stagePlanSelection is evaluated again after every CAS failure. A stale
// proposal is still a reply, but neither selects a plan nor claims a revision.
func (t *Turns) stagePlanSelection(ctx context.Context, cur turn.Turn, meta turn.ThreadMeta, expected uint64, result *turn.Result, expect, values map[string]any, commit *store.Unit) error {
	result.PlanSelected = new(false)
	result.PlanRevision = 0
	if meta.State != thread.StateOpen || !cur.CanSelectPlan(expected, meta.PinnedContext) {
		return nil
	}
	if err := t.guardTurnPin(ctx, cur.Scope, cur.ThreadID, meta.PinnedContext, expect, commit); err != nil {
		if class, _ := fault.ClassOf(err); class == fault.VersionConflict || class == fault.NotFound {
			// The original binding has been replaced or removed.
			return nil
		}
		return err
	}
	if meta.BaseCommit != "" {
		// A live proposal must name a durable object in this project, not
		// just a plausible digest. KV objects are immutable.
		objects, err := kv.NewStoreBackend(t.executor)
		if err != nil {
			return err
		}
		if _, err := objects.Get(ctx, cur.Scope, kv.Key(result.PlanRef)); err != nil {
			return err
		}
	}
	values["plan_ref"] = result.PlanRef
	values["plan_revision"] = int64(expected + 1)
	result.PlanSelected = new(true)
	result.PlanRevision = expected + 1
	return nil
}

// CommitComplete atomically marks the turn done and inserts the immutable reply
// delivery intent in one transaction. Retries transparently if a concurrent
// heartbeat bumped turns.version while the exact same attempt & claim hash
// remained running; immediately fails if cancelled or reclaimed!
func (t *Turns) CommitComplete(ctx context.Context, unit turn.CompleteUnit) error {
	if unit.ExpectedPlanRevision != nil && (unit.ServiceVersion == 0 || !api.ValidKVKey(unit.Result.PlanRef)) {
		return fault.New(fault.InvalidInput, "plan selection requires an authorized service and a canonical plan key")
	}
	deliveryValues, err := encodeDeliveryValues(unit.Delivery)
	if err != nil {
		return err
	}

	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		cur, err := t.GetTurn(ctx, unit.Scope, unit.TurnID)
		if err != nil {
			return err
		}
		if cur.ThreadID != unit.ThreadID || !matchesRunningClaim(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash) {
			return fault.New(fault.VersionConflict, fmt.Sprintf("turn completion fenced: state=%s attempt=%d", cur.State, cur.Attempt))
		}
		meta, threadRow, err := t.readThreadMetaRow(ctx, unit.Scope, unit.ThreadID)
		if err != nil {
			return err
		}
		threadExpect := threadAdmissionExpect(threadRow, meta.NextAdmissionSeq, meta.ContentVersion)
		if err := expectWritableRoom(threadRow, threadExpect); err != nil {
			return err
		}
		deliveryValues["admission_order"] = int64(meta.NextAdmissionSeq + 1)

		threadValues := map[string]any{
			"next_admission_seq": int64(meta.NextAdmissionSeq + 1),
			"last_activity_at":   unit.At,
		}
		commit := store.Unit{Audit: unit.Audit, Events: unit.Events}
		if unit.ServiceVersion != 0 {
			commit.Locks = append(commit.Locks, turnAgentLock(cur.ServiceID, unit.ServiceVersion))
		}
		result := unit.Result
		if unit.ExpectedPlanRevision != nil {
			if err := t.stagePlanSelection(ctx, cur, meta, *unit.ExpectedPlanRevision, &result, threadExpect, threadValues, &commit); err != nil {
				return err
			}
		}
		resultBytes, err := json.Marshal(result)
		if err != nil {
			return fault.Wrap(fault.InternalFailure, "failed to encode turn result", err)
		}
		lock, write := runningClaimWrite(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash)
		if err := expectTurnPin(write.Expect, cur.PinnedContext); err != nil {
			return err
		}
		write.Values = map[string]any{
			"state":            string(turn.StateDone),
			"claim_token_hash": nil,
			"lease_expires_at": nil,
			"reply_frame_id":   unit.ReplyFrameID,
			"result":           resultBytes,
			"updated_at":       unit.At,
			"completed_at":     unit.At,
		}

		commit.Locks = append(commit.Locks, lock, store.Lock{
			Table: "threads", IDs: []string{string(unit.ThreadID)}, Expect: threadExpect,
		})
		commit.Writes = []store.Write{
			{
				Table:  "threads",
				ID:     string(unit.ThreadID),
				Expect: threadExpect,
				Values: threadValues,
			},
			write,
			{
				Table:  store.ThreadDeliveriesTable,
				ID:     unit.Delivery.ID,
				Insert: true,
				Values: deliveryValues,
			},
		}
		_, err = t.executor.Execute(ctx, unit.Scope, commit)
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "turn completion conflict exceeded retry limit")
}

// CommitFail atomically transitions a fenced running turn to failed or back to
// queued (for retryable non-budget errors).
func (t *Turns) CommitFail(ctx context.Context, unit turn.FailUnit) error {
	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		cur, err := t.GetTurn(ctx, unit.Scope, unit.TurnID)
		if err != nil {
			return err
		}
		if !matchesRunningClaim(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash) {
			return fault.New(fault.VersionConflict, fmt.Sprintf("turn fail fenced: state=%s attempt=%d", cur.State, cur.Attempt))
		}
		room, err := t.workerRoomLock(ctx, unit.Scope, cur.ThreadID)
		if err != nil {
			return err
		}
		lock, write := runningClaimWrite(cur, unit.ExpectedAttempt, unit.ExpectedClaimHash)
		write.Values = map[string]any{
			"state":            string(unit.NextState),
			"claim_token_hash": nil,
			"lease_expires_at": nil,
			"failure_code":     nullableText(unit.FailureCode),
			"failure_reason":   nullableText(unit.FailureReason),
			"updated_at":       unit.At,
		}
		if unit.NextState.Terminal() {
			write.Values["completed_at"] = unit.At
		}
		_, err = t.executor.Execute(ctx, unit.Scope, store.Unit{
			Locks:  []store.Lock{room, turnAgentLock(cur.ServiceID, unit.ServiceVersion), lock},
			Writes: []store.Write{write},
			Events: unit.Events,
		})
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "turn fail conflict exceeded retry limit")
}

// CommitCancel atomically cancels a queued or running turn, clearing its claim
// fence immediately so any in-flight worker loses completion/proxy authority.
func (t *Turns) CommitCancel(ctx context.Context, unit turn.CancelUnit) error {
	locks, err := authorityLocks(ctx, t.executor, t.scanner, unit.Authority, authorityContext{})
	if err != nil {
		return err
	}
	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		cur, err := t.GetTurn(ctx, unit.Scope, unit.TurnID)
		if err != nil {
			return err
		}
		if cur.State.Terminal() {
			if cur.State == turn.StateCancelled {
				return nil
			}
			return fault.New(fault.VersionConflict, fmt.Sprintf("turn is already in terminal state %q", cur.State))
		}
		allLocks := append(append([]store.Lock(nil), locks...), store.Lock{
			Table:         store.TurnsTable,
			IDs:           []string{string(unit.TurnID)},
			ExpectVersion: cur.Version,
			Expect:        map[string]any{"state": string(cur.State)},
		})
		_, err = t.executor.Execute(ctx, unit.Scope, store.Unit{
			Locks: allLocks,
			Writes: []store.Write{{
				Table:         store.TurnsTable,
				ID:            string(unit.TurnID),
				ExpectVersion: cur.Version,
				Expect:        map[string]any{"state": string(cur.State)},
				Values: map[string]any{
					"state":            string(turn.StateCancelled),
					"claim_token_hash": nil,
					"lease_expires_at": nil,
					"failure_code":     nullableText(unit.FailureCode),
					"failure_reason":   nullableText(unit.FailureReason),
					"updated_at":       unit.At,
					"completed_at":     unit.At,
				},
			}},
			Audit:  unit.Audit,
			Events: unit.Events,
		})
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "turn cancel conflict exceeded retry limit")
}

// CommitSteer atomically records a bounded steer directive on a running turn
// and stages the server-authored system control delivery hint.
func (t *Turns) CommitSteer(ctx context.Context, unit turn.SteerUnit) error {
	locks, err := authorityLocks(ctx, t.executor, t.scanner, unit.Authority, authorityContext{})
	if err != nil {
		return err
	}
	dirBytes, err := json.Marshal(unit.Directive)
	if err != nil {
		return fault.Wrap(fault.InternalFailure, "failed to encode steer directive", err)
	}
	deliveryValues, err := encodeDeliveryValues(unit.Delivery)
	if err != nil {
		return err
	}

	for attempt := 0; attempt < maxTurnVersionRetry; attempt++ {
		cur, err := t.GetTurn(ctx, unit.Scope, unit.TurnID)
		if err != nil {
			return err
		}
		if cur.State != turn.StateRunning {
			return fault.New(fault.VersionConflict, fmt.Sprintf("turn is no longer running (state=%s)", cur.State))
		}
		meta, threadRow, err := t.readThreadMetaRow(ctx, unit.Scope, unit.ThreadID)
		if err != nil {
			return err
		}
		threadExpect := threadAdmissionExpect(threadRow, meta.NextAdmissionSeq, meta.ContentVersion)
		if err := expectWritableRoom(threadRow, threadExpect); err != nil {
			return err
		}
		deliveryValues["admission_order"] = int64(meta.NextAdmissionSeq + 1)

		allLocks := append(append([]store.Lock(nil), locks...),
			store.Lock{
				Table:  "threads",
				IDs:    []string{string(unit.ThreadID)},
				Expect: threadExpect,
			},
			store.Lock{
				Table:         store.TurnsTable,
				IDs:           []string{string(unit.TurnID)},
				ExpectVersion: cur.Version,
				Expect:        map[string]any{"state": string(turn.StateRunning)},
			},
		)
		_, err = t.executor.Execute(ctx, unit.Scope, store.Unit{
			Locks: allLocks,
			Writes: []store.Write{
				{
					Table:  "threads",
					ID:     string(unit.ThreadID),
					Expect: threadExpect,
					Values: map[string]any{
						"next_admission_seq": int64(meta.NextAdmissionSeq + 1),
						"last_activity_at":   unit.At,
					},
				},
				{
					Table:         store.TurnsTable,
					ID:            string(unit.TurnID),
					ExpectVersion: cur.Version,
					Expect:        map[string]any{"state": string(turn.StateRunning)},
					Values: map[string]any{
						"control_directive": dirBytes,
						"updated_at":        unit.At,
					},
				},
				{
					Table:  store.ThreadDeliveriesTable,
					ID:     unit.Delivery.ID,
					Insert: true,
					Values: deliveryValues,
				},
			},
			Audit:  unit.Audit,
			Events: unit.Events,
		})
		if err == nil {
			return nil
		}
		if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
			continue
		}
		return err
	}
	return fault.New(fault.VersionConflict, "turn steer conflict exceeded retry limit")
}

// CommitExpire atomically expires a queued or running turn whose deadline or
// max attempts have elapsed.
func (t *Turns) CommitExpire(ctx context.Context, unit turn.ExpireUnit) error {
	column := "deadline"
	switch unit.FailureCode {
	case "deadline_expired":
	case "lease_expired", "max_attempts_exceeded":
		column = "lease_expires_at"
	default:
		return fault.New(fault.InvalidInput, "unknown turn expiry reason")
	}
	if unit.ExpectedExpiry.IsZero() || unit.ExpectedState != turn.StateRunning && (unit.ExpectedState != turn.StateQueued || column != "deadline") {
		return fault.New(fault.InvalidInput, "invalid turn expiry observation")
	}
	expect := map[string]any{"state": string(unit.ExpectedState), column: unit.ExpectedExpiry}
	_, err := t.executor.Execute(ctx, unit.Scope, store.Unit{
		Locks: []store.Lock{{
			Table: store.TurnsTable, IDs: []string{string(unit.TurnID)}, ExpectVersion: unit.ExpectedVersion,
			Expect: expect, Deadline: &store.DeadlineGuard{Column: column, RequireElapsed: true},
		}},
		Writes: []store.Write{{
			Table:         store.TurnsTable,
			ID:            string(unit.TurnID),
			ExpectVersion: unit.ExpectedVersion,
			Expect:        expect,
			Values: map[string]any{
				"state":            string(turn.StateExpired),
				"claim_token_hash": nil,
				"lease_expires_at": nil,
				"failure_code":     nullableText(unit.FailureCode),
				"failure_reason":   nullableText(unit.FailureReason),
				"updated_at":       unit.At,
				"completed_at":     unit.At,
			},
		}},
		Events: unit.Events,
	})
	return err
}

// PurgeThreadTurnsAndDeliveries deletes disposable turns and clears/purges
// staged delivery payloads for a purged settled thread while preserving
// content-free retry receipts (actor_id, frame_id, content_sha256, state='purged').
func (t *Turns) PurgeThreadTurnsAndDeliveries(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, at time.Time) error {
	// 1. Delete all disposable turn rows for this thread across pages
	// (model_usage has no FK to turns, so spend survives!).
	noProgress := 0
	for {
		turns, err := t.ListTurns(ctx, scope, turn.ListFilter{ThreadID: threadID, Limit: store.MaxQueryLimit})
		if err != nil {
			return err
		}
		if len(turns) == 0 {
			break
		}
		deletedAny := false
		for _, tr := range turns {
			_, err := t.executor.Execute(ctx, scope, store.Unit{
				Writes: []store.Write{{
					Table:         store.TurnsTable,
					ID:            string(tr.ID),
					Delete:        true,
					ExpectVersion: tr.Version,
				}},
			})
			if err != nil {
				if class, ok := fault.ClassOf(err); ok && (class == fault.NotFound || class == fault.VersionConflict) {
					continue
				}
				return err
			}
			deletedAny = true
		}
		if deletedAny {
			noProgress = 0
			continue
		}
		noProgress++
		if noProgress >= maxTurnVersionRetry {
			return fault.New(fault.VersionConflict, "purge thread turns contention exceeded retry limit")
		}
	}

	// 2. Clear staged delivery payload bytes and mark deliveries purged while
	// keeping content-free retry receipts (frame_id, actor_id, content_sha256).
	cursor := ""
	for {
		page, err := t.scanner.Query(ctx, scope, store.ScanQuery{
			Table:   store.ThreadDeliveriesTable,
			Equals:  map[string]any{"thread_id": string(threadID)},
			OrderBy: []store.Order{{Column: "id"}},
			After:   cursor,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return err
		}
		for _, row := range page.Rows {
			dlvID, err := stringColumn(row.Values, "id")
			if err != nil {
				continue
			}
			st, _ := stringColumn(row.Values, "state")
			if st == string(turn.DeliveryStatePurged) {
				continue
			}
			values := map[string]any{
				"state":   string(turn.DeliveryStatePurged),
				"payload": nil,
			}
			if st == string(turn.DeliveryStatePending) {
				values["delivered_at"] = nil
			}
			_, _ = t.executor.Execute(ctx, scope, store.Unit{
				Writes: []store.Write{{
					Table:  store.ThreadDeliveriesTable,
					ID:     dlvID,
					Expect: map[string]any{"state": st},
					Values: values,
				}},
			})
		}
		if !page.HasMore || page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
			break
		}
		cursor = page.Next
	}
	_ = at
	return nil
}

func encodeTurnValues(tr turn.Turn) (map[string]any, error) {
	pinnedBytes, err := json.Marshal(turn.PinView(tr.PinnedContext))
	if err != nil {
		return nil, fault.Wrap(fault.InternalFailure, "failed to encode turn pinned context", err)
	}
	var dirBytes any
	if tr.ControlDirective != nil {
		raw, err := json.Marshal(tr.ControlDirective)
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "failed to encode turn control directive", err)
		}
		dirBytes = raw
	}
	var resBytes any
	if tr.Result != nil {
		raw, err := json.Marshal(tr.Result)
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "failed to encode turn result", err)
		}
		resBytes = raw
	}
	var claimHash any
	if len(tr.ClaimTokenHash) > 0 {
		claimHash = append([]byte(nil), tr.ClaimTokenHash...)
	}
	return map[string]any{
		"thread_id":         string(tr.ThreadID),
		"service_id":        string(tr.ServiceID),
		"invoked_by":        string(tr.InvokedBy),
		"frame_id":          tr.FrameID,
		"admission_seq":     int64(tr.AdmissionSeq),
		"mode":              tr.Mode,
		"session_policy":    tr.SessionPolicy,
		"prompt":            tr.Prompt,
		"pinned_context":    pinnedBytes,
		"state":             string(tr.State),
		"version":           int64(tr.Version),
		"attempt":           int64(tr.Attempt),
		"claim_token_hash":  claimHash,
		"claimed_at":        nullableTimeValue(tr.ClaimedAt),
		"lease_expires_at":  nullableTimeValue(tr.LeaseExpiresAt),
		"deadline":          tr.Deadline,
		"reply_frame_id":    nullableText(tr.ReplyFrameID),
		"control_directive": dirBytes,
		"result":            resBytes,
		"failure_code":      nullableText(tr.FailureCode),
		"failure_reason":    nullableText(tr.FailureReason),
		"input_confirmed":   tr.InputConfirmed,
		"created_at":        tr.CreatedAt,
		"updated_at":        tr.UpdatedAt,
		"completed_at":      nullableTimeValue(tr.CompletedAt),
	}, nil
}

func decodeTurnRow(scope tenancy.Scope, row store.Row) (turn.Turn, error) {
	idStr, err := stringColumn(row.Values, "id")
	if err != nil {
		return turn.Turn{}, err
	}
	threadIDStr, err := stringColumn(row.Values, "thread_id")
	if err != nil {
		return turn.Turn{}, err
	}
	serviceIDStr, err := stringColumn(row.Values, "service_id")
	if err != nil {
		return turn.Turn{}, err
	}
	invokedByStr, err := stringColumn(row.Values, "invoked_by")
	if err != nil {
		return turn.Turn{}, err
	}
	frameID, err := stringColumn(row.Values, "frame_id")
	if err != nil {
		return turn.Turn{}, err
	}
	admissionSeq, err := uintColumn(row.Values, "admission_seq")
	if err != nil {
		return turn.Turn{}, err
	}
	mode, err := stringColumn(row.Values, "mode")
	if err != nil {
		return turn.Turn{}, err
	}
	sessionPolicy, err := stringColumn(row.Values, "session_policy")
	if err != nil {
		return turn.Turn{}, err
	}
	prompt, err := stringColumn(row.Values, "prompt")
	if err != nil {
		return turn.Turn{}, err
	}
	stateStr, err := stringColumn(row.Values, "state")
	if err != nil {
		return turn.Turn{}, err
	}
	version, err := uintColumn(row.Values, "version")
	if err != nil {
		return turn.Turn{}, err
	}
	attempt, err := intColumn(row.Values, "attempt")
	if err != nil {
		return turn.Turn{}, err
	}
	deadline, err := timeColumn(row.Values, "deadline")
	if err != nil {
		return turn.Turn{}, err
	}
	createdAt, err := timeColumn(row.Values, "created_at")
	if err != nil {
		return turn.Turn{}, err
	}
	updatedAt, err := timeColumn(row.Values, "updated_at")
	if err != nil {
		return turn.Turn{}, err
	}
	inputConfirmed, _ := row.Values["input_confirmed"].(bool)

	rawPinned, _ := row.Values["pinned_context"].([]byte)
	pinned, err := turn.DecodePin(turn.TurnID(idStr), id.ThreadID(threadIDStr), rawPinned)
	if err != nil {
		return turn.Turn{}, err
	}
	var directive *turn.ControlDirective
	if rawDir, ok := row.Values["control_directive"].([]byte); ok && len(rawDir) > 0 {
		var d turn.ControlDirective
		if json.Unmarshal(rawDir, &d) == nil {
			directive = &d
		}
	}
	var result *turn.Result
	if rawRes, ok := row.Values["result"].([]byte); ok && len(rawRes) > 0 {
		var r turn.Result
		if json.Unmarshal(rawRes, &r) == nil {
			result = &r
		}
	}
	var claimHash []byte
	if rawHash, ok := row.Values["claim_token_hash"].([]byte); ok && len(rawHash) > 0 {
		claimHash = append([]byte(nil), rawHash...)
	}
	claimedAt, _ := optionalTimeColumn(row.Values, "claimed_at")
	leaseExp, _ := optionalTimeColumn(row.Values, "lease_expires_at")
	completedAt, _ := optionalTimeColumn(row.Values, "completed_at")
	replyFrameID, _ := optionalStringColumn(row.Values, "reply_frame_id")
	failureCode, _ := optionalStringColumn(row.Values, "failure_code")
	failureReason, _ := optionalStringColumn(row.Values, "failure_reason")

	return turn.Turn{
		ID:               turn.TurnID(idStr),
		Scope:            scope,
		ThreadID:         id.ThreadID(threadIDStr),
		ServiceID:        service.ServiceID(serviceIDStr),
		InvokedBy:        id.PrincipalID(invokedByStr),
		FrameID:          frameID,
		AdmissionSeq:     admissionSeq,
		Mode:             mode,
		SessionPolicy:    sessionPolicy,
		Prompt:           prompt,
		PinnedContext:    pinned,
		State:            turn.State(stateStr),
		Version:          version,
		Attempt:          attempt,
		ClaimTokenHash:   claimHash,
		ClaimedAt:        claimedAt,
		LeaseExpiresAt:   leaseExp,
		Deadline:         deadline,
		ReplyFrameID:     replyFrameID,
		ControlDirective: directive,
		Result:           result,
		FailureCode:      failureCode,
		FailureReason:    failureReason,
		InputConfirmed:   inputConfirmed,
		CreatedAt:        createdAt,
		UpdatedAt:        updatedAt,
		CompletedAt:      completedAt,
	}, nil
}

func encodeDeliveryValues(d turn.Delivery) (map[string]any, error) {
	var admissionResult any
	if len(d.AdmissionResult) > 0 {
		raw, err := json.Marshal(d.AdmissionResult)
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "failed to encode delivery admission_result", err)
		}
		admissionResult = raw
	}
	var payload any
	if d.Payload != nil {
		raw, err := json.Marshal(d.Payload)
		if err != nil {
			return nil, fault.Wrap(fault.InternalFailure, "failed to encode delivery payload", err)
		}
		payload = raw
	}
	var brokerSeq any
	if d.BrokerSeq > 0 {
		brokerSeq = int64(d.BrokerSeq)
	}
	return map[string]any{
		"thread_id":        string(d.ThreadID),
		"frame_id":         d.FrameID,
		"kind":             string(d.Kind),
		"turn_id":          nullableText(string(d.TurnID)),
		"actor_id":         string(d.ActorID),
		"content_sha256":   d.ContentSHA256[:],
		"admission_order":  int64(d.AdmissionOrder),
		"admission_result": admissionResult,
		"payload":          payload,
		"state":            string(d.State),
		"broker_seq":       brokerSeq,
		"attempts":         int64(d.Attempts),
		"last_error":       nullableText(d.LastError),
		"created_at":       d.CreatedAt,
		"delivered_at":     nullableTimeValue(d.DeliveredAt),
	}, nil
}

func decodeDeliveryRow(scope tenancy.Scope, row store.Row) (turn.Delivery, error) {
	idStr, err := stringColumn(row.Values, "id")
	if err != nil {
		return turn.Delivery{}, err
	}
	threadIDStr, err := stringColumn(row.Values, "thread_id")
	if err != nil {
		return turn.Delivery{}, err
	}
	frameID, err := stringColumn(row.Values, "frame_id")
	if err != nil {
		return turn.Delivery{}, err
	}
	kindStr, err := stringColumn(row.Values, "kind")
	if err != nil {
		return turn.Delivery{}, err
	}
	actorStr, err := stringColumn(row.Values, "actor_id")
	if err != nil {
		return turn.Delivery{}, err
	}
	stateStr, err := stringColumn(row.Values, "state")
	if err != nil {
		return turn.Delivery{}, err
	}
	order, err := uintColumn(row.Values, "admission_order")
	if err != nil {
		return turn.Delivery{}, err
	}
	createdAt, err := timeColumn(row.Values, "created_at")
	if err != nil {
		return turn.Delivery{}, err
	}
	var contentHash [32]byte
	if rawHash, ok := row.Values["content_sha256"].([]byte); ok && len(rawHash) == 32 {
		copy(contentHash[:], rawHash)
	}
	var outcomes []api.ThreadTurnOutcome
	if rawOutcomes, ok := row.Values["admission_result"].([]byte); ok && len(rawOutcomes) > 0 {
		_ = json.Unmarshal(rawOutcomes, &outcomes)
	}
	var payload *thread.Frame
	if rawPayload, ok := row.Values["payload"].([]byte); ok && len(rawPayload) > 0 {
		var f thread.Frame
		if json.Unmarshal(rawPayload, &f) == nil {
			payload = &f
		}
	}
	turnIDStr, _ := optionalStringColumn(row.Values, "turn_id")
	lastErr, _ := optionalStringColumn(row.Values, "last_error")
	brokerSeq, _ := uintColumn(row.Values, "broker_seq")
	attempts, _ := intColumn(row.Values, "attempts")
	var deliveredAt *time.Time
	if turn.DeliveryState(stateStr) == turn.DeliveryStateDelivered {
		deliveredAt, _ = optionalTimeColumn(row.Values, "delivered_at")
	}

	return turn.Delivery{
		ID:              idStr,
		Scope:           scope,
		ThreadID:        id.ThreadID(threadIDStr),
		FrameID:         frameID,
		Kind:            turn.DeliveryKind(kindStr),
		TurnID:          turn.TurnID(turnIDStr),
		ActorID:         id.PrincipalID(actorStr),
		ContentSHA256:   contentHash,
		AdmissionOrder:  order,
		AdmissionResult: outcomes,
		Payload:         payload,
		State:           turn.DeliveryState(stateStr),
		BrokerSeq:       brokerSeq,
		Attempts:        attempts,
		LastError:       lastErr,
		CreatedAt:       createdAt,
		DeliveredAt:     deliveredAt,
	}, nil
}

func nullableTimeValue(t *time.Time) any {
	if t == nil || t.IsZero() {
		return nil
	}
	return *t
}

func stringColumn(values map[string]any, name string) (string, error) {
	v, ok := values[name].(string)
	if !ok {
		return "", fault.New(fault.InternalFailure, fmt.Sprintf("column %q is missing or not a string", name))
	}
	return v, nil
}

func optionalStringColumn(values map[string]any, name string) (string, error) {
	raw, exists := values[name]
	if !exists || raw == nil {
		return "", nil
	}
	v, ok := raw.(string)
	if !ok {
		return "", fault.New(fault.InternalFailure, fmt.Sprintf("column %q is not a string", name))
	}
	return strings.TrimSpace(v), nil
}

func uintColumn(values map[string]any, name string) (uint64, error) {
	raw, exists := values[name]
	if !exists || raw == nil {
		return 0, nil
	}
	switch v := raw.(type) {
	case int64:
		if v < 0 {
			return 0, fault.New(fault.InternalFailure, fmt.Sprintf("column %q is negative", name))
		}
		return uint64(v), nil
	case uint64:
		return v, nil
	case int:
		if v < 0 {
			return 0, fault.New(fault.InternalFailure, fmt.Sprintf("column %q is negative", name))
		}
		return uint64(v), nil
	default:
		return 0, fault.New(fault.InternalFailure, fmt.Sprintf("column %q is not an integer", name))
	}
}

func intColumn(values map[string]any, name string) (int, error) {
	u, err := uintColumn(values, name)
	if err != nil {
		return 0, err
	}
	return int(u), nil
}

func timeColumn(values map[string]any, name string) (time.Time, error) {
	v, ok := values[name].(time.Time)
	if !ok {
		return time.Time{}, fault.New(fault.InternalFailure, fmt.Sprintf("column %q is missing or not a timestamp", name))
	}
	return v, nil
}

func optionalTimeColumn(values map[string]any, name string) (*time.Time, error) {
	raw, exists := values[name]
	if !exists || raw == nil {
		return nil, nil
	}
	v, ok := raw.(time.Time)
	if !ok {
		return nil, fault.New(fault.InternalFailure, fmt.Sprintf("column %q is not a timestamp", name))
	}
	return &v, nil
}
