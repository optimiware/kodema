package postgres

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

var _ gateway.AtomicBudgetReservationStore = (*Store)(nil)

// TryReserve opens ONE short-lived scoped transaction, acquires sorted
// transaction-scoped advisory locks across the affected budget scopes
// (budget:exec:..., budget:thread:..., budget:turn:...), reads sibling
// executions, model_usage, and outstanding budget_reservations inside that
// transaction, invokes the pure evaluate callback, inserts the resulting
// budget_reservations row, and commits immediately before returning.
//
// No database transaction is ever held across an upstream provider call. Any
// evaluation rejection leaves no new reservation. Expired calls can still
// settle in that transaction. Database errors fail closed.
func (s *Store) TryReserve(
	ctx context.Context,
	req gateway.AtomicReserveRequest,
	evaluate func(gateway.BudgetUsageSnapshot) (gateway.BudgetReservation, error),
) (gateway.BudgetReservation, error) {
	if err := ctx.Err(); err != nil {
		return gateway.BudgetReservation{}, err
	}
	if err := req.Scope.Validate(); err != nil {
		return gateway.BudgetReservation{}, err
	}
	if !req.Scope.ProjectScoped() {
		return gateway.BudgetReservation{}, faultInvalid("budget reservation requires a project scope")
	}
	if evaluate == nil {
		return gateway.BudgetReservation{}, faultInvalid("budget reservation requires an evaluation callback")
	}

	now := req.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}

	lockKeys := budgetAdvisoryKeys(req)

	tx, err := s.Begin(ctx, req.Scope)
	if err != nil {
		return gateway.BudgetReservation{}, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	for _, key := range lockKeys {
		if _, err := tx.Exec(ctx, store.Statement{SQL: advisoryLockSQL, Args: []any{key}}); err != nil {
			return gateway.BudgetReservation{}, err
		}
	}

	snap, err := readBudgetSnapshotInTx(ctx, tx, req, now)
	if err != nil {
		return gateway.BudgetReservation{}, err
	}

	expired, err := snap.Expire(now)
	if err != nil {
		return gateway.BudgetReservation{}, err
	}
	for _, write := range expired.Writes {
		if err := WriteRow(ctx, tx, req.Scope, write); err != nil {
			return gateway.BudgetReservation{}, err
		}
	}
	res, err := evaluate(snap)
	if err != nil {
		// Expiration reconciles earlier calls independently of this refusal.
		if len(expired.Writes) > 0 {
			if commitErr := tx.Commit(ctx); commitErr != nil {
				return gateway.BudgetReservation{}, commitErr
			}
		}
		return gateway.BudgetReservation{}, err
	}
	if !store.ValidIdentity(res.ID) {
		return gateway.BudgetReservation{}, faultInvalid("budget reservation id is invalid")
	}
	if res.ReservedTokens < 0 || res.ReservedCostMicros < 0 {
		return gateway.BudgetReservation{}, faultInvalid("budget reservation amounts must not be negative")
	}
	res.Scope = req.Scope
	res.State = "active"
	if res.LeaseExpiresAt.IsZero() {
		res.LeaseExpiresAt = now.Add(gateway.DefaultBudgetReservationLease)
	} else {
		res.LeaseExpiresAt = res.LeaseExpiresAt.UTC()
	}

	if err := WriteRow(ctx, tx, req.Scope, store.Write{
		Table:  store.BudgetReservationsTable,
		ID:     res.ID,
		Insert: true,
		Values: map[string]any{
			"thread_id":            nullableBudgetText(string(res.ThreadID)),
			"execution_id":         nullableBudgetText(string(res.ExecutionID)),
			"action_id":            nullableBudgetText(string(res.ActionID)),
			"turn_id":              nullableBudgetText(res.TurnID),
			"reserved_tokens":      res.ReservedTokens,
			"budget_basis":         res.Basis.JSON(),
			"reserved_cost_micros": res.ReservedCostMicros,
			"state":                "active",
			"lease_expires_at":     res.LeaseExpiresAt,
			"created_at":           now,
			"updated_at":           now,
		},
	}); err != nil {
		return gateway.BudgetReservation{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return gateway.BudgetReservation{}, err
	}
	return res, nil
}

// CompleteReservation transitions an active budget reservation to its terminal
// state ("reconciled", "released", or "abandoned").
func (s *Store) CompleteReservation(
	ctx context.Context,
	scope tenancy.Scope,
	reservationID string,
	state string,
	now time.Time,
) error {
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	_, err := s.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  store.BudgetReservationsTable,
			ID:     reservationID,
			Expect: map[string]any{"state": "active"},
			Values: map[string]any{
				"state":      state,
				"updated_at": now,
			},
		}},
	})
	return err
}

// budgetAdvisoryKeys builds and lexicographically sorts the canonical
// transaction-scoped advisory lock keys so concurrent budget reservations
// touching overlapping scopes always acquire locks in one deadlock-free order.
func budgetAdvisoryKeys(req gateway.AtomicReserveRequest) []string {
	keys := make([]string, 0, 3)
	if req.ThreadID != "" {
		keys = append(keys, fmt.Sprintf("budget:thread:%s:%s:%s", req.Scope.TenantID, req.Scope.ProjectID, req.ThreadID))
	}
	if req.ExecutionID != "" {
		keys = append(keys, fmt.Sprintf("budget:exec:%s:%s:%s", req.Scope.TenantID, req.Scope.ProjectID, req.ExecutionID))
	}
	if req.TurnID != "" {
		keys = append(keys, fmt.Sprintf("budget:turn:%s:%s:%s", req.Scope.TenantID, req.Scope.ProjectID, req.TurnID))
	}
	sort.Strings(keys)
	return keys
}

func readBudgetSnapshotInTx(
	ctx context.Context,
	tx store.Transaction,
	req gateway.AtomicReserveRequest,
	now time.Time,
) (gateway.BudgetUsageSnapshot, error) {
	execSet := make(map[id.ExecutionID]struct{})
	if req.ExecutionID != "" {
		execSet[req.ExecutionID] = struct{}{}
	}
	if req.ThreadID != "" && req.IncludeThreadExecutions {
		execRows, err := scanAllInTx(ctx, tx, req.Scope, store.ScanQuery{
			Table:   "executions",
			Equals:  map[string]any{"thread_id": string(req.ThreadID)},
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
		for _, row := range execRows {
			if rawID, ok := row.Values["id"].(string); ok && rawID != "" {
				execSet[id.ExecutionID(rawID)] = struct{}{}
			}
		}
	}

	execIDs := make([]id.ExecutionID, 0, len(execSet))
	for eid := range execSet {
		execIDs = append(execIDs, eid)
	}
	sort.Slice(execIDs, func(i, j int) bool { return execIDs[i] < execIDs[j] })
	// Settlement atomically replaces the active row with usage. Pin active
	// rows before the first usage read so READ COMMITTED cannot see neither.
	if _, err := tx.Exec(ctx, store.Statement{SQL: `SELECT id FROM budget_reservations WHERE tenant_id=$1 AND project_id=$2 AND state='active' AND (thread_id=$3 OR execution_id=$4 OR turn_id=$5) ORDER BY id FOR UPDATE`, Args: []any{string(req.Scope.TenantID), string(req.Scope.ProjectID), string(req.ThreadID), string(req.ExecutionID), req.TurnID}}); err != nil {
		return gateway.BudgetUsageSnapshot{}, err
	}

	seenUsage := make(map[string]struct{})
	var usageRows []gateway.UsageSummaryRow
	collectUsage := func(equals map[string]any) error {
		rows, err := scanAllInTx(ctx, tx, req.Scope, store.ScanQuery{
			Table:   store.ModelUsageTable,
			Equals:  equals,
			OrderBy: []store.Order{{Column: "recorded_at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return err
		}
		for _, row := range rows {
			decoded := decodeBudgetUsageRow(row)
			if decoded.ID != "" {
				if _, dup := seenUsage[decoded.ID]; dup {
					continue
				}
				seenUsage[decoded.ID] = struct{}{}
			}
			usageRows = append(usageRows, decoded)
		}
		return nil
	}

	for _, eid := range execIDs {
		if err := collectUsage(map[string]any{"execution_id": string(eid)}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}
	if req.TurnID != "" {
		if err := collectUsage(map[string]any{"turn_id": req.TurnID}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}
	if req.ThreadID != "" && req.IncludeThreadExecutions {
		if err := collectUsage(map[string]any{"thread_id": string(req.ThreadID)}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}

	seenRes := make(map[string]struct{})
	var activeRes []gateway.BudgetReservation
	collectReservations := func(equals map[string]any) error {
		rows, err := scanAllInTx(ctx, tx, req.Scope, store.ScanQuery{
			Table:   store.BudgetReservationsTable,
			Equals:  equals,
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return err
		}
		for _, row := range rows {
			decoded := decodeBudgetReservationRow(req.Scope, row)
			if decoded.ID != "" {
				if _, dup := seenRes[decoded.ID]; dup {
					continue
				}
				seenRes[decoded.ID] = struct{}{}
			}
			activeRes = append(activeRes, decoded)
		}
		return nil
	}

	if req.ThreadID != "" {
		if err := collectReservations(map[string]any{"state": "active", "thread_id": string(req.ThreadID)}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}
	for _, eid := range execIDs {
		if err := collectReservations(map[string]any{"state": "active", "execution_id": string(eid)}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}
	if req.TurnID != "" {
		if err := collectReservations(map[string]any{"state": "active", "turn_id": req.TurnID}); err != nil {
			return gateway.BudgetUsageSnapshot{}, err
		}
	}

	return gateway.BudgetUsageSnapshot{
		Usage:              usageRows,
		ActiveReservations: activeRes,
	}, nil
}

func scanAllInTx(ctx context.Context, tx store.Transaction, scope tenancy.Scope, query store.ScanQuery) ([]store.Row, error) {
	meta, ok := lookupTable(query.Table)
	if !ok {
		return nil, faultInvalid(fmt.Sprintf("query table %q is not in the frozen schema", query.Table))
	}
	var (
		after string
		out   []store.Row
	)
	for {
		q := query
		q.After = after
		if err := q.Validate(); err != nil {
			return nil, err
		}
		statement, err := buildScanStatement(meta, &scope, q)
		if err != nil {
			return nil, err
		}
		page, err := readScanPage(ctx, tx, meta, &scope, statement, q.Limit)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Rows...)
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	return out, nil
}

func decodeBudgetUsageRow(row store.Row) gateway.UsageSummaryRow {
	rowID, _ := row.Values["id"].(string)
	threadID, _ := row.Values["thread_id"].(string)
	execID, _ := row.Values["execution_id"].(string)
	actionID, _ := row.Values["action_id"].(string)
	turnID, _ := row.Values["turn_id"].(string)
	model, _ := row.Values["model"].(string)
	upstream, _ := row.Values["upstream_model"].(string)
	outcome, _ := row.Values["outcome"].(string)
	usageKnown, _ := row.Values["usage_known"].(bool)
	recordedAt, _ := row.Values["recorded_at"].(time.Time)
	return gateway.UsageSummaryRow{
		Charge:           gateway.DecodeBudgetCharge(row.Values["budget_charge"]),
		ID:               rowID,
		ThreadID:         id.ThreadID(threadID),
		ExecutionID:      id.ExecutionID(execID),
		ActionID:         id.ActionID(actionID),
		TurnID:           turnID,
		Model:            model,
		UpstreamModel:    upstream,
		Outcome:          gateway.UsageOutcome(outcome),
		UsageKnown:       usageKnown,
		PromptTokens:     budgetRowInt64(row.Values["prompt_tokens"]),
		CompletionTokens: budgetRowInt64(row.Values["completion_tokens"]),
		TotalTokens:      budgetRowInt64(row.Values["total_tokens"]),
		RecordedAt:       recordedAt,
	}
}

func decodeBudgetReservationRow(scope tenancy.Scope, row store.Row) gateway.BudgetReservation {
	rowID, _ := row.Values["id"].(string)
	threadID, _ := row.Values["thread_id"].(string)
	execID, _ := row.Values["execution_id"].(string)
	actionID, _ := row.Values["action_id"].(string)
	turnID, _ := row.Values["turn_id"].(string)
	state, _ := row.Values["state"].(string)
	leaseExp, _ := row.Values["lease_expires_at"].(time.Time)
	var basis gateway.BudgetCharge
	if decoded := gateway.DecodeBudgetCharge(row.Values["budget_basis"]); decoded != nil {
		basis = *decoded
	}
	return gateway.BudgetReservation{
		Basis:              basis,
		ID:                 rowID,
		Scope:              scope,
		ThreadID:           id.ThreadID(threadID),
		ExecutionID:        id.ExecutionID(execID),
		ActionID:           id.ActionID(actionID),
		TurnID:             turnID,
		ReservedTokens:     budgetRowInt64(row.Values["reserved_tokens"]),
		ReservedCostMicros: budgetRowInt64(row.Values["reserved_cost_micros"]),
		State:              state,
		LeaseExpiresAt:     leaseExp,
	}
}

func budgetRowInt64(value any) int64 {
	switch typed := value.(type) {
	case int64:
		return typed
	case int32:
		return int64(typed)
	case int:
		return int64(typed)
	default:
		return 0
	}
}

func nullableBudgetText(value string) any {
	if value == "" {
		return nil
	}
	return value
}
