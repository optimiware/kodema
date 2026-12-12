package memory

import (
	"context"
	"sort"
	"time"

	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

var _ gateway.AtomicBudgetReservationStore = (*Store)(nil)

// TryReserve atomically snapshots scoped model_usage and active unexpired
// budget_reservations, invokes the pure evaluate callback, and inserts the
// resulting budget_reservations row under the store's single lock. Any error
// from evaluate or commit (including FailNextCommit) leaves committed state
// unchanged and fails closed.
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

	s.mu.Lock()
	defer s.mu.Unlock()

	now := req.Now.UTC()
	if now.IsZero() {
		now = s.now().UTC()
	}

	snap, err := s.snapshotBudgetLocked(req, now)
	if err != nil {
		return gateway.BudgetReservation{}, err
	}

	expired, err := snap.Expire(now)
	if err != nil {
		return gateway.BudgetReservation{}, err
	}
	if len(expired.Writes) > 0 {
		if _, err := s.executeLocked(req.Scope, expired, false); err != nil {
			return gateway.BudgetReservation{}, err
		}
	}
	res, err := evaluate(snap)
	if err != nil {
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

	unit := store.Unit{
		Writes: []store.Write{{
			Table:  store.BudgetReservationsTable,
			ID:     res.ID,
			Insert: true,
			Values: map[string]any{
				"thread_id":            nullableString(string(res.ThreadID)),
				"execution_id":         nullableString(string(res.ExecutionID)),
				"action_id":            nullableString(string(res.ActionID)),
				"turn_id":              nullableString(res.TurnID),
				"reserved_tokens":      res.ReservedTokens,
				"budget_basis":         res.Basis.JSON(),
				"reserved_cost_micros": res.ReservedCostMicros,
				"state":                "active",
				"lease_expires_at":     res.LeaseExpiresAt,
				"created_at":           now,
				"updated_at":           now,
			},
		}},
	}
	if _, err := s.executeLocked(req.Scope, unit, false); err != nil {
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
		now = s.now().UTC()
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

func (s *Store) snapshotBudgetLocked(req gateway.AtomicReserveRequest, now time.Time) (gateway.BudgetUsageSnapshot, error) {
	execMeta, ok := lookupTable("executions")
	if !ok {
		return gateway.BudgetUsageSnapshot{}, faultInternal("executions table is missing from schema")
	}
	usageMeta, ok := lookupTable(store.ModelUsageTable)
	if !ok {
		return gateway.BudgetUsageSnapshot{}, faultInternal("model_usage table is missing from schema")
	}
	resMeta, ok := lookupTable(store.BudgetReservationsTable)
	if !ok {
		return gateway.BudgetUsageSnapshot{}, faultInternal("budget_reservations table is missing from schema")
	}

	execSet := make(map[id.ExecutionID]bool)
	if req.ExecutionID != "" {
		execSet[req.ExecutionID] = true
	}
	if req.ThreadID != "" && req.IncludeThreadExecutions {
		for rowID, values := range s.state.rows["executions"] {
			if !rowVisible(execMeta, req.Scope, rowID, values, false) {
				continue
			}
			if rawThread, _ := values["thread_id"].(string); id.ThreadID(rawThread) == req.ThreadID {
				execSet[id.ExecutionID(rowID)] = true
			}
		}
	}

	var usageRows []gateway.UsageSummaryRow
	for rowID, values := range s.state.rows[store.ModelUsageTable] {
		if !rowVisible(usageMeta, req.Scope, rowID, values, false) {
			continue
		}
		rawThread, _ := values["thread_id"].(string)
		rawExec, _ := values["execution_id"].(string)
		rawAction, _ := values["action_id"].(string)
		rawTurn, _ := values["turn_id"].(string)

		matches := (req.ThreadID != "" && req.IncludeThreadExecutions && id.ThreadID(rawThread) == req.ThreadID) ||
			(rawExec != "" && execSet[id.ExecutionID(rawExec)]) ||
			(req.TurnID != "" && rawTurn == req.TurnID)
		if !matches {
			continue
		}
		model, _ := values["model"].(string)
		upstream, _ := values["upstream_model"].(string)
		outcome, _ := values["outcome"].(string)
		usageKnown, _ := values["usage_known"].(bool)
		recordedAt, _ := values["recorded_at"].(time.Time)
		prompt, _ := asInt64(values["prompt_tokens"])
		completion, _ := asInt64(values["completion_tokens"])
		total, _ := asInt64(values["total_tokens"])
		usageRows = append(usageRows, gateway.UsageSummaryRow{
			Charge:           gateway.DecodeBudgetCharge(values["budget_charge"]),
			ID:               rowID,
			ThreadID:         id.ThreadID(rawThread),
			ExecutionID:      id.ExecutionID(rawExec),
			ActionID:         id.ActionID(rawAction),
			TurnID:           rawTurn,
			Model:            model,
			UpstreamModel:    upstream,
			Outcome:          gateway.UsageOutcome(outcome),
			UsageKnown:       usageKnown,
			PromptTokens:     prompt,
			CompletionTokens: completion,
			TotalTokens:      total,
			RecordedAt:       recordedAt,
		})
	}
	sort.Slice(usageRows, func(i, j int) bool {
		if !usageRows[i].RecordedAt.Equal(usageRows[j].RecordedAt) {
			return usageRows[i].RecordedAt.Before(usageRows[j].RecordedAt)
		}
		return usageRows[i].ID < usageRows[j].ID
	})

	var activeRes []gateway.BudgetReservation
	for rowID, values := range s.state.rows[store.BudgetReservationsTable] {
		if !rowVisible(resMeta, req.Scope, rowID, values, false) {
			continue
		}
		state, _ := values["state"].(string)
		if state != "active" {
			continue
		}
		leaseExp, _ := values["lease_expires_at"].(time.Time)
		rawThread, _ := values["thread_id"].(string)
		rawExec, _ := values["execution_id"].(string)
		rawAction, _ := values["action_id"].(string)
		rawTurn, _ := values["turn_id"].(string)

		matches := (req.ThreadID != "" && id.ThreadID(rawThread) == req.ThreadID) ||
			(rawExec != "" && execSet[id.ExecutionID(rawExec)]) ||
			(req.TurnID != "" && rawTurn == req.TurnID)
		if !matches {
			continue
		}
		resTokens, _ := asInt64(values["reserved_tokens"])
		resCostMicros, _ := asInt64(values["reserved_cost_micros"])
		activeRes = append(activeRes, gateway.BudgetReservation{
			ID:                 rowID,
			Scope:              req.Scope,
			ThreadID:           id.ThreadID(rawThread),
			ExecutionID:        id.ExecutionID(rawExec),
			ActionID:           id.ActionID(rawAction),
			TurnID:             rawTurn,
			ReservedTokens:     resTokens,
			ReservedCostMicros: resCostMicros,
			State:              "active",
			LeaseExpiresAt:     leaseExp,
		})
		if basis := gateway.DecodeBudgetCharge(values["budget_basis"]); basis != nil {
			activeRes[len(activeRes)-1].Basis = *basis
		}
	}
	sort.Slice(activeRes, func(i, j int) bool {
		return activeRes[i].ID < activeRes[j].ID
	})

	return gateway.BudgetUsageSnapshot{
		Usage:              usageRows,
		ActiveReservations: activeRes,
	}, nil
}
