package gateway

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// BudgetCharge is accounting evidence, distinct from provider-reported counts.
// Store the actual rates, not a mutable lookup key.
type BudgetCharge struct {
	Principal id.PrincipalID `json:"principal"`
	Model     string         `json:"model"`
	Upstream  string         `json:"upstream"`
	Rate      *ModelPricing  `json:"rate,omitempty"`
	Tokens    int64          `json:"tokens"`
	Micros    int64          `json:"micros"`
}

func (c BudgetCharge) JSON() []byte {
	b, _ := json.Marshal(c)
	return b
}

func DecodeBudgetCharge(value any) *BudgetCharge {
	raw, _ := value.([]byte)
	var c BudgetCharge
	if len(raw) == 0 || json.Unmarshal(raw, &c) != nil {
		return nil
	}
	return &c
}

func roundMicros(v float64) int64 {
	if v >= math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(math.Ceil(v))
}

func priceMicros(rate ModelPricing, input, output, other int64) int64 {
	return roundMicros(float64(input)*rate.InputUSDPerMillionTokens + float64(output)*rate.OutputUSDPerMillionTokens + float64(other)*max(rate.InputUSDPerMillionTokens, rate.OutputUSDPerMillionTokens))
}

func (c BudgetCharge) actual(usage api.ChatUsage) BudgetCharge {
	c.Tokens = int64(usage.TotalTokens)
	if c.Rate != nil {
		c.Micros = priceMicros(*c.Rate, int64(usage.PromptTokens), int64(usage.CompletionTokens), 0)
	}
	return c
}

func (c BudgetCharge) uncertain() BudgetCharge {
	c.Tokens = max(c.Tokens, ConservativeUnknownUsageTokens)
	if c.Rate != nil {
		c.Micros = max(c.Micros, priceMicros(*c.Rate, 0, 0, c.Tokens))
	}
	return c
}

// Expire converts abandoned calls on the first subsequent budget inspection.
// The adapters hold their serialization locks while applying these writes
// and evaluating the replacement snapshot. Legacy rows without attribution
// stay chargeable rather than fabricating a provider or a principal.
func (snap *BudgetUsageSnapshot) Expire(now time.Time) (store.Unit, error) {
	var unit store.Unit
	active := make([]BudgetReservation, 0, len(snap.ActiveReservations))
	for _, r := range snap.ActiveReservations {
		c := r.Basis
		if r.LeaseExpiresAt.IsZero() || now.Before(r.LeaseExpiresAt) || c.Principal == "" || c.Model == "" || c.Upstream == "" {
			active = append(active, r)
			continue
		}
		c.Tokens = max(c.Tokens, r.ReservedTokens)
		c.Micros = max(c.Micros, r.ReservedCostMicros)
		c = c.uncertain()
		record := UsageRecord{ID: UsageID(r.ID), Scope: r.Scope, ThreadID: r.ThreadID, ExecutionID: r.ExecutionID, ActionID: r.ActionID, TurnID: r.TurnID, PrincipalID: c.Principal, Model: c.Model, UpstreamModel: c.Upstream, Outcome: UsageUncertain, At: r.LeaseExpiresAt}
		usage, err := record.Unit()
		if err != nil {
			return store.Unit{}, err
		}
		usage.Writes[0].Values["budget_charge"] = c.JSON()
		unit.Writes = append(unit.Writes, store.Write{Table: store.BudgetReservationsTable, ID: r.ID,
			Expect: map[string]any{"state": "active", "lease_expires_at": r.LeaseExpiresAt},
			Values: map[string]any{"state": "abandoned", "updated_at": now}}, usage.Writes[0])
		snap.Usage = append(snap.Usage, UsageSummaryRow{ID: r.ID, ThreadID: r.ThreadID, ExecutionID: r.ExecutionID, ActionID: r.ActionID, TurnID: r.TurnID,
			Outcome: UsageUncertain, RecordedAt: r.LeaseExpiresAt, Model: c.Model, UpstreamModel: c.Upstream, Charge: &c})
	}
	snap.ActiveReservations = active
	return unit, nil
}

// Renew never resurrects a lost lease. The durable hold continues to count
// as an uncertain charge even when renewal or settlement cannot be recorded.
func (h *BudgetHold) Renew(ctx context.Context, executor store.Executor) error {
	if h == nil || h.reservation.ID == "" {
		return nil
	}
	now := h.now()
	_, err := executor.Execute(ctx, h.reservation.Scope, store.Unit{Writes: []store.Write{{
		Table: store.BudgetReservationsTable, ID: h.reservation.ID, Expect: map[string]any{"state": "active"},
		Deadline: &store.DeadlineGuard{Column: "lease_expires_at"},
		Values:   map[string]any{"updated_at": now, "lease_expires_at": now.Add(DefaultBudgetReservationLease)},
	}}})
	return err
}

func (h *BudgetHold) Watch(ctx context.Context, executor store.Executor, cancel context.CancelFunc) func() {
	if h == nil || h.reservation.ID == "" {
		return func() {}
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(DefaultBudgetReservationLease / 3)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-tick.C:
				renew, finish := context.WithTimeout(ctx, DefaultBudgetReservationLease/3)
				err := h.Renew(renew, executor)
				finish()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return func() { close(stop); <-done }
}

// Settle writes exactly one charge under the reservation identity, atomically
// retiring the hold. A failed transaction leaves the full hold outstanding.
func (h *BudgetHold) Settle(ctx context.Context, executor store.Executor, record UsageRecord) error {
	if h == nil || h.reservation.ID == "" {
		unit, err := record.Unit()
		if err != nil {
			return err
		}
		_, err = executor.Execute(ctx, record.Scope, unit)
		return err
	}
	r := h.reservation
	if record.Scope != r.Scope || record.ExecutionID != r.ExecutionID || record.ActionID != r.ActionID || record.TurnID != r.TurnID || record.PrincipalID != r.Basis.Principal {
		return fault.New(fault.Forbidden, "usage attribution does not match reservation")
	}
	record.ID = UsageID(r.ID)
	record.ThreadID = r.ThreadID
	unit, err := record.Unit()
	if err != nil {
		return err
	}
	charge := r.Basis
	if record.UsageKnown {
		charge = charge.actual(record.Usage)
	} else {
		charge = charge.uncertain()
	}
	unit.Writes[0].Values["budget_charge"] = charge.JSON()
	// Older external reservation ports cannot join a store unit. Write usage
	// first and deduplicate by call ID while the separate hold still exists.
	if h.separate {
		if _, err := executor.Execute(ctx, r.Scope, unit); err != nil {
			return err
		}
		h.Reconcile()
		return nil
	}
	unit.Writes = append(unit.Writes, store.Write{Table: store.BudgetReservationsTable, ID: r.ID, Expect: map[string]any{"state": "active"}, Values: map[string]any{"state": "reconciled", "updated_at": record.At}})
	_, err = executor.Execute(ctx, r.Scope, unit)
	if class, _ := fault.ClassOf(err); class == fault.VersionConflict {
		// Expiry or a concurrent completion may have won. Never insert a
		// second usage row; late measured counts replace the uncertain one.
		if existing, readErr := executor.Read(ctx, r.Scope, store.ModelUsageTable, r.ID); readErr == nil && existing.Values["principal_id"] == string(record.PrincipalID) {
			if record.UsageKnown {
				return ReconcileBudgetUsage(ctx, executor, r.Scope, r.ID, record.Usage)
			}
			return nil
		}
	}
	return err
}

// ReconcileBudgetUsage replaces an uncertain charge with late provider counts.
// The call ID identifies the original scope, principal, model and price basis;
// no new usage row or new price lookup is permitted.
func ReconcileBudgetUsage(ctx context.Context, executor store.Executor, scope tenancy.Scope, callID string, usage api.ChatUsage) error {
	if err := usage.Validate(); err != nil {
		return err
	}
	row, err := executor.Read(ctx, scope, store.ModelUsageTable, callID)
	if class, _ := fault.ClassOf(err); class == fault.NotFound {
		// Crash after dispatch but before a trailer/usage record: the hold
		// itself is authoritative until replaced under this same identity.
		res, err := executor.Read(ctx, scope, store.BudgetReservationsTable, callID)
		if err != nil {
			return err
		}
		basis := DecodeBudgetCharge(res.Values["budget_basis"])
		if basis == nil {
			return fault.New(fault.VersionConflict, "missing pinned budget basis")
		}
		text := func(key string) string { s, _ := res.Values[key].(string); return s }
		at, _ := res.Values["lease_expires_at"].(time.Time)
		r := BudgetReservation{ID: callID, Scope: scope, ThreadID: id.ThreadID(text("thread_id")), ExecutionID: id.ExecutionID(text("execution_id")), ActionID: id.ActionID(text("action_id")), TurnID: text("turn_id"), Basis: *basis}
		return (&BudgetHold{reservation: r}).Settle(ctx, executor, UsageRecord{Scope: scope, PrincipalID: basis.Principal, Model: basis.Model, UpstreamModel: basis.Upstream, ExecutionID: r.ExecutionID, ActionID: r.ActionID, TurnID: r.TurnID, Usage: usage, UsageKnown: true, Outcome: UsageSucceeded, At: at})
	}
	if err != nil {
		return err
	}
	basis := DecodeBudgetCharge(row.Values["budget_charge"])
	if basis == nil {
		return fault.New(fault.VersionConflict, "missing pinned budget basis")
	}
	if row.Values["usage_known"] == true {
		if rowInt64(row.Values["prompt_tokens"]) == int64(usage.PromptTokens) && rowInt64(row.Values["completion_tokens"]) == int64(usage.CompletionTokens) {
			return nil
		}
		return fault.New(fault.VersionConflict, "usage already reconciled")
	}
	_, err = executor.Execute(ctx, scope, store.Unit{Writes: []store.Write{{
		Table: store.ModelUsageTable, ID: callID, ExpectVersion: uint64(rowInt64(row.Values["version"])), Expect: map[string]any{"usage_known": false},
		Values: map[string]any{"usage_known": true, "outcome": string(UsageSucceeded), "prompt_tokens": int64(usage.PromptTokens), "completion_tokens": int64(usage.CompletionTokens), "total_tokens": int64(usage.TotalTokens), "budget_charge": basis.actual(usage).JSON()},
	}}})
	return err
}
