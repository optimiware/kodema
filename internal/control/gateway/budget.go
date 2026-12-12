package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// DefaultThreadBudgetWindowDays is the rolling window over which thread
	// token/cost budgets aggregate turns and executions.
	DefaultThreadBudgetWindowDays = 30

	// DefaultBudgetReservationLease bounds how long an in-flight reservation
	// holds budget across replicas before being treated as abandoned.
	DefaultBudgetReservationLease = 5 * time.Minute

	// DefaultReservationTokens is the conservative per-call reservation floor
	// used across replicas when an inbound call does not declare an estimate.
	DefaultReservationTokens int64 = 1024

	// ConservativeUnknownUsageTokens is the conservative token charge applied
	// when a previous call finished with UsageOutcomeUncertain / UsageKnown==false.
	ConservativeUnknownUsageTokens int64 = 4096
)

// BudgetLimits bounds total tokens and/or estimated USD spend for one scope
// (execution, action, or task). Zero values mean no limit on that dimension.
type BudgetLimits struct {
	MaxTokens  int64   `json:"max_tokens,omitempty"`
	MaxCostUSD float64 `json:"max_cost_usd,omitempty"`
}

// Active reports whether at least one positive token or USD limit is set.
func (limits BudgetLimits) Active() bool {
	return limits.MaxTokens > 0 || limits.MaxCostUSD > 0
}

// Validate checks that limits are non-negative, finite, and within sane bounds.
// All-zero limits are valid and represent "unlimited".
func (limits BudgetLimits) Validate() error {
	if limits.MaxTokens < 0 {
		return fault.New(fault.InvalidInput, "budget max_tokens must not be negative")
	}
	if limits.MaxTokens > definition.MaxBudgetTokens {
		return fault.New(fault.InvalidInput, fmt.Sprintf("budget max_tokens %d exceeds maximum %d", limits.MaxTokens, definition.MaxBudgetTokens))
	}
	if math.IsNaN(limits.MaxCostUSD) || math.IsInf(limits.MaxCostUSD, 0) {
		return fault.New(fault.InvalidInput, "budget max_cost_usd must be a finite number")
	}
	if limits.MaxCostUSD < 0 {
		return fault.New(fault.InvalidInput, "budget max_cost_usd must not be negative")
	}
	if limits.MaxCostUSD > definition.MaxBudgetCostUSD {
		return fault.New(fault.InvalidInput, fmt.Sprintf("budget max_cost_usd %.2f exceeds maximum %.2f", limits.MaxCostUSD, definition.MaxBudgetCostUSD))
	}
	return nil
}

// Stricter combines two optional limits, taking the smaller positive limit on
// each dimension.
func (limits BudgetLimits) Stricter(other BudgetLimits) BudgetLimits {
	out := limits
	if other.MaxTokens > 0 && (out.MaxTokens == 0 || other.MaxTokens < out.MaxTokens) {
		out.MaxTokens = other.MaxTokens
	}
	if other.MaxCostUSD > 0 && (out.MaxCostUSD == 0 || other.MaxCostUSD < out.MaxCostUSD) {
		out.MaxCostUSD = other.MaxCostUSD
	}
	return out
}

// ModelPricing specifies USD rates per 1,000,000 input/output tokens for one
// model label (for example "gpt-4o", "anthropic/claude-sonnet-4",
// "anthropic/*", or "*" as a fallback rate).
type ModelPricing struct {
	Model                     string  `json:"model"`
	InputUSDPerMillionTokens  float64 `json:"input_usd_per_million_tokens"`
	OutputUSDPerMillionTokens float64 `json:"output_usd_per_million_tokens"`
}

// Validate checks that the pricing entry names a model and finite non-negative rates.
func (pricing ModelPricing) Validate() error {
	if strings.TrimSpace(pricing.Model) == "" {
		return fault.New(fault.InvalidInput, "model pricing entry has an empty model")
	}
	if math.IsNaN(pricing.InputUSDPerMillionTokens) || math.IsInf(pricing.InputUSDPerMillionTokens, 0) || pricing.InputUSDPerMillionTokens < 0 {
		return fault.New(fault.InvalidInput, fmt.Sprintf("model pricing %q input_usd_per_million_tokens must be finite and non-negative", pricing.Model))
	}
	if math.IsNaN(pricing.OutputUSDPerMillionTokens) || math.IsInf(pricing.OutputUSDPerMillionTokens, 0) || pricing.OutputUSDPerMillionTokens < 0 {
		return fault.New(fault.InvalidInput, fmt.Sprintf("model pricing %q output_usd_per_million_tokens must be finite and non-negative", pricing.Model))
	}
	return nil
}

// BudgetConfig configures default per-execution and per-task LLM limits plus
// optional per-model USD pricing rates used to compute cumulative spend from
// recorded model_usage rows.
type BudgetConfig struct {
	DefaultExecution BudgetLimits   `json:"default_execution,omitempty"`
	DefaultTurn      BudgetLimits   `json:"default_turn,omitempty"`
	DefaultThread    BudgetLimits   `json:"default_thread,omitempty"`
	ThreadWindowDays int            `json:"thread_window_days,omitempty"`
	Pricing          []ModelPricing `json:"pricing,omitempty"`
}

// Validate checks default limits and model pricing declarations.
func (config BudgetConfig) Validate() error {
	if err := config.DefaultExecution.Validate(); err != nil {
		return err
	}
	if err := config.DefaultTurn.Validate(); err != nil {
		return err
	}
	if err := config.DefaultThread.Validate(); err != nil {
		return err
	}
	if config.ThreadWindowDays < 0 || config.ThreadWindowDays > 365 {
		return fault.New(fault.InvalidInput, "budget thread_window_days must be between 0 and 365")
	}
	seen := make(map[string]bool, len(config.Pricing))
	for _, entry := range config.Pricing {
		if err := entry.Validate(); err != nil {
			return err
		}
		key := strings.TrimSpace(entry.Model)
		if seen[key] {
			return fault.New(fault.InvalidInput, fmt.Sprintf("model pricing %q is declared twice", key))
		}
		seen[key] = true
	}
	return nil
}

// ExecutionBudgetContext carries the task association, sibling executions, and
// admitted pipeline/action budgets of one running execution.
type ExecutionBudgetContext struct {
	ExecutionID       id.ExecutionID
	ThreadID          id.ThreadID
	Pipeline          BudgetLimits
	Action            BudgetLimits
	SiblingExecutions []id.ExecutionID
}

// UsageSummaryRow is one persisted model_usage projection used for active
// budget aggregation.
type UsageSummaryRow struct {
	Charge           *BudgetCharge
	ID               string
	ThreadID         id.ThreadID
	ExecutionID      id.ExecutionID
	ActionID         id.ActionID
	TurnID           string
	Model            string
	UpstreamModel    string
	Outcome          UsageOutcome
	UsageKnown       bool
	PromptTokens     int64
	CompletionTokens int64
	TotalTokens      int64
	RecordedAt       time.Time
}

// ThreadAndTurnBudgetReader extends BudgetReader with scoped queries for
// thread-wide usage (across both turns and executions) and per-turn usage.
type ThreadAndTurnBudgetReader interface {
	ReadThreadUsageTotals(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) ([]UsageSummaryRow, error)
	ReadTurnUsageTotals(ctx context.Context, scope tenancy.Scope, turnID string) ([]UsageSummaryRow, error)
}

// BudgetReservation is one persistent cross-replica in-flight budget hold.
type BudgetReservation struct {
	Basis              BudgetCharge
	ID                 string
	Scope              tenancy.Scope
	ThreadID           id.ThreadID
	ExecutionID        id.ExecutionID
	ActionID           id.ActionID
	TurnID             string
	ReservedTokens     int64
	ReservedCostMicros int64
	State              string
	LeaseExpiresAt     time.Time
}

// AtomicReserveRequest scopes a single persistent atomic check-and-reserve
// operation across model_usage and active budget_reservations.
type AtomicReserveRequest struct {
	Scope                   tenancy.Scope
	ThreadID                id.ThreadID
	ExecutionID             id.ExecutionID
	ActionID                id.ActionID
	TurnID                  string
	IncludeThreadExecutions bool
	Now                     time.Time
}

// BudgetUsageSnapshot holds the consistent point-in-time usage and active
// reservations observed inside an atomic reservation transaction.
type BudgetUsageSnapshot struct {
	Usage              []UsageSummaryRow
	ActiveReservations []BudgetReservation
}

// AtomicBudgetReservationStore atomically serializes usage inspection, active
// hold inspection, and new reservation insertion in one short-lived persistent
// transaction that commits before any upstream provider call starts.
type AtomicBudgetReservationStore interface {
	TryReserve(
		ctx context.Context,
		req AtomicReserveRequest,
		evaluate func(snap BudgetUsageSnapshot) (BudgetReservation, error),
	) (BudgetReservation, error)
	CompleteReservation(ctx context.Context, scope tenancy.Scope, id string, state string, now time.Time) error
}

// BudgetReservationStore persists short-lived cross-replica budget reservations
// without holding any SQL transaction open during upstream model calls.
type BudgetReservationStore interface {
	ListActiveReservations(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, executionID id.ExecutionID, turnID string, now time.Time) ([]BudgetReservation, error)
	CreateReservation(ctx context.Context, res BudgetReservation, now time.Time) error
	CompleteReservation(ctx context.Context, scope tenancy.Scope, id string, state string, now time.Time) error
}

// BudgetReader reads admitted execution/action/task budget context, task
// sibling execution IDs, and already-recorded model_usage rows within a
// verified project scope.
type BudgetReader interface {
	ReadExecutionBudget(ctx context.Context, scope tenancy.Scope, executionID id.ExecutionID, actionID id.ActionID) (ExecutionBudgetContext, error)
	ReadThreadExecutions(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) ([]id.ExecutionID, error)
	ReadUsageTotals(ctx context.Context, scope tenancy.Scope, executionIDs []id.ExecutionID) ([]UsageSummaryRow, error)
}

// BudgetExceededEvent is the attributable structured event emitted when an LLM
// call is rejected by active budget enforcement before contacting an upstream
// provider.
type BudgetExceededEvent struct {
	Scope       tenancy.Scope
	PrincipalID id.PrincipalID
	ExecutionID id.ExecutionID
	ActionID    id.ActionID
	ThreadID    id.ThreadID
	TurnID      string
	Model       string
	ScopeKind   string // "action", "execution", "turn", or "thread"
	LimitKind   string // "tokens" or "cost_usd"
	UsedTokens  int64
	MaxTokens   int64
	UsedCostUSD float64
	MaxCostUSD  float64
}

// BudgetEventRecorder persists an attributable budget_exceeded event.
type BudgetEventRecorder interface {
	RecordBudgetExceeded(ctx context.Context, ev BudgetExceededEvent) error
}

// BudgetCheckRequest identifies one inbound execution or turn LLM call to
// check before upstream dispatch.
type BudgetCheckRequest struct {
	EstimatedInputTokens, EstimatedOutputTokens int64
	Scope                                       tenancy.Scope
	PrincipalID                                 id.PrincipalID
	ThreadID                                    id.ThreadID
	ExecutionID                                 id.ExecutionID
	ActionID                                    id.ActionID
	TurnID                                      string
	Model                                       string
	UpstreamModel                               string
	EstimatedTokens                             int64
	EstimatedCostUSD                            float64
}

type scopedPricingKey struct {
	scope tenancy.Scope
	model string
}

type budgetGate struct {
	sem  chan struct{}
	refs int
}

// BudgetHold represents one admitted in-flight budget reservation and optional
// local concurrency gate. Exactly one terminal transition (Reconcile after
// upstream contact + usage persistence, or Release on pre-dispatch abort)
// executes once; further calls are idempotent no-ops.
type BudgetHold struct {
	separate    bool
	unlock      func()
	reservation BudgetReservation
	now         func() time.Time
	once        sync.Once
	finish      func(state string)
}

// EndDispatch releases only a local serialization gate. A durable charge
// remains until a successful atomic Settle or late reconciliation.
func (h *BudgetHold) EndDispatch() {
	if h != nil {
		h.once.Do(func() {
			if h.unlock != nil {
				h.unlock()
			}
		})
	}
}

// Reconcile marks the reservation reconciled after upstream contact completes
// and usage is persisted, and releases any local concurrency gate.
func (h *BudgetHold) Reconcile() {
	if h == nil {
		return
	}
	h.once.Do(func() {
		if h.finish != nil {
			h.finish("reconciled")
		}
	})
}

// Release marks the reservation released when a call aborts before contacting
// any upstream provider, and releases any local concurrency gate.
func (h *BudgetHold) Release() {
	if h == nil {
		return
	}
	h.once.Do(func() {
		if h.finish != nil {
			h.finish("released")
		}
	})
}

// BudgetTracker enforces active LLM token and USD spend budgets across both
// the non-streaming model gateway and the streaming /llm/{provider}/* proxy.
// When an AtomicBudgetReservationStore is attached, usage + active holds +
// reservation insertion are serialized atomically in one short persistent
// transaction that commits before dialing upstream. Without an atomic store,
// concurrent calls on the same replica are serialized through a context-aware
// per-scope gate until usage is persisted.
type BudgetTracker struct {
	config             BudgetConfig
	scopedPricing      map[scopedPricingKey]ModelPricing
	globalPricing      map[string]ModelPricing
	reader             BudgetReader
	events             BudgetEventRecorder
	atomicReservations AtomicBudgetReservationStore
	reservations       BudgetReservationStore
	clock              func() time.Time
	newID              func() (string, error)

	mu    sync.Mutex
	gates map[string]*budgetGate
}

// SetClock sets the authoritative clock used for rolling thread budget windows
// and reservation leases.
func (tracker *BudgetTracker) SetClock(clock func() time.Time) {
	if tracker == nil || clock == nil {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	tracker.clock = clock
}

// SetClockIfUnset sets the clock only if no explicit clock has been configured.
func (tracker *BudgetTracker) SetClockIfUnset(clock func() time.Time) {
	if tracker == nil || clock == nil {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.clock == nil {
		tracker.clock = clock
	}
}

// SetAtomicReservationStore attaches an atomic cross-replica reservation store
// and deterministic clock/ID source to tracker.
func (tracker *BudgetTracker) SetAtomicReservationStore(store AtomicBudgetReservationStore, clock func() time.Time, newID func() (string, error)) {
	if tracker == nil {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	tracker.atomicReservations = store
	tracker.reservations = nil
	if clock != nil {
		tracker.clock = clock
	}
	if newID != nil {
		tracker.newID = newID
	}
}

// SetReservationStore attaches a persistent cross-replica reservation store
// and deterministic clock/ID source to tracker. If store (or the Executor
// inside StoreBudgetReservationStore) also implements
// AtomicBudgetReservationStore, atomic TryReserve is used automatically.
func (tracker *BudgetTracker) SetReservationStore(store BudgetReservationStore, clock func() time.Time, newID func() (string, error)) {
	if tracker == nil {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	tracker.reservations = store
	tracker.atomicReservations = nil
	switch typed := store.(type) {
	case AtomicBudgetReservationStore:
		tracker.atomicReservations = typed
	case StoreBudgetReservationStore:
		if atomicStore, ok := typed.Executor.(AtomicBudgetReservationStore); ok {
			tracker.atomicReservations = atomicStore
		}
	case *StoreBudgetReservationStore:
		if typed != nil {
			if atomicStore, ok := typed.Executor.(AtomicBudgetReservationStore); ok {
				tracker.atomicReservations = atomicStore
			}
		}
	}
	if clock != nil {
		tracker.clock = clock
	}
	if newID != nil {
		tracker.newID = newID
	}
}

func (tracker *BudgetTracker) now() time.Time {
	if tracker != nil {
		tracker.mu.Lock()
		clk := tracker.clock
		tracker.mu.Unlock()
		if clk != nil {
			return clk().UTC()
		}
	}
	return time.Now().UTC()
}

func (tracker *BudgetTracker) threadWindow() time.Duration {
	days := tracker.config.ThreadWindowDays
	if days <= 0 {
		days = DefaultThreadBudgetWindowDays
	}
	return time.Duration(days) * 24 * time.Hour
}

// NewBudgetTracker constructs one validated BudgetTracker. ModelConfig-derived
// pricing is isolated by tenancy.Scope so one tenant/project cannot overwrite
// another's rates, falling back to global config.Pricing exact/wildcard rates.
func NewBudgetTracker(config BudgetConfig, models []ModelConfig, reader BudgetReader, events BudgetEventRecorder) (*BudgetTracker, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	scopedPricing := make(map[scopedPricingKey]ModelPricing, len(models)*2)
	for _, model := range models {
		if model.InputUSDPerMillionTokens > 0 || model.OutputUSDPerMillionTokens > 0 {
			entry := ModelPricing{
				Model:                     model.Model,
				InputUSDPerMillionTokens:  model.InputUSDPerMillionTokens,
				OutputUSDPerMillionTokens: model.OutputUSDPerMillionTokens,
			}
			scopedPricing[scopedPricingKey{scope: model.Scope, model: model.Model}] = entry
			if model.UpstreamModel != "" {
				upKey := scopedPricingKey{scope: model.Scope, model: model.UpstreamModel}
				if _, exists := scopedPricing[upKey]; !exists {
					scopedPricing[upKey] = ModelPricing{
						Model:                     model.UpstreamModel,
						InputUSDPerMillionTokens:  model.InputUSDPerMillionTokens,
						OutputUSDPerMillionTokens: model.OutputUSDPerMillionTokens,
					}
				}
			}
		}
	}
	globalPricing := make(map[string]ModelPricing, len(config.Pricing))
	for _, entry := range config.Pricing {
		globalPricing[strings.TrimSpace(entry.Model)] = entry
	}
	return &BudgetTracker{
		config:        config,
		scopedPricing: scopedPricing,
		globalPricing: globalPricing,
		reader:        reader,
		events:        events,
		gates:         make(map[string]*budgetGate),
	}, nil
}

// CheckAndAcquire evaluates active action, execution, turn, and thread LLM
// budgets before dialing an upstream provider. It delegates to Acquire and
// returns an idempotent release function that reconciles the reservation (and
// releases any local gate) once invoked.
func (tracker *BudgetTracker) CheckAndAcquire(ctx context.Context, req BudgetCheckRequest) (func(), error) {
	noop := func() {}
	hold, err := tracker.Acquire(ctx, req)
	if err != nil {
		return noop, err
	}
	if hold == nil {
		return noop, nil
	}
	return hold.Reconcile, nil
}

// Acquire evaluates active action, execution, turn, and rolling thread LLM
// budgets before dialing an upstream provider and returns a BudgetHold whose
// terminal transition (Reconcile after upstream contact + usage persistence, or
// Release on pre-dispatch abort) runs at most once.
//
// When an AtomicBudgetReservationStore is configured, usage inspection, active
// reservation inspection, limit evaluation, and reservation insertion execute
// in ONE short persistent transaction that commits BEFORE Acquire returns and
// BEFORE dialing any upstream provider. Persistence or ID allocation failures
// fail strictly closed with fault.DependencyUnavailable.
func (tracker *BudgetTracker) Acquire(ctx context.Context, req BudgetCheckRequest) (*BudgetHold, error) {
	if tracker == nil || tracker.reader == nil {
		return nil, nil
	}
	if req.ExecutionID != "" && req.TurnID != "" {
		return nil, fault.New(fault.InvalidInput, "budget check cannot attribute both execution_id and turn_id")
	}
	if req.ExecutionID == "" && req.TurnID == "" {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, deadlineFault()
	}

	var execCtx ExecutionBudgetContext
	if req.ExecutionID != "" {
		var err error
		execCtx, err = tracker.reader.ReadExecutionBudget(ctx, req.Scope, req.ExecutionID, req.ActionID)
		if err != nil {
			if ctx.Err() != nil {
				return nil, deadlineFault()
			}
			if _, ok := fault.ClassOf(err); ok {
				return nil, err
			}
			return nil, fault.Wrap(fault.DependencyUnavailable, "execution budget metadata is unavailable", err)
		}
	}
	threadID := req.ThreadID
	if threadID == "" {
		threadID = execCtx.ThreadID
	}

	actionLimit := BudgetLimits{}
	if req.ExecutionID != "" && req.ActionID != "" {
		actionLimit = execCtx.Action
	}
	execLimit := BudgetLimits{}
	if req.ExecutionID != "" {
		execLimit = tracker.config.DefaultExecution.Stricter(execCtx.Pipeline)
	}
	turnLimit := BudgetLimits{}
	if req.TurnID != "" {
		turnLimit = tracker.config.DefaultTurn
	}
	taskLimit := BudgetLimits{}
	if threadID != "" {
		taskLimit = tracker.config.DefaultThread
	}
	if !actionLimit.Active() && !execLimit.Active() && !turnLimit.Active() && !taskLimit.Active() {
		return nil, nil
	}

	actionCostActive := req.ExecutionID != "" && req.ActionID != "" && actionLimit.MaxCostUSD > 0
	execCostActive := req.ExecutionID != "" && execLimit.MaxCostUSD > 0
	turnCostActive := req.TurnID != "" && turnLimit.MaxCostUSD > 0
	taskCostActive := threadID != "" && taskLimit.MaxCostUSD > 0
	anyCostActive := actionCostActive || execCostActive || turnCostActive || taskCostActive
	if anyCostActive {
		if _, ok := tracker.lookupPricing(req.Scope, req.Model, req.UpstreamModel); !ok {
			return nil, fault.New(fault.UnsupportedCapability,
				fmt.Sprintf("cost budget enforcement cannot price model %q: no matching pricing rate is configured %s", req.Model, missingPricingHint(req.Model)))
		}
	}

	tracker.mu.Lock()
	atomicStore := tracker.atomicReservations
	resStore := tracker.reservations
	newIDFn := tracker.newID
	tracker.mu.Unlock()

	plan := budgetEvalPlan{
		req:              req,
		threadID:         threadID,
		actionLimit:      actionLimit,
		execLimit:        execLimit,
		turnLimit:        turnLimit,
		taskLimit:        taskLimit,
		actionCostActive: actionCostActive,
		execCostActive:   execCostActive,
		turnCostActive:   turnCostActive,
		taskCostActive:   taskCostActive,
		anyCostActive:    anyCostActive,
	}

	if atomicStore != nil {
		if newIDFn == nil {
			return nil, fault.New(fault.DependencyUnavailable, "budget reservation identity source is not configured")
		}
		now := tracker.now()
		atomicReq := AtomicReserveRequest{
			Scope:                   req.Scope,
			ThreadID:                threadID,
			ExecutionID:             req.ExecutionID,
			ActionID:                req.ActionID,
			TurnID:                  req.TurnID,
			IncludeThreadExecutions: threadID != "" && taskLimit.Active(),
			Now:                     now,
		}
		var (
			evalErr       error
			exceededEvent *BudgetExceededEvent
		)
		reserved, tryErr := atomicStore.TryReserve(ctx, atomicReq, func(snap BudgetUsageSnapshot) (BudgetReservation, error) {
			res, ev, err := tracker.evaluateSnapshot(plan, snap, now, newIDFn)
			if err != nil {
				evalErr = err
				exceededEvent = ev
				return BudgetReservation{}, err
			}
			return res, nil
		})
		if exceededEvent != nil {
			tracker.emitExceeded(ctx, *exceededEvent)
		}
		if evalErr != nil {
			return nil, evalErr
		}
		if tryErr != nil {
			if ctx.Err() != nil {
				return nil, deadlineFault()
			}
			return nil, fault.Wrap(fault.DependencyUnavailable, "budget reservation could not be persisted", tryErr)
		}
		if reserved.ID == "" {
			return nil, fault.New(fault.DependencyUnavailable, "budget reservation store returned an empty reservation id")
		}
		reservationID := reserved.ID
		_, shared := atomicStore.(store.Executor)
		return &BudgetHold{
			separate:    !shared,
			reservation: reserved, now: tracker.now,
			finish: func(state string) {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = atomicStore.CompleteReservation(cleanupCtx, req.Scope, reservationID, state, tracker.now())
			},
		}, nil
	}

	var gateKey string
	switch {
	case threadID != "" && taskLimit.Active():
		gateKey = fmt.Sprintf("task:%s/%s/%s", req.Scope.TenantID, req.Scope.ProjectID, threadID)
	case req.TurnID != "":
		gateKey = fmt.Sprintf("turn:%s/%s/%s", req.Scope.TenantID, req.Scope.ProjectID, req.TurnID)
	default:
		gateKey = fmt.Sprintf("exec:%s/%s/%s", req.Scope.TenantID, req.Scope.ProjectID, req.ExecutionID)
	}
	releaseGate, err := tracker.acquireGate(ctx, gateKey)
	if err != nil {
		return nil, err
	}

	if resStore != nil && newIDFn == nil {
		releaseGate()
		return nil, fault.New(fault.DependencyUnavailable, "budget reservation identity source is not configured")
	}

	// Collect all relevant usage rows (execution, sibling executions, turn, and
	// thread-attributed rows) deduplicated so every call is counted exactly once.
	var rows []UsageSummaryRow
	seenRowIDs := make(map[string]struct{})
	appendUnique := func(batch []UsageSummaryRow) {
		for _, r := range batch {
			if r.ID != "" {
				if _, dup := seenRowIDs[r.ID]; dup {
					continue
				}
				seenRowIDs[r.ID] = struct{}{}
			}
			rows = append(rows, r)
		}
	}

	if req.ExecutionID != "" {
		execIDs := []id.ExecutionID{req.ExecutionID}
		if threadID != "" && taskLimit.Active() {
			siblings, err := tracker.reader.ReadThreadExecutions(ctx, req.Scope, threadID)
			if err != nil {
				releaseGate()
				if ctx.Err() != nil {
					return nil, deadlineFault()
				}
				if _, ok := fault.ClassOf(err); ok {
					return nil, err
				}
				return nil, fault.Wrap(fault.DependencyUnavailable, "task sibling executions could not be read for budget enforcement", err)
			}
			if len(siblings) == 0 {
				siblings = execCtx.SiblingExecutions
			}
			execIDs = ensureExecutionIncluded(siblings, req.ExecutionID)
		}
		execRows, err := tracker.reader.ReadUsageTotals(ctx, req.Scope, execIDs)
		if err != nil {
			releaseGate()
			if ctx.Err() != nil {
				return nil, deadlineFault()
			}
			if _, ok := fault.ClassOf(err); ok {
				return nil, err
			}
			return nil, fault.Wrap(fault.DependencyUnavailable, "model usage totals could not be read for budget enforcement", err)
		}
		appendUnique(execRows)
	}

	if extReader, ok := tracker.reader.(ThreadAndTurnBudgetReader); ok {
		if req.TurnID != "" {
			turnRows, err := extReader.ReadTurnUsageTotals(ctx, req.Scope, req.TurnID)
			if err != nil {
				releaseGate()
				return nil, fault.Wrap(fault.DependencyUnavailable, "turn usage totals could not be read for budget enforcement", err)
			}
			appendUnique(turnRows)
		}
		if threadID != "" && taskLimit.Active() {
			threadRows, err := extReader.ReadThreadUsageTotals(ctx, req.Scope, threadID)
			if err != nil {
				releaseGate()
				return nil, fault.Wrap(fault.DependencyUnavailable, "thread usage totals could not be read for budget enforcement", err)
			}
			appendUnique(threadRows)
		}
	}

	now := tracker.now()
	var activeRes []BudgetReservation
	if resStore != nil {
		var resErr error
		activeRes, resErr = resStore.ListActiveReservations(ctx, req.Scope, threadID, req.ExecutionID, req.TurnID, now)
		if resErr != nil {
			releaseGate()
			return nil, fault.Wrap(fault.DependencyUnavailable, "budget reservations could not be read", resErr)
		}
	}

	var idAlloc func() (string, error)
	if resStore != nil {
		idAlloc = newIDFn
	}
	res, exceededEvent, evalErr := tracker.evaluateSnapshot(plan, BudgetUsageSnapshot{
		Usage:              rows,
		ActiveReservations: activeRes,
	}, now, idAlloc)
	if exceededEvent != nil {
		tracker.emitExceeded(ctx, *exceededEvent)
	}
	if evalErr != nil {
		releaseGate()
		return nil, evalErr
	}

	var reservationID string
	if resStore != nil {
		if err := resStore.CreateReservation(ctx, res, now); err != nil {
			releaseGate()
			if ctx.Err() != nil {
				return nil, deadlineFault()
			}
			return nil, fault.Wrap(fault.DependencyUnavailable, "budget reservation could not be persisted", err)
		}
		reservationID = res.ID
	}

	return &BudgetHold{
		reservation: res, now: tracker.now,
		unlock: releaseGate,
		finish: func(state string) {
			if resStore != nil && reservationID != "" {
				cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = resStore.CompleteReservation(cleanupCtx, req.Scope, reservationID, state, tracker.now())
				cancel()
			}
			releaseGate()
		},
	}, nil
}

type budgetEvalPlan struct {
	req              BudgetCheckRequest
	threadID         id.ThreadID
	actionLimit      BudgetLimits
	execLimit        BudgetLimits
	turnLimit        BudgetLimits
	taskLimit        BudgetLimits
	actionCostActive bool
	execCostActive   bool
	turnCostActive   bool
	taskCostActive   bool
	anyCostActive    bool
}

// evaluateSnapshot is a pure budget evaluation over a consistent point-in-time
// usage + active reservation snapshot. It performs NO store I/O so it is safe
// to invoke inside an atomic reservation transaction.
func (tracker *BudgetTracker) evaluateSnapshot(
	plan budgetEvalPlan,
	snap BudgetUsageSnapshot,
	now time.Time,
	newIDFn func() (string, error),
) (BudgetReservation, *BudgetExceededEvent, error) {
	req := plan.req
	threadID := plan.threadID
	threadCutoff := now.Add(-tracker.threadWindow())

	var (
		actionTokens  int64
		actionCostUSD float64
		execTokens    int64
		execCostUSD   float64
		turnTokens    int64
		turnCostUSD   float64
		taskTokens    int64
		taskCostUSD   float64
	)

	seenUsage := make(map[string]struct{}, len(snap.Usage))
	for _, row := range snap.Usage {
		if row.ID != "" {
			if _, dup := seenUsage[row.ID]; dup {
				continue
			}
			seenUsage[row.ID] = struct{}{}
		}
		prompt := clampNonNegative(row.PromptTokens)
		completion := clampNonNegative(row.CompletionTokens)
		tokens := clampNonNegative(row.TotalTokens)
		if tokens == 0 && (prompt > 0 || completion > 0) {
			tokens = saturatingAddInt64(prompt, completion)
		}
		// Conservative unknown-usage accounting: uncertain outcomes without known
		// counts contribute a bounded conservative floor instead of 0 so failed/
		// ambiguous calls cannot silently bypass budgets.
		if !row.UsageKnown && row.Outcome == UsageUncertain && tokens == 0 {
			tokens = ConservativeUnknownUsageTokens
			prompt = ConservativeUnknownUsageTokens
		}

		inExec := req.ExecutionID != "" && row.ExecutionID == req.ExecutionID
		inAction := inExec && req.ActionID != "" && row.ActionID == req.ActionID
		inTurn := req.TurnID != "" && row.TurnID == req.TurnID
		inThreadWindow := threadID != "" && (row.RecordedAt.IsZero() || !row.RecordedAt.Before(threadCutoff))
		rowNeedsPrice := (inAction && plan.actionCostActive) || (inExec && plan.execCostActive) || (inTurn && plan.turnCostActive) || (inThreadWindow && plan.taskCostActive)

		cost, priced := tracker.costUSD(req.Scope, row.Model, row.UpstreamModel, prompt, completion)
		if row.Charge != nil {
			tokens = row.Charge.Tokens
			if row.Charge.Rate != nil {
				cost, priced = float64(row.Charge.Micros)/1e6, true
			}
		}
		if !priced && rowNeedsPrice && (prompt > 0 || completion > 0) {
			return BudgetReservation{}, nil, fault.New(fault.UnsupportedCapability,
				fmt.Sprintf("cost budget enforcement cannot price recorded usage for model %q: no matching pricing rate is configured %s", row.Model, missingPricingHint(row.Model)))
		}

		if inThreadWindow {
			taskTokens = saturatingAddInt64(taskTokens, tokens)
			taskCostUSD = safeAddCostUSD(taskCostUSD, cost)
		}
		if inExec {
			execTokens = saturatingAddInt64(execTokens, tokens)
			execCostUSD = safeAddCostUSD(execCostUSD, cost)
		}
		if inAction {
			actionTokens = saturatingAddInt64(actionTokens, tokens)
			actionCostUSD = safeAddCostUSD(actionCostUSD, cost)
		}
		if inTurn {
			turnTokens = saturatingAddInt64(turnTokens, tokens)
			turnCostUSD = safeAddCostUSD(turnCostUSD, cost)
		}
	}

	seenRes := make(map[string]struct{}, len(snap.ActiveReservations))
	for _, res := range snap.ActiveReservations {
		if res.ID != "" {
			if _, dup := seenRes[res.ID]; dup {
				continue
			}
			seenRes[res.ID] = struct{}{}
		}
		// An expired lease is an uncertain charge, not free capacity. The
		// same call may already have settled between snapshot reads.
		if _, settled := seenUsage[res.ID]; settled && res.ID != "" {
			continue
		}
		resTokens := clampNonNegative(res.ReservedTokens)
		resCost := float64(clampNonNegative(res.ReservedCostMicros)) / 1_000_000.0
		if threadID != "" && (res.ThreadID == threadID || (plan.taskLimit.Active() && res.ThreadID == "" && res.ExecutionID != "")) {
			taskTokens = saturatingAddInt64(taskTokens, resTokens)
			taskCostUSD = safeAddCostUSD(taskCostUSD, resCost)
		}
		if req.ExecutionID != "" && res.ExecutionID == req.ExecutionID {
			execTokens = saturatingAddInt64(execTokens, resTokens)
			execCostUSD = safeAddCostUSD(execCostUSD, resCost)
			if req.ActionID != "" && res.ActionID == req.ActionID {
				actionTokens = saturatingAddInt64(actionTokens, resTokens)
				actionCostUSD = safeAddCostUSD(actionCostUSD, resCost)
			}
		}
		if req.TurnID != "" && res.TurnID == req.TurnID {
			turnTokens = saturatingAddInt64(turnTokens, resTokens)
			turnCostUSD = safeAddCostUSD(turnCostUSD, resCost)
		}
	}

	input, output := clampNonNegative(req.EstimatedInputTokens), clampNonNegative(req.EstimatedOutputTokens)
	classified := saturatingAddInt64(input, output)
	requestedTokens := max(classified, clampNonNegative(req.EstimatedTokens))
	if requestedTokens == 0 {
		requestedTokens = DefaultReservationTokens
	}
	basis := BudgetCharge{Model: req.Model, Upstream: req.UpstreamModel, Principal: req.PrincipalID, Tokens: requestedTokens}
	if rate, ok := tracker.lookupPricing(req.Scope, req.Model, req.UpstreamModel); ok {
		basis.Rate = &rate
		basis.Micros = priceMicros(rate, input, output, requestedTokens-classified)
	}
	basis.Micros = max(basis.Micros, roundMicros(finiteNonNegativeFloat(req.EstimatedCostUSD)*1e6))
	requestedCostUSD := float64(basis.Micros) / 1e6

	checkScope := func(scopeKind string, enabled, costActive bool, usedTokens int64, usedCostUSD float64, limits BudgetLimits) (*BudgetExceededEvent, error) {
		if !enabled {
			return nil, nil
		}
		var limitKind, message string
		switch {
		case limits.MaxTokens > 0 && usedTokens >= limits.MaxTokens:
			limitKind = "tokens"
			message = fmt.Sprintf("%s LLM token budget exceeded (%d/%d tokens used)", scopeKind, usedTokens, limits.MaxTokens)
		case limits.MaxTokens > 0 && requestedTokens > limits.MaxTokens-usedTokens:
			limitKind = "tokens"
			message = fmt.Sprintf("%s LLM token budget exceeded (%d used + %d requested > %d tokens)", scopeKind, usedTokens, requestedTokens, limits.MaxTokens)
		case costActive && costExceeded(usedCostUSD, limits.MaxCostUSD):
			limitKind = "cost_usd"
			message = fmt.Sprintf("%s LLM cost budget exceeded ($%.4f/$%.4f USD used)", scopeKind, finiteNonNegativeFloat(usedCostUSD), limits.MaxCostUSD)
		case costActive && requestedCostUSD > 0 && math.Round(usedCostUSD*1e6)+float64(basis.Micros) > limits.MaxCostUSD*1e6:
			limitKind = "cost_usd"
			message = fmt.Sprintf("%s LLM cost budget exceeded ($%.4f used + $%.4f requested > $%.4f USD)", scopeKind, finiteNonNegativeFloat(usedCostUSD), requestedCostUSD, limits.MaxCostUSD)
		default:
			return nil, nil
		}
		ev := &BudgetExceededEvent{
			Scope:       req.Scope,
			PrincipalID: req.PrincipalID,
			ExecutionID: req.ExecutionID,
			ActionID:    req.ActionID,
			ThreadID:    threadID,
			TurnID:      req.TurnID,
			Model:       req.Model,
			ScopeKind:   scopeKind,
			LimitKind:   limitKind,
			UsedTokens:  usedTokens,
			MaxTokens:   limits.MaxTokens,
			UsedCostUSD: usedCostUSD,
			MaxCostUSD:  limits.MaxCostUSD,
		}
		return ev, fault.New(fault.BudgetExceeded, message)
	}

	if ev, err := checkScope("action", req.ExecutionID != "" && req.ActionID != "", plan.actionCostActive, actionTokens, actionCostUSD, plan.actionLimit); err != nil {
		return BudgetReservation{}, ev, err
	}
	if ev, err := checkScope("execution", req.ExecutionID != "", plan.execCostActive, execTokens, execCostUSD, plan.execLimit); err != nil {
		return BudgetReservation{}, ev, err
	}
	if ev, err := checkScope("turn", req.TurnID != "", plan.turnCostActive, turnTokens, turnCostUSD, plan.turnLimit); err != nil {
		return BudgetReservation{}, ev, err
	}
	if ev, err := checkScope("thread", threadID != "", plan.taskCostActive, taskTokens, taskCostUSD, plan.taskLimit); err != nil {
		return BudgetReservation{}, ev, err
	}

	if newIDFn == nil {
		return BudgetReservation{}, nil, nil
	}
	rid, idErr := newIDFn()
	if idErr != nil {
		return BudgetReservation{}, nil, fault.Wrap(fault.DependencyUnavailable, "budget reservation identity could not be allocated", idErr)
	}
	if rid == "" {
		return BudgetReservation{}, nil, fault.New(fault.DependencyUnavailable, "budget reservation identity source returned an empty id")
	}

	return BudgetReservation{
		Basis:              basis,
		ID:                 rid,
		Scope:              req.Scope,
		ThreadID:           threadID,
		ExecutionID:        req.ExecutionID,
		ActionID:           req.ActionID,
		TurnID:             req.TurnID,
		ReservedTokens:     basis.Tokens,
		ReservedCostMicros: basis.Micros,
		State:              "active",
		LeaseExpiresAt:     now.Add(DefaultBudgetReservationLease),
	}, nil, nil
}

func (tracker *BudgetTracker) acquireGate(ctx context.Context, key string) (func(), error) {
	tracker.mu.Lock()
	gate := tracker.gates[key]
	if gate == nil {
		gate = &budgetGate{sem: make(chan struct{}, 1)}
		tracker.gates[key] = gate
	}
	gate.refs++
	tracker.mu.Unlock()

	select {
	case gate.sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-gate.sem
				tracker.mu.Lock()
				gate.refs--
				if gate.refs == 0 {
					delete(tracker.gates, key)
				}
				tracker.mu.Unlock()
			})
		}, nil
	case <-ctx.Done():
		tracker.mu.Lock()
		gate.refs--
		if gate.refs == 0 {
			delete(tracker.gates, key)
		}
		tracker.mu.Unlock()
		return nil, deadlineFault()
	}
}

func (tracker *BudgetTracker) costUSD(scope tenancy.Scope, model, upstreamModel string, promptTokens, completionTokens int64) (float64, bool) {
	rate, ok := tracker.lookupPricing(scope, model, upstreamModel)
	if !ok {
		return 0, false
	}
	prompt := clampNonNegative(promptTokens)
	completion := clampNonNegative(completionTokens)
	cost := (float64(prompt)*rate.InputUSDPerMillionTokens + float64(completion)*rate.OutputUSDPerMillionTokens) / 1_000_000.0
	if math.IsNaN(cost) || math.IsInf(cost, 0) {
		return math.MaxFloat64, true
	}
	if cost < 0 {
		return 0, true
	}
	return cost, true
}

func (tracker *BudgetTracker) lookupPricing(scope tenancy.Scope, model, upstreamModel string) (ModelPricing, bool) {
	if len(tracker.scopedPricing) > 0 {
		if model != "" {
			if rate, ok := tracker.scopedPricing[scopedPricingKey{scope: scope, model: model}]; ok {
				return rate, true
			}
		}
		if upstreamModel != "" {
			if rate, ok := tracker.scopedPricing[scopedPricingKey{scope: scope, model: upstreamModel}]; ok {
				return rate, true
			}
		}
		if scope.ProjectID != "" {
			tenantScope := tenancy.Scope{TenantID: scope.TenantID}
			if model != "" {
				if rate, ok := tracker.scopedPricing[scopedPricingKey{scope: tenantScope, model: model}]; ok {
					return rate, true
				}
			}
			if upstreamModel != "" {
				if rate, ok := tracker.scopedPricing[scopedPricingKey{scope: tenantScope, model: upstreamModel}]; ok {
					return rate, true
				}
			}
		}
	}
	if len(tracker.globalPricing) == 0 {
		return ModelPricing{}, false
	}
	if model != "" {
		if rate, ok := tracker.globalPricing[model]; ok {
			return rate, true
		}
	}
	if upstreamModel != "" {
		if rate, ok := tracker.globalPricing[upstreamModel]; ok {
			return rate, true
		}
	}
	if provider, _, hasSlash := strings.Cut(model, "/"); hasSlash && provider != "" {
		if rate, ok := tracker.globalPricing[provider+"/*"]; ok {
			return rate, true
		}
	}
	if rate, ok := tracker.globalPricing["*"]; ok {
		return rate, true
	}
	return ModelPricing{}, false
}

func missingPricingHint(model string) string {
	trimmed := strings.TrimSpace(model)
	var example string
	if provider, _, hasSlash := strings.Cut(trimmed, "/"); hasSlash && provider != "" {
		example = provider + "/*"
	} else if trimmed != "" && trimmed != "*" {
		example = trimmed
	}
	if example == "" {
		return `(add a budgets.pricing entry such as "*" in models.json, or remove budget.max_cost_usd)`
	}
	return fmt.Sprintf(`(add a budgets.pricing entry such as %q or "*" in models.json, or remove budget.max_cost_usd)`, example)
}

func clampNonNegative(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func saturatingAddInt64(a, b int64) int64 {
	a = clampNonNegative(a)
	b = clampNonNegative(b)
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func safeAddCostUSD(a, b float64) float64 {
	if math.IsNaN(a) || math.IsNaN(b) || math.IsInf(a, 0) || math.IsInf(b, 0) {
		return math.MaxFloat64
	}
	if a < 0 {
		a = 0
	}
	if b < 0 {
		b = 0
	}
	sum := a + b
	if math.IsNaN(sum) || math.IsInf(sum, 0) {
		return math.MaxFloat64
	}
	return sum
}

func costExceeded(used, maxCost float64) bool {
	if maxCost <= 0 {
		return false
	}
	if math.IsNaN(used) || math.IsInf(used, 0) {
		return true
	}
	return used >= maxCost
}

func finiteNonNegativeFloat(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return math.MaxFloat64
	}
	if v < 0 {
		return 0
	}
	return v
}

func (tracker *BudgetTracker) emitExceeded(ctx context.Context, ev BudgetExceededEvent) {
	if tracker.events == nil {
		return
	}
	_ = tracker.events.RecordBudgetExceeded(context.WithoutCancel(ctx), ev)
}

func ensureExecutionIncluded(siblings []id.ExecutionID, self id.ExecutionID) []id.ExecutionID {
	seen := make(map[id.ExecutionID]bool, len(siblings)+1)
	out := make([]id.ExecutionID, 0, len(siblings)+1)
	for _, candidate := range siblings {
		if candidate == "" || seen[candidate] {
			continue
		}
		seen[candidate] = true
		out = append(out, candidate)
	}
	if !seen[self] {
		out = append(out, self)
	}
	return out
}

// StoreBudgetReader is a minimal BudgetReader backed directly by a store.Scanner
// over model_usage. It enforces configured default execution budgets even when
// no full execution-snapshot reader is wired.
type StoreBudgetReader struct {
	Scanner store.Scanner
}

var _ BudgetReader = (*StoreBudgetReader)(nil)

func (reader *StoreBudgetReader) ReadExecutionBudget(_ context.Context, _ tenancy.Scope, executionID id.ExecutionID, _ id.ActionID) (ExecutionBudgetContext, error) {
	return ExecutionBudgetContext{
		ExecutionID:       executionID,
		SiblingExecutions: []id.ExecutionID{executionID},
	}, nil
}

func (reader *StoreBudgetReader) ReadThreadExecutions(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID) ([]id.ExecutionID, error) {
	if reader == nil || reader.Scanner == nil || !scope.ProjectScoped() || threadID == "" {
		return nil, nil
	}
	return QueryThreadExecutionIDs(ctx, reader.Scanner, scope, threadID)
}

func (reader *StoreBudgetReader) ReadUsageTotals(ctx context.Context, scope tenancy.Scope, executionIDs []id.ExecutionID) ([]UsageSummaryRow, error) {
	if reader == nil || reader.Scanner == nil {
		return nil, nil
	}
	return QueryModelUsageRows(ctx, reader.Scanner, scope, executionIDs)
}

// QueryThreadExecutionIDs reads all execution IDs belonging to threadID within the
// verified project scope.
func QueryThreadExecutionIDs(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, threadID id.ThreadID) ([]id.ExecutionID, error) {
	if scanner == nil || !scope.ProjectScoped() || threadID == "" {
		return nil, nil
	}
	var (
		after string
		out   []id.ExecutionID
	)
	for {
		page, err := scanner.Query(ctx, scope, store.ScanQuery{
			Table:   "executions",
			Equals:  map[string]any{"thread_id": string(threadID)},
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			if rawID, ok := row.Values["id"].(string); ok && rawID != "" {
				out = append(out, id.ExecutionID(rawID))
			}
		}
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	return out, nil
}

// QueryModelUsageRows reads attributed model_usage rows for the given execution
// IDs inside a verified project scope.
func QueryModelUsageRows(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, executionIDs []id.ExecutionID) ([]UsageSummaryRow, error) {
	if scanner == nil || !scope.ProjectScoped() || len(executionIDs) == 0 {
		return nil, nil
	}
	var out []UsageSummaryRow
	for _, executionID := range executionIDs {
		if executionID == "" {
			continue
		}
		var after string
		for {
			page, err := scanner.Query(ctx, scope, store.ScanQuery{
				Table:   UsageTable,
				Equals:  map[string]any{"execution_id": string(executionID)},
				OrderBy: []store.Order{{Column: "recorded_at"}, {Column: "id"}},
				After:   after,
				Limit:   store.MaxQueryLimit,
			})
			if err != nil {
				return nil, err
			}
			for _, row := range page.Rows {
				out = append(out, decodeUsageSummaryRow(row))
			}
			if !page.HasMore {
				break
			}
			after = page.Next
		}
	}
	return out, nil
}

func decodeUsageSummaryRow(row store.Row) UsageSummaryRow {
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
	return UsageSummaryRow{
		Charge:           DecodeBudgetCharge(row.Values["budget_charge"]),
		ID:               rowID,
		ThreadID:         id.ThreadID(threadID),
		ExecutionID:      id.ExecutionID(execID),
		ActionID:         id.ActionID(actionID),
		TurnID:           turnID,
		Model:            model,
		UpstreamModel:    upstream,
		Outcome:          UsageOutcome(outcome),
		UsageKnown:       usageKnown,
		PromptTokens:     rowInt64(row.Values["prompt_tokens"]),
		CompletionTokens: rowInt64(row.Values["completion_tokens"]),
		TotalTokens:      rowInt64(row.Values["total_tokens"]),
		RecordedAt:       recordedAt,
	}
}

// QueryThreadModelUsageRows reads all model_usage rows attributed to threadID
// (both executions and disposable turns) inside the verified project scope.
func QueryThreadModelUsageRows(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, threadID id.ThreadID) ([]UsageSummaryRow, error) {
	if scanner == nil || !scope.ProjectScoped() || threadID == "" {
		return nil, nil
	}
	return queryModelUsageByEquals(ctx, scanner, scope, map[string]any{"thread_id": string(threadID)})
}

// QueryTurnModelUsageRows reads all model_usage rows attributed to turnID
// inside the verified project scope.
func QueryTurnModelUsageRows(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, turnID string) ([]UsageSummaryRow, error) {
	if scanner == nil || !scope.ProjectScoped() || turnID == "" {
		return nil, nil
	}
	return queryModelUsageByEquals(ctx, scanner, scope, map[string]any{"turn_id": turnID})
}

func queryModelUsageByEquals(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, equals map[string]any) ([]UsageSummaryRow, error) {
	var (
		after string
		out   []UsageSummaryRow
	)
	for {
		page, err := scanner.Query(ctx, scope, store.ScanQuery{
			Table:   UsageTable,
			Equals:  equals,
			OrderBy: []store.Order{{Column: "recorded_at"}, {Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			out = append(out, decodeUsageSummaryRow(row))
		}
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	return out, nil
}

// StoreBudgetReservationStore persists cross-replica budget reservations in
// the budget_reservations table via store.Executor and store.Scanner.
type StoreBudgetReservationStore struct {
	Executor store.Executor
	Scanner  store.Scanner
}

func (s StoreBudgetReservationStore) ListActiveReservations(
	ctx context.Context,
	scope tenancy.Scope,
	threadID id.ThreadID,
	executionID id.ExecutionID,
	turnID string,
	now time.Time,
) ([]BudgetReservation, error) {
	if s.Scanner == nil {
		return nil, fault.New(fault.DependencyUnavailable, "budget reservation scanner is not configured")
	}
	if !scope.ProjectScoped() {
		return nil, fault.New(fault.InvalidInput, "budget reservation requires a project scope")
	}
	var out []BudgetReservation
	var after string
	for {
		page, err := s.Scanner.Query(ctx, scope, store.ScanQuery{
			Table:   store.BudgetReservationsTable,
			Equals:  map[string]any{"state": "active"},
			OrderBy: []store.Order{{Column: "created_at"}, {Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			leaseExp, _ := row.Values["lease_expires_at"].(time.Time)
			rid, _ := row.Values["id"].(string)
			rThread, _ := row.Values["thread_id"].(string)
			rExec, _ := row.Values["execution_id"].(string)
			rAction, _ := row.Values["action_id"].(string)
			rTurn, _ := row.Values["turn_id"].(string)
			matches := (threadID != "" && id.ThreadID(rThread) == threadID) ||
				(executionID != "" && id.ExecutionID(rExec) == executionID) ||
				(turnID != "" && rTurn == turnID)
			if !matches {
				continue
			}
			out = append(out, BudgetReservation{
				ID:                 rid,
				Scope:              scope,
				ThreadID:           id.ThreadID(rThread),
				ExecutionID:        id.ExecutionID(rExec),
				ActionID:           id.ActionID(rAction),
				TurnID:             rTurn,
				ReservedTokens:     rowInt64(row.Values["reserved_tokens"]),
				ReservedCostMicros: rowInt64(row.Values["reserved_cost_micros"]),
				State:              "active",
				LeaseExpiresAt:     leaseExp,
			})
		}
		if !page.HasMore {
			break
		}
		after = page.Next
	}
	return out, nil
}

func (s StoreBudgetReservationStore) CreateReservation(ctx context.Context, res BudgetReservation, now time.Time) error {
	if s.Executor == nil {
		return fault.New(fault.DependencyUnavailable, "budget reservation executor is not configured")
	}
	var threadVal, execVal, actionVal, turnVal any
	if res.ThreadID != "" {
		threadVal = string(res.ThreadID)
	}
	if res.ExecutionID != "" {
		execVal = string(res.ExecutionID)
	}
	if res.ActionID != "" {
		actionVal = string(res.ActionID)
	}
	if res.TurnID != "" {
		turnVal = res.TurnID
	}
	_, err := s.Executor.Execute(ctx, res.Scope, store.Unit{
		Writes: []store.Write{{
			Table:  store.BudgetReservationsTable,
			ID:     res.ID,
			Insert: true,
			Values: map[string]any{
				"thread_id":            threadVal,
				"execution_id":         execVal,
				"action_id":            actionVal,
				"turn_id":              turnVal,
				"reserved_tokens":      res.ReservedTokens,
				"budget_basis":         res.Basis.JSON(),
				"reserved_cost_micros": res.ReservedCostMicros,
				"state":                "active",
				"lease_expires_at":     res.LeaseExpiresAt,
				"created_at":           now,
				"updated_at":           now,
			},
		}},
	})
	return err
}

func (s StoreBudgetReservationStore) CompleteReservation(ctx context.Context, scope tenancy.Scope, id string, state string, now time.Time) error {
	if s.Executor == nil {
		return fault.New(fault.DependencyUnavailable, "budget reservation executor is not configured")
	}
	_, err := s.Executor.Execute(ctx, scope, store.Unit{
		Writes: []store.Write{{
			Table:  store.BudgetReservationsTable,
			ID:     id,
			Expect: map[string]any{"state": "active"},
			Values: map[string]any{
				"state":      state,
				"updated_at": now,
			},
		}},
	})
	return err
}

func rowInt64(value any) int64 {
	switch v := value.(type) {
	case int64:
		return clampNonNegative(v)
	case int:
		return clampNonNegative(int64(v))
	case int32:
		return clampNonNegative(int64(v))
	case uint64:
		if v > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(v)
	case uint:
		if uint64(v) > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(v)
	default:
		return 0
	}
}

// StoreBudgetEventRecorder persists an attributable event.TypeModelBudgetExceeded
// envelope in the scoped store and optionally notifies a post-commit hook.
type StoreBudgetEventRecorder struct {
	Executor store.Executor
	Clock    Clock
	NewID    func() (id.EventID, error)
	OnEvent  func(tenancy.Scope)
}

var _ BudgetEventRecorder = (*StoreBudgetEventRecorder)(nil)

func (recorder *StoreBudgetEventRecorder) RecordBudgetExceeded(ctx context.Context, ev BudgetExceededEvent) error {
	if recorder == nil || recorder.Executor == nil || recorder.Clock == nil || recorder.NewID == nil {
		return nil
	}
	eventID, err := recorder.NewID()
	if err != nil || eventID == "" {
		return err
	}
	now := recorder.Clock.Now()
	if now.IsZero() {
		return nil
	}
	usedCost := finiteNonNegativeFloat(ev.UsedCostUSD)
	maxCost := finiteNonNegativeFloat(ev.MaxCostUSD)
	payload, err := json.Marshal(struct {
		ExecutionID string  `json:"execution_id"`
		ActionID    string  `json:"action_id,omitempty"`
		ThreadID    string  `json:"thread_id,omitempty"`
		TurnID      string  `json:"turn_id,omitempty"`
		Model       string  `json:"model,omitempty"`
		ScopeKind   string  `json:"scope_kind"`
		LimitKind   string  `json:"limit_kind"`
		UsedTokens  int64   `json:"used_tokens"`
		MaxTokens   int64   `json:"max_tokens,omitempty"`
		UsedCostUSD float64 `json:"used_cost_usd,omitempty"`
		MaxCostUSD  float64 `json:"max_cost_usd,omitempty"`
	}{
		ExecutionID: string(ev.ExecutionID),
		ActionID:    string(ev.ActionID),
		ThreadID:    string(ev.ThreadID),
		TurnID:      ev.TurnID,
		Model:       ev.Model,
		ScopeKind:   ev.ScopeKind,
		LimitKind:   ev.LimitKind,
		UsedTokens:  clampNonNegative(ev.UsedTokens),
		MaxTokens:   clampNonNegative(ev.MaxTokens),
		UsedCostUSD: usedCost,
		MaxCostUSD:  maxCost,
	})
	if err != nil {
		return err
	}
	subjectID := string(ev.ExecutionID)
	switch {
	case ev.ScopeKind == "thread" && ev.ThreadID != "":
		subjectID = string(ev.ThreadID)
	case ev.ScopeKind == "turn" && ev.TurnID != "":
		subjectID = ev.TurnID
	case subjectID == "" && ev.TurnID != "":
		subjectID = ev.TurnID
	case subjectID == "" && ev.ThreadID != "":
		subjectID = string(ev.ThreadID)
	}
	envelope := event.Envelope{
		ID:        eventID,
		Type:      event.TypeModelBudgetExceeded,
		Source:    event.Source{Kind: event.SourceShell, PrincipalID: ev.PrincipalID},
		At:        now,
		Scope:     ev.Scope,
		SubjectID: subjectID,
		Data:      payload,
	}
	if _, err := recorder.Executor.Execute(ctx, ev.Scope, store.Unit{
		Events: []event.Envelope{envelope},
	}); err != nil {
		return err
	}
	if recorder.OnEvent != nil {
		recorder.OnEvent(ev.Scope)
	}
	return nil
}
