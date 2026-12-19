package turn

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const maxAdmitContentionRetries = 8

// ServiceConfig wires the narrow control-plane ports for turn lifecycle
// coordination.
type ServiceConfig struct {
	Store              Store
	Services           ServiceReader
	Authority          authorize.AuthorityReader
	Clock              Clock
	IDs                IDSource
	Tokens             TokenSource
	LeaseDuration      time.Duration
	TurnDeadline       time.Duration
	MaxAttempts        int
	MaxQueuedPerLane   int
	MaxPendingDelivery int
	OnCommit           func(scope tenancy.Scope, threadID id.ThreadID)
}

// Service owns all pure domain rules for disposable read-only agent turns and
// crash-safe room publication intents.
type Service struct {
	store              Store
	services           ServiceReader
	authority          authorize.AuthorityReader
	clock              Clock
	ids                IDSource
	tokens             TokenSource
	leaseDuration      time.Duration
	turnDeadline       time.Duration
	maxAttempts        int
	maxQueuedPerLane   int
	maxPendingDelivery int
	onCommit           func(scope tenancy.Scope, threadID id.ThreadID)
}

type cryptoTokenSource struct{}

func (cryptoTokenSource) NewClaimToken() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fault.Wrap(fault.InternalFailure, "failed to mint turn claim token", err)
	}
	return ClaimTokenPrefix + hex.EncodeToString(raw[:]), nil
}

// DeriveClaimToken derives a deterministic unguessable claim token from a
// worker-supplied high-entropy claim_nonce (at least 32 bytes/chars) so a
// worker whose claim HTTP response was lost can safely retry turn.claim with
// the same claim_nonce and recover its claim token without Postgres ever
// storing plaintext tokens.
func DeriveClaimToken(scope tenancy.Scope, turnID TurnID, attempt int, claimNonce string) (string, error) {
	trimmed := strings.TrimSpace(claimNonce)
	if len(trimmed) < 32 || len(trimmed) > 256 {
		return "", fault.New(fault.InvalidInput, "claim_nonce must be between 32 and 256 characters")
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "kodema-turn-claim-v1|%s|%s|%s|%d|%s", scope.TenantID, scope.ProjectID, turnID, attempt, trimmed)
	return ClaimTokenPrefix + hex.EncodeToString(h.Sum(nil)), nil
}

// NewService constructs a validated turn Service.
func NewService(cfg ServiceConfig) (*Service, error) {
	switch {
	case cfg.Store == nil:
		return nil, fault.New(fault.InternalFailure, "turn service requires a store")
	case cfg.Services == nil:
		return nil, fault.New(fault.InternalFailure, "turn service requires a service reader")
	case cfg.Authority == nil:
		return nil, fault.New(fault.InternalFailure, "turn service requires an authority reader")
	case cfg.Clock == nil:
		return nil, fault.New(fault.InternalFailure, "turn service requires a clock")
	case cfg.IDs == nil:
		return nil, fault.New(fault.InternalFailure, "turn service requires an id source")
	}
	tokens := cfg.Tokens
	if tokens == nil {
		tokens = cryptoTokenSource{}
	}
	lease := cfg.LeaseDuration
	if lease <= 0 {
		lease = DefaultLeaseDuration
	}
	deadline := cfg.TurnDeadline
	if deadline <= 0 {
		deadline = DefaultTurnDeadline
	}
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = DefaultMaxAttempts
	}
	maxQueued := cfg.MaxQueuedPerLane
	if maxQueued <= 0 {
		maxQueued = MaxQueuedPerLane
	}
	maxPending := cfg.MaxPendingDelivery
	if maxPending <= 0 {
		maxPending = DefaultMaxPendingDeliveries
	}
	return &Service{
		store:              cfg.Store,
		services:           cfg.Services,
		authority:          cfg.Authority,
		clock:              cfg.Clock,
		ids:                cfg.IDs,
		tokens:             tokens,
		leaseDuration:      lease,
		turnDeadline:       deadline,
		maxAttempts:        maxAttempts,
		maxQueuedPerLane:   maxQueued,
		maxPendingDelivery: maxPending,
		onCommit:           cfg.OnCommit,
	}, nil
}

// AdmitFrameCommand carries a validated durable room frame to persist in
// Postgres before JetStream publication, atomically admitting zero or more
// disposable read-only agent turns.
type AdmitFrameCommand struct {
	Actor    identity.Principal
	Scope    tenancy.Scope
	ThreadID id.ThreadID
	Frame    thread.Frame
}

// AdmitFrame atomically commits a durable room frame delivery intent and all
// eligible turns under the thread row lock.
func (s *Service) AdmitFrame(ctx context.Context, cmd AdmitFrameCommand) (AdmitResult, error) {
	if err := validateProjectScope(cmd.Scope); err != nil {
		return AdmitResult{}, err
	}
	if _, err := id.ParseThreadID(string(cmd.ThreadID)); err != nil {
		return AdmitResult{}, fault.Wrap(fault.InvalidInput, "thread id is invalid", err)
	}
	if err := cmd.Actor.Validate(); err != nil {
		return AdmitResult{}, err
	}
	if !cmd.Actor.Enabled || !cmd.Actor.Scope.Contains(cmd.Scope) {
		return AdmitResult{}, fault.New(fault.Forbidden, "frame actor does not have access to this scope")
	}
	if err := cmd.Frame.ValidateForPublish(); err != nil {
		return AdmitResult{}, err
	}

	contentHash := ComputeFrameContentHash(
		cmd.Scope,
		cmd.ThreadID,
		cmd.Actor.ID,
		cmd.Frame.Kind,
		cmd.Frame.Mentions,
		cmd.Frame.Body,
		cmd.Frame.Refs,
		cmd.Frame.Meta,
	)

	// 1. Idempotency replay check BEFORE backlog or queue-space checks.
	if existing, found, err := s.store.GetDeliveryByFrame(ctx, cmd.Scope, cmd.ThreadID, cmd.Frame.ID); err != nil {
		return AdmitResult{}, err
	} else if found {
		return replayDelivery(existing, cmd.Actor.ID, contentHash)
	}

	// 2. Explicit backpressure before admission if delivery backlog is full.
	pendingCount, err := s.store.CountPendingDeliveries(ctx, cmd.Scope)
	if err != nil {
		return AdmitResult{}, err
	}
	if pendingCount >= s.maxPendingDelivery {
		return AdmitResult{}, fault.New(fault.DependencyUnavailable, "thread room delivery backlog capacity exhausted; retry later")
	}

	// 3. Determine whether this durable frame targets any agent services.
	targets := thread.ParseServiceMentions(cmd.Frame.Mentions)
	eligibleForInvoke := cmd.Actor.Kind == identity.KindHuman &&
		(cmd.Frame.Kind == thread.KindChat || cmd.Frame.Kind == thread.KindPrompt) &&
		len(targets) > 0

	var (
		mode    string
		session string
	)
	if eligibleForInvoke {
		mode, err = thread.ParseTurnMode(cmd.Frame.Meta["mode"])
		if err != nil {
			return AdmitResult{}, err
		}
		session, err = thread.ParseTurnSession(cmd.Frame.Meta["session"])
		if err != nil {
			return AdmitResult{}, err
		}
	}

	// 4. Retry short optimistic contention loop on thread.next_admission_seq.
	for attempt := 0; attempt < maxAdmitContentionRetries; attempt++ {
		if existing, found, err := s.store.GetDeliveryByFrame(ctx, cmd.Scope, cmd.ThreadID, cmd.Frame.ID); err != nil {
			return AdmitResult{}, err
		} else if found {
			return replayDelivery(existing, cmd.Actor.ID, contentHash)
		}

		meta, err := s.store.GetThreadMeta(ctx, cmd.Scope, cmd.ThreadID)
		if err != nil {
			return AdmitResult{}, err
		}
		if meta.Scope != cmd.Scope || meta.ID != cmd.ThreadID {
			return AdmitResult{}, fault.New(fault.NotFound, "thread is not present in this scope")
		}
		if meta.State == thread.StateDone || meta.State == thread.StateCancelled || meta.State == thread.State("settled") || meta.SettledAt != nil {
			return AdmitResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("thread %q is settled and its room is read-only", cmd.ThreadID))
		}

		now := s.clock.Now().UTC()
		nextSeq := meta.NextAdmissionSeq + 1
		admissionOrder := nextSeq

		var (
			outcomes  []api.ThreadTurnOutcome
			turns     []Turn
			authority []authorize.AuthorityRead
		)
		serviceVersions := make(map[service.ServiceID]uint64)

		if eligibleForInvoke && meta.State == thread.StateOpen {
			invokeAllowed, invokeAuthority, err := s.checkInvokeAuthority(ctx, cmd.Actor, cmd.Scope)
			if err != nil {
				return AdmitResult{}, err
			}
			authority = append(authority, invokeAuthority...)

			if !invokeAllowed {
				outcomes = make([]api.ThreadTurnOutcome, len(targets))
				for i, target := range targets {
					outcomes[i] = api.ThreadTurnOutcome{
						ServiceID: string(target),
						Status:    api.ThreadTurnStatusDenied,
						Reason:    "caller lacks agent.invoke permission",
					}
				}
			} else {
				pinned, err := submissionPin(meta, cmd.Frame.Meta)
				if err != nil {
					return AdmitResult{}, err
				}
				// Load all current active/queued turns in this thread to evaluate per-lane queue bounds.
				activeTurns, err := s.store.ListTurns(ctx, cmd.Scope, ListFilter{
					ThreadID:   cmd.ThreadID,
					ActiveOnly: true,
					IncludeAll: true,
				})
				if err != nil {
					return AdmitResult{}, err
				}
				queuedByService := make(map[service.ServiceID]int)
				for _, t := range activeTurns {
					if t.State == StateQueued {
						queuedByService[t.ServiceID]++
					}
				}

				// Evaluate services in sorted order for deterministic locking,
				// but emit outcomes in first-seen mention order.
				sortedTargets := append([]service.ServiceID(nil), targets...)
				slices.Sort(sortedTargets)
				outcomeByService := make(map[service.ServiceID]api.ThreadTurnOutcome, len(targets))
				turnByService := make(map[service.ServiceID]Turn, len(targets))

				for _, target := range sortedTargets {
					svc, svcErr := s.services.ReadService(ctx, service.ServiceReadRequest{
						Scope:     cmd.Scope,
						ServiceID: target,
					})
					if svcErr != nil {
						if class, ok := fault.ClassOf(svcErr); ok && class == fault.NotFound {
							outcomeByService[target] = api.ThreadTurnOutcome{
								ServiceID: string(target),
								Status:    api.ThreadTurnStatusUnavailable,
								Reason:    "service is not available for agent invocation",
							}
							continue
						}
						return AdmitResult{}, svcErr
					}
					if svc.Scope != cmd.Scope || !svc.Active() || !svc.HasCapability(service.CapabilityAgent) {
						outcomeByService[target] = api.ThreadTurnOutcome{
							ServiceID: string(target),
							Status:    api.ThreadTurnStatusUnavailable,
							Reason:    "service is disabled or not enabled as an agent harness",
						}
						continue
					}
					if queuedByService[target] >= s.maxQueuedPerLane {
						outcomeByService[target] = api.ThreadTurnOutcome{
							ServiceID: string(target),
							Status:    api.ThreadTurnStatusQueueFull,
							Reason:    fmt.Sprintf("service queue is full (maximum %d queued turns per thread)", s.maxQueuedPerLane),
						}
						continue
					}
					evID, idErr := s.ids.NewEventID()
					if idErr != nil {
						return AdmitResult{}, idErr
					}
					turnID, err := newTurnID(evID, pinned)
					if err != nil {
						return AdmitResult{}, err
					}
					queuedByService[target]++
					serviceVersions[target] = svc.Version
					turnByService[target] = Turn{
						ID:             turnID,
						Scope:          cmd.Scope,
						ThreadID:       cmd.ThreadID,
						ServiceID:      target,
						InvokedBy:      cmd.Actor.ID,
						FrameID:        cmd.Frame.ID,
						Mode:           mode,
						SessionPolicy:  session,
						Prompt:         BoundUTF8(cmd.Frame.Body, MaxPromptBytes),
						PinnedContext:  pinned,
						State:          StateQueued,
						Version:        1,
						Attempt:        0,
						Deadline:       now.Add(s.turnDeadline),
						InputConfirmed: false,
						CreatedAt:      now,
						UpdatedAt:      now,
					}
					outcomeByService[target] = api.ThreadTurnOutcome{
						ServiceID: string(target),
						TurnID:    string(turnID),
						Status:    api.ThreadTurnStatusQueued,
					}
				}

				outcomes = make([]api.ThreadTurnOutcome, 0, len(targets))
				for _, target := range targets {
					outcomes = append(outcomes, outcomeByService[target])
					if t, ok := turnByService[target]; ok {
						nextSeq++
						t.AdmissionSeq = nextSeq
						turns = append(turns, t)
					}
				}
			}
		}

		deliveryEvID, err := s.ids.NewEventID()
		if err != nil {
			return AdmitResult{}, err
		}
		deliveryID := "dlv-" + string(deliveryEvID)
		frameCopy := cmd.Frame.Clone()
		delivery := Delivery{
			ID:              deliveryID,
			Scope:           cmd.Scope,
			ThreadID:        cmd.ThreadID,
			FrameID:         cmd.Frame.ID,
			Kind:            DeliveryKindInput,
			ActorID:         cmd.Actor.ID,
			ContentSHA256:   contentHash,
			AdmissionOrder:  admissionOrder,
			AdmissionResult: outcomes,
			Payload:         &frameCopy,
			State:           DeliveryStatePending,
			CreatedAt:       now,
		}

		var audits []event.Audit
		if len(turns) > 0 {
			auditID, err := s.ids.NewEventID()
			if err != nil {
				return AdmitResult{}, err
			}
			// Never put raw chat text in audit.
			audits = append(audits, event.Audit{
				ID:        auditID,
				Scope:     cmd.Scope,
				Actor:     cmd.Actor.ID,
				Operation: "agent.invoke",
				At:        now,
				Detail:    fmt.Sprintf("thread=%s frame=%s turns=%d", cmd.ThreadID, cmd.Frame.ID, len(turns)),
			})
		}

		unit := AdmitUnit{
			Scope:                  cmd.Scope,
			ThreadID:               cmd.ThreadID,
			ExpectedContentVersion: meta.ContentVersion,
			ExpectedNextSeq:        meta.NextAdmissionSeq,
			ExpectedPin:            meta.PinnedContext,
			ServiceVersions:        serviceVersions,
			NextAdmissionSeq:       nextSeq,
			Delivery:               delivery,
			Turns:                  turns,
			At:                     now,
			Authority:              authority,
			Audit:                  audits,
		}

		if err := s.store.CommitAdmit(ctx, unit); err != nil {
			if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
				// Re-check if another replica committed the exact same frame ID concurrently.
				if existing, found, getErr := s.store.GetDeliveryByFrame(ctx, cmd.Scope, cmd.ThreadID, cmd.Frame.ID); getErr == nil && found {
					return replayDelivery(existing, cmd.Actor.ID, contentHash)
				}
				continue
			}
			return AdmitResult{}, err
		}

		if s.onCommit != nil {
			s.onCommit(cmd.Scope, cmd.ThreadID)
		}
		return AdmitResult{
			FrameID:        cmd.Frame.ID,
			DeliveryID:     deliveryID,
			DeliveryStatus: api.ThreadDeliveryStatusPending,
			Turns:          outcomes,
		}, nil
	}

	return AdmitResult{}, fault.New(fault.VersionConflict, "concurrent thread admission contention exceeded retry limit")
}

func replayDelivery(existing Delivery, actorID id.PrincipalID, contentHash [32]byte) (AdmitResult, error) {
	if existing.ActorID != actorID || existing.ContentSHA256 != contentHash {
		return AdmitResult{}, fault.New(fault.ChangedIdempotencyContent, "frame id is already occupied by a different actor or payload")
	}
	status := api.ThreadDeliveryStatusPending
	if existing.State == DeliveryStateDelivered || (existing.State == DeliveryStatePurged && existing.BrokerSeq > 0) {
		status = api.ThreadDeliveryStatusDelivered
	}
	return AdmitResult{
		FrameID:        existing.FrameID,
		DeliveryID:     existing.ID,
		BrokerSeq:      existing.BrokerSeq,
		DeliveryStatus: status,
		Replayed:       true,
		Turns:          append([]api.ThreadTurnOutcome(nil), existing.AdmissionResult...),
	}, nil
}

func (s *Service) checkInvokeAuthority(
	ctx context.Context,
	actor identity.Principal,
	scope tenancy.Scope,
) (bool, []authorize.AuthorityRead, error) {
	decision, err := authorize.AuthorizeCapability(ctx, actor, authorize.CapabilityAgentInvoke, scope)
	if err != nil {
		return false, nil, err
	}
	if decision != authorize.DecisionAllow {
		return false, nil, nil
	}
	cap, ok := authorize.LookupCapability(authorize.CapabilityAgentInvoke)
	if !ok {
		return false, nil, fault.New(fault.InternalFailure, "agent.invoke capability is not registered")
	}
	reads := []authorize.AuthorityRead{
		{
			Operation:   authorize.OperationName(cap.Name),
			Required:    cap.Requires,
			Check:       authorize.CheckMembership,
			Scope:       scope,
			PrincipalID: actor.ID,
		},
	}
	facts, err := s.authority.Read(ctx, reads)
	if err != nil {
		return false, nil, err
	}
	if err := authorize.Confirm(reads, facts); err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.Forbidden {
			return false, nil, nil
		}
		return false, nil, err
	}
	return true, reads, nil
}

// MarkDelivered atomically records broker acknowledgement for delivery, clears
// staged payload bytes, and unlocks any queued turns created by an input frame.
func (s *Service) MarkDelivered(ctx context.Context, delivery Delivery, brokerSeq uint64) error {
	now := s.clock.Now().UTC()
	var turnIDs []TurnID
	var events []event.Envelope
	if delivery.Kind == DeliveryKindInput {
		for _, outcome := range delivery.AdmissionResult {
			if outcome.Status == api.ThreadTurnStatusQueued && outcome.TurnID != "" {
				tid := TurnID(outcome.TurnID)
				turnIDs = append(turnIDs, tid)
				env, err := s.newTurnEvent(event.TypeTurnQueued, delivery.ActorID, now, delivery.Scope, tid, 1, map[string]any{
					"thread_id":  string(delivery.ThreadID),
					"turn_id":    string(tid),
					"service_id": outcome.ServiceID,
					"frame_id":   delivery.FrameID,
					"broker_seq": brokerSeq,
				})
				if err != nil {
					return err
				}
				events = append(events, env)
			}
		}
	}
	return s.store.CommitMarkDelivered(ctx, MarkDeliveredUnit{
		Scope:      delivery.Scope,
		DeliveryID: delivery.ID,
		ThreadID:   delivery.ThreadID,
		FrameID:    delivery.FrameID,
		Kind:       delivery.Kind,
		BrokerSeq:  brokerSeq,
		At:         now,
		TurnIDs:    turnIDs,
		Events:     events,
	})
}

// Read returns one turn in project scope without ever exposing its claim hash.
func (s *Service) Read(ctx context.Context, scope tenancy.Scope, turnID TurnID) (Turn, error) {
	if err := validateProjectScope(scope); err != nil {
		return Turn{}, err
	}
	if _, err := ParseTurnID(string(turnID)); err != nil {
		return Turn{}, err
	}
	t, err := s.store.GetTurn(ctx, scope, turnID)
	if err != nil {
		return Turn{}, err
	}
	t.ClaimTokenHash = nil
	return t, nil
}

// ListForThread returns a bounded list of active/queued (or recent + active)
// turns for one thread in ascending admission order without exposing claim
// hashes. When activeOnly is false and more than limit turns exist, all active
// turns are retained alongside the most recent terminal turns so long-lived
// threads never hide active or recent runs behind older history.
func (s *Service) ListForThread(ctx context.Context, scope tenancy.Scope, threadID id.ThreadID, activeOnly bool, limit int) ([]Turn, error) {
	if err := validateProjectScope(scope); err != nil {
		return nil, err
	}
	if _, err := id.ParseThreadID(string(threadID)); err != nil {
		return nil, fault.Wrap(fault.InvalidInput, "thread id is invalid", err)
	}
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	if activeOnly {
		turns, err := s.store.ListTurns(ctx, scope, ListFilter{
			ThreadID:   threadID,
			ActiveOnly: true,
			Limit:      limit,
		})
		if err != nil {
			return nil, err
		}
		for i := range turns {
			turns[i].ClaimTokenHash = nil
		}
		return turns, nil
	}
	allTurns, err := s.store.ListTurns(ctx, scope, ListFilter{
		ThreadID:   threadID,
		IncludeAll: true,
	})
	if err != nil {
		return nil, err
	}
	var turns []Turn
	if len(allTurns) <= limit {
		turns = allTurns
	} else {
		var active []Turn
		var terminal []Turn
		for _, tr := range allTurns {
			if tr.State.Terminal() {
				terminal = append(terminal, tr)
			} else {
				active = append(active, tr)
			}
		}
		if len(active) >= limit {
			turns = active[len(active)-limit:]
		} else {
			keepTerm := limit - len(active)
			if len(terminal) > keepTerm {
				terminal = terminal[len(terminal)-keepTerm:]
			}
			turns = make([]Turn, 0, len(active)+len(terminal))
			turns = append(turns, active...)
			turns = append(turns, terminal...)
			slices.SortFunc(turns, compareTurnsByAdmissionOrder)
		}
	}
	for i := range turns {
		turns[i].ClaimTokenHash = nil
	}
	return turns, nil
}

// compareTurnsByAdmissionOrder orders turns in ascending (AdmissionSeq, ID) FIFO order.
func compareTurnsByAdmissionOrder(a, b Turn) int {
	if a.AdmissionSeq != b.AdmissionSeq {
		if a.AdmissionSeq < b.AdmissionSeq {
			return -1
		}
		return 1
	}
	return strings.Compare(string(a.ID), string(b.ID))
}

// ListClaimableForService returns the FIFO head (or reclaimable expired-lease
// head) turns currently claimable by serviceID across the project. A queued
// follower is NEVER offered while an earlier head in the same (thread, service)
// lane is running or awaiting reclaim.
func (s *Service) ListClaimableForService(ctx context.Context, scope tenancy.Scope, serviceID service.ServiceID, limit int) ([]ClaimableTurn, error) {
	if err := validateProjectScope(scope); err != nil {
		return nil, err
	}
	if _, err := service.ParseServiceID(string(serviceID)); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = 50
	}
	now := s.clock.Now().UTC()
	active, err := s.store.ListTurns(ctx, scope, ListFilter{
		ServiceID:  serviceID,
		ActiveOnly: true,
		IncludeAll: true,
	})
	if err != nil {
		return nil, err
	}
	return SelectClaimableLanes(active, now, s.maxAttempts, limit, func(tid id.ThreadID, sid service.ServiceID) (bool, error) {
		return s.store.HasPendingReplyDelivery(ctx, scope, tid, sid)
	})
}

// SelectClaimableLanes applies the per-(thread, service) FIFO lane claimability
// rule across active turns, ignoring terminal rows and scrubbing ClaimTokenHash.
// When limit > 0, selection stops after limit turns; limit <= 0 returns all.
func SelectClaimableLanes(
	active []Turn,
	now time.Time,
	maxAttempts int,
	limit int,
	hasPendingReply func(id.ThreadID, service.ServiceID) (bool, error),
) ([]ClaimableTurn, error) {
	type laneKey struct {
		threadID  id.ThreadID
		serviceID service.ServiceID
	}
	// Group by (thread_id, service_id), preserving first-seen lane order.
	byLane := make(map[laneKey][]Turn)
	var laneOrder []laneKey
	for _, t := range active {
		if t.State.Terminal() {
			continue
		}
		key := laneKey{threadID: t.ThreadID, serviceID: t.ServiceID}
		if _, seen := byLane[key]; !seen {
			laneOrder = append(laneOrder, key)
		}
		byLane[key] = append(byLane[key], t)
	}

	var claimable []ClaimableTurn
	for _, key := range laneOrder {
		lane := byLane[key]
		slices.SortFunc(lane, compareTurnsByAdmissionOrder)
		// Check if any turn in this lane is currently running.
		var running *Turn
		for i := range lane {
			if lane[i].State == StateRunning {
				running = &lane[i]
				break
			}
		}
		if running != nil {
			if running.LeaseExpiresAt != nil && !now.Before(*running.LeaseExpiresAt) &&
				now.Before(running.Deadline) && running.Attempt < maxAttempts {
				c := *running
				c.ClaimTokenHash = nil
				claimable = append(claimable, ClaimableTurn{Turn: c, Reclaim: true})
				if limit > 0 && len(claimable) >= limit {
					break
				}
			}
			continue
		}
		// No running turn: only the FIFO head (lowest admission_seq) may be claimed,
		// and only once its input frame is confirmed in the room, no preceding
		// completed turn's reply delivery is still pending in this lane, and its
		// deadline has not elapsed.
		head := lane[0]
		if head.State == StateQueued && head.InputConfirmed && now.Before(head.Deadline) {
			if hasPendingReply != nil {
				pendingReply, err := hasPendingReply(head.ThreadID, head.ServiceID)
				if err != nil {
					return nil, err
				}
				if pendingReply {
					continue
				}
			}
			head.ClaimTokenHash = nil
			claimable = append(claimable, ClaimableTurn{Turn: head, Reclaim: false})
			if limit > 0 && len(claimable) >= limit {
				break
			}
		}
	}
	return claimable, nil
}

// ClaimCommand asks to claim or reclaim one turn as its assigned service.
type ClaimCommand struct {
	Actor         identity.Principal
	Scope         tenancy.Scope
	TurnID        TurnID
	ClaimNonce    string // optional >=32-char worker nonce for lost-response claim retry safety
	PinnedContext *PinnedContext
}

// Claim atomically claims a confirmed FIFO head or reclaims an expired lease.
func (s *Service) Claim(ctx context.Context, cmd ClaimCommand) (ClaimResult, error) {
	if err := validateProjectScope(cmd.Scope); err != nil {
		return ClaimResult{}, err
	}
	if cmd.Actor.Kind != identity.KindService || !cmd.Actor.Enabled || cmd.Actor.Scope != cmd.Scope {
		return ClaimResult{}, fault.New(fault.Forbidden, "only an enabled assigned service may claim a turn")
	}
	if _, err := ParseTurnID(string(cmd.TurnID)); err != nil {
		return ClaimResult{}, err
	}
	svc, err := s.services.ReadService(ctx, service.ServiceReadRequest{
		Scope:     cmd.Scope,
		ServiceID: service.ServiceID(cmd.Actor.ID),
	})
	if err != nil {
		return ClaimResult{}, err
	}
	if svc.Scope != cmd.Scope || !svc.Active() || !svc.HasCapability(service.CapabilityAgent) {
		return ClaimResult{}, fault.New(fault.Forbidden, "service is disabled or lacks agent capability")
	}

	current, err := s.store.GetTurn(ctx, cmd.Scope, cmd.TurnID)
	if err != nil {
		return ClaimResult{}, err
	}
	if current.ServiceID != service.ServiceID(cmd.Actor.ID) {
		return ClaimResult{}, fault.New(fault.Forbidden, "turn is assigned to a different service")
	}
	// Check before returning even a lost-response retry. A coding pin is
	// complete at submission, including the absence of a first publication.
	if cmd.PinnedContext != nil && current.PinnedContext.BaseCommit != "" {
		return ClaimResult{}, fault.New(fault.InvalidInput, "a coding turn cannot accept a claim pin")
	}
	now := s.clock.Now().UTC()
	if !now.Before(current.Deadline) {
		if !current.State.Terminal() {
			_ = s.expireTurn(ctx, current, "deadline_expired", "turn exceeded hard deadline", now)
		}
		return ClaimResult{}, fault.New(fault.DeadlineExpired, "turn deadline has expired")
	}

	// Safe lost-response retry: if the turn is already running with an active
	// lease and the same worker presents the exact claim_nonce that produced the
	// stored claim_token_hash for this attempt, reconstruct and return it
	// without incrementing attempt or fencing the worker.
	if current.State == StateRunning && strings.TrimSpace(cmd.ClaimNonce) != "" &&
		current.LeaseExpiresAt != nil && now.Before(*current.LeaseExpiresAt) {
		derived, derr := DeriveClaimToken(cmd.Scope, current.ID, current.Attempt, cmd.ClaimNonce)
		if derr == nil && VerifyClaimToken(derived, current.ClaimTokenHash) {
			current.ClaimTokenHash = nil
			return ClaimResult{Turn: current, ClaimToken: derived}, nil
		}
	}

	switch current.State {
	case StateQueued:
		if !current.InputConfirmed {
			return ClaimResult{}, fault.New(fault.VersionConflict, "turn input frame is not yet confirmed in room")
		}
		// Verify FIFO head and no running sibling in the same (thread, service) lane.
		lane, err := s.store.ListTurns(ctx, cmd.Scope, ListFilter{
			ThreadID:   current.ThreadID,
			ServiceID:  current.ServiceID,
			ActiveOnly: true,
			IncludeAll: true,
		})
		if err != nil {
			return ClaimResult{}, err
		}
		for _, sibling := range lane {
			if sibling.ID == current.ID {
				continue
			}
			if sibling.State == StateRunning {
				return ClaimResult{}, fault.New(fault.VersionConflict, "another turn is already running in this thread/service lane")
			}
			if sibling.State == StateQueued && sibling.AdmissionSeq < current.AdmissionSeq {
				return ClaimResult{}, fault.New(fault.VersionConflict, "earlier queued turn must be claimed first (FIFO)")
			}
		}
		// Check AFTER active sibling verification so CommitComplete (which
		// atomically marks the preceding turn done and inserts its pending reply
		// delivery in one transaction) cannot race past this gate.
		pendingReply, err := s.store.HasPendingReplyDelivery(ctx, cmd.Scope, current.ThreadID, current.ServiceID)
		if err != nil {
			return ClaimResult{}, err
		}
		if pendingReply {
			return ClaimResult{}, fault.New(fault.VersionConflict, "preceding turn reply delivery is still pending")
		}
	case StateRunning:
		if current.LeaseExpiresAt == nil || now.Before(*current.LeaseExpiresAt) {
			return ClaimResult{}, fault.New(fault.VersionConflict, "turn is currently claimed with an active lease")
		}
		if current.Attempt >= s.maxAttempts {
			// Exceeded max attempts: expire terminally.
			_ = s.expireTurn(ctx, current, "max_attempts_exceeded", "turn exceeded maximum claim attempts", now)
			return ClaimResult{}, fault.New(fault.VersionConflict, "turn exceeded maximum claim attempts and expired")
		}
	default:
		return ClaimResult{}, fault.New(fault.VersionConflict, fmt.Sprintf("turn is in terminal state %q", current.State))
	}

	nextAttempt := current.Attempt + 1
	var claimToken string
	if strings.TrimSpace(cmd.ClaimNonce) != "" {
		claimToken, err = DeriveClaimToken(cmd.Scope, current.ID, nextAttempt, cmd.ClaimNonce)
	} else {
		claimToken, err = s.tokens.NewClaimToken()
	}
	if err != nil {
		return ClaimResult{}, err
	}
	claimHash := HashClaimToken(claimToken)
	leaseUntil := now.Add(s.leaseDuration)
	if leaseUntil.After(current.Deadline) {
		leaseUntil = current.Deadline
	}

	// Only a legacy turn can supplement missing values on its first claim.
	var pinnedToSave *PinnedContext
	if current.Attempt == 0 && cmd.PinnedContext != nil {
		merged := current.PinnedContext
		if merged.RepositoryResourceID == "" {
			merged.RepositoryResourceID = cmd.PinnedContext.RepositoryResourceID
		}
		if merged.Repository == "" {
			merged.Repository = cmd.PinnedContext.Repository
		}
		if merged.WorkRef == "" {
			merged.WorkRef = cmd.PinnedContext.WorkRef
		}
		if merged.WorkCommit == "" {
			merged.WorkCommit = cmd.PinnedContext.WorkCommit
		}
		// A legacy pointer may supplement the observed revision, never
		// advance the comparison to a plan selected after submission.
		if merged.PlanRef == "" && cmd.PinnedContext.PlanRevision == merged.PlanRevision {
			merged.PlanRef = cmd.PinnedContext.PlanRef
		}
		pinnedToSave = &merged
	}

	env, err := s.newTurnEvent(event.TypeTurnClaimed, cmd.Actor.ID, now, cmd.Scope, current.ID, current.Version+1, map[string]any{
		"thread_id":  string(current.ThreadID),
		"turn_id":    string(current.ID),
		"service_id": string(current.ServiceID),
		"attempt":    nextAttempt,
	})
	if err != nil {
		return ClaimResult{}, err
	}

	if err := s.store.CommitClaim(ctx, ClaimUnit{
		Scope:           cmd.Scope,
		ThreadID:        current.ThreadID,
		ServiceID:       current.ServiceID,
		ServiceVersion:  svc.Version,
		TurnID:          current.ID,
		ExpectedVersion: current.Version,
		ExpectedState:   current.State,
		ExpectedPin:     current.PinnedContext,
		ExpectedAttempt: current.Attempt,
		ExpectedLease:   current.LeaseExpiresAt,
		NextAttempt:     nextAttempt,
		ClaimTokenHash:  claimHash,
		ClaimedAt:       now,
		LeaseExpiresAt:  leaseUntil,
		PinnedContext:   pinnedToSave,
		At:              now,
		Events:          []event.Envelope{env},
	}); err != nil {
		return ClaimResult{}, err
	}

	updated, err := s.store.GetTurn(ctx, cmd.Scope, current.ID)
	if err != nil {
		return ClaimResult{}, err
	}
	updated.ClaimTokenHash = nil
	return ClaimResult{Turn: updated, ClaimToken: claimToken}, nil
}

// HeartbeatCommand renews a running turn's lease without bumping its version.
type HeartbeatCommand struct {
	Actor      identity.Principal
	Scope      tenancy.Scope
	TurnID     TurnID
	Attempt    int
	ClaimToken string
}

// Heartbeat validates the active claim fence and extends lease_expires_at.
func (s *Service) Heartbeat(ctx context.Context, cmd HeartbeatCommand) (Turn, error) {
	current, proof, now, err := s.verifyRunningClaim(ctx, cmd.Actor, cmd.Scope, cmd.TurnID, cmd.Attempt, cmd.ClaimToken)
	if err != nil {
		return Turn{}, err
	}
	nextLease := now.Add(s.leaseDuration)
	if nextLease.After(current.Deadline) {
		nextLease = current.Deadline
	}
	nextLease = nextLease.Truncate(time.Microsecond)
	if err := s.store.CommitHeartbeat(ctx, HeartbeatUnit{
		Scope:              cmd.Scope,
		TurnID:             current.ID,
		ServiceVersion:     proof.serviceVersion,
		ExpectedAttempt:    current.Attempt,
		ExpectedClaimHash:  proof.hash,
		NextLeaseExpiresAt: nextLease,
		At:                 now,
	}); err != nil {
		return Turn{}, err
	}
	current.LeaseExpiresAt = &nextLease
	current.UpdatedAt = now
	current.ClaimTokenHash = nil
	return current, nil
}

// CompleteCommand submits the bounded final reply for an active turn.
type CompleteCommand struct {
	Actor                identity.Principal
	Scope                tenancy.Scope
	TurnID               TurnID
	Attempt              int
	ClaimToken           string
	Body                 string
	Refs                 []string
	ToolSummaries        []api.ThreadToolSummary
	PlanRef              string
	ExpectedPlanRevision *uint64
	SessionID            string
	DurationMS           int64
	ToolCount            int
	CommandCount         int
}

// Complete atomically marks the turn done and stages its immutable reply
// delivery intent. Only the server materializes the final reply frame.
func (s *Service) Complete(ctx context.Context, cmd CompleteCommand) (Turn, error) {
	current, proof, now, err := s.verifyRunningClaim(ctx, cmd.Actor, cmd.Scope, cmd.TurnID, cmd.Attempt, cmd.ClaimToken)
	if err != nil {
		return Turn{}, err
	}
	if len(cmd.Body) > api.ThreadMaxBodyBytes {
		return Turn{}, fault.New(fault.InvalidInput, "turn reply body exceeds maximum length")
	}
	if err := ValidateToolSummaries(cmd.ToolSummaries); err != nil {
		return Turn{}, err
	}
	if cmd.ExpectedPlanRevision != nil {
		key, _, ok := api.ParseKVRef(cmd.PlanRef)
		if !ok || strings.TrimSpace(cmd.PlanRef) != cmd.PlanRef || *cmd.ExpectedPlanRevision >= api.MaxSafeRevision {
			return Turn{}, fault.New(fault.InvalidInput, "invalid plan selection")
		}
		cmd.PlanRef = key
	}

	replyFrameID := ReplyFrameIDFor(current.ID)
	meta := map[string]string{
		"turn_id":           string(current.ID),
		"turn_attempt":      fmt.Sprintf("%d", current.Attempt),
		"reply_to_frame_id": current.FrameID,
		"mode":              current.Mode,
	}
	if cmd.DurationMS > 0 {
		meta["duration_ms"] = fmt.Sprintf("%d", cmd.DurationMS)
	}
	if cmd.ToolCount > 0 {
		meta["tool_count"] = fmt.Sprintf("%d", cmd.ToolCount)
	}
	if cmd.PlanRef != "" {
		meta["plan_ref"] = cmd.PlanRef
	}

	replyFrame := thread.Frame{
		ID:            replyFrameID,
		TS:            now,
		Kind:          thread.KindAgent,
		Author:        "service/" + string(current.ServiceID),
		Body:          cmd.Body,
		Refs:          append([]string(nil), cmd.Refs...),
		Meta:          meta,
		ToolSummaries: append([]api.ThreadToolSummary(nil), cmd.ToolSummaries...),
	}
	if err := replyFrame.ValidateForPublish(); err != nil {
		return Turn{}, err
	}

	deliveryEvID, err := s.ids.NewEventID()
	if err != nil {
		return Turn{}, err
	}
	threadMeta, err := s.store.GetThreadMeta(ctx, cmd.Scope, current.ThreadID)
	if err != nil {
		return Turn{}, err
	}

	contentHash := ComputeFrameContentHash(
		cmd.Scope,
		current.ThreadID,
		id.PrincipalID(current.ServiceID),
		replyFrame.Kind,
		replyFrame.Mentions,
		replyFrame.Body,
		replyFrame.Refs,
		replyFrame.Meta,
	)

	delivery := Delivery{
		ID:             "dlv-" + string(deliveryEvID),
		Scope:          cmd.Scope,
		ThreadID:       current.ThreadID,
		FrameID:        replyFrameID,
		Kind:           DeliveryKindReply,
		TurnID:         current.ID,
		ActorID:        id.PrincipalID(current.ServiceID),
		ContentSHA256:  contentHash,
		AdmissionOrder: threadMeta.NextAdmissionSeq + 1,
		Payload:        &replyFrame,
		State:          DeliveryStatePending,
		CreatedAt:      now,
	}

	result := Result{
		ReplyFrameID:  replyFrameID,
		PlanRef:       cmd.PlanRef,
		SessionID:     cmd.SessionID,
		DurationMS:    cmd.DurationMS,
		ToolCount:     cmd.ToolCount,
		CommandCount:  cmd.CommandCount,
		ToolSummaries: append([]api.ThreadToolSummary(nil), cmd.ToolSummaries...),
	}

	auditID, err := s.ids.NewEventID()
	if err != nil {
		return Turn{}, err
	}
	env, err := s.newTurnEvent(event.TypeTurnCompleted, cmd.Actor.ID, now, cmd.Scope, current.ID, current.Version+1, map[string]any{
		"thread_id":      string(current.ThreadID),
		"turn_id":        string(current.ID),
		"service_id":     string(current.ServiceID),
		"reply_frame_id": replyFrameID,
		"attempt":        current.Attempt,
	})
	if err != nil {
		return Turn{}, err
	}

	if err := s.store.CommitComplete(ctx, CompleteUnit{
		Scope:                cmd.Scope,
		ThreadID:             current.ThreadID,
		TurnID:               current.ID,
		ExpectedAttempt:      current.Attempt,
		ExpectedClaimHash:    proof.hash,
		ServiceVersion:       proof.serviceVersion,
		ExpectedVersion:      current.Version,
		ReplyFrameID:         replyFrameID,
		Result:               result,
		Delivery:             delivery,
		ExpectedPlanRevision: cmd.ExpectedPlanRevision,
		At:                   now,
		Audit: []event.Audit{{
			ID:        auditID,
			Scope:     cmd.Scope,
			Actor:     cmd.Actor.ID,
			Operation: "turn.complete",
			At:        now,
			Detail:    fmt.Sprintf("thread=%s turn=%s reply=%s", current.ThreadID, current.ID, replyFrameID),
		}},
		Events: []event.Envelope{env},
	}); err != nil {
		return Turn{}, err
	}

	if s.onCommit != nil {
		s.onCommit(cmd.Scope, current.ThreadID)
	}
	updated, err := s.store.GetTurn(ctx, cmd.Scope, current.ID)
	if err != nil {
		return Turn{}, err
	}
	updated.ClaimTokenHash = nil
	return updated, nil
}

// FailCommand reports a terminal or retryable failure for an active turn.
type FailCommand struct {
	Actor      identity.Principal
	Scope      tenancy.Scope
	TurnID     TurnID
	Attempt    int
	ClaimToken string
	Code       string
	Reason     string
	Retryable  bool
}

// Fail atomically fails or re-queues an active turn. Budget refusals
// ("budget_exceeded") are NEVER retried as transient errors.
func (s *Service) Fail(ctx context.Context, cmd FailCommand) (Turn, error) {
	current, proof, now, err := s.verifyRunningClaim(ctx, cmd.Actor, cmd.Scope, cmd.TurnID, cmd.Attempt, cmd.ClaimToken)
	if err != nil {
		return Turn{}, err
	}
	code := BoundUTF8(strings.TrimSpace(cmd.Code), MaxFailureCodeBytes)
	if code == "" {
		code = "execution_failed"
	}
	reason := BoundUTF8(strings.TrimSpace(cmd.Reason), MaxFailureReasonBytes)

	nextState := StateFailed
	if cmd.Retryable && code != "budget_exceeded" && current.Attempt < s.maxAttempts && now.Before(current.Deadline) {
		nextState = StateQueued
	}
	evType := event.TypeTurnFailed
	if nextState == StateQueued {
		evType = event.TypeTurnQueued
	}
	env, err := s.newTurnEvent(evType, cmd.Actor.ID, now, cmd.Scope, current.ID, current.Version+1, map[string]any{
		"thread_id":  string(current.ThreadID),
		"turn_id":    string(current.ID),
		"service_id": string(current.ServiceID),
		"code":       code,
		"state":      string(nextState),
	})
	if err != nil {
		return Turn{}, err
	}
	if err := s.store.CommitFail(ctx, FailUnit{
		Scope:             cmd.Scope,
		TurnID:            current.ID,
		ServiceVersion:    proof.serviceVersion,
		ExpectedAttempt:   current.Attempt,
		ExpectedClaimHash: proof.hash,
		ExpectedVersion:   current.Version,
		NextState:         nextState,
		FailureCode:       code,
		FailureReason:     reason,
		At:                now,
		Events:            []event.Envelope{env},
	}); err != nil {
		return Turn{}, err
	}
	updated, err := s.store.GetTurn(ctx, cmd.Scope, current.ID)
	if err != nil {
		return Turn{}, err
	}
	updated.ClaimTokenHash = nil
	return updated, nil
}

// CancelCommand requests explicit cancellation of a single queued or running
// turn.
type CancelCommand struct {
	Actor  identity.Principal
	Scope  tenancy.Scope
	TurnID TurnID
	Reason string
}

// Cancel commits cancellation of one exact queued or running turn for the
// current human invoker with project access, or a project engineer/operator/admin.
func (s *Service) Cancel(ctx context.Context, cmd CancelCommand) (Turn, error) {
	return s.cancelWithCode(ctx, cmd.Actor, cmd.Scope, cmd.TurnID, "cancelled", cmd.Reason, false)
}

func (s *Service) cancelWithCode(
	ctx context.Context,
	actor identity.Principal,
	scope tenancy.Scope,
	turnID TurnID,
	code string,
	reason string,
	requireInvokeCap bool,
) (Turn, error) {
	if err := validateProjectScope(scope); err != nil {
		return Turn{}, err
	}
	if _, err := ParseTurnID(string(turnID)); err != nil {
		return Turn{}, err
	}
	if actor.Kind != identity.KindHuman || !actor.Enabled {
		return Turn{}, fault.New(fault.Forbidden, "only an enabled human principal may cancel or pause a turn")
	}
	current, err := s.store.GetTurn(ctx, scope, turnID)
	if err != nil {
		return Turn{}, err
	}

	var authority []authorize.AuthorityRead
	if requireInvokeCap {
		allowed, reads, err := s.checkInvokeAuthority(ctx, actor, scope)
		if err != nil {
			return Turn{}, err
		}
		if !allowed {
			return Turn{}, fault.New(fault.Forbidden, "caller lacks agent.invoke permission to pause turn")
		}
		authority = reads
	} else {
		allowed, reads, err := s.checkCancelAuthority(ctx, actor, scope, current.InvokedBy)
		if err != nil {
			return Turn{}, err
		}
		if !allowed {
			return Turn{}, fault.New(fault.Forbidden, "only the turn invoker with project access or a project engineer/operator/admin may cancel this turn")
		}
		authority = reads
	}

	if current.State.Terminal() {
		if current.State == StateCancelled {
			current.ClaimTokenHash = nil
			return current, nil
		}
		return Turn{}, fault.New(fault.VersionConflict, fmt.Sprintf("turn is already in terminal state %q", current.State))
	}

	now := s.clock.Now().UTC()
	boundedReason := BoundUTF8(strings.TrimSpace(reason), MaxFailureReasonBytes)
	if boundedReason == "" {
		boundedReason = code
	}

	auditID, err := s.ids.NewEventID()
	if err != nil {
		return Turn{}, err
	}
	env, err := s.newTurnEvent(event.TypeTurnCancelled, actor.ID, now, scope, current.ID, current.Version+1, map[string]any{
		"thread_id":  string(current.ThreadID),
		"turn_id":    string(current.ID),
		"service_id": string(current.ServiceID),
		"code":       code,
	})
	if err != nil {
		return Turn{}, err
	}

	if err := s.store.CommitCancel(ctx, CancelUnit{
		Scope:           scope,
		TurnID:          current.ID,
		ExpectedVersion: current.Version,
		ExpectedState:   current.State,
		FailureCode:     code,
		FailureReason:   boundedReason,
		At:              now,
		Authority:       authority,
		Audit: []event.Audit{{
			ID:        auditID,
			Scope:     scope,
			Actor:     actor.ID,
			Operation: "turn.cancel",
			At:        now,
			Detail:    fmt.Sprintf("thread=%s turn=%s code=%s", current.ThreadID, current.ID, code),
		}},
		Events: []event.Envelope{env},
	}); err != nil {
		return Turn{}, err
	}

	updated, err := s.store.GetTurn(ctx, scope, current.ID)
	if err != nil {
		return Turn{}, err
	}
	updated.ClaimTokenHash = nil
	return updated, nil
}

func (s *Service) checkCancelAuthority(
	ctx context.Context,
	actor identity.Principal,
	scope tenancy.Scope,
	invokedBy id.PrincipalID,
) (bool, []authorize.AuthorityRead, error) {
	if !actor.Scope.Contains(scope) {
		return false, nil, nil
	}
	requiredRoles := []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer, tenancy.RoleOperator}
	if actor.ID == invokedBy {
		// Current human invoker with any active project membership.
		requiredRoles = []tenancy.Role{
			tenancy.RoleAdmin,
			tenancy.RoleEngineer,
			tenancy.RoleReviewer,
			tenancy.RoleOperator,
			tenancy.RoleViewer,
		}
	}
	req := authorize.Requires{HumanRoles: requiredRoles}
	if !req.Allows(actor) {
		return false, nil, nil
	}
	reads := []authorize.AuthorityRead{{
		Operation:   authorize.OperationName("turn.cancel"),
		Required:    req,
		Check:       authorize.CheckMembership,
		Scope:       scope,
		PrincipalID: actor.ID,
	}}
	facts, err := s.authority.Read(ctx, reads)
	if err != nil {
		return false, nil, err
	}
	if err := authorize.Confirm(reads, facts); err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.Forbidden {
			return false, nil, nil
		}
		return false, nil, err
	}
	return true, reads, nil
}

// ControlCommand issues an explicit targeted steer or pause directive against
// one exact turn.
type ControlCommand struct {
	Actor  identity.Principal
	Scope  tenancy.Scope
	TurnID TurnID
	Intent string // "steer" or "pause"
	Body   string
}

// Control authorizes and applies a targeted steer or pause directive.
// Pause ends the turn cleanly with failure_code="paused" so it does not occupy
// a lane indefinitely; steer updates the running turn's bounded directive and
// stages a server-authored system control hint frame.
func (s *Service) Control(ctx context.Context, cmd ControlCommand) (Turn, error) {
	intent := strings.ToLower(strings.TrimSpace(cmd.Intent))
	switch intent {
	case "pause":
		return s.cancelWithCode(ctx, cmd.Actor, cmd.Scope, cmd.TurnID, "paused", cmd.Body, true)
	case "steer":
	default:
		return Turn{}, fault.New(fault.InvalidInput, fmt.Sprintf("unknown turn control intent %q (allowed: steer, pause)", cmd.Intent))
	}

	if err := validateProjectScope(cmd.Scope); err != nil {
		return Turn{}, err
	}
	if _, err := ParseTurnID(string(cmd.TurnID)); err != nil {
		return Turn{}, err
	}
	allowed, authority, err := s.checkInvokeAuthority(ctx, cmd.Actor, cmd.Scope)
	if err != nil {
		return Turn{}, err
	}
	if !allowed {
		return Turn{}, fault.New(fault.Forbidden, "caller lacks agent.invoke permission to steer turn")
	}

	directiveBody := strings.TrimSpace(cmd.Body)
	if directiveBody == "" {
		return Turn{}, fault.New(fault.InvalidInput, "steer directive body is required")
	}
	if len(directiveBody) > MaxDirectiveBytes {
		return Turn{}, fault.New(fault.InvalidInput, fmt.Sprintf("steer directive exceeds %d bytes", MaxDirectiveBytes))
	}

	current, err := s.store.GetTurn(ctx, cmd.Scope, cmd.TurnID)
	if err != nil {
		return Turn{}, err
	}
	if current.State != StateRunning {
		return Turn{}, fault.New(fault.VersionConflict, fmt.Sprintf("only a running turn can be steered (current state: %s)", current.State))
	}
	now := s.clock.Now().UTC()
	if !now.Before(current.Deadline) {
		return Turn{}, fault.New(fault.DeadlineExpired, "turn deadline has expired")
	}

	var nextSeq uint64 = 1
	if current.ControlDirective != nil {
		nextSeq = current.ControlDirective.Seq + 1
	}
	directive := ControlDirective{
		Intent: "steer",
		Body:   directiveBody,
		Actor:  cmd.Actor.ID,
		Seq:    nextSeq,
		At:     now,
	}

	threadMeta, err := s.store.GetThreadMeta(ctx, cmd.Scope, current.ThreadID)
	if err != nil {
		return Turn{}, err
	}
	deliveryEvID, err := s.ids.NewEventID()
	if err != nil {
		return Turn{}, err
	}
	controlFrameID := fmt.Sprintf("%s%s-%d", ControlFrameIDPrefix, current.ID, nextSeq)
	controlFrame := thread.Frame{
		ID:     controlFrameID,
		TS:     now,
		Kind:   thread.KindDecision,
		Author: thread.SystemAuthor,
		Body:   directiveBody,
		Meta: map[string]string{
			"system_event":    "turn.control",
			"control_target":  "service/" + string(current.ServiceID),
			"control_turn_id": string(current.ID),
			"intent":          "steer",
			"control_seq":     fmt.Sprintf("%d", nextSeq),
		},
	}
	contentHash := ComputeFrameContentHash(
		cmd.Scope,
		current.ThreadID,
		cmd.Actor.ID,
		controlFrame.Kind,
		controlFrame.Mentions,
		controlFrame.Body,
		controlFrame.Refs,
		controlFrame.Meta,
	)
	delivery := Delivery{
		ID:             "dlv-" + string(deliveryEvID),
		Scope:          cmd.Scope,
		ThreadID:       current.ThreadID,
		FrameID:        controlFrameID,
		Kind:           DeliveryKindControl,
		TurnID:         current.ID,
		ActorID:        cmd.Actor.ID,
		ContentSHA256:  contentHash,
		AdmissionOrder: threadMeta.NextAdmissionSeq + 1,
		Payload:        &controlFrame,
		State:          DeliveryStatePending,
		CreatedAt:      now,
	}

	auditID, err := s.ids.NewEventID()
	if err != nil {
		return Turn{}, err
	}
	env, err := s.newTurnEvent(event.TypeTurnSteered, cmd.Actor.ID, now, cmd.Scope, current.ID, current.Version+1, map[string]any{
		"thread_id":   string(current.ThreadID),
		"turn_id":     string(current.ID),
		"service_id":  string(current.ServiceID),
		"control_seq": nextSeq,
	})
	if err != nil {
		return Turn{}, err
	}

	if err := s.store.CommitSteer(ctx, SteerUnit{
		Scope:           cmd.Scope,
		ThreadID:        current.ThreadID,
		TurnID:          current.ID,
		ExpectedVersion: current.Version,
		Directive:       directive,
		Delivery:        delivery,
		At:              now,
		Authority:       authority,
		Audit: []event.Audit{{
			ID:        auditID,
			Scope:     cmd.Scope,
			Actor:     cmd.Actor.ID,
			Operation: "turn.control",
			At:        now,
			Detail:    fmt.Sprintf("thread=%s turn=%s intent=steer seq=%d", current.ThreadID, current.ID, nextSeq),
		}},
		Events: []event.Envelope{env},
	}); err != nil {
		return Turn{}, err
	}

	if s.onCommit != nil {
		s.onCommit(cmd.Scope, current.ThreadID)
	}
	updated, err := s.store.GetTurn(ctx, cmd.Scope, current.ID)
	if err != nil {
		return Turn{}, err
	}
	updated.ClaimTokenHash = nil
	return updated, nil
}

// VerifyActiveClaim checks that actor is the currently enabled assigned service
// holding the active, unexpired claim proof for turnID in scope. Used by
// llmproxy to authorize and revalidate active model streams.
func (s *Service) VerifyActiveClaim(
	ctx context.Context,
	actor identity.Principal,
	scope tenancy.Scope,
	turnID TurnID,
	claimToken string,
) (Turn, error) {
	if err := validateProjectScope(scope); err != nil {
		return Turn{}, err
	}
	if actor.Kind != identity.KindService || !actor.Enabled || actor.Scope != scope {
		return Turn{}, fault.New(fault.Forbidden, "service credential is disabled or invalid")
	}
	svc, err := s.services.ReadService(ctx, service.ServiceReadRequest{
		Scope:     scope,
		ServiceID: service.ServiceID(actor.ID),
	})
	if err != nil {
		return Turn{}, fault.Wrap(fault.Forbidden, "service is unavailable", err)
	}
	if svc.Scope != scope || !svc.Active() || !svc.HasCapability(service.CapabilityAgent) {
		return Turn{}, fault.New(fault.Forbidden, "service is disabled or lacks agent capability")
	}
	current, err := s.store.GetTurn(ctx, scope, turnID)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok && class == fault.NotFound {
			return Turn{}, fault.New(fault.Forbidden, "turn is not present in service scope")
		}
		return Turn{}, err
	}
	if current.ServiceID != service.ServiceID(actor.ID) {
		return Turn{}, fault.New(fault.Forbidden, "turn is assigned to a different service")
	}
	if current.State != StateRunning {
		return Turn{}, fault.New(fault.Forbidden, fmt.Sprintf("turn is not running (state=%s)", current.State))
	}
	now := s.clock.Now().UTC()
	if !now.Before(current.Deadline) {
		return Turn{}, fault.New(fault.DeadlineExpired, "turn deadline has expired")
	}
	if current.LeaseExpiresAt == nil || !now.Before(*current.LeaseExpiresAt) {
		return Turn{}, fault.New(fault.Forbidden, "turn claim lease has expired")
	}
	if !VerifyClaimToken(claimToken, current.ClaimTokenHash) {
		return Turn{}, fault.New(fault.Forbidden, "turn claim proof is invalid or stale")
	}
	current.ClaimTokenHash = nil
	return current, nil
}

// ReapExpired sweeps queued and running turns whose absolute deadline has
// elapsed (or whose lease expired after max attempts). Does NOT require NATS.
// A failed write does not block other lanes; return the count and first failure.
func (s *Service) ReapExpired(ctx context.Context) (int, error) {
	active, err := s.store.ListAllActiveTurns(ctx, 0)
	if err != nil {
		return 0, err
	}
	now := s.clock.Now().UTC()
	reaped := 0
	var firstErr error
	for _, t := range active {
		if err := ctx.Err(); err != nil {
			return reaped, err
		}
		switch {
		case !now.Before(t.Deadline):
			err = s.expireTurn(ctx, t, "deadline_expired", "turn exceeded hard deadline", now)
		case t.State == StateRunning && t.LeaseExpiresAt != nil && !now.Before(*t.LeaseExpiresAt) && t.Attempt >= s.maxAttempts:
			err = s.expireTurn(ctx, t, "lease_expired", "turn lease expired after maximum attempts", now)
		default:
			continue
		}
		if err == nil {
			reaped++
		} else if class, _ := fault.ClassOf(err); class != fault.VersionConflict && firstErr == nil {
			// A version conflict just means another writer advanced this turn.
			firstErr = err
		}
	}
	return reaped, firstErr
}

func (s *Service) expireTurn(ctx context.Context, current Turn, code, reason string, now time.Time) error {
	expiry := current.Deadline
	if code != "deadline_expired" {
		if current.LeaseExpiresAt == nil || current.Attempt < s.maxAttempts {
			return fault.New(fault.VersionConflict, "turn is not at its final lease")
		}
		expiry = *current.LeaseExpiresAt
	}
	env, err := s.newTurnEvent(event.TypeTurnExpired, id.PrincipalID("system"), now, current.Scope, current.ID, current.Version+1, map[string]any{
		"thread_id":  string(current.ThreadID),
		"turn_id":    string(current.ID),
		"service_id": string(current.ServiceID),
		"code":       code,
	})
	if err != nil {
		return err
	}
	return s.store.CommitExpire(ctx, ExpireUnit{
		Scope:           current.Scope,
		TurnID:          current.ID,
		ExpectedVersion: current.Version,
		ExpectedState:   current.State,
		ExpectedExpiry:  expiry,
		FailureCode:     code,
		FailureReason:   reason,
		At:              now,
		Events:          []event.Envelope{env},
	})
}

type claimProof struct {
	hash           [32]byte
	serviceVersion uint64
}

func (s *Service) verifyRunningClaim(
	ctx context.Context,
	actor identity.Principal,
	scope tenancy.Scope,
	turnID TurnID,
	attempt int,
	claimToken string,
) (Turn, claimProof, time.Time, error) {
	if err := validateProjectScope(scope); err != nil {
		return Turn{}, claimProof{}, time.Time{}, err
	}
	if _, err := ParseTurnID(string(turnID)); err != nil {
		return Turn{}, claimProof{}, time.Time{}, err
	}
	if actor.Kind != identity.KindService || !actor.Enabled || actor.Scope != scope {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.Forbidden, "only an enabled assigned service may mutate an active turn")
	}
	svc, err := s.services.ReadService(ctx, service.ServiceReadRequest{
		Scope:     scope,
		ServiceID: service.ServiceID(actor.ID),
	})
	if err != nil {
		return Turn{}, claimProof{}, time.Time{}, err
	}
	if svc.Scope != scope || !svc.Active() || !svc.HasCapability(service.CapabilityAgent) {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.Forbidden, "service is disabled or lacks agent capability")
	}
	current, err := s.store.GetTurn(ctx, scope, turnID)
	if err != nil {
		return Turn{}, claimProof{}, time.Time{}, err
	}
	if current.ServiceID != service.ServiceID(actor.ID) {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.Forbidden, "turn is assigned to a different service")
	}
	if current.State != StateRunning {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.VersionConflict, fmt.Sprintf("turn is no longer running (state=%s)", current.State))
	}
	if attempt <= 0 || current.Attempt != attempt {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.VersionConflict, "turn attempt has been superseded")
	}
	now := s.clock.Now().UTC()
	if !now.Before(current.Deadline) {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.DeadlineExpired, "turn deadline has expired")
	}
	if current.LeaseExpiresAt == nil || !now.Before(*current.LeaseExpiresAt) {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.VersionConflict, "turn claim lease has expired")
	}
	if !VerifyClaimToken(claimToken, current.ClaimTokenHash) {
		return Turn{}, claimProof{}, time.Time{}, fault.New(fault.Forbidden, "turn claim proof is invalid")
	}
	return current, claimProof{hash: HashClaimToken(claimToken), serviceVersion: svc.Version}, now, nil
}

func (s *Service) newTurnEvent(
	eventType event.Type,
	actor id.PrincipalID,
	at time.Time,
	scope tenancy.Scope,
	turnID TurnID,
	version uint64,
	payload map[string]any,
) (event.Envelope, error) {
	evID, err := s.ids.NewEventID()
	if err != nil {
		return event.Envelope{}, err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return event.Envelope{}, fault.Wrap(fault.InternalFailure, "failed to encode turn event payload", err)
	}
	env := event.Envelope{
		ID:             evID,
		Type:           eventType,
		Source:         event.Source{Kind: event.SourceShell, PrincipalID: actor},
		At:             at,
		Scope:          scope,
		SubjectID:      string(turnID),
		SubjectVersion: version,
		Data:           data,
	}
	if err := env.Validate(); err != nil {
		return event.Envelope{}, err
	}
	return env, nil
}

func validateProjectScope(scope tenancy.Scope) error {
	if err := scope.Validate(); err != nil {
		return err
	}
	if !scope.ProjectScoped() {
		return fault.New(fault.InvalidInput, "turn operation requires a project scope")
	}
	return nil
}
