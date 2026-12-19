package readers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"reflect"
	"slices"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/authrow"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type CodingCompanion interface {
	DefaultServiceID(id.TenantID) string
	ObserveGit(context.Context, api.GitObservationRequest) (api.GitObservationResult, error)
	KeepGit(context.Context, api.GitKeepRequest) error
}

// CodingGit has deliberately no dependency on the verified-event projection.
type CodingGit struct {
	DB      store.Executor
	Scanner store.Scanner
	Live    CodingCompanion
	Now     func() time.Time
	// CleanupFailure records an outstanding durable guard. It must never
	// replace a committed result with a retryable failure.
	CleanupFailure func(error)
}

var _ observation.Reader = (*CodingGit)(nil)

func (g *CodingGit) WithObservation(ctx context.Context, req observation.Request, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	if decide == nil || req.Repair && !req.FenceReceives {
		return fault.New(fault.InvalidInput, "missing Git decision or repair fence")
	}
	return g.withAccess(ctx, req, nil, decide)
}

func (g *CodingGit) AuthorizeRepairReplay(ctx context.Context, req observation.Request, access observation.RepairAccess) error {
	if !req.Repair || req.FenceReceives || req.First != nil || req.ObserveTarget || req.RequireDescendant || !id.Valid(access.BindingID) {
		return fault.New(fault.Forbidden, "invalid repair access")
	}
	return g.withAccess(ctx, req, &access, nil)
}

func (g *CodingGit) withAccess(ctx context.Context, req observation.Request, replay *observation.RepairAccess, decide func(observation.GitObservation) (observation.Outcome, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if g == nil || g.Live == nil || g.DB == nil || g.Now == nil || g.Scanner == nil {
		return fault.New(fault.DependencyUnavailable, "live Git observation unavailable")
	}
	if req.Scope.Validate() != nil || !req.Scope.ProjectScoped() || !id.Valid(string(req.ThreadID)) {
		return fault.New(fault.InvalidInput, "invalid Git observation scope")
	}
	actor, locks, err := g.currentActor(ctx, req)
	if err != nil {
		return err
	}
	var f store.CodingFence
	if replay != nil {
		f.Binding, err = g.DB.Read(ctx, req.Scope, "resource_bindings", replay.BindingID)
	} else {
		f, err = ReadWorkspaceFence(ctx, g.DB, req)
	}
	if err != nil {
		return err
	}
	b, err := f.Binding.DecodeBinding()
	if err != nil {
		return err
	}
	if b.Scope != req.Scope || b.Validate() != nil || isReservedAdminGitBinding(b) ||
		req.Repair && (actor.Kind != identity.KindHuman || req.Source != observation.Authenticated ||
			req.First != nil || !slices.Contains(b.Operations, resource.OperationGitRefUpdate) ||
			!slices.Contains(actor.Roles, tenancy.RoleAdmin) && !slices.Contains(actor.Roles, tenancy.RoleEngineer)) ||
		!slices.Contains(b.Operations, resource.OperationGitRead) ||
		string(b.EnforcingService) != g.Live.DefaultServiceID(req.Scope.TenantID) {
		return fault.New(fault.Forbidden, "Git binding refused")
	}
	svc, guards, err := authrow.GitPrincipal(ctx, g.DB, g.Scanner, req.Scope, id.PrincipalID(b.EnforcingService))
	if err != nil {
		return err
	}
	if svc.Kind != identity.KindService {
		return fault.New(fault.Forbidden, "Git service unavailable")
	}
	locks = append(locks, guards...)
	if replay != nil {
		lock, digest, err := store.ObserveCodingBinding(f.Binding, replay.ResourceID, replay.Repository, replay.Version)
		if err != nil || digest != replay.BindingSHA256 || lock.IDs[0] != replay.BindingID {
			return fault.New(fault.Forbidden, "repair binding unavailable")
		}
		locks = append(locks, lock, store.Lock{Table: "threads", IDs: []string{string(req.ThreadID)}, Expect: map[string]any{
			"repository_binding_id": replay.BindingID, "repository_binding_sha256": digest[:],
			"repository_resource_id": replay.ResourceID, "repository_binding_version": int64(replay.Version), "repository": replay.Repository,
		}})
	}
	if req.Source == observation.ParentSettlement {
		// Only the still-current parent of this bound writer is eligible
		// for token-free controller settlement, never a sibling execution.
		locks = append(locks, store.Lock{Table: "threads", IDs: []string{string(req.ThreadID)},
			Expect: map[string]any{"writer_execution_id": string(actor.ExecutionID)}},
			store.Lock{Table: "executions", IDs: []string{string(actor.ExecutionID)},
				Expect: map[string]any{"thread_id": string(req.ThreadID)}})
	}
	confirm := func() error {
		if expiry := req.Actor.VerifiedExpiry(); !expiry.IsZero() && !expiry.After(g.Now()) {
			return fault.New(fault.Forbidden, "Git read authority expired")
		}
		unit := store.Unit{Locks: slices.Clone(locks)}
		if replay == nil && req.First == nil {
			if err := f.Guard(&unit); err != nil {
				return err
			}
		} else if req.First != nil {
			lock, err := store.CodingBindingLock(f.Binding)
			if err != nil {
				return err
			}
			unit.Locks = append(unit.Locks, lock)
		}
		_, err := g.DB.Execute(ctx, req.Scope, unit)
		// The unit may have blocked on any of the grant or binding rows.
		if expiry := req.Actor.VerifiedExpiry(); !expiry.IsZero() && !expiry.After(g.Now()) {
			return fault.New(fault.Forbidden, "Git read authority expired")
		}
		return err
	}
	if err := confirm(); err != nil {
		return err
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	q := api.GitObservationRequest{
		GitRepository: api.GitRepository{
			TenantID: string(b.Scope.TenantID), ProjectID: string(b.Scope.ProjectID), ServiceID: string(b.EnforcingService),
			BindingID: string(b.ID), RepositoryBindingVersion: b.Version, ResourceID: string(b.ResourceID), Repository: b.Metadata["repository"],
		},
		Actor: api.Actor{Kind: string(actor.Kind), ID: string(actor.ID)}, Roles: make([]string, len(actor.Roles)),
		GuardID: hex.EncodeToString(nonce[:]), Ref: f.Pin.WorkRef, BaseCommit: f.Pin.BaseCommit, CheckoutCommit: f.Pin.CheckoutCommit(),
		RequireDescendant: req.RequireDescendant, FenceReceives: req.First != nil || req.FenceReceives,
		Repair: req.Repair, RecoveryRef: req.RecoveryRef,
	}
	if replay != nil {
		q.AuthorizeOnly, q.Ref = true, replay.Ref
	}
	for i, role := range actor.Roles {
		q.Roles[i] = string(role)
	}
	if req.First != nil && req.First.Explore {
		q.Explore, q.FenceReceives, q.Ref = true, false, req.First.TargetRef
	} else if req.First != nil || req.ObserveTarget {
		q.TargetRef = f.Pin.TargetRef
	}
	if !q.Valid() {
		return fault.New(fault.InvalidInput, "invalid coding observation")
	}
	if replay != nil {
		policy, ok := g.Live.(interface {
			AuthorizeGitRepair(context.Context, api.GitObservationRequest) error
		})
		if !ok {
			return fault.New(fault.DependencyUnavailable, "Git repair authorization unavailable")
		}
		if err := policy.AuthorizeGitRepair(ctx, q); err != nil {
			return err
		}
		// Confirm again after the network round trip, without comparing any
		// mutable thread fields, observing a tip or installing a hold.
		return confirm()
	}
	release := true // no decision has been attempted
	defer func() {
		if !release {
			if g.CleanupFailure != nil {
				g.CleanupFailure(fault.New(fault.UncertainExternalEffect, "Git observation decision requires reconciliation"))
			}
			return
		}
		// A response can be lost *after* the worker installs the guard.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err := g.Live.KeepGit(cleanup, api.GitKeepRequest{GitRepository: q.GitRepository, Operation: api.GitFinishObservation, GuardID: q.GuardID})
		if err != nil && g.CleanupFailure != nil {
			g.CleanupFailure(err)
		}
	}()
	result, observationErr := g.Live.ObserveGit(ctx, q)
	// Even a refusal (missing target, ancestry conflict) can disclose Git
	// facts. Confirm the original locks before exposing any worker outcome.
	rechecked, err := ReadWorkspaceFence(ctx, g.DB, req)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(f, rechecked) {
		return fault.New(fault.VersionConflict, "coding observation changed")
	}
	if err := confirm(); err != nil {
		return err
	}
	if observationErr != nil {
		// A live refusal of strict ancestry is a bad producer result. Keep
		// conflicts on the SQL fence or authority above retryable instead.
		if class, _ := fault.ClassOf(observationErr); req.RequireDescendant && class == fault.VersionConflict {
			return fault.New(fault.InvalidInput, "Git did not confirm strict descent from the admitted checkout")
		}
		return observationErr
	}
	if !result.Matches(q) {
		return fault.New(fault.DependencyUnavailable, "unconfirmed Git observation")
	}
	if req.First != nil && !req.First.Explore {
		f.Pin.BaseCommit = result.TargetCommit
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	release = false // a panic or an unconfirmed commit must leave the hold intact
	outcome, err := decide(observation.GitObservation{Fence: f, WorkTip: result.Commit, TargetTip: result.TargetCommit, Authority: locks})
	switch outcome {
	case observation.Committed:
		release = true
		return err
	case observation.RolledBack:
		release = true
		if err == nil {
			return fault.New(fault.InternalFailure, "Git decision rolled back")
		}
		return err
	default:
		return fault.Wrap(fault.UncertainExternalEffect, "Git decision requires reconciliation", err)
	}
}

func (g *CodingGit) currentActor(ctx context.Context, req observation.Request) (identity.Principal, []store.Lock, error) {
	denied := fault.New(fault.Forbidden, "Git read refused")
	a := req.Actor
	if a.Validate() != nil || !a.Enabled || !a.Scope.Contains(req.Scope) || a.Kind != identity.KindHuman && a.Scope != req.Scope ||
		!a.VerifiedExpiry().IsZero() && !a.VerifiedExpiry().After(g.Now()) {
		return identity.Principal{}, nil, denied
	}
	current, locks, err := authrow.GitPrincipal(ctx, g.DB, g.Scanner, req.Scope, a.ID)
	if err != nil {
		return identity.Principal{}, nil, err
	}
	if current.Kind != a.Kind || current.ExecutionID != a.ExecutionID || current.Kind == identity.KindService && locks[0].TenantWide {
		return identity.Principal{}, nil, denied
	}
	switch req.Source {
	case observation.Authenticated:
		if a.Kind != identity.KindHuman {
			if a.Version == 0 || a.Version != current.Version {
				return identity.Principal{}, nil, denied
			}
			locks[0].Deadline = &store.DeadlineGuard{Column: "token_expires_at"}
		}
	case observation.BoundContinuation:
		if req.First != nil || a.Kind == identity.KindExecution || !a.VerifiedExpiry().IsZero() {
			return identity.Principal{}, nil, denied
		}
	case observation.ParentSettlement:
		if req.First != nil || a.Kind != identity.KindExecution {
			return identity.Principal{}, nil, denied
		}
	default:
		return identity.Principal{}, nil, denied
	}
	if current.Kind == identity.KindExecution {
		page, err := g.Scanner.Query(ctx, req.Scope, store.ScanQuery{Table: "actions", Limit: 2,
			Equals: map[string]any{"execution_id": string(current.ExecutionID), "state": "running"}})
		if err != nil {
			return identity.Principal{}, nil, err
		}
		if len(page.Rows) != 1 || page.HasMore || page.Rows[0].Values["kind"] != "container" {
			return identity.Principal{}, nil, denied
		}
		r := page.Rows[0]
		action, err := rowString(r, "id")
		if err != nil {
			return identity.Principal{}, nil, err
		}
		version, err := rowUint(r, "version")
		if err != nil {
			return identity.Principal{}, nil, err
		}
		locks = append(locks, store.Lock{Table: "actions", IDs: []string{action}, ExpectVersion: version, Deadline: &store.DeadlineGuard{Column: "deadline"},
			Expect: map[string]any{"kind": "container", "state": "running", "execution_id": string(current.ExecutionID)}})
	}
	return current, locks, nil
}

// WithCheckout holds the live observation through the frame commit. Unlike
// Build, this takes no writer slot and creates no repository binding.
func (g *CodingGit) WithCheckout(ctx context.Context, actor identity.Principal, meta turn.ThreadMeta, commit turn.CommitCheckout) error {
	p := meta.PinnedContext
	repo := p.Repository
	if p.RepositoryResourceID != "" {
		repo = p.RepositoryResourceID
	}
	b, err := (&AdmissionRefHeadResolver{scanner: g.Scanner}).findGitBinding(ctx, meta.Scope, repo)
	if err != nil {
		return err
	}
	if p.Repository != "" && p.Repository != b.Metadata["repository"] {
		return fault.New(fault.InvalidInput, "turn repository does not match the project binding")
	}
	ref := p.WorkRef
	if ref == "" {
		ref = b.Metadata["default_branch"]
		if ref == "" {
			ref = defaultAutoExpectedBaseRef
		}
	}
	ref, err = pipeline.NormalizeGitRef(ref)
	if err != nil {
		return err
	}
	row, err := g.DB.Read(ctx, meta.Scope, "resource_bindings", string(b.ID))
	if err != nil {
		return err
	}
	_, _, err = store.ObserveCodingBinding(row, string(b.ResourceID), b.Metadata["repository"], b.Version)
	if err != nil {
		return err
	}
	req := observation.Request{Scope: meta.Scope, ThreadID: meta.ID, Actor: actor,
		First: &observation.FirstBinding{Binding: row, TargetRef: ref, Explore: true}}
	return g.WithObservation(ctx, req, func(o observation.GitObservation) (observation.Outcome, error) {
		if o.WorkTip == "" {
			return observation.RolledBack, fault.New(fault.NotFound, "turn branch has no checkout")
		}
		lock, err := store.CodingBindingLock(o.Fence.Binding)
		if err != nil {
			return observation.RolledBack, err
		}
		p.Repository, p.RepositoryResourceID = b.Metadata["repository"], string(b.ResourceID)
		p.WorkRef, p.WorkCommit = ref, o.WorkTip
		err = commit(p, append(o.Authority, lock))
		return observation.AfterCommit(err), err
	})
}

// ReadWorkspaceFence checks the selected row before first binding, or loads
// the persisted binding. The live observer supplies the initial base commit.
func ReadWorkspaceFence(ctx context.Context, db store.Executor, req observation.Request) (store.CodingFence, error) {
	if req.First == nil {
		// Includes ValidateBinding against the relational fingerprint.
		return ReadCodingFence(ctx, db, req.Scope, req.ThreadID)
	}
	first := req.First
	bindingID, _ := first.Binding.Values["id"].(string)
	if !id.Valid(bindingID) || !first.Explore && !coding.ValidTarget(first.TargetRef) || req.RequireDescendant {
		return store.CodingFence{}, fault.New(fault.InvalidInput, "invalid first coding binding")
	}
	var pin coding.Pin
	row, err := db.Read(ctx, req.Scope, "threads", string(req.ThreadID))
	if err == nil {
		pin, err = CodingPin(row)
		if err != nil || pin.BaseCommit != "" || row.Values["purged_at"] != nil ||
			!first.Explore && (pin.WorkRef != "" || pin.RepositoryResourceID != "" || pin.SummaryRef != "" ||
				row.Values["topic_kind"] != nil || row.Values["topic_key"] != nil) {
			return store.CodingFence{}, fault.New(fault.VersionConflict, "thread cannot bind")
		}
	} else if class, _ := fault.ClassOf(err); class != fault.NotFound {
		return store.CodingFence{}, err
	}
	live, err := db.Read(ctx, req.Scope, "resource_bindings", bindingID)
	if err != nil {
		return store.CodingFence{}, err
	}
	if !reflect.DeepEqual(live, first.Binding) {
		return store.CodingFence{}, fault.New(fault.VersionConflict, "selected coding binding changed")
	}
	if first.Explore {
		return store.CodingFence{ThreadID: req.ThreadID, Binding: live}, nil
	}
	b, err := live.DecodeBinding()
	if err != nil {
		return store.CodingFence{}, err
	}
	pin.RepositoryResourceID, pin.RepositoryBindingVersion = string(b.ResourceID), b.Version
	pin.Repository, pin.TargetRef = b.Metadata["repository"], first.TargetRef
	pin.WorkRef, pin.WorkRefUnborn = "refs/heads/work/"+string(req.ThreadID), true
	return store.CodingFence{ThreadID: req.ThreadID, Binding: live, Pin: pin}, nil
}
