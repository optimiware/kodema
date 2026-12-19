package readers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"slices"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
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
	DB         store.Executor
	Scanner    store.Scanner
	Principals identity.PrincipalReader
	Live       CodingCompanion
	Now        func() time.Time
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
	if g == nil || g.Live == nil || g.DB == nil || g.Principals == nil || g.Now == nil || g.Scanner == nil {
		return fault.New(fault.DependencyUnavailable, "live Git observation unavailable")
	}
	if req.Scope.Validate() != nil || !req.Scope.ProjectScoped() || !id.Valid(string(req.ThreadID)) {
		return fault.New(fault.InvalidInput, "invalid Git observation scope")
	}
	actor, err := g.currentActor(ctx, req)
	if err != nil {
		return err
	}
	var f store.CodingFence
	if replay != nil {
		f.Binding, err = g.DB.Read(ctx, req.Scope, "resource_bindings", replay.BindingID)
	} else {
		f, err = g.fence(ctx, req)
	}
	if err != nil {
		return err
	}
	b, err := bindingFromRow(f.Binding)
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
	svc, err := g.Principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: req.Scope, PrincipalID: id.PrincipalID(b.EnforcingService)})
	if err != nil {
		return err
	}
	if svc.ID != id.PrincipalID(b.EnforcingService) || !svc.Enabled || svc.Kind != identity.KindService || !svc.Scope.Contains(req.Scope) {
		return fault.New(fault.Forbidden, "Git service unavailable")
	}
	locks, err := g.authority(ctx, req.Scope, actor, svc, req.Source)
	if err != nil {
		return err
	}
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
	if req.First != nil || req.ObserveTarget {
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
	rechecked, err := g.fence(ctx, req)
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
	if req.First != nil {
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

func (g *CodingGit) currentActor(ctx context.Context, req observation.Request) (identity.Principal, error) {
	denied := fault.New(fault.Forbidden, "Git read refused")
	a := req.Actor
	if a.Validate() != nil || !a.Enabled || !a.Scope.Contains(req.Scope) || a.Kind != identity.KindHuman && a.Scope != req.Scope ||
		!a.VerifiedExpiry().IsZero() && !a.VerifiedExpiry().After(g.Now()) {
		return identity.Principal{}, denied
	}
	current, err := g.Principals.ReadPrincipal(ctx, identity.PrincipalRequest{Scope: req.Scope, PrincipalID: a.ID})
	if err != nil {
		if class, _ := fault.ClassOf(err); class == fault.NotFound {
			return identity.Principal{}, denied
		}
		return identity.Principal{}, err
	}
	if current.Validate() != nil || current.Scope != req.Scope || !current.Enabled || current.Kind != a.Kind ||
		current.ID != a.ID || current.ExecutionID != a.ExecutionID {
		return identity.Principal{}, denied
	}
	switch req.Source {
	case observation.Authenticated:
		if a.Kind != identity.KindHuman && (a.Version == 0 || a.Version != current.Version) {
			return identity.Principal{}, denied
		}
	case observation.BoundContinuation:
		if req.First != nil || a.Kind == identity.KindExecution || !a.VerifiedExpiry().IsZero() {
			return identity.Principal{}, denied
		}
	case observation.ParentSettlement:
		if req.First != nil || a.Kind != identity.KindExecution {
			return identity.Principal{}, denied
		}
	default:
		return identity.Principal{}, denied
	}
	return current, nil
}

// Both presence and absence contribute to the role union. Rebuild it from
// raw, lockable rows; never forward roles torn across two committed states.
func (g *CodingGit) authority(ctx context.Context, scope tenancy.Scope, actor, worker identity.Principal, source observation.Source) ([]store.Lock, error) {
	denied := fault.New(fault.Forbidden, "Git read refused")
	var locks []store.Lock
	var tokenDeadline *store.DeadlineGuard
	if source == observation.Authenticated && actor.Kind != identity.KindHuman {
		tokenDeadline = &store.DeadlineGuard{Column: "token_expires_at"}
	}
	service := func(p identity.Principal, enforcing bool) error {
		row, err := g.DB.Read(ctx, scope, "services", string(p.ID))
		wide := false
		if class, _ := fault.ClassOf(err); class == fault.NotFound && enforcing {
			row, err = g.DB.Read(ctx, tenancy.Scope{TenantID: scope.TenantID}, "services", string(p.ID))
			wide = true
		}
		if err != nil {
			if class, _ := fault.ClassOf(err); class == fault.NotFound {
				return denied
			}
			return err
		}
		v := row.Values
		raw, _ := v["roles"].([]byte)
		var roles []tenancy.Role
		if v["tenant_id"] != string(scope.TenantID) || v["id"] != string(p.ID) || v["state"] != "enabled" ||
			wide && v["project_id"] != nil || !wide && v["project_id"] != string(scope.ProjectID) ||
			v["version"] != int64(p.Version) || json.Unmarshal(raw, &roles) != nil || !slices.Equal(tenancy.AssignableServiceRoles(roles), p.Roles) {
			return denied
		}
		// The final decision can also guard project-wide binding cardinality.
		// Do not block registration's service FK while waiting on that fence.
		lock := store.Lock{Table: "services", IDs: []string{string(p.ID)}, TenantWide: wide, ReferenceOnly: true,
			ExpectVersion: p.Version, Expect: map[string]any{"state": "enabled", "roles": v["roles"], "created_at": v["created_at"]}}
		if !enforcing {
			lock.Deadline = tokenDeadline
		}
		locks = append(locks, lock)
		return nil
	}
	if err := service(worker, true); err != nil {
		return nil, err
	}
	switch actor.Kind {
	case identity.KindHuman:
		var rows [2]*tenancy.Membership
		for i, sc := range []tenancy.Scope{{TenantID: scope.TenantID}, scope} {
			page, err := g.Scanner.Query(ctx, sc, store.ScanQuery{Table: "memberships", Equals: map[string]any{"principal_id": string(actor.ID)}, Limit: 2})
			if err != nil {
				return nil, err
			}
			var project any
			if sc.ProjectScoped() {
				project = string(sc.ProjectID)
			}
			if page.HasMore || len(page.Rows) > 1 {
				return nil, denied
			}
			if len(page.Rows) == 0 {
				locks = append(locks, store.Lock{Table: "memberships", ExpectAbsent: true, Key: map[string]any{
					"tenant_id": string(sc.TenantID), "project_id": project, "principal_id": string(actor.ID)}})
				continue
			}
			r := page.Rows[0]
			raw, _ := r.Values["roles"].([]byte)
			version, err := rowUint(r, "version")
			m := &tenancy.Membership{PrincipalID: actor.ID, Scope: sc, Version: version}
			if err != nil || version == 0 || r.Values["project_id"] != project || r.Values["tenant_id"] != string(sc.TenantID) ||
				r.Values["principal_id"] != string(actor.ID) || json.Unmarshal(raw, &m.Roles) != nil || m.Validate() != nil {
				return nil, denied
			}
			rowID, err := rowString(r, "id")
			if err != nil {
				return nil, err
			}
			rows[i] = m
			locks = append(locks, store.Lock{Table: "memberships", IDs: []string{rowID}, TenantWide: sc.TenantScoped(), ExpectVersion: version,
				Expect: map[string]any{"principal_id": string(actor.ID), "roles": raw}})
		}
		roles, ok := tenancy.EffectiveRoles(scope, rows[0], rows[1])
		if !ok || len(roles) == 0 || !slices.Equal(roles, actor.Roles) {
			return nil, denied
		}
	case identity.KindService:
		if err := service(actor, false); err != nil {
			return nil, err
		}
	case identity.KindExecution:
		page, err := g.Scanner.Query(ctx, scope, store.ScanQuery{Table: "actions", Limit: 2,
			Equals: map[string]any{"execution_id": string(actor.ExecutionID), "state": "running"}})
		if err != nil {
			return nil, err
		}
		if len(page.Rows) != 1 || page.HasMore || page.Rows[0].Values["kind"] != "container" {
			return nil, denied
		}
		r := page.Rows[0]
		action, err := rowString(r, "id")
		if err != nil {
			return nil, err
		}
		version, err := rowUint(r, "version")
		if err != nil {
			return nil, err
		}
		locks = append(locks, store.Lock{Table: "executions", IDs: []string{string(actor.ExecutionID)}, ExpectVersion: actor.Version, Deadline: tokenDeadline,
			Expect: map[string]any{"state": "running", "principal_id": string(actor.ID)}},
			store.Lock{Table: "actions", IDs: []string{action}, ExpectVersion: version, Deadline: &store.DeadlineGuard{Column: "deadline"},
				Expect: map[string]any{"kind": "container", "state": "running", "execution_id": string(actor.ExecutionID)}})
	default:
		return nil, denied
	}
	return locks, nil
}

func (g *CodingGit) fence(ctx context.Context, req observation.Request) (store.CodingFence, error) {
	if req.First == nil {
		// Includes ValidateBinding against the relational fingerprint.
		return ReadCodingFence(ctx, g.DB, req.Scope, req.ThreadID)
	}
	first := req.First
	bindingID, _ := first.Binding.Values["id"].(string)
	if !id.Valid(bindingID) || !coding.ValidTarget(first.TargetRef) || req.RequireDescendant {
		return store.CodingFence{}, fault.New(fault.InvalidInput, "invalid first coding binding")
	}
	var pin coding.Pin
	row, err := g.DB.Read(ctx, req.Scope, "threads", string(req.ThreadID))
	if err == nil {
		pin, err = CodingPin(row)
		if err != nil || pin.BaseCommit != "" || pin.WorkRef != "" || pin.RepositoryResourceID != "" || pin.SummaryRef != "" ||
			row.Values["topic_kind"] != nil || row.Values["topic_key"] != nil || row.Values["purged_at"] != nil {
			return store.CodingFence{}, fault.New(fault.VersionConflict, "thread cannot bind")
		}
	} else if class, _ := fault.ClassOf(err); class != fault.NotFound {
		return store.CodingFence{}, err
	}
	live, err := g.DB.Read(ctx, req.Scope, "resource_bindings", bindingID)
	if err != nil {
		return store.CodingFence{}, err
	}
	if !reflect.DeepEqual(live, first.Binding) {
		return store.CodingFence{}, fault.New(fault.VersionConflict, "selected coding binding changed")
	}
	b, err := bindingFromRow(live)
	if err != nil {
		return store.CodingFence{}, err
	}
	pin.RepositoryResourceID, pin.RepositoryBindingVersion = string(b.ResourceID), b.Version
	pin.Repository, pin.TargetRef = b.Metadata["repository"], first.TargetRef
	pin.WorkRef, pin.WorkRefUnborn = "refs/heads/work/"+string(req.ThreadID), true
	return store.CodingFence{ThreadID: req.ThreadID, Binding: live, Pin: pin}, nil
}
