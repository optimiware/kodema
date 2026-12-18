package readers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"reflect"
	"slices"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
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

func (g *CodingGit) WithObservation(ctx context.Context, req observation.Request, decide func(observation.GitObservation) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if g == nil || g.Live == nil || g.DB == nil || g.Principals == nil || g.Now == nil {
		return fault.New(fault.DependencyUnavailable, "live Git observation unavailable")
	}
	if decide == nil || req.Scope.Validate() != nil || !req.Scope.ProjectScoped() || !id.Valid(string(req.ThreadID)) {
		return fault.New(fault.InvalidInput, "invalid Git observation scope")
	}
	actor, err := g.currentActor(ctx, req)
	if err != nil {
		return err
	}
	f, err := g.fence(ctx, req)
	if err != nil {
		return err
	}
	b, err := bindingFromRow(f.Binding)
	if err != nil {
		return err
	}
	if b.Scope != req.Scope || b.Validate() != nil || isReservedAdminGitBinding(b) ||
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
	defer func() {
		// A response can be lost *after* the worker installs the guard.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err := g.Live.KeepGit(cleanup, api.GitKeepRequest{GitRepository: q.GitRepository, Operation: api.GitFinishObservation, GuardID: q.GuardID})
		if err != nil && g.CleanupFailure != nil {
			g.CleanupFailure(err)
		}
	}()
	result, err := g.Live.ObserveGit(ctx, q)
	if err != nil {
		return err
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
	return decide(observation.GitObservation{Fence: f, WorkTip: result.Commit, TargetTip: result.TargetCommit})
}

func (g *CodingGit) currentActor(ctx context.Context, req observation.Request) (identity.Principal, error) {
	denied := fault.New(fault.Forbidden, "Git read refused")
	a := req.Actor
	if a.Validate() != nil || !a.Enabled || !a.Scope.Contains(req.Scope) ||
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
	switch current.Kind {
	case identity.KindHuman:
		if len(current.Roles) == 0 {
			return identity.Principal{}, denied
		}
	case identity.KindService:
		// ReadPrincipal can cover a project via a tenant service. This is
		// insufficient evidence of project assignment for Git @service.
		row, err := g.DB.Read(ctx, req.Scope, "services", string(a.ID))
		if err != nil {
			if class, _ := fault.ClassOf(err); class != fault.NotFound {
				return identity.Principal{}, err
			}
			return identity.Principal{}, denied
		}
		if row.Values["project_id"] != string(req.Scope.ProjectID) || row.Values["state"] != "enabled" {
			return identity.Principal{}, denied
		}
	case identity.KindExecution:
		if g.Scanner == nil {
			return identity.Principal{}, denied
		}
		page, err := g.Scanner.Query(ctx, req.Scope, store.ScanQuery{Table: "actions", Limit: 2,
			Equals: map[string]any{"execution_id": string(a.ExecutionID), "state": "running"}})
		if err != nil {
			return identity.Principal{}, err
		}
		if len(page.Rows) != 1 || page.HasMore || page.Rows[0].Values["kind"] != "container" {
			return identity.Principal{}, denied
		}
		if deadline, err := rowTime(page.Rows[0], "deadline"); err != nil || !deadline.After(g.Now()) {
			return identity.Principal{}, denied
		}
	}
	return current, nil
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
