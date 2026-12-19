package server

// Retention enforcement in the Shell composition. The durable compositions
// run one sweeper at startup and on a fixed interval. It discovers ownership
// scopes from the cross-scope controller's execution read (tenant and project),
// then applies installation.RetentionPolicy through the PostgreSQL retention
// adapter.
//
// Reconstructing the scope set from durable rows each pass means a restarted
// controller resumes sweeping without any in-memory state. The scoped project
// inventory includes projects without executions. A scan or sweep failure
// never becomes a partial deletion decision.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/drivers/retention"
)

const (
	// DefaultRetentionInterval is the composition sweep cadence. Retention
	// windows are measured in days, so one pass per day bounds the work without
	// delaying a deadline by more than one interval.
	DefaultRetentionInterval = 24 * time.Hour
	// retentionScopePage bounds one controller execution page.
	retentionScopePage = store.MaxQueryLimit
)

// retentionSweeper is the pure installation.RetentionSweeper surface the loop
// consumes. It is an interface so the composition loop is testable without a
// database.
type retentionSweeper interface {
	Sweep(context.Context, []installation.RetentionScope, time.Time) (installation.RetentionSweepResult, error)
}

// retentionScopeReader lists the ownership scopes that may hold retained rows.
type retentionScopeReader interface {
	scopes(context.Context) ([]installation.RetentionScope, error)
}

// retainedCommitReader returns the commit names carried by the retained
// evidence rows in one project scope. The retention store implements it; the
// loop never invents a window of its own.
type retainedCommitReader interface {
	GitRepositories(context.Context, installation.RetentionScope) ([]api.GitRepository, error)
	RetainedGit(context.Context, installation.RetentionScope, []api.GitRepository, time.Time) (*retention.GitProject, error)
}

// retainedCommitKeeper reconciles only a complete, scoped scan.
type retainedCommitKeeper interface {
	KeepGit(context.Context, api.GitKeepRequest) error
}

type legacyProtector interface {
	ProtectLegacy(context.Context, string, []string) error
}

func protectLegacy(ctx context.Context, k retainedCommitKeeper, tenant string, oids []string) error {
	if mounted, ok := k.(legacyProtector); ok {
		return mounted.ProtectLegacy(ctx, tenant, oids)
	}
	return fault.New(fault.DependencyUnavailable, "unmapped Git evidence requires reconciliation")
}

// Routing is static for the lifetime of the process. A worker outage,
// missing token or a refused scan must never switch to a volume write.
type tenantKeepers struct {
	companion, mounted retainedCommitKeeper
	tenants            []string
}

func (k tenantKeepers) KeepGit(ctx context.Context, q api.GitKeepRequest) error {
	if slices.Contains(k.tenants, q.TenantID) {
		return k.companion.KeepGit(ctx, q)
	}
	return k.mounted.KeepGit(ctx, q)
}

func (k tenantKeepers) ProtectLegacy(ctx context.Context, tenant string, oids []string) error {
	if slices.Contains(k.tenants, tenant) {
		return protectLegacy(ctx, k.companion, tenant, oids)
	}
	return protectLegacy(ctx, k.mounted, tenant, oids)
}

// controllerRetentionScopes derives the sweep scope set from the cross-scope
// controller's execution read. The controller may read executions for every
// tenant without widening the runtime role.
type controllerRetentionScopes struct {
	controller store.Controller
	scanner    store.Scanner
	// tenants are the explicitly configured production tenants. They let the
	// sweep reach tenant-wide audit rows even before a tenant's first execution
	// makes it discoverable through the controller read.
	tenants []id.TenantID
	// projects are the explicitly configured model-gateway project scopes. They
	// let the sweep reach raw-content captures written by non-execution
	// model.invoke calls before a project runs its first execution.
	projects []tenancy.Scope
}

func (source controllerRetentionScopes) scopes(ctx context.Context) ([]installation.RetentionScope, error) {
	if source.controller == nil {
		return nil, fault.New(fault.InternalFailure, "retention scope reader requires a controller")
	}
	seen := make(map[installation.RetentionScope]bool)
	scopes := make([]installation.RetentionScope, 0)
	add := func(tenant, project string) {
		if tenant == "" {
			// A row without a tenant cannot be swept safely. The controller
			// never produces one; skip rather than invent a scope.
			return
		}
		for _, candidate := range []installation.RetentionScope{
			{TenantID: tenant, ProjectID: project},
			{TenantID: tenant},
		} {
			if seen[candidate] {
				continue
			}
			seen[candidate] = true
			scopes = append(scopes, candidate)
		}
	}
	for _, tenant := range source.tenants {
		add(string(tenant), "")
	}
	for _, project := range source.projects {
		if project.ProjectScoped() {
			add(string(project.TenantID), string(project.ProjectID))
		}
	}
	queries := []store.ControllerScan{{Table: "executions"}}
	if source.scanner != nil {
		// Discover tenants outside a static installation list via the
		// controller's existing event grant; events never supply Git truth.
		queries = append(queries,
			store.ControllerScan{Table: "events", Equals: map[string]any{"type": "thread.created"}},
			store.ControllerScan{Table: "events", Equals: map[string]any{"type": "resource.verified", "report_type": "git.ref.updated", "source_kind": "service"}})
	}
	for _, query := range queries {
		query.OrderBy = []store.Order{{Column: "id"}}
		query.Limit = retentionScopePage
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			page, err := source.controller.Scan(ctx, query)
			if err != nil {
				return nil, err
			}
			for _, row := range page.Rows {
				tenant, _ := row.Values["tenant_id"].(string)
				project, _ := row.Values["project_id"].(string)
				if source.scanner != nil && (!id.Valid(tenant) || !id.Valid(project)) {
					return nil, fault.New(fault.InternalFailure, "invalid retention owner")
				}
				add(tenant, project)
			}
			if !page.HasMore {
				break
			}
			if page.Next == "" || page.Next == query.After || len(page.Rows) == 0 {
				return nil, fault.New(fault.InternalFailure, "retention scope scan returned a non-advancing cursor")
			}
			query.After = page.Next
		}
	}
	if source.scanner != nil {
		for _, owner := range scopes {
			if owner.ProjectID != "" {
				continue
			}
			scope := tenancy.Scope{TenantID: id.TenantID(owner.TenantID)}
			query := store.ScanQuery{Table: "projects", OrderBy: []store.Order{{Column: "id"}}, Limit: retentionScopePage}
			for {
				page, err := source.scanner.Query(ctx, scope, query)
				if err != nil {
					return nil, err
				}
				for _, row := range page.Rows {
					project, _ := row.Values["id"].(string)
					if row.Values["tenant_id"] != owner.TenantID || !id.Valid(project) {
						return nil, fault.New(fault.InternalFailure, "invalid retention project")
					}
					add(owner.TenantID, project)
				}
				if !page.HasMore {
					break
				}
				if page.Next == "" || page.Next == query.After || len(page.Rows) == 0 {
					return nil, fault.New(fault.InternalFailure, "incomplete retention project scan")
				}
				query.After = page.Next
			}
		}
	}
	sort.Slice(scopes, func(left, right int) bool {
		if scopes[left].TenantID != scopes[right].TenantID {
			return scopes[left].TenantID < scopes[right].TenantID
		}
		return scopes[left].ProjectID < scopes[right].ProjectID
	})
	return scopes, nil
}

// retentionLoop owns the startup and periodic retention sweep.
type retentionLoop struct {
	sweeper  retentionSweeper
	scopes   retentionScopeReader
	commits  retainedCommitReader
	keepRefs retainedCommitKeeper
	clock    Clock
	interval time.Duration
	logger   *slog.Logger
}

type retentionLoopConfig struct {
	Sweeper  retentionSweeper
	Scopes   retentionScopeReader
	Commits  retainedCommitReader
	KeepRefs retainedCommitKeeper
	Clock    Clock
	Interval time.Duration
	Logger   *slog.Logger
}

func newRetentionLoop(config retentionLoopConfig) (*retentionLoop, error) {
	switch {
	case config.Sweeper == nil:
		return nil, fault.New(fault.InvalidInput, "retention loop requires a sweeper")
	case config.Scopes == nil:
		return nil, fault.New(fault.InvalidInput, "retention loop requires a scope reader")
	case config.Clock == nil:
		return nil, fault.New(fault.InvalidInput, "retention loop requires a clock")
	case config.KeepRefs != nil && config.Commits == nil:
		return nil, fault.Wrap(fault.InvalidInput,
			"retention loop keep refs require retained commits", ErrKeepRefsWithoutRetainedCommits)
	case config.Interval <= 0:
		return nil, fault.New(fault.InvalidInput, "retention loop requires a positive interval")
	case config.Logger == nil:
		return nil, fault.New(fault.InvalidInput, "retention loop requires a logger")
	}
	return &retentionLoop{
		sweeper:  config.Sweeper,
		scopes:   config.Scopes,
		commits:  config.Commits,
		keepRefs: config.KeepRefs,
		clock:    config.Clock,
		interval: config.Interval,
		logger:   config.Logger,
	}, nil
}

// run sweeps once at startup and then on the configured cadence until
// cancellation. A failed pass is logged by class and retried; it never stops
// the loop or another scope's progress.
func (loop *retentionLoop) run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := loop.sweep(ctx); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			loop.logger.Warn("retention sweep failed", "class", loopFailureDetail(err))
		}
		if err := loop.clock.Sleep(ctx, loop.interval); err != nil {
			return err
		}
	}
}

func (loop *retentionLoop) sweep(ctx context.Context) error {
	now := loop.clock.Now()
	if now.IsZero() {
		return fault.New(fault.InternalFailure, "retention clock returned zero time")
	}
	scopes, err := loop.scopes.scopes(ctx)
	if err != nil {
		return err
	}
	if len(scopes) == 0 {
		return nil
	}
	if _, err := loop.sweeper.Sweep(ctx, scopes, now); err != nil {
		return err
	}
	return loop.reconcileKeepRefs(ctx, scopes, now)
}

// Stage every complete read before applying any deletion for its tenant. The
// one-shot ticket is acquired before the SQL snapshot and rechecked by Git
// after SQL closes. Two projects claiming one physical repo is not authority.
func (loop *retentionLoop) reconcileKeepRefs(ctx context.Context, scopes []installation.RetentionScope, now time.Time) error {
	if loop.commits == nil || loop.keepRefs == nil {
		return nil
	}
	var tickets []api.GitKeepRequest
	inventory := make(map[installation.RetentionScope][]api.GitRepository)
	projects := make(map[string][]*retention.GitProject)
	legacy := make(map[string][]string)
	seen := make(map[[2]string]api.GitRepository)
	failed := make(map[string]bool)
	var failures []error
	for _, scope := range scopes {
		if scope.ProjectID == "" {
			// Evidence is project-scoped; the tenant-wide scope exists for
			// audit rows and has no commit evidence of its own.
			continue
		}
		repos, err := loop.commits.GitRepositories(ctx, scope)
		if err != nil {
			failed[scope.TenantID] = true
			failures = append(failures, fmt.Errorf("retained commits in %s/%s: %w", scope.TenantID, scope.ProjectID, err))
			continue
		}
		inventory[scope] = repos
		for _, repo := range repos {
			key := [2]string{repo.TenantID, repo.Repository}
			prev, exists := seen[key]
			if !repo.Valid() || repo.TenantID != scope.TenantID || repo.ProjectID != scope.ProjectID || exists && prev != repo {
				failed[scope.TenantID] = true
				failures = append(failures, fault.New(fault.VersionConflict, "ambiguous retention binding"))
				break
			}
			if exists {
				continue
			}
			seen[key] = repo
			var nonce [16]byte
			rand.Read(nonce[:])
			q := api.GitKeepRequest{GitRepository: repo, GuardID: hex.EncodeToString(nonce[:]), Operation: api.GitBeginScan}
			if err := loop.keepRefs.KeepGit(ctx, q); err != nil {
				failures = append(failures, err)
				continue // no ticket: this repository cannot be swept
			}
			tickets = append(tickets, q)
		}
	}
	// Acquire every ticket before reading any snapshot: a project's
	// script mount may refer to an owner encountered later in the list.
	for scope, repos := range inventory {
		// Even a project with zero current bindings can still own a
		// historical path. Never prune that volume on behalf of its new owner.
		sets, err := loop.commits.RetainedGit(ctx, scope, repos, now)
		if err != nil || sets == nil || sets.Scope != scope || len(sets.Repositories) != len(repos) {
			failed[scope.TenantID] = true
			failures = append(failures, fault.Wrap(fault.DependencyUnavailable, "incomplete retained Git inventory", err))
			continue
		}
		projects[scope.TenantID] = append(projects[scope.TenantID], sets)
		if sets.UnmappedReport || sets.UnmappedApproval {
			failures = append(failures, fault.New(fault.DependencyUnavailable, "required Git evidence needs ownership reconciliation"))
		}
		if len(sets.Unmapped) > 0 {
			legacy[scope.TenantID] = append(legacy[scope.TenantID], sets.Unmapped...)
		}
	}
	all := make(map[api.GitRepository]retention.GitPins)
	for tenant, group := range projects {
		if err := retention.ResolveScripts(tenant, group); err != nil {
			failed[tenant] = true
			failures = append(failures, err)
			continue
		}
		for _, p := range group {
			for repo, pins := range p.Repositories {
				all[repo] = pins
			}
		}
	}
	for tenant, oids := range legacy {
		slices.Sort(oids)
		legacy[tenant] = slices.Compact(oids)
	}
	var pending []api.GitKeepRequest
	for _, q := range tickets {
		pins := all[q.GitRepository]
		commits := pins.Required
		if commits == nil {
			failed[q.TenantID] = true
			failures = append(failures, fault.New(fault.DependencyUnavailable, "missing retention set"))
			continue
		}
		slices.Sort(commits)
		commits = slices.Compact(commits)
		q.Operation, q.Commits, q.Attempts = api.GitApplyScan, &commits, pins.Attempts
		q.AddOnly = len(legacy[q.TenantID]) > 0
		if q.AddOnly && len(legacy[q.TenantID]) <= api.MaxGitKeepRefs {
			// Never infer ownership from a matching object. Protect available
			// objects as attempts on each eligible path, without deleting.
			attempts := slices.Concat(pins.Attempts, legacy[q.TenantID])
			slices.Sort(attempts)
			attempts = slices.DeleteFunc(slices.Compact(attempts), func(oid string) bool { _, ok := slices.BinarySearch(commits, oid); return ok })
			if len(attempts)+len(commits) <= api.MaxGitKeepRefs {
				q.Attempts = attempts
			}
			// Larger unions use the independent bounded additive pass below;
			// never drop known required pins to make room for uncertain ones.
		}
		if !q.Valid() {
			failed[q.TenantID] = true
			failures = append(failures, fault.New(fault.DependencyUnavailable, "invalid retention set"))
			continue
		}
		pending = append(pending, q)
	}
	for _, q := range pending {
		if failed[q.TenantID] {
			continue
		}
		if err := loop.keepRefs.KeepGit(ctx, q); err != nil {
			failures = append(failures, fmt.Errorf("keep refs in %s: %w", q.TenantID, err))
		}
	}
	// Run after applying the scoped tickets: installing an additive pin
	// invalidates older scans, including on paths that were just reassigned.
	for tenant, oids := range legacy {
		if len(oids) > api.MaxGitKeepRefs {
			failures = append(failures, fault.New(fault.DependencyUnavailable, "legacy Git inventory exceeds protection limit"))
			continue
		}
		if err := protectLegacy(ctx, loop.keepRefs, tenant, oids); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// configuredRetentionTenants returns the production tenant identities the
// composition already knows, so a tenant with audit rows but no execution yet
// is still reachable by the sweep. The durable test profile has no fixed tenant
// list (humans arrive through OIDC), so it relies on durable scope discovery.
func configuredRetentionTenants(config Config) []id.TenantID {
	if config.Production == nil {
		return nil
	}
	if len(config.Production.Tenants) > 0 {
		tenants := make([]id.TenantID, 0, len(config.Production.Tenants))
		for _, tenant := range config.Production.Tenants {
			if tenant.TenantID != "" {
				tenants = append(tenants, tenant.TenantID)
			}
		}
		return tenants
	}
	if config.WorkspacePVC != nil && config.WorkspacePVC.TenantID != "" {
		return []id.TenantID{config.WorkspacePVC.TenantID}
	}
	return nil
}

// hasRecordedModelContent reports whether any configured model opts into raw
// content capture, enabling the raw_content retention family on the sweeper.
func hasRecordedModelContent(models *ModelsConfig) bool {
	if models == nil {
		return false
	}
	for _, model := range models.Models {
		if model.RecordContent {
			return true
		}
	}
	return false
}

// configuredRetentionProjects returns the distinct project scopes declared by
// configured models so raw-content rows from non-execution invocations are
// swept even before a project has an execution row.
func configuredRetentionProjects(config Config) []tenancy.Scope {
	if config.Models == nil || len(config.Models.Models) == 0 {
		return nil
	}
	projects := make([]tenancy.Scope, 0, len(config.Models.Models))
	seen := make(map[tenancy.Scope]bool, len(config.Models.Models))
	for _, model := range config.Models.Models {
		if !model.Scope.ProjectScoped() || seen[model.Scope] {
			continue
		}
		seen[model.Scope] = true
		projects = append(projects, model.Scope)
	}
	return projects
}
