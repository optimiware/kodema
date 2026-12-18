package retention

import (
	"context"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/installation"
)

// GitRepositories includes empty repositories: only a proven empty retained
// set for the same scoped binding can release the last keep. A deleted binding
// is not authority to contact another worker or prune its repository.
func (a *RetentionStore) GitRepositories(ctx context.Context, scope installation.RetentionScope) ([]api.GitRepository, error) {
	typed, err := retentionScope(scope)
	if err != nil || !typed.ProjectScoped() {
		return nil, fault.New(fault.InvalidInput, "Git retention requires a project")
	}
	tx, err := a.store.Begin(ctx, typed)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	rows, err := tx.Query(ctx, store.Query{SQL: `
		SELECT id, service_id, resource_id, version, metadata->>'repository'
		FROM resource_bindings
		WHERE tenant_id = $1 AND project_id = $2 AND operations ? 'git.read'
		  AND metadata ? 'repository' AND resource_id NOT IN ('admin','git-admin')
		  AND metadata->>'repository' <> 'admin'
		ORDER BY id LIMIT $3`, Args: []any{scope.TenantID, scope.ProjectID, store.MaxQueryLimit + 1}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var repos []api.GitRepository
	for rows.Next() {
		r := api.GitRepository{TenantID: scope.TenantID, ProjectID: scope.ProjectID}
		var version int64
		if err := rows.Scan(&r.BindingID, &r.ServiceID, &r.ResourceID, &version, &r.Repository); err != nil {
			return nil, err
		}
		r.RepositoryBindingVersion = uint64(version)
		if !r.Valid() || len(repos) == store.MaxQueryLimit {
			return nil, fault.New(fault.DependencyUnavailable, "invalid or over-limit Git repository inventory")
		}
		repos = append(repos, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return repos, rows.Close()
}

// One PostgreSQL statement gives every source the same snapshot, including
// the transfer of a thread pin into a turn, admission, or historical revision.
// The execution document wraps snapshot.work_order; turns persist a flat pin.
// A resource's surviving historical references are independent of the current
// binding version. Never resolve a commit by looking at a branch or metadata.
const retainedGitSQL = `
WITH revisions AS (
	SELECT convert_from(data, 'UTF8')::jsonb AS change
	FROM events WHERE tenant_id = $1 AND project_id = $2 AND source_kind = 'shell'
	  AND type IN ('thread.revision.published','thread.revision.adopted','thread.revision.reset')
), pins AS (
	SELECT snapshot #> '{snapshot,work_order}' AS pin
	FROM executions WHERE tenant_id = $1 AND project_id = $2
	  AND (snapshot #>> '{snapshot,work_order,version}' = '2'
	       OR (snapshot #> '{snapshot,work_order}') ? 'base_commit')
	UNION ALL
	SELECT pinned_context FROM turns WHERE tenant_id = $1 AND project_id = $2
	  AND pinned_context ? 'base_commit'
	UNION ALL
	SELECT change->'pin' FROM revisions
), subjects AS (
	SELECT subject FROM verifications v
	WHERE v.tenant_id = $1 AND v.project_id = $2 AND v.resource_id = $3
	  AND v.service_id = $5 AND v.operation = 'git.ref.update'
	  AND (v.created_at >= $6 OR EXISTS (
		SELECT 1 FROM executions e WHERE e.tenant_id = $1 AND e.project_id = $2
		  AND e.id = v.execution_id AND e.state IN ('queued','running')))
	UNION ALL
	SELECT subject FROM approval_decisions
	WHERE tenant_id = $1 AND project_id = $2 AND resource_id = $3 AND operation = 'git.ref.update'
), objects AS (
	SELECT unnest(ARRAY[base_commit,work_commit]) AS oid
	FROM threads WHERE tenant_id = $1 AND project_id = $2 AND repository_resource_id = $3
	  AND repository = $4 AND base_commit IS NOT NULL AND purged_at IS NULL
	UNION ALL
	SELECT unnest(ARRAY[COALESCE(pin->>'base_commit','invalid'),pin->>'work_commit',
	                    pin->>'checkout_commit',pin->>'expected_base'])
	FROM pins WHERE pin->>'repository_resource_id' = $3 AND pin->>'repository' = $4
	UNION ALL
	SELECT unnest(ARRAY[change->>'observed_work_commit', change->>'previous_work_commit'])
	FROM revisions WHERE change #>> '{pin,repository_resource_id}' = $3 AND change #>> '{pin,repository}' = $4
	UNION ALL
	SELECT f->>'value' FROM subjects, jsonb_array_elements(subject->'fields') f
	WHERE f->>'name' IN ('candidate','expected_base') AND f->>'value' !~ '^(0{40}|0{64})$'
)
SELECT DISTINCT oid FROM objects WHERE oid IS NOT NULL AND oid <> ''
UNION ALL
	SELECT 'invalid' WHERE NOT EXISTS (
	SELECT 1 FROM resource_bindings WHERE tenant_id = $1 AND project_id = $2 AND resource_id = $3
	  AND metadata->>'repository' = $4 AND service_id = $5 AND id = $7 AND version = $8 AND operations ? 'git.read')
	OR EXISTS (SELECT 1 FROM pins WHERE NULLIF(pin->>'repository_resource_id','') IS NULL
	           OR NULLIF(pin->>'repository','') IS NULL OR NULLIF(pin->>'base_commit','') IS NULL
	           OR (COALESCE((pin->>'work_revision')::bigint,0) > 0 AND NULLIF(pin->>'work_commit','') IS NULL))
ORDER BY 1 LIMIT $9`

// RetainedRepositoryCommits fails closed on overflow instead of presenting
// the first page of a larger set as authority to delete.
func (a *RetentionStore) RetainedRepositoryCommits(ctx context.Context, repo api.GitRepository, now time.Time) ([]string, error) {
	if ctx == nil || !repo.Valid() || now.IsZero() {
		return nil, fault.New(fault.InvalidInput, "invalid retained Git query")
	}
	typed, err := retentionScope(installation.RetentionScope{TenantID: repo.TenantID, ProjectID: repo.ProjectID})
	if err != nil {
		return nil, err
	}
	window, err := (installation.RetentionPolicy{}).Window(installation.RetentionEvidence)
	if err != nil {
		return nil, err
	}
	tx, err := a.store.Begin(ctx, typed)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	rows, err := tx.Query(ctx, store.Query{SQL: retainedGitSQL, Args: []any{
		repo.TenantID, repo.ProjectID, repo.ResourceID, repo.Repository, repo.ServiceID, now.Add(-window.Duration),
		repo.BindingID, int64(repo.RepositoryBindingVersion), api.MaxGitKeepRefs + 1,
	}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	commits := []string{}
	for rows.Next() {
		var oid string
		if err := rows.Scan(&oid); err != nil {
			return nil, err
		}
		if !coding.ValidOID(oid) || len(commits) == api.MaxGitKeepRefs {
			return nil, fault.New(fault.DependencyUnavailable, "invalid or over-limit retained Git scan")
		}
		commits = append(commits, oid)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return commits, rows.Close()
}
