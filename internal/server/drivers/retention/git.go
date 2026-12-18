package retention

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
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

// Read every retention family and the binding inventory in one statement.
// Historical sources are deliberately not inner-joined to current bindings:
// an orphan must block deletion after a physical path changes ownership.
const retainedGitSQL = `
SELECT 'binding',id,metadata->>'repository',jsonb_build_array(service_id,resource_id,version)::text
FROM resource_bindings WHERE tenant_id=$1 AND project_id=$2 AND operations ? 'git.read'
  AND metadata ? 'repository' AND resource_id NOT IN ('admin','git-admin') AND metadata->>'repository'<>'admin'
UNION ALL
SELECT 'thread',repository_resource_id,repository,unnest(ARRAY[base_commit,coalesce(work_commit,'')])
FROM threads WHERE tenant_id=$1 AND project_id=$2 AND base_commit IS NOT NULL AND purged_at IS NULL
UNION ALL
SELECT 'execution',coalesce(e.thread_id,''),e.snapshot::text,coalesce((
  SELECT jsonb_agg(jsonb_build_object('index',a.index,'name',a.name,'kind',a.kind,'outputs',a.outputs))
  FROM actions a WHERE a.tenant_id=$1 AND a.project_id=$2 AND a.execution_id=e.id AND a.state='succeeded'
    AND (a.kind='container' OR a.request_decision='pass')
),'[]'::jsonb)::text
FROM executions e WHERE e.tenant_id=$1 AND e.project_id=$2 AND (
  e.snapshot->>'version'='2' OR e.snapshot #>> '{snapshot,work_order,version}'='2'
  OR e.snapshot ? 'trigger' OR jsonb_path_exists(e.snapshot,'$.actions[*].container.scripts')
  OR jsonb_path_exists(e.snapshot,'$.actions[*].publishes_revision'))
UNION ALL
SELECT 'turn',id,pinned_context::text,thread_id FROM turns
WHERE tenant_id=$1 AND project_id=$2 AND (id LIKE 'ct1-%' OR pinned_context ? 'base_commit')
UNION ALL
SELECT 'revision',subject_id,convert_from(data,'UTF8'),type FROM events
WHERE tenant_id=$1 AND project_id=$2 AND source_kind='shell'
  AND type IN ('thread.revision.published','thread.revision.adopted','thread.revision.reset')
UNION ALL
SELECT 'approval',resource_id,subject::text,'' FROM approval_decisions
WHERE tenant_id=$1 AND project_id=$2 AND operation='git.ref.update'
UNION ALL
SELECT DISTINCT 'attempt',v.resource_id,v.service_id,f->>'value'
FROM verifications v, jsonb_array_elements(v.subject->'fields') f
WHERE v.tenant_id=$1 AND v.project_id=$2 AND v.operation='git.ref.update'
  AND f->>'name' IN ('candidate','expected_base')
  AND (v.created_at >= $3 OR EXISTS (
    SELECT 1 FROM executions e WHERE e.tenant_id=$1 AND e.project_id=$2
      AND e.id=v.execution_id AND e.state IN ('queued','running')))
LIMIT $4`

type GitPins struct {
	Required, Attempts []string
}

type gitInventory struct {
	byResource map[string]api.GitRepository
	byPath     map[string]api.GitRepository
	bindings   map[string]api.GitRepository
	objects    map[api.GitRepository]map[string]bool // true = required
}

func invalidInventory() error {
	return fault.New(fault.DependencyUnavailable, "incomplete or ambiguous Git retention inventory")
}

// RetainedGit must run even for a project with no current bindings. Every
// historical owner must still resolve to the same resource and physical path.
func (a *RetentionStore) RetainedGit(ctx context.Context, scope installation.RetentionScope, repos []api.GitRepository, now time.Time) (map[api.GitRepository]GitPins, error) {
	if ctx == nil || now.IsZero() {
		return nil, fault.New(fault.InvalidInput, "invalid retained Git query")
	}
	typed, err := retentionScope(scope)
	if err != nil || !typed.ProjectScoped() {
		return nil, invalidInventory()
	}
	i := gitInventory{
		byResource: make(map[string]api.GitRepository),
		byPath:     make(map[string]api.GitRepository),
		bindings:   make(map[string]api.GitRepository),
		objects:    make(map[api.GitRepository]map[string]bool),
	}
	for _, r := range repos {
		if !r.Valid() || r.TenantID != scope.TenantID || r.ProjectID != scope.ProjectID || i.byPath[r.Repository].BindingID != "" || i.byResource[r.ResourceID].BindingID != "" {
			return nil, invalidInventory()
		}
		i.byResource[r.ResourceID], i.byPath[r.Repository], i.bindings[r.BindingID] = r, r, r
		i.objects[r] = map[string]bool{}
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
	const maxSources = 65536
	rows, err := tx.Query(ctx, store.Query{SQL: retainedGitSQL, Args: []any{
		scope.TenantID, scope.ProjectID, now.Add(-window.Duration), maxSources + 1,
	}})
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	for count := 0; rows.Next(); count++ {
		var kind, key, body, extra string
		if err := rows.Scan(&kind, &key, &body, &extra); err != nil {
			return nil, err
		}
		if count == maxSources || !i.add(kind, key, body, extra) {
			return nil, invalidInventory()
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if len(i.bindings) != 0 {
		return nil, invalidInventory()
	}
	result := make(map[api.GitRepository]GitPins, len(repos))
	for r, objects := range i.objects {
		pins := GitPins{Required: []string{}}
		for oid, required := range objects {
			if required {
				pins.Required = append(pins.Required, oid)
			} else {
				pins.Attempts = append(pins.Attempts, oid)
			}
		}
		slices.Sort(pins.Required)
		slices.Sort(pins.Attempts)
		result[r] = pins
	}
	return result, nil
}

func (i gitInventory) keep(r api.GitRepository, required bool, oids ...string) bool {
	set := i.objects[r]
	if set == nil {
		return false
	}
	for _, oid := range oids {
		if oid == "" {
			continue
		}
		if !coding.ValidOID(oid) {
			return false
		}
		set[oid] = required || set[oid]
	}
	return len(set) <= api.MaxGitKeepRefs
}

func (i gitInventory) add(kind, key, body, extra string) bool {
	r := i.byResource[key]
	switch kind {
	case "binding":
		r = i.bindings[key]
		var values []any
		if json.Unmarshal([]byte(extra), &values) != nil || len(values) != 3 || r.Repository != body ||
			values[0] != r.ServiceID || values[1] != r.ResourceID || values[2] != float64(r.RepositoryBindingVersion) {
			return false
		}
		delete(i.bindings, key)
		return true
	case "thread":
		return r.Repository == body && i.keep(r, true, extra)
	case "attempt":
		if r.ServiceID != body || !coding.ValidOID(extra) {
			return true
		}
		return i.keep(r, false, extra)
	case "approval":
		var subject definition.Subject
		if json.Unmarshal([]byte(body), &subject) != nil {
			return false
		}
		fields := subject.Fields()
		candidate, base := fields["candidate"], fields["expected_base"]
		if candidate.Kind != definition.SubjectLiteral || !coding.ValidOID(candidate.Literal) || base.Kind != definition.SubjectLiteral {
			return false
		}
		return i.keep(r, true, candidate.Literal, nonNullOID(base.Literal))
	case "revision":
		var change api.RevisionChange
		if json.Unmarshal([]byte(body), &change) != nil || change.Validate() != nil || change.ThreadID != key || extra != "thread.revision."+change.Kind {
			return false
		}
		var observed string
		if change.ObservedWorkCommit != nil {
			observed = *change.ObservedWorkCommit
		}
		return i.pin(&change.Pin, change.PreviousWorkCommit, observed)
	case "turn":
		var p api.TurnPinnedContext
		raw := jsontext.Value(body)
		if json.Unmarshal(raw, &p) != nil || p.Pin() == nil {
			return false
		}
		if strings.HasPrefix(key, "ct1-") {
			if raw.Canonicalize() != nil {
				return false
			}
			digest := sha256.Sum256(raw)
			event, ok := strings.CutSuffix(strings.TrimPrefix(key, "ct1-"), "-"+hex.EncodeToString(digest[:16]))
			if !ok || !id.Valid(event) {
				return false
			}
		}
		var internal coding.Pin
		if json.Unmarshal(raw, &internal) != nil || !internal.ValidFor(extra) {
			return false
		}
		return i.pin(p.Pin())
	case "execution":
		return i.execution(key, body, extra)
	}
	return false
}

func nonNullOID(oid string) string {
	if (len(oid) == 40 || len(oid) == 64) && strings.Trim(oid, "0") == "" {
		return ""
	}
	return oid
}

func (i gitInventory) pin(p *api.CodingPin, extra ...string) bool {
	if p == nil || p.Validate() != nil {
		return false
	}
	r := i.byResource[p.RepositoryResourceID]
	return r.Repository == p.Repository && i.keep(r, true, p.BaseCommit, p.CheckoutCommit, p.WorkCommit) && i.keep(r, true, extra...)
}

func (i gitInventory) execution(threadID, body, successes string) bool {
	doc, err := snapshotdoc.Decode([]byte(body))
	if err != nil {
		return false
	}
	if tr := doc.Trigger; tr != nil {
		if !coding.ValidOID(tr.Commit) || !i.keep(i.byResource[tr.Repository], true, tr.Commit, nonNullOID(tr.PreviousCommit)) {
			return false
		}
	}
	var succeeded []struct {
		Index      int
		Name, Kind string
		Outputs    map[string]string
	}
	if json.Unmarshal([]byte(successes), &succeeded) != nil {
		return false
	}
	order := doc.Snapshot.WorkOrder
	if order != nil && order.Version == 2 {
		if order.ThreadID != threadID || !i.pin(order.Pin(), order.ExpectedBase) {
			return false
		}
	}
	for _, a := range doc.Actions {
		if a.Container != nil {
			for _, mount := range a.Container.Scripts {
				if !coding.ValidOID(mount.Commit) || !i.keep(i.byPath[mount.Repository], true, mount.Commit) {
					return false
				}
			}
		}
		if a.PublishesRevision == nil {
			continue
		}
		for _, done := range succeeded {
			if done.Index != a.Index {
				continue
			}
			oid := done.Outputs[a.PublishesRevision.Commit]
			if done.Name != string(a.Name) || done.Kind != string(a.Kind) || !coding.ValidOID(oid) || order == nil || order.CodingRevision == nil || len(oid) != len(order.BaseCommit) || !i.pin(order.Pin(), oid) {
				return false
			}
		}
	}
	return true
}

// RetainedRepositoryCommits is a read-only projection. The destructive
// sweep consumes the full inventory and keeps attempts separate.
func (a *RetentionStore) RetainedRepositoryCommits(ctx context.Context, repo api.GitRepository, now time.Time) ([]string, error) {
	if !repo.Valid() {
		return nil, invalidInventory()
	}
	scope := installation.RetentionScope{TenantID: repo.TenantID, ProjectID: repo.ProjectID}
	repos, err := a.GitRepositories(ctx, scope)
	if err != nil {
		return nil, err
	}
	sets, err := a.RetainedGit(ctx, scope, repos, now)
	if err != nil {
		return nil, err
	}
	pins, ok := sets[repo]
	if !ok {
		return nil, invalidInventory()
	}
	return pins.Required, nil
}
