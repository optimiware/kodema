package retention

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/turn"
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
	for count := 0; rows.Next(); count++ {
		if count == store.MaxQueryLimit {
			return nil, invalidInventory()
		}
		r := api.GitRepository{TenantID: scope.TenantID, ProjectID: scope.ProjectID}
		var version int64
		if err := rows.Scan(&r.BindingID, &r.ServiceID, &r.ResourceID, &version, &r.Repository); err != nil {
			return nil, err
		}
		r.RepositoryBindingVersion = uint64(version)
		// A manual binding can have unusable path metadata. It cannot
		// authorize a sweep; its evidence still needs the additive pass.
		if !coding.ValidRepository(r.Repository) {
			continue
		}
		if !r.Valid() {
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
WHERE tenant_id=$1 AND project_id=$2 AND (id LIKE 'ct1-%' OR id LIKE 'rt1-%' OR pinned_context ? 'base_commit')
UNION ALL
SELECT 'revision',subject_id,convert_from(data,'UTF8'),type FROM events
WHERE tenant_id=$1 AND project_id=$2 AND source_kind='shell'
  AND type IN ('thread.revision.published','thread.revision.adopted','thread.revision.reset')
UNION ALL
SELECT 'approval',coalesce(resource_id,''),subject::text,'' FROM approval_decisions
WHERE tenant_id=$1 AND project_id=$2 AND operation='git.ref.update'
UNION ALL
SELECT 'report',e.subject_id,coalesce(b.id,''),coalesce(v.subject::text,'')
FROM events e
LEFT JOIN verifications v ON v.tenant_id=e.tenant_id AND v.project_id=e.project_id
  AND v.id=e.causation_id AND v.service_id=e.source_principal AND v.resource_id=e.subject_id
  AND v.operation='git.ref.update' AND v.result='approved'
LEFT JOIN resource_bindings b ON b.tenant_id=v.tenant_id AND b.project_id=v.project_id
  AND b.resource_id=v.resource_id AND b.service_id=v.service_id AND b.id=v.binding_id
  -- subject_version is observed at report time. A delayed report may
  -- already describe a new path; the verification has no version column.
  AND b.version=1 AND e.subject_version=1 AND b.created_at<=v.created_at
WHERE e.tenant_id=$1 AND e.project_id=$2 AND e.type='resource.verified'
  AND e.report_type='git.ref.updated' AND e.source_kind='service' AND e.subject_id NOT IN ('admin','git-admin')
UNION ALL
SELECT DISTINCT 'attempt',v.resource_id,coalesce(b.id,''),f->>'value'
FROM verifications v
LEFT JOIN resource_bindings b ON b.tenant_id=v.tenant_id AND b.project_id=v.project_id
  AND b.resource_id=v.resource_id AND b.service_id=v.service_id AND b.id=v.binding_id
  AND b.version=1 AND b.created_at<=v.created_at
CROSS JOIN LATERAL jsonb_array_elements(v.subject->'fields') f
WHERE v.tenant_id=$1 AND v.project_id=$2 AND v.operation='git.ref.update'
  AND v.resource_id NOT IN ('admin','git-admin')
  AND f->>'name' IN ('candidate','expected_base') AND NOT ` + linkedGitReport + `
  AND (v.created_at >= $3 OR EXISTS (
    SELECT 1 FROM executions e WHERE e.tenant_id=$1 AND e.project_id=$2
      AND e.id=v.execution_id AND e.state IN ('queued','running')))
LIMIT $4`

type GitPins struct {
	Required, Attempts []string
}

// GitProject separates project-authoritative pins from tenant-relative
// script paths and historical evidence whose original binding is unknown.
type GitProject struct {
	Scope            installation.RetentionScope
	Repositories     map[api.GitRepository]GitPins
	Scripts          map[string][]string
	Unmapped         []string
	UnmappedReport   bool
	UnmappedApproval bool
}

// ResolveScripts joins only tenant-relative script paths, after each project
// was independently scanned under its own runtime scope. It never changes a
// resource's owner or lends the consuming project the owner's read grant.
func ResolveScripts(tenant string, projects []*GitProject) error {
	owners := make(map[string]*GitProject)
	byPath := make(map[string]api.GitRepository)
	for _, p := range projects {
		if p == nil || p.Scope.TenantID != tenant || p.Scope.ProjectID == "" {
			return invalidInventory()
		}
		for r := range p.Repositories {
			if r.TenantID != tenant || r.ProjectID != p.Scope.ProjectID || owners[r.Repository] != nil {
				return invalidInventory()
			}
			owners[r.Repository], byPath[r.Repository] = p, r
		}
	}
	for _, p := range projects {
		for path, oids := range p.Scripts {
			owner, r := owners[path], byPath[path]
			if owner == nil {
				return invalidInventory()
			}
			pins := owner.Repositories[r]
			pins.Required = append(pins.Required, oids...)
			slices.Sort(pins.Required)
			pins.Required = slices.Compact(pins.Required)
			pins.Attempts = slices.DeleteFunc(pins.Attempts, func(oid string) bool { _, ok := slices.BinarySearch(pins.Required, oid); return ok })
			if len(pins.Required)+len(pins.Attempts) > api.MaxGitKeepRefs {
				return invalidInventory()
			}
			owner.Repositories[r] = pins
		}
	}
	return nil
}

type gitInventory struct {
	byResource       map[string]api.GitRepository
	byPath           map[string]api.GitRepository
	bindings         map[string]api.GitRepository
	objects          map[api.GitRepository]map[string]bool // true = required
	scripts          map[string]map[string]bool
	unmapped         map[string]bool
	unmappedReport   bool
	unmappedApproval bool
}

func invalidInventory() error {
	return fault.New(fault.DependencyUnavailable, "incomplete or ambiguous Git retention inventory")
}

// RetainedGit must run even for a project with no current bindings. Every
// historical owner must still resolve to the same resource and physical path.
func (a *RetentionStore) RetainedGit(ctx context.Context, scope installation.RetentionScope, repos []api.GitRepository, now time.Time) (*GitProject, error) {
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
		scripts:    make(map[string]map[string]bool),
		unmapped:   make(map[string]bool),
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
	result := &GitProject{Scope: scope, Repositories: make(map[api.GitRepository]GitPins, len(repos)), Scripts: make(map[string][]string),
		UnmappedReport: i.unmappedReport, UnmappedApproval: i.unmappedApproval}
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
		result.Repositories[r] = pins
	}
	for path, objects := range i.scripts {
		for oid := range objects {
			result.Scripts[path] = append(result.Scripts[path], oid)
		}
		slices.Sort(result.Scripts[path])
	}
	for oid := range i.unmapped {
		result.Unmapped = append(result.Unmapped, oid)
	}
	slices.Sort(result.Unmapped)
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

func (i *gitInventory) add(kind, key, body, extra string) bool {
	r := i.byResource[key]
	switch kind {
	case "binding":
		r = i.bindings[key]
		if !coding.ValidRepository(body) {
			// A previously usable row losing its path during the scan
			// invalidates the ticket instead of silently changing owners.
			return r.BindingID == ""
		}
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
		if !coding.ValidOID(extra) {
			return true
		}
		// The legacy verification schema lacks a binding version. Unless
		// this is the original untouched row, the path may have changed.
		if body == "" || r.BindingID != body {
			i.unmapped[extra] = true
			return len(i.unmapped) <= api.MaxGitKeepRefs
		}
		return i.keep(r, false, extra)
	case "report":
		// e.data may be explicit untrusted bytes. Only the causally linked,
		// approved verification can name the applied pair.
		var subject api.Subject
		if extra == "" || json.Unmarshal([]byte(extra), &subject) != nil {
			return false
		}
		for _, field := range subject.Fields {
			if field.Kind != "string" || field.Name != "candidate" && field.Name != "expected_base" || !coding.ValidOID(field.Value) {
				continue
			}
			if body == "" || r.BindingID != body {
				i.unmapped[field.Value] = true
				i.unmappedReport = true
				if len(i.unmapped) > api.MaxGitKeepRefs {
					return false
				}
			} else if !i.keep(r, true, field.Value) {
				return false
			}
		}
		return true
	case "approval":
		var subject definition.Subject
		if json.Unmarshal([]byte(body), &subject) != nil {
			return false
		}
		fields := subject.Fields()
		for _, name := range []string{"candidate", "expected_base"} {
			value := fields[name]
			if value.Kind != definition.SubjectLiteral || !coding.ValidOID(value.Literal) {
				continue
			}
			if r.BindingID == "" {
				i.unmapped[value.Literal] = true
				i.unmappedApproval = true
				if len(i.unmapped) > api.MaxGitKeepRefs {
					return false
				}
			} else if !i.keep(r, true, value.Literal) {
				return false
			}
		}
		return true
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
		// A retention scan must reject the same damaged or downgraded
		// coding snapshots that would prevent a worker from restoring them.
		p, err := turn.DecodePin(turn.TurnID(key), id.ThreadID(extra), []byte(body))
		if err != nil {
			return false
		}
		if strings.HasPrefix(key, turn.CheckoutTurnPrefix) {
			r := i.byResource[p.RepositoryResourceID]
			return r.Repository == p.Repository && i.keep(r, true, p.WorkCommit)
		}
		return i.pin(turn.PinView(p).Pin())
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
				if !coding.ValidOID(mount.Commit) || !coding.ValidRepository(mount.Repository) {
					return false
				}
				if r, local := i.byPath[mount.Repository]; local {
					if !i.keep(r, true, mount.Commit) {
						return false
					}
					continue
				}
				if i.scripts[mount.Repository] == nil {
					i.scripts[mount.Repository] = make(map[string]bool)
				}
				i.scripts[mount.Repository][mount.Commit] = true
				if len(i.scripts[mount.Repository]) > api.MaxGitKeepRefs {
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
	pins, ok := sets.Repositories[repo]
	if !ok || len(sets.Unmapped) != 0 {
		return nil, invalidInventory()
	}
	return pins.Required, nil
}
