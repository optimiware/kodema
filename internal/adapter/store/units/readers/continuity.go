package readers

import (
	"context"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// ProjectFromRow is shared by single-project and project list reads. Defaults
// remain visible even when the referenced pipeline or binding no longer exists.
func ProjectFromRow(row store.Row) (tenancy.Project, error) {
	c := columns{row: row}
	project := tenancy.Project{
		ID: id.ProjectID(c.text("id")), TenantID: id.TenantID(c.text("tenant_id")),
		Name: c.text("name"), Version: c.number("version", 0),
		CodingDefaultsVersion: c.number("coding_defaults_version", 1),
	}
	d := tenancy.CodingDefaults{
		DefaultCodingPipelineID:     c.text("default_coding_pipeline_id"),
		DefaultRepositoryResourceID: c.text("default_repository_resource_id"),
		DefaultTargetRef:            c.text("default_target_ref"),
		DefaultAgentServiceID:       c.text("default_agent_service_id"),
	}
	if d != (tenancy.CodingDefaults{}) {
		project.CodingDefaults = &d
	}
	if c.err != nil || project.Validate() != nil || project.Version == 0 ||
		project.CodingDefaultsVersion == 0 || project.CodingDefaultsVersion > coding.MaxRevision ||
		(project.CodingDefaults != nil && !store.ValidCodingDefaults(d)) {
		return tenancy.Project{}, fault.New(fault.InternalFailure, "invalid stored project")
	}
	return project, nil
}

// CodingPin only uses relational thread columns. In particular, none of the
// legacy context strings are evidence of a checkout or a published SHA.
func CodingPin(row store.Row) (coding.Pin, error) {
	c := columns{row: row}
	p := coding.Pin{
		RepositoryResourceID: c.text("repository_resource_id"),
		WorkRef:              c.text("work_ref"),
		PlanRef:              c.text("plan_ref"), PlanRevision: c.number("plan_revision", 0),
		SummaryRef: c.text("summary_ref"), WorkRevision: c.number("work_revision", 0),
	}
	if c.err != nil {
		return coding.Pin{}, c.err
	}
	if row.Values["base_commit"] == nil && p.WorkRevision == 0 {
		for _, column := range []string{"repository_binding_id", "repository_binding_sha256", "repository_binding_version", "repository", "target_ref", "work_ref_unborn",
			"work_commit", "work_actor_kind", "work_actor_id", "work_at", "work_origin", "work_execution_id", "work_action_name"} {
			if row.Values[column] != nil {
				return coding.Pin{}, fault.New(fault.InternalFailure, "partial stored coding pin")
			}
		}
		return p, nil
	}
	p.RepositoryBindingID = c.text("repository_binding_id")
	digest, _ := row.Values["repository_binding_sha256"].([]byte)
	if !id.Valid(p.RepositoryBindingID) || len(digest) != len(p.RepositoryBindingSHA256) {
		return coding.Pin{}, fault.New(fault.InternalFailure, "invalid stored coding binding identity")
	}
	copy(p.RepositoryBindingSHA256[:], digest)
	p.RepositoryBindingVersion = c.number("repository_binding_version", 0)
	p.Repository = c.text("repository")
	p.TargetRef = c.text("target_ref")
	p.BaseCommit = c.text("base_commit")
	p.WorkCommit = c.text("work_commit")
	p.WorkOrigin = c.text("work_origin")
	p.WorkExecutionID = c.text("work_execution_id")
	p.WorkActionName = c.text("work_action_name")
	if row.Values["work_actor_kind"] != nil || row.Values["work_actor_id"] != nil {
		p.WorkActor = &coding.Actor{Kind: c.text("work_actor_kind"), ID: c.text("work_actor_id")}
	}
	if row.Values["work_at"] != nil {
		at, err := rowTime(row, "work_at")
		if err != nil {
			return coding.Pin{}, err
		}
		at = at.UTC()
		p.WorkAt = &at
	}
	var err error
	p.WorkRefUnborn, err = rowBool(row, "work_ref_unborn")
	if err != nil || !p.ValidFor(c.text("id")) || c.err != nil || row.Values["topic_kind"] != nil {
		return coding.Pin{}, fault.New(fault.InternalFailure, "invalid stored coding pin")
	}
	return p, nil
}

// ReadCodingFence loads the original binding by ID for an authorized caller
// before external observation. Never resolve by resource or fall back to a
// different service. Use the returned fence in the eventual commit unit too.
// Ordinary thread reads intentionally do not require this binding to exist.
func ReadCodingFence(ctx context.Context, db store.Executor, scope tenancy.Scope, threadID id.ThreadID) (store.CodingFence, error) {
	row, err := db.Read(ctx, scope, "threads", string(threadID))
	if err != nil {
		return store.CodingFence{}, err
	}
	pin, err := CodingPin(row)
	if err != nil {
		return store.CodingFence{}, err
	}
	if pin.RepositoryBindingID == "" {
		return store.CodingFence{}, fault.New(fault.VersionConflict, "thread has no coding binding")
	}
	binding, err := db.Read(ctx, scope, "resource_bindings", pin.RepositoryBindingID)
	if err != nil {
		return store.CodingFence{}, err
	}
	f := store.CodingFence{ThreadID: threadID, Pin: pin, Binding: binding}
	if err := f.ValidateBinding(); err != nil {
		return store.CodingFence{}, err
	}
	return f, nil
}

// Older memory fixtures may omit nullable columns and SQL defaults.
type columns struct {
	row store.Row
	err error
}

func (c *columns) text(name string) string {
	if c.err != nil || c.row.Values[name] == nil {
		return ""
	}
	var v string
	v, c.err = rowString(c.row, name)
	return v
}

func (c *columns) number(name string, fallback uint64) uint64 {
	if _, ok := c.row.Values[name]; c.err != nil || !ok {
		return fallback
	}
	var v uint64
	v, c.err = rowUint(c.row, name)
	return v
}
