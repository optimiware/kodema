package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// The following builders only contribute row guards and deltas to a caller's
// complete transaction. Admission, authority, Git proof, action settlement,
// receipts, audit and events belong to the owning operations.

func validateCodingWrite(w Write) error {
	if w.coding {
		return nil
	}
	for name, v := range w.Values {
		switch w.Table {
		case "projects":
			switch name {
			case "coding_defaults_version":
				if w.Insert && (v == int64(1) || v == uint64(1) || v == 1) {
					continue
				}
			case "default_coding_pipeline_id", "default_repository_resource_id", "default_target_ref", "default_agent_service_id":
				if w.Insert && v == nil {
					continue
				}
			default:
				continue
			}
		case "threads":
			switch name {
			case "work_revision":
				if w.Insert && (v == int64(0) || v == uint64(0) || v == 0) {
					continue
				}
			case "repository_resource_id", "work_ref", "summary_ref":
				if w.Insert { // legacy data and trigger topics
					continue
				}
			case "repository_binding_id", "repository_binding_sha256", "repository_binding_version",
				"repository", "target_ref", "base_commit", "work_ref_unborn",
				"work_commit", "work_origin", "work_actor_kind", "work_actor_id", "work_at", "work_execution_id", "work_action_name":
				if w.Insert && v == nil {
					continue
				}
			default:
				continue
			}
		default:
			return nil
		}
		return fault.New(fault.InvalidInput, "coding columns require a guarded continuity change")
	}
	return nil
}

func nullableCodingText(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func ValidCodingDefaults(d tenancy.CodingDefaults) bool {
	return id.Valid(d.DefaultCodingPipelineID) &&
		(d.DefaultRepositoryResourceID == "" || coding.ValidResourceID(d.DefaultRepositoryResourceID)) &&
		(d.DefaultTargetRef == "" || coding.ValidTarget(d.DefaultTargetRef)) &&
		(d.DefaultAgentServiceID == "" || id.Valid(d.DefaultAgentServiceID))
}

// ReplaceCodingDefaults uses scoped presence locks rather than FKs so a
// removed dependency never prevents clearing the tuple. The owner additionally
// guards any definition, binding and agent versions used to authorize a set.
func (u *Unit) ReplaceCodingDefaults(project id.ProjectID, expected uint64, next *tenancy.CodingDefaults) error {
	if expected == 0 || expected >= coding.MaxRevision || !id.Valid(string(project)) {
		return fault.New(fault.InvalidInput, "invalid coding defaults identity or version")
	}
	var d tenancy.CodingDefaults
	if next != nil {
		d = *next
		if !ValidCodingDefaults(d) {
			return fault.New(fault.InvalidInput, "invalid project coding defaults")
		}
		u.Locks = append(u.Locks, Lock{Table: "pipelines", IDs: []string{d.DefaultCodingPipelineID}})
		if d.DefaultRepositoryResourceID != "" {
			u.Locks = append(u.Locks, Lock{Table: "resources", IDs: []string{d.DefaultRepositoryResourceID}, ReferenceOnly: true})
		}
		if d.DefaultAgentServiceID != "" {
			u.Locks = append(u.Locks, Lock{Table: "services", IDs: []string{d.DefaultAgentServiceID}, ReferenceOnly: true})
		}
	}
	guard := map[string]any{"coding_defaults_version": int64(expected)}
	u.Locks = append(u.Locks, Lock{Table: "projects", IDs: []string{string(project)}, Expect: guard})
	u.Writes = append(u.Writes, Write{
		coding: true, Table: "projects", ID: string(project),
		Expect: guard,
		Values: map[string]any{
			"coding_defaults_version":        int64(expected + 1),
			"default_coding_pipeline_id":     nullableCodingText(d.DefaultCodingPipelineID),
			"default_repository_resource_id": nullableCodingText(d.DefaultRepositoryResourceID),
			"default_target_ref":             nullableCodingText(d.DefaultTargetRef),
			"default_agent_service_id":       nullableCodingText(d.DefaultAgentServiceID),
		},
	})
	return nil
}

// WorkExpectation fences the observed binding and publication. A ref rotation
// can leave both revision and commit unchanged. Plan selection is independent:
// consumers pinning a plan must additionally compare plan_revision.
func WorkExpectation(p coding.Pin) map[string]any {
	return map[string]any{
		"repository_binding_id": p.RepositoryBindingID, "repository_binding_sha256": p.RepositoryBindingSHA256[:],
		"repository_resource_id": p.RepositoryResourceID, "repository_binding_version": int64(p.RepositoryBindingVersion),
		"repository": p.Repository, "target_ref": p.TargetRef, "base_commit": p.BaseCommit,
		"work_ref": p.WorkRef, "work_ref_unborn": p.WorkRefUnborn,
		"work_commit": nullableCodingText(p.WorkCommit), "work_revision": int64(p.WorkRevision),
	}
}

// CodingFence ties a pin to the exact resource_bindings row observed by the
// caller. Binding IDs and versions can both be reused after deletion.
type CodingFence struct {
	ThreadID id.ThreadID
	Pin      coding.Pin
	Binding  Row `json:"-"`
}

// observedBinding hashes the typed, scoped row, not a caller-selected path
// or the storage-specific JSONB byte encoding. Preserve list order; JSON
// sorts metadata keys. Keep this v1 representation stable across releases.
func (f CodingFence) observedBinding() (Lock, [32]byte, error) {
	p := f.Pin
	if !p.ValidFor(string(f.ThreadID)) {
		return Lock{}, [32]byte{}, fault.New(fault.VersionConflict, "invalid coding pin")
	}
	return ObserveCodingBinding(f.Binding, p.RepositoryResourceID, p.Repository, p.RepositoryBindingVersion)
}

// ObserveCodingBinding validates an immutable repository identity independently
// of the mutable revision, lease and plan (also used for receipt visibility).
func ObserveCodingBinding(row Row, resourceID, repository string, version uint64) (Lock, [32]byte, error) {
	lock, err := CodingBindingLock(row)
	if err != nil {
		return Lock{}, [32]byte{}, err
	}
	v := row.Values
	identity, _ := v["id"].(string)
	tenant, _ := v["tenant_id"].(string)
	project, _ := v["project_id"].(string)
	service, _ := v["service_id"].(string)
	created, _ := v["created_at"].(time.Time)
	metadata, _ := v["metadata"].([]byte)
	origins, _ := v["origins"].([]byte)
	operations, _ := v["operations"].([]byte)
	events, _ := v["reportable_events"].([]byte)
	var m map[string]string
	var routes, ops, reports []string
	if v["resource_id"] != resourceID || v["version"] != int64(version) ||
		json.Unmarshal(origins, &routes) != nil || json.Unmarshal(operations, &ops) != nil || json.Unmarshal(events, &reports) != nil ||
		json.Unmarshal(metadata, &m) != nil || m["repository"] != repository {
		return Lock{}, [32]byte{}, fault.New(fault.VersionConflict, "coding binding does not match the pin")
	}
	data, err := json.Marshal([]any{"kodema-coding-binding-v1", tenant, project, identity, resourceID,
		version, service, created.UTC(), routes, ops, reports, m})
	if err != nil {
		return Lock{}, [32]byte{}, fault.Wrap(fault.InternalFailure, "cannot fingerprint repository binding", err)
	}
	return lock, sha256.Sum256(data), nil
}

// CodingBindingLock guards the exact observation before a first pin exists
// (configuration and selection) and afterwards. Scope and ID are part of the
// executor's predicate. Compare all other facts even after delete/recreate.
func CodingBindingLock(row Row) (Lock, error) {
	v := row.Values
	identity, _ := v["id"].(string)
	tenant, _ := v["tenant_id"].(string)
	project, _ := v["project_id"].(string)
	service, _ := v["service_id"].(string)
	resource, _ := v["resource_id"].(string)
	version, _ := v["version"].(int64)
	created, _ := v["created_at"].(time.Time)
	metadata, _ := v["metadata"].([]byte)
	origins, _ := v["origins"].([]byte)
	operations, _ := v["operations"].([]byte)
	events, _ := v["reportable_events"].([]byte)
	if row.Table != "resource_bindings" || !id.Valid(identity) || !id.Valid(tenant) || !id.Valid(project) ||
		!id.Valid(service) || !coding.ValidResourceID(resource) || created.IsZero() || version <= 0 || version > coding.MaxRevision ||
		metadata == nil || origins == nil || operations == nil || events == nil {
		return Lock{}, fault.New(fault.VersionConflict, "invalid coding repository binding")
	}
	return Lock{Table: "resource_bindings", IDs: []string{identity}, ExpectVersion: uint64(version),
		Expect: map[string]any{
			"resource_id": resource, "service_id": service, "created_at": created,
			"origins": bytes.Clone(origins), "operations": bytes.Clone(operations),
			"reportable_events": bytes.Clone(events), "metadata": bytes.Clone(metadata),
		}}, nil
}

func (f CodingFence) bindingLock() (Lock, error) {
	lock, digest, err := f.observedBinding()
	if err != nil {
		return Lock{}, err
	}
	if lock.IDs[0] != f.Pin.RepositoryBindingID || digest != f.Pin.RepositoryBindingSHA256 {
		return Lock{}, fault.New(fault.VersionConflict, "coding repository binding changed")
	}
	return lock, nil
}

// ValidateBinding checks an observed row against a relational pin before
// Git access. It confers no authority and never replaces a commit-time guard.
func (f CodingFence) ValidateBinding() error {
	_, err := f.bindingLock()
	return err
}

// Guard pins an existing binding, revision and selected plan for a read-only
// consumer or a subsequent admission. It does not acquire writer ownership.
func (f CodingFence) Guard(u *Unit) error {
	expect := WorkExpectation(f.Pin)
	expect["plan_revision"] = int64(f.Pin.PlanRevision)
	return f.change(u, expect, nil)
}

func (f CodingFence) change(u *Unit, expect, values map[string]any, locks ...Lock) error {
	binding, err := f.bindingLock()
	if err != nil {
		return err
	}
	u.Locks = append(u.Locks, binding, Lock{Table: "threads", IDs: []string{string(f.ThreadID)}, Expect: expect})
	u.Locks = append(u.Locks, locks...)
	if values != nil {
		u.Writes = append(u.Writes, Write{coding: true, Table: "threads", ID: string(f.ThreadID), Expect: expect, Values: values})
	}
	return nil
}

// Bind appends a first binding after the thread insert (if any) in the same
// admission. A legacy summary or partial repository/ref is never promoted.
func (f CodingFence) Bind(u *Unit) error {
	p := f.Pin
	if p.WorkRevision != 0 || p.WorkRef != "refs/heads/work/"+string(f.ThreadID) {
		return fault.New(fault.InvalidInput, "invalid first coding binding")
	}
	binding, digest, err := f.observedBinding()
	if err != nil {
		return err
	}
	p.RepositoryBindingID, p.RepositoryBindingSHA256 = binding.IDs[0], digest
	expect := map[string]any{
		"topic_kind": nil, "topic_key": nil, "repository_resource_id": nil, "work_ref": nil, "summary_ref": nil,
		"repository_binding_id": nil, "repository_binding_sha256": nil,
		"base_commit": nil, "work_revision": int64(0), "work_commit": nil, "work_ref_unborn": nil,
		"plan_revision": int64(p.PlanRevision), "plan_ref": nullableCodingText(p.PlanRef),
	}
	u.Locks = append(u.Locks, binding)
	// A create-and-start can only compare its own new row at write time.
	if !slices.ContainsFunc(u.Writes, func(w Write) bool {
		return w.Table == "threads" && w.ID == string(f.ThreadID) && w.Insert
	}) {
		u.Locks = append(u.Locks, Lock{Table: "threads", IDs: []string{string(f.ThreadID)}, Expect: expect})
	}
	u.Writes = append(u.Writes, Write{coding: true, Table: "threads", ID: string(f.ThreadID), Expect: expect, Values: WorkExpectation(p)})
	return nil
}

type RevisionProducer struct {
	ExecutionID        id.ExecutionID
	ActionID           id.ActionID
	ActionName         id.ActionName
	Actor              coding.Actor
	Commit, SummaryRef string
	At                 time.Time
	ReleaseWriter      bool
}

// Publish contributes only the producer projection. The caller must settle
// this exact action successfully in the same unit, before releasing ownership.
func (f CodingFence) Publish(u *Unit, producer RevisionProducer) error {
	execution := string(producer.ExecutionID)
	if !id.Valid(string(producer.ActionID)) || producer.Commit == f.Pin.CheckoutCommit() {
		return fault.New(fault.InvalidInput, "invalid revision producer or unchanged commit")
	}
	expect := WorkExpectation(f.Pin)
	expect["writer_execution_id"] = execution
	values, err := f.revision(producer, coding.Producer)
	if err != nil {
		return err
	}
	if producer.ReleaseWriter {
		values["writer_execution_id"] = nil
	}
	action := map[string]any{"name": string(producer.ActionName), "execution_id": execution, "kind": "container"}
	locks := []Lock{{Table: "executions", IDs: []string{execution}, Expect: map[string]any{"thread_id": string(f.ThreadID)}},
		{Table: "actions", IDs: []string{string(producer.ActionID)}, Expect: action}}
	if producer.Actor.Kind == "service" {
		action["kind"] = "request"
		encoded, err := json.Marshal(map[string]string{"kind": "service", "service_id": producer.Actor.ID})
		if err != nil {
			return err
		}
		action["request_assignment"] = encoded
		locks = append(locks, Lock{Table: "services", IDs: []string{producer.Actor.ID}})
	}
	return f.change(u, expect, values, locks...)
}

func (f CodingFence) revision(r RevisionProducer, origin string) (map[string]any, error) {
	p := f.Pin
	p.WorkRevision++
	p.WorkCommit, p.WorkRefUnborn, p.SummaryRef = r.Commit, false, r.SummaryRef
	p.WorkExecutionID, p.WorkActionName = string(r.ExecutionID), string(r.ActionName)
	at := r.At.UTC().Truncate(time.Microsecond)
	p.WorkOrigin, p.WorkActor, p.WorkAt = origin, &r.Actor, &at
	if !p.ValidFor(string(f.ThreadID)) {
		return nil, fault.New(fault.InvalidInput, "invalid coding revision")
	}
	return map[string]any{
		"work_revision": int64(p.WorkRevision), "work_commit": p.WorkCommit, "work_ref_unborn": false,
		"work_execution_id": nullableCodingText(p.WorkExecutionID), "work_action_name": nullableCodingText(p.WorkActionName),
		"work_origin": origin, "work_actor_kind": r.Actor.Kind, "work_actor_id": r.Actor.ID, "work_at": at,
		"summary_ref": nullableCodingText(p.SummaryRef),
	}, nil
}

// Adopt records human provenance without inventing a successful execution.
func (f CodingFence) Adopt(u *Unit, lifecycle uint64, human id.PrincipalID, commit string, at time.Time) error {
	if !f.Pin.WorkRefUnborn && commit == f.Pin.WorkCommit {
		return fault.New(fault.InvalidInput, "adoption requires a different tip")
	}
	values, err := f.revision(RevisionProducer{Actor: coding.Actor{Kind: "human", ID: string(human)}, Commit: commit, At: at}, coding.Adoption)
	if err != nil {
		return err
	}
	return f.repair(u, lifecycle, values)
}

// Reset rotates only the lease, retaining even a nonzero published revision.
func (f CodingFence) Reset(u *Unit, lifecycle uint64, ref string) error {
	next := f.Pin
	next.WorkRef, next.WorkRefUnborn = ref, true
	if ref == f.Pin.WorkRef || !strings.HasPrefix(ref, "refs/heads/work/recovery.") || !next.ValidFor(string(f.ThreadID)) {
		return fault.New(fault.InvalidInput, "invalid replacement work ref")
	}
	return f.repair(u, lifecycle, map[string]any{"work_ref": ref, "work_ref_unborn": true})
}

func (f CodingFence) repair(u *Unit, lifecycle uint64, values map[string]any) error {
	if lifecycle == 0 || lifecycle >= coding.MaxRevision {
		return fault.New(fault.InvalidInput, "invalid repair lifecycle version")
	}
	expect := WorkExpectation(f.Pin)
	expect["lifecycle_version"] = int64(lifecycle)
	expect["writer_execution_id"], expect["purged_at"], expect["state"] = nil, nil, "open"
	values["lifecycle_version"] = int64(lifecycle + 1)
	return f.change(u, expect, values)
}
