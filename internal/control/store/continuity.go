package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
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
	denied := func() error {
		return fault.New(fault.InvalidInput, "coding columns require a guarded continuity change")
	}
	// Legacy threads and push topics may carry these fields at creation.
	if w.Table == "threads" && !w.Insert {
		for _, name := range []string{"repository_resource_id", "work_ref", "summary_ref"} {
			if _, set := w.Values[name]; set {
				return denied()
			}
		}
	}
	for _, field := range codingColumns[w.Table] {
		value, set := w.Values[field.Name]
		if !set {
			continue
		}
		if !w.Insert {
			return denied()
		}
		// A generic insert can only supply the original SQL defaults.
		switch field.Default {
		case "0":
			if value != 0 && value != int64(0) && value != uint64(0) {
				return denied()
			}
		case "1":
			if value != 1 && value != int64(1) && value != uint64(1) {
				return denied()
			}
		default:
			if !field.Nullable || value != nil {
				return denied()
			}
		}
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
	u.codingChange("projects", string(project), guard, map[string]any{
		"coding_defaults_version":        int64(expected + 1),
		"default_coding_pipeline_id":     nullableCodingText(d.DefaultCodingPipelineID),
		"default_repository_resource_id": nullableCodingText(d.DefaultRepositoryResourceID),
		"default_target_ref":             nullableCodingText(d.DefaultTargetRef),
		"default_agent_service_id":       nullableCodingText(d.DefaultAgentServiceID),
	}, false)
	return nil
}

// A guarded change compares the same columns at lock and write time.
// A create-and-start must compare its own insert only at write time.
func (u *Unit) codingChange(table, key string, expect, values map[string]any, inserted bool) {
	if !inserted {
		u.Locks = append(u.Locks, Lock{Table: table, IDs: []string{key}, Expect: expect})
	}
	if values != nil {
		u.Writes = append(u.Writes, Write{coding: true, Table: table, ID: key, Expect: expect, Values: values})
	}
}

// WorkExpectation fences the observed binding and publication. A ref rotation
// can leave both revision and commit unchanged. Plan selection is independent:
// consumers pinning a plan must additionally compare plan_revision.
func WorkExpectation(p coding.Pin) map[string]any {
	expect := RevisionExpectation(p)
	expect["repository_binding_id"] = p.RepositoryBindingID
	expect["repository_binding_sha256"] = p.RepositoryBindingSHA256[:]
	return expect
}

// RevisionExpectation is the public tuple used by checks, reviews and delivery.
// Writes additionally require the private binding identity in WorkExpectation.
func RevisionExpectation(p coding.Pin) map[string]any {
	return map[string]any{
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

// DecodeBinding decodes the same typed fields for selection and revision guards.
// Eligibility belongs to the consumer, not to the storage codec.
func (row Row) DecodeBinding() (resource.Binding, error) {
	v := row.Values
	var invalid bool
	text := func(column string) string {
		value, ok := v[column].(string)
		invalid = invalid || !ok
		return value
	}
	version, ok := v["version"].(int64)
	if n, isInt := v["version"].(int); isInt {
		version, ok = int64(n), true
	}
	b := resource.Binding{
		ID: resource.BindingID(text("id")), ResourceID: resource.ResourceID(text("resource_id")),
		Scope:            tenancy.Scope{TenantID: id.TenantID(text("tenant_id")), ProjectID: id.ProjectID(text("project_id"))},
		EnforcingService: service.ServiceID(text("service_id")), Version: uint64(version),
	}
	if invalid || !ok || version < 0 {
		return resource.Binding{}, fault.New(fault.InternalFailure, "invalid stored binding identity")
	}
	for _, field := range []struct {
		name   string
		target any
	}{
		{"origins", &b.TrustedOrigins}, {"operations", &b.Operations},
		{"reportable_events", &b.ReportableEvents}, {"metadata", &b.Metadata},
	} {
		raw, _ := v[field.name].([]byte)
		if err := json.Unmarshal(raw, field.target); err != nil {
			return resource.Binding{}, fault.Wrap(fault.InternalFailure, "invalid stored binding "+field.name, err)
		}
	}
	return b, nil
}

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
	lock, b, err := codingBinding(row)
	if err != nil {
		return Lock{}, [32]byte{}, err
	}
	if string(b.ResourceID) != resourceID || b.Version != version || b.Metadata["repository"] != repository {
		return Lock{}, [32]byte{}, fault.New(fault.VersionConflict, "coding binding does not match the pin")
	}
	// Keep the v1 fingerprint stable: typed lists preserve order and JSON
	// sorts metadata keys regardless of the database's JSONB representation.
	created := lock.Expect["created_at"].(time.Time)
	data, err := json.Marshal([]any{"kodema-coding-binding-v1", b.Scope.TenantID, b.Scope.ProjectID, b.ID, b.ResourceID,
		b.Version, b.EnforcingService, created.UTC(), b.TrustedOrigins, b.Operations, b.ReportableEvents, b.Metadata})
	if err != nil {
		return Lock{}, [32]byte{}, fault.Wrap(fault.InternalFailure, "cannot fingerprint repository binding", err)
	}
	return lock, sha256.Sum256(data), nil
}

// CodingBindingLock guards the exact observation before a first pin exists
// (configuration and selection) and afterwards. Scope and ID are part of the
// executor's predicate. Compare all other facts even after delete/recreate.
func CodingBindingLock(row Row) (Lock, error) {
	lock, _, err := codingBinding(row)
	return lock, err
}

func codingBinding(row Row) (Lock, resource.Binding, error) {
	b, err := row.DecodeBinding()
	created, _ := row.Values["created_at"].(time.Time)
	_, storedVersion := row.Values["version"].(int64)
	if err != nil || row.Table != "resource_bindings" || !storedVersion || !id.Valid(string(b.ID)) || !id.Valid(string(b.Scope.TenantID)) ||
		!id.Valid(string(b.Scope.ProjectID)) || !id.Valid(string(b.EnforcingService)) || !coding.ValidResourceID(string(b.ResourceID)) ||
		created.IsZero() || b.Version == 0 || b.Version > coding.MaxRevision {
		return Lock{}, resource.Binding{}, fault.New(fault.VersionConflict, "invalid coding repository binding")
	}
	expect := map[string]any{"resource_id": string(b.ResourceID), "service_id": string(b.EnforcingService), "created_at": created}
	for _, name := range []string{"origins", "operations", "reportable_events", "metadata"} {
		expect[name] = bytes.Clone(row.Values[name].([]byte))
	}
	return Lock{Table: row.Table, IDs: []string{string(b.ID)}, ExpectVersion: b.Version, Expect: expect}, b, nil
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
	return f.change(u, nil, nil)
}

func (f CodingFence) change(u *Unit, extra, values map[string]any, locks ...Lock) error {
	binding, err := f.bindingLock()
	if err != nil {
		return err
	}
	expect := WorkExpectation(f.Pin)
	maps.Copy(expect, extra)
	u.Locks = append(u.Locks, binding)
	f.apply(u, expect, values, false)
	u.Locks = append(u.Locks, locks...)
	return nil
}

func (f CodingFence) apply(u *Unit, expect, values map[string]any, inserted bool) {
	expect["plan_revision"], expect["plan_ref"] = int64(f.Pin.PlanRevision), nullableCodingText(f.Pin.PlanRef)
	u.codingChange("threads", string(f.ThreadID), expect, values, inserted)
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
	}
	u.Locks = append(u.Locks, binding)
	inserted := slices.ContainsFunc(u.Writes, func(w Write) bool {
		return w.Table == "threads" && w.ID == string(f.ThreadID) && w.Insert
	})
	f.apply(u, expect, WorkExpectation(p), inserted)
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
func (f CodingFence) Publish(u *Unit, producer RevisionProducer) (coding.Pin, error) {
	execution := string(producer.ExecutionID)
	if !id.Valid(string(producer.ActionID)) || producer.Commit == f.Pin.CheckoutCommit() {
		return coding.Pin{}, fault.New(fault.InvalidInput, "invalid revision producer or unchanged commit")
	}
	next, values, err := f.revision(producer, coding.Producer)
	if err != nil {
		return coding.Pin{}, err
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
			return coding.Pin{}, err
		}
		action["request_assignment"] = encoded
		locks = append(locks, Lock{Table: "services", IDs: []string{producer.Actor.ID}})
	}
	return next, f.change(u, map[string]any{"writer_execution_id": execution}, values, locks...)
}

// Derive the event/receipt pin and the relational update from one transition.
func (f CodingFence) revision(r RevisionProducer, origin string) (coding.Pin, map[string]any, error) {
	p := f.Pin
	p.WorkRevision++
	p.WorkCommit, p.WorkRefUnborn, p.SummaryRef = r.Commit, false, r.SummaryRef
	p.WorkExecutionID, p.WorkActionName = string(r.ExecutionID), string(r.ActionName)
	at := r.At.UTC().Truncate(time.Microsecond)
	p.WorkOrigin, p.WorkActor, p.WorkAt = origin, &r.Actor, &at
	if !p.ValidFor(string(f.ThreadID)) {
		return coding.Pin{}, nil, fault.New(fault.InvalidInput, "invalid coding revision")
	}
	return p, map[string]any{
		"work_revision": int64(p.WorkRevision), "work_commit": p.WorkCommit, "work_ref_unborn": false,
		"work_execution_id": nullableCodingText(p.WorkExecutionID), "work_action_name": nullableCodingText(p.WorkActionName),
		"work_origin": origin, "work_actor_kind": r.Actor.Kind, "work_actor_id": r.Actor.ID, "work_at": at,
		"summary_ref": nullableCodingText(p.SummaryRef),
	}, nil
}

// Adopt records human provenance without inventing a successful execution.
func (f CodingFence) Adopt(u *Unit, lifecycle uint64, human id.PrincipalID, commit string, at time.Time) (coding.Pin, error) {
	if !f.Pin.WorkRefUnborn && commit == f.Pin.WorkCommit {
		return coding.Pin{}, fault.New(fault.InvalidInput, "adoption requires a different tip")
	}
	next, values, err := f.revision(RevisionProducer{Actor: coding.Actor{Kind: "human", ID: string(human)}, Commit: commit, At: at}, coding.Adoption)
	if err != nil {
		return coding.Pin{}, err
	}
	return next, f.repair(u, lifecycle, values)
}

// Reset rotates only the lease, retaining even a nonzero published revision.
func (f CodingFence) Reset(u *Unit, lifecycle uint64, ref string) (coding.Pin, error) {
	next := f.Pin
	next.WorkRef, next.WorkRefUnborn = ref, true
	if ref == f.Pin.WorkRef || !strings.HasPrefix(ref, "refs/heads/work/recovery.") || !next.ValidFor(string(f.ThreadID)) {
		return coding.Pin{}, fault.New(fault.InvalidInput, "invalid replacement work ref")
	}
	return next, f.repair(u, lifecycle, map[string]any{"work_ref": next.WorkRef, "work_ref_unborn": next.WorkRefUnborn})
}

func (f CodingFence) repair(u *Unit, lifecycle uint64, values map[string]any) error {
	if lifecycle == 0 || lifecycle >= coding.MaxRevision {
		return fault.New(fault.InvalidInput, "invalid repair lifecycle version")
	}
	expect := map[string]any{"lifecycle_version": int64(lifecycle), "writer_execution_id": nil, "purged_at": nil, "state": "open"}
	values["lifecycle_version"] = int64(lifecycle + 1)
	return f.change(u, expect, values)
}
