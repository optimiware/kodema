// Package workpush translates one admitted producer into transactional guards
// shared by sandbox creation and the enforcing service's pre-receive check.
package workpush

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type Reservation struct {
	Lease                          api.VerifiedWorkPush
	ResourceID, BindingID, WorkRef string
	ParentVersion                  uint64
	Locks                          []store.Lock
}

func denied() error {
	return fault.New(fault.Forbidden, "no active work producer for this attempt")
}

// Fence the version authenticated by the credential resolver, not the latest
// version we happened to read. The parent of a child push need not itself have
// a workload token (it is waiting for a service response).
func credentialLock(row store.Row, actor identity.Principal) (store.Lock, error) {
	nonce, _ := row.Values["token_nonce"].([]byte)
	version, _ := row.Values["version"].(int64)
	key, _ := row.Values["id"].(string)
	if version <= 0 || uint64(version) != actor.Version || len(nonce) != 32 || key == "" {
		return store.Lock{}, denied()
	}
	return store.Lock{Table: row.Table, IDs: []string{key}, ExpectVersion: actor.Version,
		Expect: map[string]any{"token_nonce": nonce}, Deadline: &store.DeadlineGuard{Column: "token_expires_at"}}, nil
}

// Guard resolves the locator only in authenticated scope. The execution
// version also fences cancellation and replacement of the assigned child.
func Guard(ctx context.Context, db store.Executor, scope tenancy.Scope, a api.WorkAttempt, actor identity.Principal, action id.ActionID) (Reservation, error) {
	return guard(ctx, db, scope, a, actor, action, false)
}

// Settlement guards the current action version, not the original push
// version. A stopped container no longer needs a bearer; its staged output
// and original applied attempt are independently checked by the caller.
func Settlement(ctx context.Context, db store.Executor, scope tenancy.Scope, a api.WorkAttempt, actor identity.Principal) (Reservation, error) {
	var action id.ActionID
	if actor.Kind == identity.KindExecution {
		action = id.ActionID(a.ActionID)
	}
	return guard(ctx, db, scope, a, actor, action, true)
}

// BindingFence takes the entire public tuple from the frozen subject. Only
// the original private binding identity and fingerprint come from SQL.
// Consumers must lock both the binding and the thread in their decision.
func BindingFence(ctx context.Context, db store.Executor, scope tenancy.Scope, tid id.ThreadID, w api.CodingPin) (store.CodingFence, error) {
	row, err := db.Read(ctx, scope, "threads", string(tid))
	if err != nil {
		return store.CodingFence{}, err
	}
	p := coding.Pin{RepositoryResourceID: w.RepositoryResourceID, RepositoryBindingVersion: w.RepositoryBindingVersion,
		Repository: w.Repository, TargetRef: w.TargetRef, BaseCommit: w.BaseCommit, WorkRef: w.WorkRef,
		WorkRevision: w.WorkRevision, WorkCommit: w.WorkCommit, WorkRefUnborn: w.WorkRefUnborn,
		WorkOrigin: w.WorkOrigin, WorkAt: w.WorkAt, WorkExecutionID: w.WorkExecutionID, WorkActionName: w.WorkActionName,
		WorkActor: (*coding.Actor)(w.WorkActor)}
	p.RepositoryBindingID, _ = row.Values["repository_binding_id"].(string)
	digest, _ := row.Values["repository_binding_sha256"].([]byte)
	if len(digest) != len(p.RepositoryBindingSHA256) || !id.Valid(p.RepositoryBindingID) {
		return store.CodingFence{}, denied()
	}
	copy(p.RepositoryBindingSHA256[:], digest)
	b, err := db.Read(ctx, scope, "resource_bindings", p.RepositoryBindingID)
	if err != nil {
		return store.CodingFence{}, err
	}
	f := store.CodingFence{ThreadID: tid, Pin: p, Binding: b}
	if err := f.ValidateBinding(); err != nil {
		return store.CodingFence{}, err
	}
	return f, nil
}

func guard(ctx context.Context, db store.Executor, scope tenancy.Scope, a api.WorkAttempt, actor identity.Principal, action id.ActionID, settlement bool) (Reservation, error) {
	var zero Reservation
	if a.Validate() != nil || !scope.ProjectScoped() || actor.Scope != scope || !actor.Enabled || actor.Version == 0 {
		return zero, denied()
	}
	parent, err := db.Read(ctx, scope, "executions", a.ExecutionID)
	if err != nil {
		return zero, err
	}
	version, _ := parent.Values["version"].(int64)
	raw, _ := parent.Values["snapshot"].([]byte)
	doc, err := snapshotdoc.Decode(raw)
	if err != nil {
		return zero, err
	}
	w := doc.Snapshot.WorkOrder
	digestYAML, _ := parent.Values["yaml_sha256"].([]byte)
	if version <= 0 || doc.PipelineID == "" || !doc.Snapshot.WritesWorkRefEnabled() ||
		parent.Values["pipeline_id"] != string(doc.PipelineID) || !bytes.Equal(digestYAML, doc.Snapshot.YAMLSHA256[:]) ||
		w == nil || w.Version != 2 || w.Intent != "build" || w.ThreadID != string(doc.Snapshot.ThreadID) ||
		parent.Values["thread_id"] != w.ThreadID || parent.Values["state"] != "running" {
		return zero, denied()
	}
	f, err := BindingFence(ctx, db, scope, doc.Snapshot.ThreadID, *w.Pin())
	if err != nil {
		return zero, err
	}
	p := f.Pin
	lease := api.VerifiedWorkPush{WorkAttempt: a, RepositoryBindingVersion: p.RepositoryBindingVersion,
		WorkRevision: p.WorkRevision, CheckoutCommit: p.CheckoutCommit()}
	if !p.WorkRefUnborn {
		lease.OldTip = p.WorkCommit
	}
	binding, err := store.CodingBindingLock(f.Binding)
	if err != nil {
		return zero, err
	}
	thread := store.WorkExpectation(p)
	thread["state"], thread["writer_execution_id"], thread["current_execution_id"], thread["purged_at"] = "open", a.ExecutionID, a.ExecutionID, nil
	child, _ := parent.Values["work_child_id"].(string)
	r := Reservation{Lease: lease, ResourceID: p.RepositoryResourceID, BindingID: p.RepositoryBindingID, WorkRef: p.WorkRef,
		ParentVersion: uint64(version), Locks: []store.Lock{
			binding, {Table: "threads", IDs: []string{w.ThreadID}, Expect: thread},
			{Table: "executions", IDs: []string{a.ExecutionID}, ExpectVersion: uint64(version), Expect: map[string]any{"state": "running", "thread_id": w.ThreadID}},
		}}
	for _, d := range doc.Actions {
		if d.PublishesRevision == nil || string(snapshotdoc.DeriveActionID(id.ExecutionID(a.ExecutionID), d.Index)) != a.ActionID {
			continue
		}
		expect := map[string]any{"execution_id": a.ExecutionID, "state": "running", "kind": string(d.Kind), "name": string(d.Name), "staged_outputs_set": false}
		if settlement {
			expect["index"] = int64(d.Index)
		}
		r.Locks = append(r.Locks, store.Lock{Table: "actions", IDs: []string{a.ActionID}, ExpectVersion: a.ExpectedActionVersion,
			Expect: expect, Deadline: &store.DeadlineGuard{Column: "deadline"}})
		if d.Container != nil {
			if actor.Kind != identity.KindExecution || string(actor.ExecutionID) != a.ExecutionID || string(action) != a.ActionID ||
				parent.Values["principal_id"] != string(actor.ID) {
				return zero, denied()
			}
			if settlement {
				expect["staged_outputs_set"] = true
				return r, nil
			}
			lock, err := credentialLock(parent, actor)
			if err != nil {
				return zero, err
			}
			r.Locks = append(r.Locks, lock)
			return r, nil
		}
		if d.Request == nil || settlement && actor.Kind != identity.KindService {
			return zero, denied()
		}
		assignment, err := request.ParseAssignment(d.Request.Assignment)
		if err != nil || assignment.Kind != request.AssignmentService {
			return zero, denied()
		}
		svc := string(assignment.ServiceID)
		if f.Binding.Values["service_id"] == svc {
			return zero, denied()
		}
		row, err := db.Read(ctx, scope, "actions", a.ActionID)
		if err != nil {
			return zero, err
		}
		data, _ := row.Values["request_assignment"].([]byte)
		var current request.Assignment
		if json.Unmarshal(data, &current) != nil || current != assignment {
			return zero, denied()
		}
		expect["request_assignment"] = data
		service, err := db.Read(ctx, scope, "services", svc)
		if err != nil {
			return zero, err
		}
		caps, _ := service.Values["capabilities"].([]byte)
		sv, _ := service.Values["version"].(int64)
		var capabilities []string
		if sv <= 0 || service.Values["project_id"] != string(scope.ProjectID) || service.Values["state"] != "enabled" ||
			json.Unmarshal(caps, &capabilities) != nil || !slices.Contains(capabilities, "agent") {
			return zero, denied()
		}
		r.Locks = append(r.Locks, store.Lock{Table: "services", IDs: []string{svc}, ExpectVersion: uint64(sv), Expect: map[string]any{"state": "enabled"}})
		if actor.Kind == identity.KindService && string(actor.ID) == svc && action == "" {
			lock, err := credentialLock(service, actor)
			if err != nil {
				return zero, err
			}
			r.Locks = append(r.Locks, lock)
			return r, nil
		}
		if actor.Kind != identity.KindExecution || child == "" || string(actor.ExecutionID) != child || action == "" {
			return zero, denied()
		}
		currentChild, err := db.Read(ctx, scope, "executions", child)
		if err != nil {
			return zero, err
		}
		lock, err := credentialLock(currentChild, actor)
		if err != nil {
			return zero, err
		}
		r.Locks = append(r.Locks, lock,
			store.Lock{Table: "executions", IDs: []string{child}, Expect: map[string]any{"principal_id": string(actor.ID), "thread_id": nil, "pipeline_id": nil, "state": "running"}},
			store.Lock{Table: "actions", IDs: []string{string(action)}, Expect: map[string]any{"execution_id": child, "kind": "container", "state": "running"}, Deadline: &store.DeadlineGuard{Column: "deadline"}})
		return r, nil
	}
	return zero, denied()
}
