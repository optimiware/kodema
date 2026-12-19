package snapshotdoc

import (
	"context"
	"encoding/json"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func PinExpectation(p api.CodingPin) map[string]any {
	return map[string]any{
		"repository_resource_id": p.RepositoryResourceID, "repository_binding_version": int64(p.RepositoryBindingVersion),
		"repository": p.Repository, "target_ref": p.TargetRef, "base_commit": p.BaseCommit,
		"work_ref": p.WorkRef, "work_ref_unborn": p.WorkRefUnborn,
		"work_commit": p.WorkCommit, "work_revision": int64(p.WorkRevision),
	}
}

// DeliveryExpectation is checked during discovery and consumed as a CAS
// during progress. Never let a deferred success close a repaired thread.
func (doc Admitted) DeliveryExpectation(threadID string) map[string]any {
	w := doc.Snapshot.WorkOrder
	if w == nil || w.Version != 2 || w.Intent != api.IntentDelivery || w.ThreadID != threadID ||
		!doc.Snapshot.CompletesThreadOnSuccess() || !doc.Snapshot.WritesWorkRefEnabled() {
		return nil
	}
	return PinExpectation(*w.Pin())
}

// A changed output needs its own committed publication. A successful no-op
// deliberately emits no event and keeps the already published revision.
func Produced(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, w *pipeline.WorkOrder, exec id.ExecutionID, a engine.Action, key string) (*api.CodingPin, error) {
	sha := a.Outputs[id.OutputKey(key)]
	if a.State != engine.ActionSucceeded || sha == "" {
		return nil, nil
	}
	if sha == w.WorkCommit {
		return w.Pin(), nil
	}
	if scanner == nil {
		return nil, fault.New(fault.DependencyUnavailable, "publication evidence unavailable")
	}
	page, err := scanner.Query(ctx, scope, store.ScanQuery{Table: "events", Equals: map[string]any{
		"type": string(event.TypeThreadRevisionPublished), "source_kind": string(event.SystemSource.Kind),
		"subject_id": w.ThreadID, "correlation_id": string(exec),
	}, OrderBy: []store.Order{{Column: "publish_sequence", Desc: true}}, Limit: 2})
	if err != nil || len(page.Rows) != 1 {
		return nil, err
	}
	var change api.RevisionChange
	raw, _ := page.Rows[0].Values["data"].([]byte)
	if json.Unmarshal(raw, &change) != nil || change.Validate() != nil || change.Kind != "published" || change.ThreadID != w.ThreadID ||
		change.PreviousWorkCommit != w.WorkCommit || change.PreviousWorkRevision != w.WorkRevision || change.PreviousWorkRef != w.WorkRef {
		return nil, nil
	}
	p := change.Pin
	if p.WorkExecutionID != string(exec) || p.WorkActionName != string(a.Name) || p.WorkCommit != sha || p.WorkRef != w.WorkRef ||
		p.RepositoryResourceID != w.RepositoryResourceID || p.RepositoryBindingVersion != w.RepositoryBindingVersion ||
		p.Repository != w.Repository || p.BaseCommit != w.BaseCommit || p.TargetRef != w.TargetRef {
		return nil, nil
	}
	return &p, nil
}

func ReviewPin(w *pipeline.WorkOrder, d pipeline.AdmittedAction, target request.GitRefUpdateSubject, source string, produced *api.CodingPin) *api.CodingPin {
	pin := w.Pin()
	if w.Intent == api.IntentBuild {
		v := d.Request.Subject.Fields()["candidate"]
		if v.Kind != definition.SubjectReference || v.Reference.Input || v.Reference.Action+".outputs."+v.Reference.Key != source {
			return nil
		}
		pin = produced
	}
	if pin == nil || target.Resource != pin.RepositoryResourceID || target.Ref != pin.TargetRef || target.ExpectedBase != w.ExpectedBase ||
		target.ExpectedBase == "" || target.Candidate != pin.WorkCommit || target.Candidate == "" {
		return nil
	}
	return pin
}

type ReviewGuard struct {
	ThreadID id.ThreadID
	Pin      api.CodingPin
	Target   request.GitRefUpdateSubject
	Lock     store.Lock
}

// ReviewLock is shared by request settlement and both verifier paths.
// allow_stale can acknowledge target movement, never a changed work tuple.
func ReviewLock(ctx context.Context, db store.Executor, scanner store.Scanner, scope tenancy.Scope, row store.Row, action id.ActionID, verifying bool) (*ReviewGuard, error) {
	if row.Values["thread_id"] == nil {
		return nil, nil
	}
	raw, _ := row.Values["snapshot"].([]byte)
	doc, err := Decode(raw)
	if err != nil {
		return nil, err
	}
	if verifying && !doc.Snapshot.WritesWorkRefEnabled() {
		return nil, fault.New(fault.Forbidden, "reader review cannot authorize a Git update")
	}
	w := doc.Snapshot.WorkOrder
	if w == nil || w.Version != 2 {
		return nil, nil
	}
	exec, _ := row.Values["id"].(string)
	stale := fault.New(fault.VersionConflict, "stale_candidate")
	if row.Values["thread_id"] != w.ThreadID {
		return nil, stale
	}
	var producer *pipeline.AdmittedAction
	for _, d := range doc.Actions {
		if d.PublishesRevision != nil {
			producer = &d
		}
		if DeriveActionID(id.ExecutionID(exec), d.Index) != action || d.Request == nil {
			continue
		}
		r, err := db.Read(ctx, scope, "actions", string(action))
		if err != nil {
			return nil, err
		}
		var subject definition.Subject
		data, _ := r.Values["request_subject"].([]byte)
		if json.Unmarshal(data, &subject) != nil || r.Values["execution_id"] != exec {
			return nil, stale
		}
		if subject.Fields()["operation"].Literal != "git.ref.update" && !verifying {
			return nil, nil
		}
		target, ok := request.ExtractGitRefUpdateSubject(&subject)
		if !ok || verifying && (r.Values["state"] != "succeeded" || r.Values["request_decision"] != "pass") {
			return nil, stale
		}
		var produced *api.CodingPin
		var source string
		if producer != nil {
			key := producer.PublishesRevision.Commit
			source = string(producer.Name) + ".outputs." + key
			a := engine.Action{ID: DeriveActionID(id.ExecutionID(exec), producer.Index), Name: producer.Name, State: engine.ActionSucceeded}
			prev, err := db.Read(ctx, scope, "actions", string(a.ID))
			if err != nil {
				return nil, err
			}
			outputs, _ := prev.Values["outputs"].([]byte)
			if prev.Values["execution_id"] != exec || prev.Values["state"] != "succeeded" || prev.Values["name"] != string(a.Name) || json.Unmarshal(outputs, &a.Outputs) != nil {
				return nil, stale
			}
			produced, err = Produced(ctx, scanner, scope, w, id.ExecutionID(exec), a, key)
			if err != nil {
				return nil, err
			}
		}
		pin := ReviewPin(w, d, target, source, produced)
		if pin == nil {
			return nil, stale
		}
		expect := PinExpectation(*pin)
		expect["state"] = "open"
		expect["purged_at"] = nil
		return &ReviewGuard{ThreadID: id.ThreadID(w.ThreadID), Pin: *pin, Target: target, Lock: store.Lock{Table: "threads", IDs: []string{w.ThreadID}, Expect: expect}}, nil
	}
	return nil, stale
}
