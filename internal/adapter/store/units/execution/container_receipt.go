package executionstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"

	"github.com/optimiware/kodema/internal/adapter/store/units/execution/snapshotdoc"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/flow"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// The observation wire codec deliberately omits fields not applicable to
// the reported kind and cannot encode an unstarted successor. Receipts
// need the full value, including the zero observation.
type exitObservation engine.Observation

// One activation per action. Versions and the complete proposed transition
// belong to the fingerprint, not the key: changing them cannot mint a retry.
func containerReceipt(scope tenancy.Scope, principal id.PrincipalID, c flow.Commit) (receipt.Record, error) {
	key := receipt.Key{TenantID: scope.TenantID, ProjectID: scope.ProjectID, PrincipalID: principal,
		Operation: "internal.container.settle", CallerKey: string(c.ExecutionID) + "/" + string(c.ActionID)}
	data, err := json.Marshal(key)
	if err != nil {
		return receipt.Record{}, err
	}
	digest := sha256.Sum256(data)
	c.At, c.Deadline = c.At.UTC(), c.Deadline.UTC()
	if c.Answer != nil || c.Subject != nil {
		return receipt.Record{}, fault.New(fault.InvalidInput, "container exit carries request fields")
	}
	// Commit uses omitempty for these collections. Preserve presence and
	// sort output keys, retaining nanoseconds but not local time zones.
	obs := (*exitObservation)(c.Observation)
	c.Observation = nil
	data, err = jsonv2.Marshal(struct {
		Commit                      flow.Commit
		Observation                 *exitObservation
		HasValues, HasCancellations bool
	}{c, obs, c.Output.Values != nil, c.PendingCancellations != nil}, jsonv2.Deterministic(true))
	if err != nil {
		return receipt.Record{}, fault.Wrap(fault.InvalidInput, "invalid container transition", err)
	}
	hash, err := receipt.Fingerprint(receipt.Content{MediaType: "application/json", Bytes: data})
	return receipt.Record{ID: id.ReceiptID("exit-" + hex.EncodeToString(digest[:])), Key: key, ContentHash: hash, ExecutionID: c.ExecutionID, At: c.At}, err
}

type exitImage struct {
	Execution  engine.Execution
	Containers map[int]exitContainer
}

type exitContainer struct {
	WorkloadID  id.WorkloadID
	WorkspaceID id.WorkspaceID
	Launch      engine.LaunchIntent
	Observation exitObservation
}

// Keep every mutable action, failure and cleanup fact at settlement. Do not
// duplicate the immutable admission, task files or declarations in receipts.
func exitResult(next engine.Execution) ([]byte, error) {
	next.Snapshot = nil
	next.Actions = append([]engine.Action(nil), next.Actions...)
	containers := make(map[int]exitContainer)
	for i := range next.Actions {
		a := &next.Actions[i]
		if c := a.Container; c != nil {
			containers[i] = exitContainer{c.WorkloadID, c.WorkspaceID, c.Launch, exitObservation(c.Observation)}
			a.Container = nil
		}
		if a.Request != nil {
			request := *a.Request
			request.Definition = definition.Request{}
			a.Request = &request
		}
	}
	return json.Marshal(exitImage{next, containers})
}

func restoreExit(data []byte, doc snapshotdoc.Admitted, exec id.ExecutionID) (*engine.Execution, error) {
	var image exitImage
	result := &image.Execution
	bad := fault.New(fault.InternalFailure, "invalid producer settlement receipt")
	if json.Unmarshal(data, &image) != nil || result.ID != exec || len(result.Actions) != len(doc.Actions) {
		return nil, bad
	}
	snapshot, err := definitionSnapshot(doc)
	if err != nil {
		return nil, err
	}
	result.Snapshot = snapshot
	for i, d := range snapshot.Pipeline().Actions {
		a := &result.Actions[i]
		if a.ID != snapshotdoc.DeriveActionID(exec, i) || a.Index != i || a.Name != d.Name {
			return nil, bad
		}
		switch {
		case d.Container != nil && a.Request == nil:
			c, ok := image.Containers[i]
			if !ok {
				return nil, bad
			}
			a.Container = &engine.ContainerAction{Definition: cloneContainer(d.Container), WorkloadID: c.WorkloadID, WorkspaceID: c.WorkspaceID, Launch: c.Launch, Observation: engine.Observation(c.Observation)}
		case d.Request != nil && a.Request != nil:
			a.Request.Definition = cloneRequest(d.Request)
		default:
			return nil, bad
		}
	}
	return result, nil
}

func (src scopedSource) replayExit(ctx context.Context, record receipt.Record, execution store.Row) (*engine.Execution, error) {
	row, err := src.read(ctx, "receipts", string(record.ID))
	if class, _ := fault.ClassOf(err); class == fault.NotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	v := row.Values
	if v["execution_id"] != string(record.ExecutionID) || v["principal_id"] != string(record.Key.PrincipalID) ||
		v["operation"] != record.Key.Operation || v["caller_key"] != record.Key.CallerKey || v["completed_at"] == nil {
		return nil, fault.New(fault.InternalFailure, "inconsistent producer receipt")
	}
	want, err := store.ContentHashBytes(record.ContentHash)
	if err != nil {
		return nil, err
	}
	got, _ := v["content_sha256"].([]byte)
	if !bytes.Equal(want, got) {
		return nil, fault.New(fault.ChangedIdempotencyContent, "producer transition differs from committed exit")
	}
	raw, _ := execution.Values["snapshot"].([]byte)
	doc, err := snapshotdoc.Decode(raw)
	if err != nil {
		return nil, err
	}
	data, _ := v["result"].([]byte)
	return restoreExit(data, doc, record.ExecutionID)
}
