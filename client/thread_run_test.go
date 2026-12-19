package client_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/fault"
)

func TestThreadRunRetryAndDrift(t *testing.T) {
	const drift = `{"code":"revision_drift","message":"unpublished","details":{"reason":"work_ref_mismatch","work_ref":"refs/heads/work/t","work_revision":0,"recorded_work_commit":"","observed_work_commit":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}`
	rt := &recordingRoundTripper{respond: func(_ *http.Request, attempt int) (*http.Response, error) {
		switch attempt {
		case 0:
			return nil, errors.New("lost response")
		case 1:
			return jsonResponse(200, `{"operation":"thread.start","body":{"execution_id":"e","lifecycle_version":3},"replayed":true}`), nil
		case 2:
			return jsonResponse(412, drift), nil
		default:
			return resultResponse("thread.create_and_start", `{"thread_id":"t","execution_id":"e","lifecycle_version":1}`), nil
		}
	}}
	transport := newTransport(rt, &fakeSource{credentials: []client.Credential{validCredential()}})
	options := api.ThreadRunOptions{Intent: api.IntentBuild, Instruction: "修正 ✓\n", References: []string{}, ExpectedWorkCommit: new(string), ExpectedWorkRevision: new(uint64)}
	start := api.ThreadStartRequest{ThreadID: "t", ThreadRunOptions: options, CompletesThread: new(false), Inputs: map[string]string{}}
	result, err := client.ThreadStart(t.Context(), transport, start, 2, "once")
	if err != nil || result.ExecutionID != "e" || result.LifecycleVersion != 3 {
		t.Fatalf("retry: %+v %v", result, err)
	}
	_, err = client.ThreadRestart(t.Context(), transport, api.ThreadRestartRequest{ThreadID: "t", ThreadRunOptions: options}, 3, "restart")
	var refusal *api.Error
	if code, _ := fault.CodeOf(err); code != fault.CodeRevisionDrift || !errors.As(err, &refusal) || refusal.Details == nil ||
		refusal.Details.WorkRevision == nil || *refusal.Details.WorkRevision != 0 || refusal.Details.RecordedWorkCommit == nil ||
		*refusal.Details.RecordedWorkCommit != "" || *refusal.Details.ObservedWorkCommit != strings.Repeat("a", 40) {
		t.Fatalf("lost typed refusal: %#v", err)
	}
	_, err = client.ThreadCreateAndStart(t.Context(), transport, api.ThreadCreateAndStartRequest{ProjectID: "p", Title: "t", ThreadRunOptions: options}, "new")
	if err != nil {
		t.Fatal(err)
	}
	calls := rt.recorded()
	if len(calls) != 4 || !bytes.Equal(calls[0].body, calls[1].body) || !bytes.Contains(calls[3].body, []byte(`"expected_version":null`)) {
		t.Fatalf("unexpected retry or envelope: %+v", calls)
	}
	var got, want any
	if err := json.Unmarshal(calls[0].body, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"input":{"thread_id":"t","intent":"build","instruction":"修正 ✓\n","references":[],"inputs":{},"completes_thread":false,"expected_work_commit":"","expected_work_revision":0},"expected_version":2,"idempotency_key":"once"}`), &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Go client wire: %s", calls[0].body)
	}
	if bytes.Contains(calls[2].body, []byte(`"inputs"`)) {
		t.Fatalf("restart cleared omitted inputs: %s", calls[2].body)
	}
}

func TestRepairPreservesExplicitDeletionAndRetryIdentity(t *testing.T) {
	req := api.RevisionRepairRequest{
		ThreadID: "t", RepositoryResourceID: "git-cart", RepositoryBindingVersion: 3, WorkRef: "refs/heads/work/t",
		ExpectedWorkCommit: strings.Repeat("1", 40), ExpectedWorkRevision: 1, ObservedWorkCommit: "", Reason: "Restore deleted ref",
	}
	rt := &recordingRoundTripper{respond: func(r *http.Request, attempt int) (*http.Response, error) {
		if r.URL.Path != "/api/v1/threads/t/reset-revision" {
			t.Fatalf("unexpected route %s", r.URL.Path)
		}
		if attempt == 0 {
			return nil, errors.New("lost response")
		}
		return jsonResponse(409, `{"code":"version_conflict","message":"Observation changed.","details":{"reason":"stale_observation"}}`), nil
	}}
	transport := newTransport(rt, &fakeSource{credentials: []client.Credential{validCredential()}})
	if _, err := client.ThreadAdoptRevision(t.Context(), transport, req, 8, "bad"); err == nil || len(rt.recorded()) != 0 {
		t.Fatal("sent absent adoption")
	}
	_, err := client.ThreadResetRevision(t.Context(), transport, req, 8, "rotate")
	var refusal *api.Error
	if !errors.As(err, &refusal) || refusal.Details == nil || refusal.Details.Reason != "stale_observation" {
		t.Fatalf("lost conflict: %v", err)
	}
	calls := rt.recorded()
	if len(calls) != 2 || !bytes.Equal(calls[0].body, calls[1].body) || !bytes.Contains(calls[0].body, []byte(`"observed_work_commit":""`)) ||
		!bytes.Contains(calls[0].body, []byte(`"expected_version":8`)) || !bytes.Contains(calls[0].body, []byte(`"idempotency_key":"rotate"`)) {
		t.Fatalf("lost explicit absence or retry identity: %+v", calls)
	}
}
