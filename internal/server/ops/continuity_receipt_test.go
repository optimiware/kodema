package opsapp

import (
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/transport/ops"
)

// Fingerprint the route-filled DTO, before lookups or KV normalization.
// This exercises the real receipt codec while admission remains fenced.
func TestContinuityReceiptIdentity(t *testing.T) {
	hash := func(op, envelope string, params map[string]string) string {
		t.Helper()
		req, err := api.DecodeOperationRequest(op, []byte(envelope))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := api.DecodeRESTRequest(op, req.Input, params)
		if err != nil {
			t.Fatal(err)
		}
		sum, err := receipt.Fingerprint(receiptContent(ops.AuthorizedCall{Request: req}, payload))
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	const create = `{"idempotency_key":"k","input":{"title":"Cart","intent":"build","instruction":"fix"}}`
	const goCreate = `{"idempotency_key":"k","expected_version":null,"input":{"project_id":"p","title":"Cart","intent":"build","instruction":"fix"}}`
	params := map[string]string{"project": "p"}
	if hash("thread.create_and_start", create, params) != hash("thread.create_and_start", goCreate, params) {
		t.Fatal("Go null envelope or route fill changed identity")
	}
	const legacy = `{"idempotency_key":"k","input":{"title":"Cart","pipeline_id":"p"}}`
	for _, option := range []string{`"metadata":{},`, `"inputs":{},`} {
		withEmpty := func(raw string) string { return strings.Replace(raw, `"title":`, option+`"title":`, 1) }
		if hash("thread.create_and_start", create, params) == hash("thread.create_and_start", withEmpty(create), params) {
			t.Fatalf("coding create lost %s", option)
		}
		if hash("thread.create_and_start", legacy, params) != hash("thread.create_and_start", withEmpty(legacy), params) {
			t.Fatalf("legacy create receipt changed for %s", option)
		}
	}
	digest := strings.Repeat("a", 64)
	seen := map[string]string{}
	for _, options := range []string{
		``, `,"expected_work_revision":0`, `,"expected_work_commit":""`, `,"references":[]`,
		`,"completes_thread":false`, `,"inputs":{}`, `,"instruction":"fix"`, `,"instruction":"fix\n"`,
		`,"references":["kv://sha256:` + digest + `"]`, `,"references":["kv:sha256:` + digest + `"]`,
	} {
		sum := hash("thread.start", `{"expected_version":2,"idempotency_key":"run","input":{"intent":"build"`+options+`}}`, map[string]string{"thread": "t"})
		if other, ok := seen[sum]; ok {
			t.Fatalf("receipt collapsed %q and %q", other, options)
		}
		seen[sum] = options
	}
}

func TestContinuityExplicitClearPreservesLegacyReceipt(t *testing.T) {
	for _, operation := range []string{"thread.start", "thread.restart"} {
		request, err := api.DecodeRESTRequest(operation, []byte(`{"inputs":{}}`), map[string]string{"thread": "t"})
		if err != nil {
			t.Fatal(err)
		}
		call := ops.AuthorizedCall{Request: api.Request{ExpectedVersion: new(uint64(2))}}
		content := receiptContent(call, request)
		if got := string(content.Bytes); got != `{"request":{"thread_id":"t"},"expected_version":2,"clear_inputs":true}` {
			t.Fatalf("%s changed a legacy receipt: %s", operation, got)
		}
	}
}
