package ops_test

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/transport/httpapi"
	"github.com/optimiware/kodema/internal/transport/mcp"
	"github.com/optimiware/kodema/internal/transport/ops"
)

type continuityRouter struct{ refusal error }

func (r continuityRouter) Invoke(context.Context, ops.Invocation) (api.Result, error) {
	return api.Result{}, r.refusal
}

func TestContinuityPublicErrorParity(t *testing.T) {
	for _, reason := range []string{"work_ref_mismatch", "stale_candidate", "writer_active", "lifecycle_changed", "selection_changed", "binding_changed", "target_moved", "stale_observation", "superseded", "invalid_field", "missing_input", "missing_defaults", "ambiguous_repository", "ineligible_pipeline"} {
		t.Run(reason, func(t *testing.T) {
			details := &api.ContinuityErrorDetails{Reason: reason}
			want := api.Error{Code: api.CodeVersionConflict, Message: "refused", Details: details}
			status := 409
			switch reason {
			case "work_ref_mismatch":
				want.Code, status = api.CodeRevisionDrift, 412
				details.WorkRevision, details.RecordedWorkCommit = new(uint64(1)), new(strings.Repeat("a", 40))
				details.WorkRef, details.ObservedWorkCommit = "refs/heads/work/t", new(string)
			case "stale_candidate":
				details.WorkRevision, details.RecordedWorkCommit = new(uint64), new(string)
			case "writer_active":
				details.WriterExecutionID = "e"
			case "invalid_field", "missing_input", "missing_defaults", "ambiguous_repository", "ineligible_pipeline":
				want.Code, status = api.CodeInvalidInput, 400
				details.Field = "pipeline_id"
			}
			router := continuityRouter{ops.WireRefusal(&want)}
			rest, err := httpapi.NewEdge(router)
			if err != nil {
				t.Fatal(err)
			}
			edge, err := mcp.NewEdge(mcp.Config{Router: router, ServerInfo: api.MCPImplementation{Name: "kodema", Version: "test"}})
			if err != nil {
				t.Fatal(err)
			}
			const request = `{"idempotency_key":"k","expected_version":2,"input":{"thread_id":"t","intent":"build"}}`
			rec := newRecorder()
			req, err := http.NewRequest("POST", "/api/v1/threads/t/start", strings.NewReader(request))
			if err != nil {
				t.Fatal(err)
			}
			rest.ServeHTTP(rec, req)
			var body api.Error
			if err := json.Unmarshal(rec.body.Bytes(), &body); err != nil || rec.status != status || !reflect.DeepEqual(body, want) {
				t.Fatalf("REST %d: %s (%v)", rec.status, rec.body.String(), err)
			}
			raw := edge.Handle(t.Context(), "", []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"thread_start","arguments":`+request+`}}`))
			var response api.MCPResponse
			if err := json.Unmarshal(raw, &response); err != nil {
				t.Fatal(err)
			}
			got, isError, err := api.DecodeMCPToolError(response.Result)
			if err != nil || !isError || !reflect.DeepEqual(got, want) {
				t.Fatalf("MCP %s (%v)", raw, err)
			}
			if leaked := ops.PublicFault(fault.Wrap(fault.Forbidden, "denied", router.refusal)); leaked.Details != nil || leaked.Code != api.CodeForbidden {
				t.Fatalf("private cause leaked: %+v", leaked)
			}
		})
	}
}
