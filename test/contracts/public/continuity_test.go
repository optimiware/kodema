package publiccontract

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"go.yaml.in/yaml/v3"
)

func continuityFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "specs", "fixtures", "thread-continuity", name))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Compare actual JSON, including absent members, with the accepted vectors.
func roundTripContinuity(t *testing.T, raw json.RawMessage, dst interface{ Validate() error }) {
	t.Helper()
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatalf("decode %T: %v", dst, err)
	}
	if err := dst.Validate(); err != nil {
		t.Fatalf("validate %T: %v", dst, err)
	}
	wire, err := json.Marshal(dst)
	if err != nil {
		t.Fatal(err)
	}
	requireJSONEquivalent(t, wire, raw, "continuity projection")
}

type continuityCase struct {
	Operation string          `json:"operation"`
	Request   json.RawMessage `json:"request"`
	Error     json.RawMessage `json:"error"`
	Applied   json.RawMessage `json:"applied"`
	Expect    struct {
		ReaderCheck json.RawMessage `json:"reader2_check"`
	} `json:"expect"`
}

func TestContinuityGoldenJourneyConflictsAndRepairs(t *testing.T) {
	for _, name := range []string{"journey.json", "conflicts.json", "repairs.json", "managed-update.json"} {
		var doc struct {
			continuityCase
			Steps []continuityCase `json:"steps"`
			Cases []continuityCase `json:"cases"`
		}
		if err := json.Unmarshal(continuityFixture(t, name), &doc); err != nil {
			t.Fatal(err)
		}
		cases := append(doc.Steps, doc.Cases...)
		if len(cases) == 0 {
			cases = []continuityCase{doc.continuityCase}
		}
		for _, row := range cases {
			if len(row.Applied) > 0 {
				roundTripContinuity(t, row.Applied, &api.AppliedWorkUpdate{})
			}
			if len(row.Expect.ReaderCheck) > 0 {
				roundTripContinuity(t, row.Expect.ReaderCheck, &api.CandidateCheck{})
			}
			if row.Operation == "" {
				continue
			}
			var req api.Request
			if err := json.Unmarshal(row.Request, &req); err != nil || req.IdempotencyKey == "" {
				t.Fatalf("bad fixture envelope: %v", err)
			}
			t.Run(name+"/"+req.IdempotencyKey, func(t *testing.T) {
				switch row.Operation {
				case api.OperationCodingDefaultsSet:
					roundTripContinuity(t, req.Input, &api.CodingDefaultsSetRequest{})
				case api.OperationAdoptRevision, api.OperationResetRevision:
					var repair api.RevisionRepairRequest
					roundTripContinuity(t, req.Input, &repair)
					if err := repair.ValidateFor(row.Operation); err != nil {
						t.Fatal(err)
					}
				default:
					checkRunEdges(t, row.Operation, row.Request, req)
				}
				if len(row.Error) != 0 {
					var refusal api.Error
					roundTripContinuity(t, row.Error, &refusal)
					status, ok := api.HTTPStatus(refusal.Code)
					if !ok || refusal.Code == api.CodeVersionConflict && status != 409 || refusal.Code == api.CodeRevisionDrift && status != 412 {
						t.Fatalf("wrong status %d for %s", status, refusal.Code)
					}
					wire, err := api.EncodeMCPToolError(refusal)
					if err != nil {
						t.Fatal(err)
					}
					got, isError, err := api.DecodeMCPToolError(wire)
					if err != nil || !isError || !reflect.DeepEqual(got, refusal) {
						t.Fatalf("MCP lost error details: %#v, %v", got, err)
					}
				}
			})
		}
	}
}

func checkRunEdges(t *testing.T, operation string, raw []byte, req api.Request) {
	t.Helper()
	codec := codecFor(t, operation)
	args, err := api.DecodeMCPOperationArguments(operation, raw)
	if err != nil {
		t.Fatal(err)
	}
	mcp, err := codec.DecodeMCPRequest(args.Input)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := codec.EncodeRequest(mcp)
	if err != nil {
		t.Fatal(err)
	}
	requireJSONEquivalent(t, wire, req.Input, "MCP input")
	body := decodeObject(t, req.Input)
	params := map[string]string{}
	for _, p := range codec.RouteParams {
		var value string
		if err := json.Unmarshal(body[p.Field], &value); err != nil {
			t.Fatal(err)
		}
		params[p.Name] = value
		delete(body, p.Field)
	}
	req.Input = encodeObject(t, body)
	encoded, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := api.DecodeOperationRequest(operation, encoded)
	if err != nil || !reflect.DeepEqual(args.ExpectedVersion, envelope.ExpectedVersion) || args.IdempotencyKey != envelope.IdempotencyKey {
		t.Fatalf("REST/MCP envelope mismatch: %+v, %v", envelope, err)
	}
	rest, err := api.DecodeRESTRequest(operation, envelope.Input, params)
	if err != nil || !reflect.DeepEqual(rest, mcp) {
		t.Fatalf("REST %#v != MCP %#v: %v", rest, mcp, err)
	}
}

func TestContinuityManagedUpdateAndFlatPins(t *testing.T) {
	var fixture struct {
		Verify json.RawMessage `json:"verification_result"`
		Report json.RawMessage `json:"report_result"`
		After  struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		} `json:"event_after_pass"`
	}
	if err := json.Unmarshal(continuityFixture(t, "managed-update.json"), &fixture); err != nil {
		t.Fatal(err)
	}
	roundTripContinuity(t, fixture.Verify, &api.VerifyResponse{})
	roundTripContinuity(t, fixture.Report, &api.ReportResponse{})
	var change api.RevisionChange
	roundTripContinuity(t, fixture.After.Data, &change)
	if change.Kind != "published" || fixture.After.Type != api.EventThreadRevisionPublished {
		t.Fatal("missing publication discriminator")
	}
	pin := change.Pin
	for _, state := range []string{"published", "rotated", "initial"} {
		if state != "published" {
			pin.WorkRef = "refs/heads/work/recovery.0123456789abcdef0123456789abcdef"
			pin.WorkRefUnborn = true
		}
		if state == "initial" {
			pin.WorkRevision, pin.WorkCommit, pin.CheckoutCommit = 0, "", pin.BaseCommit
			pin.WorkOrigin, pin.WorkExecutionID, pin.WorkActionName, pin.SummaryRef = "", "", "", ""
			pin.WorkActor, pin.WorkAt = nil, nil
		}
		raw, err := json.Marshal(pin)
		if err != nil {
			t.Fatal(err)
		}
		var turn api.TurnPinnedContext
		if err := json.Unmarshal(raw, &turn); err != nil || !reflect.DeepEqual(turn.Pin(), &pin) {
			t.Fatalf("turn pin %s: %+v %v", state, turn, err)
		}
		back, err := json.Marshal(turn)
		if err != nil {
			t.Fatal(err)
		}
		requireJSONEquivalent(t, back, raw, "turn pin")
		fields := decodeObject(t, raw)
		fields["thread_id"] = json.RawMessage(`"t1"`)
		fields["lifecycle_version"] = json.RawMessage(`9`)
		roundTripContinuity(t, encodeObject(t, fields), &api.RevisionRepairResult{})
		fields["content_version"] = json.RawMessage(`4`)
		fields["state"] = json.RawMessage(`"open"`)
		fields["initiator"] = json.RawMessage(`"bob"`)
		fields["title"] = json.RawMessage(`"Cart"`)
		var thread api.ThreadReadResult
		roundTripContinuity(t, encodeObject(t, fields), &thread)
		if !reflect.DeepEqual(thread.Pin(), &pin) {
			t.Fatalf("thread pin %s: %+v", state, thread.Pin())
		}
		delete(fields, "work_ref_unborn")
		requireResultRefusal(t, codecFor(t, "thread.read"), encodeObject(t, fields), "missing unborn bit")
	}
}

func TestContinuityWorkOrder(t *testing.T) {
	raw := continuityFixture(t, "work-order.json")
	var order api.ExecutionWorkOrder
	roundTripContinuity(t, raw, &order)
	for _, field := range []string{"version", "thread_id", "intent", "title", "metadata", "description", "work_ref_unborn", "plan_revision", "work_revision", "work_actor", "work_origin", "work_at", "work_execution_id", "work_action_name", "checkout_commit"} {
		fields := decodeObject(t, raw)
		delete(fields, field)
		if err := json.Unmarshal(encodeObject(t, fields), new(api.ExecutionWorkOrder)); err == nil {
			t.Errorf("accepted missing %s", field)
		}
	}
	for _, version := range []string{"null", "0", "1", "3"} {
		mutant := bytes.Replace(raw, []byte(`"version": 2`), []byte(`"version": `+version), 1)
		if err := json.Unmarshal(mutant, new(api.ExecutionWorkOrder)); err == nil {
			t.Errorf("accepted v2 with version %s", version)
		}
	}
	order.PlanRevision, order.PlanRef, order.Description = 0, "", ""
	order.Metadata, order.References = map[string]string{}, []string{}
	order.Instruction = "<a>&\n"
	encoded, err := order.MarshalJSON()
	if err != nil || bytes.HasSuffix(encoded, []byte("\n")) || !bytes.Contains(encoded, []byte(`"<a>&\n"`)) {
		t.Fatalf("file encoding: %s (%v)", encoded, err)
	}
	roundTripContinuity(t, encoded, new(api.ExecutionWorkOrder))
	order.Description = strings.Repeat("\x01", api.ThreadMaxBodyBytes)
	if order.Validate() == nil {
		t.Error("accepted oversize escaped work order")
	}
	if data, err := order.MarshalJSON(); err == nil || len(data) != 0 {
		t.Error("materialized an oversize escaped work order")
	}
	if err := json.Unmarshal([]byte(`{"version":9,"version":1,"thread_id":"t"}`), new(api.ExecutionWorkOrder)); err == nil {
		t.Error("duplicate discriminator downgraded an unknown work order")
	}
	for _, legacy := range []string{`{"work_commit":"partial","work_ref":"legacy"}`, `{"version":1,"thread_id":"t","title":"legacy","references":["opaque"]}`} {
		roundTripContinuity(t, []byte(legacy), new(api.ExecutionWorkOrder))
	}
}

func TestContinuityLegacyCannotDiscardCodingFields(t *testing.T) {
	for _, legacy := range []string{`{"title":"legacy"}`, `{"version":1,"thread_id":"t"}`} {
		fields := decodeObject(t, []byte(legacy))
		for _, marker := range []string{
			"repository_binding_version", "target_ref", "base_commit", "work_revision", "checkout_commit",
			"work_ref_unborn", "work_origin", "work_actor", "work_at", "work_execution_id", "work_action_name",
			"intent", "repository", "summary_ref", "expected_base", "feedback",
		} {
			for _, empty := range []string{"null", `""`, "false", "0", "[]"} {
				fields[marker] = json.RawMessage(empty)
				if err := json.Unmarshal(encodeObject(t, fields), new(api.ExecutionWorkOrder)); err == nil {
					t.Errorf("accepted %s:%s in %s", marker, empty, legacy)
				}
			}
			delete(fields, marker)
		}
	}
}

func TestContinuityHandoffReferenceBoundary(t *testing.T) {
	fields := decodeObject(t, continuityFixture(t, "work-order.json"))
	for _, ref := range []string{
		"Authorization: Bearer kodsvc.agent.faketoken", "Basic ZmFrZTpmYWtl", "token=kodex.ex1.faketoken",
		"opaque:kodturn.claim.faketoken", "artifact/kodsvc.agent.faketoken", "urn:test:kodex.ex1.faketoken",
		"Bearer fake", "authorization: custom fake", "api_key=hidden", "C:/Users/alice/dev/repo",
		"OPENAI_API_KEY=sk-fake", "client_secret=fake", "repo:C:/Users/alice/repo", "repo:/home/alice",
		"opaque_Bearer fake", "opaque_Basic ZmFrZTpmYWtl", "AWS_SECRET_ACCESS_KEY=fake",
		`D:\repo\checkout`, "../checkout", "file:///tmp/w", "repo=/home/alice/repo", "worktree:/tmp/checkout",
		"session:123", "https://a:b@example.org/a", "https://a@example.org", "https://example.org/?token=x",
	} {
		fields["references"], _ = json.Marshal([]string{ref})
		var wo api.ExecutionWorkOrder
		if err := json.Unmarshal(encodeObject(t, fields), &wo); err == nil {
			t.Errorf("accepted non-durable handoff reference %q", ref)
		} else if strings.Contains(err.Error(), ref) {
			t.Error("invalid handoff reference echoed back in error")
		}
	}
	fields["references"], _ = json.Marshal([]string{
		"issue:42", "sha256:" + strings.Repeat("c", 64), "https://example.org/builds/42",
		"opaque durable pointer", "issue:42", "urn:release:日本語",
	})
	roundTripContinuity(t, encodeObject(t, fields), new(api.ExecutionWorkOrder))
}

func TestContinuityStrictRevisionDeclarations(t *testing.T) {
	const action = `{"action_id":"a","index":0,"name":"verify","kind":"container","state":"pending","version":1`
	for _, field := range []string{"stale", "stale_reason", "current_ref_commit"} {
		if err := json.Unmarshal([]byte(`{"`+field+`":null}`), new(api.InboxItem)); err == nil {
			t.Errorf("inbox lost explicit null %s", field)
		}
	}
	for _, index := range []string{"", `"index":null,`} {
		producer := strings.Replace(action, `"index":0,`, index, 1) + `,"publishes_revision":{"commit":"result"}}`
		if err := json.Unmarshal([]byte(producer), new(api.ExecutionAction)); err == nil {
			t.Errorf("inferred producer index from %s", producer)
		}
	}
	for _, decl := range []string{
		`"publishes_revision":null`, `"checks_revision":null`,
		`"stale":null`, `"stale_reason":null`, `"current_ref_commit":null`,
		`"publishes_revision":{"commit":"a","commit":"b"}`,
		`"publishes_revision":{"commit":"a","summary":null}`,
		`"publishes_revision":{"commit":"a","summary":""}`,
		`"publishes_revision":{"commit":"a"},"publishes_revision":{"commit":"b"}`,
		`"checks_revision":{"from":"inputs.c"},"checks_revision":{"from":"inputs.d"}`,
		`"checks_revision":{"from":"inputs.c","from":"inputs.d"}`,
		`"checks_revision":{"from":null}`,
	} {
		if err := json.Unmarshal([]byte(action+`,`+decl+`}`), new(api.ExecutionAction)); err == nil {
			t.Errorf("accepted ambiguous declaration: %s", decl)
		}
	}
	roundTripContinuity(t, []byte(action+`}`), new(api.ExecutionAction))
	for _, decl := range []string{
		`"input_bindings":null`,
		`"completes_thread":null`, `"writes_work_ref":null`,
		`"input_bindings":{"x":"thread.repository","x":"thread.work_commit"}`,
		`"input_bindings":{},"input_bindings":{}`,
		`"actions":[],"actions":[]`,
	} {
		if err := json.Unmarshal([]byte(`{`+decl+`}`), new(api.ExecutionInspectResult)); err == nil {
			t.Errorf("accepted ambiguous inspection: %s", decl)
		}
	}
}

func TestContinuityAllResolvedBindingValues(t *testing.T) {
	var wo api.ExecutionWorkOrder
	roundTripContinuity(t, continuityFixture(t, "work-order.json"), &wo)
	inspect := api.ExecutionInspectResult{
		ExecutionID: "e3", ThreadID: wo.ThreadID, State: "queued", Version: 1, WorkOrder: &wo,
		Cleanup: api.ExecutionCleanup{State: "pending"}, CompletesThread: new(false),
		Actions: []api.ExecutionAction{{ActionID: "a", Name: "produce", Kind: "container", State: "pending", Version: 1, PublishesRevision: &api.RevisionMapping{Commit: "result"}}},
		Inputs:  map[string]string{"ordinary": ""}, InputBindings: map[string]string{},
	}
	expected := map[string]string{
		"repository": "shop/cart", "repository_resource_id": "git-cart", "target_ref": "refs/heads/main",
		"work_ref": "refs/heads/work/t1", "base_commit": strings.Repeat("a", 40),
		"checkout_commit": strings.Repeat("1", 40), "work_commit": strings.Repeat("1", 40),
		"expected_base": strings.Repeat("b", 40), "work_revision": "1", "plan_revision": "1",
		"work_ref_unborn": "false", "instruction": wo.Instruction, "plan_ref": wo.PlanRef, "summary_ref": wo.SummaryRef,
	}
	for field, value := range expected {
		key := "alias_" + field
		inspect.InputBindings[key] = "thread." + field
		inspect.Inputs[key] = value
	}
	codec := codecFor(t, "execution.inspect")
	if _, err := codec.EncodeResult(inspect); err != nil {
		t.Fatal(err)
	}
	for field, value := range expected {
		key := "alias_" + field
		delete(inspect.Inputs, key)
		if inspect.Validate() == nil {
			t.Errorf("accepted missing binding for %s", field)
		}
		inspect.Inputs[key] = value + " "
		wire, err := json.Marshal(inspect)
		if err != nil {
			t.Fatal(err)
		}
		requireResultRefusal(t, codec, wire, "mismatched "+field)
		inspect.Inputs[key] = value
	}
	wo.WorkRevision, wo.WorkCommit, wo.WorkRefUnborn, wo.CheckoutCommit = 0, "", true, wo.BaseCommit
	wo.WorkOrigin, wo.WorkActor, wo.WorkAt, wo.WorkExecutionID, wo.WorkActionName = "", nil, nil, "", ""
	wo.PlanRevision, wo.PlanRef, wo.SummaryRef, wo.Instruction, wo.ExpectedBase, wo.Feedback = 0, "", "", "", "", nil
	inspect.Inputs["alias_checkout_commit"] = wo.BaseCommit
	inspect.Inputs["alias_work_ref_unborn"] = "true"
	inspect.Inputs["alias_work_revision"], inspect.Inputs["alias_plan_revision"] = "0", "0"
	optional := []string{"work_commit", "plan_ref", "summary_ref", "instruction", "expected_base"}
	for _, field := range optional {
		delete(inspect.Inputs, "alias_"+field)
	}
	if _, err := codec.EncodeResult(inspect); err != nil {
		t.Fatal(err)
	}
	for _, field := range optional {
		inspect.Inputs["alias_"+field] = ""
		if inspect.Validate() == nil {
			t.Errorf("accepted explicit empty binding for absent %s", field)
		}
		delete(inspect.Inputs, "alias_"+field)
	}
}

// Only transport the declarations here. Compiler and activation tests own
// resolution against the definition; public projections never parse commands.
func TestContinuityMappings(t *testing.T) {
	for _, file := range []string{"service.yaml", "container.yaml", "verify.yaml", "delivery.yaml"} {
		var pipeline struct {
			Actions []struct {
				Name    string               `yaml:"name"`
				Request string               `yaml:"request"`
				Mapping *api.RevisionMapping `yaml:"publishes_revision"`
				Check   *api.RevisionCheck   `yaml:"checks_revision"`
			} `yaml:"actions"`
		}
		if err := yaml.Unmarshal(continuityFixture(t, file), &pipeline); err != nil {
			t.Fatal(err)
		}
		var wo api.ExecutionWorkOrder
		roundTripContinuity(t, continuityFixture(t, "work-order.json"), &wo)
		if file == "verify.yaml" {
			wo.Intent = api.IntentStage
		} else if file == "delivery.yaml" {
			wo.Intent = api.IntentDelivery
		}
		result := api.ExecutionInspectResult{
			ExecutionID: "e3", ThreadID: "t1", State: "queued", Version: 1, WorkOrder: &wo,
			Cleanup: api.ExecutionCleanup{State: "pending"}, CompletesThread: new(wo.Intent == api.IntentDelivery),
			InputBindings: map[string]string{"candidate": "thread.work_commit"}, Inputs: map[string]string{"candidate": wo.WorkCommit},
		}
		for index, a := range pipeline.Actions {
			kind := "container"
			if a.Request != "" {
				kind = "request"
			}
			result.Actions = append(result.Actions, api.ExecutionAction{
				ActionID: a.Name, Index: index, Name: a.Name, Kind: kind, Assignment: a.Request,
				State: "pending", Version: 1, PublishesRevision: a.Mapping, ChecksRevision: a.Check,
			})
		}
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		roundTripContinuity(t, raw, new(api.ExecutionInspectResult))
		if wo.Intent == api.IntentBuild {
			producer := &result.Actions[0]
			check := &result.Actions[1]
			producer.Name = "inputs"
			check.ChecksRevision.From = "inputs.outputs." + producer.PublishesRevision.Commit
			if err := result.Validate(); err != nil {
				t.Fatalf("legal producer named inputs: %v", err)
			}
			producer.Index, check.Index = 1, 0
			if result.Validate() == nil {
				t.Fatal("accepted a forward check reference")
			}
			producer.Index, check.Index = 0, 1
			duplicate := *producer
			duplicate.Index, duplicate.ActionID, duplicate.PublishesRevision = 2, "another", nil
			result.Actions = append(result.Actions, duplicate)
			if result.Validate() == nil {
				t.Fatal("accepted ambiguous producer name")
			}
			result.Actions = result.Actions[:2]
			result.Actions[0].Name = "implement"
			result.Actions[1].ChecksRevision.From = "implement.outputs.unmapped"
			if result.Validate() == nil {
				t.Fatalf("%s accepted unrelated check output", file)
			}
		} else if wo.Intent == api.IntentDelivery {
			result.WritesWorkRef = new(false)
			if result.Validate() == nil {
				t.Fatal("read-only delivery was accepted")
			}
			result.WritesWorkRef = new(true)
			result.Inputs["candidate"] = strings.Repeat("2", 40)
			if result.Validate() == nil {
				t.Fatal("delivery accepted a candidate other than its WorkOrder pin")
			}
			result.InputBindings = nil
			if result.Validate() == nil {
				t.Fatal("delivery accepted an unbound candidate")
			}
		}
	}
}

func TestContinuityGuardPresenceAndLimits(t *testing.T) {
	var fixtures struct {
		Validation struct {
			SHA256     string            `json:"valid_sha256"`
			Commits    []json.RawMessage `json:"invalid_expected_work_commit"`
			Refs       []json.RawMessage `json:"invalid_target_ref"`
			References []json.RawMessage `json:"invalid_references"`
		} `json:"validation"`
	}
	if err := json.Unmarshal(continuityFixture(t, "conflicts.json"), &fixtures); err != nil {
		t.Fatal(err)
	}
	v := fixtures.Validation
	kv := "kv://sha256:" + v.SHA256
	instruction := strings.Repeat("界", api.ThreadMaxBodyBytes/3)
	for _, operation := range []string{"thread.start", "thread.restart", "thread.create_and_start"} {
		t.Run(operation, func(t *testing.T) {
			codec := codecFor(t, operation)
			input := map[string]any{"thread_id": "t1", "intent": "build", "instruction": instruction, "completes_thread": false,
				"references": []string{}, "expected_work_revision": 0, "expected_work_commit": ""}
			if operation == "thread.create_and_start" {
				delete(input, "thread_id")
				input["project_id"], input["title"] = "shop", "Unicode"
			}
			for _, commit := range []string{"", strings.Repeat("a", 40), v.SHA256} {
				input["expected_work_commit"] = commit
				wire, err := json.Marshal(input)
				if err != nil {
					t.Fatal(err)
				}
				run, err := codec.DecodeMCPRequest(wire)
				if err != nil {
					t.Fatal(err)
				}
				back, err := codec.EncodeRequest(run)
				if err != nil {
					t.Fatal(err)
				}
				requireJSONEquivalent(t, back, wire, "explicit guards and empty references")
			}
			bad := map[string][]json.RawMessage{
				"expected_work_commit": v.Commits, "target_ref": v.Refs, "references": v.References,
				"expected_work_revision": {[]byte(`null`), []byte(`-1`), []byte(`1.0`), []byte(`9007199254740992`)},
				"completes_thread":       {[]byte("true")}, "work_ref": {[]byte(`"refs/heads/work/t1"`)},
				"intent": {[]byte(`"Build"`)}, "instruction": {[]byte(`""`), []byte(`"\t"`), []byte(`"\u0000"`), []byte(`"\ud800"`), []byte(`"` + instruction + `!"`), []byte{'"', 0xff, '"'}},
			}
			for _, field := range []string{"intent", "instruction", "references", "repository_resource_id", "target_ref", "agent_service_id", "completes_thread", "pipeline_id"} {
				bad[field] = append(bad[field], json.RawMessage(`null`))
			}
			good, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			for field, mutants := range bad {
				rest := decodeObject(t, good)
				delete(rest, field)
				prefix := encodeObject(t, rest)
				for _, mutant := range mutants {
					raw := string(prefix[:len(prefix)-1]) + `,"` + field + `":` + string(mutant) + `}`
					requireRequestRefusal(t, codec, []byte(raw), "invalid "+field)
				}
			}
			input["instruction"] = "👌\n"
			input["references"] = strings.Fields(strings.Repeat(kv+" ", 16))
			input["expected_work_revision"] = api.MaxSafeRevision
			wire, _ := json.Marshal(input)
			if _, err := codec.DecodeRequest(wire); err != nil {
				t.Fatal(err)
			}
			input["references"] = strings.Fields(strings.Repeat(kv+" ", 17))
			wire, _ = json.Marshal(input)
			requireRequestRefusal(t, codec, wire, "17 references")
		})
	}
	for _, val := range []string{`{"thread_id":"t","expected_work_commit":"","expected_work_commit":"` + v.SHA256 + `"}`,
		`{"thread_id":"t","expected_work_revision":null}`, `{"thread_id":"t","instruction":"\udfff"}`,
		`{"thread_id":"t","Intent":"build"}`, `{"thread_id":"t","intent":"stage"}`,
		`{"thread_id":"t","intent":"delivery","pipeline_id":"p","agent_service_id":"s"}`,
		`{"thread_id":"t","intent":"build","inputs":{"x":null}}`, `{"thread_id":"t","inputs":{"x":"a","x":"b"}}`} {
		requireRequestRefusal(t, codecFor(t, "thread.start"), []byte(val), "bad start")
	}
}

func TestContinuityFlatMCPAndEnvelopes(t *testing.T) {
	input := `{"thread_id":"t","instruction":"\ud83d\ude03","references":[],"expected_work_revision":0,"expected_work_commit":"","completes_thread":false}`
	raw := `{"expected_version":1,"idempotency_key":"k",` + input[1:]
	flat, err := api.DecodeMCPOperationArguments("thread_restart", []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	requireJSONEquivalent(t, flat.Input, []byte(input), "flat MCP")
	for _, invalid := range []string{
		`{"thread_id":"t","expected_work_commit":null,"expected_work_commit":""}`,
		`{"expected_version":9007199254740992,"input":{}}`,
		`{"expected_version":1,"expected_version":2,"input":{}}`,
		`{"input":{"thread_id":"t","instruction":"\ud800"}}`,
	} {
		if _, err := api.DecodeMCPOperationArguments("thread.start", []byte(invalid)); err == nil {
			t.Errorf("bad MCP envelope %s", invalid)
		}
	}
	for _, wire := range []string{`{"input":{},"expected_version":null}`, `{"input":{}}`} {
		env, err := api.DecodeOperationRequest("thread.create_and_start", []byte(wire))
		if err != nil || env.ExpectedVersion != nil {
			t.Fatalf("absent lifecycle: %v %v", env, err)
		}
	}
	if _, err := api.DecodeOperationRequest("thread.create_and_start", []byte(`{"input":{},"expected_version":1}`)); err == nil {
		t.Fatal("accepted a lifecycle guard on create")
	}
}

func TestContinuityMCPGuardCannotBeOverwritten(t *testing.T) {
	const rpc = `{"jsonrpc":"2.0","id":1,"method":"tools/call",`
	const params = `{"name":"thread_start","arguments":{"thread_id":"t","expected_version":1,"idempotency_key":"k","expected_work_commit":""}`
	const replacement = `{"thread_id":"t","expected_version":1,"idempotency_key":"k"}`
	const unguarded = `{"name":"thread_start","arguments":` + replacement + `}`
	if _, err := api.DecodeMCPToolsCall([]byte(rpc + `"params":` + params + `}}`)); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"params", "PARAMS", "arguments", "ARGUMENTS"} {
		var body string
		if strings.EqualFold(field, "params") {
			body = rpc + `"params":` + params + `},"` + field + `":` + unguarded + `}`
		} else {
			body = rpc + `"params":` + params + `,"` + field + `":` + replacement + `}}`
		}
		if !json.Valid([]byte(body)) {
			t.Fatalf("bad fixture: %s", body)
		}
		if _, err := api.DecodeMCPToolsCall([]byte(body)); err == nil {
			t.Fatalf("guard replaced via %q", field)
		}
		if _, err := api.DecodeMCPRequest([]byte(body)); err == nil {
			t.Fatalf("request accepted ambiguous %q", field)
		}
	}
}

func TestContinuityLosslessRunFields(t *testing.T) {
	roundTripContinuity(t, []byte(`{"project_id":"p","title":"Cart","intent":"build","instruction":"fix","inputs":{},"metadata":{}}`), new(api.ThreadCreateAndStartRequest))
	for _, operation := range []string{"thread.start", "thread.restart"} {
		codec := codecFor(t, operation)
		for _, raw := range []string{`{"thread_id":"t"}`, `{"thread_id":"t","inputs":{}}`} {
			request, err := codec.DecodeRequest([]byte(raw))
			if err != nil {
				t.Fatal(err)
			}
			wire, err := codec.EncodeRequest(request)
			if err != nil {
				t.Fatal(err)
			}
			requireJSONEquivalent(t, wire, []byte(raw), operation)
		}
	}
	for _, bad := range []map[string]string{{"x": "\xff"}, {"\xff": "x"}, {"x": "\x00"}} {
		if (api.ThreadStartRequest{Inputs: bad}).Validate() == nil || (api.ThreadRestartRequest{Inputs: bad}).Validate() == nil ||
			(api.ThreadCreateAndStartRequest{Title: "T", PipelineID: "p", Metadata: bad}).Validate() == nil {
			t.Fatal("legacy command would silently rewrite invalid text")
		}
		run := api.ThreadRunOptions{Instruction: "fix"}
		if (api.ThreadStartRequest{ThreadRunOptions: run, Inputs: bad}).Validate() == nil {
			t.Fatal("invalid input survived before encoding")
		}
		run.Intent = api.IntentBuild
		if (api.ThreadCreateAndStartRequest{ThreadRunOptions: run, Title: "Build", Metadata: bad}).Validate() == nil {
			t.Fatal("invalid metadata survived before encoding")
		}
	}
}

func TestContinuityPinDiscriminator(t *testing.T) {
	for _, raw := range []string{`{"BASE_COMMIT":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`, `{"work_revision":0}`, `{"work_actor":null}`, `{"work_ref_unborn":false}`} {
		for _, dst := range []any{new(api.ThreadReadResult), new(api.TurnPinnedContext)} {
			if err := json.Unmarshal([]byte(raw), dst); err == nil {
				t.Fatalf("%T accepted coding fields without canonical base_commit: %s", dst, raw)
			}
		}
	}
}

func TestContinuityClosedProjections(t *testing.T) {
	for _, op := range []string{api.OperationAdoptRevision, api.OperationResetRevision} {
		if _, ok := api.LookupRoute(op); !ok {
			t.Fatalf("missing route for %s", op)
		}
		if _, err := api.OperationInputSchema(op); err != nil {
			t.Fatalf("missing MCP schema for %s", op)
		}
	}
	for _, typ := range []string{api.EventCodingDefaultsSet, api.EventCodingDefaultsCleared, api.EventThreadWorkspaceBound, api.EventThreadRevisionPublished, api.EventThreadRevisionAdopted, api.EventThreadRevisionReset} {
		if _, ok := api.CanonicalEventType(typ); !ok {
			t.Errorf("missing event %s", typ)
		}
		if (api.EventPublishRequest{Type: typ, SubjectID: "t"}).Validate() == nil {
			t.Errorf("custom publish forged %s", typ)
		}
		report := api.ReportRequest{EventType: typ, Operation: "git.ref.update", ResourceID: "repo", SourceEventID: "src", VerificationID: "v"}
		if report.Validate() == nil {
			t.Errorf("resource report forged %s", typ)
		}
	}
	requireRequestRefusal(t, codecFor(t, "turn.claim"), []byte(`{"turn_id":"t","pinned_context":{"work_commit":"legacy-sha"}}`), "claim cannot replace the submission checkout")
	for _, field := range []string{"work_ref_unborn", "work_revision", "work_actor", "base_commit", "summary_ref"} {
		requireRequestRefusal(t, codecFor(t, "turn.claim"), []byte(`{"turn_id":"t","pinned_context":{"`+field+`":null}}`), "read-only pin patch")
	}
	requireRequestRefusal(t, codecFor(t, "thread.reply"), []byte(`{"question_id":"q","expected_question_version":1,"answer":"yes","instruction":"change"}`), "reply override")
	for _, code := range []string{api.CodeForbidden, api.CodeUnauthenticated, api.CodeNotFound, api.CodeDependencyUnavailable} {
		e := api.Error{Code: code, Message: "denied", Details: &api.ContinuityErrorDetails{Reason: "stale_candidate", WorkRevision: new(uint64), RecordedWorkCommit: new(string)}}
		if e.Validate() == nil {
			t.Errorf("accepted protected details on %s", code)
		}
	}
	for _, op := range []string{"actor.verify", "pipeline.start"} {
		requireRequestRefusal(t, codecFor(t, op), []byte(`{"work_attempt":null,"yaml":"YQ=="}`), "null work_attempt")
	}
	for _, wire := range []string{`{"thread_id":"t","pipeline_id":"p"}`, `{"thread_id":"t","inputs":{"legacy.key":"ok"}}`, `{"thread_id":"t"}`} {
		roundTripContinuity(t, []byte(wire), new(api.ThreadStartRequest))
	}
	roundTripContinuity(t, []byte(`{"thread_id":"t","title":"legacy","state":"open","lifecycle_version":1,"content_version":1,"initiator":"a","work_ref":"legacy","metadata":{"intent":"build","work_commit":"bogus"}}`), new(api.ThreadReadResult))
	if (api.ThreadAskRequest{Question: "q", Assignment: "role/reviewer", References: []string{strings.Repeat("r", api.MaxReferenceBytes)}}).Validate() != nil {
		t.Fatal("legacy opaque handoff ref rejected")
	}
}

func TestContinuityManagedProofAndRepairGuards(t *testing.T) {
	const attempt = `{"execution_id":"parent","action_id":"a","expected_action_version":2}`
	start := api.PipelineStartRequest{ProjectID: "p", YAML: []byte("actions: []")}
	legacy, err := api.PipelineStartIdempotencyContent(start, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(attempt), &start.WorkAttempt); err != nil {
		t.Fatal(err)
	}
	managed, err := api.PipelineStartIdempotencyContent(start, nil)
	if err != nil || bytes.Equal(legacy, managed) || !bytes.Contains(managed, []byte(attempt)) {
		t.Fatalf("missing sandbox linkage: %s, %v", managed, err)
	}
	start.PipelineID, start.YAML = "p", nil
	if start.Validate() == nil {
		t.Fatal("stored pipeline took a work attempt")
	}
	commit := strings.Repeat("b", 64)
	raw := `{"actor":{"kind":"execution","id":"child"},"work_attempt":` + attempt + `,"repository_resource_id":"git-shop","repository_binding_version":1,"work_ref":"refs/heads/work/t","work_revision":0,"old_tip":"","candidate":"` + commit + `","verification_id":"v","source_event_id":"s","event_id":"e"}`
	var applied api.AppliedWorkUpdate
	roundTripContinuity(t, []byte(raw), &applied)
	if applied.Actor.ID == applied.WorkAttempt.ExecutionID {
		t.Fatal("sandbox actor confused with producer")
	}
	repair := []byte(`{"thread_id":"t","repository_resource_id":"git-shop","repository_binding_version":1,"work_ref":"refs/heads/work/t","expected_work_revision":1,"expected_work_commit":"` + commit + `","observed_work_commit":"","reason":"preserve"}`)
	var r api.RevisionRepairRequest
	roundTripContinuity(t, repair, &r)
	if r.ValidateFor(api.OperationAdoptRevision) == nil || r.ValidateFor(api.OperationResetRevision) != nil {
		t.Fatal("deletion must only be reset")
	}
	for _, field := range []string{"expected_work_commit", "expected_work_revision", "observed_work_commit"} {
		fields := decodeObject(t, repair)
		delete(fields, field)
		if err := json.Unmarshal(encodeObject(t, fields), new(api.RevisionRepairRequest)); err == nil {
			t.Errorf("missing %s accepted", field)
		}
	}
	for _, in := range []string{`{"default_coding_pipeline_id":"p","default_agent_service_id":""}`, `{"default_coding_pipeline_id":"p","default_target_ref":"refs/heads/work/t"}`, `{"default_coding_pipeline_id":"p","default_repository_resource_id":"git-admin"}`, `{"default_coding_pipeline_id":"p","work_commit":"spoof"}`} {
		var d api.CodingDefaults
		if err := json.Unmarshal([]byte(in), &d); err == nil && d.Validate() == nil {
			t.Errorf("invalid defaults accepted: %s", in)
		}
	}
	roundTripContinuity(t, []byte(`{"project_id":"p","coding_defaults_version":3}`), new(api.CodingDefaultsResult))
}

func TestContinuityBoundedFeedbackAndSelection(t *testing.T) {
	var order api.ExecutionWorkOrder
	roundTripContinuity(t, continuityFixture(t, "work-order.json"), &order)
	feedback := order.Feedback[0]
	feedback.Note = strings.Repeat("🙂", 1024)
	if err := feedback.Validate(); err != nil {
		t.Fatal(err)
	}
	feedback.Note += "!"
	if feedback.Validate() == nil {
		t.Fatal("accepted oversize feedback")
	}
	order.Feedback = append(order.Feedback, order.Feedback[0])
	if order.Validate() == nil {
		t.Fatal("accepted duplicate feedback")
	}
	order.Feedback = order.Feedback[:1]
	order.Feedback[0].WorkRevision++
	if order.Validate() == nil {
		t.Fatal("accepted feedback from another revision")
	}
	order.Feedback = nil
	order.References = []string{strings.Repeat("r", 512)}
	if err := order.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{strings.Repeat("r", 513), "file:///tmp/checkout", "kv:bad", "session:local", "https://actor:secret@example.org/code", "kodex.private"} {
		order.References = []string{ref}
		if order.Validate() == nil {
			t.Errorf("accepted invalid handoff pointer %q", ref)
		}
	}
	plan := api.TurnCompleteRequest{Attempt: 1, ClaimToken: "proof", Body: "proposal", ExpectedPlanRevision: new(uint64), PlanRef: order.PlanRef}
	for _, ref := range []string{order.PlanRef, api.NormalizeKVURI(order.PlanRef), "kv://" + order.PlanRef} {
		plan.PlanRef = ref
		if err := plan.Validate(); err != nil {
			t.Fatalf("plan selection rejected %q: %v", ref, err)
		}
	}
	for _, ref := range []string{"session:local", " " + order.PlanRef} {
		plan.PlanRef = ref
		if plan.Validate() == nil {
			t.Fatalf("selected an invalid plan: %q", ref)
		}
	}
	read := loadOperationVectors(t)["turn.read"].Result
	var turn api.TurnReadResult
	if err := json.Unmarshal(read, &turn); err != nil {
		t.Fatal(err)
	}
	turn.Turn.Result = &api.TurnResultView{PlanSelected: new(false), PlanRef: order.PlanRef}
	wire, err := codecFor(t, "turn.read").EncodeResult(turn)
	if err != nil || !bytes.Contains(wire, []byte(`"plan_selected":false`)) {
		t.Fatalf("lost stale selection: %s (%v)", wire, err)
	}
	turn.Turn.Result.PlanRevision = 1
	if turn.Validate() == nil {
		t.Fatal("stale selection claimed a revision")
	}
}
