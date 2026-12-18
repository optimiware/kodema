package pipeline_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

type fakeRefHeadResolver struct {
	calls  []pipeline.RefHeadResolveRequest
	result pipeline.RefHeadResolveResult
	err    error
}

func codingFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("../../../docs/specs/fixtures/thread-continuity/" + name)
	requireNoError(t, err, name)
	return data
}

func codingRequest(t *testing.T, name, intent string) pipeline.AdmitRequest {
	t.Helper()
	var order api.ExecutionWorkOrder
	requireNoError(t, json.Unmarshal(codingFixture(t, "work-order.json"), &order), "work order fixture")
	context := &pipeline.ResolvedCodingContext{Intent: intent, Pin: *order.Pin(), Feedback: order.Feedback}
	if name == "container" || name == "delivery" {
		context.ExpectedBase = order.ExpectedBase
	}
	return pipeline.AdmitRequest{
		Scope: projectScope("tenant-a", "project-a"), DefaultTimeout: time.Minute,
		Definition: pipeline.Definition{ID: pipeline.PipelineID(name), Version: 1, YAML: codingFixture(t, name+".yaml")},
		Thread: pipeline.ThreadContext{
			ThreadID: "t1", ParentID: "parent", Title: order.Title, Description: order.Description,
			Metadata: []byte(`{"priority":"normal"}`), Conversation: []byte{},
			References: order.References, Instruction: order.Instruction, HandoffAnswer: order.HandoffAnswer,
			Coding: context,
		},
	}
}

func unbornPin(length int) api.CodingPin {
	base := strings.Repeat("a", length)
	return api.CodingPin{
		RepositoryResourceID: "git-cart", Repository: "shop/cart", WorkRef: "refs/heads/work/t1",
		CodingRevision: api.CodingRevision{
			RepositoryBindingVersion: 3, TargetRef: "refs/heads/main", BaseCommit: base,
			WorkRefUnborn: true, CheckoutCommit: base,
		},
	}
}

func TestCodingFirstBuildAndOptionalRequestSubject(t *testing.T) {
	heads := &fakeRefHeadResolver{}
	service, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}, RefHeads: heads})
	requireNoError(t, err, "admission")
	for _, length := range []int{40, 64} {
		req := codingRequest(t, "service", api.IntentBuild)
		pin := unbornPin(length)
		req.Thread.Coding = &pipeline.ResolvedCodingContext{Intent: api.IntentBuild, Pin: pin}
		req.Thread.Instruction, req.Thread.HandoffAnswer = "", ""
		// The legacy fields are never a source for an absent coding candidate.
		req.Thread.WorkCommit = strings.Repeat("e", length)
		req.Thread.WorkRef = "refs/heads/legacy"
		got, err := service.Admit(t.Context(), req)
		requireNoError(t, err, "first service build")
		s := got.Snapshot
		if !reflect.DeepEqual(s.WorkOrder.Pin(), &pin) || s.WorkOrder.Instruction != req.Thread.Description ||
			s.ExplicitInstruction != "" || s.InputBindings["previous"] != "thread.work_commit" || len(s.OrdinaryInputs()) != 0 {
			t.Fatalf("wrong initial order or provenance: %+v %+v", s.WorkOrder, s.InputBindings)
		}
		values := map[string]string{}
		for k, v := range s.Inputs {
			values[string(k)] = v
		}
		if !maps.Equal(values, map[string]string{"repo": "shop/cart", "resource_id": "git-cart", "branch": pin.WorkRef,
			"checkout": pin.BaseCommit, "revision": "0", "unborn": "true"}) {
			t.Fatalf("initial inputs: %v", values)
		}
		subject, err := definition.ResolveSubject(got.Actions[0].Request.Subject, values, nil)
		requireNoError(t, err, "service subject")
		if fields := subject.Fields(); fields["checkout_commit"].Literal != pin.BaseCommit || fields["work_revision"].Literal != "0" {
			t.Fatalf("service subject: %v", fields)
		} else if _, ok := fields["work_commit"]; ok {
			t.Fatal("absent candidate was supplied to service")
		}
		if got.Actions[0].PublishesRevision.Summary != "summary_key" || got.Actions[1].ChecksRevision.From != "implement.outputs.candidate" {
			t.Fatalf("declarations: %+v", got.Actions)
		}
		req = codingRequest(t, "container", api.IntentBuild)
		req.Thread.Coding = &pipeline.ResolvedCodingContext{Intent: api.IntentBuild, Pin: pin, ExpectedBase: pin.BaseCommit}
		first, err := service.Admit(t.Context(), req)
		requireNoError(t, err, "first container build")
		for _, key := range []id.InputKey{"previous", "plan", "summary"} {
			if _, present := first.Snapshot.Inputs[key]; present || first.Snapshot.InputBindings[key] == "" {
				t.Fatalf("missing optional %s must retain only its binding", key)
			}
		}
	}
	if len(heads.calls) != 0 {
		t.Fatalf("coding admission consulted legacy HEAD: %+v", heads.calls)
	}
}

func TestCodingRebindAndImmutableOrder(t *testing.T) {
	service, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}})
	requireNoError(t, err, "admission")
	req := codingRequest(t, "container", api.IntentBuild)
	req.Inputs = map[id.InputKey]string{"suite": ""}
	want := req.Thread.Instruction
	req.Thread.Conversation = []byte(`[{"body":"not part of the order"}]`)
	admitted, err := service.Admit(t.Context(), req)
	requireNoError(t, err, "build")
	s := admitted.Snapshot
	var expected api.ExecutionWorkOrder
	requireNoError(t, json.Unmarshal(codingFixture(t, "work-order.json"), &expected), "fixture")
	if !reflect.DeepEqual(api.ExecutionWorkOrder(*s.WorkOrder), expected) || s.ExplicitInstruction != want {
		t.Fatalf("admission does not match work-order.json: %+v", s.WorkOrder)
	}
	if s.Inputs["initial"] != expected.BaseCommit || s.Inputs["target_tip"] != expected.ExpectedBase ||
		s.Inputs["checkout"] != expected.WorkCommit || s.Inputs["task"] != want || s.Inputs["plan"] != expected.PlanRef ||
		s.Inputs["summary"] != expected.SummaryRef || !maps.Equal(s.OrdinaryInputs(), map[id.InputKey]string{"suite": ""}) {
		t.Fatalf("unexpected inputs: %v", s.Inputs)
	}
	ordinary := s.OrdinaryInputs()
	ordinary["suite"] = "edit"
	req.Inputs["suite"] = "edit"
	req.Thread.Coding.Pin.WorkActor.ID = "edited"
	*req.Thread.Coding.Pin.WorkAt = time.Time{}
	req.Thread.Coding.Feedback[0].Note = "edited"
	req.Thread.Coding.Feedback[0].References[0] = "edited"
	req.Thread.References[0] = "edited"
	s.Metadata["priority"] = "edited"
	s.References[1] = "edited"
	extracted := s.WorkOrder.Pin()
	extracted.WorkActor.ID = "changed-through-pin"
	*extracted.WorkAt = time.Time{}
	if !reflect.DeepEqual(api.ExecutionWorkOrder(*s.WorkOrder), expected) || s.Inputs["suite"] != "" {
		t.Fatal("admitted work order aliases source context, snapshot or continuation")
	}

	req = codingRequest(t, "container", api.IntentBuild)
	req.Thread.Coding.Pin.WorkRef = "refs/heads/work/recovery." + strings.Repeat("d", 32)
	req.Thread.Coding.Pin.WorkRefUnborn = true
	req.Thread.Instruction = ""
	req.Thread.References = []string{api.NormalizeKVURI(expected.PlanRef), expected.PlanRef, "opaque:question"}
	rebound, err := service.Admit(t.Context(), req)
	requireNoError(t, err, "rotated branch")
	r := rebound.Snapshot
	if !r.WorkOrder.WorkRefUnborn || r.Inputs["previous"] != expected.WorkCommit || r.Inputs["checkout"] != expected.WorkCommit ||
		r.ExplicitInstruction != "" || r.Inputs["task"] != req.Thread.HandoffAnswer || r.OrdinaryInputs()["suite"] != "unit" ||
		!reflect.DeepEqual(r.WorkOrder.References, []string{expected.PlanRef, expected.PlanRef, "opaque:question"}) {
		t.Fatalf("wrong rebound order: %+v inputs=%v", r.WorkOrder, r.Inputs)
	}
}

func TestCodingBaseDoesNotObserveLiveTarget(t *testing.T) {
	req := codingRequest(t, "service", api.IntentBuild)
	req.Definition.YAML = []byte(`settles_thread: false
inputs:
  - {key: first, from: thread.base_commit, required: true}
  - {key: plan_number, from: thread.plan_revision}
  - {key: branch_absent, from: thread.work_ref_unborn}
  - {key: extra, kind: number, default: 42}
actions:
  - {name: edit, image: agent, commands: [edit], outputs: [sha], publishes_revision: {commit: sha}}
  - {name: test, image: checker, commands: [check]}
`)
	req.Thread.Metadata = nil
	req.Thread.Coding.Pin.PlanRevision = 12
	heads := &fakeRefHeadResolver{}
	service, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: &fakeResolver{}, RefHeads: heads})
	requireNoError(t, err, "admission")
	got, err := service.Admit(t.Context(), req)
	requireNoError(t, err, "base only")
	if len(heads.calls) != 0 || got.Snapshot.WorkOrder.ExpectedBase != "" || got.Snapshot.WorkOrder.Metadata == nil ||
		got.Actions[1].ChecksRevision != nil || !maps.Equal(got.Snapshot.Inputs, map[id.InputKey]string{
		"first": req.Thread.Coding.Pin.BaseCommit, "plan_number": "12", "branch_absent": "false", "extra": "42",
	}) {
		t.Fatalf("unexpected base-only snapshot: %+v", got.Snapshot)
	}
}

func TestCodingRefusesOverridesAndMissingSources(t *testing.T) {
	registry := &fakeResolver{}
	service, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{Resolver: registry})
	requireNoError(t, err, "admission")
	for _, tc := range []struct{ name, value, reason string }{
		{"zero", "", "missing_input"},
		{"equal", strings.Repeat("1", 40), "invalid_field"},
		{"different", strings.Repeat("9", 40), "invalid_field"},
		{"empty", "", "invalid_field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := codingRequest(t, "verify", api.IntentStage)
			if tc.name == "zero" {
				req.Thread.Coding = &pipeline.ResolvedCodingContext{Intent: api.IntentStage, Pin: unbornPin(40)}
			} else {
				req.Inputs = map[id.InputKey]string{"candidate": tc.value}
			}
			_, err := service.Admit(t.Context(), req)
			requireFaultClass(t, err, fault.InvalidInput)
			detail, ok := errors.AsType[*pipeline.BindingError](err)
			if !ok || detail.Field != "candidate" || detail.Reason != tc.reason {
				t.Fatalf("wrong binding error: %v", err)
			}
		})
	}
	if registry.callCount() != 0 {
		t.Fatal("input rejection occurred after registry resolution")
	}
}

func (f *fakeRefHeadResolver) ResolveRefHead(_ context.Context, req pipeline.RefHeadResolveRequest) (pipeline.RefHeadResolveResult, error) {
	f.calls = append(f.calls, req)
	if f.err != nil {
		return pipeline.RefHeadResolveResult{}, f.err
	}
	return f.result, nil
}

func TestDecodeOptionalAndDefaultedInputsYAMLAndJSONRoundtrip(t *testing.T) {
	doc := []byte(`inputs:
  - repository
  - key: target_ref
    default: refs/heads/main
  - key: expected_base
    default: auto
  - name: work_branch
    optional: true
  - name: retries
    kind: number
    optional: true
    default: 3
  - key: dry_run
    kind: boolean
    default: false
  - key: note
    default: ""
actions:
  - name: work
    image: registry.example.com/agent:1
    commands: [run-agent]
    outputs: [candidate]
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: work.outputs.candidate}
      work_branch: {from: inputs.work_branch}
      note: {from: inputs.note}
`)

	decoded, err := pipeline.Decode(doc, pipeline.DefaultLimits)
	requireNoError(t, err, "Decode mixed required/optional/defaulted inputs")

	wantKeys := []id.InputKey{"repository", "target_ref", "expected_base", "work_branch", "retries", "dry_run", "note"}
	if !reflect.DeepEqual(decoded.Inputs, wantKeys) {
		t.Fatalf("Inputs = %v; want %v", decoded.Inputs, wantKeys)
	}
	if len(decoded.InputSpecs) != len(wantKeys) {
		t.Fatalf("InputSpecs len = %d; want %d", len(decoded.InputSpecs), len(wantKeys))
	}

	specByKey := make(map[id.InputKey]definition.InputSpec, len(decoded.InputSpecs))
	for _, spec := range decoded.InputSpecs {
		specByKey[spec.Key] = spec
	}
	if !specByKey["repository"].Required || specByKey["repository"].Default != nil {
		t.Fatalf("repository spec = %+v; want required with no default", specByKey["repository"])
	}
	if specByKey["target_ref"].Required || specByKey["target_ref"].Default == nil || *specByKey["target_ref"].Default != "refs/heads/main" {
		t.Fatalf("target_ref spec = %+v; want optional default refs/heads/main", specByKey["target_ref"])
	}
	if specByKey["expected_base"].Required || specByKey["expected_base"].Default == nil || *specByKey["expected_base"].Default != "auto" {
		t.Fatalf("expected_base spec = %+v; want optional default auto", specByKey["expected_base"])
	}
	if specByKey["work_branch"].Required || specByKey["work_branch"].Default != nil {
		t.Fatalf("work_branch spec = %+v; want optional with no default", specByKey["work_branch"])
	}
	if specByKey["retries"].Required || specByKey["retries"].Default == nil || *specByKey["retries"].Default != "3" {
		t.Fatalf("retries spec = %+v; want optional default 3", specByKey["retries"])
	}
	if specByKey["dry_run"].Required || specByKey["dry_run"].Default == nil || *specByKey["dry_run"].Default != "false" {
		t.Fatalf("dry_run spec = %+v; want optional default false", specByKey["dry_run"])
	}
	if specByKey["note"].Required || specByKey["note"].Default == nil || *specByKey["note"].Default != "" {
		t.Fatalf("note spec = %+v; want optional default empty string", specByKey["note"])
	}

	// Only optional inputs without defaults get Reference.Optional=true.
	fields := decoded.Actions[1].Request.Subject.Fields()
	if !fields["work_branch"].Reference.Optional {
		t.Fatalf("work_branch reference should be optional: %+v", fields["work_branch"])
	}
	for _, strictField := range []string{"resource", "ref", "expected_base", "candidate", "note"} {
		if fields[strictField].Reference.Optional {
			t.Fatalf("subject field %q should not be optional: %+v", strictField, fields[strictField])
		}
	}

	// JSON roundtrip of decoded definition.Pipeline preserves everything.
	raw, err := json.Marshal(decoded)
	requireNoError(t, err, "json.Marshal(decoded)")
	var restored definition.Pipeline
	requireNoError(t, json.Unmarshal(raw, &restored), "json.Unmarshal(decoded)")
	if !reflect.DeepEqual(restored.InputSpecs, decoded.InputSpecs) {
		t.Fatalf("JSON roundtrip InputSpecs = %+v; want %+v", restored.InputSpecs, decoded.InputSpecs)
	}
	if !restored.Actions[1].Request.Subject.Fields()["work_branch"].Reference.Optional {
		t.Fatalf("JSON roundtrip lost Reference.Optional")
	}
}

func TestDecodeRefusesMalformedInputDefaultsAndAliases(t *testing.T) {
	cases := map[string]string{
		"both key and name": `inputs:
  - key: repo
    name: repo
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"both required and optional": `inputs:
  - key: repo
    required: true
    optional: false
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"null default": `inputs:
  - key: branch
    default: null
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"empty null default": `inputs:
  - key: branch
    default:
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"non-string default for string kind": `inputs:
  - key: branch
    default: 42
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"non-number default for number kind": `inputs:
  - key: retries
    kind: number
    default: many
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"invalid boolean default": `inputs:
  - key: dry_run
    kind: boolean
    default: "maybe"
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
		"sequence default": `inputs:
  - key: items
    default: [a, b]
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`,
	}

	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := pipeline.Decode([]byte(doc), pipeline.DefaultLimits)
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}
}

func TestAdmissionAppliesDefaultsOmitsOptionalInputsAndSnapshotsExpectedBaseAuto(t *testing.T) {
	const pinnedSHA = "1234567890abcdef1234567890abcdef12345678"

	doc := []byte(`inputs:
  - repository
  - key: target_ref
    default: refs/heads/main
  - key: expected_base
    default: auto
  - key: work_branch
    required: false
actions:
  - name: work
    image: registry.example.com/agent:1
    commands: [run-agent]
    outputs: [candidate]
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: work.outputs.candidate}
      work_branch: {from: inputs.work_branch}
`)

	refResolver := &fakeRefHeadResolver{
		result: pipeline.RefHeadResolveResult{
			ResourceID: resource.ResourceID("git-shop-web"),
			Ref:        "refs/heads/main",
			Commit:     pinnedSHA,
		},
	}
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
		Resolver: &fakeResolver{},
		RefHeads: refResolver,
	})
	requireNoError(t, err, "NewAdmissionService")

	callerInputs := map[id.InputKey]string{"repository": "git-shop-web"}
	result, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
		Scope:          projectScope("tenant-a", "project-a"),
		Definition:     pipeline.Definition{Name: "deliver", YAML: doc},
		Inputs:         callerInputs,
		DefaultTimeout: 5 * time.Minute,
	})
	requireNoError(t, err, "Admit unified pipeline with defaults + expected_base auto")

	// Caller map was never mutated.
	if len(callerInputs) != 1 || callerInputs["repository"] != "git-shop-web" {
		t.Fatalf("callerInputs mutated: %v", callerInputs)
	}

	// RefHeadResolver received exact scope, repo, and defaulted ref.
	if len(refResolver.calls) != 1 {
		t.Fatalf("refResolver calls = %d; want 1", len(refResolver.calls))
	}
	call := refResolver.calls[0]
	if call.Scope != projectScope("tenant-a", "project-a") || call.Repository != "git-shop-web" || call.Ref != "refs/heads/main" {
		t.Fatalf("refResolver call = %+v", call)
	}

	// Snapshot inputs record the pinned SHA (NEVER "auto"), defaulted target_ref,
	// and omit the absent optional work_branch input.
	wantInputs := map[id.InputKey]string{
		"repository":    "git-shop-web",
		"target_ref":    "refs/heads/main",
		"expected_base": pinnedSHA,
	}
	if !reflect.DeepEqual(result.Snapshot.Inputs, wantInputs) {
		t.Fatalf("Snapshot.Inputs = %v; want %v", result.Snapshot.Inputs, wantInputs)
	}
	if _, present := result.Snapshot.Inputs["work_branch"]; present {
		t.Fatalf("omitted optional input work_branch unexpectedly materialized in Snapshot.Inputs")
	}

	// Downstream subject resolution resolves expected_base to the pinned SHA and
	// cleanly omits work_branch without failing or emitting "".
	admittedInputs := make(map[string]string, len(result.Snapshot.Inputs))
	for k, v := range result.Snapshot.Inputs {
		admittedInputs[string(k)] = v
	}
	resolvedSubject, err := definition.ResolveSubject(
		result.Actions[1].Request.Subject,
		admittedInputs,
		map[id.ActionName]map[id.OutputKey]string{
			"work": {"candidate": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		},
	)
	requireNoError(t, err, "ResolveSubject")
	fields := resolvedSubject.Fields()
	if fields["expected_base"].Literal != pinnedSHA {
		t.Fatalf("resolved subject expected_base = %q; want %q", fields["expected_base"].Literal, pinnedSHA)
	}
	if _, exists := fields["work_branch"]; exists {
		t.Fatalf("resolved subject unexpectedly included omitted optional field work_branch: %+v", fields["work_branch"])
	}
}

func TestAdmissionExpectedBaseAutoVariantsAndErrors(t *testing.T) {
	const shaMain = "1111111111111111111111111111111111111111"
	const shaRelease = "2222222222222222222222222222222222222222"

	legacyDoc := []byte(`inputs: [repository, expected_base]
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      expected_base: {from: inputs.expected_base}
`)

	t.Run("explicit auto:<branch> normalizes short branch name", func(t *testing.T) {
		refResolver := &fakeRefHeadResolver{
			result: pipeline.RefHeadResolveResult{
				ResourceID: "git-app",
				Ref:        "refs/heads/release/v1",
				Commit:     shaRelease,
			},
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refResolver,
		})
		requireNoError(t, err, "NewAdmissionService")

		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:      projectScope("tenant-a", "project-a"),
			Definition: pipeline.Definition{Name: "deliver", YAML: legacyDoc},
			Inputs: map[id.InputKey]string{
				"repository":    "git-app",
				"expected_base": api.ExpectedBaseAutoPrefix + "release/v1",
			},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit auto:release/v1")
		if len(refResolver.calls) != 1 || refResolver.calls[0].Ref != "refs/heads/release/v1" {
			t.Fatalf("refResolver calls = %+v; want Ref=refs/heads/release/v1", refResolver.calls)
		}
		if res.Snapshot.Inputs["expected_base"] != shaRelease {
			t.Fatalf("expected_base = %q; want %q", res.Snapshot.Inputs["expected_base"], shaRelease)
		}
	})

	t.Run("explicit empty expected_base overrides default auto for unborn ref creation", func(t *testing.T) {
		docWithDefault := []byte(`inputs:
  - repository
  - key: expected_base
    default: auto
actions:
  - name: review
    request: role/reviewer
    subject:
      operation: git.ref.update
      resource: {from: inputs.repository}
      expected_base: {from: inputs.expected_base}
`)
		refResolver := &fakeRefHeadResolver{
			err: fault.New(fault.InternalFailure, "must not be called when caller overrides expected_base"),
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refResolver,
		})
		requireNoError(t, err, "NewAdmissionService")

		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:      projectScope("tenant-a", "project-a"),
			Definition: pipeline.Definition{Name: "seed", YAML: docWithDefault},
			Inputs: map[id.InputKey]string{
				"repository":    "git-app",
				"expected_base": "",
			},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit explicit empty expected_base")
		if len(refResolver.calls) != 0 {
			t.Fatalf("refResolver called %d times; want 0", len(refResolver.calls))
		}
		if got, ok := res.Snapshot.Inputs["expected_base"]; !ok || got != "" {
			t.Fatalf("expected_base = (%q, %v); want (\"\", true)", got, ok)
		}
	})

	t.Run("unconfigured ref-head resolver refuses expected_base auto", func(t *testing.T) {
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
		})
		requireNoError(t, err, "NewAdmissionService")

		_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:      projectScope("tenant-a", "project-a"),
			Definition: pipeline.Definition{Name: "deliver", YAML: legacyDoc},
			Inputs: map[id.InputKey]string{
				"repository":    "git-app",
				"expected_base": api.ExpectedBaseAuto,
			},
			DefaultTimeout: 5 * time.Minute,
		})
		requireFaultClass(t, err, fault.UnsupportedCapability)
	})

	t.Run("missing repository input delegates empty repository to RefHeadResolver for project default", func(t *testing.T) {
		noRepoDoc := []byte(`inputs: [expected_base]
actions:
  - name: review
    request: role/reviewer
    subject:
      expected_base: {from: inputs.expected_base}
`)
		refResolver := &fakeRefHeadResolver{
			result: pipeline.RefHeadResolveResult{
				ResourceID: resource.ResourceID("git-project-a"),
				Ref:        "refs/heads/main",
				Commit:     shaMain,
			},
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refResolver,
		})
		requireNoError(t, err, "NewAdmissionService")

		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          projectScope("tenant-a", "project-a"),
			Definition:     pipeline.Definition{Name: "deliver", YAML: noRepoDoc},
			Inputs:         map[id.InputKey]string{"expected_base": api.ExpectedBaseAuto},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit without repository input")
		if len(refResolver.calls) != 1 {
			t.Fatalf("refResolver calls = %d; want 1", len(refResolver.calls))
		}
		call := refResolver.calls[0]
		if call.Scope != projectScope("tenant-a", "project-a") || call.Repository != "" || call.Ref != "" {
			t.Fatalf("refResolver call = %+v; want scope=tenant-a/project-a repo=\"\" ref=\"\"", call)
		}
		if res.Snapshot.Inputs["expected_base"] != shaMain {
			t.Fatalf("expected_base = %q; want %q", res.Snapshot.Inputs["expected_base"], shaMain)
		}
	})

	t.Run("missing repository input with auto:<ref> delegates empty repository and normalized ref", func(t *testing.T) {
		noRepoDoc := []byte(`inputs: [expected_base]
actions:
  - name: review
    request: role/reviewer
    subject:
      expected_base: {from: inputs.expected_base}
`)
		refResolver := &fakeRefHeadResolver{
			result: pipeline.RefHeadResolveResult{
				ResourceID: resource.ResourceID("git-project-a"),
				Ref:        "refs/heads/release/v1",
				Commit:     shaRelease,
			},
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refResolver,
		})
		requireNoError(t, err, "NewAdmissionService")

		res, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          projectScope("tenant-a", "project-a"),
			Definition:     pipeline.Definition{Name: "deliver", YAML: noRepoDoc},
			Inputs:         map[id.InputKey]string{"expected_base": api.ExpectedBaseAutoPrefix + "release/v1"},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit auto:release/v1 without repository input")
		if len(refResolver.calls) != 1 || refResolver.calls[0].Repository != "" || refResolver.calls[0].Ref != "refs/heads/release/v1" {
			t.Fatalf("refResolver calls = %+v; want repo=\"\" ref=refs/heads/release/v1", refResolver.calls)
		}
		if res.Snapshot.Inputs["expected_base"] != shaRelease {
			t.Fatalf("expected_base = %q; want %q", res.Snapshot.Inputs["expected_base"], shaRelease)
		}
	})

	t.Run("missing repository input propagates RefHeadResolver NotFound and InvalidInput errors", func(t *testing.T) {
		noRepoDoc := []byte(`inputs: [expected_base]
actions:
  - name: review
    request: role/reviewer
    subject:
      expected_base: {from: inputs.expected_base}
`)
		for name, resolverErr := range map[string]error{
			"no git repo in project":   fault.New(fault.NotFound, "project has no registered git repository"),
			"multiple ambiguous repos": fault.New(fault.InvalidInput, "project has multiple git repositories; expected_base: auto requires a repository or resource_id input"),
		} {
			t.Run(name, func(t *testing.T) {
				wantClass, _ := fault.ClassOf(resolverErr)
				refResolver := &fakeRefHeadResolver{err: resolverErr}
				admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
					Resolver: &fakeResolver{},
					RefHeads: refResolver,
				})
				requireNoError(t, err, "NewAdmissionService")

				_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
					Scope:          projectScope("tenant-a", "project-a"),
					Definition:     pipeline.Definition{Name: "deliver", YAML: noRepoDoc},
					Inputs:         map[id.InputKey]string{"expected_base": api.ExpectedBaseAuto},
					DefaultTimeout: 5 * time.Minute,
				})
				requireFaultClass(t, err, wantClass)
				if len(refResolver.calls) != 1 || refResolver.calls[0].Repository != "" {
					t.Fatalf("refResolver calls = %+v; want single call with empty repository", refResolver.calls)
				}
			})
		}
	})

	t.Run("explicit repository input precedence stays unchanged over pipeline repository and project default", func(t *testing.T) {
		doc := []byte(`repository: git-pipeline-default
inputs:
  - key: resource_id
    optional: true
  - key: repository
    optional: true
  - key: resource
    optional: true
  - key: repo_path
    optional: true
  - key: expected_base
    default: auto
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`)
		cases := []struct {
			name     string
			inputs   map[id.InputKey]string
			wantRepo string
		}{
			{
				name: "resource_id wins over repository, resource, repo_path, and pipeline repository",
				inputs: map[id.InputKey]string{
					"resource_id": "git-from-resource-id",
					"repository":  "git-from-repository",
					"resource":    "git-from-resource",
					"repo_path":   "from/repo-path",
				},
				wantRepo: "git-from-resource-id",
			},
			{
				name: "repository wins over resource, repo_path, and pipeline repository",
				inputs: map[id.InputKey]string{
					"repository": "git-from-repository",
					"resource":   "git-from-resource",
					"repo_path":  "from/repo-path",
				},
				wantRepo: "git-from-repository",
			},
			{
				name: "resource wins over repo_path and pipeline repository",
				inputs: map[id.InputKey]string{
					"resource":  "git-from-resource",
					"repo_path": "from/repo-path",
				},
				wantRepo: "git-from-resource",
			},
			{
				name: "repo_path wins over pipeline repository",
				inputs: map[id.InputKey]string{
					"repo_path": "from/repo-path",
				},
				wantRepo: "from/repo-path",
			},
			{
				name:     "pipeline repository wins over empty project default",
				inputs:   nil,
				wantRepo: "git-pipeline-default",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				refResolver := &fakeRefHeadResolver{
					result: pipeline.RefHeadResolveResult{
						ResourceID: resource.ResourceID(tc.wantRepo),
						Ref:        "refs/heads/main",
						Commit:     shaMain,
					},
				}
				admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
					Resolver: &fakeResolver{},
					RefHeads: refResolver,
				})
				requireNoError(t, err, "NewAdmissionService")

				_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
					Scope:          projectScope("tenant-a", "project-a"),
					Definition:     pipeline.Definition{Name: "prec", YAML: doc},
					Inputs:         tc.inputs,
					DefaultTimeout: 5 * time.Minute,
				})
				requireNoError(t, err, "Admit")
				if len(refResolver.calls) != 1 || refResolver.calls[0].Repository != tc.wantRepo {
					t.Fatalf("refResolver calls = %+v; want repository=%q", refResolver.calls, tc.wantRepo)
				}
			})
		}
	})

	t.Run("malformed auto ref is refused", func(t *testing.T) {
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: &fakeRefHeadResolver{result: pipeline.RefHeadResolveResult{Commit: shaMain}},
		})
		requireNoError(t, err, "NewAdmissionService")

		for _, bad := range []string{"auto:", "auto:refs/heads/bad..ref", "auto:bad ref", "auto:/leading"} {
			_, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
				Scope:      projectScope("tenant-a", "project-a"),
				Definition: pipeline.Definition{Name: "deliver", YAML: legacyDoc},
				Inputs: map[id.InputKey]string{
					"repository":    "git-app",
					"expected_base": bad,
				},
				DefaultTimeout: 5 * time.Minute,
			})
			requireFaultClass(t, err, fault.InvalidInput)
		}
	})

	t.Run("unborn or missing ref propagates NotFound", func(t *testing.T) {
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: &fakeRefHeadResolver{
				err: fault.New(fault.NotFound, `ref "refs/heads/main" on repository "git-app" does not exist (unborn)`),
			},
		})
		requireNoError(t, err, "NewAdmissionService")

		_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:      projectScope("tenant-a", "project-a"),
			Definition: pipeline.Definition{Name: "deliver", YAML: legacyDoc},
			Inputs: map[id.InputKey]string{
				"repository":    "git-app",
				"expected_base": api.ExpectedBaseAuto,
			},
			DefaultTimeout: 5 * time.Minute,
		})
		requireFaultClass(t, err, fault.NotFound)
	})

	t.Run("non-SHA or null OID from resolver is rejected as internal failure", func(t *testing.T) {
		for _, badCommit := range []string{"", "auto", "not-a-sha", strings.Repeat("0", 40), strings.Repeat("A", 40)} {
			admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
				Resolver: &fakeResolver{},
				RefHeads: &fakeRefHeadResolver{
					result: pipeline.RefHeadResolveResult{ResourceID: "git-app", Ref: "refs/heads/main", Commit: badCommit},
				},
			})
			requireNoError(t, err, "NewAdmissionService")

			_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
				Scope:      projectScope("tenant-a", "project-a"),
				Definition: pipeline.Definition{Name: "deliver", YAML: legacyDoc},
				Inputs: map[id.InputKey]string{
					"repository":    "git-app",
					"expected_base": api.ExpectedBaseAuto,
				},
				DefaultTimeout: 5 * time.Minute,
			})
			requireFaultClass(t, err, fault.InternalFailure)
		}
	})

	t.Run("request subject with only omitted optional inputs is refused at admission", func(t *testing.T) {
		allOptionalDoc := []byte(`inputs:
  - key: note
    required: false
actions:
  - name: review
    request: role/reviewer
    subject:
      note: {from: inputs.note}
`)
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
		})
		requireNoError(t, err, "NewAdmissionService")

		_, err = admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          projectScope("tenant-a", "project-a"),
			Definition:     pipeline.Definition{Name: "all-opt", YAML: allOptionalDoc},
			Inputs:         nil,
			DefaultTimeout: 5 * time.Minute,
		})
		requireFaultClass(t, err, fault.InvalidInput)
	})
}

func TestNormalizeGitRefAndCommitSHAValidation(t *testing.T) {
	validRefs := map[string]string{
		"main":               "refs/heads/main",
		"release/v1.2":       "refs/heads/release/v1.2",
		"refs/heads/main":    "refs/heads/main",
		"refs/tags/v1.0.0":   "refs/tags/v1.0.0",
		"refs/heads/feat/42": "refs/heads/feat/42",
	}
	for input, want := range validRefs {
		got, err := pipeline.NormalizeGitRef(input)
		requireNoError(t, err, "NormalizeGitRef("+input+")")
		if got != want {
			t.Fatalf("NormalizeGitRef(%q) = %q; want %q", input, got, want)
		}
	}
	for _, bad := range []string{"", " ", "/main", "refs/", "refs/heads/", "refs/heads/a..b", "refs/heads/a@{b}", "refs/heads/a b", "refs/heads/.hidden", "refs/heads/main.lock", "refs/heads/main."} {
		if got, err := pipeline.NormalizeGitRef(bad); err == nil {
			t.Fatalf("NormalizeGitRef(%q) = %q; want error", bad, got)
		}
	}

	if !pipeline.IsValidGitCommitSHA(strings.Repeat("a", 40)) {
		t.Fatal("expected valid 40-char SHA-1")
	}
	if !pipeline.IsValidGitCommitSHA(strings.Repeat("b", 64)) {
		t.Fatal("expected valid 64-char SHA-256")
	}
	for _, bad := range []string{"", "auto", strings.Repeat("0", 40), strings.Repeat("0", 64), strings.Repeat("A", 40), strings.Repeat("g", 40), strings.Repeat("a", 39)} {
		if pipeline.IsValidGitCommitSHA(bad) {
			t.Fatalf("IsValidGitCommitSHA(%q) = true; want false", bad)
		}
	}
}

func TestDecodeRejectsMalformedAutoExpectedBaseDefaults(t *testing.T) {
	badDefaults := []string{
		"auto:",
		"auto:refs/heads/a..b",
		"auto:bad ref",
		"auto:/leading-slash",
	}
	for _, bad := range badDefaults {
		t.Run(bad, func(t *testing.T) {
			doc := []byte("inputs:\n  - key: expected_base\n    default: " + bad + "\nactions:\n  - name: build\n    image: registry.example.com/build:1\n    commands: [make]\n")
			_, err := pipeline.Decode(doc, pipeline.DefaultLimits)
			requireFaultClass(t, err, fault.InvalidInput)
		})
	}
	for _, good := range []string{"auto", "auto:main", "auto:refs/heads/release/v1", "1111111111111111111111111111111111111111"} {
		t.Run("valid_"+good, func(t *testing.T) {
			doc := []byte("inputs:\n  - key: expected_base\n    default: \"" + good + "\"\nactions:\n  - name: build\n    image: registry.example.com/build:1\n    commands: [make]\n")
			_, err := pipeline.Decode(doc, pipeline.DefaultLimits)
			requireNoError(t, err, "Decode valid expected_base default "+good)
		})
	}
}

func TestDecodeJSONStructuredInputsAndPipelineLevelRepositoryAutoFallback(t *testing.T) {
	const sha256Commit = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	t.Run("JSON-formatted pipeline decodes structured inputs cleanly", func(t *testing.T) {
		jsonDoc := []byte(`{
  "inputs": [
    "repository",
    {"name": "work_branch", "optional": true},
    {"key": "target_ref", "default": "refs/heads/main"},
    {"key": "expected_base", "default": "auto"}
  ],
  "actions": [
    {
      "name": "work",
      "image": "registry.example.com/agent:1",
      "commands": ["run-agent"],
      "outputs": ["candidate"]
    },
    {
      "name": "review",
      "request": "role/reviewer",
      "subject": {
        "operation": "git.ref.update",
        "resource": {"from": "inputs.repository"},
        "ref": {"from": "inputs.target_ref"},
        "expected_base": {"from": "inputs.expected_base"},
        "candidate": {"from": "work.outputs.candidate"},
        "work_branch": {"from": "inputs.work_branch"}
      }
    }
  ]
}`)
		decoded, err := pipeline.Decode(jsonDoc, pipeline.DefaultLimits)
		requireNoError(t, err, "Decode JSON pipeline")

		wantKeys := []id.InputKey{"repository", "work_branch", "target_ref", "expected_base"}
		if !reflect.DeepEqual(decoded.Inputs, wantKeys) {
			t.Fatalf("JSON Inputs = %v; want %v", decoded.Inputs, wantKeys)
		}
		fields := decoded.Actions[1].Request.Subject.Fields()
		if !fields["work_branch"].Reference.Optional {
			t.Fatalf("work_branch reference should be optional: %+v", fields["work_branch"])
		}
		if fields["target_ref"].Reference.Optional || fields["expected_base"].Reference.Optional {
			t.Fatalf("defaulted references must not be optional: %+v", fields)
		}

		// Admit with 64-char SHA-256 commit OID resolved for expected_base: auto.
		refHeads := &fakeRefHeadResolver{
			result: pipeline.RefHeadResolveResult{
				ResourceID: resource.ResourceID("git-json-app"),
				Ref:        "refs/heads/main",
				Commit:     sha256Commit,
			},
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refHeads,
		})
		requireNoError(t, err, "NewAdmissionService")

		admitted, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          projectScope("tenant-a", "project-a"),
			Definition:     pipeline.Definition{Name: "json-pipe", YAML: jsonDoc},
			Inputs:         map[id.InputKey]string{"repository": "git-json-app"},
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit JSON pipeline")
		if admitted.Snapshot.Inputs["expected_base"] != sha256Commit {
			t.Fatalf("admitted expected_base = %q; want %q", admitted.Snapshot.Inputs["expected_base"], sha256Commit)
		}
		if _, present := admitted.Snapshot.Inputs["work_branch"]; present {
			t.Fatalf("omitted optional work_branch should stay absent: %+v", admitted.Snapshot.Inputs)
		}
	})

	t.Run("expected_base auto falls back to pipeline-level repository when no repository input is declared", func(t *testing.T) {
		doc := []byte(`repository: git-shop-web
inputs:
  - key: expected_base
    default: auto
actions:
  - name: build
    image: registry.example.com/build:1
    commands: [make]
`)
		refHeads := &fakeRefHeadResolver{
			result: pipeline.RefHeadResolveResult{
				ResourceID: resource.ResourceID("git-shop-web"),
				Ref:        "refs/heads/main",
				Commit:     sha256Commit,
			},
		}
		admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
			Resolver: &fakeResolver{},
			RefHeads: refHeads,
		})
		requireNoError(t, err, "NewAdmissionService")

		admitted, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
			Scope:          projectScope("tenant-a", "project-a"),
			Definition:     pipeline.Definition{Name: "repo-level", YAML: doc},
			Inputs:         nil,
			DefaultTimeout: 5 * time.Minute,
		})
		requireNoError(t, err, "Admit pipeline-level repository fallback")
		if len(refHeads.calls) != 1 || refHeads.calls[0].Repository != "git-shop-web" {
			t.Fatalf("refHeads.calls = %+v; want single call for repository=git-shop-web", refHeads.calls)
		}
		if admitted.Snapshot.Inputs["expected_base"] != sha256Commit {
			t.Fatalf("admitted expected_base = %q; want %q", admitted.Snapshot.Inputs["expected_base"], sha256Commit)
		}
	})
}

func TestUsesTemplateWithOptionalInputsAndAutoExpectedBase(t *testing.T) {
	const pinnedCommit = "11223344556677889900aabbccddeeff00112233"

	doc := []byte(`inputs:
  - resource_id
  - name: target_ref
    default: refs/heads/main
  - key: expected_base
    default: auto
  - name: review_note
    optional: true
actions:
  - name: implement
    uses: kodema/opencode@v1
    with:
      image: registry.example.com/opencode@sha256:49f756463ad9dcfb9b6ade54d7d6f15476e7214f46a65b4b0c55d46845b12f70
      prompt: "Implement the feature."
  - name: review
    uses: kodema/review-gate@v1
    with:
      resource: {from: inputs.resource_id}
      ref: {from: inputs.target_ref}
      expected_base: {from: inputs.expected_base}
      candidate: {from: implement.outputs.commit}
    subject:
      review_note: {from: inputs.review_note}
`)

	rendered, err := pipeline.RenderPipelineYAML(doc, pipeline.RenderOptions{Limits: pipeline.DefaultLimits})
	requireNoError(t, err, "RenderPipelineYAML")
	if strings.Contains(string(rendered), "uses:") {
		t.Fatalf("rendered YAML must expand uses templates:\n%s", string(rendered))
	}

	decoded, err := pipeline.Decode(doc, pipeline.DefaultLimits)
	requireNoError(t, err, "Decode templated pipeline")
	if len(decoded.Actions) != 2 || decoded.Actions[1].Request == nil {
		t.Fatalf("expected 2 actions with request action at index 1, got %+v", decoded.Actions)
	}
	decodedFields := decoded.Actions[1].Request.Subject.Fields()
	if !decodedFields["review_note"].Reference.Optional {
		t.Fatalf("review_note reference should be optional after template expansion: %+v", decodedFields["review_note"])
	}
	if decodedFields["expected_base"].Reference.Optional || decodedFields["ref"].Reference.Optional {
		t.Fatalf("defaulted references must not be optional: %+v", decodedFields)
	}

	refHeads := &fakeRefHeadResolver{
		result: pipeline.RefHeadResolveResult{
			ResourceID: resource.ResourceID("git-shop-web"),
			Ref:        "refs/heads/main",
			Commit:     pinnedCommit,
		},
	}
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
		Resolver: &fakeResolver{},
		RefHeads: refHeads,
	})
	requireNoError(t, err, "NewAdmissionService")

	admitted, err := admission.Admit(t.Context(), pipeline.AdmitRequest{
		Scope:          projectScope("tenant-a", "project-a"),
		Definition:     pipeline.Definition{Name: "templated-auto", YAML: doc},
		Inputs:         map[id.InputKey]string{"resource_id": "git-shop-web"},
		DefaultTimeout: 5 * time.Minute,
	})
	requireNoError(t, err, "Admit templated pipeline")

	if strings.Contains(string(admitted.Snapshot.YAMLBytes()), "uses:") {
		t.Fatalf("admitted snapshot YAML must be canonical expanded YAML, got:\n%s", string(admitted.Snapshot.YAMLBytes()))
	}
	if admitted.Snapshot.Inputs["expected_base"] != pinnedCommit {
		t.Fatalf("admitted expected_base = %q; want %q", admitted.Snapshot.Inputs["expected_base"], pinnedCommit)
	}
	if admitted.Snapshot.Inputs["target_ref"] != "refs/heads/main" {
		t.Fatalf("admitted target_ref = %q; want refs/heads/main", admitted.Snapshot.Inputs["target_ref"])
	}
	if _, present := admitted.Snapshot.Inputs["review_note"]; present {
		t.Fatalf("omitted optional review_note must stay absent from snapshot inputs: %+v", admitted.Snapshot.Inputs)
	}
	if len(refHeads.calls) != 1 || refHeads.calls[0].Repository != "git-shop-web" || refHeads.calls[0].Ref != "refs/heads/main" {
		t.Fatalf("refHeads.calls = %+v; want single call for git-shop-web refs/heads/main", refHeads.calls)
	}
	admittedFields := admitted.Actions[1].Request.Subject.Fields()
	if !admittedFields["review_note"].Reference.Optional {
		t.Fatalf("admitted review_note reference must stay optional: %+v", admittedFields["review_note"])
	}
	stringInputs := make(map[string]string, len(admitted.Snapshot.Inputs))
	for key, val := range admitted.Snapshot.Inputs {
		stringInputs[string(key)] = val
	}
	resolvedSubject, err := definition.ResolveSubject(
		admitted.Actions[1].Request.Subject,
		stringInputs,
		map[id.ActionName]map[id.OutputKey]string{
			"implement": {"commit": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		},
	)
	requireNoError(t, err, "ResolveSubject for expanded review-gate")
	resolvedFields := resolvedSubject.Fields()
	if _, present := resolvedFields["review_note"]; present {
		t.Fatalf("omitted optional review_note must be omitted from resolved subject: %+v", resolvedFields)
	}
	if resolvedFields["expected_base"].Literal != pinnedCommit {
		t.Fatalf("resolved subject expected_base = %+v; want %q", resolvedFields["expected_base"], pinnedCommit)
	}
	if resolvedFields["ref"].Literal != "refs/heads/main" || resolvedFields["resource"].Literal != "git-shop-web" {
		t.Fatalf("resolved subject = %+v; want resource=git-shop-web ref=refs/heads/main", resolvedFields)
	}
}
