package definition

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/id"
)

func strPtr(v string) *string { return &v }

func TestValidateSupportsOptionalAndDefaultedInputSpecs(t *testing.T) {
	pipeline := Pipeline{
		Inputs: []id.InputKey{"repository", "target_ref", "work_branch"},
		InputSpecs: []InputSpec{
			{Key: "repository", Required: true},
			{Key: "target_ref", Required: false, Default: strPtr("refs/heads/main")},
			{Key: "work_branch", Required: false},
		},
		Actions: []Action{
			{
				Name:    "implement",
				Timeout: 10 * time.Minute,
				Container: &Container{
					Image:    "registry.example.com/agent@sha256:1234",
					Commands: []string{"run"},
					Outputs:  []id.OutputKey{"candidate"},
				},
			},
			{
				Name:    "review",
				Timeout: 24 * time.Hour,
				Request: &Request{
					Assignment: "role/reviewer",
					Subject: NewSubject(map[string]SubjectValue{
						"operation":   {Kind: SubjectLiteral, Literal: "git.ref.update"},
						"resource":    {Kind: SubjectReference, Reference: Reference{Input: true, Key: "repository"}},
						"ref":         {Kind: SubjectReference, Reference: Reference{Input: true, Key: "target_ref"}},
						"candidate":   {Kind: SubjectReference, Reference: Reference{Action: "implement", Key: "candidate"}},
						"work_branch": {Kind: SubjectReference, Reference: Reference{Input: true, Key: "work_branch", Optional: true}},
					}),
				},
			},
		},
	}

	if err := Validate(pipeline); err != nil {
		t.Fatalf("Validate(optional/defaulted pipeline) error = %v; want nil", err)
	}

	// JSON roundtrip preserves InputSpecs, Defaults, and Reference.Optional.
	raw, err := json.Marshal(pipeline)
	if err != nil {
		t.Fatalf("json.Marshal(pipeline): %v", err)
	}
	var roundtripped Pipeline
	if err := json.Unmarshal(raw, &roundtripped); err != nil {
		t.Fatalf("json.Unmarshal(pipeline): %v", err)
	}
	if !reflect.DeepEqual(roundtripped.InputSpecs, pipeline.InputSpecs) {
		t.Fatalf("roundtripped InputSpecs = %+v; want %+v", roundtripped.InputSpecs, pipeline.InputSpecs)
	}
	gotRef := roundtripped.Actions[1].Request.Subject.Fields()["work_branch"].Reference
	if !gotRef.Optional || !gotRef.Input || gotRef.Key != "work_branch" {
		t.Fatalf("roundtripped optional reference = %+v", gotRef)
	}
	reqRef := roundtripped.Actions[1].Request.Subject.Fields()["resource"].Reference
	if reqRef.Optional {
		t.Fatalf("required reference unexpectedly marked optional: %+v", reqRef)
	}

	// Snapshot clone isolates InputSpecs and Default pointers.
	snap := NewSnapshot(SnapshotInput{Pipeline: pipeline})
	*pipeline.InputSpecs[1].Default = "mutated"
	pipeline.InputSpecs[1].Key = "mutated"
	gotSpecs := snap.Pipeline().InputSpecs
	if gotSpecs[1].Key != "target_ref" || gotSpecs[1].Default == nil || *gotSpecs[1].Default != "refs/heads/main" {
		t.Fatalf("snapshot InputSpecs mutated: %+v", gotSpecs)
	}
}

func TestValidateRefusesInvalidInputSpecsAndOptionalReferences(t *testing.T) {
	baseAction := Action{
		Name:    "build",
		Timeout: 5 * time.Minute,
		Container: &Container{
			Image:    "registry.example.com/build@sha256:1234",
			Commands: []string{"make"},
			Outputs:  []id.OutputKey{"candidate"},
		},
	}

	cases := []struct {
		name     string
		pipeline Pipeline
	}{
		{
			name: "optional flag on output reference",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"repository"},
				Actions: []Action{
					baseAction,
					{
						Name:    "review",
						Timeout: time.Hour,
						Request: &Request{
							Assignment: "role/reviewer",
							Subject: NewSubject(map[string]SubjectValue{
								"candidate": {Kind: SubjectReference, Reference: Reference{Action: "build", Key: "candidate", Optional: true}},
							}),
						},
					},
				},
			},
		},
		{
			name: "optional flag on required input",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"repository"},
				InputSpecs: []InputSpec{
					{Key: "repository", Required: true},
				},
				Actions: []Action{
					{
						Name:    "review",
						Timeout: time.Hour,
						Request: &Request{
							Assignment: "role/reviewer",
							Subject: NewSubject(map[string]SubjectValue{
								"resource": {Kind: SubjectReference, Reference: Reference{Input: true, Key: "repository", Optional: true}},
							}),
						},
					},
				},
			},
		},
		{
			name: "optional flag on legacy string-only input",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"repository"},
				Actions: []Action{
					{
						Name:    "review",
						Timeout: time.Hour,
						Request: &Request{
							Assignment: "role/reviewer",
							Subject: NewSubject(map[string]SubjectValue{
								"resource": {Kind: SubjectReference, Reference: Reference{Input: true, Key: "repository", Optional: true}},
							}),
						},
					},
				},
			},
		},
		{
			name: "optional flag on defaulted input",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"target_ref"},
				InputSpecs: []InputSpec{
					{Key: "target_ref", Required: false, Default: strPtr("refs/heads/main")},
				},
				Actions: []Action{
					{
						Name:    "review",
						Timeout: time.Hour,
						Request: &Request{
							Assignment: "role/reviewer",
							Subject: NewSubject(map[string]SubjectValue{
								"ref": {Kind: SubjectReference, Reference: Reference{Input: true, Key: "target_ref", Optional: true}},
							}),
						},
					},
				},
			},
		},
		{
			name: "input_specs count mismatch",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"repository", "branch"},
				InputSpecs: []InputSpec{
					{Key: "repository", Required: true},
				},
				Actions: []Action{baseAction},
			},
		},
		{
			name: "input_specs key mismatch",
			pipeline: Pipeline{
				Inputs: []id.InputKey{"repository"},
				InputSpecs: []InputSpec{
					{Key: "other", Required: true},
				},
				Actions: []Action{baseAction},
			},
		},
		{
			name: "duplicate key in input_specs",
			pipeline: Pipeline{
				InputSpecs: []InputSpec{
					{Key: "repository", Required: true},
					{Key: "repository", Required: false},
				},
				Actions: []Action{baseAction},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := Validate(tc.pipeline); err == nil {
				t.Fatalf("%s: Validate() succeeded; want invalid_input", tc.name)
			} else {
				assertInvalidInput(t, err, tc.name)
			}
		})
	}
}

func TestResolveSubjectOmitsAbsentOptionalInputsAndPreservesRequiredStrictness(t *testing.T) {
	subject := NewSubject(map[string]SubjectValue{
		"operation":     {Kind: SubjectLiteral, Literal: "git.ref.update"},
		"resource":      {Kind: SubjectReference, Reference: Reference{Input: true, Key: "repository"}},
		"candidate":     {Kind: SubjectReference, Reference: Reference{Action: "work", Key: "candidate"}},
		"work_branch":   {Kind: SubjectReference, Reference: Reference{Input: true, Key: "work_branch", Optional: true}},
		"revision_note": {Kind: SubjectReference, Reference: Reference{Input: true, Key: "revision_note", Optional: true}},
	})
	succeeded := map[id.ActionName]map[id.OutputKey]string{
		"work": {"candidate": "1111111111111111111111111111111111111111"},
	}

	t.Run("omitted optional inputs are dropped cleanly without empty strings", func(t *testing.T) {
		resolved, err := ResolveSubject(subject, map[string]string{
			"repository": "git-shop-web",
		}, succeeded)
		if err != nil {
			t.Fatalf("ResolveSubject() error = %v", err)
		}
		want := map[string]SubjectValue{
			"operation": {Kind: SubjectLiteral, Literal: "git.ref.update"},
			"resource":  {Kind: SubjectLiteral, Literal: "git-shop-web"},
			"candidate": {Kind: SubjectLiteral, Literal: "1111111111111111111111111111111111111111"},
		}
		if got := resolved.Fields(); !reflect.DeepEqual(got, want) {
			t.Fatalf("resolved.Fields() = %#v; want %#v", got, want)
		}
	})

	t.Run("supplied optional inputs resolve to their exact literal values", func(t *testing.T) {
		resolved, err := ResolveSubject(subject, map[string]string{
			"repository":    "git-shop-web",
			"work_branch":   "refs/heads/work/fix-42",
			"revision_note": "",
		}, succeeded)
		if err != nil {
			t.Fatalf("ResolveSubject() error = %v", err)
		}
		want := map[string]SubjectValue{
			"operation":     {Kind: SubjectLiteral, Literal: "git.ref.update"},
			"resource":      {Kind: SubjectLiteral, Literal: "git-shop-web"},
			"candidate":     {Kind: SubjectLiteral, Literal: "1111111111111111111111111111111111111111"},
			"work_branch":   {Kind: SubjectLiteral, Literal: "refs/heads/work/fix-42"},
			"revision_note": {Kind: SubjectLiteral, Literal: ""},
		}
		if got := resolved.Fields(); !reflect.DeepEqual(got, want) {
			t.Fatalf("resolved.Fields() = %#v; want %#v", got, want)
		}
	})

	t.Run("missing required input still fails closed", func(t *testing.T) {
		if _, err := ResolveSubject(subject, map[string]string{"work_branch": "work/x"}, succeeded); err == nil {
			t.Fatal("ResolveSubject() succeeded with missing required input; want invalid_input")
		} else {
			assertInvalidInput(t, err, "missing required input")
		}
	})

	t.Run("missing action output still fails closed", func(t *testing.T) {
		if _, err := ResolveSubject(subject, map[string]string{"repository": "git-shop-web"}, nil); err == nil {
			t.Fatal("ResolveSubject() succeeded with missing action output; want invalid_input")
		} else {
			assertInvalidInput(t, err, "missing action output")
		}
	})
}
