package api

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"io"
	"strings"
)

const (
	IntentBuild    = "build"
	IntentStage    = "stage"
	IntentDelivery = "delivery"

	// MaxSafeRevision is the largest integer representable exactly by both SDKs.
	MaxSafeRevision = 1<<53 - 1
)

func validVersion(n uint64) bool { return n > 0 && n <= MaxSafeRevision }

func validOID(value string) bool {
	return validCommitOID(value) && value == strings.ToLower(value) && strings.Trim(value, "0") != ""
}

func validTip(value string) bool { return value == "" || validOID(value) }

func validCodingRef(ref string) bool {
	branch, ok := strings.CutPrefix(ref, "refs/heads/")
	return ok && branch != "HEAD" && ValidBranchName(branch)
}

func validTargetRef(ref string) bool {
	branch := strings.TrimPrefix(ref, "refs/heads/")
	root, _, _ := strings.Cut(branch, "/")
	return validCodingRef(ref) && root != "work" && root != "internal"
}

func validWorkRef(ref string) bool {
	return strings.HasPrefix(ref, "refs/heads/work/") && validCodingRef(ref)
}

func validRepositoryID(id string) bool {
	return validID(id) && id != "git-admin" && id != "admin"
}

func validKey(key string) bool { return len(key) <= 64 && validOutputKey(key) }

func validActionName(name string) bool {
	return validKey(name) && !strings.Contains(name, "_") && !strings.Contains(name, "--") && !strings.HasSuffix(name, "-")
}

// decodeContinuity refuses the lossy defaults of encoding/json v1 (including
// case folding, replacement runes, duplicate keys and null -> zero). Check
// required zero-valued fields before decoding into their Go representations.
func decodeContinuity[T any](data []byte, dst *T, required ...string) error {
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	if dec.PeekKind() != '{' {
		return invalid("expected a JSON object")
	}
	seen := make(map[string]bool)
	var name string
	for {
		t, err := dec.ReadToken()
		if err == io.EOF {
			break
		}
		if err != nil || t.Kind() == 'n' {
			return invalid("invalid JSON or null member")
		}
		if t.Kind() == '"' {
			s := t.String()
			if !validThreadText(s) {
				return invalid("invalid UTF-8 or NUL")
			}
			if dec.StackDepth() == 1 {
				if _, n := dec.StackIndex(1); n%2 == 1 {
					name = s
					seen[s] = true
				} else if s == "" {
					// Optional identifiers and selectors cannot be collapsed
					// to omission. A Tip, by contrast, can be explicitly empty.
					switch name {
					case "intent", "instruction", "target_ref", "work_commit", "plan_ref", "summary", "summary_ref", "expected_base",
						"work_origin", "work_action_name", "default_target_ref", "stale_reason", "previous_work_ref",
						"reviewed_candidate", "applied_candidate", "current_ref_commit":
						return invalid("%s must not be empty", name)
					}
					if strings.HasSuffix(name, "_id") {
						return invalid("%s must not be empty", name)
					}
				}
			}
		}
	}
	for _, name := range required {
		if !seen[name] {
			return invalid("missing %s", name)
		}
	}
	var decoded T
	if err := jsonv2.Unmarshal(data, &decoded, jsonv2.RejectUnknownMembers(true)); err != nil {
		return invalid("invalid JSON member or value")
	}
	*dst = decoded
	return nil
}

// ThreadRunOptions are caller assertions, never a coding pin. Nil means
// omitted; in particular [] replaces the references, "" asserts no candidate
// and 0 compares the initial revision. Keep original KV spelling and order
// through receipt fingerprinting. Intent omission never opts in to Build.
type ThreadRunOptions struct {
	Intent               string   `json:"intent,omitempty" schema:"intent"`
	Instruction          string   `json:"instruction,omitempty" schema:"instruction"`
	References           []string `json:"references,omitzero" schema:"run_refs"`
	RepositoryResourceID string   `json:"repository_resource_id,omitempty" schema:"id"`
	TargetRef            string   `json:"target_ref,omitempty" schema:"target_ref"`
	AgentServiceID       string   `json:"agent_service_id,omitempty" schema:"id"`
	ExpectedWorkCommit   *string  `json:"expected_work_commit,omitempty" schema:"tip"`
	ExpectedWorkRevision *uint64  `json:"expected_work_revision,omitempty" schema:"revision"`
}

// HasRunOptions includes explicit empty and zero assertions.
func (o ThreadRunOptions) HasRunOptions() bool {
	return o.Intent != "" || o.Instruction != "" || o.References != nil ||
		o.RepositoryResourceID != "" || o.TargetRef != "" || o.AgentServiceID != "" ||
		o.ExpectedWorkCommit != nil || o.ExpectedWorkRevision != nil
}

func (o ThreadRunOptions) validate(pipeline string, inputs map[string]string, completes *bool) error {
	switch o.Intent {
	case "", IntentBuild:
	case IntentStage, IntentDelivery:
		if pipeline == "" {
			return invalid("stage and delivery require pipeline_id")
		}
	default:
		return invalid("unknown thread intent")
	}
	if o.Intent != "" && completes != nil && *completes != (o.Intent == IntentDelivery) {
		return invalid("completes_thread conflicts with intent")
	}
	if o.Intent != IntentBuild && (o.RepositoryResourceID != "" || o.TargetRef != "" || o.AgentServiceID != "") {
		return invalid("coding selectors require explicit build intent")
	}
	if o.RepositoryResourceID != "" && !validRepositoryID(o.RepositoryResourceID) ||
		o.TargetRef != "" && !validTargetRef(o.TargetRef) || o.AgentServiceID != "" && !validID(o.AgentServiceID) {
		return invalid("invalid coding selector")
	}
	if o.Instruction != "" && (strings.TrimSpace(o.Instruction) == "" || validateThreadBody(o.Instruction) != nil) {
		return invalid("instruction must be nonblank UTF-8 of at most 48 KiB")
	}
	if err := validateThreadRefs(o.References); err != nil {
		return err
	}
	for _, ref := range o.References {
		if _, _, ok := ParseKVRef(ref); !ok || strings.TrimSpace(ref) != ref {
			return invalid("references must be durable KV pointers")
		}
	}
	if o.ExpectedWorkCommit != nil && !validTip(*o.ExpectedWorkCommit) ||
		o.ExpectedWorkRevision != nil && *o.ExpectedWorkRevision > MaxSafeRevision {
		return invalid("invalid candidate guard")
	}
	if o.HasRunOptions() {
		for k, v := range inputs {
			if !validThreadText(k) || !validThreadText(v) || o.Intent != "" && !validKey(k) {
				return invalid("invalid coding input")
			}
		}
	}
	return validateInputs(inputs)
}

func (r *ThreadStartRequest) UnmarshalJSON(data []byte) error {
	type wire ThreadStartRequest
	return decodeContinuity(data, (*wire)(r))
}

func (r *ThreadRestartRequest) UnmarshalJSON(data []byte) error {
	type wire ThreadRestartRequest
	return decodeContinuity(data, (*wire)(r))
}

func (r *ThreadCreateAndStartRequest) UnmarshalJSON(data []byte) error {
	type wire ThreadCreateAndStartRequest
	return decodeContinuity(data, (*wire)(r))
}
