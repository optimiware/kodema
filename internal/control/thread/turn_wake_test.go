package thread

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestParseServiceMentions(t *testing.T) {
	got := ParseServiceMentions([]string{
		"human/alice",
		"@human/bob",
		"@reviewer",
		"coder",
		"@coder",
		"service/",
		"@service/",
		"@@service/double",
		"service/bad.name",
		"service/bad id",
		"service/nested/path",
		"service/coder",
		"@service/coder",
		"  @service/reviewer-bot  ",
		"service/qa_1",
		"service/reviewer-bot",
		"service/" + strings.Repeat("a", id.MaxIDLength+1),
	})
	want := []service.ServiceID{"coder", "reviewer-bot", "qa_1"}
	if !slices.Equal(got, want) {
		t.Fatalf("ParseServiceMentions = %v; want %v", got, want)
	}

	if empty := ParseServiceMentions(nil); len(empty) != 0 {
		t.Fatalf("ParseServiceMentions(nil) = %v; want empty", empty)
	}
	if empty := ParseServiceMentions([]string{"human/alice", "@reviewer", "role/engineer"}); len(empty) != 0 {
		t.Fatalf("ParseServiceMentions(non-service) = %v; want empty", empty)
	}
}

func TestParseTurnModeAndSession(t *testing.T) {
	modeCases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: DefaultTurnMode},
		{in: "   ", want: DefaultTurnMode},
		{in: "chat", want: "chat"},
		{in: " plan ", want: "plan"},
		{in: "implement", want: "implement"},
		{in: "fix", want: "fix"},
		{in: "CHAT", wantErr: true},
		{in: "review", wantErr: true},
		{in: "deploy", wantErr: true},
	}
	for _, tc := range modeCases {
		got, err := ParseTurnMode(tc.in)
		if tc.wantErr {
			if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
				t.Fatalf("ParseTurnMode(%q) err = %v (class=%q); want invalid_input", tc.in, err, class)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("ParseTurnMode(%q) = (%q, %v); want (%q, nil)", tc.in, got, err, tc.want)
		}
	}

	sessionCases := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", want: DefaultTurnSession},
		{in: "  ", want: DefaultTurnSession},
		{in: "reuse", want: "reuse"},
		{in: " fresh ", want: "fresh"},
		{in: "new", wantErr: true},
		{in: "FRESH", wantErr: true},
	}
	for _, tc := range sessionCases {
		got, err := ParseTurnSession(tc.in)
		if tc.wantErr {
			if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
				t.Fatalf("ParseTurnSession(%q) err = %v (class=%q); want invalid_input", tc.in, err, class)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("ParseTurnSession(%q) = (%q, %v); want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
}

func TestTurnPipelineName(t *testing.T) {
	// Short service IDs use exact "_kodema-turn-<serviceID>" without hashing.
	short, err := TurnPipelineName("coder")
	if err != nil {
		t.Fatalf("TurnPipelineName(coder): %v", err)
	}
	if short != "_kodema-turn-coder" {
		t.Fatalf("TurnPipelineName(coder) = %q; want _kodema-turn-coder", short)
	}

	// Boundary length: exactly id.MaxIDLength without truncation.
	exactLen := id.MaxIDLength - len(TurnPipelinePrefix)
	exactID := service.ServiceID(strings.Repeat("x", exactLen))
	exactName, err := TurnPipelineName(exactID)
	if err != nil {
		t.Fatalf("TurnPipelineName(exact): %v", err)
	}
	if len(exactName) != id.MaxIDLength || exactName != TurnPipelinePrefix+string(exactID) {
		t.Fatalf("TurnPipelineName(exact) = %q (len=%d)", exactName, len(exactName))
	}

	// Overlong service ID truncates cleanly and appends deterministic 8-hex SHA-256 suffix.
	longID := service.ServiceID(strings.Repeat("a", id.MaxIDLength-1) + "1")
	longID2 := service.ServiceID(strings.Repeat("a", id.MaxIDLength-1) + "2")
	longName1, err := TurnPipelineName(longID)
	if err != nil {
		t.Fatalf("TurnPipelineName(longID): %v", err)
	}
	longName2, err := TurnPipelineName(longID2)
	if err != nil {
		t.Fatalf("TurnPipelineName(longID2): %v", err)
	}
	if len(longName1) != id.MaxIDLength {
		t.Fatalf("len(longName1) = %d; want %d", len(longName1), id.MaxIDLength)
	}
	if !strings.HasPrefix(longName1, TurnPipelinePrefix) {
		t.Fatalf("longName1 = %q; missing prefix %q", longName1, TurnPipelinePrefix)
	}
	sum := sha256.Sum256([]byte(longID))
	wantSuffix := "-" + hex.EncodeToString(sum[:])[:8]
	if !strings.HasSuffix(longName1, wantSuffix) {
		t.Fatalf("longName1 = %q; want suffix %q", longName1, wantSuffix)
	}
	if longName1 == longName2 {
		t.Fatalf("distinct overlong service IDs collided on %q", longName1)
	}

	// Invalid service IDs fail closed with InvalidInput.
	for _, bad := range []service.ServiceID{"", "bad.id", "a/b", "has space"} {
		if _, err := TurnPipelineName(bad); err == nil {
			t.Fatalf("TurnPipelineName(%q) unexpectedly succeeded", bad)
		} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("TurnPipelineName(%q) err = %v (class=%q); want invalid_input", bad, err, class)
		}
	}
}

func TestBuildTurnPipelineYAML(t *testing.T) {
	raw, err := BuildTurnPipelineYAML("coder-1")
	if err != nil {
		t.Fatalf("BuildTurnPipelineYAML: %v", err)
	}

	// Must match CLI YAML byte-for-byte.
	const wantYAML = `completes_thread: false
inputs:
  - key: mode
    kind: string
    required: true
  - key: repository
    kind: string
    required: false
  - key: base_ref
    kind: string
    required: false
  - key: session
    kind: string
    required: false
actions:
  - name: turn
    request: service/coder-1
    timeout: 30m
    subject:
      mode:
        from: inputs.mode
      repository:
        from: inputs.repository
      base_ref:
        from: inputs.base_ref
      session:
        from: inputs.session
    outputs:
      - branch
      - candidate
      - summary_key
      - plan_key
      - session_id
`
	if string(raw) != wantYAML {
		t.Fatalf("BuildTurnPipelineYAML mismatch:\ngot:\n%s\nwant:\n%s", string(raw), wantYAML)
	}

	// Must parse cleanly through pipeline.Decode with expected action, timeout, inputs, and outputs.
	decoded, err := pipeline.Decode(raw, pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("pipeline.Decode(BuildTurnPipelineYAML): %v", err)
	}
	if len(decoded.Actions) != 1 {
		t.Fatalf("decoded actions len = %d; want 1", len(decoded.Actions))
	}
	act := decoded.Actions[0]
	if act.Name != "turn" || act.Request == nil || act.Request.Assignment != "service/coder-1" {
		t.Fatalf("decoded action = %+v; want request service/coder-1", act)
	}
	if act.Timeout != 30*time.Minute {
		t.Fatalf("decoded action timeout = %s; want 30m", act.Timeout)
	}
	wantOutputs := []id.OutputKey{"branch", "candidate", "summary_key", "plan_key", "session_id"}
	if !slices.Equal(act.Request.Outputs, wantOutputs) {
		t.Fatalf("decoded action outputs = %v; want %v", act.Request.Outputs, wantOutputs)
	}

	// Invalid service ID rejected cleanly.
	if _, err := BuildTurnPipelineYAML("bad/service"); err == nil {
		t.Fatal("BuildTurnPipelineYAML(bad/service) unexpectedly succeeded")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("BuildTurnPipelineYAML(bad/service) err = %v (class=%q); want invalid_input", err, class)
	}
}
