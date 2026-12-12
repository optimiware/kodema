package thread

import (
	"slices"
	"strings"
	"testing"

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
		{in: "implement", wantErr: true},
		{in: "fix", wantErr: true},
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
