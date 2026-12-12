package client

import (
	"bufio"
	"strings"
	"testing"
)

func TestReadNextSSEFrame(t *testing.T) {
	raw := strings.Join([]string{
		": keepalive comment",
		"id: cursor-idle",
		"event: ignored-without-data",
		"",
		"id: bad\x00id",
		"id: frame-1",
		"event:  preserved-leading-space",
		"data: line 1",
		"data:  line 2",
		"data",
		"",
		"id: trailing-without-blank-line",
	}, "\n") + "\n"

	scanner := bufio.NewScanner(strings.NewReader(raw))
	var emptyIDs []string
	frame, ok, err := readNextSSEFrame(scanner, func(id string) {
		emptyIDs = append(emptyIDs, id)
	})
	if err != nil || !ok {
		t.Fatalf("first frame = (%+v, %v, %v); want ok", frame, ok, err)
	}
	if len(emptyIDs) != 1 || emptyIDs[0] != "cursor-idle" {
		t.Fatalf("emptyIDs = %v; want [cursor-idle]", emptyIDs)
	}
	if frame.id != "frame-1" {
		t.Fatalf("frame.id = %q; want frame-1", frame.id)
	}
	if frame.eventType != " preserved-leading-space" {
		t.Fatalf("frame.eventType = %q; want single leading space stripped only", frame.eventType)
	}
	if want := "line 1\n line 2\n"; frame.payload != want {
		t.Fatalf("frame.payload = %q; want %q", frame.payload, want)
	}

	// NUL id must be ignored rather than overwriting a valid id.
	nulScanner := bufio.NewScanner(strings.NewReader("id: good-id\nid: bad\x00overwrite\ndata: ok\n\n"))
	nulFrame, ok, err := readNextSSEFrame(nulScanner, nil)
	if err != nil || !ok || nulFrame.id != "good-id" || nulFrame.payload != "ok" {
		t.Fatalf("nulFrame = (%+v, %v, %v); want id=good-id payload=ok", nulFrame, ok, err)
	}

	// Trailing incomplete frame reaches clean EOF.
	eofFrame, ok, err := readNextSSEFrame(scanner, nil)
	if err != nil || ok || eofFrame != (sseFrame{}) {
		t.Fatalf("EOF frame = (%+v, %v, %v); want zero, false, nil", eofFrame, ok, err)
	}
}
