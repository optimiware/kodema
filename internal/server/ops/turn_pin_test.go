package opsapp

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/kv"
	"github.com/optimiware/kodema/internal/control/turn"
)

func TestTurnViewCodingPins(t *testing.T) {
	data, err := os.ReadFile("testdata/turn-pins.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]jsontext.Value
	if err := json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	item := turn.Turn{
		ID: "turn-1", ThreadID: "t1", ServiceID: "agent-a", InvokedBy: "alice", FrameID: "f1",
		Mode: "plan", SessionPolicy: "fresh", State: turn.StateDone, Version: 3, Attempt: 1,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(time.Minute), ClaimTokenHash: []byte("never public"),
	}
	if turnViewOf(item).PinnedContext != nil {
		t.Fatal("repo-free chat gained a pin")
	}
	p := coding.Pin{
		RepositoryBindingID: "private", RepositoryBindingSHA256: [32]byte{42},
		RepositoryResourceID: "git-cart", RepositoryBindingVersion: 3, Repository: "shop/cart",
		TargetRef: "refs/heads/main", BaseCommit: strings.Repeat("a", 40),
		WorkRef: "refs/heads/work/t1", WorkRefUnborn: true,
	}
	plan := string(kv.KeyFor([]byte("plan")))
	check := func(name string, selected bool, revision uint64) {
		t.Helper()
		item.PinnedContext = p
		item.Result = &turn.Result{PlanRef: plan, PlanRevision: revision, PlanSelected: &selected}
		view := turnViewOf(item)
		if err := view.Validate(); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(view)
		if err != nil || strings.Contains(string(raw), "claim_token") {
			t.Fatalf("invalid turn view: %s / %v", raw, err)
		}
		var wire struct {
			Pin    jsontext.Value             `json:"pinned_context"`
			Result map[string]json.RawMessage `json:"result"`
		}
		want := fixtures[name]
		if err := json.Unmarshal(raw, &wire); err != nil || wire.Pin.Canonicalize() != nil || want.Canonicalize() != nil || !bytes.Equal(wire.Pin, want) {
			t.Fatalf("%s pinned_context: %s / %v", name, wire.Pin, err)
		}
		if string(wire.Result["plan_selected"]) != strconv.FormatBool(selected) ||
			(wire.Result["plan_revision"] != nil) != selected {
			t.Fatalf("incorrect plan selection: %s", raw)
		}
		var decoded api.TurnView
		if err := json.Unmarshal(raw, &decoded); err != nil || decoded.Validate() != nil || decoded.PinnedContext.Pin() == nil {
			t.Fatalf("cannot consume %s: %v", name, err)
		}
	}
	check("initial", false, 0)
	p.WorkRevision, p.WorkRefUnborn, p.WorkCommit = 1, false, strings.Repeat("1", 40)
	p.WorkOrigin, p.WorkAt, p.WorkActor = coding.Producer, &at, &coding.Actor{Kind: "service", ID: "agent-a"}
	p.WorkExecutionID, p.WorkActionName = "e1", "implement"
	p.PlanRef, p.PlanRevision, p.SummaryRef = plan, 1, string(kv.KeyFor([]byte("summary")))
	check("published", true, 2)
	p.WorkRef, p.WorkRefUnborn = "refs/heads/work/recovery.0123456789abcdef0123456789abcdef", true
	check("reset", false, 0)
}

func TestTurnClaimCannotChangeCheckoutRESTAndMCP(t *testing.T) {
	rest := func(raw []byte) (any, error) {
		return api.DecodeRESTRequest("turn.claim", raw, map[string]string{"turn": "t"})
	}
	mcp := func(raw []byte) (any, error) {
		args, err := api.DecodeMCPOperationArguments("turn.claim", raw)
		if err != nil {
			return nil, err
		}
		return api.DecodeMCPOperationRequest("turn.claim", args.Input)
	}
	for name, decode := range map[string]func([]byte) (any, error){"REST": rest, "MCP": mcp} {
		t.Run(name, func(t *testing.T) {
			for _, raw := range []string{
				`{"turn_id":"t","pinned_context":{}}`,
				`{"turn_id":"t","pinned_context":{"work_commit":"legacy-sha","plan_revision":0}}`,
				`{"turn_id":"t","pinned_context":null}`,
				`{"turn_id":"t","pinned_context":{},"PINNED_CONTEXT":null}`,
				`{"turn_id":"t","pinned_context":{"repository":"ok","Repository":"wrong"}}`,
				`{"turn_id":"t","pinned_context":{"plan_revision":null}}`,
				`{"turn_id":"t","pinned_context":{"work_commit":"bad\u0000sha"}}`,
				`{"turn_id":"t","pinned_context":{"checkout_commit":"untrusted"}}`,
			} {
				if _, err := decode([]byte(raw)); err == nil {
					t.Errorf("accepted %s", raw)
				}
			}
			for _, raw := range []string{`{"turn_id":"t"}`, `{"turn_id":"t","claim_nonce":"12345678901234567890123456789012"}`} {
				if _, err := decode([]byte(raw)); err != nil {
					t.Errorf("refused claim %s: %v", raw, err)
				}
			}
		})
	}
}
