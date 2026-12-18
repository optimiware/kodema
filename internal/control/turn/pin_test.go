package turn

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/fault"
)

func initialPin() PinnedContext {
	return PinnedContext{
		RepositoryBindingID: "private", RepositoryBindingSHA256: [32]byte{1},
		RepositoryResourceID: "git-cart", RepositoryBindingVersion: 3, Repository: "shop/cart",
		TargetRef: "refs/heads/main", BaseCommit: strings.Repeat("a", 40),
		WorkRef: "refs/heads/work/t1", WorkRefUnborn: true,
	}
}

func TestSubmissionPinRejectsShadowContext(t *testing.T) {
	m := ThreadMeta{ID: "t1", PinnedContext: initialPin()}
	p, err := submissionPin(m, map[string]string{"repository": m.Repository, "base_ref": m.TargetRef, "mode": "plan"})
	if err != nil || p.CheckoutCommit() != m.BaseCommit || p.WorkCommit != "" || !p.WorkRefUnborn ||
		p.RepositoryBindingID != "" || p.RepositoryBindingSHA256 != [32]byte{} {
		t.Fatalf("submission pin %+v: %v", p, err)
	}
	for _, key := range []string{"repository", "repo_path", "resource", "resource_id", "repository_resource_id",
		"base_ref", "target_ref", "work_ref", "work_commit", "checkout_commit", "work_revision", "work_ref_unborn",
		"summary_ref", "plan_ref", "plan_revision", "repository_binding_id", "repository_binding_sha256"} {
		if _, err := submissionPin(m, map[string]string{key: "spoof"}); err == nil {
			t.Errorf("accepted %q metadata", key)
		}
	}
	m.WorkRefUnborn = false
	if _, err := submissionPin(m, nil); err == nil {
		t.Fatal("accepted a populated initial work ref")
	}
}

func TestStoredCodingPinCannotBecomeLegacyOrChangeCheckout(t *testing.T) {
	p := initialPin()
	id, err := newTurnID("event-1", p)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(PinView(p))
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePin(id, "t1", raw)
	if err != nil || got.RepositoryBindingID != "" || got.RepositoryBindingSHA256 != [32]byte{} ||
		got.CheckoutCommit() != p.BaseCommit || got.WorkCommit != "" || !got.WorkRefUnborn {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	for _, bad := range []string{"", "{", "null", "{}", "[]", `{"repository":"other"}`,
		`{"base_commit":"a"}`, `{"plan_revision":"1"}`, `{"work_revision":0}`,
		strings.Replace(string(raw), `"work_revision":0,`, "", 1),
		strings.Replace(string(raw), `"work_ref_unborn":true`, `"work_ref_unborn":false`, 1),
		strings.Replace(string(raw), `"plan_revision":0`, `"plan_revision":null`, 1),
		strings.ReplaceAll(string(raw), p.BaseCommit, strings.Repeat("b", 40)),
		strings.Replace(string(raw), `"repository":`, `"repository_binding_id":"private","repository":`, 1),
	} {
		_, err := DecodePin(id, "t1", []byte(bad))
		if class, _ := fault.ClassOf(err); class != fault.InternalFailure {
			t.Errorf("corrupt snapshot %q: %v", bad, err)
		}
	}
	if _, err := DecodePin(id, "other", raw); err == nil {
		t.Fatal("accepted a different thread's work ref")
	}
}

func TestLegacyPinDecodeRejectsLossyFields(t *testing.T) {
	for _, bad := range []string{`{"work_commit":null}`, `{"plan_revision":null}`, `{"repository":"bad\u0000path"}`,
		`{"plan_ref":"a","plan_ref":"b"}`, `{"work_revision":0}`, `null`} {
		if _, err := DecodePin("turn-old", "t1", []byte(bad)); err == nil {
			t.Errorf("accepted legacy corruption: %s", bad)
		}
	}
	for _, raw := range []string{`{}`, `{"work_commit":"legacy-sha","plan_ref":"opaque:null\\u0000"}`} {
		if _, err := DecodePin("turn-old", "t1", []byte(raw)); err != nil {
			t.Errorf("refused valid legacy pin %s: %v", raw, err)
		}
	}
}

func TestPlanRequiresBothObservedFences(t *testing.T) {
	p := initialPin()
	p.WorkCommit, p.WorkRevision, p.WorkRefUnborn = strings.Repeat("1", 40), 1, false
	p.WorkOrigin, p.WorkActor, p.WorkAt = coding.Adoption, &coding.Actor{Kind: "human", ID: "alice"}, new(time.Unix(100, 0).UTC())
	p.WorkRef = "refs/heads/work/recovery." + strings.Repeat("1", 32)
	p.PlanRevision, p.PlanRef = 2, "kv:sha256:"+strings.Repeat("a", 64)
	pin, err := submissionPin(ThreadMeta{ID: "t1", PinnedContext: p}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tr := Turn{PinnedContext: pin}
	if !tr.CanSelectPlan(2, p) || tr.CanSelectPlan(1, p) {
		t.Fatal("expected revision not compared to the observed plan")
	}
	for name, change := range map[string]func(*PinnedContext){
		"ABA":          func(p *PinnedContext) { p.WorkRevision += 2 },
		"candidate":    func(p *PinnedContext) { p.WorkCommit = strings.Repeat("2", 40) },
		"binding":      func(p *PinnedContext) { p.RepositoryBindingVersion++ },
		"repository":   func(p *PinnedContext) { p.RepositoryResourceID = "other" },
		"path":         func(p *PinnedContext) { p.Repository = "other" },
		"base":         func(p *PinnedContext) { p.BaseCommit = strings.Repeat("b", 40) },
		"unborn alone": func(p *PinnedContext) { p.WorkRefUnborn = true },
		"rotation":     func(p *PinnedContext) { p.WorkRef = "refs/heads/work/recovery." + strings.Repeat("2", 32) },
		"target":       func(p *PinnedContext) { p.TargetRef = "refs/heads/other" },
		"new plan":     func(p *PinnedContext) { p.PlanRevision++ },
	} {
		next := p
		change(&next)
		if tr.CanSelectPlan(2, next) || tr.CanSelectPlan(next.PlanRevision, next) {
			t.Errorf("selected against changed %s", name)
		}
	}
}
