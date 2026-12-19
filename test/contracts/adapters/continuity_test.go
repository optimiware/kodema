package adaptercontract

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/control/coding"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/test/support/continuity"
)

func TestCodingContinuityMemory(t *testing.T) {
	continuity.Run(t, memory.New())
}

func TestCodingDefaultsMemory(t *testing.T) {
	continuity.RunDefaults(t, memory.New())
}

func TestThreadRunIntentMemory(t *testing.T) {
	continuity.RunIntent(t, memory.New())
}

func TestCodingBindingIdentityMemory(t *testing.T) {
	continuity.RunBindingIdentity(t, memory.New())
}

func TestCodingPinContract(t *testing.T) {
	fixture := func(name string, dst any) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "specs", "fixtures", "thread-continuity", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, dst); err != nil {
			t.Fatal(err)
		}
	}
	var conflicts struct {
		Validation struct {
			SHA256  string   `json:"valid_sha256"`
			Commits []string `json:"invalid_expected_work_commit"`
			Targets []string `json:"invalid_target_ref"`
		} `json:"validation"`
	}
	fixture("conflicts.json", &conflicts)
	v := conflicts.Validation
	if !coding.ValidOID(v.SHA256) || len(v.Commits) == 0 || len(v.Targets) == 0 {
		t.Fatal("missing validation controls")
	}
	for _, commit := range append(v.Commits, strings.Repeat("0", 64), strings.Repeat("a", 41)) {
		if coding.ValidOID(commit) {
			t.Errorf("accepted invalid OID %q", commit)
		}
	}
	for _, target := range append(v.Targets, "refs/heads/HEAD", "refs/heads/main.lock/sub", "refs/heads/feature@{1}") {
		if store.ValidCodingDefaults(tenancy.CodingDefaults{DefaultCodingPipelineID: "build", DefaultTargetRef: target}) {
			t.Errorf("accepted invalid default target %q", target)
		}
	}
	var order struct {
		coding.Pin
		ThreadID string `json:"thread_id"`
		Checkout string `json:"checkout_commit"`
	}
	fixture("work-order.json", &order)
	if !order.ValidFor(order.ThreadID) || order.CheckoutCommit() != order.Checkout || order.Checkout == order.BaseCommit {
		t.Fatalf("invalid published fixture: %+v", order)
	}
	for _, resource := range []string{"admin", "git-admin"} {
		p := order.Pin
		p.RepositoryResourceID = resource
		if p.ValidFor(order.ThreadID) || store.ValidCodingDefaults(tenancy.CodingDefaults{
			DefaultCodingPipelineID: "build", DefaultRepositoryResourceID: resource,
		}) {
			t.Errorf("accepted reserved resource %q", resource)
		}
	}
	for name, corrupt := range map[string]func(*coding.Pin){
		"another thread":      func(p *coding.Pin) { p.WorkRef = "refs/heads/work/t2" },
		"wrong format":        func(p *coding.Pin) { p.WorkCommit = v.SHA256 },
		"missing actor":       func(p *coding.Pin) { p.WorkActor = nil },
		"execution mismatch":  func(p *coding.Pin) { p.WorkActor = &coding.Actor{Kind: "execution", ID: "other"} },
		"missing time":        func(p *coding.Pin) { p.WorkAt = nil },
		"action":              func(p *coding.Pin) { p.WorkActionName = "bad--name" },
		"admin repository":    func(p *coding.Pin) { p.Repository = "admin/project" },
		"clone URL":           func(p *coding.Pin) { p.Repository = "https://somewhere" },
		"nested git":          func(p *coding.Pin) { p.Repository = "shop/.git/objects" },
		"unversioned binding": func(p *coding.Pin) { p.RepositoryBindingVersion = 0 },
		"forged adoption": func(p *coding.Pin) {
			p.WorkOrigin = coding.Adoption
			p.WorkActor = &coding.Actor{Kind: "human", ID: "bob"}
		},
		"summary":                    func(p *coding.Pin) { p.SummaryRef = "stale" },
		"unborn initial publication": func(p *coding.Pin) { p.WorkRefUnborn = true },
		"revision overflow":          func(p *coding.Pin) { p.WorkRevision = coding.MaxRevision + 1 },
	} {
		p := order.Pin
		corrupt(&p)
		if p.ValidFor(order.ThreadID) {
			t.Errorf("accepted %s", name)
		}
	}
}
