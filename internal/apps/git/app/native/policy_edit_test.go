package native

import (
	"errors"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/apps/git"
)

func TestEditPolicyGrantPreservesOtherStanzasAndComments(t *testing.T) {
	initial := `# tenant-wide git policy
repo admin
    RW = @admin

# web frontend
repo shop/web
    option resource = git-shop-web
    # keep this inline stanza comment
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @execution
    option approve.refs/heads/main = reviewer
    option approve-rebase.refs/heads/main = disjoint

# backend api
repo shop/api
    option resource = git-shop-api
    R = @all
`
	// 1. Grant to existing (RW+, refs/heads/work/) appends principal on same line.
	updated, changed, err := EditPolicyGrant([]byte(initial), "shop/web", "ci-bot", "refs/heads/work/", "RW+")
	if err != nil {
		t.Fatalf("EditPolicyGrant append: %v", err)
	}
	if !changed {
		t.Fatal("changed = false; want true")
	}
	got := string(updated)
	if !strings.Contains(got, "    RW+ refs/heads/work/ = @admin @engineer @execution @service ci-bot\n") {
		t.Fatalf("unexpected updated policy:\n%s", got)
	}
	for _, preserved := range []string{
		"# tenant-wide git policy\n",
		"# web frontend\n",
		"    # keep this inline stanza comment\n",
		"# backend api\nrepo shop/api\n    option resource = git-shop-api\n    R = @all\n",
	} {
		if !strings.Contains(got, preserved) {
			t.Fatalf("lost preserved section %q in:\n%s", preserved, got)
		}
	}

	// 2. Repeating the exact same grant is an idempotent no-op.
	again, changed, err := EditPolicyGrant(updated, "shop/web", "ci-bot", "refs/heads/work/", "RW+")
	if err != nil {
		t.Fatalf("EditPolicyGrant idempotent: %v", err)
	}
	if changed {
		t.Fatal("idempotent grant reported changed=true")
	}
	if string(again) != got {
		t.Fatalf("idempotent grant altered bytes:\ngot:\n%s\nwant:\n%s", again, got)
	}

	// 3. Granting a new (perm, ref) inserts cleanly before trailing option approve* lines.
	updated2, changed, err := EditPolicyGrant(updated, "shop/web", "release-bot", "refs/heads/releases/", "RW")
	if err != nil {
		t.Fatalf("EditPolicyGrant new rule: %v", err)
	}
	if !changed {
		t.Fatal("new rule reported changed=false")
	}
	got2 := string(updated2)
	ruleIdx := strings.Index(got2, "    RW refs/heads/releases/ = release-bot\n")
	optIdx := strings.Index(got2, "    option approve.refs/heads/main = reviewer\n")
	if ruleIdx < 0 || optIdx < 0 || ruleIdx > optIdx {
		t.Fatalf("new rule not placed before option approve lines:\n%s", got2)
	}

	// 4. Granting ref-less R appends to existing `R = @all` and is idempotent.
	updated3, changed, err := EditPolicyGrant(updated2, "shop/web", "reader-bot", "", "R")
	if err != nil {
		t.Fatalf("EditPolicyGrant ref-less R: %v", err)
	}
	if !changed || !strings.Contains(string(updated3), "    R = @all reader-bot\n") {
		t.Fatalf("ref-less R result (changed=%v):\n%s", changed, updated3)
	}
	if _, changedAgain, err := EditPolicyGrant(updated3, "shop/web", "reader-bot", "", "R"); err != nil || changedAgain {
		t.Fatalf("idempotent ref-less R: changed=%v err=%v", changedAgain, err)
	}

	// 5. Refusals: admin repo, unknown repo, invalid principal, invalid ref, invalid perm.
	if _, _, err := EditPolicyGrant([]byte(initial), "admin", "ci-bot", "refs/heads/main", "RW"); !errors.Is(err, git.ErrInvalidRepository) {
		t.Fatalf("admin repo err = %v; want ErrInvalidRepository", err)
	}
	if _, _, err := EditPolicyGrant([]byte(initial), "shop/missing", "ci-bot", "refs/heads/work/", "RW+"); !errors.Is(err, git.ErrRepositoryUnknown) {
		t.Fatalf("missing repo err = %v; want ErrRepositoryUnknown", err)
	}
	if _, _, err := EditPolicyGrant([]byte(initial), "shop/web", "@bogus", "refs/heads/work/", "RW+"); err == nil {
		t.Fatal("accepted unknown principal @bogus")
	}
	if _, _, err := EditPolicyGrant([]byte(initial), "shop/web", "ci-bot", "refs/heads/*", "RW+"); err == nil {
		t.Fatal("accepted glob ref")
	}
	if _, _, err := EditPolicyGrant([]byte(initial), "shop/web", "ci-bot", "refs/heads/work/", "-"); err == nil {
		t.Fatal("accepted deny permission in grant")
	}
}

func TestEditPolicyProtectUpgradesOpenAndCustomRepos(t *testing.T) {
	openConf := `# header comment
repo admin
    RW = @admin

# prototype repo
repo proto/app
    option resource = git-proto-app
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @admin @engineer @execution

# untouched sibling
repo shop/api
    option resource = git-shop-api
    R = @all
`
	// 1. Upgrade --open repo to governed main protection.
	protected, changed, err := EditPolicyProtect([]byte(openConf), "proto/app", "main", "reviewer")
	if err != nil {
		t.Fatalf("EditPolicyProtect: %v", err)
	}
	if !changed {
		t.Fatal("protect open repo reported changed=false")
	}
	want := `# header comment
repo admin
    RW = @admin

# prototype repo
repo proto/app
    option resource = git-proto-app
    R = @all
    RW+ refs/heads/work/ = @admin @engineer @execution @service
    RW refs/heads/main = @execution
    option approve.refs/heads/main = reviewer
    option approve-rebase.refs/heads/main = disjoint

# untouched sibling
repo shop/api
    option resource = git-shop-api
    R = @all
`
	if string(protected) != want {
		t.Fatalf("protected policy:\n%s\nwant:\n%s", protected, want)
	}

	// 2. Idempotent repeat makes no changes.
	again, changed, err := EditPolicyProtect(protected, "proto/app", "main", "reviewer")
	if err != nil {
		t.Fatalf("EditPolicyProtect idempotent: %v", err)
	}
	if changed || string(again) != want {
		t.Fatalf("idempotent protect changed=%v:\n%s", changed, again)
	}

	// 3. Protect an additional branch with custom reviewer role without disturbing main.
	withRelease, changed, err := EditPolicyProtect(protected, "proto/app", "release", "operator")
	if err != nil {
		t.Fatalf("EditPolicyProtect release: %v", err)
	}
	if !changed {
		t.Fatal("protect release reported changed=false")
	}
	parsed, err := git.ParseConfig(withRelease)
	if err != nil {
		t.Fatalf("ParseConfig(withRelease): %v", err)
	}
	policy, _ := parsed.Policy("proto/app")
	if role, ok := policy.ApprovalFor("refs/heads/main"); !ok || role != "reviewer" {
		t.Fatalf("main approval = %q, %v; want reviewer, true", role, ok)
	}
	if role, ok := policy.ApprovalFor("refs/heads/release"); !ok || role != "operator" {
		t.Fatalf("release approval = %q, %v; want operator, true", role, ok)
	}
	if mode, ok := policy.ApproveRebaseFor("refs/heads/release"); !ok || mode != git.ApproveRebaseDisjoint {
		t.Fatalf("release approve-rebase = %q, %v; want disjoint, true", mode, ok)
	}

	// 4. Refusals: admin repo, unknown repo, invalid reviewer role.
	if _, _, err := EditPolicyProtect([]byte(openConf), "admin", "main", "reviewer"); !errors.Is(err, git.ErrInvalidRepository) {
		t.Fatalf("admin protect err = %v; want ErrInvalidRepository", err)
	}
	if _, _, err := EditPolicyProtect([]byte(openConf), "proto/missing", "main", "reviewer"); !errors.Is(err, git.ErrRepositoryUnknown) {
		t.Fatalf("missing protect err = %v; want ErrRepositoryUnknown", err)
	}
	if _, _, err := EditPolicyProtect([]byte(openConf), "proto/app", "main", "service"); err == nil {
		t.Fatal("accepted non-human reviewer role service")
	}
}
