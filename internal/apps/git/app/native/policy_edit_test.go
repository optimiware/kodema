package native

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/fault"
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

func TestVerifyPolicyResourceOwnershipFailsClosedOnUnmappedStanza(t *testing.T) {
	conf := []byte(`repo admin
    RW = @admin

repo shop/unmapped
    R = @all

repo shop/mapped
    option resource = git-shop-mapped
    R = @all
`)
	// Unmapped stanza with non-empty wantResource fails closed with ErrResourceMismatch.
	if err := verifyPolicyResourceOwnership(conf, "shop/unmapped", "git-shop-unmapped", nil); !errors.Is(err, git.ErrResourceMismatch) {
		t.Fatalf("unmapped stanza err = %v; want ErrResourceMismatch", err)
	}
	// Static resource mapping satisfies ownership when it matches.
	if err := verifyPolicyResourceOwnership(conf, "shop/unmapped", "git-shop-unmapped", map[string]string{"shop/unmapped": "git-shop-unmapped"}); err != nil {
		t.Fatalf("static mapped stanza err = %v; want nil", err)
	}
	// Static resource mapping fails closed when it disagrees.
	if err := verifyPolicyResourceOwnership(conf, "shop/unmapped", "git-other", map[string]string{"shop/unmapped": "git-shop-unmapped"}); !errors.Is(err, git.ErrResourceMismatch) {
		t.Fatalf("mismatched static stanza err = %v; want ErrResourceMismatch", err)
	}
	// Dynamic option resource succeeds when matching and fails when differing.
	if err := verifyPolicyResourceOwnership(conf, "shop/mapped", "git-shop-mapped", nil); err != nil {
		t.Fatalf("matching dynamic stanza err = %v; want nil", err)
	}
	if err := verifyPolicyResourceOwnership(conf, "shop/mapped", "git-other", nil); !errors.Is(err, git.ErrResourceMismatch) {
		t.Fatalf("mismatched dynamic stanza err = %v; want ErrResourceMismatch", err)
	}
	// Empty wantResource skips resource comparison.
	if err := verifyPolicyResourceOwnership(conf, "shop/unmapped", "", nil); err != nil {
		t.Fatalf("empty wantResource err = %v; want nil", err)
	}
}

func TestEditPolicyGrantDuplicateRulesCRLFAndStrictRefs(t *testing.T) {
	// 1. Hand-edited duplicate (perm, refs) lines: principal already present on
	// the second line must be recognized as an idempotent no-op, not
	// double-appended to the first matching line.
	dupConf := `repo admin
    RW = @admin

repo shop/dup
    option resource = git-shop-dup
    RW+ refs/heads/work/ = @engineer
    RW+ refs/heads/work/ = ci-bot
`
	out, changed, err := EditPolicyGrant([]byte(dupConf), "shop/dup", "ci-bot", "refs/heads/work/", "RW+")
	if err != nil {
		t.Fatalf("EditPolicyGrant duplicate existing: %v", err)
	}
	if changed {
		t.Fatalf("duplicate existing grant reported changed=true:\n%s", out)
	}
	if string(out) != dupConf {
		t.Fatalf("duplicate existing grant altered bytes:\n%s", out)
	}

	// Appending a new principal appends once to the first matching line, and
	// repeating is an idempotent no-op.
	out2, changed2, err := EditPolicyGrant([]byte(dupConf), "shop/dup", "release-bot", "refs/heads/work/", "RW+")
	if err != nil {
		t.Fatalf("EditPolicyGrant duplicate append: %v", err)
	}
	if !changed2 {
		t.Fatal("duplicate append reported changed=false")
	}
	if !strings.Contains(string(out2), "    RW+ refs/heads/work/ = @engineer release-bot\n") {
		t.Fatalf("unexpected duplicate append result:\n%s", out2)
	}
	if _, changedAgain, err := EditPolicyGrant(out2, "shop/dup", "release-bot", "refs/heads/work/", "RW+"); err != nil || changedAgain {
		t.Fatalf("repeat duplicate append: changed=%v err=%v", changedAgain, err)
	}

	// 2. CRLF git.conf: editing a matched line must never leave a mid-line '\r'.
	crlfConf := strings.Join([]string{
		"repo admin",
		"    RW = @admin",
		"",
		"repo shop/crlf",
		"    option resource = git-shop-crlf",
		"    RW+ refs/heads/work/ = @engineer",
		"",
	}, "\r\n")
	crlfOut, crlfChanged, err := EditPolicyGrant([]byte(crlfConf), "shop/crlf", "ci-bot", "refs/heads/work/", "RW+")
	if err != nil {
		t.Fatalf("EditPolicyGrant CRLF: %v", err)
	}
	if !crlfChanged {
		t.Fatal("CRLF grant reported changed=false")
	}
	if bytes.Contains(crlfOut, []byte("\r ")) {
		t.Fatalf("CRLF grant produced mid-line carriage return: %q", string(crlfOut))
	}
	if !strings.Contains(string(crlfOut), "    RW+ refs/heads/work/ = @engineer ci-bot\r\n") {
		t.Fatalf("unexpected CRLF grant output: %q", string(crlfOut))
	}
	if _, err := git.ParseConfig(crlfOut); err != nil {
		t.Fatalf("ParseConfig(CRLF output): %v", err)
	}

	// 3. Strict ref characters rejected as InvalidInput.
	for _, badRef := range []string{
		"refs/heads/a=b",
		"refs/heads/a\x01b",
		"refs/heads/a\u00a0b",
		"refs/heads/a~1",
		"refs/heads/a^2",
		"refs/heads/a:b",
		"refs/heads/a@{0}",
		"refs/heads/main.lock",
	} {
		_, _, err := EditPolicyGrant([]byte(dupConf), "shop/dup", "ci-bot", badRef, "RW+")
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("EditPolicyGrant(%q) err = %v; want InvalidInput", badRef, err)
		}
	}
}
