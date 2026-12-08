package definition_test

import (
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestValidateScriptRepository(t *testing.T) {
	valid := []string{
		"toolkit",
		"platform/toolkit",
		"org/team/ci-scripts_v1.2",
		"a/b/c",
	}
	for _, repo := range valid {
		if err := definition.ValidateScriptRepository(repo); err != nil {
			t.Errorf("ValidateScriptRepository(%q) = %v; want nil", repo, err)
		}
	}

	invalid := []string{
		"",
		"/platform/toolkit",
		"platform/toolkit/",
		"platform/toolkit.git",
		"platform//toolkit",
		"platform/../toolkit",
		"platform/./toolkit",
		"admin",
		"admin/policies",
		"Platform/Toolkit",
		"platform/tool kit",
		"platform/tool*",
		strings.Repeat("a", definition.MaxScriptRepositoryLength+1),
	}
	for _, repo := range invalid {
		err := definition.ValidateScriptRepository(repo)
		if err == nil {
			t.Errorf("ValidateScriptRepository(%q) = nil; want invalid_input", repo)
			continue
		}
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Errorf("ValidateScriptRepository(%q) fault = (%q, %v); want invalid_input", repo, class, ok)
		}
	}
}

func TestValidateScriptRef(t *testing.T) {
	sha := strings.Repeat("a", 40)
	valid := []string{
		"",
		"refs/heads/main",
		"refs/heads/release/v2.0",
		"refs/tags/v1.2.3",
		sha,
	}
	for _, ref := range valid {
		if err := definition.ValidateScriptRef(ref); err != nil {
			t.Errorf("ValidateScriptRef(%q) = %v; want nil", ref, err)
		}
	}

	invalid := []string{
		"main",
		"refs/pull/1",
		"refs/heads/",
		"refs/tags/",
		"refs/heads/foo..bar",
		"refs/heads/foo.lock",
		"refs/heads/.hidden",
		"refs/heads/-dash",
		"refs/heads/bad space",
		"refs/heads/bad~1",
		strings.Repeat("A", 40), // uppercase hex rejected
		strings.Repeat("a", 39),
	}
	for _, ref := range invalid {
		err := definition.ValidateScriptRef(ref)
		if err == nil {
			t.Errorf("ValidateScriptRef(%q) = nil; want invalid_input", ref)
		}
	}
}

func TestValidateScriptPathAndFilePath(t *testing.T) {
	if err := definition.ValidateScriptPath(""); err != nil {
		t.Errorf("empty script path rejected: %v", err)
	}
	for _, p := range []string{"bin", "tools/ci", ".kodema/bin"} {
		if err := definition.ValidateScriptPath(p); err != nil {
			t.Errorf("ValidateScriptPath(%q) = %v; want nil", p, err)
		}
	}
	for _, bad := range []string{"/bin", "bin/", "../escape", "a/../b", ".git", "a/.git/config", "..data", "a\\b", "a\x00b"} {
		if err := definition.ValidateScriptPath(bad); err == nil {
			t.Errorf("ValidateScriptPath(%q) = nil; want error", bad)
		}
		if err := definition.ValidateScriptFilePath(bad); err == nil {
			t.Errorf("ValidateScriptFilePath(%q) = nil; want error", bad)
		}
	}
	for _, reserved := range []string{"", "kodema", "kodema/sub"} {
		if err := definition.ValidateScriptFilePath(reserved); err == nil {
			t.Errorf("ValidateScriptFilePath(%q) = nil; want error", reserved)
		}
	}
	for _, ok := range []string{"deploy", "sub/helper.sh", "tools/kodema"} {
		if err := definition.ValidateScriptFilePath(ok); err != nil {
			t.Errorf("ValidateScriptFilePath(%q) = %v; want nil", ok, err)
		}
	}
}

func TestMergeAndValidateScriptMounts(t *testing.T) {
	p1 := definition.ScriptMount{Repository: "platform/a", Ref: "refs/heads/main"}
	p2 := definition.ScriptMount{Repository: "platform/b"}
	a1 := definition.ScriptMount{Repository: "platform/b", Ref: "refs/heads/main"} // dup of p2
	a2 := definition.ScriptMount{Repository: "platform/c", Ref: "refs/tags/v1"}

	merged := definition.MergeScriptMounts([]definition.ScriptMount{p1, p2}, []definition.ScriptMount{a1, a2})
	if len(merged) != 3 {
		t.Fatalf("merged len = %d (%+v); want 3", len(merged), merged)
	}
	if merged[0].Repository != "platform/a" || merged[1].Repository != "platform/b" || merged[2].Repository != "platform/c" {
		t.Fatalf("unexpected merge order: %+v", merged)
	}

	// Pipeline + action merging to > 4 mounts is rejected by definition.Validate.
	pipe := definition.Pipeline{
		Scripts: []definition.ScriptMount{
			{Repository: "org/r1"},
			{Repository: "org/r2"},
			{Repository: "org/r3"},
		},
		Actions: []definition.Action{{
			Name:    id.ActionName("run"),
			Timeout: time.Minute,
			Container: &definition.Container{
				Image:    "example.com/app@sha256:" + strings.Repeat("a", 64),
				Commands: []string{"echo hi"},
				Scripts: []definition.ScriptMount{
					{Repository: "org/r4"},
					{Repository: "org/r5"},
				},
			},
		}},
	}
	if err := definition.Validate(pipe); err == nil {
		t.Fatal("Validate accepted 5 merged script mounts; want error")
	}

	// Deduplicating overlap down to 4 passes Validate.
	pipe.Actions[0].Container.Scripts = []definition.ScriptMount{
		{Repository: "org/r2"},
		{Repository: "org/r4"},
	}
	if err := definition.Validate(pipe); err != nil {
		t.Fatalf("Validate rejected 4 deduplicated script mounts: %v", err)
	}

	// Snapshot deep-copies Pipeline.Scripts and Container.Scripts.
	snap := definition.NewSnapshot(definition.SnapshotInput{Pipeline: pipe})
	pipe.Scripts[0].Repository = "mutated/repo"
	pipe.Actions[0].Container.Scripts[0].Repository = "mutated/action"
	got := snap.Pipeline()
	if got.Scripts[0].Repository != "org/r1" {
		t.Fatalf("snapshot pipeline scripts mutated: %+v", got.Scripts)
	}
	if got.Actions[0].Container.Scripts[0].Repository != "org/r2" {
		t.Fatalf("snapshot action scripts mutated: %+v", got.Actions[0].Container.Scripts)
	}
}
