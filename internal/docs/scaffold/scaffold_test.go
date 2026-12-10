package scaffold

import (
	"strings"
	"testing"
)

func TestRenderDefaults(t *testing.T) {
	files, err := Render(DefaultOptions())
	if err != nil {
		t.Fatalf("Render(DefaultOptions()): %v", err)
	}
	wantNames := FileNames()
	if len(files) != len(wantNames) {
		t.Fatalf("len(files) = %d; want %d", len(files), len(wantNames))
	}
	byName := make(map[string]string, len(files))
	for i, f := range files {
		if f.Name != wantNames[i] {
			t.Fatalf("file[%d].Name = %q; want %q", i, f.Name, wantNames[i])
		}
		if len(f.Content) == 0 {
			t.Fatalf("file %s is empty", f.Name)
		}
		byName[f.Name] = string(f.Content)
	}

	if !strings.Contains(byName["implement.yaml"], "completes_thread: false") {
		t.Fatalf("implement.yaml missing completes_thread: false")
	}
	if !strings.Contains(byName["implement.yaml"], "  - repository\n") {
		t.Fatalf("default implement.yaml should keep repository as a required input")
	}
	if !strings.Contains(byName["verify-and-merge.yaml"], "uses: kodema/review-gate@v1") ||
		!strings.Contains(byName["verify-and-merge.yaml"], "uses: kodema/merge-main@v1") ||
		!strings.Contains(byName["verify-and-merge.yaml"], "default: auto") {
		t.Fatalf("verify-and-merge.yaml missing expected built-in templates or expected_base: auto")
	}
	if !strings.Contains(byName["build-and-publish.yaml"], "completes_thread: true") ||
		!strings.Contains(byName["build-and-publish.yaml"], "kodema step in build.artifact") {
		t.Fatalf("build-and-publish.yaml missing completes_thread: true or build.artifact read")
	}
	if !strings.Contains(byName["README.md"], "Same-execution review + rebase/merge") {
		t.Fatalf("README.md missing same-execution review + rebase/merge guidance")
	}
}

func TestRenderParameterized(t *testing.T) {
	opts := Options{
		Project:   "shop",
		TargetRef: "trunk",
		Image:     "registry.example.com/tools/git@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
	}
	norm, err := Normalize(opts)
	if err != nil {
		t.Fatalf("Normalize: %v", err)
	}
	if norm.Repository != "shop" || norm.ResourceID != "git-shop" || norm.TargetRef != "refs/heads/trunk" {
		t.Fatalf("Normalize = %+v", norm)
	}

	files, err := Render(opts)
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	byName := make(map[string]string, len(files))
	for _, f := range files {
		byName[f.Name] = string(f.Content)
	}
	if !strings.Contains(byName["implement.yaml"], "default: shop") ||
		!strings.Contains(byName["implement.yaml"], "default: refs/heads/trunk") ||
		!strings.Contains(byName["implement.yaml"], opts.Image) {
		t.Fatalf("implement.yaml did not reflect parameterized options:\n%s", byName["implement.yaml"])
	}
	if !strings.Contains(byName["verify-and-merge.yaml"], "default: git-shop") ||
		!strings.Contains(byName["verify-and-merge.yaml"], "default: refs/heads/trunk") {
		t.Fatalf("verify-and-merge.yaml did not reflect parameterized options:\n%s", byName["verify-and-merge.yaml"])
	}
	if !strings.Contains(byName["build-and-publish.yaml"], "# repository: git-shop") ||
		!strings.Contains(byName["build-and-publish.yaml"], "default: refs/heads/trunk") {
		t.Fatalf("build-and-publish.yaml did not reflect parameterized options:\n%s", byName["build-and-publish.yaml"])
	}
}

func TestNormalizeRefusesInvalidInputs(t *testing.T) {
	cases := []struct {
		name string
		opts Options
	}{
		{name: "project newline", opts: Options{Project: "shop\nbad"}},
		{name: "repo traversal", opts: Options{Repository: "shop/../evil"}},
		{name: "resource space", opts: Options{ResourceID: "git shop"}},
		{name: "branch glob", opts: Options{TargetRef: "refs/heads/*"}},
		{name: "non-head ref", opts: Options{TargetRef: "refs/tags/v1"}},
		{name: "image newline", opts: Options{Image: "alpine\nfoo"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Normalize(tc.opts); err == nil {
				t.Fatalf("Normalize(%+v) unexpectedly succeeded", tc.opts)
			}
		})
	}
}
