package api

import "testing"

func TestValidGitRef(t *testing.T) {
	valid := []string{
		"refs/",
		"refs/heads/main",
		"refs/heads/work/",
		"refs/heads/release/2026.01",
		"refs/tags/v1.0.0",
		"refs/heads/feat_1-2+3",
	}
	for _, ref := range valid {
		if !ValidGitRef(ref) {
			t.Errorf("ValidGitRef(%q) = false; want true", ref)
		}
	}

	invalid := []struct {
		name string
		ref  string
	}{
		{"empty", ""},
		{"unanchored", "heads/main"},
		{"rule separator equals", "refs/heads/a=b"},
		{"space", "refs/heads/a b"},
		{"tab", "refs/heads/a\tb"},
		{"newline", "refs/heads/a\nb"},
		{"carriage return", "refs/heads/a\rb"},
		{"control char", "refs/heads/a\x01b"},
		{"del char", "refs/heads/a\x7fb"},
		{"unicode nbsp", "refs/heads/a\u00a0b"},
		{"unicode em space", "refs/heads/a\u2003b"},
		{"non-ascii utf8", "refs/heads/caf\u00e9"},
		{"tilde", "refs/heads/a~1"},
		{"caret", "refs/heads/a^2"},
		{"colon", "refs/heads/a:b"},
		{"reflog at-brace", "refs/heads/a@{0}"},
		{"question mark", "refs/heads/a?b"},
		{"asterisk glob", "refs/heads/*"},
		{"open bracket", "refs/heads/[a]"},
		{"backslash", `refs/heads/a\b`},
		{"dot lock suffix", "refs/heads/main.lock"},
		{"dot lock segment", "refs/heads/work.lock/topic"},
		{"dot lock prefix", "refs/heads/work.lock/"},
		{"double dot", "refs/heads/a..b"},
		{"trailing dot", "refs/heads/main."},
		{"empty segment", "refs/heads//main"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if ValidGitRef(tc.ref) {
				t.Errorf("ValidGitRef(%q) = true; want false", tc.ref)
			}
			req := RepositoryGrantRequest{
				Repository: "shop/web",
				ServiceID:  "ci-bot",
				Refs:       tc.ref,
				Permission: "RW+",
			}
			if tc.ref != "" {
				if err := req.Validate(); err == nil {
					t.Errorf("RepositoryGrantRequest.Validate() accepted invalid refs %q", tc.ref)
				}
			}
		})
	}
}
