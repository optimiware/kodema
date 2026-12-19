package gitwork

import "testing"

func TestConfirmationRequiresExactUpdate(t *testing.T) {
	push := Push{Candidate: "abc", Ref: "refs/heads/work/t1"}
	for _, tc := range []struct {
		old, line string
		ok        bool
	}{
		{"", "*\tabc:refs/heads/work/t1\t[new branch]", true},
		{"def", " \tabc:refs/heads/work/t1\tdef..abc", true},
		{"def", "=\tabc:refs/heads/work/t1\t[up to date]", false},
		{"def", "*\tabc:refs/heads/work/t1\t[new branch]", false},
		{"", " \tabc:refs/heads/work/t1\tdef..abc", false},
		{"", "*\tother:refs/heads/work/t1\t[new branch]", false},
		{"", "*\tabc:refs/heads/work/t2\t[new branch]", false},
	} {
		push.OldTip = tc.old
		if push.Confirmed("To origin\n"+tc.line+"\nDone\n") != tc.ok {
			t.Errorf("old %q, line %q: want confirmed=%v", tc.old, tc.line, tc.ok)
		}
	}
}
