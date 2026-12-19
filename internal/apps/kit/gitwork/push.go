// Package gitwork implements the client side of a single leased Git update.
package gitwork

import (
	"fmt"
	"strings"

	"github.com/optimiware/kodema/api"
)

func Locator(a api.WorkAttempt) string {
	return fmt.Sprintf("kodema.work=%s:%s:%d", a.ExecutionID, a.ActionID, a.ExpectedActionVersion)
}

type Push struct {
	Candidate, Ref, OldTip, Option string
}

func (p Push) Args() []string {
	args := []string{"push", "--porcelain", "--no-follow-tags", "--recurse-submodules=no", "--force-with-lease=" + p.Ref + ":" + p.OldTip}
	if p.Option != "" {
		args = append(args, "-o", p.Option)
	}
	return append(args, "--", "origin", p.Candidate+":"+p.Ref)
}

// Confirmed requires Git's exact porcelain refspec and the expected creation
// or fast-forward flag. Exit zero also covers "up to date", even on stale leases.
func (p Push) Confirmed(out string) bool {
	flag := " "
	if p.OldTip == "" {
		flag = "*"
	}
	for line := range strings.SplitSeq(out, "\n") {
		fields := strings.SplitN(line, "\t", 3)
		if len(fields) == 3 && fields[0] == flag && fields[1] == p.Candidate+":"+p.Ref {
			return true
		}
	}
	return false
}
