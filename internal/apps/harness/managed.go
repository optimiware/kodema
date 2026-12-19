package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/kit/sandbox"
	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

// A branch read cannot distinguish our push from another actor's. Preserve
// the intent and surface drift, even if the live tip equals our proposal.
func (a *Adapter) reportUncertainPush(ctx context.Context, item api.InboxItem, exec api.ExecutionInspectResult, action api.ExecutionAction, record ActionRecord) error {
	note := "revision_drift: managed push unconfirmed; reconcile candidate " + record.Candidate + " before retrying"
	if err := a.resolveRequest(ctx, item, exec, action, servicekit.DecisionFail, nil, note); err != nil {
		return err
	}
	record.Stage = ActionStageResolved
	record.Resolved = true
	record.UpdatedAt = a.clock.Now()
	return a.store.SaveAction(context.WithoutCancel(ctx), record)
}

func producerLease(exec api.ExecutionInspectResult, action api.ExecutionAction) *api.VerifiedWorkPush {
	if action.PublishesRevision == nil {
		return nil
	}
	w := exec.WorkOrder
	lease := &api.VerifiedWorkPush{
		WorkAttempt:              api.WorkAttempt{ExecutionID: exec.ExecutionID, ActionID: action.ActionID, ExpectedActionVersion: action.Version},
		RepositoryBindingVersion: w.RepositoryBindingVersion, WorkRevision: w.WorkRevision, CheckoutCommit: w.CheckoutCommit,
	}
	if !w.WorkRefUnborn {
		lease.OldTip = w.WorkCommit
	}
	return lease
}

func managedPushArgs(record ActionRecord) []string {
	a := record.Lease.WorkAttempt
	return []string{"push", "--porcelain", "--no-follow-tags", "--no-verify", "-o",
		fmt.Sprintf("kodema.work=%s:%s:%d", a.ExecutionID, a.ActionID, a.ExpectedActionVersion),
		"--force-with-lease=" + record.Branch + ":" + record.Lease.OldTip, "origin", record.Candidate + ":" + record.Branch}
}

// Do not acknowledge "up to date": only a new ref or a normal fast-forward
// is a confirmation. Control independently verifies the applied report.
func confirmedUpdate(text, ref string) bool {
	for line := range strings.SplitSeq(text, "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) == 3 && (fields[0] == "*" || fields[0] == " ") && strings.HasSuffix(fields[1], ":"+ref) {
			return true
		}
	}
	return false
}

func (m *GitWorktreeManager) stageCandidate(ctx context.Context, co WorktreeCheckout) (string, error) {
	dir := co.WorktreePath
	if _, err := m.require(ctx, dir, nil, nil, "add", "-A"); err != nil {
		return "", err
	}
	diff, err := m.command(ctx, dir, nil, nil, "diff", "--cached", "--quiet", "--exit-code")
	if err != nil || diff.ExitCode < 0 || diff.ExitCode > 1 {
		return "", errors.New("cannot inspect staged candidate")
	}
	if diff.ExitCode == 1 {
		author := []string{"GIT_AUTHOR_NAME=" + m.authorName, "GIT_AUTHOR_EMAIL=" + m.authorEmail, "GIT_COMMITTER_NAME=" + m.authorName, "GIT_COMMITTER_EMAIL=" + m.authorEmail}
		if _, err = m.require(ctx, dir, author, nil, "commit", "--no-verify", "-m", "Implement "+co.ThreadID); err != nil {
			return "", err
		}
	}
	head, err := m.require(ctx, dir, nil, nil, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	sha := strings.TrimSpace(string(head.Stdout))
	if !isValidCommitSHA(sha) {
		return "", errors.New("invalid candidate")
	}
	if err = m.verifyDetached(ctx, dir, m.repositoryURL(co.Repository), sha, false); err != nil {
		return "", err
	}
	if _, err = m.require(ctx, dir, nil, nil, "merge-base", "--is-ancestor", co.BaseCommit, sha); err != nil {
		return "", errors.New("candidate does not descend from checkout")
	}
	return sha, nil
}

func (m *GitWorktreeManager) pushCandidate(ctx context.Context, co WorktreeCheckout, record ActionRecord) error {
	remote := m.repositoryURL(co.Repository)
	if err := m.verifyDetached(ctx, co.WorktreePath, remote, record.Candidate, false); err != nil {
		return err
	}
	env, config, err := m.remoteEnvironment(remote)
	if err != nil {
		return err
	}
	res, err := m.require(ctx, co.WorktreePath, env, config, managedPushArgs(record)...)
	if err != nil || !confirmedUpdate(string(res.Stdout), record.Branch) {
		return errors.New("managed push not confirmed")
	}
	return nil
}

func writePinnedCheckout(script *strings.Builder, req SandboxRequest) {
	sha := req.CheckoutCommit
	fmt.Fprintf(script, `cd /workspace
test -z "$(ls -A)"
base=${KODEMA_GIT_URL%%/}
repo="$base"/%s
case "$base" in
`, shellQuote(req.Repository))
	for _, origin := range req.TrustedOrigins {
		fmt.Fprintf(script, "  %s) : ;;\n", shellQuote(strings.TrimRight(origin, "/")))
	}
	fmt.Fprintf(script, `  *) exit 1 ;;
esac
git init --quiet --object-format=%s
git remote add origin "$repo"
test "$(git remote get-url --all origin)" = "$repo"
git fetch --no-tags --no-recurse-submodules origin %s
git checkout --detach %s --
test "$(git cat-file -t %s)" = commit
test "$(git rev-parse HEAD)" = %s
if git symbolic-ref -q HEAD; then exit 1; else test $? = 1; fi
dirty=$(git status --porcelain --ignored --untracked-files=all)
test -z "$dirty"
`, objectFormat(sha), sha, sha, sha, sha)
}

// The child has its own execution credential. Only the harness, outside
// the provider session, supplies the parent locator and frozen old tip.
func sandboxGit(ctx context.Context, lease SandboxLease, rt http.RoundTripper, repo, script string) (string, error) {
	cli, err := sandbox.NewClient(lease.EndpointURL, lease.BearerToken, rt)
	if err != nil {
		return "", err
	}
	cmd := fmt.Sprintf(`set -eu
cd /workspace
test "$KODEMA_EXECUTION" = %s
repo="${KODEMA_GIT_URL%%/}"/%s
test "$(git remote get-url --all origin)" = "$repo"
test "$(git remote get-url --push --all origin)" = "$repo"
if git symbolic-ref -q HEAD; then exit 1; else test $? = 1; fi
`, shellQuote(lease.ExecutionID), shellQuote(repo)) + script
	res, err := cli.CallTool(ctx, "bash", map[string]any{"command": cmd, "timeout_seconds": sandboxCommitPushCommandTimeout})
	if err != nil || res.IsError || !strings.HasPrefix(res.FirstText(), "exit_code: 0\nstdout:\n") {
		return "", errors.New("sandbox Git operation failed")
	}
	return strings.TrimPrefix(res.FirstText(), "exit_code: 0\nstdout:\n"), nil
}

func sandboxCandidate(ctx context.Context, lease SandboxLease, rt http.RoundTripper, co WorktreeCheckout) (string, error) {
	out, err := sandboxGit(ctx, lease, rt, co.Repository, `git add -A
if git diff --cached --quiet; then :; else
  test $? = 1
  git -c user.name=Kodema -c user.email=harness@kodema.invalid commit --no-verify -m 'Implement coding request' >/dev/null
fi
git merge-base --is-ancestor `+co.BaseCommit+` HEAD
git rev-parse HEAD
`)
	sha, _, _ := strings.Cut(out, "\n")
	if err != nil || !isValidCommitSHA(sha) {
		return "", errors.New("sandbox candidate not verified")
	}
	return sha, nil
}

func sandboxPush(ctx context.Context, lease SandboxLease, rt http.RoundTripper, co WorktreeCheckout, record ActionRecord) error {
	cmd := "test \"$(git rev-parse HEAD)\" = " + record.Candidate + "\ngit"
	for _, arg := range managedPushArgs(record) {
		cmd += " " + shellQuote(arg)
	}
	out, err := sandboxGit(ctx, lease, rt, co.Repository, cmd)
	if err != nil || !confirmedUpdate(out, record.Branch) {
		return errors.New("sandbox push not confirmed")
	}
	return nil
}
