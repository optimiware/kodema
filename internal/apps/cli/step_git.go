package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/internal/id"
)

const (
	defaultStepMergeTargetRef = "refs/heads/main"
	stepTargetTrackingRef     = "refs/kodema/target"
	stepCandidateTrackingRef  = "refs/kodema/candidate"
	defaultStepGitUserName    = "Kodema"
	defaultStepGitUserEmail   = "kodema@localhost"
)

// runStepCheckout clones/fetches/checks out a repository from $KODEMA_GIT_URL
// into <dir>.
func runStepCheckout(ctx context.Context, args []string, ports Ports, deps CommandDeps) int {
	var coding bool
	var (
		repoFlag   string
		fromFlag   string
		branchFlag string
		commitFlag string
		refFlag    string
		depthRaw   string
		rootFlag   string
	)
	spec := newArgSpec()
	spec.boolFlag(&coding, "--coding")
	spec.stringFlag(&repoFlag, "--repo")
	spec.stringFlag(&fromFlag, "--from")
	spec.stringFlag(&branchFlag, "--branch")
	spec.stringFlag(&commitFlag, "--commit")
	spec.stringFlag(&refFlag, "--ref")
	spec.stringFlag(&depthRaw, "--depth")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 {
		return usage(ports.Err, "step checkout requires exactly one <dir> argument")
	}
	dir := positionals[0]
	if err := validateStepPathArg(dir, "checkout directory"); err != nil {
		return usage(ports.Err, err.Error())
	}
	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	if coding {
		if seen["--repo"] || seen["--branch"] || seen["--commit"] || seen["--ref"] || seen["--depth"] || seen["--from"] && fromFlag == "" {
			return usage(ports.Err, "coding checkout accepts only --from <producer> and --root")
		}
		return runCodingStep(ctx, ports, deps, root, dir, "checkout", fromFlag, "")
	}
	depth := 0
	if seen["--depth"] {
		parsed, parseErr := strconv.Atoi(strings.TrimSpace(depthRaw))
		if parseErr != nil || parsed < 0 {
			return usage(ports.Err, fmt.Sprintf("--depth %q must be a non-negative integer", depthRaw))
		}
		depth = parsed
	}
	if seen["--branch"] && seen["--ref"] {
		return usage(ports.Err, "step checkout accepts at most one of --branch or --ref")
	}
	if seen["--branch"] && strings.TrimSpace(branchFlag) == "" {
		return usage(ports.Err, "--branch requires a non-empty value")
	}
	if seen["--commit"] && strings.TrimSpace(commitFlag) == "" {
		return usage(ports.Err, "--commit requires a non-empty value")
	}
	if seen["--ref"] && strings.TrimSpace(refFlag) == "" {
		return usage(ports.Err, "--ref requires a non-empty value")
	}
	if seen["--from"] {
		if _, err := id.ParseActionName(fromFlag); err != nil {
			return usage(ports.Err, fmt.Sprintf("invalid --from action %q: %v", fromFlag, err))
		}
	}

	repoURL, err := resolveStepRepoURL(ports.Files, deps, root, repoFlag, seen["--repo"])
	if err != nil {
		return failure(ports.Err, err)
	}

	branch := branchFlag
	commit := commitFlag
	ref := refFlag

	if seen["--from"] {
		if !seen["--branch"] && !seen["--ref"] {
			val, found, readErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "branch")
			if readErr != nil {
				return failure(ports.Err, readErr)
			}
			if found && val != "" {
				branch = val
			}
		}
		if !seen["--commit"] {
			val, found, readErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "commit")
			if readErr != nil {
				return failure(ports.Err, readErr)
			}
			if found && val != "" {
				commit = val
			} else {
				candVal, candFound, candErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "candidate")
				if candErr != nil {
					return failure(ports.Err, candErr)
				}
				if candFound && candVal != "" {
					commit = candVal
				}
			}
		}
		if branch == "" && commit == "" && ref == "" {
			return failure(ports.Err, fmt.Errorf("step checkout --from %q: no branch, commit, or candidate output found", fromFlag))
		}
	} else if branch == "" && commit == "" && ref == "" {
		if val, found, readErr := readStepInputOptional(ports.Files, root, "ref"); readErr != nil {
			return failure(ports.Err, readErr)
		} else if found && val != "" {
			ref = val
		} else if val, found, readErr := readStepInputOptional(ports.Files, root, "target_ref"); readErr != nil {
			return failure(ports.Err, readErr)
		} else if found && val != "" {
			ref = val
		}
	}

	if branch != "" {
		normalized, normErr := normalizeStepBranchRef(branch)
		if normErr != nil {
			return usage(ports.Err, normErr.Error())
		}
		branch = normalized
	}
	if ref != "" {
		if err := validateStepGitRef(ref); err != nil {
			return usage(ports.Err, err.Error())
		}
	}
	if commit != "" {
		if err := validateStepCommit(commit); err != nil {
			return usage(ports.Err, err.Error())
		}
	}

	dirState, err := inspectStepGitDir(ctx, deps, dir, "checkout directory")
	if err != nil {
		return failure(ports.Err, err)
	}
	isExistingRepo := dirState == stepDirGitRoot

	// Default branch checkout (no branch, ref, or commit specified).
	if branch == "" && ref == "" && commit == "" {
		if !isExistingRepo {
			cloneArgs := []string{"clone"}
			if depth > 0 {
				cloneArgs = append(cloneArgs, "--depth", strconv.Itoa(depth))
			}
			cloneArgs = append(cloneArgs, "--", repoURL, dir)
			if _, err := runStepGit(ctx, deps, "", cloneArgs...); err != nil {
				return failure(ports.Err, fmt.Errorf("git clone %s: %w", repoURL, err))
			}
			return ExitSuccess
		}
		if err := ensureStepOriginRemote(ctx, deps, dir, repoURL); err != nil {
			return failure(ports.Err, err)
		}
		unshallow := depth == 0 && isShallowRepo(ctx, deps, dir)
		if err := checkoutStepDefaultBranchExisting(ctx, deps, dir, depth, unshallow); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}

	if !isExistingRepo {
		if _, err := runStepGit(ctx, deps, "", "init", "--", dir); err != nil {
			return failure(ports.Err, fmt.Errorf("git init %s: %w", dir, err))
		}
	}
	if err := ensureStepOriginRemote(ctx, deps, dir, repoURL); err != nil {
		return failure(ports.Err, err)
	}
	unshallow := depth == 0 && isShallowRepo(ctx, deps, dir)

	switch {
	case branch != "":
		shortBranch := strings.TrimPrefix(branch, "refs/heads/")
		fetchArgs := stepFetchArgs(depth, unshallow, "origin", "+"+branch+":refs/remotes/origin/"+shortBranch)
		if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err != nil {
			return failure(ports.Err, fmt.Errorf("git fetch %s: %w", branch, err))
		}
		if commit != "" {
			if err := ensureStepCommitPresent(ctx, deps, dir, "origin", depth, commit); err != nil {
				return failure(ports.Err, err)
			}
			if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", commit); err != nil {
				return failure(ports.Err, fmt.Errorf("git checkout %s: %w", commit, err))
			}
		} else {
			if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "-B", shortBranch, "refs/remotes/origin/"+shortBranch); err != nil {
				return failure(ports.Err, fmt.Errorf("git checkout %s: %w", shortBranch, err))
			}
		}

	case ref != "":
		if strings.HasPrefix(ref, "refs/heads/") {
			shortBranch := strings.TrimPrefix(ref, "refs/heads/")
			fetchArgs := stepFetchArgs(depth, unshallow, "origin", "+"+ref+":refs/remotes/origin/"+shortBranch)
			if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err != nil {
				return failure(ports.Err, fmt.Errorf("git fetch %s: %w", ref, err))
			}
			if commit != "" {
				if err := ensureStepCommitPresent(ctx, deps, dir, "origin", depth, commit); err != nil {
					return failure(ports.Err, err)
				}
				if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", commit); err != nil {
					return failure(ports.Err, fmt.Errorf("git checkout %s: %w", commit, err))
				}
			} else {
				if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "-B", shortBranch, "refs/remotes/origin/"+shortBranch); err != nil {
					return failure(ports.Err, fmt.Errorf("git checkout %s: %w", shortBranch, err))
				}
			}
		} else {
			fetchArgs := stepFetchArgs(depth, unshallow, "origin", ref)
			if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err != nil {
				return failure(ports.Err, fmt.Errorf("git fetch %s: %w", ref, err))
			}
			if commit != "" {
				if err := ensureStepCommitPresent(ctx, deps, dir, "origin", depth, commit); err != nil {
					return failure(ports.Err, err)
				}
				if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", commit); err != nil {
					return failure(ports.Err, fmt.Errorf("git checkout %s: %w", commit, err))
				}
			} else {
				if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", "FETCH_HEAD"); err != nil {
					return failure(ports.Err, fmt.Errorf("git checkout FETCH_HEAD: %w", err))
				}
			}
		}

	default:
		// Commit-only checkout.
		if err := fetchStepCommitOnly(ctx, deps, dir, "origin", depth, commit); err != nil {
			return failure(ports.Err, err)
		}
		if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", commit); err != nil {
			return failure(ports.Err, fmt.Errorf("git checkout %s: %w", commit, err))
		}
	}

	return ExitSuccess
}

// runStepPushWork validates HEAD, pushes HEAD:<target-ref> to the resolved
// repository, and writes `branch` and `commit` outputs unless --no-outputs.
func runStepPushWork(ctx context.Context, args []string, ports Ports, deps CommandDeps) int {
	var coding bool
	var summary string
	var (
		repoFlag   string
		branchFlag string
		noOutputs  bool
		rootFlag   string
	)
	spec := newArgSpec()
	spec.boolFlag(&coding, "--coding")
	spec.stringFlag(&summary, "--summary-ref")
	spec.stringFlag(&repoFlag, "--repo")
	spec.stringFlag(&branchFlag, "--branch")
	spec.boolFlag(&noOutputs, "--no-outputs")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	dir := "."
	if len(positionals) == 1 {
		dir = positionals[0]
		if err := validateStepPathArg(dir, "repository directory"); err != nil {
			return usage(ports.Err, err.Error())
		}
	}
	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	if coding {
		if seen["--repo"] || seen["--branch"] || seen["--no-outputs"] || seen["--summary-ref"] && summary == "" {
			return usage(ports.Err, "coding push-work accepts only --summary-ref <key> and --root")
		}
		return runCodingStep(ctx, ports, deps, root, dir, "push-work", "", summary)
	}
	if seen["--summary-ref"] {
		return usage(ports.Err, "--summary-ref requires --coding")
	}
	var action string
	if !noOutputs {
		action, err = resolveStepAction(deps)
		if err != nil {
			return usage(ports.Err, err.Error())
		}
	}

	var targetRef string
	if seen["--branch"] {
		targetRef, err = normalizeStepBranchRef(branchFlag)
		if err != nil {
			return usage(ports.Err, err.Error())
		}
	} else {
		threadID := strings.TrimSpace(resolveEnv(deps)("KODEMA_THREAD"))
		if err := validateStepThreadID(threadID); err != nil {
			return usage(ports.Err, err.Error())
		}
		targetRef, err = normalizeStepBranchRef("refs/heads/work/" + threadID)
		if err != nil {
			return usage(ports.Err, fmt.Sprintf("invalid KODEMA_THREAD %q for branch ref: %v", threadID, err))
		}
	}

	repoURL, err := resolveStepRepoURL(ports.Files, deps, root, repoFlag, seen["--repo"])
	if err != nil {
		return failure(ports.Err, err)
	}

	commitRaw, err := runStepGit(ctx, deps, dir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return failure(ports.Err, fmt.Errorf("git rev-parse --verify HEAD: %w", err))
	}
	commit := strings.TrimSpace(commitRaw)
	if err := validateStepCommit(commit); err != nil {
		return failure(ports.Err, fmt.Errorf("invalid HEAD commit %q: %w", commit, err))
	}

	if _, err := runStepGit(ctx, deps, dir, "push", "--", repoURL, "HEAD:"+targetRef); err != nil {
		return failure(ports.Err, fmt.Errorf("git push HEAD:%s: %w", targetRef, err))
	}

	if !noOutputs {
		if err := stepWriteOutput(ports.Files, root, action, "branch", []byte(targetRef)); err != nil {
			return failure(ports.Err, err)
		}
		if err := stepWriteOutput(ports.Files, root, action, "commit", []byte(commit)); err != nil {
			return failure(ports.Err, err)
		}
	}
	return ExitSuccess
}

// runStepMerge fetches target_ref and a candidate ref/commit, performs a
// fast-forward merge or --rebase, pushes to target_ref (carrying
// `-o kodema.decision_id=<id>` when resolved), and writes `commit` output.
func runStepMerge(ctx context.Context, args []string, ports Ports, deps CommandDeps) int {
	var coding bool
	var (
		repoFlag       string
		targetRefFlag  string
		fromFlag       string
		branchFlag     string
		commitFlag     string
		decisionIDFlag string
		rebaseFlag     bool
		noOutputs      bool
		rootFlag       string
	)
	spec := newArgSpec()
	spec.boolFlag(&coding, "--coding")
	spec.stringFlag(&repoFlag, "--repo")
	spec.stringFlag(&targetRefFlag, "--target-ref")
	spec.stringFlag(&fromFlag, "--from")
	spec.stringFlag(&branchFlag, "--branch")
	spec.stringFlag(&commitFlag, "--commit")
	spec.stringFlag(&decisionIDFlag, "--decision-id")
	spec.boolFlag(&rebaseFlag, "--rebase")
	spec.boolFlag(&noOutputs, "--no-outputs")
	spec.stringFlag(&rootFlag, "--root")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	dir := "."
	if len(positionals) == 1 {
		dir = positionals[0]
		if err := validateStepPathArg(dir, "repository directory"); err != nil {
			return usage(ports.Err, err.Error())
		}
	}
	root, err := resolveStepRoot(rootFlag, seen["--root"])
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if coding {
		if seen["--repo"] || seen["--target-ref"] || seen["--from"] || seen["--branch"] || seen["--commit"] || seen["--rebase"] || seen["--no-outputs"] {
			return usage(ports.Err, "coding merge accepts only --decision-id and --root")
		}
		if seen["--decision-id"] && validateStepDecisionID(decisionIDFlag) != nil {
			return usage(ports.Err, "invalid decision ID")
		}
		return runCodingStep(ctx, ports, deps, root, dir, "merge", "", decisionIDFlag)
	}
	if seen["--target-ref"] && strings.TrimSpace(targetRefFlag) == "" {
		return usage(ports.Err, "--target-ref requires a non-empty value")
	}
	if seen["--branch"] && strings.TrimSpace(branchFlag) == "" {
		return usage(ports.Err, "--branch requires a non-empty value")
	}
	if seen["--commit"] && strings.TrimSpace(commitFlag) == "" {
		return usage(ports.Err, "--commit requires a non-empty value")
	}
	if seen["--decision-id"] && strings.TrimSpace(decisionIDFlag) == "" {
		return usage(ports.Err, "--decision-id requires a non-empty value")
	}
	if seen["--from"] {
		if _, err := id.ParseActionName(fromFlag); err != nil {
			return usage(ports.Err, fmt.Sprintf("invalid --from action %q: %v", fromFlag, err))
		}
	}

	var action string
	if !noOutputs {
		action, err = resolveStepAction(deps)
		if err != nil {
			return usage(ports.Err, err.Error())
		}
	}

	repoURL, err := resolveStepRepoURL(ports.Files, deps, root, repoFlag, seen["--repo"])
	if err != nil {
		return failure(ports.Err, err)
	}

	// Resolve target_ref.
	targetRefRaw := targetRefFlag
	if !seen["--target-ref"] {
		val, found, readErr := readStepInputOptional(ports.Files, root, "target_ref")
		if readErr != nil {
			return failure(ports.Err, readErr)
		}
		if found && val != "" {
			targetRefRaw = val
		} else {
			targetRefRaw = defaultStepMergeTargetRef
		}
	}
	targetRef, err := normalizeStepBranchRef(targetRefRaw)
	if err != nil {
		return usage(ports.Err, fmt.Sprintf("invalid target ref %q: %v", targetRefRaw, err))
	}

	// Resolve candidate branch and/or commit.
	candBranch := branchFlag
	candCommit := commitFlag
	if seen["--from"] {
		if !seen["--branch"] {
			val, found, readErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "branch")
			if readErr != nil {
				return failure(ports.Err, readErr)
			}
			if found && val != "" {
				candBranch = val
			}
		}
		if !seen["--commit"] {
			val, found, readErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "commit")
			if readErr != nil {
				return failure(ports.Err, readErr)
			}
			if found && val != "" {
				candCommit = val
			} else {
				candVal, candFound, candErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "candidate")
				if candErr != nil {
					return failure(ports.Err, candErr)
				}
				if candFound && candVal != "" {
					candCommit = candVal
				}
			}
		}
	}
	if candBranch == "" && candCommit == "" {
		return usage(ports.Err, "step merge requires a candidate via --commit, --branch, or --from <action>")
	}
	if candBranch != "" {
		normalized, normErr := normalizeStepBranchRef(candBranch)
		if normErr != nil {
			return usage(ports.Err, normErr.Error())
		}
		candBranch = normalized
	}
	if candCommit != "" {
		if err := validateStepCommit(candCommit); err != nil {
			return usage(ports.Err, err.Error())
		}
	}

	// Resolve optional decision_id.
	decisionID := decisionIDFlag
	if !seen["--decision-id"] {
		if val, found, readErr := readStepInputOptional(ports.Files, root, "decision_id"); readErr != nil {
			return failure(ports.Err, readErr)
		} else if found && val != "" {
			decisionID = val
		} else if seen["--from"] {
			if val, found, readErr := readStepActionOutputOptional(ports.Files, root, fromFlag, "decision_id"); readErr != nil {
				return failure(ports.Err, readErr)
			} else if found && val != "" {
				decisionID = val
			}
		}
	}
	if decisionID != "" {
		if err := validateStepDecisionID(decisionID); err != nil {
			return usage(ports.Err, err.Error())
		}
	}

	// Ensure dir is an initialized git repository root, without ever hijacking
	// an enclosing parent Git repository or overwriting a non-Git directory.
	dirState, err := inspectStepGitDir(ctx, deps, dir, "repository directory")
	if err != nil {
		return failure(ports.Err, err)
	}
	if dirState == stepDirEmpty {
		if _, initErr := runStepGit(ctx, deps, "", "init", "--", dir); initErr != nil {
			return failure(ports.Err, fmt.Errorf("git init %s: %w", dir, initErr))
		}
	}

	// Fetch target_ref cleanly, unshallowing first if the repository is shallow
	// so fast-forward merge and rebase have full commit ancestry.
	targetFetchArgs := stepFetchArgs(0, isShallowRepo(ctx, deps, dir), repoURL, "+"+targetRef+":"+stepTargetTrackingRef)
	if _, err := runStepGit(ctx, deps, dir, targetFetchArgs...); err != nil {
		return failure(ports.Err, fmt.Errorf("git fetch %s: %w", targetRef, err))
	}

	// Fetch candidate ref/commit cleanly.
	var candRev string
	if candBranch != "" {
		candFetchArgs := stepFetchArgs(0, isShallowRepo(ctx, deps, dir), repoURL, "+"+candBranch+":"+stepCandidateTrackingRef)
		if _, err := runStepGit(ctx, deps, dir, candFetchArgs...); err != nil {
			return failure(ports.Err, fmt.Errorf("git fetch %s: %w", candBranch, err))
		}
		if candCommit != "" {
			if err := ensureStepCommitPresent(ctx, deps, dir, repoURL, 0, candCommit); err != nil {
				return failure(ports.Err, err)
			}
			candRev = candCommit
		} else {
			candRev = stepCandidateTrackingRef
		}
	} else {
		if err := fetchStepCommitOnly(ctx, deps, dir, repoURL, 0, candCommit); err != nil {
			return failure(ports.Err, err)
		}
		candRev = candCommit
	}

	if rebaseFlag {
		if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", candRev); err != nil {
			return failure(ports.Err, fmt.Errorf("git checkout %s: %w", candRev, err))
		}
		rebaseArgs := stepGitIdentityArgs(ctx, deps, dir)
		rebaseArgs = append(rebaseArgs, "rebase", stepTargetTrackingRef)
		if _, err := runStepGit(ctx, deps, dir, rebaseArgs...); err != nil {
			_, _ = runStepGit(ctx, deps, dir, "rebase", "--abort")
			return failure(ports.Err, fmt.Errorf("git rebase onto %s: %w", targetRef, err))
		}
	} else {
		if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", stepTargetTrackingRef); err != nil {
			return failure(ports.Err, fmt.Errorf("git checkout %s: %w", targetRef, err))
		}
		if _, err := runStepGit(ctx, deps, dir, "merge", "--ff-only", candRev); err != nil {
			return failure(ports.Err, fmt.Errorf("git merge --ff-only %s: %w", candRev, err))
		}
	}

	resultRaw, err := runStepGit(ctx, deps, dir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return failure(ports.Err, fmt.Errorf("git rev-parse --verify HEAD: %w", err))
	}
	resultCommit := strings.TrimSpace(resultRaw)
	if err := validateStepCommit(resultCommit); err != nil {
		return failure(ports.Err, fmt.Errorf("invalid resulting commit %q: %w", resultCommit, err))
	}

	pushArgs := []string{"push"}
	if decisionID != "" {
		pushArgs = append(pushArgs, "-o", "kodema.decision_id="+decisionID)
	}
	pushArgs = append(pushArgs, "--", repoURL, "HEAD:"+targetRef)
	if _, err := runStepGit(ctx, deps, dir, pushArgs...); err != nil {
		return failure(ports.Err, fmt.Errorf("git push HEAD:%s: %w", targetRef, err))
	}

	if !noOutputs {
		if err := stepWriteOutput(ports.Files, root, action, "commit", []byte(resultCommit)); err != nil {
			return failure(ports.Err, err)
		}
	}
	return ExitSuccess
}

type stepDirState int

const (
	stepDirEmpty stepDirState = iota
	stepDirGitRoot
)

func inspectStepGitDir(ctx context.Context, deps CommandDeps, dir, label string) (stepDirState, error) {
	info, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return stepDirEmpty, nil
		}
		return stepDirEmpty, fmt.Errorf("stat %s %q: %w", label, dir, err)
	}
	if !info.IsDir() {
		return stepDirEmpty, fmt.Errorf("%s %q exists and is not a directory", label, dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return stepDirEmpty, fmt.Errorf("read %s %q: %w", label, dir, err)
	}
	if len(entries) == 0 {
		return stepDirEmpty, nil
	}
	if isGitRepoRoot(ctx, deps, dir) {
		return stepDirGitRoot, nil
	}
	return stepDirEmpty, fmt.Errorf("%s %q is non-empty and not a git repository root", label, dir)
}

func isGitRepoRoot(ctx context.Context, deps CommandDeps, dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		return false
	}
	topRaw, err := runStepGit(ctx, deps, dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return false
	}
	wantDir, err := canonicalStepPath(dir)
	if err != nil {
		return false
	}
	gotTop, err := canonicalStepPath(strings.TrimSpace(topRaw))
	if err != nil {
		return false
	}
	return wantDir == gotTop
}

func canonicalStepPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return filepath.Clean(abs), nil
	}
	return filepath.Clean(resolved), nil
}

func isShallowRepo(ctx context.Context, deps CommandDeps, dir string) bool {
	out, err := runStepGit(ctx, deps, dir, "rev-parse", "--is-shallow-repository")
	return err == nil && strings.TrimSpace(out) == "true"
}

func ensureStepOriginRemote(ctx context.Context, deps CommandDeps, dir, repoURL string) error {
	if _, err := runStepGit(ctx, deps, dir, "remote", "get-url", "origin"); err == nil {
		if _, err := runStepGit(ctx, deps, dir, "remote", "set-url", "origin", "--", repoURL); err != nil {
			return fmt.Errorf("git remote set-url origin: %w", err)
		}
		return nil
	}
	if _, err := runStepGit(ctx, deps, dir, "remote", "add", "origin", "--", repoURL); err != nil {
		return fmt.Errorf("git remote add origin: %w", err)
	}
	return nil
}

func checkoutStepDefaultBranchExisting(ctx context.Context, deps CommandDeps, dir string, depth int, unshallow bool) error {
	symrefOut, err := runStepGit(ctx, deps, dir, "ls-remote", "--symref", "--", "origin", "HEAD")
	if err != nil {
		return fmt.Errorf("git ls-remote origin HEAD: %w", err)
	}
	defaultRef := parseStepSymrefHead(symrefOut)
	if strings.HasPrefix(defaultRef, "refs/heads/") && validateStepGitRef(defaultRef) == nil {
		shortBranch := strings.TrimPrefix(defaultRef, "refs/heads/")
		fetchArgs := stepFetchArgs(depth, unshallow, "origin", "+"+defaultRef+":refs/remotes/origin/"+shortBranch)
		if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err != nil {
			return fmt.Errorf("git fetch %s: %w", defaultRef, err)
		}
		if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "-B", shortBranch, "refs/remotes/origin/"+shortBranch); err != nil {
			return fmt.Errorf("git checkout %s: %w", shortBranch, err)
		}
		return nil
	}
	fetchArgs := stepFetchArgs(depth, unshallow, "origin", "HEAD")
	if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err != nil {
		return fmt.Errorf("git fetch origin HEAD: %w", err)
	}
	if _, err := runStepGit(ctx, deps, dir, "checkout", "-f", "--detach", "FETCH_HEAD"); err != nil {
		return fmt.Errorf("git checkout FETCH_HEAD: %w", err)
	}
	return nil
}

func parseStepSymrefHead(out string) string {
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "ref:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[0] == "ref:" && fields[2] == "HEAD" {
			return fields[1]
		}
	}
	return ""
}

func stepFetchArgs(depth int, unshallow bool, remote string, refspecs ...string) []string {
	args := []string{"fetch"}
	if depth > 0 {
		args = append(args, "--depth", strconv.Itoa(depth))
	} else if unshallow {
		args = append(args, "--unshallow")
	}
	args = append(args, "--", remote)
	args = append(args, refspecs...)
	return args
}

func ensureStepCommitPresent(ctx context.Context, deps CommandDeps, dir, remote string, depth int, commit string) error {
	if _, err := runStepGit(ctx, deps, dir, "cat-file", "-e", commit+"^{commit}"); err == nil {
		return nil
	}
	return fetchStepCommitOnly(ctx, deps, dir, remote, depth, commit)
}

func fetchStepCommitOnly(ctx context.Context, deps CommandDeps, dir, remote string, depth int, commit string) error {
	unshallow := depth == 0 && isShallowRepo(ctx, deps, dir)
	fetchArgs := stepFetchArgs(depth, unshallow, remote, commit)
	if _, err := runStepGit(ctx, deps, dir, fetchArgs...); err == nil {
		return nil
	}
	// Fallback for servers or bare repositories that do not enable
	// uploadpack.allowAnySHA1InWant: fetch branch refs (unshallowing if needed)
	// and verify the commit is present.
	fallbackArgs := stepFetchArgs(0, isShallowRepo(ctx, deps, dir), remote, "+refs/heads/*:refs/kodema/fetched/*")
	if _, err := runStepGit(ctx, deps, dir, fallbackArgs...); err != nil {
		return fmt.Errorf("git fetch %s: %w", commit, err)
	}
	if _, err := runStepGit(ctx, deps, dir, "cat-file", "-e", commit+"^{commit}"); err != nil {
		return fmt.Errorf("commit %s not found in remote %s: %w", commit, remote, err)
	}
	return nil
}

// stepGitIdentityArgs returns `-c user.name=...` / `-c user.email=...` prefix
// flags when the repository/environment has no Git identity configured so
// `git rebase` succeeds inside minimal container images.
func stepGitIdentityArgs(ctx context.Context, deps CommandDeps, dir string) []string {
	var args []string
	if out, err := runStepGit(ctx, deps, dir, "config", "--get", "user.name"); err != nil || strings.TrimSpace(out) == "" {
		args = append(args, "-c", "user.name="+defaultStepGitUserName)
	}
	if out, err := runStepGit(ctx, deps, dir, "config", "--get", "user.email"); err != nil || strings.TrimSpace(out) == "" {
		args = append(args, "-c", "user.email="+defaultStepGitUserEmail)
	}
	return args
}

func runStepGit(ctx context.Context, deps CommandDeps, dir string, args ...string) (string, error) {
	if deps.GitRun != nil {
		return deps.GitRun(ctx, dir, args)
	}
	cmd := exec.CommandContext(ctx, "git", args...)
	if strings.TrimSpace(dir) != "" {
		cmd.Dir = dir
	}
	var env []string
	if deps.Environ != nil {
		env = append(env, deps.Environ()...)
	} else {
		env = append(env, os.Environ()...)
	}
	cmd.Env = append(env, "GIT_TERMINAL_PROMPT=0")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String()); msg != "" {
			return "", fmt.Errorf("%s", msg)
		}
		if msg := strings.TrimSpace(stdout.String()); msg != "" {
			return "", fmt.Errorf("%s", msg)
		}
		return "", err
	}
	return stdout.String(), nil
}

func readStepInputOptional(files FileSystem, root, key string) (string, bool, error) {
	p, err := stepInputPath(root, key)
	if err != nil {
		return "", false, err
	}
	return stepReadOptionalValue(files, p)
}

func readStepActionOutputOptional(files FileSystem, root, action, key string) (string, bool, error) {
	p, err := stepActionOutputPath(root, action, key)
	if err != nil {
		return "", false, err
	}
	return stepReadOptionalValue(files, p)
}

func resolveStepRepoURL(files FileSystem, deps CommandDeps, root, repoFlag string, repoSeen bool) (string, error) {
	var repo string
	if repoSeen {
		repo = repoFlag
	} else {
		p, err := stepInputPath(root, "repository")
		if err != nil {
			return "", err
		}
		data, err := stepReadFile(files, p)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return "", fmt.Errorf("repository not specified (pass --repo <name> or provide %s)", p)
			}
			return "", fmt.Errorf("read repository input %s: %w", p, err)
		}
		repo = stripOneTrailingNewline(data)
	}
	if err := validateStepRepoName(repo); err != nil {
		return "", err
	}
	baseURL, err := resolveStepGitBaseURL(deps)
	if err != nil {
		return "", err
	}
	return baseURL + "/" + repo, nil
}

func resolveStepGitBaseURL(deps CommandDeps) (string, error) {
	raw := strings.TrimSpace(resolveEnv(deps)("KODEMA_GIT_URL"))
	if raw == "" {
		return "", fmt.Errorf("KODEMA_GIT_URL is not set")
	}
	if strings.HasPrefix(raw, "-") || strings.ContainsAny(raw, " \t\r\n?#") || hasControlRune(raw) || strings.ContainsRune(raw, '\x00') {
		return "", fmt.Errorf("invalid KODEMA_GIT_URL %q", raw)
	}
	if strings.Contains(raw, "://") {
		parsed, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("invalid KODEMA_GIT_URL %q: %w", raw, err)
		}
		scheme := strings.ToLower(parsed.Scheme)
		if scheme != "https" && scheme != "http" && scheme != "file" {
			return "", fmt.Errorf("KODEMA_GIT_URL %q must use https, http, or file scheme", raw)
		}
		if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return "", fmt.Errorf("KODEMA_GIT_URL %q must not carry credentials, query strings, or fragments", raw)
		}
		if (scheme == "https" || scheme == "http") && parsed.Host == "" {
			return "", fmt.Errorf("KODEMA_GIT_URL %q must specify a host", raw)
		}
		for _, seg := range strings.Split(parsed.Path, "/") {
			if seg == ".." {
				return "", fmt.Errorf("KODEMA_GIT_URL %q must not contain parent directory traversal", raw)
			}
		}
		return strings.TrimRight(raw, "/"), nil
	}
	// Local absolute path (useful in tests or local mounts).
	if !strings.HasPrefix(raw, "/") || strings.Contains(raw, ":") {
		return "", fmt.Errorf("KODEMA_GIT_URL %q must be an https/http/file URL or absolute path", raw)
	}
	for _, seg := range strings.Split(raw, "/") {
		if seg == ".." {
			return "", fmt.Errorf("KODEMA_GIT_URL %q must not contain parent directory traversal", raw)
		}
	}
	return strings.TrimRight(raw, "/"), nil
}

func validateStepPathArg(p, label string) error {
	if strings.TrimSpace(p) == "" {
		return fmt.Errorf("%s must not be empty", label)
	}
	if strings.HasPrefix(p, "-") {
		return fmt.Errorf("%s %q must not start with '-'", label, p)
	}
	if strings.ContainsRune(p, '\x00') || hasControlRune(p) {
		return fmt.Errorf("invalid %s %q", label, p)
	}
	return nil
}

func validateStepRepoName(repo string) error {
	if repo == "" {
		return fmt.Errorf("repository name must not be empty")
	}
	if strings.HasPrefix(repo, "-") || strings.HasPrefix(repo, "/") ||
		strings.ContainsAny(repo, " \t\r\n\\?#") || hasControlRune(repo) || strings.ContainsRune(repo, '\x00') {
		return fmt.Errorf("invalid repository name %q", repo)
	}
	segments := strings.Split(repo, "/")
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, "-") || strings.HasPrefix(seg, ".") {
			return fmt.Errorf("invalid repository name %q", repo)
		}
	}
	return nil
}

func validateStepThreadID(threadID string) error {
	if threadID == "" {
		return fmt.Errorf("step push-work requires --branch <ref> or a non-empty KODEMA_THREAD")
	}
	if strings.ContainsAny(threadID, "/\\") || strings.HasPrefix(threadID, "-") || strings.Contains(threadID, "..") {
		return fmt.Errorf("invalid KODEMA_THREAD %q for branch ref", threadID)
	}
	if err := validateStepGitRef("refs/heads/work/" + threadID); err != nil {
		return fmt.Errorf("invalid KODEMA_THREAD %q for branch ref: %w", threadID, err)
	}
	return nil
}

func validateStepGitRef(ref string) error {
	if ref == "" {
		return fmt.Errorf("git ref must not be empty")
	}
	if strings.HasPrefix(ref, "-") || strings.HasPrefix(ref, "/") || strings.HasSuffix(ref, "/") || strings.HasSuffix(ref, ".") ||
		strings.Contains(ref, "..") || strings.Contains(ref, "@{") || strings.Contains(ref, "//") {
		return fmt.Errorf("invalid git ref %q", ref)
	}
	if strings.ContainsAny(ref, " \t\r\n\\~^:?*[+@") || hasControlRune(ref) || strings.ContainsRune(ref, '\x00') {
		return fmt.Errorf("invalid git ref %q", ref)
	}
	for _, seg := range strings.Split(ref, "/") {
		if seg == "" || seg == "." || seg == ".." ||
			strings.HasPrefix(seg, "-") || strings.HasPrefix(seg, ".") ||
			strings.HasSuffix(seg, ".") || strings.HasSuffix(seg, ".lock") {
			return fmt.Errorf("invalid git ref %q", ref)
		}
	}
	return nil
}

func normalizeStepBranchRef(branch string) (string, error) {
	if err := validateStepGitRef(branch); err != nil {
		return "", err
	}
	if strings.HasPrefix(branch, "refs/") {
		shortBranch := strings.TrimPrefix(branch, "refs/heads/")
		if !strings.HasPrefix(branch, "refs/heads/") || shortBranch == "" || strings.HasPrefix(shortBranch, "-") {
			return "", fmt.Errorf("branch ref %q must be a branch name or under refs/heads/", branch)
		}
		return branch, nil
	}
	return "refs/heads/" + branch, nil
}

func validateStepCommit(commit string) error {
	if len(commit) < 4 || len(commit) > 64 {
		return fmt.Errorf("invalid git commit %q", commit)
	}
	for i := 0; i < len(commit); i++ {
		c := commit[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return fmt.Errorf("invalid git commit %q", commit)
		}
	}
	return nil
}

func validateStepDecisionID(decisionID string) error {
	if decisionID == "" {
		return fmt.Errorf("decision ID must not be empty")
	}
	if strings.HasPrefix(decisionID, "-") {
		return fmt.Errorf("invalid decision ID %q", decisionID)
	}
	if _, err := id.ParseDecisionID(decisionID); err != nil {
		return fmt.Errorf("invalid decision ID %q: %w", decisionID, err)
	}
	return nil
}
