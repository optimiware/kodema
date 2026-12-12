package harness

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/optimiware/kodema/internal/apps/kit/servicekit"
)

// GitWorktreeConfig configures the project-scoped local Git mirror and
// isolated per-task worktree manager.
type GitWorktreeConfig struct {
	RemoteBaseURL    string
	StateDirectory   string
	CredentialFile   string
	CredentialHelper string
	CAFile           string
	AuthorName       string
	AuthorEmail      string
	Executor         servicekit.GitCommandExecutor
}

// GitWorktreeManager implements WorktreeManager over a local bare mirror per
// repository and an isolated `git worktree` per (repo, task) on
// `refs/heads/work/<task-id>`.
type GitWorktreeManager struct {
	remoteBaseURL    string
	reposDir         string
	worktreesDir     string
	credentialFile   string
	credentialHelper string
	caFile           string
	authorName       string
	authorEmail      string
	executor         servicekit.GitCommandExecutor

	repoMu sync.Map // repo hash -> *sync.Mutex
}

var (
	_ WorktreeManager         = (*GitWorktreeManager)(nil)
	_ ReadOnlyWorktreeManager = (*GitWorktreeManager)(nil)
)

// NewGitWorktreeManager validates configuration and creates the local mirror
// and worktree parent directories.
func NewGitWorktreeManager(config GitWorktreeConfig) (*GitWorktreeManager, error) {
	base, err := validateRemoteBaseURL(config.RemoteBaseURL)
	if err != nil {
		return nil, err
	}
	if config.Executor == nil {
		return nil, fmt.Errorf("harness git worktree manager requires a git executor")
	}
	stateDir := strings.TrimSpace(config.StateDirectory)
	if stateDir == "" {
		return nil, fmt.Errorf("harness git worktree state directory is empty")
	}
	absState, err := filepath.Abs(filepath.Clean(stateDir))
	if err != nil {
		return nil, fmt.Errorf("resolve harness state directory: %w", err)
	}
	caFile, err := servicekit.NormalizeGitCAFile(config.CAFile, "harness git worktree")
	if err != nil {
		return nil, err
	}
	reposDir := filepath.Join(absState, "repos")
	worktreesDir := filepath.Join(absState, "worktrees")
	if err := os.MkdirAll(reposDir, 0o700); err != nil {
		return nil, fmt.Errorf("create harness repos directory: %w", err)
	}
	if err := os.MkdirAll(worktreesDir, 0o700); err != nil {
		return nil, fmt.Errorf("create harness worktrees directory: %w", err)
	}
	authorName := strings.TrimSpace(config.AuthorName)
	if authorName == "" {
		authorName = "Kodema Harness Service"
	}
	authorEmail := strings.TrimSpace(config.AuthorEmail)
	if authorEmail == "" {
		authorEmail = "harness@kodema.invalid"
	}
	return &GitWorktreeManager{
		remoteBaseURL:    strings.TrimRight(base, "/"),
		reposDir:         reposDir,
		worktreesDir:     worktreesDir,
		credentialFile:   strings.TrimSpace(config.CredentialFile),
		credentialHelper: strings.TrimSpace(config.CredentialHelper),
		caFile:           caFile,
		authorName:       authorName,
		authorEmail:      authorEmail,
		executor:         config.Executor,
	}, nil
}

func validateRemoteBaseURL(raw string) (string, error) {
	base := strings.TrimSpace(raw)
	if base == "" {
		return "", fmt.Errorf("harness git remote base URL is empty")
	}
	if strings.HasPrefix(base, "-") {
		return "", fmt.Errorf("harness git remote base URL must not start with '-'")
	}
	for i := 0; i < len(base); i++ {
		if base[i] < 0x20 || base[i] == 0x7f {
			return "", fmt.Errorf("harness git remote base URL contains a control character")
		}
	}
	parsed, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("parse harness git remote base URL: %w", err)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "ssh":
		if parsed.Host == "" {
			return "", fmt.Errorf("harness git remote base URL with scheme %q requires a host", parsed.Scheme)
		}
	case "file":
		if parsed.Path == "" {
			return "", fmt.Errorf("harness git remote base URL with scheme file requires a path")
		}
	default:
		return "", fmt.Errorf("harness git remote base URL scheme %q is unsupported (allowed: http, https, file, ssh)", parsed.Scheme)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("harness git remote base URL must not embed credentials")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", fmt.Errorf("harness git remote base URL must not contain a query or fragment")
	}
	return base, nil
}

// Prepare ensures the project-scoped bare mirror is up to date and checks out
// (or resumes) an isolated per-(repository, task) git worktree on
// refs/heads/work/<task-id>.
func (m *GitWorktreeManager) Prepare(ctx context.Context, repository, threadID, baseRef string) (WorktreeCheckout, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !servicekit.ValidRepository(repository) {
		return WorktreeCheckout{}, fmt.Errorf("repository %q is invalid", repository)
	}
	if !ValidSafePathSlug(threadID) {
		return WorktreeCheckout{}, fmt.Errorf("task id %q is invalid for worktree", threadID)
	}
	if baseRef == "" {
		baseRef = DefaultBaseRef
	}
	if !ValidGitRef(baseRef) {
		return WorktreeCheckout{}, fmt.Errorf("base_ref %q is invalid", baseRef)
	}

	repoSlug := safeRepoSlug(repository)
	mirrorPath := filepath.Join(m.reposDir, repoSlug+".git")
	repoWorktreesDir := filepath.Join(m.worktreesDir, repoSlug)
	worktreePath := filepath.Join(repoWorktreesDir, threadID)
	if !isContainedPath(m.reposDir, mirrorPath) ||
		!isContainedPath(m.worktreesDir, repoWorktreesDir) ||
		!isContainedPath(repoWorktreesDir, worktreePath) {
		return WorktreeCheckout{}, fmt.Errorf("derived worktree or mirror path escapes state directory")
	}

	remoteURL := m.repositoryURL(repository)
	env, remoteArgs, err := m.remoteEnvironment(remoteURL)
	if err != nil {
		return WorktreeCheckout{}, err
	}

	branchShort := "work/" + threadID
	branchRef := "refs/heads/" + branchShort

	mu := m.mirrorLock(repoSlug)
	mu.Lock()
	defer mu.Unlock()

	if err := m.ensureMirror(ctx, mirrorPath, remoteURL, env, remoteArgs); err != nil {
		return WorktreeCheckout{}, err
	}
	baseCommit, err := m.resolveMirrorRef(ctx, mirrorPath, baseRef)
	if err != nil {
		return WorktreeCheckout{}, fmt.Errorf("resolve base_ref %q: %w", baseRef, err)
	}

	if m.worktreeHealthy(ctx, worktreePath, mirrorPath, branchRef) {
		return WorktreeCheckout{
			Repository:   repository,
			ThreadID:     threadID,
			Branch:       branchRef,
			WorktreePath: worktreePath,
			BaseCommit:   baseCommit,
		}, nil
	}

	_, _ = m.command(ctx, mirrorPath, nil, nil, "worktree", "remove", "--force", worktreePath)
	if err := os.RemoveAll(worktreePath); err != nil {
		return WorktreeCheckout{}, fmt.Errorf("clean stale worktree directory: %w", err)
	}
	_, _ = m.command(ctx, mirrorPath, nil, nil, "worktree", "prune")
	if err := os.MkdirAll(repoWorktreesDir, 0o700); err != nil {
		return WorktreeCheckout{}, fmt.Errorf("create repository worktrees directory: %w", err)
	}

	startCommit := baseCommit
	if existing, err := m.resolveMirrorRef(ctx, mirrorPath, "refs/remotes/origin/"+branchShort); err == nil && existing != "" {
		startCommit = existing
	}

	if _, err := m.require(ctx, mirrorPath, nil, nil, "worktree", "add", "-B", branchShort, worktreePath, startCommit); err != nil {
		return WorktreeCheckout{}, fmt.Errorf("create task worktree: %w", err)
	}

	return WorktreeCheckout{
		Repository:   repository,
		ThreadID:     threadID,
		Branch:       branchRef,
		WorktreePath: worktreePath,
		BaseCommit:   baseCommit,
	}, nil
}

// CommitAndPush commits any uncommitted changes in the task worktree and pushes
// HEAD directly to the validated explicit remote URL at refs/heads/work/<task-id>.
func (m *GitWorktreeManager) CommitAndPush(ctx context.Context, checkout WorktreeCheckout, commitMessage string) (WorktreePushResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !servicekit.ValidRepository(checkout.Repository) {
		return WorktreePushResult{}, fmt.Errorf("checkout repository %q is invalid", checkout.Repository)
	}
	if !ValidSafePathSlug(checkout.ThreadID) {
		return WorktreePushResult{}, fmt.Errorf("checkout task id %q is invalid", checkout.ThreadID)
	}
	expectedBranch := "refs/heads/work/" + checkout.ThreadID
	if checkout.Branch != expectedBranch {
		return WorktreePushResult{}, fmt.Errorf("checkout branch %q does not match %q", checkout.Branch, expectedBranch)
	}
	repoSlug := safeRepoSlug(checkout.Repository)
	expectedWorktree := filepath.Join(m.worktreesDir, repoSlug, checkout.ThreadID)
	if !isContainedPath(m.worktreesDir, checkout.WorktreePath) || filepath.Clean(checkout.WorktreePath) != expectedWorktree {
		return WorktreePushResult{}, fmt.Errorf("checkout worktree path escapes expected repository task worktree")
	}

	remoteURL := m.repositoryURL(checkout.Repository)
	env, remoteArgs, err := m.remoteEnvironment(remoteURL)
	if err != nil {
		return WorktreePushResult{}, err
	}

	mu := m.mirrorLock(repoSlug)
	mu.Lock()
	defer mu.Unlock()

	status, err := m.require(ctx, checkout.WorktreePath, nil, nil, "status", "--porcelain")
	if err != nil {
		return WorktreePushResult{}, fmt.Errorf("inspect task worktree status: %w", err)
	}
	committed := false
	if strings.TrimSpace(string(status.Stdout)) != "" {
		if _, err := m.require(ctx, checkout.WorktreePath, nil, nil, "add", "-A"); err != nil {
			return WorktreePushResult{}, fmt.Errorf("stage task worktree changes: %w", err)
		}
		msg := sanitizeCommitMessage(commitMessage, "harness: apply changes for "+checkout.ThreadID)
		commitEnv := []string{
			"GIT_AUTHOR_NAME=" + m.authorName,
			"GIT_AUTHOR_EMAIL=" + m.authorEmail,
			"GIT_COMMITTER_NAME=" + m.authorName,
			"GIT_COMMITTER_EMAIL=" + m.authorEmail,
		}
		if _, err := m.require(ctx, checkout.WorktreePath, commitEnv, nil, "commit", "--no-verify", "-m", msg); err != nil {
			return WorktreePushResult{}, fmt.Errorf("commit task worktree changes: %w", err)
		}
		committed = true
	}

	headResult, err := m.require(ctx, checkout.WorktreePath, nil, nil, "rev-parse", "HEAD")
	if err != nil {
		return WorktreePushResult{}, fmt.Errorf("resolve task HEAD commit: %w", err)
	}
	candidate := strings.TrimSpace(string(headResult.Stdout))
	if candidate == "" {
		return WorktreePushResult{}, fmt.Errorf("task worktree HEAD resolved to empty commit")
	}

	if _, err := m.require(ctx, checkout.WorktreePath, env, remoteArgs, "push", "--porcelain", "--no-verify", "--", remoteURL, "HEAD:"+expectedBranch); err != nil {
		return WorktreePushResult{}, fmt.Errorf("push task branch %s: %w", expectedBranch, err)
	}

	baseCommit := strings.TrimSpace(checkout.BaseCommit)
	var filesChanged, linesAdded, linesDeleted int
	if baseCommit != "" && candidate != "" && baseCommit != candidate &&
		ValidGitRef(baseCommit) && ValidGitRef(candidate) {
		if numstatRes, statErr := m.command(ctx, checkout.WorktreePath, nil, nil, "diff", "--numstat", baseCommit+".."+candidate, "--"); statErr == nil && numstatRes.ExitCode == 0 {
			filesChanged, linesAdded, linesDeleted = ParseGitDiffNumstat(string(numstatRes.Stdout))
		}
	}

	return WorktreePushResult{
		Branch:       expectedBranch,
		Candidate:    candidate,
		Committed:    committed,
		BaseCommit:   baseCommit,
		FilesChanged: filesChanged,
		LinesAdded:   linesAdded,
		LinesDeleted: linesDeleted,
	}, nil
}

// ParseGitDiffNumstat parses `git diff --numstat` output into changed file
// count and added/deleted line totals. Binary entries (`-\t-\t<path>`) count
// as one changed file with zero added and zero deleted lines.
func ParseGitDiffNumstat(output string) (filesChanged, linesAdded, linesDeleted int) {
	for _, rawLine := range strings.Split(output, "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) < 3 || parts[2] == "" {
			continue
		}
		if parts[0] == "-" && parts[1] == "-" {
			filesChanged++
			continue
		}
		added, errAdd := strconv.Atoi(parts[0])
		deleted, errDel := strconv.Atoi(parts[1])
		if errAdd != nil || errDel != nil || added < 0 || deleted < 0 {
			continue
		}
		filesChanged++
		linesAdded += added
		linesDeleted += deleted
	}
	return filesChanged, linesAdded, linesDeleted
}

// Remove deletes an isolated task worktree cleanly.
func (m *GitWorktreeManager) Remove(ctx context.Context, repository, threadID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if !servicekit.ValidRepository(repository) || !ValidSafePathSlug(threadID) {
		return fmt.Errorf("invalid repository or task id")
	}
	repoSlug := safeRepoSlug(repository)
	mirrorPath := filepath.Join(m.reposDir, repoSlug+".git")
	repoWorktreesDir := filepath.Join(m.worktreesDir, repoSlug)
	worktreePath := filepath.Join(repoWorktreesDir, threadID)
	if !isContainedPath(m.reposDir, mirrorPath) ||
		!isContainedPath(m.worktreesDir, repoWorktreesDir) ||
		!isContainedPath(repoWorktreesDir, worktreePath) {
		return fmt.Errorf("derived path escapes state directory")
	}
	mu := m.mirrorLock(repoSlug)
	mu.Lock()
	defer mu.Unlock()
	if _, err := os.Stat(mirrorPath); err == nil {
		_, _ = m.command(ctx, mirrorPath, nil, nil, "worktree", "remove", "--force", worktreePath)
		_, _ = m.command(ctx, mirrorPath, nil, nil, "worktree", "prune")
	}
	return os.RemoveAll(worktreePath)
}

// ResolveRef refreshes the local bare mirror for repository and resolves ref
// to an exact commit SHA without creating a writable worktree.
func (m *GitWorktreeManager) ResolveRef(ctx context.Context, repository, ref string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !servicekit.ValidRepository(repository) {
		return "", fmt.Errorf("repository %q is invalid", repository)
	}
	if strings.TrimSpace(ref) == "" {
		ref = DefaultBaseRef
	}
	if !ValidGitRef(ref) {
		return "", fmt.Errorf("git ref %q is invalid", ref)
	}
	repoSlug := safeRepoSlug(repository)
	mirrorPath := filepath.Join(m.reposDir, repoSlug+".git")
	if !isContainedPath(m.reposDir, mirrorPath) {
		return "", fmt.Errorf("derived mirror path escapes state directory")
	}
	remoteURL := m.repositoryURL(repository)
	env, remoteArgs, err := m.remoteEnvironment(remoteURL)
	if err != nil {
		return "", err
	}

	mu := m.mirrorLock(repoSlug)
	mu.Lock()
	defer mu.Unlock()

	if err := m.ensureMirror(ctx, mirrorPath, remoteURL, env, remoteArgs); err != nil {
		return "", err
	}
	return m.resolveMirrorRef(ctx, mirrorPath, ref)
}

// PrepareReadOnly materializes an ephemeral, detached read-only worktree
// pinned to commitSHA, strictly isolated from any concurrent writer worktree.
// Callers must invoke the returned ReadOnlyCheckout.Cleanup when the turn ends.
func (m *GitWorktreeManager) PrepareReadOnly(ctx context.Context, repository, commitSHA, turnID string) (ReadOnlyCheckout, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if !servicekit.ValidRepository(repository) {
		return ReadOnlyCheckout{}, fmt.Errorf("repository %q is invalid", repository)
	}
	commitSHA = strings.TrimSpace(commitSHA)
	if !ValidGitRef(commitSHA) {
		return ReadOnlyCheckout{}, fmt.Errorf("pinned commit %q is invalid", commitSHA)
	}
	turnID = strings.TrimSpace(turnID)
	if !ValidSafePathSlug(turnID) {
		return ReadOnlyCheckout{}, fmt.Errorf("turn id %q is invalid for read-only checkout", turnID)
	}

	repoSlug := safeRepoSlug(repository)
	mirrorPath := filepath.Join(m.reposDir, repoSlug+".git")
	roRootDir := filepath.Join(m.worktreesDir, "_readonly")
	roRepoDir := filepath.Join(roRootDir, repoSlug)
	var suffixBytes [8]byte
	if _, err := rand.Read(suffixBytes[:]); err != nil {
		return ReadOnlyCheckout{}, fmt.Errorf("generate read-only checkout suffix: %w", err)
	}
	roDir := filepath.Join(roRepoDir, turnID+"-"+hex.EncodeToString(suffixBytes[:]))
	if !isContainedPath(m.reposDir, mirrorPath) ||
		!isContainedPath(m.worktreesDir, roRootDir) ||
		!isContainedPath(roRootDir, roRepoDir) ||
		!isContainedPath(roRepoDir, roDir) {
		return ReadOnlyCheckout{}, fmt.Errorf("derived read-only checkout path escapes state directory")
	}

	remoteURL := m.repositoryURL(repository)
	env, remoteArgs, err := m.remoteEnvironment(remoteURL)
	if err != nil {
		return ReadOnlyCheckout{}, err
	}

	mu := m.mirrorLock(repoSlug)
	mu.Lock()
	defer mu.Unlock()

	var exactSHA string
	if _, statErr := os.Stat(filepath.Join(mirrorPath, "HEAD")); statErr == nil {
		if res, err := m.command(ctx, mirrorPath, nil, nil, "rev-parse", "--verify", commitSHA+"^{commit}"); err == nil && res.ExitCode == 0 {
			exactSHA = strings.TrimSpace(string(res.Stdout))
		}
	}
	if exactSHA == "" {
		if err := m.ensureMirror(ctx, mirrorPath, remoteURL, env, remoteArgs); err != nil {
			return ReadOnlyCheckout{}, err
		}
		resolved, err := m.resolveMirrorRef(ctx, mirrorPath, commitSHA)
		if err != nil {
			return ReadOnlyCheckout{}, fmt.Errorf("resolve pinned commit %q: %w", commitSHA, err)
		}
		exactSHA = resolved
	}

	if err := os.MkdirAll(roRepoDir, 0o700); err != nil {
		return ReadOnlyCheckout{}, fmt.Errorf("create read-only checkouts directory: %w", err)
	}
	if _, err := m.require(ctx, mirrorPath, nil, nil, "worktree", "add", "--detach", roDir, exactSHA); err != nil {
		_ = os.RemoveAll(roDir)
		return ReadOnlyCheckout{}, fmt.Errorf("create detached read-only worktree at %s: %w", exactSHA, err)
	}

	var cleanupOnce sync.Once
	cleanup := func() error {
		var cleanErr error
		cleanupOnce.Do(func() {
			cleanCtx := context.Background()
			mu := m.mirrorLock(repoSlug)
			mu.Lock()
			defer mu.Unlock()
			if _, err := os.Stat(mirrorPath); err == nil {
				_, _ = m.command(cleanCtx, mirrorPath, nil, nil, "worktree", "remove", "--force", roDir)
				_, _ = m.command(cleanCtx, mirrorPath, nil, nil, "worktree", "prune")
			}
			cleanErr = os.RemoveAll(roDir)
		})
		return cleanErr
	}

	return ReadOnlyCheckout{
		Repository: repository,
		Commit:     exactSHA,
		Dir:        roDir,
		Cleanup:    cleanup,
	}, nil
}

func (m *GitWorktreeManager) ensureMirror(ctx context.Context, mirrorPath, remoteURL string, env, remoteArgs []string) error {
	if _, err := os.Stat(filepath.Join(mirrorPath, "HEAD")); os.IsNotExist(err) {
		if err := os.MkdirAll(mirrorPath, 0o700); err != nil {
			return fmt.Errorf("create mirror directory: %w", err)
		}
		if _, err := m.require(ctx, mirrorPath, nil, nil, "init", "--bare", "--quiet"); err != nil {
			return fmt.Errorf("init bare mirror: %w", err)
		}
		if _, err := m.require(ctx, mirrorPath, nil, nil, "remote", "add", "origin", remoteURL); err != nil {
			return fmt.Errorf("add mirror origin remote: %w", err)
		}
	} else {
		_, _ = m.require(ctx, mirrorPath, nil, nil, "remote", "set-url", "origin", remoteURL)
	}
	if _, err := m.require(ctx, mirrorPath, env, remoteArgs, "fetch", "--no-tags", "--prune", "--", remoteURL, "+refs/heads/*:refs/remotes/origin/*"); err != nil {
		return fmt.Errorf("fetch mirror origin: %w", err)
	}
	return nil
}

func (m *GitWorktreeManager) resolveMirrorRef(ctx context.Context, mirrorPath, ref string) (string, error) {
	candidates := []string{ref}
	if strings.HasPrefix(ref, "refs/heads/") {
		short := strings.TrimPrefix(ref, "refs/heads/")
		candidates = append([]string{"refs/remotes/origin/" + short}, candidates...)
	} else if !strings.HasPrefix(ref, "refs/") {
		candidates = append([]string{"refs/remotes/origin/" + ref}, candidates...)
	}
	for _, candidate := range candidates {
		res, err := m.command(ctx, mirrorPath, nil, nil, "rev-parse", "--verify", candidate+"^{commit}")
		if err != nil {
			return "", err
		}
		if res.ExitCode == 0 {
			sha := strings.TrimSpace(string(res.Stdout))
			if sha != "" {
				return sha, nil
			}
		}
	}
	noRefs, err := m.mirrorHasNoRefs(ctx, mirrorPath)
	if err != nil {
		return "", err
	}
	if noRefs {
		return "", fmt.Errorf("%w: repository has no commits yet (unborn branch %q); push an initial commit to %q before running harness", ErrBaseRefUnborn, ref, ref)
	}
	return "", fmt.Errorf("%w: ref %q does not exist in remote repository; verify base_ref or push %q", ErrBaseRefUnborn, ref, ref)
}

func (m *GitWorktreeManager) mirrorHasNoRefs(ctx context.Context, mirrorPath string) (bool, error) {
	res, err := m.command(ctx, mirrorPath, nil, nil, "for-each-ref", "--count=1", "refs/remotes/origin", "refs/heads")
	if err != nil {
		return false, err
	}
	if res.ExitCode != 0 {
		return false, fmt.Errorf("git for-each-ref exited %d: %s", res.ExitCode, servicekit.CommandDetail(res))
	}
	return strings.TrimSpace(string(res.Stdout)) == "", nil
}

func (m *GitWorktreeManager) worktreeHealthy(ctx context.Context, worktreePath, mirrorPath, expectedBranch string) bool {
	if _, err := os.Stat(filepath.Join(worktreePath, ".git")); err != nil {
		return false
	}
	res, err := m.command(ctx, worktreePath, nil, nil, "rev-parse", "--is-inside-work-tree")
	if err != nil || res.ExitCode != 0 || strings.TrimSpace(string(res.Stdout)) != "true" {
		return false
	}
	commonRes, err := m.command(ctx, worktreePath, nil, nil, "rev-parse", "--git-common-dir")
	if err != nil || commonRes.ExitCode != 0 {
		return false
	}
	commonDir := strings.TrimSpace(string(commonRes.Stdout))
	if commonDir == "" {
		return false
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(worktreePath, commonDir)
	}
	if canonicalPath(commonDir) != canonicalPath(mirrorPath) {
		return false
	}
	headRes, err := m.command(ctx, worktreePath, nil, nil, "symbolic-ref", "--quiet", "HEAD")
	if err != nil || headRes.ExitCode != 0 {
		return false
	}
	return strings.TrimSpace(string(headRes.Stdout)) == expectedBranch
}

func canonicalPath(p string) string {
	cleaned := filepath.Clean(p)
	if abs, err := filepath.Abs(cleaned); err == nil {
		cleaned = abs
	}
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved)
	}
	return cleaned
}

func (m *GitWorktreeManager) mirrorLock(slug string) *sync.Mutex {
	val, _ := m.repoMu.LoadOrStore(slug, &sync.Mutex{})
	return val.(*sync.Mutex)
}

func (m *GitWorktreeManager) repositoryURL(repository string) string {
	return m.remoteBaseURL + "/" + repository
}

func (m *GitWorktreeManager) remoteEnvironment(remoteURL string) ([]string, []string, error) {
	return servicekit.BuildGitRemoteEnv(remoteURL, m.credentialFile, m.credentialHelper, m.caFile)
}

func gitHardeningArgs() []string {
	return []string{
		"-c", "core.hooksPath=" + os.DevNull,
		"-c", "core.fsmonitor=false",
		"-c", "core.sshCommand=/bin/false",
		"-c", "http.proxy=",
		"-c", "credential.helper=",
	}
}

func (m *GitWorktreeManager) command(ctx context.Context, dir string, env []string, extraConfigArgs []string, args ...string) (servicekit.GitCommandResult, error) {
	if len(args) == 0 {
		return servicekit.GitCommandResult{}, fmt.Errorf("git command has no arguments")
	}
	if err := ctx.Err(); err != nil {
		return servicekit.GitCommandResult{}, err
	}
	hardening := gitHardeningArgs()
	fullArgs := make([]string, 0, len(hardening)+len(extraConfigArgs)+len(args))
	fullArgs = append(fullArgs, hardening...)
	fullArgs = append(fullArgs, extraConfigArgs...)
	fullArgs = append(fullArgs, args...)
	res, err := m.executor.Run(ctx, servicekit.GitCommand{Directory: dir, Args: fullArgs, Env: env})
	if err != nil {
		return res, fmt.Errorf("git %s: %w", args[0], err)
	}
	return res, nil
}

func (m *GitWorktreeManager) require(ctx context.Context, dir string, env []string, extraConfigArgs []string, args ...string) (servicekit.GitCommandResult, error) {
	res, err := m.command(ctx, dir, env, extraConfigArgs, args...)
	if err != nil {
		return res, err
	}
	if res.ExitCode != 0 {
		return res, fmt.Errorf("git %s exited %d: %s", args[0], res.ExitCode, servicekit.CommandDetail(res))
	}
	return res, nil
}

func sanitizeCommitMessage(raw, fallback string) string {
	var b strings.Builder
	b.Grow(len(raw))
	lastSpace := true
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch < 0x20 || ch == 0x7f {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		if ch == ' ' {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteByte(ch)
		lastSpace = false
	}
	cleaned := strings.TrimSpace(b.String())
	if cleaned == "" {
		return fallback
	}
	return cleaned
}

func safeRepoSlug(repository string) string {
	sum := sha256.Sum256([]byte(repository))
	return hex.EncodeToString(sum[:16])
}

func isContainedPath(baseDir, candidate string) bool {
	rel, err := filepath.Rel(baseDir, candidate)
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
