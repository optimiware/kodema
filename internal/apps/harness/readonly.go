package harness

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

// ReadOnlyToolPolicy describes how a harness driver enforces the read-only
// boundary for disposable chat/plan turns. MutatesCode()==false, system
// prompts, and chmod alone are NEVER sufficient enforcement.
type ReadOnlyToolPolicy string

const (
	// ReadOnlyPolicyConfinedTools means the driver runs with strictly
	// allowlisted read-only tools (read_file, glob, grep, git_log, git_diff)
	// backed by a pinned immutable checkout and zero write/shell/push tools.
	ReadOnlyPolicyConfinedTools ReadOnlyToolPolicy = "confined_tools"
	// ReadOnlyPolicyTextOnly means the driver runs in safe text-only mode
	// without workspace mutation or shell tools enabled.
	ReadOnlyPolicyTextOnly ReadOnlyToolPolicy = "text_only"
	// ReadOnlyPolicyUnsupported means the driver cannot enforce read-only
	// isolation and must fail explicitly rather than run unguarded tools.
	ReadOnlyPolicyUnsupported ReadOnlyToolPolicy = "unsupported"

	// ReadOnlyMCPServerName is the canonical MCP server name exposed for
	// confined read-only disposable turns.
	ReadOnlyMCPServerName = "kodema_ro"

	// Allowlisted read-only tool names served over ReadOnlyWorkspace.
	ReadOnlyToolReadFile = "read_file"
	ReadOnlyToolGlob     = "glob"
	ReadOnlyToolGrep     = "grep"
	ReadOnlyToolGitLog   = "git_log"
	ReadOnlyToolGitDiff  = "git_diff"

	// gitEmptyTreeHash is Git's well-known empty tree object hash used to diff
	// root commits that have no parent (target~1).
	gitEmptyTreeHash = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
)

// ReadOnlyAllowedToolNames returns the exact allowlisted read-only tool names
// exposed over a ReadOnlyWorkspace.
func ReadOnlyAllowedToolNames(hasGit bool) []string {
	if hasGit {
		return []string{
			ReadOnlyToolReadFile,
			ReadOnlyToolGlob,
			ReadOnlyToolGrep,
			ReadOnlyToolGitLog,
			ReadOnlyToolGitDiff,
		}
	}
	return []string{
		ReadOnlyToolReadFile,
		ReadOnlyToolGlob,
		ReadOnlyToolGrep,
	}
}

// DriverReadOnlyPolicy returns the enforced read-only execution boundary for
// each supported harness driver. Unknown drivers return
// ReadOnlyPolicyUnsupported so unguarded tools are never executed.
func DriverReadOnlyPolicy(driverName string) ReadOnlyToolPolicy {
	switch strings.ToLower(strings.TrimSpace(driverName)) {
	case "opencode", "claude", "codex":
		return ReadOnlyPolicyConfinedTools
	case "pi":
		return ReadOnlyPolicyTextOnly
	default:
		return ReadOnlyPolicyUnsupported
	}
}

// ReadOnlyCheckout describes an ephemeral, detached, read-only checkout pinned
// to an exact commit SHA for one disposable turn.
type ReadOnlyCheckout struct {
	Repository string
	WorkRef    string
	Commit     string
	Dir        string
	Cleanup    func() error
}

// ReadOnlyWorktreeManager is an optional extension of WorktreeManager that
// resolves refs and materializes ephemeral immutable detached checkouts at a
// pinned commit SHA isolated from writer worktrees.
type ReadOnlyWorktreeManager interface {
	ResolveRef(ctx context.Context, repository, ref string) (string, error)
	PrepareReadOnly(ctx context.Context, repository, commitSHA, turnID string) (ReadOnlyCheckout, error)
}

// ReadOnlyWorkspace provides a strictly confined, read-only view of a pinned
// repository commit for disposable chat/plan turns. It allows ONLY read_file,
// glob, grep, git_log, and git_diff. It forbids symlinks escaping the root,
// relative path escapes, Git hooks, credential helpers, ambient environment
// secrets, arbitrary shell commands, writes, and pushes.
type ReadOnlyWorkspace struct {
	root       string
	realRoot   string
	pinnedSHA  string
	hasGitRepo bool
}

// NewReadOnlyWorkspace opens an immutable read-only workspace rooted at dir
// pinned to commitSHA (optional when plain chat has no Git repository).
func NewReadOnlyWorkspace(dir, pinnedSHA string) (*ReadOnlyWorkspace, error) {
	trimmed := strings.TrimSpace(dir)
	if trimmed == "" {
		// Plain chat without Git is explicitly supported.
		return &ReadOnlyWorkspace{pinnedSHA: strings.TrimSpace(pinnedSHA)}, nil
	}
	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("resolve read-only workspace path: %w", err)
	}
	realRoot, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, fmt.Errorf("eval read-only workspace symlinks: %w", err)
	}
	info, err := os.Stat(realRoot)
	if err != nil || !info.IsDir() {
		return nil, fmt.Errorf("read-only workspace %q is not a directory", abs)
	}
	hasGit := false
	if _, err := os.Stat(filepath.Join(realRoot, ".git")); err == nil {
		hasGit = true
	}
	return &ReadOnlyWorkspace{
		root:       abs,
		realRoot:   realRoot,
		pinnedSHA:  strings.TrimSpace(pinnedSHA),
		hasGitRepo: hasGit,
	}, nil
}

// PinnedCommit returns the pinned commit SHA associated with this workspace.
func (w *ReadOnlyWorkspace) PinnedCommit() string {
	if w == nil {
		return ""
	}
	return w.pinnedSHA
}

// Dir returns the canonicalized confined root directory of the read-only
// workspace, or "" when no repository is attached.
func (w *ReadOnlyWorkspace) Dir() string {
	if w == nil {
		return ""
	}
	return w.realRoot
}

// HasRepository reports whether a confined repository tree is attached.
func (w *ReadOnlyWorkspace) HasRepository() bool {
	return w != nil && w.realRoot != ""
}

// HasGitRepo reports whether the confined workspace contains a Git checkout.
func (w *ReadOnlyWorkspace) HasGitRepo() bool {
	return w != nil && w.hasGitRepo
}

// resolveConfined resolves relPath strictly inside w.realRoot, rejecting
// absolute paths, "..", escaping symlinks, and .git internals (config, hooks,
// credentials), and returns the canonical path relative to w.realRoot.
func (w *ReadOnlyWorkspace) resolveConfined(relPath string) (string, error) {
	if w == nil || w.realRoot == "" {
		return "", errors.New("no repository attached to this read-only turn")
	}
	cleaned := strings.TrimSpace(relPath)
	if cleaned == "" {
		return "", errors.New("path is empty")
	}
	if filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "\\") {
		return "", fmt.Errorf("path %q must be relative to workspace root", relPath)
	}
	if strings.ContainsRune(cleaned, 0) {
		return "", errors.New("path contains NUL byte")
	}
	joined := filepath.Join(w.realRoot, cleaned)
	relCheck, err := filepath.Rel(w.realRoot, joined)
	if err != nil || relCheck == ".." || strings.HasPrefix(relCheck, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q escapes read-only workspace", relPath)
	}
	if isForbiddenGitInternal(relCheck) {
		return "", fmt.Errorf("access to %q is forbidden in read-only workspace", relPath)
	}
	realTarget, err := filepath.EvalSymlinks(joined)
	if err != nil {
		return "", err
	}
	relReal, err := filepath.Rel(w.realRoot, realTarget)
	if err != nil || relReal == ".." || strings.HasPrefix(relReal, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("symlink %q escapes read-only workspace", relPath)
	}
	if isForbiddenGitInternal(relReal) {
		return "", fmt.Errorf("symlink %q targets forbidden git metadata", relPath)
	}
	return relReal, nil
}

func isForbiddenGitInternal(rel string) bool {
	norm := filepath.ToSlash(filepath.Clean(rel))
	return norm == ".git" || strings.HasPrefix(norm, ".git/") || strings.Contains(norm, "/.git/") || strings.HasSuffix(norm, "/.git")
}

// ReadFile implements the allowlisted read_file tool with strict kernel-enforced
// root confinement (`os.OpenRoot`) and byte bounding.
func (w *ReadOnlyWorkspace) ReadFile(relPath string, maxBytes int) (string, error) {
	if maxBytes <= 0 || maxBytes > 256<<10 {
		maxBytes = 64 << 10
	}
	relTarget, err := w.resolveConfined(relPath)
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(w.realRoot)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(relTarget)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("%q is a directory", relPath)
	}
	data, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return "", err
	}
	if len(data) > maxBytes {
		return RedactSecrets(string(data[:maxBytes])) + "\n... [truncated]", nil
	}
	return RedactSecrets(string(data)), nil
}

// Glob implements the allowlisted glob tool, skipping .git internals and
// refusing escaping symlinks.
func (w *ReadOnlyWorkspace) Glob(pattern string, limit int) ([]string, error) {
	if w == nil || w.realRoot == "" {
		return nil, errors.New("no repository attached to this read-only turn")
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	var matches []string
	err := filepath.WalkDir(w.realRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		rel, err := filepath.Rel(w.realRoot, path)
		if err != nil || rel == "." {
			return nil
		}
		if isForbiddenGitInternal(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		// Never follow escaping symlinks.
		if d.Type()&os.ModeSymlink != 0 {
			if _, err := w.resolveConfined(rel); err != nil {
				return nil
			}
		}
		slash := filepath.ToSlash(rel)
		ok, err := filepath.Match(pattern, slash)
		if err != nil {
			return err
		}
		if !ok {
			ok, _ = filepath.Match(pattern, filepath.Base(slash))
		}
		if ok {
			matches = append(matches, slash)
			if len(matches) >= limit {
				return fs.SkipAll
			}
		}
		return nil
	})
	return matches, err
}

// Grep implements the allowlisted grep tool across confined regular files.
func (w *ReadOnlyWorkspace) Grep(pattern string, limit int) ([]string, error) {
	if w == nil || w.realRoot == "" {
		return nil, errors.New("no repository attached to this read-only turn")
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid grep pattern: %w", err)
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	var results []string
	err = filepath.WalkDir(w.realRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		rel, err := filepath.Rel(w.realRoot, path)
		if err != nil || rel == "." {
			return nil
		}
		if isForbiddenGitInternal(rel) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil || len(data) > 512<<10 || bytes.IndexByte(data, 0) >= 0 {
			return nil
		}
		lines := strings.Split(string(data), "\n")
		for idx, line := range lines {
			if re.MatchString(line) {
				results = append(results, fmt.Sprintf("%s:%d:%s", filepath.ToSlash(rel), idx+1, RedactSecrets(line)))
				if len(results) >= limit {
					return fs.SkipAll
				}
			}
		}
		return nil
	})
	return results, err
}

// GitLog implements the allowlisted git_log tool against the pinned commit
// with Git hooks, config overrides, and ambient credentials stripped.
func (w *ReadOnlyWorkspace) GitLog(ctx context.Context, limit int) (string, error) {
	if w == nil || !w.hasGitRepo {
		return "", errors.New("no git repository attached to this read-only turn")
	}
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	rev := w.pinnedSHA
	if rev == "" {
		rev = "HEAD"
	}
	commitSHA, err := w.resolveGitCommitSHA(ctx, rev)
	if err != nil {
		return "", fmt.Errorf("invalid pinned git revision %q: %w", rev, err)
	}
	// Always pass a hardcoded maximum count to git argv and slice in Go so no
	// request-derived value ever enters exec arguments.
	out, err := w.runSafeReadOnlyGit(ctx, "", "log", "-n50", "--oneline", "--no-decorate", commitSHA, "--")
	if err != nil {
		return "", err
	}
	trimmed := strings.TrimRight(out, "\n")
	if trimmed == "" {
		return "", nil
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= limit {
		return out, nil
	}
	return strings.Join(lines[:limit], "\n") + "\n", nil
}

// GitDiff implements the allowlisted git_diff tool between two pinned commits
// with external diff helpers, hooks, and credentials disabled. When pinnedSHA
// is set, both baseRev and targetRev are strictly confined to commits reachable
// from pinnedSHA so concurrent writer advances can never leak into a read-only
// turn.
func (w *ReadOnlyWorkspace) GitDiff(ctx context.Context, baseRev, targetRev string) (string, error) {
	if w == nil || !w.hasGitRepo {
		return "", errors.New("no git repository attached to this read-only turn")
	}
	base := strings.TrimSpace(baseRev)
	target := strings.TrimSpace(targetRev)
	if target == "" || (w.pinnedSHA != "" && strings.EqualFold(target, "HEAD")) {
		target = w.pinnedSHA
	}
	if target == "" {
		target = "HEAD"
	}
	targetSHA, err := w.resolveGitCommitSHA(ctx, target)
	if err != nil {
		return "", fmt.Errorf("invalid target git revision %q: %w", target, err)
	}
	var baseSHA string
	if base != "" {
		baseSHA, err = w.resolveGitCommitSHA(ctx, base)
		if err != nil {
			return "", fmt.Errorf("invalid base git revision %q: %w", base, err)
		}
	}
	if w.pinnedSHA != "" {
		pinnedSHA, err := w.resolveGitCommitSHA(ctx, w.pinnedSHA)
		if err != nil {
			return "", fmt.Errorf("invalid pinned git revision %q: %w", w.pinnedSHA, err)
		}
		if targetSHA != pinnedSHA {
			if err := w.assertReachableFromPinned(ctx, targetSHA, pinnedSHA); err != nil {
				return "", err
			}
		}
		if baseSHA != "" && baseSHA != pinnedSHA {
			if err := w.assertReachableFromPinned(ctx, baseSHA, pinnedSHA); err != nil {
				return "", err
			}
		}
	}
	if baseSHA == "" {
		if parentSHA, err := w.resolveGitCommitSHA(ctx, targetSHA+"~1"); err == nil {
			baseSHA = parentSHA
		} else {
			baseSHA = gitEmptyTreeHash
		}
	}
	return w.runSafeReadOnlyGit(ctx, "", "diff", "--no-ext-diff", "--no-textconv", baseSHA, targetSHA, "--")
}

func (w *ReadOnlyWorkspace) assertReachableFromPinned(ctx context.Context, revSHA, pinnedSHA string) error {
	if _, err := w.runSafeReadOnlyGit(ctx, "", "merge-base", "--is-ancestor", revSHA, pinnedSHA); err != nil {
		return fmt.Errorf("git revision %q is outside pinned commit %q", revSHA, pinnedSHA)
	}
	return nil
}

// resolveGitCommitSHA resolves a validated Git revision expression strictly via
// stdin to `git cat-file --batch-check` (so zero untrusted bytes ever enter git
// argv), confirms the resolved object is a commit, and returns its canonical
// lowercase hex SHA.
func (w *ReadOnlyWorkspace) resolveGitCommitSHA(ctx context.Context, rev string) (string, error) {
	if !validReadOnlyGitRev(rev) {
		return "", fmt.Errorf("invalid git revision %q", rev)
	}
	out, err := w.runSafeReadOnlyGit(ctx, rev+"^{commit}\n", "cat-file", "--batch-check=%(objectname) %(objecttype)")
	if err != nil {
		return "", err
	}
	fields := strings.Fields(strings.TrimSpace(out))
	if len(fields) != 2 || fields[1] != "commit" {
		return "", fmt.Errorf("revision %q is not a valid commit", rev)
	}
	rawBytes, err := hex.DecodeString(fields[0])
	if err != nil || (len(rawBytes) != 20 && len(rawBytes) != 32) {
		return "", fmt.Errorf("resolved object %q is not a valid commit SHA", fields[0])
	}
	return hex.EncodeToString(rawBytes), nil
}

// validReadOnlyGitRev validates a single commit/rev expression (e.g. SHA,
// HEAD, rev~1, rev^1) while rejecting option injection, ranges, reflogs, and
// control/whitespace characters.
func validReadOnlyGitRev(value string) bool {
	if value == "" || len(value) > 256 {
		return false
	}
	if strings.HasPrefix(value, "-") || strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") {
		return false
	}
	if strings.Contains(value, "..") || strings.Contains(value, "@{") || strings.ContainsAny(value, " \t\r\n\x00*?[]\\:=") {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] <= 0x20 || value[i] == 0x7f {
			return false
		}
	}
	return true
}

func (w *ReadOnlyWorkspace) runSafeReadOnlyGit(ctx context.Context, stdin string, gitArgs ...string) (string, error) {
	args := append([]string{
		"-C", w.realRoot,
		"-c", "core.hooksPath=/dev/null",
		"-c", "core.fsmonitor=false",
		"-c", "core.sshCommand=/bin/false",
		"-c", "credential.helper=",
		"-c", "protocol.ext.allow=never",
	}, gitArgs...)
	cmd := exec.CommandContext(ctx, "git", args...)
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	// Scrub ambient credentials and git config env vars so hooks/credentials
	// from the host environment can never leak into read-only git commands.
	cmd.Env = []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
		"GIT_TERMINAL_PROMPT=0",
		"HOME=/nonexistent",
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("read-only git %s failed: %s", gitArgs[0], RedactSecrets(strings.TrimSpace(string(out))))
	}
	return RedactSecrets(string(out)), nil
}
