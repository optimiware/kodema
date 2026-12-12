package harness

import (
	"bytes"
	"context"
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
)

// DriverReadOnlyPolicy returns the enforced read-only execution boundary for
// each supported harness driver.
func DriverReadOnlyPolicy(driverName string) ReadOnlyToolPolicy {
	switch strings.ToLower(strings.TrimSpace(driverName)) {
	case "opencode", "claude", "codex", "pi":
		return ReadOnlyPolicyConfinedTools
	default:
		return ReadOnlyPolicyTextOnly
	}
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

// HasRepository reports whether a confined repository tree is attached.
func (w *ReadOnlyWorkspace) HasRepository() bool {
	return w != nil && w.realRoot != ""
}

// resolveConfined resolves relPath strictly inside w.realRoot, rejecting
// absolute paths, "..", escaping symlinks, and .git internals (config, hooks,
// credentials).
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
	return realTarget, nil
}

func isForbiddenGitInternal(rel string) bool {
	norm := filepath.ToSlash(filepath.Clean(rel))
	return norm == ".git" || strings.HasPrefix(norm, ".git/") || strings.Contains(norm, "/.git/")
}

// ReadFile implements the allowlisted read_file tool with strict confinement
// and byte bounding.
func (w *ReadOnlyWorkspace) ReadFile(relPath string, maxBytes int) (string, error) {
	if maxBytes <= 0 || maxBytes > 256<<10 {
		maxBytes = 64 << 10
	}
	target, err := w.resolveConfined(relPath)
	if err != nil {
		return "", err
	}
	f, err := os.Open(target)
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
	return w.runSafeReadOnlyGit(ctx, "log", fmt.Sprintf("-n%d", limit), "--oneline", "--no-decorate", rev)
}

// GitDiff implements the allowlisted git_diff tool between two pinned commits
// with external diff helpers, hooks, and credentials disabled.
func (w *ReadOnlyWorkspace) GitDiff(ctx context.Context, baseRev, targetRev string) (string, error) {
	if w == nil || !w.hasGitRepo {
		return "", errors.New("no git repository attached to this read-only turn")
	}
	base := strings.TrimSpace(baseRev)
	target := strings.TrimSpace(targetRev)
	if target == "" {
		target = w.pinnedSHA
	}
	if target == "" {
		target = "HEAD"
	}
	args := []string{"diff", "--no-ext-diff", "--no-textconv"}
	if base != "" {
		args = append(args, base+".."+target)
	} else {
		args = append(args, target+"~1.."+target)
	}
	return w.runSafeReadOnlyGit(ctx, args...)
}

func (w *ReadOnlyWorkspace) runSafeReadOnlyGit(ctx context.Context, gitArgs ...string) (string, error) {
	args := append([]string{
		"-C", w.realRoot,
		"-c", "core.hooksPath=/dev/null",
		"-c", "credential.helper=",
		"-c", "protocol.ext.allow=never",
	}, gitArgs...)
	cmd := exec.CommandContext(ctx, "git", args...)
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
