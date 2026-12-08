package definition

import (
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/internal/id"
)

const (
	// MaxContainerScripts bounds the number of Git-backed script mounts one
	// container action may declare (after merging pipeline-level and
	// action-level mounts).
	MaxContainerScripts = 4
	// MaxScriptFiles bounds the total number of materialized files across all
	// script mounts for one container action.
	MaxScriptFiles = 64
	// MaxScriptTotalBytes bounds the total unpacked bytes across all script
	// mounts for one container action (512 KiB).
	MaxScriptTotalBytes = 512 << 10
	// DefaultScriptRef is the canonical ref used when a script mount omits ref.
	DefaultScriptRef = "refs/heads/main"
	// MaxScriptRepositoryLength bounds a tenant-relative script repository name.
	MaxScriptRepositoryLength = 128
	// MaxScriptRefLength bounds one declared script ref or commit string.
	MaxScriptRefLength = 256
	// MaxScriptPathLength bounds one repository-relative script path or file path.
	MaxScriptPathLength = 256
)

// ScriptMount declares one immutable Git-backed script bundle mounted read-only
// at /kodema/scripts and appended to PATH after /kodema/bin. Admission pins
// Commit to an exact lowercase 40-hex commit SHA so retries and restarts always
// materialize the exact admitted tree.
type ScriptMount struct {
	Repository string `json:"repository"`
	Ref        string `json:"ref,omitempty"`
	Commit     string `json:"commit,omitempty"`
	Path       string `json:"path,omitempty"`
}

// IsHexCommit reports whether value is a canonical lowercase 40-hex SHA-1 commit.
func IsHexCommit(value string) bool {
	if len(value) != 40 {
		return false
	}
	for index := 0; index < len(value); index++ {
		ch := value[index]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

// ValidateScriptRepository checks that repo is a canonical tenant-relative
// repository name matching the Git companion grammar, without leading/trailing
// slashes, traversal, ".git" suffix, or the reserved "admin" namespace.
func ValidateScriptRepository(repo string) error {
	if repo == "" {
		return invalidInput("script repository name is empty")
	}
	if len(repo) > MaxScriptRepositoryLength {
		return invalidInput("script repository %q exceeds %d bytes", repo, MaxScriptRepositoryLength)
	}
	if strings.HasPrefix(repo, "/") || strings.HasSuffix(repo, "/") {
		return invalidInput("script repository %q must not have leading or trailing '/'", repo)
	}
	if strings.HasSuffix(repo, ".git") {
		return invalidInput("script repository %q must not include a '.git' suffix", repo)
	}
	if strings.ContainsAny(repo, "*?[]\\ ") || strings.Contains(repo, "..") {
		return invalidInput("script repository %q contains forbidden characters", repo)
	}
	if repo == "admin" || strings.HasPrefix(repo, "admin/") {
		return invalidInput("script repository %q is reserved and cannot be mounted", repo)
	}
	for segment := range strings.SplitSeq(repo, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return invalidInput("script repository %q has an empty or relative path segment", repo)
		}
		for index := 0; index < len(segment); index++ {
			ch := segment[index]
			switch {
			case ch >= 'a' && ch <= 'z':
			case ch >= '0' && ch <= '9':
			case ch == '-', ch == '_', ch == '.':
			default:
				return invalidInput("script repository %q contains invalid character %q", repo, ch)
			}
		}
	}
	return nil
}

// ValidateScriptRef checks that ref is either a canonical branch ref
// (refs/heads/...), a canonical tag ref (refs/tags/...), or a lowercase 40-hex
// commit SHA. An empty ref is accepted and defaults to DefaultScriptRef.
func ValidateScriptRef(ref string) error {
	if ref == "" {
		return nil
	}
	if len(ref) > MaxScriptRefLength {
		return invalidInput("script ref %q exceeds %d bytes", ref, MaxScriptRefLength)
	}
	if IsHexCommit(ref) {
		return nil
	}
	var suffix string
	switch {
	case strings.HasPrefix(ref, "refs/heads/"):
		suffix = strings.TrimPrefix(ref, "refs/heads/")
	case strings.HasPrefix(ref, "refs/tags/"):
		suffix = strings.TrimPrefix(ref, "refs/tags/")
	default:
		return invalidInput("script ref %q must be refs/heads/..., refs/tags/..., or a 40-hex commit SHA", ref)
	}
	if err := validateRefNameSuffix(ref, suffix); err != nil {
		return err
	}
	return nil
}

func validateRefNameSuffix(full, suffix string) error {
	if suffix == "" {
		return invalidInput("script ref %q has an empty ref name", full)
	}
	if strings.HasPrefix(suffix, "/") || strings.HasSuffix(suffix, "/") ||
		strings.HasPrefix(suffix, "-") || strings.HasSuffix(suffix, ".") ||
		strings.HasSuffix(suffix, ".lock") {
		return invalidInput("script ref %q is not a valid Git ref name", full)
	}
	if strings.Contains(suffix, "..") || strings.Contains(suffix, "//") || strings.Contains(suffix, "@{") {
		return invalidInput("script ref %q contains a forbidden Git ref sequence", full)
	}
	for segment := range strings.SplitSeq(suffix, "/") {
		if segment == "" || segment == "." || segment == ".." ||
			strings.HasPrefix(segment, ".") || strings.HasSuffix(segment, ".lock") {
			return invalidInput("script ref %q has an invalid ref segment %q", full, segment)
		}
		for index := 0; index < len(segment); index++ {
			ch := segment[index]
			if ch <= 0x20 || ch == 0x7f {
				return invalidInput("script ref %q contains whitespace or control characters", full)
			}
			switch ch {
			case '~', '^', ':', '?', '*', '[', ']', '\\':
				return invalidInput("script ref %q contains forbidden character %q", full, ch)
			}
		}
	}
	return nil
}

// ValidateScriptPath checks an optional repository-relative script directory
// path. An empty path selects automatic directory discovery.
func ValidateScriptPath(path string) error {
	if path == "" {
		return nil
	}
	return validateRelativeScriptPath("script path", path, false)
}

// ValidateScriptFilePath checks one materialized relative file path projected
// under /kodema/scripts/<path>. It rejects empty paths, traversal, control
// bytes, ".git" segments, kubelet-reserved ".." prefixes, and the reserved
// top-level name "kodema".
func ValidateScriptFilePath(path string) error {
	if path == "" {
		return invalidInput("script file path is empty")
	}
	return validateRelativeScriptPath("script file path", path, true)
}

func validateRelativeScriptPath(label, path string, forbidKodemaTop bool) error {
	if len(path) > MaxScriptPathLength {
		return invalidInput("%s %q exceeds %d bytes", label, path, MaxScriptPathLength)
	}
	if !utf8.ValidString(path) {
		return invalidInput("%s must be valid UTF-8", label)
	}
	if strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return invalidInput("%s %q must be a clean relative path without leading or trailing '/'", label, path)
	}
	if strings.Contains(path, "\\") {
		return invalidInput("%s %q must not contain backslashes", label, path)
	}
	for index := 0; index < len(path); index++ {
		if path[index] < 0x20 || path[index] == 0x7f {
			return invalidInput("%s %q contains a control character", label, path)
		}
	}
	first := true
	for segment := range strings.SplitSeq(path, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.HasPrefix(segment, "..") {
			return invalidInput("%s %q has an invalid path segment %q", label, path, segment)
		}
		if strings.EqualFold(segment, ".git") {
			return invalidInput("%s %q must not reference '.git'", label, path)
		}
		if first && forbidKodemaTop && segment == "kodema" {
			return invalidInput("%s %q must not use the reserved name 'kodema'", label, path)
		}
		first = false
	}
	return nil
}

// ValidateScriptMount checks one declared or pinned script mount.
func ValidateScriptMount(mount ScriptMount) error {
	if err := ValidateScriptRepository(mount.Repository); err != nil {
		return err
	}
	if err := ValidateScriptRef(mount.Ref); err != nil {
		return err
	}
	if mount.Commit != "" && !IsHexCommit(mount.Commit) {
		return invalidInput("script mount %q has invalid commit %q (must be a lowercase 40-hex SHA)", mount.Repository, mount.Commit)
	}
	if err := ValidateScriptPath(mount.Path); err != nil {
		return err
	}
	return nil
}

// EffectiveRef returns mount.Ref, or DefaultScriptRef when both Ref and Commit
// are empty.
func (mount ScriptMount) EffectiveRef() string {
	if mount.Ref != "" {
		return mount.Ref
	}
	if mount.Commit != "" {
		return mount.Commit
	}
	return DefaultScriptRef
}

// MergeScriptMounts merges pipeline-level and action-level script mounts in
// declaration order (pipeline first, then action) and deduplicates identical
// mounts without mutating either input slice.
func MergeScriptMounts(pipelineMounts, actionMounts []ScriptMount) []ScriptMount {
	if len(pipelineMounts) == 0 && len(actionMounts) == 0 {
		return nil
	}
	type mountKey struct {
		repository string
		ref        string
		commit     string
		path       string
	}
	seen := make(map[mountKey]bool, len(pipelineMounts)+len(actionMounts))
	merged := make([]ScriptMount, 0, len(pipelineMounts)+len(actionMounts))
	add := func(mount ScriptMount) {
		key := mountKey{
			repository: mount.Repository,
			ref:        mount.EffectiveRef(),
			commit:     mount.Commit,
			path:       mount.Path,
		}
		if seen[key] {
			return
		}
		seen[key] = true
		merged = append(merged, mount)
	}
	for _, mount := range pipelineMounts {
		add(mount)
	}
	for _, mount := range actionMounts {
		add(mount)
	}
	return merged
}

// ValidateScriptMounts validates one list of script mounts: bounded count
// (after deduplication at most MaxContainerScripts) and valid mount fields.
func ValidateScriptMounts(mounts []ScriptMount) error {
	if len(mounts) > MaxContainerScripts {
		return invalidInput("container declares %d script mounts; at most %d are allowed", len(mounts), MaxContainerScripts)
	}
	for _, mount := range mounts {
		if err := ValidateScriptMount(mount); err != nil {
			return err
		}
	}
	return nil
}

func validateContainerScripts(action id.ActionName, pipelineScripts, containerScripts []ScriptMount) error {
	if len(containerScripts) > 0 {
		if err := wrapActionInvalid(action, ValidateScriptMounts(containerScripts)); err != nil {
			return err
		}
	}
	merged := MergeScriptMounts(pipelineScripts, containerScripts)
	if len(merged) == 0 {
		return nil
	}
	return wrapActionInvalid(action, ValidateScriptMounts(merged))
}
