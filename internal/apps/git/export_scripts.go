package git

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// ExportScriptsHTTPPath is the authenticated HTTP endpoint on `kodema git serve`
	// that authorizes and resolves or exports Git-backed script bundles without
	// creating a working-tree checkout.
	ExportScriptsHTTPPath = "/_kodema/repositories/export-scripts"

	// MaxExportScriptFiles bounds the number of files exported from one script
	// mount.
	MaxExportScriptFiles = 64
	// MaxExportScriptTotalBytes bounds the total unpacked bytes exported from
	// one script mount (512 KiB).
	MaxExportScriptTotalBytes int64 = 512 << 10

	defaultScriptRef    = "refs/heads/main"
	maxScriptPathLength = 256
	maxScriptRefLength  = 256
)

// ExportScriptsHTTPRequest is the JSON payload accepted by
// POST /_kodema/repositories/export-scripts.
type ExportScriptsHTTPRequest struct {
	TenantID    string    `json:"tenant_id,omitempty"`
	Repository  string    `json:"repository"`
	Ref         string    `json:"ref,omitempty"`
	Commit      string    `json:"commit,omitempty"`
	Path        string    `json:"path,omitempty"`
	ResolveOnly bool      `json:"resolve_only,omitempty"`
	Actor       *Identity `json:"actor,omitempty"`
}

// ExportedScriptFile is one regular file discovered under a script mount.
// DataBase64 is omitted when ResolveOnly is true.
type ExportedScriptFile struct {
	Path       string `json:"path"`
	Size       int64  `json:"size"`
	Executable bool   `json:"executable"`
	DataBase64 string `json:"data_base64,omitempty"`
}

// ExportScriptsHTTPResponse is the JSON response returned by
// POST /_kodema/repositories/export-scripts.
type ExportScriptsHTTPResponse struct {
	Repository   string               `json:"repository"`
	Commit       string               `json:"commit"`
	ResolvedPath string               `json:"resolved_path,omitempty"`
	Files        []ExportedScriptFile `json:"files"`
}

// ScriptExportFunc authorizes and resolves or exports one Git-backed script
// mount on behalf of an authenticated control-plane request.
type ScriptExportFunc func(ctx context.Context, request ExportScriptsHTTPRequest) (ExportScriptsHTTPResponse, error)

type scriptTreeEntry struct {
	mode       string
	objectType string
	oid        string
	size       int64
	path       string
	executable bool
}

// ExportScripts authorizes read access against the tenant's committed
// admin/conf/git.conf, resolves ref -> commit (or verifies an explicit pinned
// commit), discovers the script tree, enforces all safety and size bounds
// before reading blobs, and optionally exports base64-encoded file bodies.
// It uses bare-repository git plumbing only and never creates a working tree.
func (service *Service) ExportScripts(ctx context.Context, req ExportScriptsHTTPRequest) (ExportScriptsHTTPResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExportScriptsHTTPResponse{}, err
	}

	if tenant := strings.TrimSpace(req.TenantID); tenant != "" {
		parsed, err := id.ParseTenantID(tenant)
		if err != nil {
			return ExportScriptsHTTPResponse{}, fault.Wrap(fault.InvalidInput, "tenant_id is invalid", err)
		}
		if parsed != service.tenant {
			return ExportScriptsHTTPResponse{}, fault.New(fault.Forbidden, "cross-tenant script export is forbidden")
		}
	}

	repo := strings.TrimSuffix(strings.TrimSpace(req.Repository), ".git")
	if repo == "admin" || strings.HasPrefix(repo, "admin/") {
		return ExportScriptsHTTPResponse{}, fault.New(fault.Forbidden, "admin repository cannot be exported as scripts")
	}
	if !api.ValidRepositoryName(repo) {
		return ExportScriptsHTTPResponse{}, fault.New(fault.InvalidInput, "repository name is invalid")
	}

	commit := strings.TrimSpace(req.Commit)
	ref := strings.TrimSpace(req.Ref)
	if commit != "" {
		if !isLowerHexCommit(commit) {
			return ExportScriptsHTTPResponse{}, fault.New(fault.InvalidInput, "commit must be a lowercase 40-hex SHA")
		}
	} else {
		if ref == "" {
			ref = defaultScriptRef
		}
		if err := validateExportRef(ref); err != nil {
			return ExportScriptsHTTPResponse{}, err
		}
	}

	scriptPath := strings.TrimSpace(req.Path)
	if scriptPath != "" {
		if err := validateExportRelPath(scriptPath, false); err != nil {
			return ExportScriptsHTTPResponse{}, err
		}
	}

	// Enforce tenant read policy from committed admin/conf/git.conf.
	if req.Actor != nil {
		if err := req.Actor.Validate(); err != nil {
			return ExportScriptsHTTPResponse{}, fault.Wrap(fault.InvalidInput, "actor identity is invalid", err)
		}
		decision, err := service.AuthorizeRead(ctx, repo, *req.Actor)
		if err != nil {
			return ExportScriptsHTTPResponse{}, classifyExportPolicyError(repo, err)
		}
		if decision != DecisionAllow {
			return ExportScriptsHTTPResponse{}, fault.New(fault.Forbidden,
				fmt.Sprintf("caller does not have read permission on script repository %q", repo))
		}
	} else {
		if req.ResolveOnly || commit == "" {
			return ExportScriptsHTTPResponse{}, fault.New(fault.Forbidden,
				"actor identity is required to resolve script repositories")
		}
		if _, err := service.currentPolicy(ctx, repo); err != nil {
			return ExportScriptsHTTPResponse{}, classifyExportPolicyError(repo, err)
		}
	}

	repoPath, err := service.repositoryPath(repo)
	if err != nil {
		return ExportScriptsHTTPResponse{}, fault.Wrap(fault.InvalidInput, "repository path is invalid", err)
	}
	info, statErr := os.Stat(repoPath)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return ExportScriptsHTTPResponse{}, fault.New(fault.NotFound,
				fmt.Sprintf("script repository %q does not exist", repo))
		}
		return ExportScriptsHTTPResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"script repository storage is unavailable", statErr)
	}
	if !info.IsDir() {
		return ExportScriptsHTTPResponse{}, fault.New(fault.NotFound,
			fmt.Sprintf("script repository %q is not a repository directory", repo))
	}

	// Resolve ref -> exact 40-hex commit or verify explicit pinned commit.
	targetSpec := ref
	if commit != "" {
		targetSpec = commit
	}
	resolvedCommit, err := service.resolveScriptCommit(ctx, repoPath, targetSpec)
	if err != nil {
		return ExportScriptsHTTPResponse{}, err
	}
	if commit != "" && resolvedCommit != commit {
		return ExportScriptsHTTPResponse{}, fault.New(fault.NotFound,
			fmt.Sprintf("commit %q was not found in repository %q", commit, repo))
	}

	// Discover or validate script tree and collect bounded file entries before
	// reading any blob bodies.
	resolvedPath, entries, err := service.discoverScriptEntries(ctx, repoPath, resolvedCommit, scriptPath)
	if err != nil {
		return ExportScriptsHTTPResponse{}, err
	}

	files := make([]ExportedScriptFile, 0, len(entries))
	var totalRead int64
	for _, entry := range entries {
		exported := ExportedScriptFile{
			Path:       entry.path,
			Size:       entry.size,
			Executable: entry.executable,
		}
		if !req.ResolveOnly {
			data, err := service.readScriptBlob(ctx, repoPath, entry.oid, entry.size)
			if err != nil {
				return ExportScriptsHTTPResponse{}, err
			}
			totalRead += int64(len(data))
			if totalRead > MaxExportScriptTotalBytes {
				return ExportScriptsHTTPResponse{}, fault.New(fault.InvalidInput,
					fmt.Sprintf("script bundle exceeds maximum total size of %d bytes", MaxExportScriptTotalBytes))
			}
			exported.DataBase64 = base64.StdEncoding.EncodeToString(data)
		}
		files = append(files, exported)
	}

	return ExportScriptsHTTPResponse{
		Repository:   repo,
		Commit:       resolvedCommit,
		ResolvedPath: resolvedPath,
		Files:        files,
	}, nil
}

func classifyExportPolicyError(repo string, err error) error {
	if errors.Is(err, ErrRepositoryUnknown) {
		return fault.New(fault.NotFound, fmt.Sprintf("script repository %q is not registered", repo))
	}
	if errors.Is(err, ErrInvalidRepository) {
		return fault.New(fault.InvalidInput, fmt.Sprintf("script repository %q is invalid", repo))
	}
	if class, ok := fault.ClassOf(err); ok {
		return errWithClass(class, err)
	}
	return fault.Wrap(fault.DependencyUnavailable, "script repository policy is unavailable", err)
}

func errWithClass(class fault.Class, err error) error {
	msg, ok := fault.MessageOf(err)
	if !ok || msg == "" {
		msg = string(class)
	}
	return fault.Wrap(class, msg, err)
}

func (service *Service) resolveScriptCommit(ctx context.Context, repoPath, spec string) (string, error) {
	target := spec
	explicitCommit := !strings.HasPrefix(spec, "refs/")
	if !explicitCommit {
		// Exact full-ref lookup with no DWIM fallback so a branch named
		// refs/heads/refs/tags/v1.0 can never hijack a missing refs/tags/v1.0.
		refResult, err := service.executor.Run(ctx, Command{
			Name: "git",
			Args: []string{"-C", repoPath, "show-ref", "--verify", "--hash", "--", spec},
		})
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return "", ctxErr
			}
			return "", fault.Wrap(fault.DependencyUnavailable, "git show-ref failed", err)
		}
		if refResult.ExitCode != 0 {
			return "", fault.New(fault.NotFound, fmt.Sprintf("script ref %q was not found", spec))
		}
		oid := strings.TrimSpace(string(refResult.Stdout))
		if !isLowerHexCommit(oid) {
			return "", fault.New(fault.DependencyUnavailable, "git show-ref returned an invalid object hash")
		}
		target = oid
	}

	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "rev-parse", "--verify", "--quiet", "--end-of-options", target + "^{commit}"},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", fault.Wrap(fault.DependencyUnavailable, "git rev-parse failed", err)
	}
	if result.ExitCode != 0 {
		return "", fault.New(fault.NotFound, fmt.Sprintf("script ref %q was not found", spec))
	}
	commit := strings.TrimSpace(string(result.Stdout))
	if !isLowerHexCommit(commit) {
		return "", fault.New(fault.DependencyUnavailable, "git rev-parse returned an invalid commit hash")
	}
	if explicitCommit && commit != spec {
		return "", fault.New(fault.NotFound, fmt.Sprintf("script commit %q is not a commit object", spec))
	}
	return commit, nil
}

func (service *Service) discoverScriptEntries(ctx context.Context, repoPath, commit, explicitPath string) (string, []scriptTreeEntry, error) {
	if explicitPath != "" {
		if err := service.requireScriptTree(ctx, repoPath, commit, explicitPath); err != nil {
			return "", nil, err
		}
		entries, err := service.listScriptTree(ctx, repoPath, commit+":"+explicitPath)
		if err != nil {
			return "", nil, err
		}
		return explicitPath, entries, nil
	}

	// Default discovery order: bin/ -> scripts/ -> .kodema/bin/ -> executable regular root files.
	for _, candidate := range []string{"bin", "scripts", ".kodema/bin"} {
		entry, found, err := service.lookupTreeEntry(ctx, repoPath, commit, candidate)
		if err != nil {
			return "", nil, err
		}
		if !found {
			continue
		}
		if entry.mode == "120000" {
			return "", nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script directory %q must not be a symlink", candidate))
		}
		if entry.mode == "160000" || entry.objectType == "commit" {
			return "", nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script directory %q must not be a gitlink", candidate))
		}
		if entry.mode == "040000" && entry.objectType == "tree" {
			entries, err := service.listScriptTree(ctx, repoPath, commit+":"+candidate)
			if err != nil {
				return "", nil, err
			}
			return candidate, entries, nil
		}
	}

	// Fallback: executable regular root files (ignoring dotfiles).
	entries, err := service.listRootExecutableScripts(ctx, repoPath, commit)
	if err != nil {
		return "", nil, err
	}
	return "", entries, nil
}

func (service *Service) requireScriptTree(ctx context.Context, repoPath, commit, relPath string) error {
	entry, found, err := service.lookupTreeEntry(ctx, repoPath, commit, relPath)
	if err != nil {
		return err
	}
	if !found {
		return fault.New(fault.NotFound, fmt.Sprintf("script path %q was not found", relPath))
	}
	if entry.mode == "120000" {
		return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q must not be a symlink", relPath))
	}
	if entry.mode == "160000" || entry.objectType == "commit" {
		return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q must not be a gitlink", relPath))
	}
	if entry.mode != "040000" || entry.objectType != "tree" {
		return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q must be a directory", relPath))
	}
	return nil
}

func (service *Service) lookupTreeEntry(ctx context.Context, repoPath, commit, relPath string) (scriptTreeEntry, bool, error) {
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "ls-tree", "-z", commit, "--", relPath},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return scriptTreeEntry{}, false, ctxErr
		}
		return scriptTreeEntry{}, false, fault.Wrap(fault.DependencyUnavailable, "git ls-tree failed", err)
	}
	if result.ExitCode != 0 {
		return scriptTreeEntry{}, false, fault.New(fault.NotFound, fmt.Sprintf("script path %q was not found", relPath))
	}
	raw := bytes.TrimSuffix(result.Stdout, []byte{0})
	if len(raw) == 0 {
		return scriptTreeEntry{}, false, nil
	}
	records := bytes.Split(raw, []byte{0})
	for _, rec := range records {
		parsed, err := parseLSTreeRecord(rec, false)
		if err != nil {
			return scriptTreeEntry{}, false, err
		}
		if parsed.path == relPath {
			return parsed, true, nil
		}
	}
	return scriptTreeEntry{}, false, nil
}

func (service *Service) listScriptTree(ctx context.Context, repoPath, treeish string) ([]scriptTreeEntry, error) {
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "ls-tree", "-r", "-l", "-z", treeish},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		// Exceeding executor max output bytes means the tree is far larger than
		// the bounded script mount limits.
		if strings.Contains(err.Error(), "exceeds the configured bound") {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script tree exceeds maximum allowed file count (%d) or size (%d bytes)",
					MaxExportScriptFiles, MaxExportScriptTotalBytes))
		}
		return nil, fault.Wrap(fault.DependencyUnavailable, "git ls-tree failed", err)
	}
	if result.ExitCode != 0 {
		return nil, fault.New(fault.NotFound, "script tree was not found")
	}
	raw := bytes.TrimSuffix(result.Stdout, []byte{0})
	if len(raw) == 0 {
		return nil, fault.New(fault.NotFound, "script directory contains no files")
	}
	records := bytes.Split(raw, []byte{0})
	entries := make([]scriptTreeEntry, 0, min(len(records), MaxExportScriptFiles))
	var totalBytes int64
	seen := make(map[string]bool, min(len(records), MaxExportScriptFiles))
	for _, rec := range records {
		if len(rec) == 0 {
			continue
		}
		entry, err := parseLSTreeRecord(rec, true)
		if err != nil {
			return nil, err
		}
		if entry.mode == "120000" {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script file %q is a symlink; symlinks are not allowed", entry.path))
		}
		if entry.mode == "160000" || entry.objectType == "commit" {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script file %q is a gitlink; submodules are not allowed", entry.path))
		}
		if entry.objectType != "blob" || (entry.mode != "100644" && entry.mode != "100755") {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script file %q has unsupported git mode %s", entry.path, entry.mode))
		}
		if err := validateExportRelPath(entry.path, true); err != nil {
			return nil, err
		}
		if seen[entry.path] {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("duplicate script file path %q", entry.path))
		}
		seen[entry.path] = true
		if len(entries)+1 > MaxExportScriptFiles {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script bundle exceeds maximum of %d files", MaxExportScriptFiles))
		}
		if entry.size < 0 || totalBytes+entry.size > MaxExportScriptTotalBytes {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script bundle exceeds maximum total size of %d bytes", MaxExportScriptTotalBytes))
		}
		totalBytes += entry.size
		entry.executable = entry.mode == "100755"
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return nil, fault.New(fault.NotFound, "script directory contains no files")
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].path < entries[j].path })
	return entries, nil
}

func (service *Service) listRootExecutableScripts(ctx context.Context, repoPath, commit string) ([]scriptTreeEntry, error) {
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "ls-tree", "-l", "-z", commit},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if strings.Contains(err.Error(), "exceeds the configured bound") {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script tree exceeds maximum allowed file count (%d) or size (%d bytes)",
					MaxExportScriptFiles, MaxExportScriptTotalBytes))
		}
		return nil, fault.Wrap(fault.DependencyUnavailable, "git ls-tree failed", err)
	}
	if result.ExitCode != 0 {
		return nil, fault.New(fault.NotFound, "script repository root tree was not found")
	}
	raw := bytes.TrimSuffix(result.Stdout, []byte{0})
	if len(raw) == 0 {
		return nil, fault.New(fault.NotFound, "no scripts found in repository")
	}
	records := bytes.Split(raw, []byte{0})
	entries := make([]scriptTreeEntry, 0)
	seen := make(map[string]bool)
	var totalBytes int64
	for _, rec := range records {
		if len(rec) == 0 {
			continue
		}
		entry, err := parseLSTreeRecord(rec, true)
		if err != nil {
			return nil, err
		}
		if strings.HasPrefix(entry.path, ".") {
			continue
		}
		if entry.mode != "100755" || entry.objectType != "blob" {
			continue
		}
		if err := validateExportRelPath(entry.path, true); err != nil {
			return nil, err
		}
		if seen[entry.path] {
			return nil, fault.New(fault.InvalidInput, fmt.Sprintf("duplicate script file %q", entry.path))
		}
		seen[entry.path] = true
		if len(entries)+1 > MaxExportScriptFiles {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script bundle exceeds maximum of %d files", MaxExportScriptFiles))
		}
		if entry.size < 0 || totalBytes+entry.size > MaxExportScriptTotalBytes {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script bundle exceeds maximum total size of %d bytes", MaxExportScriptTotalBytes))
		}
		totalBytes += entry.size
		entry.executable = true
		entries = append(entries, entry)
	}
	if len(entries) == 0 {
		return nil, fault.New(fault.NotFound,
			"no scripts found in repository (expected bin/, scripts/, .kodema/bin/, or executable root files)")
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].path < entries[j].path })
	return entries, nil
}

func (service *Service) readScriptBlob(ctx context.Context, repoPath, oid string, expectedSize int64) ([]byte, error) {
	if !isLowerHexCommit(oid) {
		return nil, fault.New(fault.InternalFailure, "invalid git blob object id")
	}
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "cat-file", "blob", oid},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fault.Wrap(fault.DependencyUnavailable, "git cat-file failed", err)
	}
	if result.ExitCode != 0 {
		return nil, fault.New(fault.DependencyUnavailable, "git blob object could not be read")
	}
	if int64(len(result.Stdout)) != expectedSize {
		return nil, fault.New(fault.DependencyUnavailable, "git blob size mismatch")
	}
	return result.Stdout, nil
}

// parseLSTreeRecord parses one NUL-delimited `git ls-tree [-l] -z` record:
//
//	without -l: "<mode> <type> <oid>\t<path>"
//	with    -l: "<mode> <type> <oid> <size>\t<path>"
func parseLSTreeRecord(record []byte, withLongSize bool) (scriptTreeEntry, error) {
	meta, pathBytes, ok := bytes.Cut(record, []byte{'\t'})
	if !ok {
		return scriptTreeEntry{}, fault.New(fault.DependencyUnavailable, "malformed git ls-tree output")
	}
	fields := strings.Fields(string(meta))
	if withLongSize {
		if len(fields) != 4 {
			return scriptTreeEntry{}, fault.New(fault.DependencyUnavailable, "malformed git ls-tree -l output")
		}
		var size int64
		if fields[3] != "-" {
			parsed, err := strconv.ParseInt(fields[3], 10, 64)
			if err != nil || parsed < 0 {
				return scriptTreeEntry{}, fault.New(fault.DependencyUnavailable, "invalid blob size in git ls-tree output")
			}
			size = parsed
		}
		return scriptTreeEntry{
			mode:       fields[0],
			objectType: fields[1],
			oid:        fields[2],
			size:       size,
			path:       string(pathBytes),
		}, nil
	}
	if len(fields) != 3 {
		return scriptTreeEntry{}, fault.New(fault.DependencyUnavailable, "malformed git ls-tree output")
	}
	return scriptTreeEntry{
		mode:       fields[0],
		objectType: fields[1],
		oid:        fields[2],
		path:       string(pathBytes),
	}, nil
}

func isLowerHexCommit(value string) bool {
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

func validateExportRef(ref string) error {
	if len(ref) == 0 || len(ref) > maxScriptRefLength {
		return fault.New(fault.InvalidInput, "script ref is invalid")
	}
	if isLowerHexCommit(ref) {
		return nil
	}
	var suffix string
	switch {
	case strings.HasPrefix(ref, "refs/heads/"):
		suffix = strings.TrimPrefix(ref, "refs/heads/")
	case strings.HasPrefix(ref, "refs/tags/"):
		suffix = strings.TrimPrefix(ref, "refs/tags/")
	default:
		return fault.New(fault.InvalidInput, "script ref must be refs/heads/..., refs/tags/..., or a 40-hex commit SHA")
	}
	if suffix == "" || strings.HasPrefix(suffix, "/") || strings.HasSuffix(suffix, "/") ||
		strings.HasPrefix(suffix, "-") || strings.HasSuffix(suffix, ".") || strings.HasSuffix(suffix, ".lock") ||
		strings.Contains(suffix, "..") || strings.Contains(suffix, "//") || strings.Contains(suffix, "@{") {
		return fault.New(fault.InvalidInput, "script ref is invalid")
	}
	for segment := range strings.SplitSeq(suffix, "/") {
		if segment == "" || segment == "." || segment == ".." ||
			strings.HasPrefix(segment, ".") || strings.HasSuffix(segment, ".lock") {
			return fault.New(fault.InvalidInput, "script ref is invalid")
		}
		for index := 0; index < len(segment); index++ {
			ch := segment[index]
			if ch <= 0x20 || ch == 0x7f {
				return fault.New(fault.InvalidInput, "script ref contains whitespace or control characters")
			}
			switch ch {
			case '~', '^', ':', '?', '*', '[', ']', '\\':
				return fault.New(fault.InvalidInput, "script ref contains forbidden characters")
			}
		}
	}
	return nil
}

func validateExportRelPath(rel string, forbidKodemaTop bool) error {
	if rel == "" || len(rel) > maxScriptPathLength {
		return fault.New(fault.InvalidInput, "script path is invalid")
	}
	if !utf8.ValidString(rel) {
		return fault.New(fault.InvalidInput, "script path must be valid UTF-8")
	}
	if strings.HasPrefix(rel, "/") || strings.HasSuffix(rel, "/") || strings.Contains(rel, "\\") {
		return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q is invalid", rel))
	}
	for index := 0; index < len(rel); index++ {
		if rel[index] < 0x20 || rel[index] == 0x7f {
			return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q contains a control character", rel))
		}
	}
	first := true
	for segment := range strings.SplitSeq(rel, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.HasPrefix(segment, "..") {
			return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q has an invalid segment", rel))
		}
		if strings.EqualFold(segment, ".git") {
			return fault.New(fault.InvalidInput, fmt.Sprintf("script path %q must not reference '.git'", rel))
		}
		if first && forbidKodemaTop && segment == "kodema" {
			return fault.New(fault.InvalidInput, "script file must not be named 'kodema'")
		}
		first = false
	}
	return nil
}
