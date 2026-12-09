package git

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	// ExportTemplateHTTPPath is the authenticated HTTP endpoint on `kodema git serve`
	// that authorizes and reads a single compile-time pipeline template YAML file
	// from a bare repository without creating a working-tree checkout.
	ExportTemplateHTTPPath = "/_kodema/repositories/export-template"

	// MaxExportTemplateBytes bounds the raw byte size of one exported template
	// file (64 KiB).
	MaxExportTemplateBytes int64 = 64 << 10
)

// ExportTemplateHTTPRequest is the JSON payload accepted by
// POST /_kodema/repositories/export-template.
type ExportTemplateHTTPRequest struct {
	TenantID   string    `json:"tenant_id,omitempty"`
	Repository string    `json:"repository"`
	Ref        string    `json:"ref"`
	Path       string    `json:"path"`
	Actor      *Identity `json:"actor,omitempty"`
}

// ExportTemplateHTTPResponse is the JSON response returned by
// POST /_kodema/repositories/export-template.
type ExportTemplateHTTPResponse struct {
	Repository    string `json:"repository"`
	Commit        string `json:"commit"`
	Path          string `json:"path"`
	Size          int64  `json:"size"`
	ContentBase64 string `json:"content_base64"`
}

// TemplateExportFunc authorizes and reads one Git-backed template YAML file on
// behalf of an authenticated control-plane request.
type TemplateExportFunc func(ctx context.Context, request ExportTemplateHTTPRequest) (ExportTemplateHTTPResponse, error)

// ExportTemplate authorizes read (`R`) access against the tenant's committed
// admin/conf/git.conf, resolves ref to an exact lowercase 40-hex commit SHA,
// verifies that path points to a regular blob file (100644/100755) within the
// 64 KiB size bound BEFORE reading blob bytes, and returns the resolved commit
// SHA and base64-encoded file content. It uses bare-repository git plumbing
// only and never creates a working tree.
func (service *Service) ExportTemplate(ctx context.Context, req ExportTemplateHTTPRequest) (ExportTemplateHTTPResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ExportTemplateHTTPResponse{}, err
	}

	if tenant := strings.TrimSpace(req.TenantID); tenant != "" {
		parsed, err := id.ParseTenantID(tenant)
		if err != nil {
			return ExportTemplateHTTPResponse{}, fault.Wrap(fault.InvalidInput, "tenant_id is invalid", err)
		}
		if parsed != service.tenant {
			return ExportTemplateHTTPResponse{}, fault.New(fault.Forbidden, "cross-tenant template export is forbidden")
		}
	}

	rawRepo := strings.TrimSpace(req.Repository)
	repoLower := strings.ToLower(rawRepo)
	if repoLower == "admin" || strings.HasPrefix(repoLower, "admin/") || repoLower == "admin.git" || strings.HasPrefix(repoLower, "admin.git/") {
		return ExportTemplateHTTPResponse{}, fault.New(fault.Forbidden, "admin repository cannot be exported as templates")
	}
	if !api.ValidRepositoryName(rawRepo) {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput, "repository name is invalid")
	}
	repo := rawRepo

	ref := strings.TrimSpace(req.Ref)
	if err := validateTemplateExportRef(ref); err != nil {
		return ExportTemplateHTTPResponse{}, err
	}

	relPath := strings.TrimSpace(req.Path)
	if err := validateExportRelPath(relPath, false); err != nil {
		return ExportTemplateHTTPResponse{}, err
	}
	if !strings.HasSuffix(relPath, ".yaml") && !strings.HasSuffix(relPath, ".yml") {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template path %q must end with .yaml or .yml", relPath))
	}

	if req.Actor == nil {
		return ExportTemplateHTTPResponse{}, fault.New(fault.Forbidden,
			"actor identity is required to read template repositories")
	}
	if err := req.Actor.Validate(); err != nil {
		return ExportTemplateHTTPResponse{}, fault.Wrap(fault.InvalidInput, "actor identity is invalid", err)
	}
	decision, err := service.AuthorizeRead(ctx, repo, *req.Actor)
	if err != nil {
		return ExportTemplateHTTPResponse{}, classifyTemplatePolicyError(repo, err)
	}
	if decision != DecisionAllow {
		return ExportTemplateHTTPResponse{}, fault.New(fault.Forbidden,
			fmt.Sprintf("caller does not have read permission on template repository %q", repo))
	}

	repoPath, err := service.repositoryPath(repo)
	if err != nil {
		return ExportTemplateHTTPResponse{}, fault.Wrap(fault.InvalidInput, "repository path is invalid", err)
	}
	info, statErr := os.Stat(repoPath)
	if statErr != nil {
		if os.IsNotExist(statErr) {
			return ExportTemplateHTTPResponse{}, fault.New(fault.NotFound,
				fmt.Sprintf("template repository %q does not exist", repo))
		}
		return ExportTemplateHTTPResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"template repository storage is unavailable", statErr)
	}
	if !info.IsDir() {
		return ExportTemplateHTTPResponse{}, fault.New(fault.NotFound,
			fmt.Sprintf("template repository %q is not a repository directory", repo))
	}

	resolvedCommit, err := service.resolveTemplateCommit(ctx, repoPath, ref)
	if err != nil {
		return ExportTemplateHTTPResponse{}, err
	}

	entry, found, err := service.lookupTemplateTreeEntry(ctx, repoPath, resolvedCommit, relPath)
	if err != nil {
		return ExportTemplateHTTPResponse{}, err
	}
	if !found {
		return ExportTemplateHTTPResponse{}, fault.New(fault.NotFound,
			fmt.Sprintf("template file %q was not found at %q", relPath, ref))
	}
	if entry.mode == "120000" {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template path %q must not be a symlink", relPath))
	}
	if entry.mode == "160000" || entry.objectType == "commit" {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template path %q must not be a gitlink", relPath))
	}
	if entry.objectType != "blob" || (entry.mode != "100644" && entry.mode != "100755") {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template path %q must be a regular file", relPath))
	}
	if entry.size < 0 || entry.size > MaxExportTemplateBytes {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template file %q exceeds maximum size of %d bytes", relPath, MaxExportTemplateBytes))
	}

	// Verify blob size via `git cat-file -s` before reading blob bytes.
	blobSize, err := service.statTemplateBlob(ctx, repoPath, entry.oid)
	if err != nil {
		return ExportTemplateHTTPResponse{}, err
	}
	if blobSize < 0 || blobSize > MaxExportTemplateBytes {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template file %q exceeds maximum size of %d bytes", relPath, MaxExportTemplateBytes))
	}
	if blobSize != entry.size {
		return ExportTemplateHTTPResponse{}, fault.New(fault.DependencyUnavailable, "git blob size mismatch")
	}

	data, err := service.readScriptBlob(ctx, repoPath, entry.oid, blobSize)
	if err != nil {
		return ExportTemplateHTTPResponse{}, err
	}
	if int64(len(data)) > MaxExportTemplateBytes {
		return ExportTemplateHTTPResponse{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template file %q exceeds maximum size of %d bytes", relPath, MaxExportTemplateBytes))
	}

	return ExportTemplateHTTPResponse{
		Repository:    repo,
		Commit:        resolvedCommit,
		Path:          relPath,
		Size:          int64(len(data)),
		ContentBase64: base64.StdEncoding.EncodeToString(data),
	}, nil
}

func classifyTemplatePolicyError(repo string, err error) error {
	if errors.Is(err, ErrRepositoryUnknown) {
		return fault.New(fault.NotFound, fmt.Sprintf("template repository %q is not registered", repo))
	}
	if errors.Is(err, ErrInvalidRepository) {
		return fault.New(fault.InvalidInput, fmt.Sprintf("template repository %q is invalid", repo))
	}
	if class, ok := fault.ClassOf(err); ok {
		return errWithClass(class, err)
	}
	return fault.Wrap(fault.DependencyUnavailable, "template repository policy is unavailable", err)
}

func validateTemplateExportRef(ref string) error {
	if len(ref) == 0 || len(ref) > maxScriptRefLength {
		return fault.New(fault.InvalidInput, "template ref is invalid")
	}
	if isLowerHexCommit(ref) {
		return nil
	}
	if strings.EqualFold(ref, "HEAD") {
		return fault.New(fault.InvalidInput, "template ref must be an explicit branch, tag, or 40-hex commit SHA")
	}
	if strings.HasPrefix(ref, "refs/") {
		return validateExportRef(ref)
	}
	return validateExportRef("refs/heads/" + ref)
}

func (service *Service) resolveTemplateCommit(ctx context.Context, repoPath, ref string) (string, error) {
	if isLowerHexCommit(ref) {
		return service.resolveScriptCommit(ctx, repoPath, ref)
	}
	if strings.HasPrefix(ref, "refs/heads/") || strings.HasPrefix(ref, "refs/tags/") {
		return service.resolveScriptCommit(ctx, repoPath, ref)
	}

	// Short ref name (for example "v1" or "main"): check explicit refs/tags/<ref>
	// and refs/heads/<ref> without DWIM ambiguity.
	tagOID, tagFound, err := service.lookupExactRefOID(ctx, repoPath, "refs/tags/"+ref)
	if err != nil {
		return "", err
	}
	headOID, headFound, err := service.lookupExactRefOID(ctx, repoPath, "refs/heads/"+ref)
	if err != nil {
		return "", err
	}
	if tagFound && headFound {
		return "", fault.New(fault.InvalidInput,
			fmt.Sprintf("template ref %q is ambiguous (matches both a tag and a branch); specify refs/tags/%s or refs/heads/%s", ref, ref, ref))
	}
	if !tagFound && !headFound {
		return "", fault.New(fault.NotFound, fmt.Sprintf("template ref %q was not found", ref))
	}
	targetOID := tagOID
	if headFound {
		targetOID = headOID
	}

	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "rev-parse", "--verify", "--quiet", "--end-of-options", targetOID + "^{commit}"},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", fault.Wrap(fault.DependencyUnavailable, "git rev-parse failed", err)
	}
	if result.ExitCode != 0 {
		return "", fault.New(fault.NotFound, fmt.Sprintf("template ref %q does not point to a commit", ref))
	}
	commit := strings.TrimSpace(string(result.Stdout))
	if !isLowerHexCommit(commit) {
		return "", fault.New(fault.DependencyUnavailable, "git rev-parse returned an invalid commit hash")
	}
	return commit, nil
}

func (service *Service) lookupExactRefOID(ctx context.Context, repoPath, fullRef string) (string, bool, error) {
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "show-ref", "--verify", "--hash", "--", fullRef},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", false, ctxErr
		}
		return "", false, fault.Wrap(fault.DependencyUnavailable, "git show-ref failed", err)
	}
	if result.ExitCode != 0 {
		return "", false, nil
	}
	oid := strings.TrimSpace(string(result.Stdout))
	if !isLowerHexCommit(oid) {
		return "", false, fault.New(fault.DependencyUnavailable, "git show-ref returned an invalid object hash")
	}
	return oid, true, nil
}

func (service *Service) lookupTemplateTreeEntry(ctx context.Context, repoPath, commit, relPath string) (scriptTreeEntry, bool, error) {
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "ls-tree", "-l", "-z", commit, "--", relPath},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return scriptTreeEntry{}, false, ctxErr
		}
		return scriptTreeEntry{}, false, fault.Wrap(fault.DependencyUnavailable, "git ls-tree failed", err)
	}
	if result.ExitCode != 0 {
		return scriptTreeEntry{}, false, fault.New(fault.NotFound, fmt.Sprintf("template path %q was not found", relPath))
	}
	raw := bytes.TrimSuffix(result.Stdout, []byte{0})
	if len(raw) == 0 {
		return scriptTreeEntry{}, false, nil
	}
	records := bytes.Split(raw, []byte{0})
	for _, rec := range records {
		if len(rec) == 0 {
			continue
		}
		parsed, err := parseLSTreeRecord(rec, true)
		if err != nil {
			return scriptTreeEntry{}, false, err
		}
		if parsed.path == relPath {
			return parsed, true, nil
		}
	}
	return scriptTreeEntry{}, false, nil
}

func (service *Service) statTemplateBlob(ctx context.Context, repoPath, oid string) (int64, error) {
	if !isLowerHexCommit(oid) {
		return 0, fault.New(fault.InternalFailure, "invalid git blob object id")
	}
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", repoPath, "cat-file", "-s", "--", oid},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, fault.Wrap(fault.DependencyUnavailable, "git cat-file -s failed", err)
	}
	if result.ExitCode != 0 {
		return 0, fault.New(fault.DependencyUnavailable, "git blob object size could not be read")
	}
	size, err := strconv.ParseInt(strings.TrimSpace(string(result.Stdout)), 10, 64)
	if err != nil || size < 0 {
		return 0, fault.New(fault.DependencyUnavailable, "git cat-file -s returned an invalid size")
	}
	return size, nil
}
