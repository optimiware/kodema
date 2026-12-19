package readers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/internal/control/coding/observation"
	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

const (
	gitRefUpdatedReportType = "git.ref.updated"
	gitRefUpdateOperation   = "git.ref.update"
)

// flexBool decodes a JSON boolean or a string-encoded boolean ("true"/"false")
// so verified event payloads emitted by resource.report (which encodes subject
// fields as JSON strings) decode cleanly alongside native booleans.
type flexBool bool

func (b *flexBool) UnmarshalJSON(raw []byte) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*b = false
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		if s == "" {
			*b = false
			return nil
		}
		parsed, err := strconv.ParseBool(s)
		if err != nil {
			return err
		}
		*b = flexBool(parsed)
		return nil
	}
	var native bool
	if err := json.Unmarshal(trimmed, &native); err != nil {
		return err
	}
	*b = flexBool(native)
	return nil
}

// gitRefUpdatedPayload is the durable JSON payload of one committed verified
// git.ref.updated event produced by resource.report.
type gitRefUpdatedPayload struct {
	Operation    string   `json:"operation"`
	Resource     string   `json:"resource"`
	Ref          string   `json:"ref"`
	ExpectedBase string   `json:"expected_base"`
	Candidate    string   `json:"candidate"`
	Deleted      flexBool `json:"deleted"`
}

// RefHeadReader projects the latest verified commit for (scope, resource, ref)
// strictly from committed resource.verified / git.ref.updated rows in the
// durable events table. It never calls Git synchronously and works identically
// over both PostgreSQL and in-memory store scanners.
type RefHeadReader struct {
	scanner store.Scanner
}

// NewRefHeadReader builds the store-backed verified ref-head reader.
func NewRefHeadReader(scanner store.Scanner) (*RefHeadReader, error) {
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "ref head reader requires a scanner")
	}
	return &RefHeadReader{scanner: scanner}, nil
}

var (
	_ request.RefHeadReader      = (*RefHeadReader)(nil)
	_ request.BatchRefHeadReader = (*RefHeadReader)(nil)
)

// LatestRefHead returns the latest committed verified git.ref.updated commit
// for (scope, resourceID, ref), ordered strictly by publish_sequence DESC.
// Only resource.verified events of report_type "git.ref.updated" from a
// service source whose payload matches (git.ref.update, resourceID, ref) are
// considered; custom observations and other scopes are never visible.
func (reader *RefHeadReader) LatestRefHead(ctx context.Context, scope tenancy.Scope, resourceID, ref string) (request.RefHead, error) {
	if ref == "" {
		return request.RefHead{}, fault.New(fault.InvalidInput, "ref head lookup requires a ref")
	}
	heads, err := reader.LatestRefHeads(ctx, scope, resourceID, []string{ref})
	if err != nil {
		return request.RefHead{}, err
	}
	return heads[ref], nil
}

// LatestRefHeads resolves the latest committed verified git.ref.updated state
// for every requested ref on one (scope, resourceID) in a single descending
// paginated scan, stopping as soon as all requested refs have been found.
func (reader *RefHeadReader) LatestRefHeads(ctx context.Context, scope tenancy.Scope, resourceID string, refs []string) (map[string]request.RefHead, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	if !scope.ProjectScoped() {
		return nil, fault.New(fault.InvalidInput, "ref head lookup requires a project scope")
	}
	if resourceID == "" {
		return nil, fault.New(fault.InvalidInput, "ref head lookup requires a resource id")
	}
	wanted := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if ref == "" {
			return nil, fault.New(fault.InvalidInput, "ref head lookup requires a ref")
		}
		wanted[ref] = struct{}{}
	}
	resolved := make(map[string]request.RefHead, len(wanted))
	if len(wanted) == 0 {
		return resolved, nil
	}

	query := store.ScanQuery{
		Table: "events",
		Equals: map[string]any{
			"type":        string(event.TypeVerifiedReport),
			"report_type": gitRefUpdatedReportType,
			"source_kind": string(event.SourceService),
			"subject_id":  resourceID,
		},
		OrderBy: []store.Order{{Column: "publish_sequence", Desc: true}},
		Limit:   store.MaxQueryLimit,
	}
	for {
		page, err := reader.scanner.Query(ctx, scope, query)
		if err != nil {
			return nil, err
		}
		for _, row := range page.Rows {
			data, err := rowBytes(row, "data")
			if err != nil {
				return nil, err
			}
			if len(data) == 0 {
				continue
			}
			var payload gitRefUpdatedPayload
			if err := json.Unmarshal(data, &payload); err != nil {
				continue
			}
			if payload.Operation != gitRefUpdateOperation || payload.Resource != resourceID {
				continue
			}
			if _, needed := wanted[payload.Ref]; !needed {
				continue
			}
			if _, already := resolved[payload.Ref]; already {
				continue
			}
			if bool(payload.Deleted) || request.IsUnbornGitOID(payload.Candidate) {
				resolved[payload.Ref] = request.RefHead{Deleted: true, Found: true}
			} else {
				resolved[payload.Ref] = request.RefHead{Commit: payload.Candidate, Found: true}
			}
			if len(resolved) == len(wanted) {
				return resolved, nil
			}
		}
		if !page.HasMore || page.Next == "" {
			return resolved, nil
		}
		query.After = page.Next
	}
}

const (
	defaultAutoExpectedBaseRef = "refs/heads/main"
	gitAdminResourceID         = resource.ResourceID("git-admin")
	gitAdminRepositoryName     = "admin"
)

// LiveRefHeadQuery resolves the live commit SHA of one exact anchored ref on a
// repository whose binding has already been validated in the owning project
// scope (for example via the Git companion HTTP endpoint). Found=false with a
// nil error reports that the ref is currently unborn or deleted.
type LiveRefHeadQuery interface {
	QueryRefHead(ctx context.Context, tenantID id.TenantID, repository string, resourceID resource.ResourceID, ref string) (commit string, found bool, err error)
}

// AdmissionRefHeadResolver implements pipeline.RefHeadResolver over the
// project-scoped resource_bindings table and either a live Git companion query
// (when configured) or committed verified git.ref.updated events in the durable
// events table (only when no live Git companion is configured). It enforces
// strict tenant + project scoping and never falls back to potentially stale
// events when a live Git companion reports a ref is unborn or deleted.
type AdmissionRefHeadResolver struct {
	// Coding has no event-backed implementation. Never use ResolveRefHead
	// for continuity, even if the companion is unavailable.
	Coding   observation.Reader
	scanner  store.Scanner
	refHeads *RefHeadReader
	live     LiveRefHeadQuery
}

// NewAdmissionRefHeadResolver builds the store-backed admission ref-head
// resolver used when no live Git companion is configured.
func NewAdmissionRefHeadResolver(scanner store.Scanner, refHeads *RefHeadReader) (*AdmissionRefHeadResolver, error) {
	return NewAdmissionRefHeadResolverWithLive(scanner, refHeads, nil)
}

// NewAdmissionRefHeadResolverWithLive builds an admission ref-head resolver
// that queries live (e.g., the Git companion over HTTP) whenever live is
// non-nil, and falls back to refHeads (the durable git.ref.updated event
// projection) only when live is nil.
func NewAdmissionRefHeadResolverWithLive(scanner store.Scanner, refHeads *RefHeadReader, live LiveRefHeadQuery) (*AdmissionRefHeadResolver, error) {
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "admission ref head resolver requires a scanner")
	}
	if live == nil && refHeads == nil {
		return nil, fault.New(fault.InvalidInput, "admission ref head resolver requires a ref head reader or live query")
	}
	return &AdmissionRefHeadResolver{scanner: scanner, refHeads: refHeads, live: live}, nil
}

var _ pipeline.RefHeadResolver = (*AdmissionRefHeadResolver)(nil)

// ResolveRefHead resolves the repository binding strictly within req.Scope and
// returns the exact non-zero commit SHA of the requested (or default) ref. When
// req.Repository is empty, it auto-resolves the project's default non-admin Git
// repository binding within req.Scope (the sole non-admin Git binding, or the
// unique binding matching req.Scope.ProjectID when multiple exist). When a live
// Git companion query is configured, it queries live Git state directly and
// never falls back to potentially stale git.ref.updated events. Unborn,
// deleted, unregistered, ambiguous, or cross-scope repositories fail closed
// with actionable errors.
func (resolver *AdmissionRefHeadResolver) ResolveRefHead(
	ctx context.Context,
	req pipeline.RefHeadResolveRequest,
) (pipeline.RefHeadResolveResult, error) {
	if err := ctx.Err(); err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	if err := req.Scope.Validate(); err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	if !req.Scope.ProjectScoped() {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.InvalidInput, "expected_base: auto requires a project scope")
	}

	repo := strings.TrimSpace(req.Repository)
	var (
		binding resource.Binding
		err     error
	)
	if repo == "" {
		binding, err = resolver.findDefaultGitBinding(ctx, req.Scope)
	} else {
		binding, err = resolver.findGitBinding(ctx, req.Scope, repo)
	}
	if err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	repoLabel := repo
	if repoLabel == "" {
		repoLabel = bindingRepositoryName(binding)
		if repoLabel == "" {
			repoLabel = string(binding.ResourceID)
		}
	}
	if binding.Scope != req.Scope {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("repository %q is not registered in project %q", repoLabel, req.Scope.ProjectID))
	}

	targetRef := strings.TrimSpace(req.Ref)
	if targetRef == "" {
		if defaultBranch := strings.TrimSpace(binding.Metadata["default_branch"]); defaultBranch != "" {
			targetRef = defaultBranch
		} else {
			targetRef = defaultAutoExpectedBaseRef
		}
	}
	normalizedRef, err := pipeline.NormalizeGitRef(targetRef)
	if err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}

	if resolver.live != nil {
		repoName := bindingRepositoryName(binding)
		if repoName == "" {
			return pipeline.RefHeadResolveResult{}, fault.New(fault.InvalidInput,
				fmt.Sprintf("git binding %q in project %q is missing metadata[\"repository\"] for live ref-head resolution",
					binding.ResourceID, req.Scope.ProjectID))
		}
		commit, found, err := resolver.live.QueryRefHead(ctx, req.Scope.TenantID, repoName, binding.ResourceID, normalizedRef)
		if err != nil {
			return pipeline.RefHeadResolveResult{}, err
		}
		if !found || commit == "" || request.IsUnbornGitOID(commit) {
			return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
				fmt.Sprintf("ref %q on repository %q (%s) does not exist (unborn or deleted); push a commit or pass an explicit expected_base",
					normalizedRef, repoLabel, binding.ResourceID))
		}
		if !pipeline.IsValidGitCommitSHA(commit) {
			return pipeline.RefHeadResolveResult{}, fault.New(fault.InternalFailure,
				fmt.Sprintf("live HEAD %q for ref %q on repository %q (%s) is not a valid commit SHA",
					commit, normalizedRef, repoLabel, binding.ResourceID))
		}
		return pipeline.RefHeadResolveResult{
			ResourceID: binding.ResourceID,
			Ref:        normalizedRef,
			Commit:     commit,
		}, nil
	}

	head, err := resolver.refHeads.LatestRefHead(ctx, req.Scope, string(binding.ResourceID), normalizedRef)
	if err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	if !head.Found {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("ref %q on repository %q (%s) does not exist (unborn or never pushed); push an initial commit or pass an explicit expected_base",
				normalizedRef, repoLabel, binding.ResourceID))
	}
	if head.Deleted || head.Commit == "" || request.IsUnbornGitOID(head.Commit) {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("ref %q on repository %q (%s) does not exist (deleted or unborn); push a commit or pass an explicit expected_base",
				normalizedRef, repoLabel, binding.ResourceID))
	}
	if !pipeline.IsValidGitCommitSHA(head.Commit) {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.InternalFailure,
			fmt.Sprintf("verified HEAD %q for ref %q on repository %q (%s) is not a valid commit SHA",
				head.Commit, normalizedRef, repoLabel, binding.ResourceID))
	}
	return pipeline.RefHeadResolveResult{
		ResourceID: binding.ResourceID,
		Ref:        normalizedRef,
		Commit:     head.Commit,
	}, nil
}

func (resolver *AdmissionRefHeadResolver) findDefaultGitBinding(
	ctx context.Context,
	scope tenancy.Scope,
) (resource.Binding, error) {
	query := store.ScanQuery{
		Table:   "resource_bindings",
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   store.MaxQueryLimit,
	}
	var (
		candidates           []resource.Binding
		candidateIndex       = make(map[resource.ResourceID]int)
		excludedResources    = make(map[resource.ResourceID]bool)
		conflictingResources = make(map[resource.ResourceID]bool)
		projectMatchedIDs    = make(map[resource.ResourceID]bool)
	)
	projectRepo := string(scope.ProjectID)
	for {
		page, err := resolver.scanner.Query(ctx, scope, query)
		if err != nil {
			return resource.Binding{}, err
		}
		for _, row := range page.Rows {
			binding, err := bindingFromRow(row)
			if err != nil {
				return resource.Binding{}, err
			}
			if binding.Scope != scope || !isGitResourceBinding(binding) {
				continue
			}
			if isReservedAdminGitBinding(binding) {
				excludedResources[binding.ResourceID] = true
				continue
			}
			newRepo := bindingRepositoryName(binding)
			if newRepo == projectRepo {
				projectMatchedIDs[binding.ResourceID] = true
			}
			if idx, seen := candidateIndex[binding.ResourceID]; seen {
				existing := candidates[idx]
				existingRepo := bindingRepositoryName(existing)
				switch {
				case existingRepo == "" && newRepo != "":
					candidates[idx] = binding
				case existingRepo != "" && newRepo != "" && existingRepo != newRepo:
					conflictingResources[binding.ResourceID] = true
				case existingRepo == newRepo && strings.TrimSpace(existing.Metadata["default_branch"]) == "" && strings.TrimSpace(binding.Metadata["default_branch"]) != "":
					candidates[idx] = binding
				}
				continue
			}
			candidateIndex[binding.ResourceID] = len(candidates)
			candidates = append(candidates, binding)
		}
		if !page.HasMore || page.Next == "" {
			break
		}
		query.After = page.Next
	}

	if len(excludedResources) > 0 {
		filtered := candidates[:0]
		for _, candidate := range candidates {
			if !excludedResources[candidate.ResourceID] {
				filtered = append(filtered, candidate)
			}
		}
		candidates = filtered
	}

	switch len(candidates) {
	case 0:
		return resource.Binding{}, fault.New(fault.NotFound,
			fmt.Sprintf("project %q has no registered git repository; pass repository or resource_id or create a repository", scope.ProjectID))
	case 1:
		if conflictingResources[candidates[0].ResourceID] {
			return resource.Binding{}, fault.New(fault.InvalidInput,
				fmt.Sprintf("resource %q in project %q has conflicting git repository metadata; pass repository or resource_id explicitly",
					candidates[0].ResourceID, scope.ProjectID))
		}
		return candidates[0], nil
	default:
		var (
			projectMatch resource.Binding
			matchCount   int
		)
		for _, candidate := range candidates {
			if projectMatchedIDs[candidate.ResourceID] {
				if conflictingResources[candidate.ResourceID] {
					return resource.Binding{}, fault.New(fault.InvalidInput,
						fmt.Sprintf("resource %q in project %q has conflicting git repository metadata; pass repository or resource_id explicitly",
							candidate.ResourceID, scope.ProjectID))
				}
				projectMatch = candidate
				matchCount++
			}
		}
		if matchCount == 1 {
			return projectMatch, nil
		}
		return resource.Binding{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("project %q has multiple git repositories; expected_base: auto requires a repository or resource_id input", scope.ProjectID))
	}
}

func (resolver *AdmissionRefHeadResolver) findGitBinding(
	ctx context.Context,
	scope tenancy.Scope,
	repo string,
) (resource.Binding, error) {
	// Fast path: exact match on resource_id within scope (paginated).
	fastQuery := store.ScanQuery{
		Table:   "resource_bindings",
		Equals:  map[string]any{"resource_id": repo},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   store.MaxQueryLimit,
	}
	sawResourceRow := false
	for {
		page, err := resolver.scanner.Query(ctx, scope, fastQuery)
		if err != nil {
			return resource.Binding{}, err
		}
		for _, row := range page.Rows {
			binding, err := bindingFromRow(row)
			if err != nil {
				return resource.Binding{}, err
			}
			if binding.Scope != scope || string(binding.ResourceID) != repo {
				continue
			}
			sawResourceRow = true
			if isGitResourceBinding(binding) {
				return binding, nil
			}
		}
		if !page.HasMore || page.Next == "" {
			break
		}
		fastQuery.After = page.Next
	}
	if sawResourceRow {
		return resource.Binding{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("resource %q in project %q is not a git repository binding", repo, scope.ProjectID))
	}

	// Fallback: match by repository name stored in binding metadata["repository"]
	// (trimming an optional ".git" suffix, and matching "admin" for git-admin
	// when metadata["repository"] is empty).
	wantRepo := strings.TrimSuffix(repo, ".git")
	query := store.ScanQuery{
		Table:   "resource_bindings",
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   store.MaxQueryLimit,
	}
	var (
		matched     resource.Binding
		matchedOnce bool
	)
	for {
		page, err := resolver.scanner.Query(ctx, scope, query)
		if err != nil {
			return resource.Binding{}, err
		}
		for _, row := range page.Rows {
			binding, err := bindingFromRow(row)
			if err != nil {
				return resource.Binding{}, err
			}
			if binding.Scope != scope || !isGitResourceBinding(binding) {
				continue
			}
			bindingRepo := bindingRepositoryName(binding)
			if bindingRepo == "" || bindingRepo != wantRepo {
				continue
			}
			if matchedOnce && matched.ResourceID != binding.ResourceID {
				return resource.Binding{}, fault.New(fault.InvalidInput,
					fmt.Sprintf("repository %q matches multiple resource bindings in project %q; pass resource_id explicitly", repo, scope.ProjectID))
			}
			matched = binding
			matchedOnce = true
		}
		if !page.HasMore || page.Next == "" {
			break
		}
		query.After = page.Next
	}
	if !matchedOnce {
		return resource.Binding{}, fault.New(fault.NotFound,
			fmt.Sprintf("repository %q is not registered in project %q", repo, scope.ProjectID))
	}
	return matched, nil
}

func bindingRepositoryName(binding resource.Binding) string {
	metaRepo := strings.TrimSuffix(strings.TrimSpace(binding.Metadata["repository"]), ".git")
	if metaRepo != "" {
		return metaRepo
	}
	if binding.ResourceID == gitAdminResourceID {
		return gitAdminRepositoryName
	}
	return ""
}

func isReservedAdminGitBinding(binding resource.Binding) bool {
	if binding.ResourceID == gitAdminResourceID {
		return true
	}
	repoLower := strings.ToLower(strings.TrimLeft(strings.TrimSpace(binding.Metadata["repository"]), "/"))
	repoTrimmed := strings.TrimSuffix(repoLower, ".git")
	return repoTrimmed == gitAdminRepositoryName ||
		strings.HasPrefix(repoLower, gitAdminRepositoryName+"/") ||
		strings.HasPrefix(repoLower, gitAdminRepositoryName+".git/")
}

func isGitResourceBinding(binding resource.Binding) bool {
	if strings.EqualFold(strings.TrimSpace(binding.Metadata["kind"]), "git") {
		return true
	}
	if slices.Contains(binding.Operations, resource.OperationGitRefUpdate) || slices.Contains(binding.Operations, resource.OperationGitRead) {
		return true
	}
	return slices.Contains(binding.ReportableEvents, gitRefUpdatedReportType)
}
