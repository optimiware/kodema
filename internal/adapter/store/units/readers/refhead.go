package readers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/optimiware/kodema/internal/control/event"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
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

const defaultAutoExpectedBaseRef = "refs/heads/main"

// AdmissionRefHeadResolver implements pipeline.RefHeadResolver over the
// project-scoped resource_bindings and committed verified git.ref.updated
// events tables. It enforces strict tenant + project scoping and never crosses
// tenant or project boundaries or calls Git directly from the Control Plane.
type AdmissionRefHeadResolver struct {
	scanner  store.Scanner
	refHeads *RefHeadReader
}

// NewAdmissionRefHeadResolver builds the store-backed admission ref-head
// resolver used to snapshot `expected_base: auto` to an exact commit SHA.
func NewAdmissionRefHeadResolver(scanner store.Scanner, refHeads *RefHeadReader) (*AdmissionRefHeadResolver, error) {
	if scanner == nil {
		return nil, fault.New(fault.InvalidInput, "admission ref head resolver requires a scanner")
	}
	if refHeads == nil {
		return nil, fault.New(fault.InvalidInput, "admission ref head resolver requires a ref head reader")
	}
	return &AdmissionRefHeadResolver{scanner: scanner, refHeads: refHeads}, nil
}

var _ pipeline.RefHeadResolver = (*AdmissionRefHeadResolver)(nil)

// ResolveRefHead resolves the repository binding strictly within req.Scope and
// returns the latest verified non-zero commit SHA of the requested (or default)
// ref. Unborn, deleted, unregistered, or cross-scope repositories fail closed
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
	if repo == "" {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.InvalidInput, "expected_base: auto requires a repository or resource_id")
	}

	binding, err := resolver.findGitBinding(ctx, req.Scope, repo)
	if err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	if binding.Scope != req.Scope {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("repository %q is not registered in project %q", repo, req.Scope.ProjectID))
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

	head, err := resolver.refHeads.LatestRefHead(ctx, req.Scope, string(binding.ResourceID), normalizedRef)
	if err != nil {
		return pipeline.RefHeadResolveResult{}, err
	}
	if !head.Found {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("ref %q on repository %q (%s) does not exist (unborn or never pushed); push an initial commit or pass an explicit expected_base",
				normalizedRef, repo, binding.ResourceID))
	}
	if head.Deleted || head.Commit == "" || request.IsUnbornGitOID(head.Commit) {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.NotFound,
			fmt.Sprintf("ref %q on repository %q (%s) does not exist (deleted or unborn); push a commit or pass an explicit expected_base",
				normalizedRef, repo, binding.ResourceID))
	}
	if !pipeline.IsValidGitCommitSHA(head.Commit) {
		return pipeline.RefHeadResolveResult{}, fault.New(fault.InternalFailure,
			fmt.Sprintf("verified HEAD %q for ref %q on repository %q (%s) is not a valid commit SHA",
				head.Commit, normalizedRef, repo, binding.ResourceID))
	}
	return pipeline.RefHeadResolveResult{
		ResourceID: binding.ResourceID,
		Ref:        normalizedRef,
		Commit:     head.Commit,
	}, nil
}

func (resolver *AdmissionRefHeadResolver) findGitBinding(
	ctx context.Context,
	scope tenancy.Scope,
	repo string,
) (resource.Binding, error) {
	// Fast path: exact match on resource_id within scope.
	page, err := resolver.scanner.Query(ctx, scope, store.ScanQuery{
		Table:   "resource_bindings",
		Equals:  map[string]any{"resource_id": repo},
		OrderBy: []store.Order{{Column: "id"}},
		Limit:   store.MaxQueryLimit,
	})
	if err != nil {
		return resource.Binding{}, err
	}
	if len(page.Rows) > 0 {
		for _, row := range page.Rows {
			binding, err := bindingFromRow(row)
			if err != nil {
				return resource.Binding{}, err
			}
			if binding.Scope != scope || string(binding.ResourceID) != repo {
				continue
			}
			if isGitResourceBinding(binding) {
				return binding, nil
			}
		}
		return resource.Binding{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("resource %q in project %q is not a git repository binding", repo, scope.ProjectID))
	}

	// Fallback: match by repository name stored in binding metadata["repository"].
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
			if strings.TrimSpace(binding.Metadata["repository"]) != repo {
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

func isGitResourceBinding(binding resource.Binding) bool {
	if strings.EqualFold(strings.TrimSpace(binding.Metadata["kind"]), "git") {
		return true
	}
	if slices.Contains(binding.Operations, resource.OperationGitRefUpdate) || slices.Contains(binding.Operations, resource.OperationGitRead) {
		return true
	}
	return slices.Contains(binding.ReportableEvents, gitRefUpdatedReportType)
}
