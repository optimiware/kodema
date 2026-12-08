package opsapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/receipt"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/transport/ops"
)

const defaultGitEnforcingService = "git"

var (
	defaultGitBindingOperations = []resource.Operation{
		resource.OperationGitRead,
		resource.OperationGitRefUpdate,
	}
	defaultGitReportableEvents = []string{
		"git.ref.updated",
	}
)

// repositoryHandlers binds the high-level Git repository onboarding and listing
// operations while keeping Git storage ownership and access rules in Userland.
func repositoryHandlers(deps Dependencies) map[authorizeOperation]ops.Handler {
	return map[authorizeOperation]ops.Handler{
		"repository.create": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.RepositoryCreateRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if deps.Repositories == nil {
				return api.Result{}, fault.New(fault.DependencyUnavailable,
					"git repository provisioning is not configured on this server")
			}
			defaultBranch := strings.TrimSpace(request.DefaultBranch)
			if defaultBranch == "" {
				defaultBranch = api.DefaultRepositoryBranch
			}
			policyPreset := strings.TrimSpace(request.Policy)
			if policyPreset == "" {
				policyPreset = api.RepositoryPolicyGoverned
			}
			// Non-admin engineers may self-serve governed repositories only against
			// the server's configured default Git enforcing service and trusted
			// origins so they cannot bind an arbitrary service, spoof origins, or
			// bypass branch approval governance with the open policy preset.
			requireAdmin := strings.TrimSpace(request.EnforcingService) != "" ||
				request.TrustedOrigins != nil ||
				policyPreset == api.RepositoryPolicyOpen
			if !call.Principal.HasRole(tenancy.RoleAdmin) && requireAdmin {
				return api.Result{}, fault.New(fault.Forbidden,
					"custom enforcing_service, trusted_origins, or the open policy preset require the admin role")
			}
			initCommit := true
			if request.Init != nil {
				initCommit = *request.Init
			}
			resourceID := strings.TrimSpace(request.ResourceID)
			if resourceID == "" {
				resourceID = api.DeriveRepositoryResourceID(request.Name)
			}
			bindingID := strings.TrimSpace(request.BindingID)
			if bindingID == "" {
				bindingID = resourceID
			}
			enforcingService := strings.TrimSpace(request.EnforcingService)
			if enforcingService == "" {
				enforcingService = strings.TrimSpace(deps.Repositories.DefaultServiceID(call.Scope.TenantID))
			}
			if enforcingService == "" {
				enforcingService = defaultGitEnforcingService
			}
			trustedOrigins := request.TrustedOrigins
			if trustedOrigins == nil {
				trustedOrigins = deps.Repositories.DefaultTrustedOrigins(call.Scope.TenantID)
			}
			if trustedOrigins == nil {
				trustedOrigins = []string{}
			} else {
				trustedOrigins = append([]string(nil), trustedOrigins...)
			}
			metadata := cloneMetadata(request.Metadata)
			if metadata == nil {
				metadata = make(map[string]string, 3)
			}
			metadata["kind"] = "git"
			metadata["repository"] = request.Name
			metadata["default_branch"] = defaultBranch
			if len(metadata) > api.MaxMetadataEntries {
				return api.Result{}, fault.New(fault.InvalidInput,
					"repository metadata exceeds the maximum allowed entries")
			}

			canonical := api.RepositoryCreateRequest{
				ProjectID:        string(call.Scope.ProjectID),
				Name:             request.Name,
				DefaultBranch:    defaultBranch,
				Policy:           policyPreset,
				Init:             &initCommit,
				ResourceID:       resourceID,
				BindingID:        bindingID,
				EnforcingService: enforcingService,
				TrustedOrigins:   trustedOrigins,
				Metadata:         metadata,
			}

			committed, err := deps.Bindings.RegisterBinding(ctx, resource.RegisterBindingCommand{
				Operation:        authorize.OperationName("repository.create"),
				Actor:            call.Principal,
				Scope:            call.Scope,
				BindingID:        resource.BindingID(bindingID),
				ResourceID:       resource.ResourceID(resourceID),
				EnforcingService: service.ServiceID(enforcingService),
				TrustedOrigins:   trustedOrigins,
				Operations:       append([]resource.Operation(nil), defaultGitBindingOperations...),
				ReportableEvents: append([]string(nil), defaultGitReportableEvents...),
				Metadata:         cloneMetadata(metadata),
				RequireAdmin:     requireAdmin,
				CallerKey:        call.Request.IdempotencyKey,
				Content:          receiptContent(call, canonical),
			})
			if err != nil {
				return api.Result{}, err
			}

			provisioned, err := deps.Repositories.ProvisionRepository(ctx, RepositoryProvisionRequest{
				TenantID:      call.Scope.TenantID,
				ProjectID:     call.Scope.ProjectID,
				Repository:    request.Name,
				ResourceID:    resourceID,
				DefaultBranch: defaultBranch,
				Policy:        policyPreset,
				Init:          &initCommit,
			})
			if err != nil {
				if !committed.Replayed && committed.Version == 1 && isPermanentRepositoryProvisionFailure(err) {
					compensateFailedRepositoryBinding(ctx, deps.Bindings, call, resource.BindingID(bindingID), committed.Version)
				}
				return api.Result{}, err
			}
			cloneURL := strings.TrimSpace(provisioned.CloneURL)
			if cloneURL == "" {
				cloneURL = deps.Repositories.CloneURL(call.Scope.TenantID, request.Name)
			}
			resolvedPolicy := strings.TrimSpace(provisioned.Policy)
			if resolvedPolicy == "" {
				resolvedPolicy = policyPreset
			}
			return respond(call, api.RepositoryCreateResult{
				Name:             request.Name,
				ResourceID:       resourceID,
				BindingID:        bindingID,
				EnforcingService: enforcingService,
				DefaultBranch:    defaultBranch,
				Policy:           resolvedPolicy,
				InitialCommit:    strings.TrimSpace(provisioned.InitialCommit),
				CloneURL:         cloneURL,
				TrustedOrigins:   trustedOrigins,
				Version:          committed.Version,
				Created:          provisioned.Created,
				Metadata:         metadata,
			})
		}),
		"repository.list": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.RepositoryListRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if err := confirmReadAuthority(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			scanner, err := requireScanner(deps)
			if err != nil {
				return api.Result{}, err
			}
			page := pageOrDefault(request.Page)
			repositories, nextCursor, err := scanFilteredPage(ctx, scanner, call.Scope, "resource_bindings", page,
				func(row store.Row) (api.RepositoryView, bool, error) {
					binding, err := decodeBindingRow(row)
					if err != nil {
						return api.RepositoryView{}, false, err
					}
					if !bindingMatchesKind(binding, "git") {
						return api.RepositoryView{}, false, nil
					}
					return repositoryViewFromBinding(call.Scope.TenantID, binding, deps.Repositories), true, nil
				},
			)
			if err != nil {
				return api.Result{}, err
			}
			return respond(call, api.RepositoryListResult{
				Repositories: repositories,
				NextCursor:   nextCursor,
			})
		}),
		"repository.grant": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.RepositoryGrantRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if deps.Repositories == nil {
				return api.Result{}, fault.New(fault.DependencyUnavailable,
					"git repository policy management is not configured on this server")
			}
			if err := confirmRepositoryMembership(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			scanner, err := requireScanner(deps)
			if err != nil {
				return api.Result{}, err
			}
			binding, found, err := findProjectRepositoryBinding(ctx, scanner, call.Scope, request.Repository)
			if err != nil {
				return api.Result{}, err
			}
			if !found {
				return api.Result{}, fault.New(fault.NotFound,
					fmt.Sprintf("repository %q is not registered in this project", request.Repository))
			}
			if err := confirmRepositoryAuthority(ctx, deps, call, call.Scope, binding.ResourceID); err != nil {
				return api.Result{}, err
			}
			principal := request.ServiceID
			if principal == "" {
				principal = "@" + request.Role
			}
			granted, err := deps.Repositories.GrantRepository(ctx, RepositoryGrantRequest{
				TenantID:   call.Scope.TenantID,
				ProjectID:  call.Scope.ProjectID,
				Repository: request.Repository,
				ResourceID: binding.ResourceID,
				Principal:  principal,
				Refs:       request.Refs,
				Permission: request.Permission,
			})
			if err != nil {
				return api.Result{}, err
			}
			repoName := granted.Repository
			if repoName == "" {
				repoName = request.Repository
			}
			outPrincipal := granted.Principal
			if outPrincipal == "" {
				outPrincipal = principal
			}
			outRefs := granted.Refs
			if outRefs == "" {
				outRefs = request.Refs
			}
			outPerm := granted.Permission
			if outPerm == "" {
				outPerm = request.Permission
			}
			return respond(call, api.RepositoryGrantResult{
				Repository:   repoName,
				Principal:    outPrincipal,
				Refs:         outRefs,
				Permission:   outPerm,
				Changed:      granted.Changed,
				PolicyCommit: strings.TrimSpace(granted.PolicyCommit),
			})
		}),
		"repository.protect": handlerFunc(func(ctx context.Context, call ops.AuthorizedCall) (api.Result, error) {
			request, err := decodeRequest[api.RepositoryProtectRequest](call)
			if err != nil {
				return api.Result{}, err
			}
			if deps.Repositories == nil {
				return api.Result{}, fault.New(fault.DependencyUnavailable,
					"git repository policy management is not configured on this server")
			}
			if err := confirmRepositoryMembership(ctx, deps, call, call.Scope); err != nil {
				return api.Result{}, err
			}
			scanner, err := requireScanner(deps)
			if err != nil {
				return api.Result{}, err
			}
			binding, found, err := findProjectRepositoryBinding(ctx, scanner, call.Scope, request.Repository)
			if err != nil {
				return api.Result{}, err
			}
			if !found {
				return api.Result{}, fault.New(fault.NotFound,
					fmt.Sprintf("repository %q is not registered in this project", request.Repository))
			}
			if err := confirmRepositoryAuthority(ctx, deps, call, call.Scope, binding.ResourceID); err != nil {
				return api.Result{}, err
			}
			branch := strings.TrimSpace(request.Branch)
			if branch == "" {
				branch = api.DefaultRepositoryBranch
			}
			reviewer := strings.TrimSpace(request.Reviewer)
			if reviewer == "" {
				reviewer = api.DefaultRepositoryReviewerRole
			}
			protected, err := deps.Repositories.ProtectRepository(ctx, RepositoryProtectRequest{
				TenantID:   call.Scope.TenantID,
				ProjectID:  call.Scope.ProjectID,
				Repository: request.Repository,
				ResourceID: binding.ResourceID,
				Branch:     branch,
				Reviewer:   reviewer,
			})
			if err != nil {
				return api.Result{}, err
			}
			repoName := protected.Repository
			if repoName == "" {
				repoName = request.Repository
			}
			outBranch := protected.Branch
			if outBranch == "" {
				outBranch = branch
			}
			outReviewer := protected.Reviewer
			if outReviewer == "" {
				outReviewer = reviewer
			}
			outRebase := protected.ApproveRebase
			if outRebase == "" {
				outRebase = api.DefaultRepositoryApproveRebaseMode
			}
			return respond(call, api.RepositoryProtectResult{
				Repository:    repoName,
				Branch:        outBranch,
				Reviewer:      outReviewer,
				ApproveRebase: outRebase,
				Changed:       protected.Changed,
				PolicyCommit:  strings.TrimSpace(protected.PolicyCommit),
			})
		}),
	}
}

// confirmRepositoryMembership confirms the caller's live membership before any
// project repository scan so a revoked admin cannot probe repository names.
func confirmRepositoryMembership(ctx context.Context, deps Dependencies, call ops.AuthorizedCall, scope tenancy.Scope) error {
	if deps.Authority == nil {
		return nil
	}
	reads := []authorize.AuthorityRead{{
		Operation:   call.Operation.Name,
		Required:    call.Operation.Requires,
		Check:       authorize.CheckMembership,
		Scope:       scope,
		PrincipalID: call.Principal.ID,
	}}
	facts, err := deps.Authority.Read(ctx, reads)
	if err != nil {
		return err
	}
	return authorize.Confirm(reads, facts)
}

// confirmRepositoryAuthority confirms all declared authority checks for a
// repository policy mutation, binding CheckResourceOwnership to the project's
// registered Git resource ID.
func confirmRepositoryAuthority(ctx context.Context, deps Dependencies, call ops.AuthorizedCall, scope tenancy.Scope, resourceID string) error {
	if deps.Authority == nil || len(call.Operation.Authority) == 0 {
		return nil
	}
	reads := make([]authorize.AuthorityRead, 0, len(call.Operation.Authority))
	for _, check := range call.Operation.Authority {
		read := authorize.AuthorityRead{
			Operation:   call.Operation.Name,
			Required:    call.Operation.Requires,
			Check:       check,
			Scope:       scope,
			PrincipalID: call.Principal.ID,
		}
		if check == authorize.CheckResourceOwnership {
			read.TargetID = resourceID
		}
		reads = append(reads, read)
	}
	facts, err := deps.Authority.Read(ctx, reads)
	if err != nil {
		return err
	}
	return authorize.Confirm(reads, facts)
}

// findProjectRepositoryBinding scans the owning project's resource_bindings to
// prove repository is registered in scope (strict tenant + project isolation).
func findProjectRepositoryBinding(ctx context.Context, scanner store.Scanner, scope tenancy.Scope, repository string) (api.ResourceBindingView, bool, error) {
	after := ""
	for {
		committed, err := scanner.Query(ctx, scope, store.ScanQuery{
			Table:   "resource_bindings",
			OrderBy: []store.Order{{Column: "id"}},
			After:   after,
			Limit:   store.MaxQueryLimit,
		})
		if err != nil {
			return api.ResourceBindingView{}, false, err
		}
		for _, row := range committed.Rows {
			binding, err := decodeBindingRow(row)
			if err != nil {
				return api.ResourceBindingView{}, false, err
			}
			if !bindingMatchesKind(binding, "git") {
				continue
			}
			view := repositoryViewFromBinding(scope.TenantID, binding, nil)
			if view.Name == repository {
				return binding, true, nil
			}
		}
		if !committed.HasMore || committed.Next == "" {
			return api.ResourceBindingView{}, false, nil
		}
		after = committed.Next
	}
}

func repositoryViewFromBinding(tenantID id.TenantID, binding api.ResourceBindingView, provisioner RepositoryProvisioner) api.RepositoryView {
	name := ""
	defaultBranch := ""
	if binding.Metadata != nil {
		name = strings.TrimSpace(binding.Metadata["repository"])
		defaultBranch = strings.TrimSpace(binding.Metadata["default_branch"])
	}
	if name == "" {
		if binding.ResourceID == "git-admin" {
			name = "admin"
		} else {
			name = binding.ResourceID
		}
	}
	cloneURL := ""
	if provisioner != nil {
		cloneURL = provisioner.CloneURL(tenantID, name)
	}
	return api.RepositoryView{
		Name:             name,
		ResourceID:       binding.ResourceID,
		BindingID:        binding.BindingID,
		EnforcingService: binding.EnforcingService,
		DefaultBranch:    defaultBranch,
		CloneURL:         cloneURL,
		TrustedOrigins:   binding.TrustedOrigins,
		Version:          binding.Version,
		Metadata:         binding.Metadata,
	}
}

func isPermanentRepositoryProvisionFailure(err error) bool {
	class, ok := fault.ClassOf(err)
	if !ok {
		return false
	}
	switch class {
	case fault.InvalidInput, fault.VersionConflict, fault.Forbidden, fault.NotFound:
		return true
	default:
		return false
	}
}

func compensateFailedRepositoryBinding(
	ctx context.Context,
	bindings BindingAdmin,
	call ops.AuthorizedCall,
	bindingID resource.BindingID,
	version uint64,
) {
	deleteRequest := api.ResourceBindingDeleteRequest{BindingID: string(bindingID)}
	encoded, err := json.Marshal(struct {
		Request         api.ResourceBindingDeleteRequest `json:"request"`
		ExpectedVersion uint64                           `json:"expected_version"`
	}{Request: deleteRequest, ExpectedVersion: version})
	if err != nil {
		encoded = []byte(`{"request":null}`)
	}
	_, _ = bindings.DeleteBinding(ctx, resource.DeleteBindingCommand{
		Operation:       authorize.OperationName("repository.create"),
		Actor:           call.Principal,
		Scope:           call.Scope,
		BindingID:       bindingID,
		ExpectedVersion: version,
		CallerKey:       repositoryRollbackKey(call.Request.IdempotencyKey, bindingID),
		Content:         receipt.Content{MediaType: api.MediaType, Bytes: encoded},
	})
}

func repositoryRollbackKey(callerKey string, bindingID resource.BindingID) string {
	sum := sha256.Sum256([]byte(callerKey + "\x00" + string(bindingID)))
	return "repo-rollback-binding-" + hex.EncodeToString(sum[:16])
}
