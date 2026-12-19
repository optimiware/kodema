package native

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Sentinel refusals of repository provisioning. They are exported so the app
// boundary and the command can report a stable cause without parsing text.
var (
	// ErrRepositoryProvisionDestination reports an existing repository
	// destination that is not the bare repository this command creates. It is
	// never repaired, reseeded or deleted.
	ErrRepositoryProvisionDestination = errors.New("repository destination is not provisionable")
	// ErrRepositoryProvisionContainment reports a tenant, destination or
	// staging path that escapes the bound tenant directory.
	ErrRepositoryProvisionContainment = errors.New("repository provisioning path escapes its tenant")
)

// provisioningRepositoryStagingPrefix bounds every private repository staging
// directory this command may create. A later attempt never reads or removes one
// it did not create, so a crash leftover stays private and inert.
// Keep private names outside the repository grammar, even for a bare stage
// whose layout is otherwise indistinguishable from a published repository.
const provisioningRepositoryStagingPrefix = ".provision-repository-@"

// RepositoryProvisionConfig is the native repository-provisioning input.
type RepositoryProvisionConfig struct {
	// TenantID is the tenant the repository belongs to.
	TenantID id.TenantID
	// TenantDirectory is the tenant storage directory the admin repository
	// and every tenant repository live under.
	TenantDirectory string
	// RepositoryPath is the canonical tenant-relative repository destination.
	RepositoryPath string
	// AdminRepositoryPath is the tenant's trusted admin repository.
	AdminRepositoryPath string
	// ResourceID is the optional registered resource id written as `option
	// resource = <id>` in the appended default policy stanza.
	ResourceID string
	// DefaultBranch is the initial branch name (for example "main"). Empty
	// defaults to "main".
	DefaultBranch string
	// Policy selects the repository policy preset ("governed" or "open"). Empty
	// defaults to "governed".
	Policy string
	// Init controls whether an initial empty root commit is seeded on
	// DefaultBranch when creating a new repository. Nil defaults to true;
	// false leaves the repository unborn. Existing repositories are never
	// mutated.
	Init *bool
	// HookBinaryPath is the absolute executable the installed hooks run.
	HookBinaryPath string
	// Executor is the exact native git command boundary.
	Executor git.CommandExecutor
}

// BareProvisionConfig configures on-demand bare repository and hook
// initialization for one tenant repository already declared in policy.
type BareProvisionConfig struct {
	// TenantID is the tenant the repository belongs to.
	TenantID id.TenantID
	// TenantDirectory is the tenant storage directory every tenant repository
	// lives under.
	TenantDirectory string
	// RepositoryPath is the canonical tenant-relative repository destination.
	RepositoryPath string
	// HookBinaryPath is the absolute executable the installed hooks run.
	HookBinaryPath string
	// Executor is the exact native git command boundary.
	Executor git.CommandExecutor
}

// RepositoryProvisionResult reports one provisioning attempt.
type RepositoryProvisionResult struct {
	// RepositoryPath is the canonical repository path.
	RepositoryPath string
	// Repository is the canonical tenant-relative repository name.
	Repository string
	// Policy is the resolved policy preset ("governed" or "open").
	Policy string
	// InitialCommit is the seeded empty root commit SHA when a new repository
	// was initialized with Init enabled. Empty when Init was false or an
	// existing repository was adopted.
	InitialCommit string
	// Created is true only when this attempt initialized the bare repository.
	Created bool
}

// repositoryPolicyCommitMessage is the appended policy commit's message.
func repositoryPolicyCommitMessage(repository string) string {
	return "repo " + repository
}

// defaultRepositoryPolicyWithResourceAndBranch is the exact `conf/git.conf`
// block KODEMA.md defines for a provisioned governed repository: read for every
// principal in scope, forced writes below refs/heads/work/ for admins,
// engineers, executions and project-scoped services, fast-forward writes to the
// default branch for executions, reviewer approval for every update of the
// default branch, and disjoint rebase approval.
func defaultRepositoryPolicyWithResourceAndBranch(repository, resourceID, branch string) string {
	return repositoryPolicyWithResourceBranchAndPreset(repository, resourceID, branch, api.RepositoryPolicyGoverned)
}

// repositoryPolicyWithResourceBranchAndPreset renders the initial
// `conf/git.conf` stanza for one provisioned repository under the chosen preset
// ("governed" or "open").
func repositoryPolicyWithResourceBranchAndPreset(repository, resourceID, branch, preset string) string {
	if strings.TrimSpace(branch) == "" {
		branch = provisioningInitialBranch
	}
	if strings.TrimSpace(preset) == "" {
		preset = api.RepositoryPolicyGoverned
	}
	var optionResource string
	if strings.TrimSpace(resourceID) != "" {
		optionResource = "    option resource = " + strings.TrimSpace(resourceID) + "\n"
	}
	base := "repo " + repository + "\n" +
		optionResource +
		"    R = @all\n" +
		"    RW+ refs/heads/work/ = @admin @engineer @execution @service\n"
	if preset == api.RepositoryPolicyOpen {
		return base +
			"    RW refs/heads/" + branch + " = @admin @engineer @execution\n"
	}
	return base +
		"    RW refs/heads/" + branch + " = @execution\n" +
		"    option approve.refs/heads/" + branch + " = reviewer\n" +
		"    option approve-rebase.refs/heads/" + branch + " = disjoint\n"
}

// requireDefaultRepositoryPolicyForBranch proves the compile-time repository
// policy block for the chosen preset parses, grants exactly the documented
// access and never widens it, before any of it can become durable state.
func requireDefaultRepositoryPolicyForBranch(repository, resourceID, branch, preset string) error {
	if strings.TrimSpace(branch) == "" {
		branch = provisioningInitialBranch
	}
	if strings.TrimSpace(preset) == "" {
		preset = api.RepositoryPolicyGoverned
	}
	if !api.ValidRepositoryPolicy(preset) {
		return fault.New(fault.InvalidInput, fmt.Sprintf("repository provisioning policy %q must be %q or %q",
			preset, api.RepositoryPolicyGoverned, api.RepositoryPolicyOpen))
	}
	config, err := git.ParseConfig([]byte(repositoryPolicyWithResourceBranchAndPreset(repository, resourceID, branch, preset)))
	if err != nil {
		return fmt.Errorf("default repository policy does not parse: %w", err)
	}
	policy, ok := config.Policy(repository)
	if !ok {
		return fmt.Errorf("default repository policy does not declare the %q repository", repository)
	}
	// The parser reads exactly one token as the resource id, so any other
	// text in resourceID (a newline and a further rule) shows as a difference.
	if policy.ResourceID != strings.TrimSpace(resourceID) {
		return fmt.Errorf("repository provisioning resource id %q is invalid", resourceID)
	}
	admin := git.Identity{Roles: []string{"admin"}}
	engineer := git.Identity{Roles: []string{"engineer"}}
	execution := git.Identity{Execution: true}
	projectService := git.Identity{ServiceID: "project-svc", ProjectScoped: true}
	tenantService := git.Identity{ServiceID: "tenant-svc", ProjectScoped: false}
	readDecision, err := policy.AuthorizeRead(git.ReadRequest{Identity: engineer})
	if err != nil {
		return fmt.Errorf("default repository policy read check: %w", err)
	}
	if readDecision != git.DecisionAllow {
		return fmt.Errorf("default repository policy does not allow an engineer to read the %q repository", repository)
	}
	for _, check := range []struct {
		name    string
		request git.AccessRequest
	}{
		{
			name: "admin work branch",
			request: git.AccessRequest{
				Identity: admin,
				Ref:      "refs/heads/work/feature",
				Update:   git.UpdateCreate,
			},
		},
		{
			name: "engineer work branch",
			request: git.AccessRequest{
				Identity: engineer,
				Ref:      "refs/heads/work/feature",
				Update:   git.UpdateCreate,
			},
		},
		{
			name: "execution work branch",
			request: git.AccessRequest{
				Identity: execution,
				Ref:      "refs/heads/work/feature",
				Update:   git.UpdateCreate,
			},
		},
		{
			name: "project service work branch",
			request: git.AccessRequest{
				Identity: projectService,
				Ref:      "refs/heads/work/feature",
				Update:   git.UpdateCreate,
			},
		},
		{
			name: "execution default branch",
			request: git.AccessRequest{
				Identity: execution,
				Ref:      "refs/heads/" + branch,
				Update:   git.UpdateFastForward,
			},
		},
	} {
		decision, err := policy.Authorize(check.request)
		if err != nil {
			return fmt.Errorf("default repository policy %s check: %w", check.name, err)
		}
		if decision != git.DecisionAllow {
			return fmt.Errorf("default repository policy does not allow the %s", check.name)
		}
	}
	if denied, err := policy.Authorize(git.AccessRequest{
		Identity: tenantService,
		Ref:      "refs/heads/work/feature",
		Update:   git.UpdateCreate,
	}); err != nil || denied != git.DecisionDeny {
		return fmt.Errorf("default repository policy widens work branches to tenant-scoped services")
	}
	if denied, err := policy.Authorize(git.AccessRequest{
		Identity: projectService,
		Ref:      "refs/heads/" + branch,
		Update:   git.UpdateFastForward,
	}); err != nil || denied != git.DecisionDeny {
		return fmt.Errorf("default repository policy widens the default branch to @service")
	}
	if preset == api.RepositoryPolicyOpen {
		for _, id := range []git.Identity{admin, engineer} {
			if decision, err := policy.Authorize(git.AccessRequest{
				Identity: id,
				Ref:      "refs/heads/" + branch,
				Update:   git.UpdateFastForward,
			}); err != nil || decision != git.DecisionAllow {
				return fmt.Errorf("open repository policy does not allow %+v fast-forward on default branch", id)
			}
		}
		if _, guarded := policy.ApprovalFor("refs/heads/" + branch); guarded {
			return fmt.Errorf("open repository policy must not require approval on the default branch")
		}
		return nil
	}
	for _, id := range []git.Identity{admin, engineer} {
		denied, err := policy.Authorize(git.AccessRequest{
			Identity: id,
			Ref:      "refs/heads/" + branch,
			Update:   git.UpdateCreate,
		})
		if err != nil {
			return fmt.Errorf("default repository policy default-branch denial check: %w", err)
		}
		if denied != git.DecisionDeny {
			return fmt.Errorf("default repository policy widens the default branch to humans")
		}
	}
	role, guarded := policy.ApprovalFor("refs/heads/" + branch)
	if !guarded || role != "reviewer" {
		return fmt.Errorf("default repository policy does not require reviewer approval on the default branch")
	}
	mode, hasRebase := policy.ApproveRebaseFor("refs/heads/" + branch)
	if !hasRebase || mode != git.ApproveRebaseDisjoint {
		return fmt.Errorf("default repository policy does not enable disjoint approve-rebase on the default branch")
	}
	return nil
}

// ProvisionRepository initializes one tenant repository with the bare layout
// the Git service expects and appends its default rules to the trusted admin
// policy, or converges on an existing valid repository and policy.
//
// The trusted admin repository is validated and its accepted policy read before
// any repository effect, so a tenant without provisioning is refused without an
// orphan repository. Creation and the policy append run under the same tenant
// advisory lock tenant provisioning uses; the policy ref moves with a
// compare-and-swap against the accepted commit, so an intervening accepted admin
// push is never clobbered. This is a locally seeded commit, not a remote push:
// it writes no journal entry and needs no verification identity.
func ProvisionRepository(ctx context.Context, config RepositoryProvisionConfig) (RepositoryProvisionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if config.Executor == nil {
		return RepositoryProvisionResult{}, fmt.Errorf("repository provisioning has no git command executor")
	}
	if strings.TrimSpace(config.HookBinaryPath) == "" {
		return RepositoryProvisionResult{}, fmt.Errorf("repository provisioning has no hook binary path")
	}
	defaultBranch := strings.TrimSpace(config.DefaultBranch)
	if defaultBranch == "" {
		defaultBranch = provisioningInitialBranch
	}
	if !api.ValidBranchName(defaultBranch) {
		return RepositoryProvisionResult{}, fmt.Errorf("repository provisioning default branch %q is invalid", defaultBranch)
	}
	preset := strings.TrimSpace(config.Policy)
	if preset == "" {
		preset = api.RepositoryPolicyGoverned
	}
	if !api.ValidRepositoryPolicy(preset) {
		return RepositoryProvisionResult{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("repository provisioning policy %q must be %q or %q",
				preset, api.RepositoryPolicyGoverned, api.RepositoryPolicyOpen))
	}
	initCommit := true
	if config.Init != nil {
		initCommit = *config.Init
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return RepositoryProvisionResult{}, err
	}
	tenantDirectory, repositoryPath, adminRepositoryPath, repository, err := repositoryProvisionPaths(config)
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := RequireGitVersion(ctx, config.Executor); err != nil {
		return RepositoryProvisionResult{}, err
	}
	// The admin repository is the only policy source. Validate it and read the
	// accepted policy before the first repository effect.
	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := ctx.Err(); err != nil {
		return RepositoryProvisionResult{}, err
	}
	info, err := os.Lstat(tenantDirectory)
	if err != nil {
		if os.IsNotExist(err) {
			return RepositoryProvisionResult{}, fmt.Errorf("%w: tenant %q is not provisioned", ErrRepositoryProvisionDestination, config.TenantID)
		}
		return RepositoryProvisionResult{}, fmt.Errorf("inspect tenant directory %q: %w", tenantDirectory, err)
	}
	if !info.IsDir() {
		return RepositoryProvisionResult{}, fmt.Errorf("%w: tenant directory %q is not a directory", ErrRepositoryProvisionContainment, tenantDirectory)
	}
	lock, err := acquirePolicyMutationLock(ctx, tenantDirectory)
	if err != nil {
		return RepositoryProvisionResult{}, fmt.Errorf("lock tenant repository provisioning: %w", err)
	}
	defer lock.Close()

	// Recheck the trusted policy under the lock: an accepted admin push may
	// have landed while this attempt waited.
	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := requireRepositoryProvisionContainment(tenantDirectory, repositoryPath); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := refuseNestedRepositoryDestination(ctx, tenantDirectory, repositoryPath, config.Executor); err != nil {
		return RepositoryProvisionResult{}, err
	}
	policy, err := NewCommittedPolicy(CommittedPolicyConfig{
		RepositoryPath: adminRepositoryPath,
		Executor:       config.Executor,
	})
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	readContext := WithoutCommandEnvironment(ctx)
	parent, err := policy.acceptedCommit(readContext)
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	accepted, err := policy.readCommittedPolicy(readContext, parent)
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	parsed, err := git.ParseConfig(accepted)
	if err != nil {
		return RepositoryProvisionResult{}, fmt.Errorf("trusted admin policy %s does not parse: %w", CommittedPolicyFile, err)
	}
	existingPolicy, hasPolicy := parsed.Policy(repository)
	wantResource := strings.TrimSpace(config.ResourceID)
	if hasPolicy && wantResource != "" && existingPolicy.ResourceID != "" && existingPolicy.ResourceID != wantResource {
		return RepositoryProvisionResult{}, fmt.Errorf("%w: repository %q is already bound to resource %q",
			git.ErrResourceMismatch, repository, existingPolicy.ResourceID)
	}
	if wantResource != "" {
		for _, otherName := range parsed.PolicyNames() {
			if otherName == repository {
				continue
			}
			if otherPolicy, ok := parsed.Policy(otherName); ok && otherPolicy.ResourceID == wantResource {
				return RepositoryProvisionResult{}, fmt.Errorf("%w: resource %q is already bound to repository %q",
					git.ErrResourceMismatch, wantResource, otherName)
			}
		}
	}
	if !hasPolicy {
		if err := requireDefaultRepositoryPolicyForBranch(repository, config.ResourceID, defaultBranch, preset); err != nil {
			return RepositoryProvisionResult{}, err
		}
	}
	created, initialCommit, err := ensureProvisionedRepositoryWithBranch(ctx, tenantDirectory, repositoryPath, config.HookBinaryPath, defaultBranch, initCommit, config.Executor)
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	if hasPolicy {
		// The repository already has rules. Converge without appending a
		// duplicate block or adding the defaults over an Admin's restriction.
		return RepositoryProvisionResult{
			RepositoryPath: repositoryPath,
			Repository:     repository,
			Policy:         preset,
			InitialCommit:  initialCommit,
			Created:        created,
		}, nil
	}
	candidate := appendRepositoryPolicyWithResourceBranchAndPreset(accepted, repository, config.ResourceID, defaultBranch, preset)
	if _, err := policy.installCommittedPolicyWithMessage(ctx, lock, parent, candidate, repositoryPolicyCommitMessage(repository)); err != nil {
		return RepositoryProvisionResult{
			RepositoryPath: repositoryPath,
			Repository:     repository,
			Policy:         preset,
			InitialCommit:  initialCommit,
			Created:        created,
		}, err
	}
	return RepositoryProvisionResult{
		RepositoryPath: repositoryPath,
		Repository:     repository,
		Policy:         preset,
		InitialCommit:  initialCommit,
		Created:        created,
	}, nil
}

// EnsureBareRepository idempotently initializes one bare tenant repository
// with the files ref backend, `main` HEAD and managed hooks under the tenant
// provisioning lock, or validates and updates the managed hooks of an existing
// repository. Unlike ProvisionRepository, it never commits to the admin
// repository.
func EnsureBareRepository(ctx context.Context, config BareProvisionConfig) (RepositoryProvisionResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if config.Executor == nil {
		return RepositoryProvisionResult{}, fmt.Errorf("bare repository provisioning has no git command executor")
	}
	if strings.TrimSpace(config.HookBinaryPath) == "" {
		return RepositoryProvisionResult{}, fmt.Errorf("bare repository provisioning has no hook binary path")
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return RepositoryProvisionResult{}, err
	}
	adminPath := filepath.Join(filepath.Clean(config.TenantDirectory), AdminRepository)
	tenantDirectory, repositoryPath, _, repository, err := repositoryProvisionPaths(RepositoryProvisionConfig{
		TenantID:            config.TenantID,
		TenantDirectory:     config.TenantDirectory,
		RepositoryPath:      config.RepositoryPath,
		AdminRepositoryPath: adminPath,
		HookBinaryPath:      config.HookBinaryPath,
		Executor:            config.Executor,
	})
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := os.MkdirAll(tenantDirectory, 0o700); err != nil {
		return RepositoryProvisionResult{}, fmt.Errorf("ensure tenant directory %q: %w", tenantDirectory, err)
	}
	info, err := os.Lstat(tenantDirectory)
	if err != nil {
		return RepositoryProvisionResult{}, fmt.Errorf("inspect tenant directory %q: %w", tenantDirectory, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return RepositoryProvisionResult{}, fmt.Errorf("%w: tenant directory %q is not a directory", ErrRepositoryProvisionContainment, tenantDirectory)
	}
	release, err := acquireProvisionLock(ctx, tenantDirectory)
	if err != nil {
		return RepositoryProvisionResult{}, fmt.Errorf("lock tenant repository provisioning: %w", err)
	}
	defer release()

	if err := requireRepositoryProvisionContainment(tenantDirectory, repositoryPath); err != nil {
		return RepositoryProvisionResult{}, err
	}
	if err := refuseNestedRepositoryDestination(ctx, tenantDirectory, repositoryPath, config.Executor); err != nil {
		return RepositoryProvisionResult{}, err
	}
	created, err := ensureProvisionedRepository(ctx, tenantDirectory, repositoryPath, config.HookBinaryPath, config.Executor)
	if err != nil {
		return RepositoryProvisionResult{}, err
	}
	return RepositoryProvisionResult{
		RepositoryPath: repositoryPath,
		Repository:     repository,
		Created:        created,
	}, nil
}

// repositoryProvisionPaths resolves and validates the three provisioning paths.
func repositoryProvisionPaths(config RepositoryProvisionConfig) (string, string, string, string, error) {
	if strings.TrimSpace(config.TenantDirectory) == "" {
		return "", "", "", "", fmt.Errorf("%w: tenant directory is empty", ErrRepositoryProvisionContainment)
	}
	if strings.TrimSpace(config.RepositoryPath) == "" {
		return "", "", "", "", fmt.Errorf("%w: repository path is empty", ErrRepositoryProvisionContainment)
	}
	if strings.TrimSpace(config.AdminRepositoryPath) == "" {
		return "", "", "", "", fmt.Errorf("%w: admin repository path is empty", ErrRepositoryProvisionContainment)
	}
	tenantDirectory, err := filepath.Abs(config.TenantDirectory)
	if err != nil {
		return "", "", "", "", fmt.Errorf("%w: resolve tenant directory: %v", ErrRepositoryProvisionContainment, err)
	}
	tenantDirectory = filepath.Clean(tenantDirectory)
	repositoryPath, err := filepath.Abs(config.RepositoryPath)
	if err != nil {
		return "", "", "", "", fmt.Errorf("%w: resolve repository path: %v", ErrRepositoryProvisionContainment, err)
	}
	repositoryPath = filepath.Clean(repositoryPath)
	adminRepositoryPath, err := filepath.Abs(config.AdminRepositoryPath)
	if err != nil {
		return "", "", "", "", fmt.Errorf("%w: resolve admin repository path: %v", ErrRepositoryProvisionContainment, err)
	}
	adminRepositoryPath = filepath.Clean(adminRepositoryPath)
	if adminRepositoryPath != filepath.Join(tenantDirectory, AdminRepository) {
		return "", "", "", "", fmt.Errorf("%w: admin repository %q is not directly under tenant directory %q",
			ErrRepositoryProvisionContainment, adminRepositoryPath, tenantDirectory)
	}
	relative, err := filepath.Rel(tenantDirectory, repositoryPath)
	if err != nil || relative == "." || relative == ".." ||
		strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", "", "", "", fmt.Errorf("%w: repository %q is not inside tenant directory %q",
			ErrRepositoryProvisionContainment, repositoryPath, tenantDirectory)
	}
	repository := filepath.ToSlash(relative)
	if repository == AdminRepository || strings.HasPrefix(repository, AdminRepository+"/") {
		return "", "", "", "", fmt.Errorf("%w: %q is the trusted admin repository",
			ErrRepositoryProvisionDestination, repository)
	}
	if err := requireRepositoryProvisionContainment(tenantDirectory, repositoryPath); err != nil {
		return "", "", "", "", err
	}
	return tenantDirectory, repositoryPath, adminRepositoryPath, repository, nil
}

// requireRepositoryProvisionContainment refuses a repository path whose
// existing ancestors resolve outside the tenant directory, including a
// symlinked parent or destination.
func requireRepositoryProvisionContainment(tenantDirectory, repositoryPath string) error {
	resolvedTenant, err := resolveExisting(tenantDirectory)
	if err != nil {
		return fmt.Errorf("%w: resolve tenant directory: %v", ErrRepositoryProvisionContainment, err)
	}
	resolvedRepository, err := resolveExisting(repositoryPath)
	if err != nil {
		return fmt.Errorf("%w: resolve repository path: %v", ErrRepositoryProvisionContainment, err)
	}
	if !within(resolvedTenant, resolvedRepository) {
		return fmt.Errorf("%w: repository %q resolves outside tenant directory %q",
			ErrRepositoryProvisionContainment, repositoryPath, tenantDirectory)
	}
	return nil
}

// validateRepositoryProvisionAdmin proves the trusted admin repository is the
// provisioned one and its accepted policy is readable and acceptable.
func validateRepositoryProvisionAdmin(ctx context.Context, adminRepositoryPath string, executor git.CommandExecutor) error {
	provisioner := &adminProvisioner{repositoryPath: adminRepositoryPath, executor: executor}
	if err := provisioner.validateExistingRepository(ctx); err != nil {
		return err
	}
	policy, err := NewCommittedPolicy(CommittedPolicyConfig{
		RepositoryPath: adminRepositoryPath,
		Executor:       executor,
	})
	if err != nil {
		return err
	}
	_, err = policy.Current(ctx)
	return err
}

// ensureProvisionedRepository initializes the bare repository when the
// destination is absent or an empty directory, adopts an existing valid one,
// and refuses every other existing destination. It returns whether this attempt
// initialized the repository.
func ensureProvisionedRepository(ctx context.Context, tenantDirectory, repositoryPath, hookBinary string, executor git.CommandExecutor) (bool, error) {
	created, _, err := ensureProvisionedRepositoryWithBranch(ctx, tenantDirectory, repositoryPath, hookBinary, provisioningInitialBranch, false, executor)
	return created, err
}

func ensureProvisionedRepositoryWithBranch(ctx context.Context, tenantDirectory, repositoryPath, hookBinary, defaultBranch string, initCommit bool, executor git.CommandExecutor) (bool, string, error) {
	info, err := os.Lstat(repositoryPath)
	switch {
	case os.IsNotExist(err):
		commit, err := publishProvisionedRepositoryWithBranch(ctx, tenantDirectory, repositoryPath, hookBinary, defaultBranch, initCommit, executor)
		if err != nil {
			return false, "", err
		}
		return true, commit, nil
	case err != nil:
		return false, "", fmt.Errorf("inspect repository destination %q: %w", repositoryPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, "", fmt.Errorf("%w: repository destination %q is a symbolic link",
			ErrRepositoryProvisionContainment, repositoryPath)
	}
	if !info.IsDir() {
		return false, "", fmt.Errorf("%w: repository destination %q is not a directory",
			ErrRepositoryProvisionDestination, repositoryPath)
	}
	entries, err := os.ReadDir(repositoryPath)
	if err != nil {
		return false, "", fmt.Errorf("inspect repository destination %q: %w", repositoryPath, err)
	}
	if len(entries) == 0 {
		commit, err := publishProvisionedRepositoryWithBranch(ctx, tenantDirectory, repositoryPath, hookBinary, defaultBranch, initCommit, executor)
		if err != nil {
			return false, "", err
		}
		return true, commit, nil
	}
	if err := validateProvisionedRepositoryWithBranch(ctx, repositoryPath, defaultBranch, executor); err != nil {
		return false, "", err
	}
	// An established repository is adopted as it is, but the managed hooks are
	// the only enforcement point and must be present before the next push.
	// InstallHooks preserves a matching hook and refuses a foreign one.
	if _, err := InstallHooks(HooksConfig{RepositoryPath: repositoryPath, BinaryPath: hookBinary}); err != nil {
		return false, "", fmt.Errorf("install managed repository hooks: %w", err)
	}
	if err := normalizeProvisionedTree(repositoryPath); err != nil {
		return false, "", fmt.Errorf("normalize provisioned repository: %w", err)
	}
	return false, "", nil
}

// publishProvisionedRepositoryWithBranch builds the complete repository,
// including its optional initial empty root commit, managed hooks and private
// modes, in a private sibling staging directory and publishes it with one
// same-filesystem rename. A concurrently running service therefore either sees
// no repository or sees one whose hooks and initial commit are already in
// place, never a reachable hookless window.
func publishProvisionedRepositoryWithBranch(ctx context.Context, tenantDirectory, repositoryPath, hookBinary, defaultBranch string, initCommit bool, executor git.CommandExecutor) (string, error) {
	if strings.TrimSpace(defaultBranch) == "" {
		defaultBranch = provisioningInitialBranch
	}
	expectedHead := "refs/heads/" + defaultBranch
	staging, err := os.MkdirTemp(tenantDirectory, provisioningRepositoryStagingPrefix)
	if err != nil {
		return "", fmt.Errorf("create private repository staging directory: %w", err)
	}
	published := false
	defer func() {
		if !published {
			_ = os.RemoveAll(staging)
		}
	}()
	if err := os.Chmod(staging, 0o700); err != nil {
		return "", fmt.Errorf("set repository staging directory mode: %w", err)
	}
	if err := initializeBareRepositoryWithBranch(ctx, staging, defaultBranch, executor); err != nil {
		return "", err
	}
	format, err := runRequiredCommand(ctx, executor, "--git-dir="+staging, "rev-parse", "--show-ref-format")
	if err != nil || format != refStorageFiles {
		return "", fmt.Errorf("repository staging directory has ref storage %q; want %s", format, refStorageFiles)
	}
	head, err := runRequiredCommand(ctx, executor, "--git-dir="+staging, "symbolic-ref", "HEAD")
	if err != nil || head != expectedHead {
		return "", fmt.Errorf("repository staging directory HEAD is %q; want %s", head, expectedHead)
	}
	var initialCommit string
	if initCommit {
		initialCommit, err = seedInitialEmptyCommit(ctx, staging, defaultBranch, executor)
		if err != nil {
			return "", err
		}
	}
	if _, err := InstallHooks(HooksConfig{RepositoryPath: staging, BinaryPath: hookBinary}); err != nil {
		return "", fmt.Errorf("install managed repository hooks: %w", err)
	}
	if err := normalizeProvisionedTree(staging); err != nil {
		return "", fmt.Errorf("normalize provisioned repository: %w", err)
	}
	if err := syncProvisionedTree(staging); err != nil {
		return "", err
	}
	// Publication is one rename. The destination is absent or an empty
	// directory under the tenant lock. os.Rename refuses to replace an existing
	// directory, so remove a destination this attempt classified as empty just
	// before publishing; a concurrent creator makes that remove or the rename
	// fail instead of merging trees.
	if err := os.MkdirAll(filepath.Dir(repositoryPath), 0o750); err != nil {
		return "", fmt.Errorf("create repository parent: %w", err)
	}
	if info, err := os.Lstat(repositoryPath); err == nil {
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: repository destination %q is not an empty directory",
				ErrRepositoryProvisionDestination, repositoryPath)
		}
		entries, err := os.ReadDir(repositoryPath)
		if err != nil || len(entries) != 0 {
			return "", fmt.Errorf("%w: repository destination %q is not empty",
				ErrRepositoryProvisionDestination, repositoryPath)
		}
		if err := os.Remove(repositoryPath); err != nil {
			return "", fmt.Errorf("%w: remove empty repository destination %q: %v",
				ErrRepositoryProvisionDestination, repositoryPath, err)
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("inspect repository destination %q: %w", repositoryPath, err)
	}
	if err := os.Rename(staging, repositoryPath); err != nil {
		return "", fmt.Errorf("publish repository: %w", err)
	}
	published = true
	if err := syncDirectory(tenantDirectory); err != nil {
		return "", fmt.Errorf("repository published but the tenant directory was not flushed: %w", err)
	}
	if err := syncDirectory(filepath.Dir(tenantDirectory)); err != nil {
		return "", fmt.Errorf("repository published but the storage root was not flushed: %w", err)
	}
	return initialCommit, nil
}

// seedInitialEmptyCommit writes one parentless empty root commit on
// refs/heads/<defaultBranch> inside a newly staged bare repository so `git
// clone`, `git worktree add` and pipelines work immediately without a bootstrap
// push. It uses compare-and-swap creation (empty old value) so it can never
// overwrite an existing ref.
func seedInitialEmptyCommit(ctx context.Context, repositoryPath, defaultBranch string, executor git.CommandExecutor) (string, error) {
	workDir, err := os.MkdirTemp(filepath.Dir(repositoryPath), ".seed-initial-@")
	if err != nil {
		return "", fmt.Errorf("create initial commit staging directory: %w", err)
	}
	defer os.RemoveAll(workDir)
	if err := os.Chmod(workDir, 0o700); err != nil {
		return "", fmt.Errorf("set initial commit staging directory mode: %w", err)
	}
	emptyIndex := filepath.Join(workDir, "index")
	indexContext := WithCommandEnvironment(ctx, []string{"GIT_INDEX_FILE=" + emptyIndex})
	tree, err := runRequiredCommand(indexContext, executor, "--git-dir="+repositoryPath, "write-tree")
	if err != nil {
		return "", fmt.Errorf("write initial empty tree: %w", err)
	}
	if !validPolicyCommit(tree) {
		return "", fmt.Errorf("initial empty tree id %q is not an object id", tree)
	}
	date := time.Now().UTC().Format(time.RFC3339)
	identityContext := WithCommandEnvironment(ctx, []string{
		"GIT_AUTHOR_NAME=" + provisioningAgentName,
		"GIT_AUTHOR_EMAIL=" + provisioningAgentEmail,
		"GIT_COMMITTER_NAME=" + provisioningAgentName,
		"GIT_COMMITTER_EMAIL=" + provisioningAgentEmail,
		"GIT_AUTHOR_DATE=" + date,
		"GIT_COMMITTER_DATE=" + date,
	})
	commit, err := runRequiredCommand(identityContext, executor, "--git-dir="+repositoryPath,
		"-c", "user.name="+provisioningAgentName,
		"-c", "user.email="+provisioningAgentEmail,
		"commit-tree", tree, "-m", "Initial commit")
	if err != nil {
		return "", fmt.Errorf("create initial empty root commit: %w", err)
	}
	if !validPolicyCommit(commit) {
		return "", fmt.Errorf("initial commit id %q is not an object id", commit)
	}
	ref := "refs/heads/" + defaultBranch
	if _, err := runRequiredCommand(ctx, executor, "--git-dir="+repositoryPath,
		"update-ref", ref, commit, ""); err != nil {
		return "", fmt.Errorf("point %s at initial commit: %w", ref, err)
	}
	return commit, nil
}

// refuseNestedRepositoryDestination refuses a destination below an existing
// bare repository. Without this a name such as shop/hooks/nested would create a
// repository inside shop's own directory, where the outer repository's hooks
// and policy lookups do not apply.
func refuseNestedRepositoryDestination(ctx context.Context, tenantDirectory, repositoryPath string, executor git.CommandExecutor) error {
	for current := filepath.Dir(repositoryPath); current != tenantDirectory; current = filepath.Dir(current) {
		if !within(tenantDirectory, current) {
			break
		}
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("inspect repository ancestor %q: %w", current, err)
		}
		if !info.IsDir() {
			continue
		}
		result, err := executor.Run(ctx, git.Command{
			Name: "git",
			Args: []string{"--git-dir=" + current, "rev-parse", "--is-bare-repository"},
		})
		if err != nil {
			return err
		}
		if result.ExitCode == 0 && strings.TrimSpace(string(result.Stdout)) == "true" {
			return fmt.Errorf("%w: repository %q is inside the existing bare repository %q",
				ErrRepositoryProvisionDestination, repositoryPath, current)
		}
	}
	return nil
}

// initializeBareRepositoryWithBranch creates the bare repository with the exact
// transport configuration and defaultBranch HEAD the service expects. It sets
// no ref policy in Git configuration: access rules belong to the committed
// admin policy.
func initializeBareRepositoryWithBranch(ctx context.Context, repositoryPath, defaultBranch string, executor git.CommandExecutor) error {
	if strings.TrimSpace(defaultBranch) == "" {
		defaultBranch = provisioningInitialBranch
	}
	headRef := "refs/heads/" + defaultBranch
	if err := os.MkdirAll(filepath.Dir(repositoryPath), 0o750); err != nil {
		return fmt.Errorf("create repository parent: %w", err)
	}
	commands := [][]string{
		{"init", "--bare", "--quiet",
			"--ref-format=" + refStorageFiles,
			"--initial-branch=" + defaultBranch, repositoryPath},
		{"--git-dir=" + repositoryPath, "symbolic-ref", "HEAD", headRef},
		{"--git-dir=" + repositoryPath, "config", "receive.advertiseAtomic", "true"},
		{"--git-dir=" + repositoryPath, "config", "receive.advertisePushOptions", "true"},
		{"--git-dir=" + repositoryPath, "config", "http.receivepack", "true"},
	}
	for _, args := range commands {
		if _, err := runRequiredCommand(ctx, executor, args...); err != nil {
			return fmt.Errorf("initialize bare repository: %w", err)
		}
	}
	return nil
}

// validateProvisionedRepositoryWithBranch proves an existing destination is the
// bare repository initializeBareRepositoryWithBranch creates. It never writes.
func validateProvisionedRepositoryWithBranch(ctx context.Context, repositoryPath, defaultBranch string, executor git.CommandExecutor) error {
	if strings.TrimSpace(defaultBranch) == "" {
		defaultBranch = provisioningInitialBranch
	}
	expectedHead := "refs/heads/" + defaultBranch
	if _, err := os.Lstat(filepath.Join(repositoryPath, "reftable")); err == nil {
		return fmt.Errorf("%w: repository %q has a reftable ref store",
			ErrRepositoryProvisionDestination, repositoryPath)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("%w: inspect repository %q ref store: %v",
			ErrRepositoryProvisionDestination, repositoryPath, err)
	}
	format, err := runRequiredCommand(ctx, executor, "--git-dir="+repositoryPath, "rev-parse", "--show-ref-format")
	if err != nil || format != refStorageFiles {
		return fmt.Errorf("%w: repository %q is not the provisioned files-backend bare repository",
			ErrRepositoryProvisionDestination, repositoryPath)
	}
	bare, err := runRequiredCommand(ctx, executor, "--git-dir="+repositoryPath, "rev-parse", "--is-bare-repository")
	if err != nil || bare != "true" {
		return fmt.Errorf("%w: repository %q is not a bare repository",
			ErrRepositoryProvisionDestination, repositoryPath)
	}
	head, err := runRequiredCommand(ctx, executor, "--git-dir="+repositoryPath, "symbolic-ref", "HEAD")
	if err != nil || head != expectedHead {
		return fmt.Errorf("%w: repository %q HEAD is not %s",
			ErrRepositoryProvisionDestination, repositoryPath, expectedHead)
	}
	for name, key := range map[string][2]string{
		"atomic receives":     {"receive.advertiseAtomic", "true"},
		"smart-HTTP receives": {"http.receivepack", "true"},
	} {
		value, err := runRequiredCommand(ctx, executor, "--git-dir="+repositoryPath, "config", "--bool", key[0])
		if err != nil || value != key[1] {
			return fmt.Errorf("%w: repository %q does not enable %s",
				ErrRepositoryProvisionDestination, repositoryPath, name)
		}
	}
	// No update hook is ever installed; an existing one is a foreign mutation
	// path and is refused, never removed.
	if _, err := os.Lstat(filepath.Join(repositoryPath, "hooks", "update")); err == nil {
		return fmt.Errorf("%w: repository %q has an update hook",
			ErrRepositoryProvisionDestination, repositoryPath)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("%w: inspect repository %q update hook: %v",
			ErrRepositoryProvisionDestination, repositoryPath, err)
	}
	return nil
}

// appendRepositoryPolicyWithResourceBranchAndPreset appends one repository
// stanza under the selected preset to the accepted policy bytes, keeping a
// blank separator and never altering the existing text.
func appendRepositoryPolicyWithResourceBranchAndPreset(accepted []byte, repository, resourceID, defaultBranch, preset string) []byte {
	var builder strings.Builder
	builder.Write(accepted)
	if len(accepted) > 0 {
		if accepted[len(accepted)-1] != '\n' {
			builder.WriteString("\n")
		}
		builder.WriteString("\n")
	}
	builder.WriteString(repositoryPolicyWithResourceBranchAndPreset(repository, resourceID, defaultBranch, preset))
	return []byte(builder.String())
}

// installCommittedPolicyWithMessage writes the candidate policy as one commit whose parent
// is the accepted commit and moves the trusted ref with a compare-and-swap. It
// uses the same bounded plumbing and explicit service identity tenant
// provisioning uses, and proves the committed blob before reporting success.
func (policy *CommittedPolicy) installCommittedPolicyWithMessage(ctx context.Context, lock *os.File, parent string, candidate []byte, message string) (string, error) {
	// The candidate is checked before anything becomes durable, and in
	// particular before the trusted ref moves: a policy that is too large or
	// does not parse, or that would lock the admin role out of its own policy
	// ref, must leave the accepted policy exactly as it was. The later
	// post-commit verification repeats these checks against what was actually
	// stored, so it proves the stored bytes rather than the candidate.
	if len(candidate) > MaxCommittedPolicyBytes {
		return "", fmt.Errorf("%w: %d bytes exceeds %d", ErrCommittedPolicyTooLarge, len(candidate), MaxCommittedPolicyBytes)
	}
	parsedCandidate, err := git.ParseConfig(candidate)
	if err != nil {
		return "", fmt.Errorf("candidate repository policy does not parse: %w", err)
	}
	if err := requireAdminWriteOfPolicyRef(parsedCandidate); err != nil {
		return "", fmt.Errorf("candidate repository policy is not accepted: %w", err)
	}
	repositoryPath := policy.repositoryPath
	workDirectory, err := os.MkdirTemp(filepath.Dir(repositoryPath), provisioningRepositoryStagingPrefix)
	if err != nil {
		return "", fmt.Errorf("create private repository-provisioning directory: %w", err)
	}
	defer os.RemoveAll(workDirectory)
	if err := os.Chmod(workDirectory, 0o700); err != nil {
		return "", fmt.Errorf("set repository-provisioning directory mode: %w", err)
	}
	policyPath := filepath.Join(workDirectory, "git.conf")
	if err := os.WriteFile(policyPath, candidate, 0o600); err != nil {
		return "", fmt.Errorf("write repository policy: %w", err)
	}
	blob, err := runRequiredCommand(ctx, policy.executor,
		"--git-dir="+repositoryPath, "hash-object", "-w", "--no-filters", policyPath)
	if err != nil {
		return "", fmt.Errorf("store repository policy blob: %w", err)
	}
	if !validPolicyCommit(blob) {
		return "", fmt.Errorf("repository policy blob id %q is not an object id", blob)
	}
	indexPath := filepath.Join(workDirectory, "index")
	indexContext := WithCommandEnvironment(ctx, []string{"GIT_INDEX_FILE=" + indexPath})
	if _, err := runRequiredCommand(indexContext, policy.executor, "--git-dir="+repositoryPath,
		"update-index", "--add", "--cacheinfo", "100644,"+blob+","+CommittedPolicyFile); err != nil {
		return "", fmt.Errorf("index repository policy: %w", err)
	}
	tree, err := runRequiredCommand(indexContext, policy.executor, "--git-dir="+repositoryPath, "write-tree")
	if err != nil {
		return "", fmt.Errorf("write repository policy tree: %w", err)
	}
	if !validPolicyCommit(tree) {
		return "", fmt.Errorf("repository policy tree id %q is not an object id", tree)
	}
	date := time.Now().UTC().Format(time.RFC3339)
	identityContext := WithCommandEnvironment(ctx, []string{
		"GIT_AUTHOR_NAME=" + provisioningAgentName,
		"GIT_AUTHOR_EMAIL=" + provisioningAgentEmail,
		"GIT_COMMITTER_NAME=" + provisioningAgentName,
		"GIT_COMMITTER_EMAIL=" + provisioningAgentEmail,
		"GIT_AUTHOR_DATE=" + date,
		"GIT_COMMITTER_DATE=" + date,
	})
	commit, err := runRequiredCommand(identityContext, policy.executor, "--git-dir="+repositoryPath,
		"-c", "user.name="+provisioningAgentName,
		"-c", "user.email="+provisioningAgentEmail,
		"commit-tree", tree, "-p", parent, "-m", message)
	if err != nil {
		return "", fmt.Errorf("commit repository policy: %w", err)
	}
	if !validPolicyCommit(commit) {
		return "", fmt.Errorf("repository policy commit id %q is not an object id", commit)
	}
	// This is the only child capable of moving the accepted policy. Keep the
	// file close-on-exec for all other plumbing and ordinary Git commands.
	updateCtx := context.WithValue(ctx, policyUpdateLockKey{}, lock)
	if _, err := runRequiredCommand(updateCtx, policy.executor, "--git-dir="+repositoryPath,
		"update-ref", CommittedPolicyRef, commit, parent); err != nil {
		return "", fmt.Errorf("point %s at the repository policy commit: %w", CommittedPolicyRef, err)
	}
	committed, err := policy.executor.Run(ctx, git.Command{Name: "git", Args: []string{
		"--git-dir=" + repositoryPath, "cat-file", "blob", CommittedPolicyRef + ":" + CommittedPolicyFile,
	}})
	if err != nil {
		return "", fmt.Errorf("read committed repository policy: %w", err)
	}
	if committed.ExitCode != 0 {
		return "", fmt.Errorf("committed repository policy is unreadable: %s",
			strings.TrimSpace(string(committed.Stderr)))
	}
	if string(committed.Stdout) != string(candidate) {
		return "", fmt.Errorf("committed repository policy differs from the candidate")
	}
	parsed, err := git.ParseConfig(committed.Stdout)
	if err != nil {
		return "", fmt.Errorf("committed repository policy does not parse: %w", err)
	}
	if err := requireAdminWriteOfPolicyRef(parsed); err != nil {
		return "", fmt.Errorf("committed repository policy is not accepted: %w", err)
	}
	return commit, nil
}

// runRequiredCommand runs one native git command through the exact executor
// seam and requires a zero exit code. Diagnostics are bounded to the command's
// own stderr; no credential is ever echoed.
func runRequiredCommand(ctx context.Context, executor git.CommandExecutor, args ...string) (string, error) {
	result, err := executor.Run(ctx, git.Command{Name: "git", Args: args})
	if err != nil {
		return "", err
	}
	if result.ExitCode != 0 {
		return "", fmt.Errorf("git %s exited %d: %s", strings.Join(args, " "), result.ExitCode,
			strings.TrimSpace(string(result.Stderr)))
	}
	return strings.TrimSpace(string(result.Stdout)), nil
}
