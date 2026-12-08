package api

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// Repository onboarding and discovery wire vocabulary.
//
// A repository operation coordinates Git companion provisioning and the
// project's Git resource binding while keeping Git storage ownership and
// access-rule evaluation inside the independent Userland Git service.

// DefaultRepositoryBranch is the default initial branch when a caller omits
// default_branch on repository.create.
const DefaultRepositoryBranch = "main"

// Repository policy presets accepted by repository.create.
const (
	// RepositoryPolicyGoverned is the default repository policy: protected
	// default branch requiring verified execution, reviewer approval and
	// disjoint rebase, with open work branches for admins, engineers,
	// executions and project-scoped services.
	RepositoryPolicyGoverned = "governed"
	// RepositoryPolicyOpen is an optional prototype preset that grants admins,
	// engineers and executions direct fast-forward writes on the default branch
	// without approval gates.
	RepositoryPolicyOpen = "open"
)

// DefaultRepositoryReviewerRole is the default human reviewer role when a
// caller omits reviewer on repository.protect.
const DefaultRepositoryReviewerRole = "reviewer"

// DefaultRepositoryApproveRebaseMode is the rebase-approval mode applied by
// repository.protect and governed repository provisioning.
const DefaultRepositoryApproveRebaseMode = "disjoint"

// RepositoryCreateRequest is the repository.create input. The project is
// carried explicitly for MCP callers and is optional for REST callers whose
// route supplies it.
type RepositoryCreateRequest struct {
	ProjectID        string            `json:"project_id,omitempty" schema:"id"`
	Name             string            `json:"name"`
	DefaultBranch    string            `json:"default_branch,omitempty"`
	Policy           string            `json:"policy,omitempty"`
	Init             *bool             `json:"init,omitempty"`
	ResourceID       string            `json:"resource_id,omitempty" schema:"id"`
	BindingID        string            `json:"binding_id,omitempty" schema:"id"`
	EnforcingService string            `json:"enforcing_service,omitempty" schema:"id"`
	TrustedOrigins   []string          `json:"trusted_origins,omitempty"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// Validate checks the optional project/resource/binding/service identities, the
// tenant-relative repository name, optional branch name, optional policy
// preset, trusted origins and bounded metadata.
func (request RepositoryCreateRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if !ValidRepositoryName(request.Name) {
		return invalid("repository name %q is invalid", request.Name)
	}
	if request.Name == "admin" || strings.HasPrefix(request.Name, "admin/") {
		return invalid("repository name %q is reserved", request.Name)
	}
	if request.DefaultBranch != "" && !ValidBranchName(request.DefaultBranch) {
		return invalid("default_branch %q is invalid", request.DefaultBranch)
	}
	if request.Policy != "" && !ValidRepositoryPolicy(request.Policy) {
		return invalid("policy %q must be %q or %q", request.Policy, RepositoryPolicyGoverned, RepositoryPolicyOpen)
	}
	if request.ResourceID != "" && !validID(request.ResourceID) {
		return invalid("resource_id is invalid")
	}
	if request.BindingID != "" && !validID(request.BindingID) {
		return invalid("binding_id is invalid")
	}
	if request.EnforcingService != "" && !validID(request.EnforcingService) {
		return invalid("enforcing_service is invalid")
	}
	if request.TrustedOrigins != nil {
		if err := validateTrustedOrigins(request.TrustedOrigins); err != nil {
			return err
		}
	}
	return validateBindingMetadata(request.Metadata)
}

// RepositoryCreateResult is the repository.create result.
type RepositoryCreateResult struct {
	Name             string            `json:"name"`
	ResourceID       string            `json:"resource_id"`
	BindingID        string            `json:"binding_id"`
	EnforcingService string            `json:"enforcing_service"`
	DefaultBranch    string            `json:"default_branch"`
	Policy           string            `json:"policy,omitempty"`
	InitialCommit    string            `json:"initial_commit,omitempty"`
	CloneURL         string            `json:"clone_url,omitempty"`
	TrustedOrigins   []string          `json:"trusted_origins"`
	Version          uint64            `json:"version" schema:"version"`
	Created          bool              `json:"created"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// Validate checks the repository identity, resource binding fields and version.
func (result RepositoryCreateResult) Validate() error {
	if !ValidRepositoryName(result.Name) {
		return invalid("repository name %q is invalid", result.Name)
	}
	if !validID(result.ResourceID) {
		return invalid("resource_id is invalid")
	}
	if !validID(result.BindingID) {
		return invalid("binding_id is invalid")
	}
	if !validID(result.EnforcingService) {
		return invalid("enforcing_service is invalid")
	}
	if !ValidBranchName(result.DefaultBranch) {
		return invalid("default_branch %q is invalid", result.DefaultBranch)
	}
	if result.Policy != "" && !ValidRepositoryPolicy(result.Policy) {
		return invalid("policy %q must be %q or %q", result.Policy, RepositoryPolicyGoverned, RepositoryPolicyOpen)
	}
	if result.InitialCommit != "" && !validCommitOID(result.InitialCommit) {
		return invalid("initial_commit %q is invalid", result.InitialCommit)
	}
	if err := validateTrustedOrigins(result.TrustedOrigins); err != nil {
		return err
	}
	if err := validateBindingMetadata(result.Metadata); err != nil {
		return err
	}
	if result.Version == 0 {
		return invalid("repository binding version must be positive")
	}
	return nil
}

// RepositoryGrantRequest is the repository.grant input. Exactly one of
// ServiceID or Role must be specified. Refs is optional for repository-wide
// rules (such as R) and otherwise must be an anchored Git ref or trailing-slash
// prefix under refs/.
type RepositoryGrantRequest struct {
	ProjectID  string `json:"project_id,omitempty" schema:"id"`
	Repository string `json:"repository"`
	ServiceID  string `json:"service_id,omitempty" schema:"id"`
	Role       string `json:"role,omitempty"`
	Refs       string `json:"refs,omitempty"`
	Permission string `json:"permission"`
}

// Validate checks the repository name, exclusive principal selection, ref
// syntax and grant permission.
func (request RepositoryGrantRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if !ValidRepositoryName(request.Repository) {
		return invalid("repository name %q is invalid", request.Repository)
	}
	if request.Repository == "admin" || strings.HasPrefix(request.Repository, "admin/") {
		return invalid("repository name %q is reserved", request.Repository)
	}
	hasService := request.ServiceID != ""
	hasRole := request.Role != ""
	if hasService == hasRole {
		return invalid("exactly one of service_id or role must be specified")
	}
	if hasService {
		if !validID(request.ServiceID) || validHumanRole(request.ServiceID) {
			return invalid("service_id %q is invalid", request.ServiceID)
		}
	}
	if hasRole {
		if !ValidGitPrincipalRole(request.Role) {
			return invalid("role %q is not a valid git principal role", request.Role)
		}
	}
	if request.Refs != "" && !ValidGitRef(request.Refs) {
		return invalid("refs %q must be an anchored ref or prefix under refs/", request.Refs)
	}
	if !ValidGitGrantPermission(request.Permission) {
		return invalid("permission %q must be R, RW, or RW+", request.Permission)
	}
	return nil
}

// RepositoryGrantResult is the repository.grant result.
type RepositoryGrantResult struct {
	Repository   string `json:"repository"`
	Principal    string `json:"principal"`
	Refs         string `json:"refs,omitempty"`
	Permission   string `json:"permission"`
	Changed      bool   `json:"changed"`
	PolicyCommit string `json:"policy_commit,omitempty"`
}

// Validate checks every repository.grant result member.
func (result RepositoryGrantResult) Validate() error {
	if !ValidRepositoryName(result.Repository) {
		return invalid("repository name %q is invalid", result.Repository)
	}
	if !ValidGitPrincipal(result.Principal) {
		return invalid("principal %q is invalid", result.Principal)
	}
	if result.Refs != "" && !ValidGitRef(result.Refs) {
		return invalid("refs %q is invalid", result.Refs)
	}
	if !ValidGitGrantPermission(result.Permission) {
		return invalid("permission %q must be R, RW, or RW+", result.Permission)
	}
	if result.PolicyCommit != "" && !validCommitOID(result.PolicyCommit) {
		return invalid("policy_commit %q is invalid", result.PolicyCommit)
	}
	return nil
}

// RepositoryProtectRequest is the repository.protect input. It upgrades a
// repository branch in admin/conf/git.conf to governed protection:
// RW refs/heads/<branch> = @execution, option approve.refs/heads/<branch> =
// <reviewer>, and option approve-rebase.refs/heads/<branch> = disjoint.
type RepositoryProtectRequest struct {
	ProjectID  string `json:"project_id,omitempty" schema:"id"`
	Repository string `json:"repository"`
	Branch     string `json:"branch,omitempty"`
	Reviewer   string `json:"reviewer,omitempty"`
}

// Validate checks the repository name, optional branch name and optional
// reviewer role.
func (request RepositoryProtectRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if !ValidRepositoryName(request.Repository) {
		return invalid("repository name %q is invalid", request.Repository)
	}
	if request.Repository == "admin" || strings.HasPrefix(request.Repository, "admin/") {
		return invalid("repository name %q is reserved", request.Repository)
	}
	if request.Branch != "" && !ValidBranchName(request.Branch) {
		return invalid("branch %q is invalid", request.Branch)
	}
	if request.Reviewer != "" && !validHumanRole(request.Reviewer) {
		return invalid("reviewer %q is not a valid human role", request.Reviewer)
	}
	return nil
}

// RepositoryProtectResult is the repository.protect result.
type RepositoryProtectResult struct {
	Repository    string `json:"repository"`
	Branch        string `json:"branch"`
	Reviewer      string `json:"reviewer"`
	ApproveRebase string `json:"approve_rebase"`
	Changed       bool   `json:"changed"`
	PolicyCommit  string `json:"policy_commit,omitempty"`
}

// Validate checks every repository.protect result member.
func (result RepositoryProtectResult) Validate() error {
	if !ValidRepositoryName(result.Repository) {
		return invalid("repository name %q is invalid", result.Repository)
	}
	if !ValidBranchName(result.Branch) {
		return invalid("branch %q is invalid", result.Branch)
	}
	if !validHumanRole(result.Reviewer) {
		return invalid("reviewer %q is not a valid human role", result.Reviewer)
	}
	if result.ApproveRebase != DefaultRepositoryApproveRebaseMode {
		return invalid("approve_rebase %q must be %q", result.ApproveRebase, DefaultRepositoryApproveRebaseMode)
	}
	if result.PolicyCommit != "" && !validCommitOID(result.PolicyCommit) {
		return invalid("policy_commit %q is invalid", result.PolicyCommit)
	}
	return nil
}

// RepositoryListRequest is the repository.list input. The project is carried
// explicitly for MCP callers and is optional for REST callers whose route
// supplies it.
type RepositoryListRequest struct {
	ProjectID string `json:"project_id,omitempty" schema:"id"`
	Page      *Page  `json:"page,omitempty"`
}

// Validate checks the optional project identity and page bounds.
func (request RepositoryListRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	if request.Page != nil {
		return request.Page.Validate()
	}
	return nil
}

// RepositoryView is one observed Git repository in repository.list.
type RepositoryView struct {
	Name             string            `json:"name"`
	ResourceID       string            `json:"resource_id"`
	BindingID        string            `json:"binding_id"`
	EnforcingService string            `json:"enforcing_service"`
	DefaultBranch    string            `json:"default_branch,omitempty"`
	CloneURL         string            `json:"clone_url,omitempty"`
	TrustedOrigins   []string          `json:"trusted_origins"`
	Version          uint64            `json:"version" schema:"version"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

// Validate checks every observed repository member.
func (view RepositoryView) Validate() error {
	if view.Name == "" || len(view.Name) > maxIDLength {
		return invalid("repository name is invalid")
	}
	if !validID(view.ResourceID) {
		return invalid("resource_id is invalid")
	}
	if !validID(view.BindingID) {
		return invalid("binding_id is invalid")
	}
	if !validID(view.EnforcingService) {
		return invalid("enforcing_service is invalid")
	}
	if view.DefaultBranch != "" && !ValidBranchName(view.DefaultBranch) {
		return invalid("default_branch %q is invalid", view.DefaultBranch)
	}
	if err := validateTrustedOrigins(view.TrustedOrigins); err != nil {
		return err
	}
	if err := validateBindingMetadata(view.Metadata); err != nil {
		return err
	}
	if view.Version == 0 {
		return invalid("repository binding version must be positive")
	}
	return nil
}

// RepositoryListResult is the repository.list result.
type RepositoryListResult struct {
	Repositories []RepositoryView `json:"repositories"`
	NextCursor   string           `json:"next_cursor,omitempty"`
}

// Validate checks every repository view and the optional cursor bound.
func (result RepositoryListResult) Validate() error {
	for _, repository := range result.Repositories {
		if err := repository.Validate(); err != nil {
			return err
		}
	}
	if len(result.NextCursor) > MaxCursorBytes {
		return invalid("next_cursor is %d bytes; at most %d are allowed", len(result.NextCursor), MaxCursorBytes)
	}
	return nil
}

// ValidRepositoryName reports whether value is a canonical tenant-relative Git
// repository name: slash-separated lowercase [a-z0-9._-] segments without dot
// segments, a trailing ".git" suffix, globs, whitespace or leading/trailing
// slashes.
func ValidRepositoryName(value string) bool {
	if value == "" || len(value) > maxIDLength {
		return false
	}
	if strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") || strings.HasSuffix(value, ".git") {
		return false
	}
	if strings.ContainsAny(value, "*?[]\\ ") || strings.Contains(value, "..") {
		return false
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return false
		}
		for index := 0; index < len(segment); index++ {
			character := segment[index]
			switch {
			case character >= 'a' && character <= 'z':
			case character >= '0' && character <= '9':
			case character == '-', character == '_', character == '.':
			default:
				return false
			}
		}
	}
	return true
}

// ValidBranchName reports whether value is a safe, bounded Git branch name
// suitable for refs/heads/<branch>.
func ValidBranchName(value string) bool {
	if value == "" || len(value) > maxIDLength {
		return false
	}
	if strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") || strings.HasPrefix(value, "-") || strings.HasSuffix(value, ".") {
		return false
	}
	if strings.Contains(value, "..") || strings.Contains(value, "//") || strings.Contains(value, "@{") || strings.HasSuffix(value, ".lock") {
		return false
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.HasPrefix(segment, ".") || strings.HasSuffix(segment, ".lock") {
			return false
		}
		for index := 0; index < len(segment); index++ {
			character := segment[index]
			switch {
			case character >= 'a' && character <= 'z':
			case character >= 'A' && character <= 'Z':
			case character >= '0' && character <= '9':
			case character == '-', character == '_', character == '.':
			default:
				return false
			}
		}
	}
	return true
}

// ValidRepositoryPolicy reports whether value is one of the declared
// repository policy presets ("governed" or "open").
func ValidRepositoryPolicy(value string) bool {
	return value == RepositoryPolicyGoverned || value == RepositoryPolicyOpen
}

// ValidGitRef reports whether value is an anchored, non-glob Git ref or
// trailing-slash prefix under refs/. It restricts characters to strict
// printable ASCII ref characters so rule separators (`=`), control characters,
// ASCII/Unicode whitespace, and Git revision/glob metacharacters are rejected.
func ValidGitRef(value string) bool {
	if value == "" || len(value) > maxIDLength || !strings.HasPrefix(value, "refs/") {
		return false
	}
	if strings.Contains(value, "..") || strings.Contains(value, "@{") || strings.HasSuffix(value, ".") {
		return false
	}
	for index := 0; index < len(value); index++ {
		b := value[index]
		if b <= 0x20 || b >= 0x7f {
			return false
		}
		switch b {
		case '=', '~', '^', ':', '?', '*', '[', ']', '\\':
			return false
		}
	}
	trimmed := strings.TrimSuffix(value, "/")
	if trimmed == "refs" {
		return true
	}
	for _, segment := range strings.Split(trimmed, "/") {
		if segment == "" || segment == "." || segment == ".." || strings.HasSuffix(segment, ".lock") {
			return false
		}
	}
	return true
}

// ValidGitGrantPermission reports whether value is a grantable Git rule
// permission ("R", "RW", or "RW+").
func ValidGitGrantPermission(value string) bool {
	return value == "R" || value == "RW" || value == "RW+"
}

// ValidGitPrincipalRole reports whether value is a valid Git @<role> name: a
// declared human role ("admin", "engineer", "reviewer", "operator", "viewer")
// or a built-in principal class ("all", "execution", "service").
func ValidGitPrincipalRole(value string) bool {
	return value == "all" || value == "execution" || value == "service" || validHumanRole(value)
}

// ValidGitPrincipal reports whether value is a valid Git rule principal token:
// `@<role>` (human role or @all/@execution/@service) or an explicit service ID.
func ValidGitPrincipal(value string) bool {
	if value == "" {
		return false
	}
	if strings.HasPrefix(value, "@") {
		return ValidGitPrincipalRole(strings.TrimPrefix(value, "@"))
	}
	if validHumanRole(value) {
		return false
	}
	return validID(value)
}

// validCommitOID reports whether value is a 40-hex (SHA-1) or 64-hex (SHA-256)
// Git commit object ID.
func validCommitOID(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		switch {
		case character >= '0' && character <= '9':
		case character >= 'a' && character <= 'f':
		case character >= 'A' && character <= 'F':
		default:
			return false
		}
	}
	return true
}

// DeriveRepositoryResourceID derives a deterministic valid resource_id
// ("git-" + normalized repository name, bounded to 128 bytes) when a caller
// omits resource_id on repository.create.
func DeriveRepositoryResourceID(repository string) string {
	var builder strings.Builder
	builder.WriteString("git-")
	for index := 0; index < len(repository); index++ {
		character := repository[index]
		switch {
		case character >= 'a' && character <= 'z':
			builder.WriteByte(character)
		case character >= 'A' && character <= 'Z':
			builder.WriteByte(character + ('a' - 'A'))
		case character >= '0' && character <= '9':
			builder.WriteByte(character)
		case character == '-', character == '_':
			builder.WriteByte(character)
		default:
			builder.WriteByte('-')
		}
	}
	candidate := builder.String()
	if len(candidate) <= maxIDLength && validID(candidate) {
		return candidate
	}
	sum := sha256.Sum256([]byte(repository))
	suffix := "-" + hex.EncodeToString(sum[:8])
	prefix := candidate
	if maxPrefix := maxIDLength - len(suffix); len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	return prefix + suffix
}
