package native

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// PolicyGrantConfig is the native input to declaratively grant one principal
// access rule on an existing repository stanza in `admin/conf/git.conf`.
type PolicyGrantConfig struct {
	TenantID            id.TenantID
	TenantDirectory     string
	AdminRepositoryPath string
	Repository          string
	ResourceID          string
	Principal           string
	Refs                string
	Permission          string
	StaticResourceIDs   map[string]string
	Executor            git.CommandExecutor
}

// PolicyGrantResult reports the outcome of one declarative policy grant.
type PolicyGrantResult struct {
	Repository   string
	Principal    string
	Refs         string
	Permission   string
	Changed      bool
	PolicyCommit string
}

// PolicyProtectConfig is the native input to upgrade one repository branch in
// `admin/conf/git.conf` to governed protection (`RW refs/heads/<branch> =
// @execution`, `option approve.refs/heads/<branch> = <reviewer>`, and `option
// approve-rebase.refs/heads/<branch> = disjoint`).
type PolicyProtectConfig struct {
	TenantID            id.TenantID
	TenantDirectory     string
	AdminRepositoryPath string
	Repository          string
	ResourceID          string
	Branch              string
	Reviewer            string
	StaticResourceIDs   map[string]string
	Executor            git.CommandExecutor
}

// PolicyProtectResult reports the outcome of one declarative branch protection
// upgrade.
type PolicyProtectResult struct {
	Repository    string
	Branch        string
	Reviewer      string
	ApproveRebase string
	Changed       bool
	PolicyCommit  string
}

// GrantRepositoryPolicy atomically updates `admin/conf/git.conf` under the
// tenant provisioning lock to grant principal access on repository/refs with
// permission (R, RW, or RW+). It preserves all other repository blocks and
// comments, validates the full config before committing, and moves the trusted
// policy ref with compare-and-swap.
func GrantRepositoryPolicy(ctx context.Context, config PolicyGrantConfig) (PolicyGrantResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PolicyGrantResult{}, err
	}
	if config.Executor == nil {
		return PolicyGrantResult{}, fmt.Errorf("policy grant has no git command executor")
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return PolicyGrantResult{}, err
	}
	repository := strings.TrimSuffix(strings.TrimSpace(config.Repository), ".git")
	principal := strings.TrimSpace(config.Principal)
	refs := strings.TrimSpace(config.Refs)
	perm := strings.TrimSpace(config.Permission)
	if !api.ValidRepositoryName(repository) || repository == AdminRepository || strings.HasPrefix(repository, AdminRepository+"/") {
		return PolicyGrantResult{}, fmt.Errorf("%w: %q", git.ErrInvalidRepository, config.Repository)
	}
	if !git.PrincipalRef(principal).Valid() {
		return PolicyGrantResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("principal %q is invalid", principal))
	}
	if refs != "" && !api.ValidGitRef(refs) {
		return PolicyGrantResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("refs %q is invalid", refs))
	}
	if !api.ValidGitGrantPermission(perm) {
		return PolicyGrantResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("permission %q must be R, RW, or RW+", perm))
	}

	tenantDirectory, adminRepositoryPath, err := policyAdminPaths(config.TenantDirectory, config.AdminRepositoryPath)
	if err != nil {
		return PolicyGrantResult{}, err
	}
	if err := RequireGitVersion(ctx, config.Executor); err != nil {
		return PolicyGrantResult{}, err
	}
	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return PolicyGrantResult{}, err
	}
	lock, err := acquirePolicyMutationLock(ctx, tenantDirectory)
	if err != nil {
		return PolicyGrantResult{}, fmt.Errorf("lock tenant policy mutation: %w", err)
	}
	defer lock.Close()

	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return PolicyGrantResult{}, err
	}
	committedPolicy, err := NewCommittedPolicy(CommittedPolicyConfig{
		RepositoryPath: adminRepositoryPath,
		Executor:       config.Executor,
		ResourceIDs:    config.StaticResourceIDs,
	})
	if err != nil {
		return PolicyGrantResult{}, err
	}
	readContext := WithoutCommandEnvironment(ctx)
	parent, err := committedPolicy.acceptedCommit(readContext)
	if err != nil {
		return PolicyGrantResult{}, err
	}
	accepted, err := committedPolicy.readCommittedPolicy(readContext, parent)
	if err != nil {
		return PolicyGrantResult{}, err
	}
	if err := verifyPolicyResourceOwnership(accepted, repository, config.ResourceID, config.StaticResourceIDs); err != nil {
		return PolicyGrantResult{}, err
	}
	candidate, changed, err := EditPolicyGrant(accepted, repository, principal, refs, perm)
	if err != nil {
		return PolicyGrantResult{}, err
	}
	if err := validateMutatedPolicy(candidate, config.StaticResourceIDs); err != nil {
		return PolicyGrantResult{}, err
	}
	if !changed {
		return PolicyGrantResult{
			Repository:   repository,
			Principal:    principal,
			Refs:         refs,
			Permission:   perm,
			Changed:      false,
			PolicyCommit: parent,
		}, nil
	}
	commitMsg := fmt.Sprintf("grant %s %s %s on %s", perm, refs, principal, repository)
	if refs == "" {
		commitMsg = fmt.Sprintf("grant %s %s on %s", perm, principal, repository)
	}
	commit, err := committedPolicy.installCommittedPolicyWithMessage(ctx, lock, parent, candidate, commitMsg)
	if err != nil {
		return PolicyGrantResult{}, err
	}
	return PolicyGrantResult{
		Repository:   repository,
		Principal:    principal,
		Refs:         refs,
		Permission:   perm,
		Changed:      true,
		PolicyCommit: commit,
	}, nil
}

// ProtectRepositoryPolicy atomically updates `admin/conf/git.conf` under the
// tenant provisioning lock to enforce governed branch protection on
// `refs/heads/<branch>` for repository.
func ProtectRepositoryPolicy(ctx context.Context, config PolicyProtectConfig) (PolicyProtectResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PolicyProtectResult{}, err
	}
	if config.Executor == nil {
		return PolicyProtectResult{}, fmt.Errorf("policy protect has no git command executor")
	}
	if _, err := id.ParseTenantID(string(config.TenantID)); err != nil {
		return PolicyProtectResult{}, err
	}
	repository := strings.TrimSuffix(strings.TrimSpace(config.Repository), ".git")
	branch := strings.TrimSpace(config.Branch)
	if branch == "" {
		branch = api.DefaultRepositoryBranch
	}
	reviewer := strings.TrimSpace(config.Reviewer)
	if reviewer == "" {
		reviewer = api.DefaultRepositoryReviewerRole
	}
	if !api.ValidRepositoryName(repository) || repository == AdminRepository || strings.HasPrefix(repository, AdminRepository+"/") {
		return PolicyProtectResult{}, fmt.Errorf("%w: %q", git.ErrInvalidRepository, config.Repository)
	}
	if !api.ValidBranchName(branch) {
		return PolicyProtectResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("branch %q is invalid", branch))
	}
	if !isHumanRole(reviewer) {
		return PolicyProtectResult{}, fault.New(fault.InvalidInput, fmt.Sprintf("reviewer role %q is invalid", reviewer))
	}

	tenantDirectory, adminRepositoryPath, err := policyAdminPaths(config.TenantDirectory, config.AdminRepositoryPath)
	if err != nil {
		return PolicyProtectResult{}, err
	}
	if err := RequireGitVersion(ctx, config.Executor); err != nil {
		return PolicyProtectResult{}, err
	}
	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return PolicyProtectResult{}, err
	}
	lock, err := acquirePolicyMutationLock(ctx, tenantDirectory)
	if err != nil {
		return PolicyProtectResult{}, fmt.Errorf("lock tenant policy mutation: %w", err)
	}
	defer lock.Close()

	if err := validateRepositoryProvisionAdmin(ctx, adminRepositoryPath, config.Executor); err != nil {
		return PolicyProtectResult{}, err
	}
	committedPolicy, err := NewCommittedPolicy(CommittedPolicyConfig{
		RepositoryPath: adminRepositoryPath,
		Executor:       config.Executor,
		ResourceIDs:    config.StaticResourceIDs,
	})
	if err != nil {
		return PolicyProtectResult{}, err
	}
	readContext := WithoutCommandEnvironment(ctx)
	parent, err := committedPolicy.acceptedCommit(readContext)
	if err != nil {
		return PolicyProtectResult{}, err
	}
	accepted, err := committedPolicy.readCommittedPolicy(readContext, parent)
	if err != nil {
		return PolicyProtectResult{}, err
	}
	if err := verifyPolicyResourceOwnership(accepted, repository, config.ResourceID, config.StaticResourceIDs); err != nil {
		return PolicyProtectResult{}, err
	}
	candidate, changed, err := EditPolicyProtect(accepted, repository, branch, reviewer)
	if err != nil {
		return PolicyProtectResult{}, err
	}
	if err := validateMutatedPolicy(candidate, config.StaticResourceIDs); err != nil {
		return PolicyProtectResult{}, err
	}
	if !changed {
		return PolicyProtectResult{
			Repository:    repository,
			Branch:        branch,
			Reviewer:      reviewer,
			ApproveRebase: string(git.ApproveRebaseDisjoint),
			Changed:       false,
			PolicyCommit:  parent,
		}, nil
	}
	commitMsg := fmt.Sprintf("protect refs/heads/%s on %s (reviewer=%s)", branch, repository, reviewer)
	commit, err := committedPolicy.installCommittedPolicyWithMessage(ctx, lock, parent, candidate, commitMsg)
	if err != nil {
		return PolicyProtectResult{}, err
	}
	return PolicyProtectResult{
		Repository:    repository,
		Branch:        branch,
		Reviewer:      reviewer,
		ApproveRebase: string(git.ApproveRebaseDisjoint),
		Changed:       true,
		PolicyCommit:  commit,
	}, nil
}

func policyAdminPaths(tenantDir, adminRepoPath string) (string, string, error) {
	if strings.TrimSpace(tenantDir) == "" {
		return "", "", fmt.Errorf("%w: tenant directory is empty", ErrRepositoryProvisionContainment)
	}
	if strings.TrimSpace(adminRepoPath) == "" {
		return "", "", fmt.Errorf("%w: admin repository path is empty", ErrRepositoryProvisionContainment)
	}
	cleanTenant, err := filepath.Abs(tenantDir)
	if err != nil {
		return "", "", fmt.Errorf("%w: resolve tenant directory: %v", ErrRepositoryProvisionContainment, err)
	}
	cleanTenant = filepath.Clean(cleanTenant)
	cleanAdmin, err := filepath.Abs(adminRepoPath)
	if err != nil {
		return "", "", fmt.Errorf("%w: resolve admin repository path: %v", ErrRepositoryProvisionContainment, err)
	}
	cleanAdmin = filepath.Clean(cleanAdmin)
	if cleanAdmin != filepath.Join(cleanTenant, AdminRepository) {
		return "", "", fmt.Errorf("%w: admin repository %q is not directly under tenant directory %q",
			ErrRepositoryProvisionContainment, cleanAdmin, cleanTenant)
	}
	info, err := os.Lstat(cleanTenant)
	if err != nil {
		if os.IsNotExist(err) {
			return "", "", fmt.Errorf("%w: tenant directory is not provisioned", ErrRepositoryProvisionDestination)
		}
		return "", "", fmt.Errorf("inspect tenant directory %q: %w", cleanTenant, err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", "", fmt.Errorf("%w: tenant directory %q is not a directory", ErrRepositoryProvisionContainment, cleanTenant)
	}
	return cleanTenant, cleanAdmin, nil
}

func verifyPolicyResourceOwnership(accepted []byte, repository, wantResource string, staticResourceIDs map[string]string) error {
	parsed, err := git.ParseConfig(accepted)
	if err != nil {
		return fmt.Errorf("trusted admin policy %s does not parse: %w", CommittedPolicyFile, err)
	}
	policy, ok := parsed.Policy(repository)
	if !ok {
		return fmt.Errorf("%w: repository %q", git.ErrRepositoryUnknown, repository)
	}
	wantResource = strings.TrimSpace(wantResource)
	if wantResource == "" {
		return nil
	}
	bound := policy.ResourceID
	if bound == "" && staticResourceIDs != nil {
		bound = strings.TrimSpace(staticResourceIDs[repository])
	}
	if bound != wantResource {
		return fmt.Errorf("%w: repository %q is bound to resource %q, not %q",
			git.ErrResourceMismatch, repository, bound, wantResource)
	}
	return nil
}

func validateMutatedPolicy(candidate []byte, staticResourceIDs map[string]string) error {
	if len(candidate) > MaxCommittedPolicyBytes {
		return fmt.Errorf("%w: %d bytes exceeds %d", ErrCommittedPolicyTooLarge, len(candidate), MaxCommittedPolicyBytes)
	}
	parsed, err := git.ParseConfig(candidate)
	if err != nil {
		return fault.Wrap(fault.InvalidInput, "mutated repository policy does not parse", err)
	}
	if err := requireAdminWriteOfPolicyRef(parsed); err != nil {
		return fault.Wrap(fault.InvalidInput, "mutated repository policy violates admin write requirement", err)
	}
	if err := parsed.ValidateResourceBindings(staticResourceIDs); err != nil {
		return fault.Wrap(fault.InvalidInput, "mutated repository policy violates resource bindings", err)
	}
	return nil
}

// EditPolicyGrant returns an updated copy of accepted `conf/git.conf` with
// principal granted permission on refs (or repo-wide when refs is empty) inside
// repository's stanza. Other stanzas, comments, and blank lines are preserved
// byte-for-byte. If the grant is already present, changed is false and the
// original bytes are returned.
func EditPolicyGrant(accepted []byte, repository, principal, refs, perm string) ([]byte, bool, error) {
	repository = strings.TrimSuffix(strings.TrimSpace(repository), ".git")
	principal = strings.TrimSpace(principal)
	refs = strings.TrimSpace(refs)
	perm = strings.TrimSpace(perm)
	if !api.ValidRepositoryName(repository) || repository == AdminRepository || strings.HasPrefix(repository, AdminRepository+"/") {
		return nil, false, fmt.Errorf("%w: %q", git.ErrInvalidRepository, repository)
	}
	if !git.PrincipalRef(principal).Valid() {
		return nil, false, fault.New(fault.InvalidInput, fmt.Sprintf("principal %q is invalid", principal))
	}
	if refs != "" && !api.ValidGitRef(refs) {
		return nil, false, fault.New(fault.InvalidInput, fmt.Sprintf("refs %q is invalid", refs))
	}
	if !api.ValidGitGrantPermission(perm) {
		return nil, false, fault.New(fault.InvalidInput, fmt.Sprintf("permission %q must be R, RW, or RW+", perm))
	}
	parsed, err := git.ParseConfig(accepted)
	if err != nil {
		return nil, false, fmt.Errorf("existing policy does not parse: %w", err)
	}
	if _, ok := parsed.Policy(repository); !ok {
		return nil, false, fmt.Errorf("%w: repository %q", git.ErrRepositoryUnknown, repository)
	}

	lines, hadTrailingNewline := splitPolicyLines(accepted)
	start, end, ok := findRepoStanza(lines, repository)
	if !ok {
		return nil, false, fmt.Errorf("%w: repository %q", git.ErrRepositoryUnknown, repository)
	}

	stanza := append([]string(nil), lines[start:end]...)
	indent := detectStanzaIndent(stanza)

	// Look for existing rule lines with the exact same (permission, ref).
	// Scan all matching lines so a principal already granted on a later
	// duplicate rule is recognized as an idempotent no-op instead of being
	// double-appended to the first matching line.
	matchedIdx := -1
	for i := 1; i < len(stanza); i++ {
		rPerm, rRef, principals, isRule := parsePolicyRuleLine(stanza[i])
		if !isRule {
			continue
		}
		if rPerm == perm && rRef == refs {
			for _, existing := range principals {
				if existing == principal {
					return accepted, false, nil
				}
			}
			if matchedIdx < 0 {
				matchedIdx = i
			}
		}
	}

	if matchedIdx >= 0 {
		line := stanza[matchedIdx]
		suffix := ""
		if strings.HasSuffix(line, "\r") {
			suffix = "\r"
		}
		stanza[matchedIdx] = strings.TrimRight(line, " \t\r") + " " + principal + suffix
	} else {
		newLine := formatRuleLine(indent, perm, refs, principal)
		insertAt := stanzaRuleInsertIndex(stanza)
		stanza = insertLine(stanza, insertAt, newLine)
	}

	out := rebuildPolicyLines(lines, start, end, stanza, hadTrailingNewline)
	if bytes.Equal(out, accepted) {
		return accepted, false, nil
	}
	if _, err := git.ParseConfig(out); err != nil {
		return nil, false, fault.Wrap(fault.InvalidInput, "updated policy failed validation", err)
	}
	return out, true, nil
}

// EditPolicyProtect returns an updated copy of accepted `conf/git.conf` where
// repository's `refs/heads/<branch>` is upgraded to governed protection:
//   - `RW refs/heads/<branch> = @execution`
//   - `option approve.refs/heads/<branch> = <reviewer>`
//   - `option approve-rebase.refs/heads/<branch> = disjoint`
//
// Any existing `RW` or `RW+` rule targeting `refs/heads/<branch>` is narrowed
// to `RW refs/heads/<branch> = @execution`. Other stanzas, other branches,
// comments, and blank lines are preserved byte-for-byte.
func EditPolicyProtect(accepted []byte, repository, branch, reviewer string) ([]byte, bool, error) {
	repository = strings.TrimSuffix(strings.TrimSpace(repository), ".git")
	branch = strings.TrimSpace(branch)
	if branch == "" {
		branch = api.DefaultRepositoryBranch
	}
	reviewer = strings.TrimSpace(reviewer)
	if reviewer == "" {
		reviewer = api.DefaultRepositoryReviewerRole
	}
	if !api.ValidRepositoryName(repository) || repository == AdminRepository || strings.HasPrefix(repository, AdminRepository+"/") {
		return nil, false, fmt.Errorf("%w: %q", git.ErrInvalidRepository, repository)
	}
	if !api.ValidBranchName(branch) {
		return nil, false, fault.New(fault.InvalidInput, fmt.Sprintf("branch %q is invalid", branch))
	}
	if !isHumanRole(reviewer) {
		return nil, false, fault.New(fault.InvalidInput, fmt.Sprintf("reviewer role %q is invalid", reviewer))
	}
	parsed, err := git.ParseConfig(accepted)
	if err != nil {
		return nil, false, fmt.Errorf("existing policy does not parse: %w", err)
	}
	if _, ok := parsed.Policy(repository); !ok {
		return nil, false, fmt.Errorf("%w: repository %q", git.ErrRepositoryUnknown, repository)
	}

	targetRef := "refs/heads/" + branch
	lines, hadTrailingNewline := splitPolicyLines(accepted)
	start, end, ok := findRepoStanza(lines, repository)
	if !ok {
		return nil, false, fmt.Errorf("%w: repository %q", git.ErrRepositoryUnknown, repository)
	}

	stanza := lines[start:end]
	indent := detectStanzaIndent(stanza)

	wantRule := indent + "RW " + targetRef + " = @execution"
	wantApprove := indent + "option approve." + targetRef + " = " + reviewer
	wantRebase := indent + "option approve-rebase." + targetRef + " = " + string(git.ApproveRebaseDisjoint)

	updated := make([]string, 0, len(stanza)+3)
	updated = append(updated, stanza[0]) // repo <name> header

	hasRule := false
	hasApprove := false
	hasRebase := false

	for i := 1; i < len(stanza); i++ {
		line := stanza[i]
		if rPerm, rRef, _, isRule := parsePolicyRuleLine(line); isRule {
			if rRef == targetRef && (rPerm == "RW" || rPerm == "RW+") {
				if !hasRule {
					if matchesCanonicalRule(line, "RW", targetRef, "@execution") {
						updated = append(updated, line)
					} else {
						updated = append(updated, wantRule)
					}
					hasRule = true
				}
				continue
			}
			updated = append(updated, line)
			continue
		}
		if key, val, isOpt := parsePolicyOptionLine(line); isOpt {
			if key == "approve."+targetRef {
				if !hasApprove {
					if val == reviewer {
						updated = append(updated, line)
					} else {
						updated = append(updated, wantApprove)
					}
					hasApprove = true
				}
				continue
			}
			if key == "approve-rebase."+targetRef {
				if !hasRebase {
					if val == string(git.ApproveRebaseDisjoint) {
						updated = append(updated, line)
					} else {
						updated = append(updated, wantRebase)
					}
					hasRebase = true
				}
				continue
			}
		}
		updated = append(updated, line)
	}

	if !hasRule {
		insertAt := stanzaRuleInsertIndex(updated)
		updated = insertLine(updated, insertAt, wantRule)
	}
	if !hasApprove {
		insertAt := stanzaContentEndIndex(updated)
		updated = insertLine(updated, insertAt, wantApprove)
	}
	if !hasRebase {
		insertAt := stanzaContentEndIndex(updated)
		updated = insertLine(updated, insertAt, wantRebase)
	}

	out := rebuildPolicyLines(lines, start, end, updated, hadTrailingNewline)
	if bytes.Equal(out, accepted) {
		return accepted, false, nil
	}
	recheck, err := git.ParseConfig(out)
	if err != nil {
		return nil, false, fault.Wrap(fault.InvalidInput, "protected policy failed validation", err)
	}
	repoPolicy, ok := recheck.Policy(repository)
	if !ok {
		return nil, false, fmt.Errorf("protected policy missing repository %q", repository)
	}
	if role, guarded := repoPolicy.ApprovalFor(targetRef); !guarded || role != reviewer {
		return nil, false, fmt.Errorf("protected policy does not require %s approval on %s", reviewer, targetRef)
	}
	if mode, hasRebase := repoPolicy.ApproveRebaseFor(targetRef); !hasRebase || mode != git.ApproveRebaseDisjoint {
		return nil, false, fmt.Errorf("protected policy does not enable disjoint rebase on %s", targetRef)
	}
	return out, true, nil
}

func splitPolicyLines(data []byte) ([]string, bool) {
	text := string(data)
	hadTrailing := strings.HasSuffix(text, "\n")
	if hadTrailing {
		text = strings.TrimSuffix(text, "\n")
	}
	if text == "" {
		return nil, hadTrailing
	}
	return strings.Split(text, "\n"), hadTrailing
}

func rebuildPolicyLines(original []string, start, end int, replacement []string, hadTrailingNewline bool) []byte {
	combined := make([]string, 0, len(original)-(end-start)+len(replacement))
	combined = append(combined, original[:start]...)
	combined = append(combined, replacement...)
	combined = append(combined, original[end:]...)
	text := strings.Join(combined, "\n")
	if hadTrailingNewline || text != "" {
		text += "\n"
	}
	return []byte(text)
}

func findRepoStanza(lines []string, repository string) (int, int, bool) {
	start := -1
	for i, raw := range lines {
		trimmed := strings.TrimSpace(raw)
		if !strings.HasPrefix(trimmed, "repo ") {
			continue
		}
		name := strings.TrimSpace(strings.TrimPrefix(trimmed, "repo "))
		if start >= 0 {
			return start, i, true
		}
		if name == repository {
			start = i
		}
	}
	if start >= 0 {
		return start, len(lines), true
	}
	return 0, 0, false
}

func detectStanzaIndent(stanza []string) string {
	for i := 1; i < len(stanza); i++ {
		trimmed := strings.TrimSpace(stanza[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		prefixLen := len(stanza[i]) - len(strings.TrimLeft(stanza[i], " \t"))
		if prefixLen > 0 {
			return stanza[i][:prefixLen]
		}
	}
	return "    "
}

func parsePolicyRuleLine(raw string) (perm, ref string, principals []string, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, "repo ") || strings.HasPrefix(trimmed, "option ") {
		return "", "", nil, false
	}
	parts := strings.Split(trimmed, "=")
	if len(parts) != 2 {
		return "", "", nil, false
	}
	left := strings.Fields(parts[0])
	right := strings.Fields(parts[1])
	if len(left) < 1 || len(left) > 2 || len(right) == 0 {
		return "", "", nil, false
	}
	perm = left[0]
	if len(left) == 2 {
		ref = left[1]
	}
	return perm, ref, right, true
}

func parsePolicyOptionLine(raw string) (key, value string, ok bool) {
	trimmed := strings.TrimSpace(raw)
	if !strings.HasPrefix(trimmed, "option ") {
		return "", "", false
	}
	body := strings.TrimSpace(strings.TrimPrefix(trimmed, "option "))
	parts := strings.Split(body, "=")
	if len(parts) != 2 {
		return "", "", false
	}
	left := strings.Fields(parts[0])
	right := strings.Fields(parts[1])
	if len(left) != 1 || len(right) != 1 {
		return "", "", false
	}
	return left[0], right[0], true
}

func matchesCanonicalRule(raw, wantPerm, wantRef, wantPrincipal string) bool {
	perm, ref, principals, ok := parsePolicyRuleLine(raw)
	return ok && perm == wantPerm && ref == wantRef && len(principals) == 1 && principals[0] == wantPrincipal
}

func formatRuleLine(indent, perm, refs, principal string) string {
	if refs == "" {
		return indent + perm + " = " + principal
	}
	return indent + perm + " " + refs + " = " + principal
}

// stanzaRuleInsertIndex returns the index right after the last rule line in
// stanza (before trailing option approve* lines, blank lines, or separator
// comments). If the stanza has no rules yet, it inserts after the last
// non-blank non-comment line (such as `option resource` or `repo <name>`).
func stanzaRuleInsertIndex(stanza []string) int {
	lastRule := -1
	for i := 1; i < len(stanza); i++ {
		if _, _, _, isRule := parsePolicyRuleLine(stanza[i]); isRule {
			lastRule = i
		}
	}
	if lastRule >= 0 {
		return lastRule + 1
	}
	return stanzaContentEndIndex(stanza)
}

// stanzaContentEndIndex returns the index immediately after the last non-blank,
// non-comment line in stanza, keeping trailing blank separator lines and
// comments that introduce the next stanza untouched.
func stanzaContentEndIndex(stanza []string) int {
	lastContent := 0
	for i := 1; i < len(stanza); i++ {
		trimmed := strings.TrimSpace(stanza[i])
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		lastContent = i
	}
	return lastContent + 1
}

func insertLine(lines []string, index int, value string) []string {
	out := make([]string, 0, len(lines)+1)
	out = append(out, lines[:index]...)
	out = append(out, value)
	out = append(out, lines[index:]...)
	return out
}

func isHumanRole(role string) bool {
	switch role {
	case "admin", "engineer", "reviewer", "operator", "viewer":
		return true
	default:
		return false
	}
}
