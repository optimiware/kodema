package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// resolveRepositoryName applies collision-free project namespacing for
// `kodema repo create <name>`:
//   - Names that already contain "/" (e.g. "org/repo" or "pomodoro/api") are kept verbatim.
//   - Names matching the project ID (1-to-1 convention, e.g. "pomodoro" in project "pomodoro") are kept verbatim.
//   - Any other bare name (e.g. "api" in project "pomodoro") is auto-namespaced as "<project>/<name>".
func resolveRepositoryName(projectID, name string) string {
	if strings.Contains(name, "/") {
		return name
	}
	projectPrefix := strings.ToLower(strings.TrimSpace(projectID))
	if projectPrefix == "" || name == projectID || name == projectPrefix {
		return name
	}
	return projectPrefix + "/" + name
}

func isVersionConflictError(err error) bool {
	if public, ok := errors.AsType[*api.Error](err); ok && public.Code == api.CodeVersionConflict {
		return true
	}
	if class, ok := fault.ClassOf(err); ok && class == fault.VersionConflict {
		return true
	}
	return false
}

func isUnsupportedOpenPolicyError(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(strings.ToLower(publicMessage(err)), `unknown field "policy"`)
}

func annotateRepositoryCreateError(err error, openPolicy bool) error {
	if !openPolicy || !isUnsupportedOpenPolicyError(err) {
		return err
	}
	return &hintedError{
		err:  fmt.Errorf("the server does not yet support --open repository policy: %w", err),
		hint: "upgrade the Kodema server or re-run without --open to create the repository with the default policy",
	}
}

func formatInitRepoRecoveryCmd(repoName, defaultBranch string, openFlag, emptyFlag bool) string {
	parts := []string{"kodema", "repo", "create", repoName}
	if defaultBranch != "" && defaultBranch != api.DefaultRepositoryBranch {
		parts = append(parts, "--default-branch", defaultBranch)
	}
	if openFlag {
		parts = append(parts, "--open")
	}
	if emptyFlag {
		parts = append(parts, "--empty")
	}
	return strings.Join(parts, " ")
}

type initResult struct {
	ProjectID     string                      `json:"project_id"`
	Name          string                      `json:"name"`
	Version       uint64                      `json:"version"`
	ActiveProject string                      `json:"active_project"`
	EnvOverride   string                      `json:"env_override,omitempty"`
	Policy        string                      `json:"policy,omitempty"`
	Repository    *api.RepositoryCreateResult `json:"repository,omitempty"`
}

// runInit implements `kodema init <name>`: creates project <name>, provisions
// its default 1-to-1 repository <name> (unless --no-repo), and sets the active
// project context to <name>.
func runInit(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"init"})
	}
	var (
		nameFlag          string
		defaultBranchFlag string
		noRepoFlag        bool
		noUseFlag         bool
		openFlag          bool
		emptyFlag         bool
		copyMembersFlag   string
		tenantFlag        string
		creatorRolesFlags []string
		outputFlag        string
	)
	spec := newArgSpec()
	spec.stringFlag(&nameFlag, "--name")
	spec.stringFlag(&defaultBranchFlag, "--default-branch", "--branch")
	spec.boolFlag(&noRepoFlag, "--no-repo")
	spec.boolFlag(&noUseFlag, "--no-use")
	spec.boolFlag(&openFlag, "--open")
	spec.boolFlag(&emptyFlag, "--empty")
	spec.stringFlag(&copyMembersFlag, "--copy-members-from")
	spec.stringFlag(&tenantFlag, "--tenant")
	spec.listFlag(&creatorRolesFlags, "--creator-role", "--creator-roles")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "init requires <name>")
	}
	if noRepoFlag && openFlag {
		return usage(ports.Err, "--open cannot be combined with --no-repo")
	}
	if noRepoFlag && emptyFlag {
		return usage(ports.Err, "--empty cannot be combined with --no-repo")
	}
	if noRepoFlag && seen["--default-branch"] {
		return usage(ports.Err, "--default-branch cannot be combined with --no-repo")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}

	projectID := strings.TrimSpace(positionals[0])
	displayName := strings.TrimSpace(nameFlag)
	if displayName == "" {
		displayName = projectID
	}
	projectReq := api.ProjectCreateRequest{
		TenantID:        strings.TrimSpace(tenantFlag),
		ProjectID:       projectID,
		Name:            displayName,
		CopyMembersFrom: strings.TrimSpace(copyMembersFlag),
	}
	if seen["--creator-role"] {
		roles := parseCommaSeparatedList(creatorRolesFlags)
		if roles == nil {
			roles = []string{}
		}
		projectReq.CreatorRoles = &roles
	}
	if err := projectReq.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}

	defaultBranch := strings.TrimSpace(defaultBranchFlag)
	if defaultBranch == "" {
		defaultBranch = api.DefaultRepositoryBranch
	}
	repoReq := api.RepositoryCreateRequest{
		ProjectID:     projectID,
		Name:          projectID,
		DefaultBranch: defaultBranch,
	}
	if openFlag {
		repoReq.Policy = api.RepositoryPolicyOpen
	}
	if emptyFlag {
		initFalse := false
		repoReq.Init = &initFalse
	}
	if !noRepoFlag {
		if err := repoReq.Validate(); err != nil {
			return usage(ports.Err, publicMessage(err))
		}
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	if ports.Files == nil {
		return failure(ports.Err, fmt.Errorf("no filesystem is configured"))
	}

	// Step 1: Create the project.
	projectInput, err := json.Marshal(projectReq)
	if err != nil {
		return failure(ports.Err, err)
	}
	projectKey, err := makeIdempotencyKey("", "project.create", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	projectInvocation := api.Invocation{
		Operation: "project.create",
		Request: api.Request{
			Input:          projectInput,
			IdempotencyKey: projectKey,
		},
	}
	if err := projectInvocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	projectRes, err := ports.Client.Invoke(ctx, projectInvocation)
	if err != nil {
		if isVersionConflictError(err) {
			return failure(ports.Err, &hintedError{
				err:  err,
				hint: fmt.Sprintf("project %q already exists; run 'kodema use %s' to select it or 'kodema repo create <name>' to add repositories", projectID, projectID),
			})
		}
		return failure(ports.Err, err)
	}
	var createdProject api.ProjectCreateResult
	_ = json.Unmarshal(projectRes.Body, &createdProject)
	if createdProject.ProjectID == "" {
		createdProject.ProjectID = projectID
	}

	// Step 2: Provision the default 1-to-1 repository (unless --no-repo).
	var createdRepo *api.RepositoryCreateResult
	if !noRepoFlag {
		repoInput, err := json.Marshal(repoReq)
		if err != nil {
			return failure(ports.Err, err)
		}
		repoKey, err := makeIdempotencyKey("", "repository.create", deps.Login.Random)
		if err != nil {
			return failure(ports.Err, err)
		}
		repoInvocation := api.Invocation{
			Operation: "repository.create",
			Request: api.Request{
				Input:          repoInput,
				IdempotencyKey: repoKey,
			},
		}
		if err := repoInvocation.Validate(); err != nil {
			return usage(ports.Err, publicMessage(err))
		}
		repoRes, err := ports.Client.Invoke(ctx, repoInvocation)
		if err != nil {
			if openFlag && isUnsupportedOpenPolicyError(err) {
				retryCmd := formatInitRepoRecoveryCmd(projectID, defaultBranch, false, emptyFlag)
				return failure(ports.Err, &hintedError{
					err:  fmt.Errorf("created project %q, but the server does not yet support --open repository policy for default repository %q: %w", createdProject.ProjectID, projectID, err),
					hint: fmt.Sprintf("project %q was created; upgrade the Kodema server, or run 'kodema use %s' and '%s' to create the repository with the default policy", createdProject.ProjectID, createdProject.ProjectID, retryCmd),
				})
			}
			retryCmd := formatInitRepoRecoveryCmd(projectID, defaultBranch, openFlag, emptyFlag)
			hint := fmt.Sprintf("project %q was created; run 'kodema use %s' and '%s' once ready", createdProject.ProjectID, createdProject.ProjectID, retryCmd)
			if isVersionConflictError(err) {
				hint = fmt.Sprintf("project %q was created, but repository %q already exists; run 'kodema use %s' to select the project", createdProject.ProjectID, projectID, createdProject.ProjectID)
			}
			return failure(ports.Err, &hintedError{
				err:  fmt.Errorf("created project %q, but failed to create default repository %q: %w", createdProject.ProjectID, projectID, err),
				hint: hint,
			})
		}
		var repo api.RepositoryCreateResult
		_ = json.Unmarshal(repoRes.Body, &repo)
		if repo.Name == "" {
			repo.Name = projectID
		}
		if repo.DefaultBranch == "" {
			repo.DefaultBranch = defaultBranch
		}
		createdRepo = &repo
	}

	// Step 3: Persist active project context unless --no-use was specified.
	activeProject := ""
	if !noUseFlag {
		if _, err := saveActiveProject(ports.Files, deps, createdProject.ProjectID); err != nil {
			if createdRepo != nil {
				return failure(ports.Err, fmt.Errorf("created project %q and repository %q, but failed to save active project context: %w", createdProject.ProjectID, createdRepo.Name, err))
			}
			return failure(ports.Err, fmt.Errorf("created project %q, but failed to save active project context: %w", createdProject.ProjectID, err))
		}
		activeProject = createdProject.ProjectID
	}

	envOverride := strings.TrimSpace(resolveEnv(deps)("KODEMA_PROJECT"))
	out := initResult{
		ProjectID:     createdProject.ProjectID,
		Name:          displayName,
		Version:       createdProject.Version,
		ActiveProject: activeProject,
		Repository:    createdRepo,
	}
	if !noUseFlag && envOverride != "" && envOverride != createdProject.ProjectID {
		out.EnvOverride = envOverride
	}
	if openFlag {
		out.Policy = "open"
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(out); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}

	if activeProject != "" {
		fmt.Fprintf(ports.Out, "project_id\t%s\nname\t%s\nversion\t%d\nactive_project\t%s\n",
			out.ProjectID, out.Name, out.Version, out.ActiveProject)
	} else {
		fmt.Fprintf(ports.Out, "project_id\t%s\nname\t%s\nversion\t%d\nactive_project\t(unchanged)\n",
			out.ProjectID, out.Name, out.Version)
	}
	if out.EnvOverride != "" {
		fmt.Fprintf(ports.Out, "env_override\t%s (KODEMA_PROJECT)\n", out.EnvOverride)
	}
	if out.Repository != nil {
		fmt.Fprintf(ports.Out, "repository\t%s\nresource_id\t%s\ndefault_branch\t%s\n",
			orDash(out.Repository.Name),
			orDash(out.Repository.ResourceID),
			orDash(out.Repository.DefaultBranch),
		)
		if out.Policy != "" {
			fmt.Fprintf(ports.Out, "policy\t%s\n", out.Policy)
		} else {
			fmt.Fprintf(ports.Out, "policy\tprotected (%s requires review approval; use --open for unprotected)\n", orDash(out.Repository.DefaultBranch))
		}
		if out.Repository.InitialCommit != "" {
			fmt.Fprintf(ports.Out, "initial_commit\t%s\n", out.Repository.InitialCommit)
		}
		if out.Repository.CloneURL != "" {
			fmt.Fprintf(ports.Out, "clone_url\t%s\n", out.Repository.CloneURL)
		}
	}
	return ExitSuccess
}

// runProject dispatches `kodema project <create|list|coding-defaults>`.
func runProject(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "project requires a subcommand (create|list|coding-defaults)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"project"}, args[1:]...))
	}
	switch args[0] {
	case "coding-defaults":
		return runCodingDefaults(ctx, config, args[1:], ports, deps)
	case "create":
		return runProjectCreate(ctx, config, args[1:], ports, deps)
	case "list", "ls":
		return runProjectList(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown project subcommand %q (want create, list or coding-defaults)", args[0]))
	}
}

func runProjectCreate(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"project", "create"})
	}
	var (
		nameFlag           string
		copyMembersFlag    string
		tenantFlag         string
		idempotencyKeyFlag string
		outputFlag         string
		creatorRolesFlags  []string
	)
	spec := newArgSpec()
	spec.stringFlag(&nameFlag, "--name")
	spec.stringFlag(&copyMembersFlag, "--copy-members-from")
	spec.stringFlag(&tenantFlag, "--tenant")
	spec.listFlag(&creatorRolesFlags, "--creator-role", "--creator-roles")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "project create requires <id>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}

	projectID := strings.TrimSpace(positionals[0])
	name := strings.TrimSpace(nameFlag)
	if name == "" {
		name = projectID
	}
	req := api.ProjectCreateRequest{
		TenantID:        strings.TrimSpace(tenantFlag),
		ProjectID:       projectID,
		Name:            name,
		CopyMembersFrom: strings.TrimSpace(copyMembersFlag),
	}
	if seen["--creator-role"] {
		roles := parseCommaSeparatedList(creatorRolesFlags)
		if roles == nil {
			roles = []string{}
		}
		req.CreatorRoles = &roles
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "project.create", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "project.create",
		Request: api.Request{
			Input:          input,
			IdempotencyKey: key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var created api.ProjectCreateResult
	_ = json.Unmarshal(result.Body, &created)
	if created.ProjectID == "" {
		created.ProjectID = projectID
	}
	fmt.Fprintf(ports.Out, "project_id\t%s\nname\t%s\nversion\t%d\n",
		created.ProjectID, name, created.Version)
	if req.CopyMembersFrom != "" {
		fmt.Fprintf(ports.Out, "copied_members_from\t%s\n", req.CopyMembersFrom)
	}
	return ExitSuccess
}

func runProjectList(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"project", "list"})
	}
	var (
		tenantFlag string
		outputFlag string
	)
	spec := newArgSpec()
	spec.stringFlag(&tenantFlag, "--tenant")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 0 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[0]))
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	tenantID := strings.TrimSpace(tenantFlag)
	if err := (api.ProjectListRequest{TenantID: tenantID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	projects, firstBody, pages, err := fetchAllProjects(ctx, ports, tenantID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if projects == nil {
			projects = []api.ProjectView{}
		}
		return renderPaginatedJSON(ports, "project.list", firstBody, pages, api.ProjectListResult{Projects: projects})
	}

	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "PROJECT\tNAME\tVERSION")
	for _, project := range projects {
		fmt.Fprintf(tw, "%s\t%s\t%d\n", orDash(project.ProjectID), orDash(project.Name), project.Version)
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func fetchAllProjects(ctx context.Context, ports Ports, tenantID string) ([]api.ProjectView, json.RawMessage, int, error) {
	return fetchAllPages(ctx, ports, "project.list",
		func(cursor string) any {
			req := api.ProjectListRequest{TenantID: tenantID}
			if cursor != "" {
				req.Page = &api.Page{Cursor: cursor}
			}
			return req
		},
		func(page api.ProjectListResult) ([]api.ProjectView, string) {
			return page.Projects, page.NextCursor
		},
	)
}

// runRepo dispatches `kodema repo <create|list|grant|protect>`.
func runRepo(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "repo requires a subcommand (create|list|grant|protect)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"repo"}, args[1:]...))
	}
	switch args[0] {
	case "create":
		return runRepoCreate(ctx, config, args[1:], ports, deps)
	case "list", "ls":
		return runRepoList(ctx, config, args[1:], ports, deps)
	case "grant":
		return runRepoGrant(ctx, config, args[1:], ports, deps)
	case "protect":
		return runRepoProtect(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown repo subcommand %q (want create, list, grant, or protect)", args[0]))
	}
}

func runRepoCreate(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"repo", "create"})
	}
	var (
		projectFlag        string
		pathFlag           string
		defaultBranchFlag  string
		policyFlag         string
		openFlag           bool
		emptyFlag          bool
		resourceIDFlag     string
		bindingIDFlag      string
		serviceIDFlag      string
		trustedOriginFlags []string
		idempotencyKeyFlag string
		outputFlag         string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&pathFlag, "--path")
	spec.stringFlag(&defaultBranchFlag, "--default-branch", "--branch")
	spec.stringFlag(&policyFlag, "--policy")
	spec.boolFlag(&openFlag, "--open")
	spec.boolFlag(&emptyFlag, "--empty")
	spec.stringFlag(&resourceIDFlag, "--resource-id")
	spec.stringFlag(&bindingIDFlag, "--binding-id")
	spec.stringFlag(&serviceIDFlag, "--service-id", "--enforcing-service")
	spec.listFlag(&trustedOriginFlags, "--trusted-origin")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	if seen["--path"] && len(positionals) > 0 {
		return usage(ports.Err, "--path cannot be combined with a positional repository <name>")
	}
	if len(positionals) == 0 && !seen["--path"] {
		return usage(ports.Err, "repo create requires <name> (or --path <explicit>)")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "repo create requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}

	var repoName string
	if seen["--path"] {
		repoName = strings.TrimSuffix(strings.TrimSpace(pathFlag), ".git")
		if repoName == "" {
			return usage(ports.Err, "--path requires a non-empty repository path")
		}
	} else {
		rawName := strings.TrimSuffix(strings.TrimSpace(positionals[0]), ".git")
		if rawName == "" {
			return usage(ports.Err, "repo create requires <name> (or --path <explicit>)")
		}
		repoName = resolveRepositoryName(projectID, rawName)
	}

	policy := strings.TrimSpace(policyFlag)
	if openFlag {
		if policy != "" && policy != api.RepositoryPolicyOpen {
			return usage(ports.Err, "cannot combine --open with --policy "+policy)
		}
		policy = api.RepositoryPolicyOpen
	}

	req := api.RepositoryCreateRequest{
		ProjectID:        projectID,
		Name:             repoName,
		DefaultBranch:    strings.TrimSpace(defaultBranchFlag),
		Policy:           policy,
		ResourceID:       strings.TrimSpace(resourceIDFlag),
		BindingID:        strings.TrimSpace(bindingIDFlag),
		EnforcingService: strings.TrimSpace(serviceIDFlag),
	}
	if emptyFlag {
		initFalse := false
		req.Init = &initFalse
	}
	if seen["--trusted-origin"] {
		origins := make([]string, 0, len(trustedOriginFlags))
		for _, raw := range trustedOriginFlags {
			if trimmed := strings.TrimSpace(raw); trimmed != "" {
				origins = append(origins, trimmed)
			}
		}
		req.TrustedOrigins = origins
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey(idempotencyKeyFlag, "repository.create", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "repository.create",
		Request: api.Request{
			Input:          input,
			IdempotencyKey: key,
		},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, annotateRepositoryCreateError(err, policy == api.RepositoryPolicyOpen))
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var created api.RepositoryCreateResult
	_ = json.Unmarshal(result.Body, &created)
	fmt.Fprintf(ports.Out, "repository\t%s\nresource_id\t%s\nbinding_id\t%s\nenforcing_service\t%s\ndefault_branch\t%s\n",
		orDash(created.Name),
		orDash(created.ResourceID),
		orDash(created.BindingID),
		orDash(created.EnforcingService),
		orDash(created.DefaultBranch),
	)
	if created.Policy != "" {
		fmt.Fprintf(ports.Out, "policy\t%s\n", created.Policy)
	}
	if created.InitialCommit != "" {
		fmt.Fprintf(ports.Out, "initial_commit\t%s\n", created.InitialCommit)
	}
	if created.CloneURL != "" {
		fmt.Fprintf(ports.Out, "clone_url\t%s\n", created.CloneURL)
	}
	if len(created.TrustedOrigins) > 0 {
		fmt.Fprintf(ports.Out, "trusted_origins\t%s\n", strings.Join(created.TrustedOrigins, ","))
	}
	fmt.Fprintf(ports.Out, "version\t%d\ncreated\t%t\n", created.Version, created.Created)
	return ExitSuccess
}

func runRepoGrant(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"repo", "grant"})
	}
	var (
		projectFlag string
		serviceFlag string
		roleFlag    string
		refsFlag    string
		permFlag    string
		outputFlag  string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&serviceFlag, "--service")
	spec.stringFlag(&roleFlag, "--role")
	spec.stringFlag(&refsFlag, "--refs", "--ref")
	spec.stringFlag(&permFlag, "--perm", "--permission")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "repo grant requires <repo>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "repo grant requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}

	svc := strings.TrimSpace(serviceFlag)
	role := strings.TrimPrefix(strings.TrimSpace(roleFlag), "@")
	if svc == "@service" && role == "" {
		svc = ""
		role = "service"
	}
	refs := strings.TrimSpace(refsFlag)
	perm := strings.TrimSpace(permFlag)
	if perm == "" {
		return usage(ports.Err, "repo grant requires --perm <R|RW|RW+>")
	}
	if refs == "" && perm != "R" {
		return usage(ports.Err, "repo grant requires --refs <ref-or-prefix> for "+perm)
	}

	req := api.RepositoryGrantRequest{
		ProjectID:  projectID,
		Repository: strings.TrimSuffix(strings.TrimSpace(positionals[0]), ".git"),
		ServiceID:  svc,
		Role:       role,
		Refs:       refs,
		Permission: perm,
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "repository.grant",
		Request:   api.Request{Input: input},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var granted api.RepositoryGrantResult
	_ = json.Unmarshal(result.Body, &granted)
	fmt.Fprintf(ports.Out, "repository\t%s\nprincipal\t%s\npermission\t%s\n",
		orDash(granted.Repository),
		orDash(granted.Principal),
		orDash(granted.Permission),
	)
	if granted.Refs != "" {
		fmt.Fprintf(ports.Out, "refs\t%s\n", granted.Refs)
	}
	fmt.Fprintf(ports.Out, "changed\t%t\n", granted.Changed)
	if granted.PolicyCommit != "" {
		fmt.Fprintf(ports.Out, "policy_commit\t%s\n", granted.PolicyCommit)
	}
	return ExitSuccess
}

func runRepoProtect(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"repo", "protect"})
	}
	var (
		projectFlag  string
		branchFlag   string
		reviewerFlag string
		outputFlag   string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&branchFlag, "--branch")
	spec.stringFlag(&reviewerFlag, "--reviewer")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "repo protect requires <repo>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "repo protect requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}

	req := api.RepositoryProtectRequest{
		ProjectID:  projectID,
		Repository: strings.TrimSuffix(strings.TrimSpace(positionals[0]), ".git"),
		Branch:     strings.TrimSpace(branchFlag),
		Reviewer:   strings.TrimPrefix(strings.TrimSpace(reviewerFlag), "@"),
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	input, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	invocation := api.Invocation{
		Operation: "repository.protect",
		Request:   api.Request{Input: input},
	}
	if err := invocation.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	result, err := ports.Client.Invoke(ctx, invocation)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var protected api.RepositoryProtectResult
	_ = json.Unmarshal(result.Body, &protected)
	fmt.Fprintf(ports.Out, "repository\t%s\nbranch\t%s\nreviewer\t%s\napprove_rebase\t%s\nchanged\t%t\n",
		orDash(protected.Repository),
		orDash(protected.Branch),
		orDash(protected.Reviewer),
		orDash(protected.ApproveRebase),
		protected.Changed,
	)
	if protected.PolicyCommit != "" {
		fmt.Fprintf(ports.Out, "policy_commit\t%s\n", protected.PolicyCommit)
	}
	return ExitSuccess
}

func runRepoList(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"repo", "list"})
	}
	var (
		projectFlag string
		outputFlag  string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 0 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[0]))
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "repo list requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if err := (api.RepositoryListRequest{ProjectID: projectID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	repos, firstBody, pages, err := fetchAllRepositories(ctx, ports, projectID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if repos == nil {
			repos = []api.RepositoryView{}
		}
		return renderPaginatedJSON(ports, "repository.list", firstBody, pages, api.RepositoryListResult{Repositories: repos})
	}

	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "REPOSITORY\tRESOURCE\tSERVICE\tBRANCH\tCLONE_URL\tVERSION")
	for _, repo := range repos {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\n",
			orDash(repo.Name),
			orDash(repo.ResourceID),
			orDash(repo.EnforcingService),
			orDash(repo.DefaultBranch),
			orDash(repo.CloneURL),
			repo.Version,
		)
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func fetchAllRepositories(ctx context.Context, ports Ports, projectID string) ([]api.RepositoryView, json.RawMessage, int, error) {
	return fetchAllPages(ctx, ports, "repository.list",
		func(cursor string) any {
			req := api.RepositoryListRequest{ProjectID: projectID}
			if cursor != "" {
				req.Page = &api.Page{Cursor: cursor}
			}
			return req
		},
		func(page api.RepositoryListResult) ([]api.RepositoryView, string) {
			return page.Repositories, page.NextCursor
		},
	)
}

func runCodingDefaults(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"project", "coding-defaults"})
	}
	var d api.CodingDefaults
	var project, version, key, output string
	spec := newArgSpec()
	spec.stringFlag(&project, "--project", "-p")
	spec.stringFlag(&d.DefaultCodingPipelineID, "--pipeline")
	spec.stringFlag(&d.DefaultRepositoryResourceID, "--repository-resource-id")
	spec.stringFlag(&d.DefaultTargetRef, "--target-ref")
	spec.stringFlag(&d.DefaultAgentServiceID, "--agent-service-id", "--service")
	spec.stringFlag(&version, "--expected-version")
	spec.stringFlag(&key, "--idempotency-key")
	spec.stringFlag(&output, "--output")
	pos, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(pos) == 0 {
		pos = []string{"read"}
	}
	if len(pos) != 1 {
		return usage(ports.Err, "project coding-defaults [read|set|clear]")
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(output, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	project = resolveProject(project, config, ports, deps)
	if project == "" {
		return usage(ports.Err, "coding-defaults requires a project")
	}
	var req interface{ Validate() error } = api.CodingDefaultsRequest{ProjectID: project}
	op := api.OperationCodingDefaultsRead
	switch pos[0] {
	case "read":
		if seen["--expected-version"] || seen["--idempotency-key"] {
			return usage(ports.Err, "read does not take version or key")
		}
	case "clear":
		op = api.OperationCodingDefaultsClear
	case "set", "configure":
		op = api.OperationCodingDefaultsSet
		req = api.CodingDefaultsSetRequest{ProjectID: project, CodingDefaults: d}
	default:
		return usage(ports.Err, "project coding-defaults [read|set|clear]")
	}
	if op != api.OperationCodingDefaultsSet && d != (api.CodingDefaults{}) {
		return usage(ports.Err, "only set accepts defaults")
	}
	if err := req.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	raw, err := json.Marshal(req)
	if err != nil {
		return failure(ports.Err, err)
	}
	inv := api.Invocation{Operation: op, Request: api.Request{Input: raw}}
	if op != api.OperationCodingDefaultsRead {
		v, err := parsePositiveVersion(version, "--expected-version")
		if err != nil || v == nil || *v > api.MaxSafeRevision {
			return usage(ports.Err, "supply --expected-version from project coding-defaults read")
		}
		inv.Request.ExpectedVersion = v
		inv.Request.IdempotencyKey, err = makeIdempotencyKey(key, op, deps.Login.Random)
		if err != nil {
			return failure(ports.Err, err)
		}
	}
	if err := inv.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	result, err := ports.Client.Invoke(ctx, inv)
	if err != nil {
		if inv.Request.IdempotencyKey != "" {
			fmt.Fprintf(ports.Err, "idempotency_key=%s\n", inv.Request.IdempotencyKey)
		}
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, format, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	var r api.CodingDefaultsResult
	if err := json.Unmarshal(result.Body, &r); err != nil {
		return failure(ports.Err, err)
	}
	fmt.Fprintf(ports.Out, "project_id\t%s\ncoding_defaults_version\t%d\n", r.ProjectID, r.CodingDefaultsVersion)
	if d := r.CodingDefaults; d != nil {
		fmt.Fprintf(ports.Out, "default_coding_pipeline_id\t%s\ndefault_repository_resource_id\t%s\ndefault_target_ref\t%s\ndefault_agent_service_id\t%s\n", d.DefaultCodingPipelineID, orDash(d.DefaultRepositoryResourceID), orDash(d.DefaultTargetRef), orDash(d.DefaultAgentServiceID))
	} else {
		fmt.Fprintln(ports.Out, "coding_defaults\tunconfigured")
	}
	return ExitSuccess
}
