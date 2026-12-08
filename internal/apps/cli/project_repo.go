package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"

	"github.com/optimiware/kodema/api"
)

// runProject dispatches `kodema project <create|list>`.
func runProject(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "project requires a subcommand (create|list)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"project"}, args[1:]...))
	}
	switch args[0] {
	case "create":
		return runProjectCreate(ctx, config, args[1:], ports, deps)
	case "list", "ls":
		return runProjectList(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown project subcommand %q (want create or list)", args[0]))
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
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "repo create requires <name>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" {
		return usage(ports.Err, "repo create requires --project <id> or KODEMA_PROJECT")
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
		Name:             strings.TrimSuffix(strings.TrimSpace(positionals[0]), ".git"),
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
		return failure(ports.Err, err)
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
	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" {
		return usage(ports.Err, "repo grant requires --project <id> or KODEMA_PROJECT")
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
	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" {
		return usage(ports.Err, "repo protect requires --project <id> or KODEMA_PROJECT")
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
	projectID := resolveProject(projectFlag, config, deps)
	if projectID == "" {
		return usage(ports.Err, "repo list requires --project <id> or KODEMA_PROJECT")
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
