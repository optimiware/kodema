package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/docs/scaffold"
)

// pipelineApplyInput is the pipeline.apply input for one local pipeline file.
// YAML is []byte so the public DTO's base64 wire encoding is preserved; a
// string field would send raw YAML and the REST edge would refuse it.
type pipelineApplyInput struct {
	Project  string `json:"project_id"`
	Pipeline string `json:"name"`
	YAML     []byte `json:"yaml"`
}

// pipelineFile is one accepted directory entry.
type pipelineFile struct {
	name string
	base string
	path string
}

// pipelineApplyRecord is one applied pipeline summary emitted in JSON mode.
type pipelineApplyRecord struct {
	Name       string `json:"name"`
	PipelineID string `json:"pipeline_id,omitempty"`
	Version    uint64 `json:"version,omitempty"`
}

// runPipeline dispatches `kodema pipeline <apply|init|render|templates|list|show|delete>`.
func runPipeline(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) == 0 {
		return usage(ports.Err, "pipeline requires a subcommand (apply|init|render|templates|list|show|delete)")
	}
	if args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		return runHelp(ports.Out, ports.Err, append([]string{"pipeline"}, args[1:]...))
	}
	switch args[0] {
	case "apply":
		return runPipelineApply(ctx, config, args[1:], ports, deps)
	case "init":
		return runPipelineInit(config, args[1:], ports, deps)
	case "render":
		return runPipelineRender(ctx, config, args[1:], ports, deps)
	case "templates", "template":
		return runPipelineTemplates(config, args[1:], ports, deps)
	case "list", "ls":
		return runPipelineList(ctx, config, args[1:], ports, deps)
	case "show", "get", "read":
		return runPipelineShow(ctx, config, args[1:], ports, deps)
	case "delete", "rm":
		return runPipelineDelete(ctx, config, args[1:], ports, deps)
	default:
		return usage(ports.Err, fmt.Sprintf("unknown pipeline subcommand %q (want apply, init, render, templates, list, show, or delete)", args[0]))
	}
}

// runPipelineInit scaffolds the canonical 3-pipeline Reference SDLC starter
// bundle (`implement.yaml`, `verify-and-merge.yaml`, `build-and-publish.yaml`,
// and `README.md`) offline into a local directory.
func runPipelineInit(config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "init"})
	}
	var (
		dirFlag        string
		projectFlag    string
		repoFlag       string
		resourceIDFlag string
		imageFlag      string
		branchFlag     string
		forceFlag      bool
		outputFlag     string
	)
	spec := newArgSpec()
	spec.stringFlag(&dirFlag, "--dir", "-d")
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&repoFlag, "--repo", "-r")
	spec.stringFlag(&resourceIDFlag, "--resource-id")
	spec.stringFlag(&imageFlag, "--image")
	spec.stringFlag(&branchFlag, "--branch")
	spec.boolFlag(&forceFlag, "--force", "-f")
	spec.stringFlag(&outputFlag, "--output")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	if len(positionals) == 1 && seen["--dir"] {
		return usage(ports.Err, "specify either --dir or a positional directory, not both")
	}
	if seen["--dir"] && strings.TrimSpace(dirFlag) == "" {
		return usage(ports.Err, "--dir requires a non-empty path")
	}
	if seen["--project"] && strings.TrimSpace(projectFlag) == "" {
		return usage(ports.Err, "--project requires a non-empty value")
	}
	if seen["--repo"] && strings.TrimSpace(repoFlag) == "" {
		return usage(ports.Err, "--repo requires a non-empty value")
	}
	if seen["--resource-id"] && strings.TrimSpace(resourceIDFlag) == "" {
		return usage(ports.Err, "--resource-id requires a non-empty value")
	}
	if seen["--image"] && strings.TrimSpace(imageFlag) == "" {
		return usage(ports.Err, "--image requires a non-empty value")
	}
	if seen["--branch"] && strings.TrimSpace(branchFlag) == "" {
		return usage(ports.Err, "--branch requires a non-empty value")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}

	destDir := strings.TrimSpace(dirFlag)
	if destDir == "" && len(positionals) == 1 {
		destDir = strings.TrimSpace(positionals[0])
		if destDir == "" {
			return usage(ports.Err, "directory path must not be empty")
		}
	}
	if destDir == "" {
		destDir = scaffold.DefaultDir
	}
	if strings.ContainsRune(destDir, '\x00') || hasControlRune(destDir) {
		return usage(ports.Err, fmt.Sprintf("invalid directory path %q", destDir))
	}
	destDir = filepath.Clean(destDir)

	if ports.Files == nil {
		return failure(ports.Err, fmt.Errorf("no filesystem is configured"))
	}

	projectID := resolveProject(projectFlag, config, ports, deps)
	rawOpts := scaffold.Options{
		Project:    projectID,
		Repository: strings.TrimSpace(repoFlag),
		ResourceID: strings.TrimSpace(resourceIDFlag),
		TargetRef:  strings.TrimSpace(branchFlag),
		Image:      strings.TrimSpace(imageFlag),
	}
	if rawOpts.ResourceID == "" {
		repoForID := rawOpts.Repository
		if repoForID == "" {
			repoForID = rawOpts.Project
		}
		if repoForID != "" {
			rawOpts.ResourceID = api.DeriveRepositoryResourceID(repoForID)
		}
	}

	resolvedOpts, err := scaffold.Normalize(rawOpts)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	renderedFiles, err := scaffold.Render(resolvedOpts)
	if err != nil {
		return failure(ports.Err, err)
	}

	if !forceFlag {
		var existing []string
		for _, f := range renderedFiles {
			targetPath := filepath.Join(destDir, f.Name)
			_, readErr := ports.Files.ReadFile(targetPath)
			if readErr == nil {
				existing = append(existing, targetPath)
			} else if !errors.Is(readErr, fs.ErrNotExist) {
				return failure(ports.Err, fmt.Errorf("cannot inspect %s: %w", targetPath, readErr))
			}
		}
		if len(existing) > 0 {
			return failure(ports.Err, fmt.Errorf("refusing to overwrite existing file(s): %s (re-run with --force to overwrite or choose another --dir)", strings.Join(existing, ", ")))
		}
	}

	if creator, ok := ports.Files.(stepDirCreator); ok {
		if err := creator.MkdirAll(destDir, 0o755); err != nil {
			return failure(ports.Err, fmt.Errorf("cannot create directory %s: %w", destDir, err))
		}
	}

	written := make([]string, 0, len(renderedFiles))
	for _, f := range renderedFiles {
		targetPath := filepath.Join(destDir, f.Name)
		if err := ports.Files.ReplaceFile(targetPath, f.Content, 0o644); err != nil {
			return failure(ports.Err, fmt.Errorf("cannot write %s: %w", targetPath, err))
		}
		written = append(written, targetPath)
	}

	if format == OutputJSON {
		payload := struct {
			Dir        string   `json:"dir"`
			Project    string   `json:"project,omitempty"`
			Repository string   `json:"repository,omitempty"`
			ResourceID string   `json:"resource_id,omitempty"`
			TargetRef  string   `json:"target_ref"`
			Image      string   `json:"image"`
			Files      []string `json:"files"`
		}{
			Dir:        destDir,
			Project:    resolvedOpts.Project,
			Repository: resolvedOpts.Repository,
			ResourceID: resolvedOpts.ResourceID,
			TargetRef:  resolvedOpts.TargetRef,
			Image:      resolvedOpts.Image,
			Files:      written,
		}
		if err := json.NewEncoder(ports.Out).Encode(payload); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}

	fmt.Fprintf(ports.Out, "Initialized 3-pipeline Kodema SDLC starter in %s:\n", destDir)
	for _, path := range written {
		fmt.Fprintf(ports.Out, "  %s\n", path)
	}
	fmt.Fprintln(ports.Out)
	fmt.Fprintln(ports.Out, "Next steps:")
	fmt.Fprintf(ports.Out, "  1. Preview expanded canonical YAML offline:\n       kodema pipeline render %s\n", filepath.Join(destDir, "verify-and-merge.yaml"))
	fmt.Fprintf(ports.Out, "  2. Apply all 3 pipelines to your project:\n       kodema pipeline apply %s\n", destDir)
	if resolvedOpts.Repository != "" {
		fmt.Fprintln(ports.Out, "  3. Start a dry-run task on Stage 1 (implement):")
		fmt.Fprintln(ports.Out, "       kodema thread run --title \"SDLC dry-run\" --pipeline implement")
	} else {
		fmt.Fprintln(ports.Out, "  3. Start a dry-run task on Stage 1 (implement):")
		fmt.Fprintln(ports.Out, "       kodema thread run --title \"SDLC dry-run\" --pipeline implement --input repository=<repo>")
	}
	fmt.Fprintf(ports.Out, "  4. Read %s for the full workflow and customization guide.\n", filepath.Join(destDir, "README.md"))
	return ExitSuccess
}

// runPipelineApply applies every local pipeline file in a directory, or one
// file. It never claims directory atomicity: each file is attempted in sorted
// order and every failure is visible on stderr.
func runPipelineApply(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "apply"})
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
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "pipeline apply requires <directory|file>")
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
		return usage(ports.Err, "pipeline apply requires a configured project (--project <id>, KODEMA_PROJECT, or 'kodema use <project>')")
	}
	directory := positionals[0]
	if ports.Files == nil {
		return failure(ports.Err, fmt.Errorf("no filesystem is configured"))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	singleFile := false
	entries, err := ports.Files.ReadDir(directory)
	if err != nil {
		// Not a readable directory: try it as one pipeline file.
		singleFile = true
		entries = []DirEntry{{Name: filepath.Base(directory)}}
		directory = filepath.Dir(directory)
	}
	files := acceptedPipelineFiles(directory, entries)
	if err != nil && len(files) == 0 {
		return failure(ports.Err, fmt.Errorf("cannot read pipeline directory: %w", err))
	}
	counts := make(map[string]int, len(files))
	for _, file := range files {
		counts[file.base]++
	}
	failed := false
	scopeHint := ""
	records := make([]pipelineApplyRecord, 0, len(files))
	for _, file := range files {
		if counts[file.base] > 1 {
			fmt.Fprintf(ports.Err, "failed %s: duplicate pipeline mapping for %s\n", file.name, file.base)
			failed = true
			continue
		}
		data, err := ports.Files.ReadFile(file.path)
		if err != nil {
			fmt.Fprintf(ports.Err, "failed %s: pipeline file is unreadable\n", file.name)
			failed = true
			continue
		}
		if !utf8.Valid(data) {
			fmt.Fprintf(ports.Err, "failed %s: pipeline YAML is not valid UTF-8\n", file.name)
			failed = true
			continue
		}
		if deps.PreparePipelineYAML != nil {
			rendered, _, renderErr := deps.PreparePipelineYAML(data, filepath.Dir(file.path))
			if renderErr != nil {
				fmt.Fprintf(ports.Err, "failed %s: %s\n", file.name, publicMessage(renderErr))
				failed = true
				continue
			}
			data = rendered
		} else if deps.RenderPipelineYAML != nil {
			rendered, renderErr := deps.RenderPipelineYAML(data, filepath.Dir(file.path))
			if renderErr != nil {
				fmt.Fprintf(ports.Err, "failed %s: %s\n", file.name, publicMessage(renderErr))
				failed = true
				continue
			}
			data = rendered
		}
		input, err := json.Marshal(pipelineApplyInput{
			Project:  projectID,
			Pipeline: file.base,
			YAML:     data,
		})
		if err != nil {
			fmt.Fprintf(ports.Err, "failed %s: pipeline input is not encodable\n", file.name)
			failed = true
			continue
		}
		invocation := api.Invocation{
			Operation: "pipeline.apply",
			Request: api.Request{
				Input:          input,
				IdempotencyKey: pipelineKey(projectID, file.base, data),
			},
		}
		if err := invocation.Validate(); err != nil {
			fmt.Fprintf(ports.Err, "failed %s: %s\n", file.name, publicMessage(err))
			failed = true
			continue
		}
		result, err := ports.Client.Invoke(ctx, invocation)
		if err != nil {
			fmt.Fprintf(ports.Err, "failed %s: %v\n", file.name, err)
			if scopeHint == "" {
				scopeHint = errorHint(err)
			}
			failed = true
			continue
		}
		var applied api.PipelineApplyResult
		_ = json.Unmarshal(result.Body, &applied)
		records = append(records, pipelineApplyRecord{
			Name:       file.base,
			PipelineID: applied.PipelineID,
			Version:    applied.Version,
		})
		if format != OutputJSON {
			if applied.PipelineID != "" {
				fmt.Fprintf(ports.Out, "applied %s (pipeline_id=%s)\n", file.base, applied.PipelineID)
				continue
			}
			fmt.Fprintf(ports.Out, "applied %s\n", file.base)
		}
	}
	if format == OutputJSON {
		if singleFile {
			if len(records) == 1 {
				if err := json.NewEncoder(ports.Out).Encode(records[0]); err != nil {
					return failure(ports.Err, err)
				}
			}
		} else {
			payload := struct {
				Pipelines []pipelineApplyRecord `json:"pipelines"`
			}{Pipelines: records}
			if err := json.NewEncoder(ports.Out).Encode(payload); err != nil {
				return failure(ports.Err, err)
			}
		}
	}
	if scopeHint != "" {
		fmt.Fprintf(ports.Err, "hint: %s\n", scopeHint)
	}
	if failed {
		return ExitFailure
	}
	return ExitSuccess
}

// runPipelineRender expands compile-time `uses:` templates in one local
// pipeline file and writes canonical flat Kodema YAML to stdout. Pipelines
// using only built-in `kodema/*@v1` and local `./` templates render 100%
// offline without contacting any server; pipelines referencing `git://`
// templates (directly or through local `./` wrappers) expand local `./`
// wrappers offline and delegate `git://` expansion to the authorized server
// render endpoint.
func runPipelineRender(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "render"})
	}
	var projectFlag string
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "pipeline render requires <file>")
	}
	if ports.Files == nil {
		return failure(ports.Err, fmt.Errorf("no filesystem is configured"))
	}
	if deps.PreparePipelineYAML == nil && deps.RenderPipelineYAML == nil {
		return failure(ports.Err, fmt.Errorf("pipeline template renderer is not configured"))
	}
	filePath := positionals[0]
	data, err := ports.Files.ReadFile(filePath)
	if err != nil {
		return failure(ports.Err, fmt.Errorf("cannot read pipeline file: %w", err))
	}
	if !utf8.Valid(data) {
		return failure(ports.Err, fmt.Errorf("pipeline YAML is not valid UTF-8"))
	}
	var (
		rendered        []byte
		hasGitTemplates bool
	)
	if deps.PreparePipelineYAML != nil {
		rendered, hasGitTemplates, err = deps.PreparePipelineYAML(data, filepath.Dir(filePath))
	} else {
		rendered, err = deps.RenderPipelineYAML(data, filepath.Dir(filePath))
	}
	if err != nil {
		return failure(ports.Err, err)
	}
	if hasGitTemplates {
		if err := config.Validate(); err != nil {
			return usage(ports.Err, "pipeline references git:// templates, which require a configured server (--server / KODEMA_SERVER) and project (--project / KODEMA_PROJECT / 'kodema use <project>')")
		}
		projectID := resolveProject(projectFlag, config, ports, deps)
		if projectID == "" {
			return usage(ports.Err, "pipeline render with git:// templates requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
		}
		if ports.Client == nil {
			return failure(ports.Err, fmt.Errorf("pipeline references git:// templates but no public client is configured"))
		}
		renderer, ok := ports.Client.(client.PipelineRenderer)
		if !ok {
			return failure(ports.Err, fmt.Errorf("configured public client does not support server-side pipeline rendering"))
		}
		res, renderErr := renderer.RenderPipeline(ctx, api.PipelineRenderRequest{
			ProjectID: projectID,
			YAML:      rendered,
		})
		if renderErr != nil {
			return failure(ports.Err, renderErr)
		}
		rendered = res.YAML
	}
	if _, err := ports.Out.Write(rendered); err != nil {
		return failure(ports.Err, err)
	}
	if len(rendered) > 0 && rendered[len(rendered)-1] != '\n' {
		fmt.Fprintln(ports.Out)
	}
	return ExitSuccess
}

// runPipelineTemplates lists embedded built-in pipeline templates or inspects
// one template with `kodema pipeline templates show <ref>`.
func runPipelineTemplates(config Config, args []string, ports Ports, deps CommandDeps) int {
	if len(args) > 0 {
		switch args[0] {
		case "show", "get", "read":
			return runPipelineTemplatesShow(config, args[1:], ports, deps)
		case "-h", "--help", "help":
			return runHelp(ports.Out, ports.Err, append([]string{"pipeline", "templates"}, args[1:]...))
		}
	}
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "templates"})
	}
	var outputFlag string
	spec := newArgSpec()
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 0 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q (use 'kodema pipeline templates show <ref>')", positionals[0]))
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if deps.ListPipelineTemplates == nil {
		return failure(ports.Err, fmt.Errorf("pipeline template catalog is not configured"))
	}
	templates := deps.ListPipelineTemplates()
	if templates == nil {
		templates = []PipelineTemplateSummary{}
	}
	if format == OutputJSON {
		payload := struct {
			Templates []PipelineTemplateSummary `json:"templates"`
		}{Templates: templates}
		if err := json.NewEncoder(ports.Out).Encode(payload); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "REF\tKIND\tREQUIRED\tDESCRIPTION")
	for _, tpl := range templates {
		var req []string
		for _, p := range tpl.Params {
			if p.Required {
				req = append(req, p.Name)
			}
		}
		reqCol := "-"
		if len(req) > 0 {
			reqCol = strings.Join(req, ", ")
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", orDash(tpl.Ref), orDash(tpl.Kind), reqCol, orDash(tpl.Description))
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func runPipelineTemplatesShow(config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "templates", "show"})
	}
	var (
		outputFlag string
		yamlOnly   bool
	)
	spec := newArgSpec()
	spec.stringFlag(&outputFlag, "--output")
	spec.boolFlag(&yamlOnly, "--yaml")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "pipeline templates show requires <ref>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if yamlOnly && format == OutputJSON {
		return usage(ports.Err, "cannot combine --yaml with --output json")
	}
	if deps.ShowPipelineTemplate == nil {
		return failure(ports.Err, fmt.Errorf("pipeline template catalog is not configured"))
	}
	ref := strings.TrimSpace(positionals[0])
	detail, ok := deps.ShowPipelineTemplate(ref)
	if !ok {
		return failure(ports.Err, fmt.Errorf("pipeline template %q not found", ref))
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(detail); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if yamlOnly {
		fmt.Fprint(ports.Out, detail.RawYAML)
		if len(detail.RawYAML) > 0 && detail.RawYAML[len(detail.RawYAML)-1] != '\n' {
			fmt.Fprintln(ports.Out)
		}
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "ref\t%s\nkind\t%s\ndescription\t%s\n",
		orDash(detail.Ref), orDash(detail.Kind), orDash(detail.Description))
	if len(detail.Params) > 0 {
		fmt.Fprintln(ports.Out)
		tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "PARAM\tTYPE\tREQUIRED\tDEFAULT\tDESCRIPTION")
		for _, p := range detail.Params {
			defStr := "-"
			if p.Default != nil {
				if encoded, err := json.Marshal(p.Default); err == nil {
					defStr = string(encoded)
				} else {
					defStr = fmt.Sprint(p.Default)
				}
			}
			fmt.Fprintf(tw, "%s\t%s\t%t\t%s\t%s\n",
				orDash(p.Name), orDash(p.Type), p.Required, defStr, orDash(p.Description))
		}
		if err := tw.Flush(); err != nil {
			return failure(ports.Err, err)
		}
	}
	if detail.RawYAML != "" {
		fmt.Fprintln(ports.Out)
		fmt.Fprint(ports.Out, detail.RawYAML)
		if detail.RawYAML[len(detail.RawYAML)-1] != '\n' {
			fmt.Fprintln(ports.Out)
		}
	}
	return ExitSuccess
}

// runFailureStderrMaxLines and runFailureStderrMaxBytes bound the container
// stderr tail printed by `kodema run` when an execution fails.
const (
	runFailureStderrMaxLines = 50
	runFailureStderrMaxBytes = 8 << 10
)

func runPipelineList(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "list"})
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
		return usage(ports.Err, "pipeline list requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if err := (api.PipelineListRequest{ProjectID: projectID}).Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	pipelines, firstBody, pages, err := fetchAllPipelines(ctx, ports, projectID)
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if pipelines == nil {
			pipelines = []api.PipelineSummaryView{}
		}
		return renderPaginatedJSON(ports, "pipeline.list", firstBody, pages, api.PipelineListResult{Pipelines: pipelines})
	}

	tw := tabwriter.NewWriter(ports.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "PIPELINE\tNAME\tVERSION")
	for _, p := range pipelines {
		fmt.Fprintf(tw, "%s\t%s\t%d\n", orDash(p.PipelineID), orDash(p.Name), p.Version)
	}
	if err := tw.Flush(); err != nil {
		return failure(ports.Err, err)
	}
	return ExitSuccess
}

func fetchAllPipelines(ctx context.Context, ports Ports, projectID string) ([]api.PipelineSummaryView, json.RawMessage, int, error) {
	return fetchAllPages(ctx, ports, "pipeline.list",
		func(cursor string) any {
			req := api.PipelineListRequest{ProjectID: projectID}
			if cursor != "" {
				req.Page = &api.Page{Cursor: cursor}
			}
			return req
		},
		func(page api.PipelineListResult) ([]api.PipelineSummaryView, string) {
			return page.Pipelines, page.NextCursor
		},
	)
}

// resolvePipelineIDByName searches pipeline.list in projectID for a stored
// pipeline whose name matches target and returns its pipeline_id.
func resolvePipelineIDByName(ctx context.Context, ports Ports, projectID, target string) (string, bool, error) {
	pipelines, _, _, err := fetchAllPipelines(ctx, ports, projectID)
	if err != nil {
		return "", false, err
	}
	for _, p := range pipelines {
		if p.Name == target {
			return p.PipelineID, true, nil
		}
	}
	return "", false, nil
}

// resolvePipelineSummary searches pipeline.list in projectID for a stored
// pipeline whose ID or name matches target. Exact pipeline_id matches take
// precedence over name matches.
func resolvePipelineSummary(ctx context.Context, ports Ports, projectID, target string) (api.PipelineSummaryView, bool, error) {
	pipelines, _, _, err := fetchAllPipelines(ctx, ports, projectID)
	if err != nil {
		return api.PipelineSummaryView{}, false, err
	}
	for _, p := range pipelines {
		if p.PipelineID == target {
			return p, true, nil
		}
	}
	for _, p := range pipelines {
		if p.Name == target {
			return p, true, nil
		}
	}
	return api.PipelineSummaryView{}, false, nil
}

func runPipelineShow(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "show"})
	}
	var (
		projectFlag string
		outputFlag  string
		yamlOnly    bool
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&outputFlag, "--output")
	spec.boolFlag(&yamlOnly, "--yaml")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "pipeline show requires <name|id>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if yamlOnly && format == OutputJSON {
		return usage(ports.Err, "cannot combine --yaml with --output json")
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "pipeline show requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	target := strings.TrimSpace(positionals[0])
	resolvedByName := false
	if strings.Contains(target, ".") {
		resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, target)
		if lookupErr != nil {
			return failure(ports.Err, lookupErr)
		}
		if !found {
			return failure(ports.Err, fmt.Errorf("pipeline %q not found in project %q", target, projectID))
		}
		target = resolved
		resolvedByName = true
	}

	invokeRead := func(pipelineID string) (api.Result, int, error) {
		req := api.PipelineReadRequest{
			ProjectID:  projectID,
			PipelineID: pipelineID,
		}
		if err := req.Validate(); err != nil {
			return api.Result{}, usage(ports.Err, publicMessage(err)), nil
		}
		input, err := json.Marshal(req)
		if err != nil {
			return api.Result{}, failure(ports.Err, err), nil
		}
		inv := api.Invocation{
			Operation: "pipeline.read",
			Request:   api.Request{Input: input},
		}
		if err := inv.Validate(); err != nil {
			return api.Result{}, usage(ports.Err, publicMessage(err)), nil
		}
		res, callErr := ports.Client.Invoke(ctx, inv)
		return res, ExitSuccess, callErr
	}

	result, status, err := invokeRead(target)
	if status != ExitSuccess {
		return status
	}
	if err != nil && !resolvedByName && isNotFoundError(err) {
		if resolved, found, lookupErr := resolvePipelineIDByName(ctx, ports, projectID, target); lookupErr == nil && found && resolved != target {
			result, status, err = invokeRead(resolved)
			if status != ExitSuccess {
				return status
			}
		}
	}
	if err != nil {
		return failure(ports.Err, err)
	}
	if format == OutputJSON {
		if err := renderResult(ports.Out, OutputJSON, result); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}

	var readRes api.PipelineReadResult
	if err := json.Unmarshal(result.Body, &readRes); err != nil {
		return failure(ports.Err, fmt.Errorf("invalid pipeline.read response: %w", err))
	}
	if yamlOnly {
		if _, err := ports.Out.Write(readRes.YAML); err != nil {
			return failure(ports.Err, err)
		}
		if len(readRes.YAML) > 0 && readRes.YAML[len(readRes.YAML)-1] != '\n' {
			fmt.Fprintln(ports.Out)
		}
		return ExitSuccess
	}

	fmt.Fprintf(ports.Out, "pipeline_id\t%s\nname\t%s\nversion\t%d\n",
		orDash(readRes.PipelineID), orDash(readRes.Name), readRes.Version)
	if len(readRes.YAML) > 0 {
		fmt.Fprintln(ports.Out)
		if _, err := ports.Out.Write(readRes.YAML); err != nil {
			return failure(ports.Err, err)
		}
		if readRes.YAML[len(readRes.YAML)-1] != '\n' {
			fmt.Fprintln(ports.Out)
		}
	}
	return ExitSuccess
}

func runPipelineDelete(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"pipeline", "delete"})
	}
	var (
		projectFlag        string
		expectedVerRaw     string
		idempotencyKeyFlag string
		outputFlag         string
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.stringFlag(&expectedVerRaw, "--expected-version")
	spec.stringFlag(&idempotencyKeyFlag, "--idempotency-key")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || strings.TrimSpace(positionals[0]) == "" {
		return usage(ports.Err, "pipeline delete requires <name|id>")
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	expectedVer, err := parsePositiveVersion(expectedVerRaw, "--expected-version")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "pipeline delete requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}

	target := strings.TrimSpace(positionals[0])
	pipelineID := target
	pipelineName := ""
	resolvedViaList := false

	if expectedVer == nil {
		summary, found, lookupErr := resolvePipelineSummary(ctx, ports, projectID, target)
		if lookupErr != nil {
			return failure(ports.Err, lookupErr)
		}
		if !found {
			return failure(ports.Err, fmt.Errorf("pipeline %q not found in project %q", target, projectID))
		}
		pipelineID = summary.PipelineID
		pipelineName = summary.Name
		ver := summary.Version
		expectedVer = &ver
		resolvedViaList = true
	} else if strings.Contains(target, ".") {
		summary, found, lookupErr := resolvePipelineSummary(ctx, ports, projectID, target)
		if lookupErr != nil {
			return failure(ports.Err, lookupErr)
		}
		if !found {
			return failure(ports.Err, fmt.Errorf("pipeline %q not found in project %q", target, projectID))
		}
		pipelineID = summary.PipelineID
		pipelineName = summary.Name
		resolvedViaList = true
	}

	invokeDelete := func(id string) (api.Result, int, error) {
		req := api.PipelineDeleteRequest{
			ProjectID:  projectID,
			PipelineID: id,
		}
		if err := req.Validate(); err != nil {
			return api.Result{}, usage(ports.Err, publicMessage(err)), nil
		}
		input, err := json.Marshal(req)
		if err != nil {
			return api.Result{}, failure(ports.Err, err), nil
		}
		key, err := makeIdempotencyKey(idempotencyKeyFlag, "pipeline.delete", deps.Login.Random)
		if err != nil {
			return api.Result{}, failure(ports.Err, err), nil
		}
		inv := api.Invocation{
			Operation: "pipeline.delete",
			Request: api.Request{
				Input:           input,
				ExpectedVersion: expectedVer,
				IdempotencyKey:  key,
			},
		}
		if err := inv.Validate(); err != nil {
			return api.Result{}, usage(ports.Err, publicMessage(err)), nil
		}
		res, callErr := ports.Client.Invoke(ctx, inv)
		return res, ExitSuccess, callErr
	}

	result, status, err := invokeDelete(pipelineID)
	if status != ExitSuccess {
		return status
	}
	if err != nil && !resolvedViaList && isNotFoundError(err) {
		if summary, found, lookupErr := resolvePipelineSummary(ctx, ports, projectID, target); lookupErr == nil && found && summary.PipelineID != pipelineID {
			pipelineID = summary.PipelineID
			pipelineName = summary.Name
			result, status, err = invokeDelete(pipelineID)
			if status != ExitSuccess {
				return status
			}
		}
	}
	if err != nil {
		return failure(ports.Err, err)
	}
	var deleted api.PipelineDeleteResult
	_ = json.Unmarshal(result.Body, &deleted)

	if format == OutputJSON {
		out := map[string]any{
			"pipeline_id": pipelineID,
			"project_id":  projectID,
			"version":     deleted.Version,
		}
		if pipelineName != "" {
			out["name"] = pipelineName
		}
		if err := json.NewEncoder(ports.Out).Encode(out); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	if pipelineName != "" {
		fmt.Fprintf(ports.Out, "deleted pipeline %s (pipeline_id=%s, version=%d)\n", pipelineName, pipelineID, deleted.Version)
	} else {
		fmt.Fprintf(ports.Out, "deleted pipeline %s (version=%d)\n", pipelineID, deleted.Version)
	}
	return ExitSuccess
}

// runRun starts one local pipeline file inline through pipeline.start and
// follows the execution to its end (unless --detach is set). Container stdout
// goes to stdout in action order once the execution has ended; the execution
// id, action progress, failed container stderr, and final outcome go to stderr.
func runRun(ctx context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	var (
		projectFlag         string
		inputPairs          []string
		expectedBaseFromRef string
		detach              bool
	)
	spec := newArgSpec()
	spec.stringFlag(&projectFlag, "--project", "-p")
	spec.listFlag(&inputPairs, "--input")
	spec.stringFlag(&expectedBaseFromRef, "--expected-base-from-ref")
	spec.boolFlag(&detach, "--detach", "-d")
	positionals, seen, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) != 1 || positionals[0] == "" {
		return usage(ports.Err, "run requires exactly one pipeline file")
	}
	inputs, err := parseKeyValues(inputPairs, "input")
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	inputs, err = applyExpectedBaseFromRef(seen, expectedBaseFromRef, inputs)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if err := config.Validate(); err != nil {
		return usage(ports.Err, err.Error())
	}
	projectID := resolveProject(projectFlag, config, ports, deps)
	if projectID == "" {
		return usage(ports.Err, "run requires --project <id>, KODEMA_PROJECT, or 'kodema use <project>'")
	}
	if ports.Files == nil {
		return failure(ports.Err, fmt.Errorf("no filesystem is configured"))
	}
	if ports.Client == nil {
		return failure(ports.Err, fmt.Errorf("no public client is configured"))
	}
	data, err := ports.Files.ReadFile(positionals[0])
	if err != nil {
		return failure(ports.Err, fmt.Errorf("cannot read pipeline file: %w", err))
	}
	if len(data) == 0 {
		return failure(ports.Err, fmt.Errorf("pipeline file %s is empty", positionals[0]))
	}
	if !utf8.Valid(data) {
		return failure(ports.Err, fmt.Errorf("pipeline YAML is not valid UTF-8"))
	}
	if deps.PreparePipelineYAML != nil {
		rendered, _, renderErr := deps.PreparePipelineYAML(data, filepath.Dir(positionals[0]))
		if renderErr != nil {
			return failure(ports.Err, renderErr)
		}
		data = rendered
	} else if deps.RenderPipelineYAML != nil {
		rendered, renderErr := deps.RenderPipelineYAML(data, filepath.Dir(positionals[0]))
		if renderErr != nil {
			return failure(ports.Err, renderErr)
		}
		data = rendered
	}
	request := api.PipelineStartRequest{ProjectID: projectID, YAML: data, Inputs: inputs}
	if err := request.Validate(); err != nil {
		return usage(ports.Err, publicMessage(err))
	}
	input, err := json.Marshal(request)
	if err != nil {
		return failure(ports.Err, err)
	}
	key, err := makeIdempotencyKey("", "pipeline.start", deps.Login.Random)
	if err != nil {
		return failure(ports.Err, err)
	}
	result, err := ports.Client.Invoke(ctx, api.Invocation{
		Operation: "pipeline.start",
		Request:   api.Request{Input: input, IdempotencyKey: key},
	})
	if err != nil {
		return failure(ports.Err, err)
	}
	var started api.PipelineStartResult
	if err := json.Unmarshal(result.Body, &started); err != nil || started.ExecutionID == "" {
		return failure(ports.Err, fmt.Errorf("pipeline.start returned no execution id"))
	}
	executionID := started.ExecutionID
	if detach {
		if config.Output == OutputJSON {
			if err := renderResult(ports.Out, OutputJSON, result); err != nil {
				return failure(ports.Err, err)
			}
			return ExitSuccess
		}
		fmt.Fprintln(ports.Out, executionID)
		return ExitSuccess
	}
	fmt.Fprintf(ports.Err, "execution %s started\n", executionID)

	fail := func(err error) int {
		if ctx.Err() != nil {
			fmt.Fprintf(ports.Err, "run interrupted: execution %s is still running\n", executionID)
			return ExitFailure
		}
		return failure(ports.Err, err)
	}
	failTerminal := func(state string, err error) int {
		if ctx.Err() != nil {
			fmt.Fprintf(ports.Err, "run interrupted while reading logs for %s execution %s\n", state, executionID)
			return ExitFailure
		}
		return failure(ports.Err, err)
	}
	actionStates := make(map[string]string)
	for settling := 0; ; {
		inspected, err := fetchExecutionInspect(ctx, ports, executionID)
		if err != nil {
			return fail(err)
		}
		emitActionProgress(ports.Err, executionID, inspected.Actions, actionStates)
		state := inspected.effectiveState()
		switch state {
		case "succeeded", "failed", "cancelled":
			if logsSettling(inspected, &settling) {
				ports.Sleep(watchInterval)
				continue
			}
			for _, action := range inspected.Actions {
				if action.Kind == "request" || action.effectiveState() == "pending" || inspected.failedBeforeStart(action) {
					continue
				}
				logs := logStreamState{actionID: action.ActionID}
				if _, _, err := drainLogPages(ctx, ports, executionID, "stdout", OutputTable, false, &logs); err != nil {
					return failTerminal(state, err)
				}
			}
			if state == "succeeded" {
				fmt.Fprintf(ports.Err, "execution %s succeeded\n", executionID)
				return ExitSuccess
			}
			if state == "failed" {
				if err := printFailedActionStderr(ctx, ports, executionID, inspected); err != nil {
					return failTerminal(state, err)
				}
			}
			message := fmt.Sprintf("execution %s %s", executionID, state)
			if reported := inspected.Failure; reported != nil {
				for _, part := range []string{reported.Kind, reported.Reason, reported.Detail} {
					if part != "" {
						message += ": " + part
					}
				}
			}
			fmt.Fprintln(ports.Err, message)
			return ExitFailure
		case "queued", "running":
			for _, action := range inspected.Actions {
				// A request assigned to a role waits for a human; one assigned
				// to a service is answered without this caller (whose waiting
				// notice was already emitted by emitActionProgress).
				actionState := action.effectiveState()
				if action.Kind == "request" && (actionState == "running" || actionState == "waiting") && strings.HasPrefix(action.Assignment, "role/") {
					fmt.Fprintf(ports.Err, "execution %s is waiting for %s to answer request %q; see 'kodema inbox' and 'kodema approve %s'\n",
						executionID, action.Assignment, actionDisplayName(action), executionID)
					return ExitFailure
				}
			}
			ports.Sleep(watchInterval)
		default:
			return failure(ports.Err, fmt.Errorf("execution status %q is unknown", state))
		}
	}
}

// actionProgressKey uniquely identifies an action across execution.inspect polls.
func actionProgressKey(index int, action inspectedAction) string {
	if action.ActionID != "" {
		return action.ActionID
	}
	if action.Name != "" {
		return fmt.Sprintf("%d:%s", index, action.Name)
	}
	return fmt.Sprintf("#%d", index)
}

// actionDisplayName returns the human-readable action name, falling back to its
// opaque ActionID when a response omits Name.
func actionDisplayName(action inspectedAction) string {
	if trimmed := strings.TrimSpace(action.Name); trimmed != "" {
		return trimmed
	}
	if trimmed := strings.TrimSpace(action.ActionID); trimmed != "" {
		return trimmed
	}
	return "action"
}

// emitActionProgress writes one concise line to errOut each time an action
// enters a new non-pending state, including a waiting notice for non-role
// requests such as service/<id>.
func emitActionProgress(errOut io.Writer, executionID string, actions []inspectedAction, seen map[string]string) {
	for index, action := range actions {
		state := action.effectiveState()
		if state == "" || state == "pending" {
			continue
		}
		key := actionProgressKey(index, action)
		if seen[key] == state {
			continue
		}
		seen[key] = state
		name := actionDisplayName(action)
		if action.Kind == "request" && (state == "running" || state == "waiting") {
			if strings.HasPrefix(action.Assignment, "role/") {
				continue
			}
			if action.Assignment != "" {
				fmt.Fprintf(errOut, "execution %s is waiting for %s to answer request %q\n",
					executionID, action.Assignment, name)
			} else {
				fmt.Fprintf(errOut, "execution %s is waiting for request %q\n",
					executionID, name)
			}
			continue
		}
		if action.Kind == "request" && action.Decision != "" {
			fmt.Fprintf(errOut, "action %s: %s (%s)\n", name, state, action.Decision)
			continue
		}
		fmt.Fprintf(errOut, "action %s: %s\n", name, state)
	}
}

// isFailedContainerAction reports whether action is a failed container action
// whose retained stderr stream may be fetched for failure diagnostics.
func isFailedContainerAction(action inspectedAction) bool {
	if action.effectiveState() != "failed" {
		return false
	}
	return action.Kind == "" || action.Kind == "container"
}

// failedBeforeStart reports whether action failed during activation
// preparation. Preparation failure prevents start, so such an action produced
// no output: its retained log holds only the unavailability marker, and the
// execution failure already states the cause. An execution stops at its first
// failure, so a preparation failure belongs to its one failed action.
func (execution inspectedExecution) failedBeforeStart(action inspectedAction) bool {
	return execution.Failure != nil && execution.Failure.Kind == "preparation" && action.effectiveState() == "failed"
}

// hasFailedContainerAction reports whether any action in actions is a failed
// container action.
func hasFailedContainerAction(actions []inspectedAction) bool {
	for _, action := range actions {
		if isFailedContainerAction(action) {
			return true
		}
	}
	return false
}

// printFailedActionStderr fetches and prints a bounded stderr tail on ports.Err
// for each failed container action, or prints a `kodema logs` hint when stderr
// is empty or unavailable. An action that failed before it started has no logs
// to show or point at and is skipped.
func printFailedActionStderr(ctx context.Context, ports Ports, executionID string, inspected inspectedExecution) error {
	for _, action := range inspected.Actions {
		if !isFailedContainerAction(action) || inspected.failedBeforeStart(action) {
			continue
		}
		label := actionDisplayName(action)
		stderrHint := fmt.Sprintf("kodema logs %s --action %s --stream stderr", executionID, label)
		stdoutHint := fmt.Sprintf("kodema logs %s --action %s --stream stdout", executionID, label)
		if action.ActionID == "" {
			fmt.Fprintf(ports.Err, "hint: inspect logs with '%s'\n", stderrHint)
			continue
		}
		logs := logStreamState{actionID: action.ActionID}
		chunks, serverTruncated, err := drainLogPages(ctx, ports, executionID, "stderr", OutputJSON, false, &logs)
		if err != nil {
			if ctx.Err() != nil {
				return err
			}
			fmt.Fprintf(ports.Err, "stderr (action %s) unavailable (%v); inspect with '%s'\n", label, err, stderrHint)
			continue
		}
		var combined strings.Builder
		for _, chunk := range chunks {
			combined.Write(chunk.Data)
		}
		raw := combined.String()
		if strings.TrimSpace(raw) == "" {
			fmt.Fprintf(ports.Err, "hint: no stderr captured for action %s; inspect logs with '%s' or '%s'\n", label, stdoutHint, stderrHint)
			continue
		}
		tail, localTruncated := boundStderrTail(raw, runFailureStderrMaxLines, runFailureStderrMaxBytes)
		fmt.Fprintf(ports.Err, "--- stderr (action %s) ---\n", label)
		fmt.Fprintln(ports.Err, tail)
		fmt.Fprintln(ports.Err, "---")
		if serverTruncated || localTruncated {
			fmt.Fprintf(ports.Err, "stderr truncated; run '%s' for full logs\n", stderrHint)
		}
	}
	return nil
}

// boundStderrTail returns at most maxLines trailing lines and maxBytes trailing
// bytes of raw without splitting a UTF-8 rune, reporting whether any leading
// output was omitted.
func boundStderrTail(raw string, maxLines, maxBytes int) (string, bool) {
	trimmed := strings.TrimRight(raw, "\r\n")
	if trimmed == "" {
		return "", false
	}
	truncated := false
	if maxBytes > 0 && len(trimmed) > maxBytes {
		cut := len(trimmed) - maxBytes
		startedMidLine := cut > 0 && trimmed[cut-1] != '\n'
		trimmed = trimmed[cut:]
		for len(trimmed) > 0 && !utf8.RuneStart(trimmed[0]) {
			trimmed = trimmed[1:]
		}
		if startedMidLine {
			if nl := strings.IndexByte(trimmed, '\n'); nl >= 0 && strings.TrimSpace(trimmed[nl+1:]) != "" {
				trimmed = trimmed[nl+1:]
			}
		}
		truncated = true
	}
	lines := strings.Split(trimmed, "\n")
	if maxLines > 0 && len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
		truncated = true
	}
	return strings.Join(lines, "\n"), truncated
}

// acceptedPipelineFiles filters and sorts the directory non-recursively: no
// directories, dotfiles or names outside .yaml/.yml, sorted by file name.
func acceptedPipelineFiles(directory string, entries []DirEntry) []pipelineFile {
	files := make([]pipelineFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir {
			continue
		}
		name := entry.Name
		if name == "" || strings.HasPrefix(name, ".") {
			continue
		}
		var base string
		switch {
		case strings.HasSuffix(name, ".yaml"):
			base = strings.TrimSuffix(name, ".yaml")
		case strings.HasSuffix(name, ".yml"):
			base = strings.TrimSuffix(name, ".yml")
		default:
			continue
		}
		if base == "" {
			continue
		}
		files = append(files, pipelineFile{name: name, base: base, path: filepath.Join(directory, name)})
	}
	sort.Slice(files, func(first, second int) bool {
		return files[first].name < files[second].name
	})
	return files
}

// pipelineKey derives the stable caller key for one project/pipeline/exact-YAML
// triple. Replaying the same directory sends the same key.
func pipelineKey(project, pipeline string, yaml []byte) string {
	digest := sha256.New()
	digest.Write([]byte(project))
	digest.Write([]byte{0})
	digest.Write([]byte(pipeline))
	digest.Write([]byte{0})
	digest.Write(yaml)
	return "pipeline.apply:" + hex.EncodeToString(digest.Sum(nil))
}
