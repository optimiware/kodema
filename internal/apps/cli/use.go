package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/optimiware/kodema/api"
)

const maxContextFileBytes int64 = 16 * 1024

// cliContextFile is the durable non-secret workstation CLI context persisted by
// `kodema use` and `kodema init`. It stores only the active project ID and
// never contains credentials.
type cliContextFile struct {
	Project string `json:"project,omitempty"`
}

// resolveContextFilePath determines where the CLI context file lives.
// Precedence:
//  1. CommandDeps.ContextFile (explicitly injected)
//  2. KODEMA_CONTEXT_FILE env var
//  3. KODEMA_CONFIG_DIR env var (<dir>/context.json)
//  4. XDG_CONFIG_HOME env var (<dir>/kodema/context.json)
//  5. CommandDeps.HomeDir (<home>/.config/kodema/context.json)
//  6. os.UserConfigDir() (<dir>/kodema/context.json)
func resolveContextFilePath(deps CommandDeps) string {
	if explicit := strings.TrimSpace(deps.ContextFile); explicit != "" {
		return explicit
	}
	env := resolveEnv(deps)
	if v := strings.TrimSpace(env("KODEMA_CONTEXT_FILE")); v != "" {
		return v
	}
	if dir := strings.TrimSpace(env("KODEMA_CONFIG_DIR")); dir != "" {
		return filepath.Join(dir, "context.json")
	}
	if xdg := strings.TrimSpace(env("XDG_CONFIG_HOME")); xdg != "" {
		return filepath.Join(xdg, "kodema", "context.json")
	}
	if deps.HomeDir != nil {
		if home, err := deps.HomeDir(); err == nil && strings.TrimSpace(home) != "" {
			return filepath.Join(strings.TrimSpace(home), ".config", "kodema", "context.json")
		}
		return ""
	}
	if dir, err := os.UserConfigDir(); err == nil && strings.TrimSpace(dir) != "" {
		return filepath.Join(dir, "kodema", "context.json")
	}
	return ""
}

// validProjectID reports whether projectID is a valid Kodema project identifier.
func validProjectID(projectID string) bool {
	if strings.TrimSpace(projectID) == "" {
		return false
	}
	return (api.RepositoryListRequest{ProjectID: projectID}).Validate() == nil
}

// readActiveProject loads the persisted active project ID from the CLI context
// file through the injected FileSystem. Missing, unreadable, or malformed
// context files return "".
func readActiveProject(files FileSystem, deps CommandDeps) string {
	if files == nil {
		return ""
	}
	path := resolveContextFilePath(deps)
	if path == "" {
		return ""
	}
	data, err := files.ReadRegularFile(path, maxContextFileBytes+1)
	if err != nil || int64(len(data)) > maxContextFileBytes {
		return ""
	}
	var file cliContextFile
	if err := json.Unmarshal(data, &file); err != nil {
		return ""
	}
	project := strings.TrimSpace(file.Project)
	if !validProjectID(project) {
		return ""
	}
	return project
}

// saveActiveProject validates and atomically persists projectID in the CLI
// context file using mode 0600.
func saveActiveProject(files FileSystem, deps CommandDeps, projectID string) (string, error) {
	projectID = strings.TrimSpace(projectID)
	if err := (api.RepositoryListRequest{ProjectID: projectID}).Validate(); err != nil || projectID == "" {
		return "", fmt.Errorf("project_id %q is invalid", projectID)
	}
	if files == nil {
		return "", fmt.Errorf("no filesystem is configured")
	}
	path := resolveContextFilePath(deps)
	if path == "" {
		return "", fmt.Errorf("cannot determine CLI context file path (set KODEMA_CONFIG_DIR or XDG_CONFIG_HOME)")
	}
	data, err := json.Marshal(cliContextFile{Project: projectID})
	if err != nil {
		return "", fmt.Errorf("cannot encode context file: %w", err)
	}
	data = append(data, '\n')
	if err := files.ReplaceFile(path, data, 0o600); err != nil {
		return "", fmt.Errorf("cannot write context file %q: %w", path, err)
	}
	return path, nil
}

// clearActiveProject removes the persisted CLI context file. A missing file is
// treated as an idempotent success.
func clearActiveProject(files FileSystem, deps CommandDeps) (string, error) {
	if files == nil {
		return "", fmt.Errorf("no filesystem is configured")
	}
	path := resolveContextFilePath(deps)
	if path == "" {
		return "", fmt.Errorf("cannot determine CLI context file path (set KODEMA_CONFIG_DIR or XDG_CONFIG_HOME)")
	}
	if err := files.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return "", fmt.Errorf("cannot remove context file %q: %w", path, err)
	}
	return path, nil
}

type useView struct {
	Project     string `json:"project"`
	EnvOverride string `json:"env_override,omitempty"`
	Cleared     bool   `json:"cleared,omitempty"`
}

// runUse implements `kodema use [<project> | - | --clear]`.
func runUse(_ context.Context, config Config, args []string, ports Ports, deps CommandDeps) int {
	if hasHelpFlag(args) {
		return runHelp(ports.Out, ports.Err, []string{"use"})
	}
	if deps.ExplicitProject {
		return usage(ports.Err, "--project cannot be used with 'kodema use'; pass the project as a positional argument (e.g. 'kodema use <project>')")
	}
	var (
		clearFlag  bool
		outputFlag string
	)
	spec := newArgSpec()
	spec.boolFlag(&clearFlag, "--clear")
	spec.stringFlag(&outputFlag, "--output")
	positionals, _, err := spec.parse(args)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	format, err := resolveOutputFormat(outputFlag, config)
	if err != nil {
		return usage(ports.Err, err.Error())
	}
	if len(positionals) > 1 {
		return usage(ports.Err, fmt.Sprintf("unexpected argument %q", positionals[1]))
	}
	if clearFlag && len(positionals) > 0 {
		return usage(ports.Err, "--clear cannot be combined with a project argument")
	}

	// Clear mode: `kodema use --clear` or `kodema use -`.
	if clearFlag || (len(positionals) == 1 && strings.TrimSpace(positionals[0]) == "-") {
		if _, err := clearActiveProject(ports.Files, deps); err != nil {
			return failure(ports.Err, err)
		}
		if format == OutputJSON {
			if err := json.NewEncoder(ports.Out).Encode(useView{Cleared: true}); err != nil {
				return failure(ports.Err, err)
			}
			return ExitSuccess
		}
		fmt.Fprintln(ports.Out, "cleared active project")
		return ExitSuccess
	}

	// Show mode: `kodema use` (no args).
	if len(positionals) == 0 {
		active := readActiveProject(ports.Files, deps)
		envOverride := strings.TrimSpace(resolveEnv(deps)("KODEMA_PROJECT"))
		view := useView{Project: active}
		if envOverride != "" && envOverride != active {
			view.EnvOverride = envOverride
		}
		if format == OutputJSON {
			if err := json.NewEncoder(ports.Out).Encode(view); err != nil {
				return failure(ports.Err, err)
			}
			return ExitSuccess
		}
		if active == "" {
			if envOverride != "" {
				fmt.Fprintf(ports.Out, "project\t(none)\nenv_override\t%s (KODEMA_PROJECT)\n", envOverride)
			} else {
				fmt.Fprintln(ports.Out, "no active project set")
			}
			return ExitSuccess
		}
		fmt.Fprintf(ports.Out, "project\t%s\n", active)
		if view.EnvOverride != "" {
			fmt.Fprintf(ports.Out, "env_override\t%s (KODEMA_PROJECT)\n", view.EnvOverride)
		}
		return ExitSuccess
	}

	// Set mode: `kodema use <project>`.
	projectID := strings.TrimSpace(positionals[0])
	if !validProjectID(projectID) {
		return usage(ports.Err, fmt.Sprintf("project_id %q is invalid", projectID))
	}
	if _, err := saveActiveProject(ports.Files, deps, projectID); err != nil {
		return failure(ports.Err, err)
	}
	envOverride := strings.TrimSpace(resolveEnv(deps)("KODEMA_PROJECT"))
	view := useView{Project: projectID}
	if envOverride != "" && envOverride != projectID {
		view.EnvOverride = envOverride
	}
	if format == OutputJSON {
		if err := json.NewEncoder(ports.Out).Encode(view); err != nil {
			return failure(ports.Err, err)
		}
		return ExitSuccess
	}
	fmt.Fprintf(ports.Out, "project\t%s\n", projectID)
	if view.EnvOverride != "" {
		fmt.Fprintf(ports.Out, "env_override\t%s (KODEMA_PROJECT)\n", view.EnvOverride)
	}
	return ExitSuccess
}
