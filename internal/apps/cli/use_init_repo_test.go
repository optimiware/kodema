package cli_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/fault"
)

func TestUseActiveProjectContext(t *testing.T) {
	t.Run("show when unset, set, show, clear via --clear and dash, with XDG and KODEMA_CONFIG_DIR isolation", func(t *testing.T) {
		fs := newFakeFS()
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		deps := cli.CommandDeps{
			Env: envMap(map[string]string{
				"XDG_CONFIG_HOME": "/tmp/test-xdg",
				"HOME":            "/tmp/never-touched-home",
			}),
		}

		// 1. Show when unset (table + json).
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use (unset) exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "no active project set") {
			t.Fatalf("use (unset) stdout=%q", out.String())
		}

		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputJSON}, []string{"use"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use json (unset) exit=%d stderr=%q", code, errOut.String())
		}
		var unsetView map[string]any
		if err := json.Unmarshal(out.Bytes(), &unsetView); err != nil {
			t.Fatalf("decode unset json %q: %v", out.String(), err)
		}
		if unsetView["project"] != "" {
			t.Fatalf("unset json = %v; want empty project", unsetView)
		}

		// 2. Set active project -> persisted under XDG_CONFIG_HOME with 0600.
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use pomodoro exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "project\tpomodoro") {
			t.Fatalf("use pomodoro stdout=%q", out.String())
		}
		wantPath := filepath.Join("/tmp/test-xdg", "kodema", "context.json")
		if _, ok := fs.files[wantPath]; !ok {
			t.Fatalf("context file not written at %s; files=%v", wantPath, fs.files)
		}
		if fs.modes[wantPath] != 0o600 {
			t.Fatalf("context file mode = %o; want 0600", fs.modes[wantPath])
		}
		for path := range fs.files {
			if strings.Contains(path, "never-touched-home") {
				t.Fatalf("polluted HOME: %s", path)
			}
		}

		// 3. Show active project (table + json).
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use (set) exit=%d stderr=%q", code, errOut.String())
		}
		if strings.TrimSpace(out.String()) != "project\tpomodoro" {
			t.Fatalf("use (set) stdout=%q", out.String())
		}

		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputJSON}, []string{"use"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use json (set) exit=%d stderr=%q", code, errOut.String())
		}
		var setView map[string]any
		if err := json.Unmarshal(out.Bytes(), &setView); err != nil {
			t.Fatalf("decode set json %q: %v", out.String(), err)
		}
		if setView["project"] != "pomodoro" {
			t.Fatalf("set json = %v; want pomodoro", setView)
		}

		// 4. Show notes env override when KODEMA_PROJECT is set to another project.
		depsWithEnv := cli.CommandDeps{
			Env: envMap(map[string]string{
				"XDG_CONFIG_HOME": "/tmp/test-xdg",
				"KODEMA_PROJECT":  "env-override",
			}),
		}
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use"}, ports, depsWithEnv); code != cli.ExitSuccess {
			t.Fatalf("use (with env override) exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "project\tpomodoro") || !strings.Contains(out.String(), "env_override\tenv-override (KODEMA_PROJECT)") {
			t.Fatalf("use with env override stdout=%q", out.String())
		}

		// 4b. Show and set do NOT emit env_override when only KODEMA_DEFAULT_PROJECT (from env.sh) is set.
		depsWithDefaultEnv := cli.CommandDeps{
			Env: envMap(map[string]string{
				"XDG_CONFIG_HOME":        "/tmp/test-xdg",
				"KODEMA_DEFAULT_PROJECT": "project-local",
			}),
		}
		for _, format := range []cli.OutputFormat{cli.OutputTable, cli.OutputJSON} {
			for _, args := range [][]string{{"use"}, {"use", "pomodoro"}} {
				out.Reset()
				errOut.Reset()
				if code := cli.RunWithDeps(context.Background(), cli.Config{Output: format}, args, ports, depsWithDefaultEnv); code != cli.ExitSuccess {
					t.Fatalf("%v (%s) with KODEMA_DEFAULT_PROJECT exit=%d stderr=%q", args, format, code, errOut.String())
				}
				if strings.Contains(out.String(), "env_override") {
					t.Fatalf("%v (%s) unexpectedly reported env_override for KODEMA_DEFAULT_PROJECT:\n%s", args, format, out.String())
				}
			}
		}

		// 5. Clear via --clear.
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use", "--clear"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use --clear exit=%d stderr=%q", code, errOut.String())
		}
		if _, exists := fs.files[wantPath]; exists {
			t.Fatalf("context file still exists after --clear")
		}

		// 6. Set again, then clear via `-` (JSON output) and verify idempotent clear when already absent.
		if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "billing"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use billing exit=%d stderr=%q", code, errOut.String())
		}
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputJSON}, []string{"use", "-"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use - exit=%d stderr=%q", code, errOut.String())
		}
		var clearedView map[string]any
		if err := json.Unmarshal(out.Bytes(), &clearedView); err != nil {
			t.Fatalf("decode cleared json %q: %v", out.String(), err)
		}
		if clearedView["cleared"] != true || clearedView["project"] != "" {
			t.Fatalf("cleared json = %v", clearedView)
		}
		// Clearing again when already removed succeeds idempotently.
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "--clear"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("idempotent use --clear exit=%d stderr=%q", code, errOut.String())
		}

		// 7. KODEMA_CONFIG_DIR overrides XDG_CONFIG_HOME.
		cfgDirDeps := cli.CommandDeps{
			Env: envMap(map[string]string{
				"KODEMA_CONFIG_DIR": "/tmp/custom-kodema-cfg",
				"XDG_CONFIG_HOME":   "/tmp/test-xdg",
			}),
		}
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "custom-proj"}, ports, cfgDirDeps); code != cli.ExitSuccess {
			t.Fatalf("use with KODEMA_CONFIG_DIR exit=%d stderr=%q", code, errOut.String())
		}
		customPath := filepath.Join("/tmp/custom-kodema-cfg", "context.json")
		if _, ok := fs.files[customPath]; !ok {
			t.Fatalf("expected context file at %s; files=%v", customPath, fs.files)
		}
	})

	t.Run("padded dash clears active project", func(t *testing.T) {
		fs := newFakeFS()
		ports, out, errOut := testPorts(nil)
		ports.Files = fs
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/pad-cfg"})}
		if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use pomodoro exit=%d stderr=%q", code, errOut.String())
		}
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", " - "}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("use ' - ' exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "cleared active project") {
			t.Fatalf("use ' - ' stdout=%q; want cleared", out.String())
		}
		ctxPath := filepath.Join("/tmp/pad-cfg", "context.json")
		if _, exists := fs.files[ctxPath]; exists {
			t.Fatalf("context file should be removed by 'use \" - \"', still has %q", string(fs.files[ctxPath]))
		}
	})

	t.Run("ignores corrupt, oversized, and invalid context files", func(t *testing.T) {
		cases := []struct {
			name string
			data []byte
		}{
			{name: "corrupt_json", data: []byte(`{"project":`)},
			{name: "oversized_gt_16kib", data: []byte(`{"project":"pomodoro","pad":"` + strings.Repeat("a", 16*1024+64) + `"}`)},
			{name: "invalid_project_id", data: []byte(`{"project":"bad/slash"}`)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				fs := newFakeFS()
				ctxPath := filepath.Join("/tmp/bad-ctx", "context.json")
				fs.files[ctxPath] = tc.data
				ports, out, errOut := testPorts(nil)
				ports.Files = fs
				deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/bad-ctx"})}
				if code := cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use"}, ports, deps); code != cli.ExitSuccess {
					t.Fatalf("use exit=%d stderr=%q", code, errOut.String())
				}
				if !strings.Contains(out.String(), "no active project set") {
					t.Fatalf("use stdout=%q; want 'no active project set'", out.String())
				}
			})
		}
	})

	t.Run("rejects invalid project ids, empty args, and conflicting flags", func(t *testing.T) {
		for _, args := range [][]string{
			{"use", ""},
			{"use", "   "},
			{"use", "bad/slash"},
			{"use", "has space"},
			{"use", "--project", "foo"},
			{"use", "--clear", "pomodoro"},
			{"use", "a", "b"},
		} {
			ports, _, errOut := testPorts(nil)
			deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/cfg"})}
			if code := cli.RunWithDeps(context.Background(), cli.Config{}, args, ports, deps); code != cli.ExitUsage {
				t.Fatalf("args %v exit=%d stderr=%q; want ExitUsage", args, code, errOut.String())
			}
		}

		// Also refuses hoisted global --project (deps.ExplicitProject = true).
		ports, _, errOut := testPorts(nil)
		deps := cli.CommandDeps{
			Env:             envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/cfg"}),
			ExplicitProject: true,
		}
		if code := cli.RunWithDeps(context.Background(), cli.Config{Project: "foo"}, []string{"use"}, ports, deps); code != cli.ExitUsage {
			t.Fatalf("use with ExplicitProject exit=%d stderr=%q; want ExitUsage", code, errOut.String())
		}
		if !strings.Contains(errOut.String(), "--project cannot be used with 'kodema use'") {
			t.Fatalf("stderr = %q; want clear --project refusal", errOut.String())
		}
	})

	t.Run("injected HomeDir error or empty does not fall back to os.UserConfigDir", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			homeDir func() (string, error)
		}{
			{name: "error", homeDir: func() (string, error) { return "", errors.New("no home") }},
			{name: "empty", homeDir: func() (string, error) { return "   ", nil }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fs := newFakeFS()
				ports, _, errOut := testPorts(nil)
				ports.Files = fs
				deps := cli.CommandDeps{
					Env:     envMap(map[string]string{}),
					HomeDir: tc.homeDir,
				}
				if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "pomodoro"}, ports, deps); code != cli.ExitFailure {
					t.Fatalf("use with broken HomeDir exit=%d stderr=%q; want ExitFailure", code, errOut.String())
				}
				if len(fs.files) != 0 {
					t.Fatalf("unexpected files written when HomeDir failed: %v", fs.files)
				}
			})
		}
	})
}

func TestProjectResolutionPrecedence(t *testing.T) {
	fs := newFakeFS()
	baseDeps := func(env map[string]string, explicitGlobal bool) cli.CommandDeps {
		merged := map[string]string{"KODEMA_CONFIG_DIR": "/tmp/prec-cfg"}
		for k, v := range env {
			merged[k] = v
		}
		return cli.CommandDeps{
			Env:             envMap(merged),
			ExplicitProject: explicitGlobal,
		}
	}

	// Persist active project via `kodema use`.
	usePorts, _, useErr := testPorts(nil)
	usePorts.Files = fs
	if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "from-use"}, usePorts, baseDeps(nil, false)); code != cli.ExitSuccess {
		t.Fatalf("use from-use exit=%d stderr=%q", code, useErr.String())
	}

	runAndCaptureProject := func(t *testing.T, cfg cli.Config, args []string, deps cli.CommandDeps) string {
		t.Helper()
		var gotProject string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			var payload struct {
				ProjectID string `json:"project_id"`
			}
			_ = json.Unmarshal(inv.Request.Input, &payload)
			gotProject = payload.ProjectID
			switch inv.Operation {
			case "repository.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"repositories":[]}`)}, nil
			case "repository.grant":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"repository":"app","principal":"@engineer","permission":"R","changed":true}`)}, nil
			case "repository.protect":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"repository":"app","branch":"main","reviewer":"reviewer","approve_rebase":"disjoint","changed":true}`)}, nil
			case "thread.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"threads":[]}`)}, nil
			case "thread.inbox":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"items":[]}`)}, nil
			case "pipeline.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"pipelines":[]}`)}, nil
			default:
				t.Fatalf("unexpected operation %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		if code := cli.RunWithDeps(context.Background(), cfg, args, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("args %v exit=%d stderr=%q", args, code, errOut.String())
		}
		return gotProject
	}

	cfgWithAmbient := cli.Config{
		ServerURL: "https://kodema.example.com",
		Project:   "ambient-default",
		Output:    cli.OutputJSON,
	}

	// 1. Subcommand -p beats global --project, KODEMA_PROJECT, kodema use, and ambient config.
	cfgGlobal := cfgWithAmbient
	cfgGlobal.Project = "from-global-flag"
	if got := runAndCaptureProject(t, cfgGlobal, []string{"repo", "list", "-p", "from-subcmd-flag"},
		baseDeps(map[string]string{"KODEMA_PROJECT": "from-env"}, true)); got != "from-subcmd-flag" {
		t.Fatalf("-p precedence = %q; want from-subcmd-flag", got)
	}

	// 2. Global --project (ExplicitProject=true) beats KODEMA_PROJECT, kodema use, and ambient config.
	if got := runAndCaptureProject(t, cfgGlobal, []string{"repo", "list"},
		baseDeps(map[string]string{"KODEMA_PROJECT": "from-env"}, true)); got != "from-global-flag" {
		t.Fatalf("global --project precedence = %q; want from-global-flag", got)
	}

	// 3. KODEMA_PROJECT beats explicit --config project, kodema use, and ambient config.
	explicitCfgDeps := baseDeps(map[string]string{"KODEMA_PROJECT": "from-env"}, false)
	explicitCfgDeps.ExplicitConfigProject = true
	cfgExplicitFile := cfgWithAmbient
	cfgExplicitFile.Project = "from-explicit-config"
	if got := runAndCaptureProject(t, cfgExplicitFile, []string{"repo", "list"}, explicitCfgDeps); got != "from-env" {
		t.Fatalf("KODEMA_PROJECT precedence = %q; want from-env", got)
	}

	// 4. Explicit --config / KODEMA_CONFIG "project" beats kodema use and ambient config.
	explicitCfgOnlyDeps := baseDeps(nil, false)
	explicitCfgOnlyDeps.ExplicitConfigProject = true
	if got := runAndCaptureProject(t, cfgExplicitFile, []string{"repo", "list"}, explicitCfgOnlyDeps); got != "from-explicit-config" {
		t.Fatalf("explicit config precedence = %q; want from-explicit-config", got)
	}

	// 5. kodema use beats KODEMA_DEFAULT_PROJECT (env.sh) and ambient config across project-scoped commands.
	for _, args := range [][]string{
		{"repo", "list"},
		{"repo", "grant", "app", "--role", "engineer", "--perm", "R"},
		{"repo", "protect", "app"},
		{"thread", "list"},
		{"inbox"},
		{"pipeline", "list"},
		{"call", "pipeline.list", "--input", "{}"},
	} {
		if got := runAndCaptureProject(t, cfgWithAmbient, args, baseDeps(map[string]string{"KODEMA_DEFAULT_PROJECT": "from-env-sh"}, false)); got != "from-use" {
			t.Fatalf("%v precedence = %q; want from-use", args, got)
		}
	}

	// 6. After clearing kodema use, falls back to KODEMA_DEFAULT_PROJECT (beating ambient config.Project),
	// and when KODEMA_DEFAULT_PROJECT is unset, falls back to ambient config.Project.
	if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "--clear"}, usePorts, baseDeps(nil, false)); code != cli.ExitSuccess {
		t.Fatalf("use --clear exit=%d", code)
	}
	if got := runAndCaptureProject(t, cfgWithAmbient, []string{"repo", "list"}, baseDeps(map[string]string{"KODEMA_DEFAULT_PROJECT": "from-env-sh"}, false)); got != "from-env-sh" {
		t.Fatalf("fallback to KODEMA_DEFAULT_PROJECT after clear = %q; want from-env-sh", got)
	}
	if got := runAndCaptureProject(t, cfgWithAmbient, []string{"repo", "list"}, baseDeps(nil, false)); got != "ambient-default" {
		t.Fatalf("fallback after clear = %q; want ambient-default", got)
	}
}

func TestTenantScopedCommandsNeverInheritActiveProject(t *testing.T) {
	fs := newFakeFS()
	deps := cli.CommandDeps{
		Env: envMap(map[string]string{
			"KODEMA_CONFIG_DIR":      "/tmp/tenant-cfg",
			"KODEMA_PROJECT":         "env-proj",
			"KODEMA_DEFAULT_PROJECT": "default-env-proj",
		}),
	}

	// Set active project via `kodema use`.
	usePorts, _, errOut := testPorts(nil)
	usePorts.Files = fs
	if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "used-proj"}, usePorts, deps); code != cli.ExitSuccess {
		t.Fatalf("use used-proj exit=%d stderr=%q", code, errOut.String())
	}

	cfg := cli.Config{
		ServerURL: "https://kodema.example.com",
		Project:   "ambient-proj",
		Output:    cli.OutputJSON,
	}

	// 1. member / membership commands default to tenant scope (project_id == "") and
	// MUST NOT inherit kodema use, KODEMA_PROJECT, or ambient config.Project.
	tenantMemberCases := [][]string{
		{"member", "list"},
		{"member", "grant", "oidc-alice", "--role", "engineer"},
		{"member", "revoke", "oidc-alice", "--expected-version", "1"},
		{"membership", "list"},
		{"membership", "grant", "oidc-alice", "--role", "engineer"},
		{"membership", "revoke", "oidc-alice", "--expected-version", "1"},
	}
	for _, args := range tenantMemberCases {
		t.Run("tenant_scoped_default_"+strings.Join(args[:2], "_"), func(t *testing.T) {
			var captured map[string]any
			called := false
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				called = true
				_ = json.Unmarshal(inv.Request.Input, &captured)
				switch inv.Operation {
				case "membership.list":
					return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"memberships":[]}`)}, nil
				case "membership.grant", "membership.revoke":
					return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"version":1}`)}, nil
				default:
					t.Fatalf("unexpected op %s", inv.Operation)
					return api.Result{}, nil
				}
			}}
			ports, _, stderr := testPorts(transport)
			ports.Files = fs
			code := cli.RunWithDeps(context.Background(), cfg, args, ports, deps)
			if code != cli.ExitSuccess {
				t.Fatalf("%v exit=%d stderr=%q; want ExitSuccess (tenant scope)", args, code, stderr.String())
			}
			if !called {
				t.Fatalf("%v did not invoke transport", args)
			}
			if pid, hasProject := captured["project_id"]; hasProject && pid != "" {
				t.Fatalf("%v unexpectedly inherited project_id=%v; want tenant scope", args, pid)
			}
		})
	}

	// Explicit empty --project "" is rejected as usage error rather than silently narrowing or falling back.
	t.Run("member_list_rejects_empty_explicit_project", func(t *testing.T) {
		ports, _, stderr := testPorts(&scriptedTransport{})
		ports.Files = fs
		if code := cli.RunWithDeps(context.Background(), cfg, []string{"member", "list", "--project", ""}, ports, deps); code != cli.ExitUsage {
			t.Fatalf("member list --project '' exit=%d stderr=%q; want ExitUsage", code, stderr.String())
		}
	})

	// 2. Explicit -p / --project works on member commands even when kodema use & KODEMA_PROJECT are set.
	t.Run("member_list_and_grant_accept_explicit_project", func(t *testing.T) {
		var seenProjects []string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			var payload struct {
				ProjectID string `json:"project_id"`
			}
			_ = json.Unmarshal(inv.Request.Input, &payload)
			seenProjects = append(seenProjects, payload.ProjectID)
			switch inv.Operation {
			case "membership.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"memberships":[]}`)}, nil
			case "membership.grant":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"version":1}`)}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, stderr := testPorts(transport)
		ports.Files = fs
		if code := cli.RunWithDeps(context.Background(), cfg, []string{"member", "list", "-p", "explicit-p"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("member list -p exit=%d stderr=%q", code, stderr.String())
		}
		explicitGlobalDeps := deps
		explicitGlobalDeps.ExplicitProject = true
		cfgExplicit := cfg
		cfgExplicit.Project = "explicit-global"
		if code := cli.RunWithDeps(context.Background(), cfgExplicit, []string{"member", "grant", "oidc-alice", "--role", "engineer"}, ports, explicitGlobalDeps); code != cli.ExitSuccess {
			t.Fatalf("member grant explicit global exit=%d stderr=%q", code, stderr.String())
		}
		if len(seenProjects) != 2 || seenProjects[0] != "explicit-p" || seenProjects[1] != "explicit-global" {
			t.Fatalf("seenProjects = %v; want [explicit-p explicit-global]", seenProjects)
		}
	})

	// 3. `kodema call project.update` and `kodema call membership.*` must not inject active project,
	// KODEMA_PROJECT, or config project unless -p/--project was explicitly passed.
	for _, op := range []string{"project.update", "membership.list", "membership.grant", "membership.revoke"} {
		t.Run("call_"+op+"_does_not_inherit_active_project", func(t *testing.T) {
			var captured map[string]any
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				captured = nil
				_ = json.Unmarshal(inv.Request.Input, &captured)
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
			}}
			ports, _, stderr := testPorts(transport)
			ports.Files = fs
			input := `{}`
			switch op {
			case "project.update":
				input = `{"name":"Renamed Project"}`
			case "membership.grant":
				input = `{"principal_id":"oidc-alice","roles":["engineer"]}`
			case "membership.revoke":
				input = `{"principal_id":"oidc-alice"}`
			}
			args := []string{"call", op, "--input", input}
			if op != "membership.list" {
				args = append(args, "--idempotency-key", "k-1")
			}
			if op == "project.update" || op == "membership.revoke" {
				args = append(args, "--expected-version", "1")
			}
			depsWithCfgProj := deps
			depsWithCfgProj.ExplicitConfigProject = true
			if code := cli.RunWithDeps(context.Background(), cfg, args, ports, depsWithCfgProj); code != cli.ExitSuccess {
				t.Fatalf("call %s exit=%d stderr=%q", op, code, stderr.String())
			}
			if _, hasProject := captured["project_id"]; hasProject {
				t.Fatalf("call %s unexpectedly inherited project_id=%v", op, captured["project_id"])
			}

			// Explicit -p IS injected.
			argsExplicit := append(append([]string(nil), args...), "-p", "explicit-target")
			if code := cli.RunWithDeps(context.Background(), cfg, argsExplicit, ports, depsWithCfgProj); code != cli.ExitSuccess {
				t.Fatalf("call %s -p exit=%d stderr=%q", op, code, stderr.String())
			}
			if captured["project_id"] != "explicit-target" {
				t.Fatalf("call %s -p project_id=%v; want explicit-target", op, captured["project_id"])
			}
		})
	}

	// 4. Tenant-wide service commands and project commands never inherit active project.
	t.Run("service_tenant_wide_and_project_list_ignore_active_project", func(t *testing.T) {
		var capturedOps []api.Invocation
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			capturedOps = append(capturedOps, inv)
			switch inv.Operation {
			case "service.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"services":[]}`)}, nil
			case "service.create":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"service_id":"svc-tenant","version":1}`)}, nil
			case "project.list":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"projects":[]}`)}, nil
			case "principal.whoami":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"principal_id":"oidc-1","kind":"human","tenant_id":"t1"}`)}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, stderr := testPorts(transport)
		ports.Files = fs
		for _, args := range [][]string{
			{"service", "list", "--tenant-wide"},
			{"service", "create", "svc-tenant", "--tenant-wide"},
			{"project", "list"},
			{"whoami"},
		} {
			if code := cli.RunWithDeps(context.Background(), cfg, args, ports, deps); code != cli.ExitSuccess {
				t.Fatalf("%v exit=%d stderr=%q", args, code, stderr.String())
			}
		}
		for _, inv := range capturedOps {
			var body map[string]any
			_ = json.Unmarshal(inv.Request.Input, &body)
			if pid, ok := body["project_id"]; ok && pid != "" {
				t.Fatalf("%s unexpectedly carried project_id=%v", inv.Operation, pid)
			}
		}
	})
}

func TestInitCommand(t *testing.T) {
	t.Run("default creates project and 1-to-1 repo, sets active project, and renders table and json", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-cfg"})}

		var seen []api.Invocation
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			seen = append(seen, inv)
			switch inv.Operation {
			case "project.create":
				return api.Result{
					Operation: inv.Operation,
					Body:      json.RawMessage(`{"project_id":"pomodoro","version":1}`),
				}, nil
			case "repository.create":
				return api.Result{
					Operation: inv.Operation,
					Body: json.RawMessage(`{
						"name":"pomodoro",
						"resource_id":"git-pomodoro",
						"binding_id":"git-pomodoro",
						"enforcing_service":"git",
						"default_branch":"main",
						"clone_url":"https://127.0.0.1:8443/git/pomodoro.git",
						"trusted_origins":["https://127.0.0.1:8443"],
						"version":1,
						"created":true
					}`),
				}, nil
			case "repository.list":
				return api.Result{
					Operation: inv.Operation,
					Body:      json.RawMessage(`{"repositories":[]}`),
				}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}

		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		if code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("init exit=%d stderr=%q", code, errOut.String())
		}
		if len(seen) != 2 || seen[0].Operation != "project.create" || seen[1].Operation != "repository.create" {
			t.Fatalf("invocations = %+v", seen)
		}
		var projReq api.ProjectCreateRequest
		_ = json.Unmarshal(seen[0].Request.Input, &projReq)
		if projReq.ProjectID != "pomodoro" || projReq.Name != "pomodoro" {
			t.Fatalf("project.create req = %+v", projReq)
		}
		var repoRaw map[string]any
		_ = json.Unmarshal(seen[1].Request.Input, &repoRaw)
		if repoRaw["project_id"] != "pomodoro" || repoRaw["name"] != "pomodoro" || repoRaw["default_branch"] != "main" {
			t.Fatalf("repository.create req = %v", repoRaw)
		}
		if _, hasPolicy := repoRaw["policy"]; hasPolicy {
			t.Fatalf("default init unexpectedly sent policy field: %v", repoRaw)
		}
		for _, want := range []string{
			"project_id\tpomodoro",
			"name\tpomodoro",
			"version\t1",
			"active_project\tpomodoro",
			"repository\tpomodoro",
			"resource_id\tgit-pomodoro",
			"default_branch\tmain",
			"policy\tprotected (main requires review approval; use --open for unprotected)",
			"clone_url\thttps://127.0.0.1:8443/git/pomodoro.git",
		} {
			if !strings.Contains(out.String(), want) {
				t.Fatalf("init stdout missing %q:\n%s", want, out.String())
			}
		}

		// Default init JSON schema omits policy (strictly unchanged).
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputJSON}, []string{"init", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("init json exit=%d stderr=%q", code, errOut.String())
		}
		var defaultJSON map[string]any
		if err := json.Unmarshal(out.Bytes(), &defaultJSON); err != nil {
			t.Fatalf("decode default init json %q: %v", out.String(), err)
		}
		if _, hasPolicy := defaultJSON["policy"]; hasPolicy {
			t.Fatalf("default init json unexpectedly carried policy field: %v", defaultJSON)
		}

		// Subsequent project-scoped command uses active project "pomodoro" automatically.
		out.Reset()
		errOut.Reset()
		if code := cli.RunWithDeps(context.Background(), cfg, []string{"repo", "list"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("repo list after init exit=%d stderr=%q", code, errOut.String())
		}
		var listReq api.RepositoryListRequest
		_ = json.Unmarshal(seen[len(seen)-1].Request.Input, &listReq)
		if listReq.ProjectID != "pomodoro" {
			t.Fatalf("repo list project_id = %q; want pomodoro", listReq.ProjectID)
		}
	})

	t.Run("json and table output with --open --empty forwards policy open and init false", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-open-cfg"})}

		var repoRaw map[string]any
		var repoReq api.RepositoryCreateRequest
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "project.create":
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"demo","version":1}`)}, nil
			case "repository.create":
				_ = json.Unmarshal(inv.Request.Input, &repoRaw)
				_ = json.Unmarshal(inv.Request.Input, &repoReq)
				return api.Result{
					Operation: inv.Operation,
					Body: json.RawMessage(`{
						"name":"demo",
						"resource_id":"git-demo",
						"binding_id":"git-demo",
						"enforcing_service":"git",
						"default_branch":"trunk",
						"policy":"open",
						"clone_url":"https://127.0.0.1:8443/git/demo.git",
						"trusted_origins":["https://127.0.0.1:8443"],
						"version":1,
						"created":true
					}`),
				}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		code := cli.RunWithDeps(context.Background(), cfg, []string{
			"init", "demo", "--name", "Demo App", "--default-branch", "trunk", "--open", "--empty", "--output", "json",
		}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("init --open --empty exit=%d stderr=%q", code, errOut.String())
		}
		if repoRaw["policy"] != "open" || repoRaw["default_branch"] != "trunk" || repoReq.Policy != api.RepositoryPolicyOpen || repoReq.Init == nil || *repoReq.Init {
			t.Fatalf("repository.create wire payload = %v (req=%+v); want policy=open default_branch=trunk init=false", repoRaw, repoReq)
		}
		var decoded struct {
			ProjectID     string                     `json:"project_id"`
			Name          string                     `json:"name"`
			ActiveProject string                     `json:"active_project"`
			Policy        string                     `json:"policy"`
			Repository    api.RepositoryCreateResult `json:"repository"`
		}
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatalf("decode init json %q: %v", out.String(), err)
		}
		if decoded.ProjectID != "demo" || decoded.Name != "Demo App" || decoded.ActiveProject != "demo" || decoded.Policy != "open" || decoded.Repository.CloneURL != "https://127.0.0.1:8443/git/demo.git" {
			t.Fatalf("decoded init json = %+v", decoded)
		}

		// Table output with --open displays `policy\topen` (not protected).
		out.Reset()
		errOut.Reset()
		code = cli.RunWithDeps(context.Background(), cfg, []string{
			"init", "demo", "--name", "Demo App", "--default-branch", "trunk", "--open", "--empty",
		}, ports, deps)
		if code != cli.ExitSuccess {
			t.Fatalf("init --open --empty table exit=%d stderr=%q", code, errOut.String())
		}
		if !strings.Contains(out.String(), "policy\topen\n") {
			t.Fatalf("init --open table missing policy\\topen:\n%s", out.String())
		}
		if strings.Contains(out.String(), "protected") {
			t.Fatalf("init --open table unexpectedly mentioned protected:\n%s", out.String())
		}
	})

	t.Run("--no-repo skips repository creation and still sets active project", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-norepo-cfg"})}

		var ops []string
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			ops = append(ops, inv.Operation)
			return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"DocsOnly","version":1}`)}, nil
		}}
		ports, out, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputJSON}

		if code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "DocsOnly", "--no-repo"}, ports, deps); code != cli.ExitSuccess {
			t.Fatalf("init --no-repo exit=%d stderr=%q", code, errOut.String())
		}
		if len(ops) != 1 || ops[0] != "project.create" {
			t.Fatalf("ops = %v; want [project.create]", ops)
		}
		var decoded map[string]any
		if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
			t.Fatalf("decode json %q: %v", out.String(), err)
		}
		if decoded["active_project"] != "DocsOnly" {
			t.Fatalf("decoded = %v", decoded)
		}
		if _, hasRepo := decoded["repository"]; hasRepo {
			t.Fatalf("expected no repository field with --no-repo: %v", decoded)
		}
	})

	t.Run("already-existing project returns clear hint and leaves active context untouched", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-exists-cfg"})}

		usePorts, _, _ := testPorts(nil)
		usePorts.Files = fs
		_ = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "existing-active"}, usePorts, deps)

		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			return api.Result{}, &api.Error{Code: api.CodeVersionConflict, Message: `project "pomodoro" already exists`}
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("init conflict exit=%d; want ExitFailure", code)
		}
		if !strings.Contains(errOut.String(), "already exists") || !strings.Contains(errOut.String(), "kodema use pomodoro") {
			t.Fatalf("stderr = %q; want conflict + kodema use hint", errOut.String())
		}

		// Active project must remain "existing-active".
		showPorts, showOut, _ := testPorts(nil)
		showPorts.Files = fs
		_ = cli.RunWithDeps(context.Background(), cli.Config{Output: cli.OutputTable}, []string{"use"}, showPorts, deps)
		if !strings.Contains(showOut.String(), "project\texisting-active") {
			t.Fatalf("active project changed on failed init: %q", showOut.String())
		}
	})

	t.Run("does not report env_override when only KODEMA_DEFAULT_PROJECT is set", func(t *testing.T) {
		for _, format := range []cli.OutputFormat{cli.OutputTable, cli.OutputJSON} {
			fs := newFakeFS()
			deps := cli.CommandDeps{Env: envMap(map[string]string{
				"KODEMA_CONFIG_DIR":      "/tmp/init-default-env",
				"KODEMA_DEFAULT_PROJECT": "project-local",
			})}
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				if inv.Operation == "project.create" {
					return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"pomodoro","version":1}`)}, nil
				}
				return api.Result{
					Operation: inv.Operation,
					Body:      json.RawMessage(`{"name":"pomodoro","resource_id":"git-pomodoro","binding_id":"git-pomodoro","enforcing_service":"git","default_branch":"main","clone_url":"https://127.0.0.1:8443/git/pomodoro.git","trusted_origins":["https://127.0.0.1:8443"],"version":1,"created":true}`),
				}, nil
			}}
			ports, out, errOut := testPorts(transport)
			ports.Files = fs
			cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: format}
			if code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
				t.Fatalf("init (%s) exit=%d stderr=%q", format, code, errOut.String())
			}
			if strings.Contains(out.String(), "env_override") {
				t.Fatalf("init (%s) unexpectedly reported env_override for KODEMA_DEFAULT_PROJECT:\n%s", format, out.String())
			}
		}
	})

	t.Run("reports KODEMA_PROJECT env_override in table and json outputs", func(t *testing.T) {
		for _, format := range []cli.OutputFormat{cli.OutputTable, cli.OutputJSON} {
			fs := newFakeFS()
			deps := cli.CommandDeps{Env: envMap(map[string]string{
				"KODEMA_CONFIG_DIR": "/tmp/init-env-override",
				"KODEMA_PROJECT":    "project-local",
			})}
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				if inv.Operation == "project.create" {
					return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"pomodoro","version":1}`)}, nil
				}
				return api.Result{
					Operation: inv.Operation,
					Body:      json.RawMessage(`{"name":"pomodoro","resource_id":"git-pomodoro","binding_id":"git-pomodoro","enforcing_service":"git","default_branch":"main","clone_url":"https://127.0.0.1:8443/git/pomodoro.git","trusted_origins":["https://127.0.0.1:8443"],"version":1,"created":true}`),
				}, nil
			}}
			ports, out, errOut := testPorts(transport)
			ports.Files = fs
			cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: format}
			if code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
				t.Fatalf("init (%s) exit=%d stderr=%q", format, code, errOut.String())
			}
			if format == cli.OutputTable {
				if !strings.Contains(out.String(), "env_override\tproject-local (KODEMA_PROJECT)") {
					t.Fatalf("table stdout missing env_override:\n%s", out.String())
				}
			} else {
				var decoded map[string]any
				if err := json.Unmarshal(out.Bytes(), &decoded); err != nil {
					t.Fatalf("decode json %q: %v", out.String(), err)
				}
				if decoded["env_override"] != "project-local" {
					t.Fatalf("json env_override = %v; want project-local", decoded["env_override"])
				}
			}
		}
	})

	t.Run("repo failure after project creation reports clear recovery hint with flags and preserves active context", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-repofail-cfg"})}
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation == "project.create" {
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"pomodoro","version":1}`)}, nil
			}
			return api.Result{}, fault.New(fault.DependencyUnavailable, "git repository provisioning is not configured on this server")
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro", "--default-branch", "trunk", "--open"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("init repo fail exit=%d; want ExitFailure", code)
		}
		for _, want := range []string{
			`created project "pomodoro"`,
			"kodema use pomodoro",
			"kodema repo create pomodoro --default-branch trunk --open",
		} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr = %q; missing %q", errOut.String(), want)
			}
		}
	})

	t.Run("init --open annotates unknown field policy server incompatibility clearly", func(t *testing.T) {
		fs := newFakeFS()
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-open-compat"})}
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation == "project.create" {
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"pomodoro","version":1}`)}, nil
			}
			return api.Result{}, &api.Error{Code: api.CodeInvalidInput, Message: `invalid JSON body: json: unknown field "policy"`}
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro", "--default-branch", "trunk", "--open"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("init --open incompat exit=%d; want ExitFailure", code)
		}
		for _, want := range []string{
			"does not yet support --open repository policy",
			"kodema use pomodoro",
			"kodema repo create pomodoro --default-branch trunk",
		} {
			if !strings.Contains(errOut.String(), want) {
				t.Fatalf("stderr = %q; missing %q", errOut.String(), want)
			}
		}
		if strings.Contains(errOut.String(), "kodema repo create pomodoro --default-branch trunk --open") {
			t.Fatalf("stderr hint should omit --open when server rejects policy:\n%s", errOut.String())
		}
	})

	t.Run("context save failure after project and repo creation mentions the created repository", func(t *testing.T) {
		fs := newFakeFS()
		ctxPath := filepath.Join("/tmp/init-savefail-cfg", "context.json")
		fs.replaceErr[ctxPath] = errors.New("disk full")
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/init-savefail-cfg"})}
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			if inv.Operation == "project.create" {
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{"project_id":"pomodoro","version":1}`)}, nil
			}
			return api.Result{
				Operation: inv.Operation,
				Body:      json.RawMessage(`{"name":"pomodoro","resource_id":"git-pomodoro","binding_id":"git-pomodoro","enforcing_service":"git","default_branch":"main","version":1,"created":true}`),
			}, nil
		}}
		ports, _, errOut := testPorts(transport)
		ports.Files = fs
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

		code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "pomodoro"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("init save fail exit=%d; want ExitFailure", code)
		}
		if !strings.Contains(errOut.String(), `created project "pomodoro" and repository "pomodoro"`) {
			t.Fatalf("stderr = %q; want mention of created project and repository", errOut.String())
		}
	})

	t.Run("validates repo name and flag combinations before making any API calls", func(t *testing.T) {
		for _, args := range [][]string{
			{"init", "admin"},
			{"init", "UpperCase"},
			{"init", "pomodoro", "--no-repo", "--open"},
			{"init", "pomodoro", "--no-repo", "--empty"},
			{"init", "pomodoro", "--no-repo", "--default-branch", "trunk"},
			{"init"},
		} {
			called := false
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				called = true
				return api.Result{Operation: inv.Operation, Body: json.RawMessage(`{}`)}, nil
			}}
			ports, _, errOut := testPorts(transport)
			cfg := cli.Config{ServerURL: "https://kodema.example.com"}
			code := cli.RunWithDeps(context.Background(), cfg, args, ports, cli.CommandDeps{})
			if code != cli.ExitUsage {
				t.Fatalf("args %v exit=%d stderr=%q; want ExitUsage", args, code, errOut.String())
			}
			if called {
				t.Fatalf("args %v made an API call despite invalid input", args)
			}
		}
	})
}

func TestRepoCreateAutoNamespacingAndEscapeHatches(t *testing.T) {
	cases := []struct {
		name           string
		activeProject  string
		args           []string
		wantProject    string
		wantRepoName   string
		wantResourceID string
		wantPolicy     string
	}{
		{
			name:           "bare_name_auto_namespaced",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "api"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro/api",
			wantResourceID: "git-pomodoro-api",
		},
		{
			name:           "bare_name_with_dot_git_auto_namespaced",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "web.git"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro/web",
			wantResourceID: "git-pomodoro-web",
		},
		{
			name:           "same_bare_name_in_second_project_is_collision_free",
			activeProject:  "billing",
			args:           []string{"repo", "create", "api"},
			wantProject:    "billing",
			wantRepoName:   "billing/api",
			wantResourceID: "git-billing-api",
		},
		{
			name:           "name_equals_project_stays_1_to_1",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "pomodoro"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro",
			wantResourceID: "git-pomodoro",
		},
		{
			name:           "name_equals_project_with_dot_git_stays_1_to_1",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "pomodoro.git"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro",
			wantResourceID: "git-pomodoro",
		},
		{
			name:           "explicit_slash_path_kept_verbatim",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "org/shared-lib"},
			wantProject:    "pomodoro",
			wantRepoName:   "org/shared-lib",
			wantResourceID: "git-org-shared-lib",
		},
		{
			name:           "already_prefixed_slash_path_not_double_prefixed",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "pomodoro/api"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro/api",
			wantResourceID: "git-pomodoro-api",
		},
		{
			name:           "path_escape_hatch_without_positional",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "--path", "web"},
			wantProject:    "pomodoro",
			wantRepoName:   "web",
			wantResourceID: "git-web",
		},
		{
			name:           "path_escape_hatch_trims_dot_git",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "--path", "shared-api.git"},
			wantProject:    "pomodoro",
			wantRepoName:   "shared-api",
			wantResourceID: "git-shared-api",
		},
		{
			name:           "explicit_project_flag_controls_namespace",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "worker", "-p", "payments"},
			wantProject:    "payments",
			wantRepoName:   "payments/worker",
			wantResourceID: "git-payments-worker",
		},
		{
			name:           "open_flag_forwards_policy_open",
			activeProject:  "pomodoro",
			args:           []string{"repo", "create", "api", "--open"},
			wantProject:    "pomodoro",
			wantRepoName:   "pomodoro/api",
			wantResourceID: "git-pomodoro-api",
			wantPolicy:     "open",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeFS()
			deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_CONFIG_DIR": "/tmp/repo-ns-cfg"})}

			usePorts, _, useErr := testPorts(nil)
			usePorts.Files = fs
			if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", tc.activeProject}, usePorts, deps); code != cli.ExitSuccess {
				t.Fatalf("use %s exit=%d stderr=%q", tc.activeProject, code, useErr.String())
			}

			var wirePayload map[string]any
			transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
				if inv.Operation != "repository.create" {
					t.Fatalf("op = %s; want repository.create", inv.Operation)
				}
				if err := json.Unmarshal(inv.Request.Input, &wirePayload); err != nil {
					t.Fatalf("unmarshal wire input: %v", err)
				}
				name, _ := wirePayload["name"].(string)
				resID := api.DeriveRepositoryResourceID(name)
				body, _ := json.Marshal(api.RepositoryCreateResult{
					Name:             name,
					ResourceID:       resID,
					BindingID:        resID,
					EnforcingService: "git",
					DefaultBranch:    "main",
					CloneURL:         "https://127.0.0.1:8443/git/" + name + ".git",
					TrustedOrigins:   []string{"https://127.0.0.1:8443"},
					Version:          1,
					Created:          true,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil
			}}

			ports, out, errOut := testPorts(transport)
			ports.Files = fs
			cfg := cli.Config{ServerURL: "https://kodema.example.com", Output: cli.OutputTable}

			if code := cli.RunWithDeps(context.Background(), cfg, tc.args, ports, deps); code != cli.ExitSuccess {
				t.Fatalf("args %v exit=%d stderr=%q", tc.args, code, errOut.String())
			}
			if wirePayload["project_id"] != tc.wantProject {
				t.Fatalf("project_id = %v; want %q", wirePayload["project_id"], tc.wantProject)
			}
			if wirePayload["name"] != tc.wantRepoName {
				t.Fatalf("name = %v; want %q", wirePayload["name"], tc.wantRepoName)
			}
			if gotRes := api.DeriveRepositoryResourceID(tc.wantRepoName); gotRes != tc.wantResourceID {
				t.Fatalf("DeriveRepositoryResourceID(%q) = %q; want %q", tc.wantRepoName, gotRes, tc.wantResourceID)
			}
			if !strings.Contains(out.String(), "resource_id\t"+tc.wantResourceID) {
				t.Fatalf("stdout missing resource_id %q:\n%s", tc.wantResourceID, out.String())
			}
			if tc.wantPolicy == "" {
				if _, hasPolicy := wirePayload["policy"]; hasPolicy {
					t.Fatalf("unexpected policy field in wire payload: %v", wirePayload)
				}
			} else if wirePayload["policy"] != tc.wantPolicy {
				t.Fatalf("policy = %v; want %q", wirePayload["policy"], tc.wantPolicy)
			}
		})
	}

	t.Run("rejects invalid names, missing name, empty --path, and positional with --path", func(t *testing.T) {
		for _, args := range [][]string{
			{"repo", "create"},
			{"repo", "create", "--path", ""},
			{"repo", "create", "--path", "admin"},
			{"repo", "create", "/api"},
			{"repo", "create", "api/"},
			{"repo", "create", "a//b"},
			{"repo", "create", ".git"},
			{"repo", "create", "--path", ".git"},
			{"repo", "create", "api", "--path", "shared-api"},
		} {
			ports, _, errOut := testPorts(&scriptedTransport{})
			cfg := cli.Config{ServerURL: "https://kodema.example.com", Project: "pomodoro"}
			if code := cli.Run(context.Background(), cfg, args, ports); code != cli.ExitUsage {
				t.Fatalf("args %v exit=%d stderr=%q; want ExitUsage", args, code, errOut.String())
			}
		}
	})

	t.Run("repo create --open annotates unknown field policy server incompatibility clearly", func(t *testing.T) {
		transport := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			return api.Result{}, &api.Error{Code: api.CodeInvalidInput, Message: `invalid JSON body: json: unknown field "policy"`}
		}}
		ports, _, errOut := testPorts(transport)
		cfg := cli.Config{ServerURL: "https://kodema.example.com", Project: "pomodoro"}
		if code := cli.Run(context.Background(), cfg, []string{"repo", "create", "api", "--open"}, ports); code != cli.ExitFailure {
			t.Fatalf("repo create --open incompat exit=%d; want ExitFailure", code)
		}
		if !strings.Contains(errOut.String(), "does not yet support --open repository policy") || !strings.Contains(errOut.String(), "re-run without --open") {
			t.Fatalf("stderr = %q; want clear --open incompatibility message and hint", errOut.String())
		}
	})
}

func TestHelpDocumentsInitUseAndRepoNaming(t *testing.T) {
	cases := []struct {
		args     []string
		contains []string
	}{
		{args: []string{"help"}, contains: []string{"init", "use", "kodema use"}},
		{args: []string{"help", "init"}, contains: []string{"--no-repo", "--open", "--empty", "kodema use"}},
		{args: []string{"init", "--help"}, contains: []string{"--no-repo", "--open", "--empty"}},
		{args: []string{"help", "use"}, contains: []string{"--clear", "KODEMA_PROJECT", "kodema member"}},
		{args: []string{"use", "--help"}, contains: []string{"--clear", "KODEMA_PROJECT"}},
		{args: []string{"help", "repo", "create"}, contains: []string{"--path", "--open", "--empty", "<project>/<name>"}},
		{args: []string{"help", "repository", "create"}, contains: []string{"--path", "--open", "--empty", "<project>/<name>"}},
		{args: []string{"help", "repo", "grant"}, contains: []string{"kodema use", "--perm"}},
		{args: []string{"help", "repo", "protect"}, contains: []string{"kodema use", "--branch"}},
		{args: []string{"help", "member"}, contains: []string{"never inherits", "kodema use"}},
		{args: []string{"help", "membership"}, contains: []string{"never inherits", "kodema use"}},
		{args: []string{"help", "membership", "list"}, contains: []string{"--project", "kodema use"}},
	}
	for _, tc := range cases {
		t.Run(strings.Join(tc.args, "_"), func(t *testing.T) {
			ports, out, errOut := testPorts(nil)
			if code := cli.Run(context.Background(), cli.Config{}, tc.args, ports); code != cli.ExitSuccess {
				t.Fatalf("help %v exit=%d stderr=%q", tc.args, code, errOut.String())
			}
			for _, want := range tc.contains {
				if !strings.Contains(out.String(), want) {
					t.Fatalf("help %v missing %q:\n%s", tc.args, want, out.String())
				}
			}
		})
	}
}
