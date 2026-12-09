package clientcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/optimiware/kodema/api"
)

func TestUseInitAndRepoNamingEndToEndWiring(t *testing.T) {
	isolateUserConfig(t)

	credFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(credFile, []byte("kodex.test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	type recordedReq struct {
		Method string
		Path   string
		Body   map[string]any
	}
	var (
		mu       sync.Mutex
		requests []recordedReq
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if len(rawBody) > 0 {
			_ = json.Unmarshal(rawBody, &decoded)
		}
		mu.Lock()
		requests = append(requests, recordedReq{Method: r.Method, Path: r.URL.Path, Body: decoded})
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects":
			_, _ = w.Write([]byte(`{"operation":"project.create","body":{"project_id":"pomodoro","version":1}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/repositories"):
			input, _ := decoded["input"].(map[string]any)
			name, _ := input["name"].(string)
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
			env, _ := json.Marshal(api.Result{Operation: "repository.create", Body: body})
			_, _ = w.Write(env)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/memberships"):
			_, _ = w.Write([]byte(`{"operation":"membership.list","body":{"memberships":[]}}`))
		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer server.Close()

	runCmd := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// 1. `kodema init pomodoro --open --output json` creates project + repo and persists context.json under XDG_CONFIG_HOME.
	code, out, errOut := runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"init", "pomodoro", "--open", "--output", "json",
	)
	if code != 0 {
		t.Fatalf("init exit=%d stderr=%q", code, errOut)
	}
	var initOut map[string]any
	if err := json.Unmarshal([]byte(out), &initOut); err != nil {
		t.Fatalf("decode init json %q: %v", out, err)
	}
	if initOut["active_project"] != "pomodoro" || initOut["policy"] != "open" {
		t.Fatalf("init json = %v", initOut)
	}
	ctxPath := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "kodema", "context.json")
	if _, err := os.Stat(ctxPath); err != nil {
		t.Fatalf("expected context file at %s: %v", ctxPath, err)
	}

	// Verify wire request for repository.create carried policy="open".
	mu.Lock()
	if len(requests) != 2 {
		t.Fatalf("requests = %d; want 2", len(requests))
	}
	repoInput, _ := requests[1].Body["input"].(map[string]any)
	mu.Unlock()
	if repoInput["name"] != "pomodoro" || repoInput["policy"] != "open" {
		t.Fatalf("init repository.create input = %v", repoInput)
	}

	// 2. `kodema use` offline (no --server!) shows "pomodoro".
	code, out, errOut = runCmd(t, "use")
	if code != 0 || strings.TrimSpace(out) != "project\tpomodoro" {
		t.Fatalf("use offline exit=%d out=%q err=%q", code, out, errOut)
	}

	// 3. `kodema repo create api` inherits active project "pomodoro" and auto-namespaces to "pomodoro/api".
	code, out, errOut = runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"repo", "create", "api",
	)
	if code != 0 {
		t.Fatalf("repo create api exit=%d stderr=%q", code, errOut)
	}
	if !strings.Contains(out, "repository\tpomodoro/api") || !strings.Contains(out, "resource_id\tgit-pomodoro-api") {
		t.Fatalf("repo create api stdout = %q", out)
	}

	// 4. `kodema member list` defaults to tenant scope (/api/v1/memberships) and
	// MUST NOT inherit `kodema use` or `KODEMA_PROJECT`, even with both set.
	t.Setenv("KODEMA_PROJECT", "env-proj")
	code, _, errOut = runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"member", "list",
	)
	if code != 0 {
		t.Fatalf("member list without explicit --project exit=%d stderr=%q; want 0 (tenant scope)", code, errOut)
	}

	// 5. Explicit --project (hoisted) and -p work on `kodema member list`.
	code, _, errOut = runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"member", "list", "--project", "explicit-hoisted",
	)
	if code != 0 {
		t.Fatalf("member list --project exit=%d stderr=%q", code, errOut)
	}
	code, _, errOut = runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"member", "list", "-p", "explicit-short",
	)
	if code != 0 {
		t.Fatalf("member list -p exit=%d stderr=%q", code, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if got := requests[len(requests)-3].Path; got != "/api/v1/memberships" {
		t.Fatalf("tenant-scoped member list path = %q; want /api/v1/memberships", got)
	}
	if got := requests[len(requests)-2].Path; got != "/api/v1/projects/explicit-hoisted/memberships" {
		t.Fatalf("hoisted member list path = %q", got)
	}
	if got := requests[len(requests)-1].Path; got != "/api/v1/projects/explicit-short/memberships" {
		t.Fatalf("-p member list path = %q", got)
	}
}

func TestUseOfflineFastPathWithBrokenCAFileAndCustomHomeDir(t *testing.T) {
	isolateUserConfig(t)

	// Write a default config.json referencing a missing/stale CA bundle.
	cfgDir := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "kodema")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(cfgDir, "config.json")
	cfgBody := `{"server_url":"https://127.0.0.1:8443","ca_file":"/nonexistent/stale/ca.crt","output":"json"}`
	if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}

	runCmd := func(t *testing.T, deps cliDeps, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// 1. `kodema use pomodoro` succeeds offline despite broken ca_file in config.json and honors output=json.
	code, out, errOut := runCmd(t, defaultCLIDeps(), "use", "pomodoro")
	if code != 0 {
		t.Fatalf("use pomodoro with broken ca_file exit=%d stderr=%q", code, errOut)
	}
	var view map[string]any
	if err := json.Unmarshal([]byte(out), &view); err != nil || view["project"] != "pomodoro" {
		t.Fatalf("use pomodoro json=%q err=%v; want project=pomodoro", out, err)
	}

	// 2. `kodema use --clear` succeeds offline despite broken ca_file in config.json.
	code, out, errOut = runCmd(t, defaultCLIDeps(), "use", "--clear")
	if code != 0 {
		t.Fatalf("use --clear with broken ca_file exit=%d stderr=%q", code, errOut)
	}
	view = nil
	if err := json.Unmarshal([]byte(out), &view); err != nil || view["cleared"] != true {
		t.Fatalf("use --clear json=%q err=%v; want cleared=true", out, err)
	}

	// 3. `kodema use --project foo` (hoisted) is refused with exit code 2.
	code, _, errOut = runCmd(t, defaultCLIDeps(), "use", "--project", "foo")
	if code != 2 || !strings.Contains(errOut, "--project cannot be used with 'kodema use'") {
		t.Fatalf("use --project foo exit=%d stderr=%q; want exit 2 with refusal", code, errOut)
	}

	// 4. Custom injected deps.homeDir is honored when context env vars are unset.
	customHome := t.TempDir()
	deps := defaultCLIDeps()
	deps.environment = func(string) string { return "" }
	deps.homeDir = func() (string, error) { return customHome, nil }
	code, _, errOut = runCmd(t, deps, "use", "custom-home-proj")
	if code != 0 {
		t.Fatalf("use with custom homeDir exit=%d stderr=%q", code, errOut)
	}
	wantCustomPath := filepath.Join(customHome, ".config", "kodema", "context.json")
	data, err := os.ReadFile(wantCustomPath)
	if err != nil {
		t.Fatalf("expected context file under custom homeDir %s: %v", wantCustomPath, err)
	}
	if !strings.Contains(string(data), `"custom-home-proj"`) {
		t.Fatalf("context file content = %q; want custom-home-proj", string(data))
	}
}

func TestExplicitConfigProjectBeatsUseWhileUseBeatsAmbientConfig(t *testing.T) {
	isolateUserConfig(t)

	credFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(credFile, []byte("kodex.test-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu          sync.Mutex
		requestPath []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestPath = append(requestPath, r.URL.Path)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"operation":"repository.list","body":{"repositories":[]}}`))
	}))
	defer server.Close()

	// Write ambient default config.json with project="ambient-default".
	defaultCfgDir := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "kodema")
	if err := os.MkdirAll(defaultCfgDir, 0o700); err != nil {
		t.Fatal(err)
	}
	defaultCfgBody, _ := json.Marshal(map[string]string{
		"server_url":      server.URL,
		"credential_file": credFile,
		"project":         "ambient-default",
	})
	if err := os.WriteFile(filepath.Join(defaultCfgDir, "config.json"), defaultCfgBody, 0o600); err != nil {
		t.Fatal(err)
	}

	// Write an explicit config file with project="explicit-config-proj".
	explicitCfgPath := filepath.Join(t.TempDir(), "explicit-config.json")
	explicitCfgBody, _ := json.Marshal(map[string]string{
		"server_url":      server.URL,
		"credential_file": credFile,
		"project":         "explicit-config-proj",
	})
	if err := os.WriteFile(explicitCfgPath, explicitCfgBody, 0o600); err != nil {
		t.Fatal(err)
	}

	runCmd := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// Set active project via `kodema use`.
	if code, _, errOut := runCmd(t, "use", "from-use"); code != 0 {
		t.Fatalf("use from-use exit=%d stderr=%q", code, errOut)
	}

	// 1. `kodema use` beats ambient default config.json "project".
	if code, _, errOut := runCmd(t, "repo", "list"); code != 0 {
		t.Fatalf("repo list (use > ambient) exit=%d stderr=%q", code, errOut)
	}

	// 2. Explicit `--config <file>` "project" beats `kodema use`.
	if code, _, errOut := runCmd(t, "--config", explicitCfgPath, "repo", "list"); code != 0 {
		t.Fatalf("repo list (--config > use) exit=%d stderr=%q", code, errOut)
	}

	// 3. `KODEMA_PROJECT` beats explicit `--config <file>` "project".
	t.Setenv("KODEMA_PROJECT", "from-env")
	if code, _, errOut := runCmd(t, "--config", explicitCfgPath, "repo", "list"); code != 0 {
		t.Fatalf("repo list (KODEMA_PROJECT > --config) exit=%d stderr=%q", code, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"/api/v1/projects/from-use/repositories",
		"/api/v1/projects/explicit-config-proj/repositories",
		"/api/v1/projects/from-env/repositories",
	}
	if len(requestPath) != len(want) {
		t.Fatalf("request paths = %v; want %v", requestPath, want)
	}
	for i := range want {
		if requestPath[i] != want[i] {
			t.Fatalf("requestPath[%d] = %q; want %q", i, requestPath[i], want[i])
		}
	}
}

func TestEnvShDefaultProjectDoesNotOverrideInitOrUse(t *testing.T) {
	isolateUserConfig(t)

	credFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(credFile, []byte("kodex.tenant-admin-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		requests []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if len(rawBody) > 0 {
			_ = json.Unmarshal(rawBody, &decoded)
		}
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.Path)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects":
			_, _ = w.Write([]byte(`{"operation":"project.create","body":{"project_id":"pomodoro","version":1}}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/repositories"):
			input, _ := decoded["input"].(map[string]any)
			name, _ := input["name"].(string)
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
			env, _ := json.Marshal(api.Result{Operation: "repository.create", Body: body})
			_, _ = w.Write(env)
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/repositories"):
			_, _ = w.Write([]byte(`{"operation":"repository.list","body":{"repositories":[]}}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/memberships"):
			_, _ = w.Write([]byte(`{"operation":"membership.list","body":{"memberships":[]}}`))
		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer server.Close()

	// Simulate `source ~/.kodema/instances/default/env.sh`: KODEMA_URL, KODEMA_SERVER,
	// KODEMA_CREDENTIAL_FILE, and KODEMA_DEFAULT_PROJECT are set; KODEMA_PROJECT is NOT set.
	t.Setenv("KODEMA_URL", server.URL)
	t.Setenv("KODEMA_SERVER", server.URL)
	t.Setenv("KODEMA_CREDENTIAL_FILE", credFile)
	t.Setenv("KODEMA_DEFAULT_PROJECT", "project-local")
	t.Setenv("KODEMA_PROJECT", "")

	runCmd := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// 1. Fresh sourced env.sh (without init/use): project-scoped commands default cleanly to project-local
	// even though KODEMA_URL is set (skipping DiscoverDefaultInstance).
	if code, _, errOut := runCmd(t, "repo", "list"); code != 0 {
		t.Fatalf("fresh env.sh repo list exit=%d stderr=%q", code, errOut)
	}

	// 2. Tenant-scoped command (`kodema member list`) ignores KODEMA_DEFAULT_PROJECT.
	if code, _, errOut := runCmd(t, "member", "list"); code != 0 {
		t.Fatalf("member list with KODEMA_DEFAULT_PROJECT exit=%d stderr=%q", code, errOut)
	}

	// 3. `kodema init pomodoro` immediately switches active project with NO env_override warning.
	code, out, errOut := runCmd(t, "init", "pomodoro")
	if code != 0 {
		t.Fatalf("init pomodoro exit=%d stderr=%q", code, errOut)
	}
	if strings.Contains(out, "env_override") || strings.Contains(errOut, "env_override") {
		t.Fatalf("init pomodoro unexpectedly reported env_override: stdout=%q stderr=%q", out, errOut)
	}

	// 4. `kodema use` offline reports pomodoro with NO env_override warning.
	code, out, errOut = runCmd(t, "use")
	if code != 0 || strings.TrimSpace(out) != "project\tpomodoro" {
		t.Fatalf("use after init exit=%d out=%q err=%q; want project\\tpomodoro", code, out, errOut)
	}

	// 5. Subsequent project-scoped command targets pomodoro (not project-local!).
	if code, out, errOut := runCmd(t, "repo", "create", "api"); code != 0 {
		t.Fatalf("repo create api exit=%d stderr=%q", code, errOut)
	} else if !strings.Contains(out, "repository\tpomodoro/api") {
		t.Fatalf("repo create api stdout = %q; want pomodoro/api", out)
	}

	// 6. `kodema use --clear` falls back cleanly to KODEMA_DEFAULT_PROJECT (project-local).
	if code, _, errOut := runCmd(t, "use", "--clear"); code != 0 {
		t.Fatalf("use --clear exit=%d stderr=%q", code, errOut)
	}
	if code, _, errOut := runCmd(t, "repo", "list"); code != 0 {
		t.Fatalf("repo list after clear exit=%d stderr=%q", code, errOut)
	}

	// 7. Custom instance `KODEMA_DEFAULT_PROJECT=proj-staging` defaults to proj-staging without mutating context.json.
	t.Setenv("KODEMA_DEFAULT_PROJECT", "proj-staging")
	if code, _, errOut := runCmd(t, "repo", "list"); code != 0 {
		t.Fatalf("repo list with staging KODEMA_DEFAULT_PROJECT exit=%d stderr=%q", code, errOut)
	}
	ctxPath := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "kodema", "context.json")
	if _, err := os.Stat(ctxPath); !os.IsNotExist(err) {
		t.Fatalf("context.json unexpectedly exists after KODEMA_DEFAULT_PROJECT usage: err=%v", err)
	}

	// 8. Explicit --config project beats `kodema use` and KODEMA_DEFAULT_PROJECT even when KODEMA_PROJECT="".
	explicitCfgPath := filepath.Join(t.TempDir(), "explicit-config.json")
	explicitCfgBody, _ := json.Marshal(map[string]string{
		"server_url":      server.URL,
		"credential_file": credFile,
		"project":         "from-explicit-config",
	})
	if err := os.WriteFile(explicitCfgPath, explicitCfgBody, 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, errOut = runCmd(t, "use", "pomodoro")
	if code != 0 || strings.Contains(out, "env_override") {
		t.Fatalf("use pomodoro exit=%d out=%q err=%q", code, out, errOut)
	}
	if code, _, errOut := runCmd(t, "--config", explicitCfgPath, "repo", "list"); code != 0 {
		t.Fatalf("repo list with explicit --config and empty KODEMA_PROJECT exit=%d stderr=%q", code, errOut)
	}

	// 9. Explicit KODEMA_PROJECT still overrides `kodema use` and emits env_override.
	t.Setenv("KODEMA_PROJECT", "explicit-override")
	code, out, errOut = runCmd(t, "use")
	if code != 0 || !strings.Contains(out, "env_override\texplicit-override (KODEMA_PROJECT)") {
		t.Fatalf("use with explicit KODEMA_PROJECT exit=%d out=%q err=%q", code, out, errOut)
	}
	if code, _, errOut := runCmd(t, "repo", "list"); code != 0 {
		t.Fatalf("repo list with explicit KODEMA_PROJECT exit=%d stderr=%q", code, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"GET /api/v1/projects/project-local/repositories",
		"GET /api/v1/memberships",
		"POST /api/v1/projects",
		"POST /api/v1/projects/pomodoro/repositories",
		"POST /api/v1/projects/pomodoro/repositories",
		"GET /api/v1/projects/project-local/repositories",
		"GET /api/v1/projects/proj-staging/repositories",
		"GET /api/v1/projects/from-explicit-config/repositories",
		"GET /api/v1/projects/explicit-override/repositories",
	}
	if len(requests) != len(want) {
		t.Fatalf("requests = %v; want %v", requests, want)
	}
	for i := range want {
		if requests[i] != want[i] {
			t.Fatalf("requests[%d] = %q; want %q", i, requests[i], want[i])
		}
	}
}
