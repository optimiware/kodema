package clientcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/apps/up"
)

func TestAgentLifecycleWiringEndToEnd(t *testing.T) {
	isolateUserConfig(t)
	stateRoot := t.TempDir()
	t.Setenv("XDG_STATE_HOME", stateRoot)
	t.Setenv("KODEMA_PROJECT", "")
	t.Setenv("KODEMA_DEFAULT_PROJECT", "")
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_URL", "")

	credFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(credFile, []byte("kodex.engineer-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		srvMu      sync.Mutex
		services   = make(map[string]api.ServiceSummaryView)
		issuedTok  string
		tokenCount int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if len(rawBody) > 0 {
			_ = json.Unmarshal(rawBody, &decoded)
		}
		w.Header().Set("Content-Type", "application/json")

		srvMu.Lock()
		defer srvMu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/whoami":
			body, _ := json.Marshal(api.PrincipalWhoamiResult{
				PrincipalID: "oidc-eng-1",
				Kind:        "human",
				TenantID:    "tenant-local",
				Roles:       []string{},
				Memberships: []api.PrincipalMembershipView{{ProjectID: "pomodoro", Roles: []string{"engineer"}}},
			})
			env, _ := json.Marshal(api.Result{Operation: "principal.whoami", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/projects/pomodoro/services":
			var list []api.ServiceSummaryView
			for _, svc := range services {
				list = append(list, svc)
			}
			body, _ := json.Marshal(api.ServiceListResult{Services: list})
			env, _ := json.Marshal(api.Result{Operation: "service.list", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects/pomodoro/services":
			input, _ := decoded["input"].(map[string]any)
			svcID, _ := input["service_id"].(string)
			services[svcID] = api.ServiceSummaryView{
				ServiceID: svcID,
				State:     "enabled",
				Roles:     []string{},
				Version:   1,
			}
			body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: svcID, Version: 1})
			env, _ := json.Marshal(api.Result{Operation: "service.create", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/credentials"):
			tokenCount++
			tok := fmt.Sprintf("kodsvc.opencode-pomodoro.tok-%d", tokenCount)
			issuedTok = tok
			body, _ := json.Marshal(api.ServiceCredentialIssueResult{
				State:   "current",
				Version: 2,
				Token:   &tok,
			})
			env, _ := json.Marshal(api.Result{Operation: "service.credential.issue", Body: body})
			_, _ = w.Write(env)

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer server.Close()

	var (
		procMu   sync.Mutex
		nextPID  = 52000
		nextPort = 45000
		alive    = make(map[int]bool)
		started  []cli.AgentProcessSpec
	)
	fakeAgentRT := &cli.AgentRuntime{
		LookPath: func(file string) (string, error) {
			return "/usr/local/bin/" + filepath.Base(file), nil
		},
		AllocLoopbackPort: func() (int, error) {
			procMu.Lock()
			defer procMu.Unlock()
			nextPort++
			return nextPort, nil
		},
		StartProcess: func(_ context.Context, spec cli.AgentProcessSpec) (int, error) {
			procMu.Lock()
			defer procMu.Unlock()
			nextPID++
			pid := nextPID
			alive[pid] = true
			started = append(started, spec)
			// Write a real 0600 log file on disk so `kodema agent logs` reads real files.
			if err := os.MkdirAll(filepath.Dir(spec.LogPath), 0o700); err != nil {
				return 0, err
			}
			if err := os.WriteFile(spec.LogPath, []byte(spec.Name+" ready\n"), 0o600); err != nil {
				return 0, err
			}
			return pid, nil
		},
		ProcessAlive: func(pid int, _ string) bool {
			procMu.Lock()
			defer procMu.Unlock()
			return alive[pid]
		},
		StopProcess: func(_ context.Context, pid int, _ string) error {
			procMu.Lock()
			defer procMu.Unlock()
			alive[pid] = false
			return nil
		},
		CheckOpenCodeReady: func(context.Context, string, string) error { return nil },
		CheckProxyReady:    func(context.Context, string) error { return nil },
		ReadyAttempts:      3,
		ReadyInterval:      time.Millisecond,
	}

	runCmd := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		deps.agent = fakeAgentRT
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// 1. Set active project via `kodema use pomodoro` (offline).
	if code, _, errOut := runCmd(t, "use", "pomodoro"); code != 0 {
		t.Fatalf("use pomodoro exit=%d err=%q", code, errOut)
	}

	// 2. `kodema agent up --model openai/gpt-5 --output json` uses `kodema use` project!
	code, out, errOut := runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"agent", "up", "--model", "openai/gpt-5", "--output", "json",
	)
	if code != 0 {
		t.Fatalf("agent up exit=%d err=%q", code, errOut)
	}
	var upOut map[string]any
	if err := json.Unmarshal([]byte(out), &upOut); err != nil {
		t.Fatalf("decode up json %q: %v", out, err)
	}
	if upOut["service"] != "opencode-pomodoro" || upOut["project"] != "pomodoro" || upOut["repo"] != "pomodoro" {
		t.Fatalf("up json = %v", upOut)
	}

	// Verify real OS permissions on disk (0700 dirs, 0600 files) and zero secrets in state.json/opencode.json!
	agentDir := filepath.Join(stateRoot, "kodema", "agents", "opencode-pomodoro")
	for _, dir := range []string{
		agentDir,
		filepath.Join(agentDir, "service-state"),
		filepath.Join(agentDir, "xdg-config"),
		filepath.Join(agentDir, "xdg-config", "opencode"),
		filepath.Join(agentDir, "xdg-data"),
		filepath.Join(agentDir, "xdg-state"),
		filepath.Join(agentDir, "xdg-cache"),
		filepath.Join(agentDir, "logs"),
	} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat dir %s: %v", dir, err)
		}
		if info.Mode().Perm() != 0o700 {
			t.Fatalf("dir %s mode = %04o; want 0700", dir, info.Mode().Perm())
		}
	}
	for _, f := range []string{
		filepath.Join(agentDir, "service.token"),
		filepath.Join(agentDir, "opencode.password"),
		filepath.Join(agentDir, "xdg-config", "opencode", "opencode.json"),
		filepath.Join(agentDir, "state.json"),
	} {
		info, err := os.Stat(f)
		if err != nil {
			t.Fatalf("stat file %s: %v", f, err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("file %s mode = %04o; want 0600", f, info.Mode().Perm())
		}
	}

	pwBytes, _ := os.ReadFile(filepath.Join(agentDir, "opencode.password"))
	stateBytes, _ := os.ReadFile(filepath.Join(agentDir, "state.json"))
	ocCfgBytes, _ := os.ReadFile(filepath.Join(agentDir, "xdg-config", "opencode", "opencode.json"))
	pw := strings.TrimSpace(string(pwBytes))
	for _, secret := range []string{issuedTok, pw} {
		if strings.Contains(string(stateBytes), secret) {
			t.Fatal("secret leaked into state.json")
		}
		if strings.Contains(string(ocCfgBytes), secret) {
			t.Fatal("secret leaked into opencode.json")
		}
		if strings.Contains(out, secret) {
			t.Fatal("secret leaked into agent up stdout")
		}
	}

	// 3. Offline `kodema agent status` (NO --server, NO --credential-file!).
	code, out, errOut = runCmd(t, "agent", "status", "--output", "json")
	if code != 0 {
		t.Fatalf("offline status exit=%d err=%q", code, errOut)
	}
	if !strings.Contains(out, `"status":"running"`) || !strings.Contains(out, `"service":"opencode-pomodoro"`) {
		t.Fatalf("offline status json = %q", out)
	}

	// 4. Offline `kodema agent logs` reads real disk logs without server!
	code, out, errOut = runCmd(t, "agent", "logs")
	if code != 0 {
		t.Fatalf("offline logs exit=%d err=%q", code, errOut)
	}
	if !strings.Contains(out, "opencode ready") || !strings.Contains(out, "service ready") {
		t.Fatalf("offline logs = %q", out)
	}

	// 5. Offline `kodema agent down` stops both processes without server!
	code, out, errOut = runCmd(t, "agent", "down", "--output", "json")
	if code != 0 {
		t.Fatalf("offline down exit=%d err=%q", code, errOut)
	}
	if !strings.Contains(out, `"status":"stopped"`) {
		t.Fatalf("offline down json = %q", out)
	}

	// 6. Offline `kodema agent status` now shows stopped.
	code, out, errOut = runCmd(t, "agent", "status", "--output", "json")
	if code != 0 {
		t.Fatalf("offline status after down exit=%d err=%q", code, errOut)
	}
	if !strings.Contains(out, `"status":"stopped"`) {
		t.Fatalf("status after down = %q", out)
	}
}

func TestOfflineAgentProjectDiscoveryAndConfigPrecedence(t *testing.T) {
	isolateUserConfig(t)
	homeDir := t.TempDir()
	stateRoot := t.TempDir()
	t.Setenv("HOME", homeDir)
	t.Setenv("XDG_STATE_HOME", stateRoot)
	t.Setenv("KODEMA_PROJECT", "")
	t.Setenv("KODEMA_DEFAULT_PROJECT", "")
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_URL", "")
	t.Setenv("KODEMA_CONFIG", "")

	writeAgentFixture := func(t *testing.T, projectID, logLine string) {
		t.Helper()
		serviceID := "opencode-" + projectID
		agentDir := filepath.Join(stateRoot, "kodema", "agents", serviceID)
		logsDir := filepath.Join(agentDir, "logs")
		if err := os.MkdirAll(logsDir, 0o700); err != nil {
			t.Fatal(err)
		}
		ocLog := filepath.Join(logsDir, "opencode.log")
		svcLog := filepath.Join(logsDir, "service.log")
		if err := os.WriteFile(ocLog, []byte(logLine+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(svcLog, []byte("svc-"+logLine+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		stateJSON, _ := json.Marshal(map[string]any{
			"version":       1,
			"name":          serviceID,
			"kind":          "opencode",
			"tenant_id":     "tenant-local",
			"project_id":    projectID,
			"repo":          projectID,
			"server_url":    "https://127.0.0.1:8443",
			"git_url":       "https://127.0.0.1:8443/git",
			"state_dir":     agentDir,
			"opencode_url":  "http://127.0.0.1:14096",
			"opencode_port": 14096,
			"proxy_addr":    "127.0.0.1:18080",
			"proxy_port":    18080,
			"opencode_pid":  0,
			"service_pid":   0,
			"opencode_log":  ocLog,
			"service_log":   svcLog,
		})
		if err := os.WriteFile(filepath.Join(agentDir, "state.json"), stateJSON, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	writeAgentFixture(t, "up-proj", "from-up-instance")
	writeAgentFixture(t, "env-default-proj", "from-env-sh-default")
	writeAgentFixture(t, "use-proj", "from-use-context")
	writeAgentFixture(t, "cfg-proj", "from-explicit-config")

	// Seed a live default `kodema up` instance descriptor under homeDir.
	upStateDir, err := up.DefaultStateDir(homeDir, up.DefaultInstanceName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(upStateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stackJSON, _ := json.Marshal(up.StackDescriptor{
		Instance:   up.DefaultInstanceName,
		StateDir:   upStateDir,
		PublicURL:  "https://127.0.0.1:8443",
		TenantID:   up.DefaultTenantID,
		ProjectID:  "up-proj",
		GatewayPID: os.Getpid(),
	})
	if err := os.WriteFile(filepath.Join(upStateDir, "stack.json"), stackJSON, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(upStateDir, "gateway.pid"), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	runOffline := func(args ...string) (int, string, string) {
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.homeDir = func() (string, error) { return homeDir, nil }
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// 1. Zero flags, no `kodema use`, no config: offline `agent status/logs/down` discovers `up-proj`!
	for _, cmd := range [][]string{
		{"agent", "status", "--output", "json"},
		{"agent", "logs"},
		{"agent", "down", "--output", "json"},
	} {
		code, out, errOut := runOffline(cmd...)
		if code != 0 {
			t.Fatalf("%v exit=%d err=%q", cmd, code, errOut)
		}
		if cmd[1] == "logs" {
			if !strings.Contains(out, "from-up-instance") {
				t.Fatalf("offline logs via DiscoverDefaultInstance = %q; want from-up-instance", out)
			}
		} else if !strings.Contains(out, `"service":"opencode-up-proj"`) || strings.Contains(out, `"agents":`) {
			t.Fatalf("%v output = %q; want single-agent status for opencode-up-proj", cmd, out)
		}
	}

	// 1b. KODEMA_DEFAULT_PROJECT (from env.sh) beats default `kodema up` discovery when no `kodema use` is set.
	t.Setenv("KODEMA_DEFAULT_PROJECT", "env-default-proj")
	code, out, errOut := runOffline("agent", "logs")
	if code != 0 || !strings.Contains(out, "from-env-sh-default") {
		t.Fatalf("offline logs with KODEMA_DEFAULT_PROJECT exit=%d out=%q err=%q; want from-env-sh-default", code, out, errOut)
	}

	// 2. Setting `kodema use use-proj` overrides both KODEMA_DEFAULT_PROJECT and default `kodema up` instance discovery.
	if code, _, errOut := runOffline("use", "use-proj"); code != 0 {
		t.Fatalf("use use-proj exit=%d err=%q", code, errOut)
	}
	code, out, errOut = runOffline("agent", "logs")
	if code != 0 || !strings.Contains(out, "from-use-context") {
		t.Fatalf("offline logs with kodema use exit=%d out=%q err=%q", code, out, errOut)
	}

	// 3. Explicit `KODEMA_CONFIG` supplying `"project": "cfg-proj"` overrides `kodema use`!
	cfgPath := filepath.Join(t.TempDir(), "kodema.json")
	if err := os.WriteFile(cfgPath, []byte(`{"server_url":"https://127.0.0.1:8443","project":"cfg-proj"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KODEMA_CONFIG", cfgPath)
	code, out, errOut = runOffline("agent", "logs")
	if code != 0 || !strings.Contains(out, "from-explicit-config") {
		t.Fatalf("offline logs with KODEMA_CONFIG exit=%d out=%q err=%q; want from-explicit-config", code, out, errOut)
	}
}

func TestAgentMultiHarnessWiringEndToEnd(t *testing.T) {
	isolateUserConfig(t)
	stateRoot := t.TempDir()
	t.Setenv("XDG_STATE_HOME", stateRoot)
	t.Setenv("KODEMA_PROJECT", "")
	t.Setenv("KODEMA_DEFAULT_PROJECT", "")
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_URL", "")

	credFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(credFile, []byte("kodex.engineer-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var (
		srvMu      sync.Mutex
		services   = make(map[string]api.ServiceSummaryView)
		issuedToks = make(map[string]string)
		tokenCount int
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		if len(rawBody) > 0 {
			_ = json.Unmarshal(rawBody, &decoded)
		}
		w.Header().Set("Content-Type", "application/json")

		srvMu.Lock()
		defer srvMu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/whoami":
			body, _ := json.Marshal(api.PrincipalWhoamiResult{
				PrincipalID: "oidc-eng-1",
				Kind:        "human",
				TenantID:    "tenant-local",
				Roles:       []string{},
				Memberships: []api.PrincipalMembershipView{{ProjectID: "shop", Roles: []string{"engineer"}}},
			})
			env, _ := json.Marshal(api.Result{Operation: "principal.whoami", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/projects/shop/services":
			var list []api.ServiceSummaryView
			for _, svc := range services {
				list = append(list, svc)
			}
			body, _ := json.Marshal(api.ServiceListResult{Services: list})
			env, _ := json.Marshal(api.Result{Operation: "service.list", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects/shop/services":
			input, _ := decoded["input"].(map[string]any)
			svcID, _ := input["service_id"].(string)
			services[svcID] = api.ServiceSummaryView{
				ServiceID: svcID,
				State:     "enabled",
				Roles:     []string{},
				Version:   1,
			}
			body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: svcID, Version: 1})
			env, _ := json.Marshal(api.Result{Operation: "service.create", Body: body})
			_, _ = w.Write(env)

		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/credentials"):
			tokenCount++
			parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
			svcID := parts[len(parts)-2]
			tok := fmt.Sprintf("kodsvc.%s.tok-%d", svcID, tokenCount)
			issuedToks[svcID] = tok
			body, _ := json.Marshal(api.ServiceCredentialIssueResult{
				State:   "current",
				Version: 2,
				Token:   &tok,
			})
			env, _ := json.Marshal(api.Result{Operation: "service.credential.issue", Body: body})
			_, _ = w.Write(env)

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer server.Close()

	var (
		procMu     sync.Mutex
		nextPID    = 62000
		portAllocs = 0
		alive      = make(map[int]bool)
		started    []cli.AgentProcessSpec
		stopped    []int
	)
	fakeAgentRT := &cli.AgentRuntime{
		LookPath: func(file string) (string, error) {
			return "/usr/local/bin/" + filepath.Base(file), nil
		},
		AllocLoopbackPort: func() (int, error) {
			procMu.Lock()
			defer procMu.Unlock()
			portAllocs++
			return 46000 + portAllocs, nil
		},
		StartProcess: func(_ context.Context, spec cli.AgentProcessSpec) (int, error) {
			procMu.Lock()
			defer procMu.Unlock()
			nextPID++
			pid := nextPID
			alive[pid] = true
			started = append(started, spec)
			if err := os.MkdirAll(filepath.Dir(spec.LogPath), 0o700); err != nil {
				return 0, err
			}
			if err := os.WriteFile(spec.LogPath, []byte(spec.Name+" cli harness ready\n"), 0o600); err != nil {
				return 0, err
			}
			return pid, nil
		},
		ProcessAlive: func(pid int, _ string) bool {
			procMu.Lock()
			defer procMu.Unlock()
			return alive[pid]
		},
		StopProcess: func(_ context.Context, pid int, _ string) error {
			procMu.Lock()
			defer procMu.Unlock()
			stopped = append(stopped, pid)
			alive[pid] = false
			return nil
		},
		ReadyAttempts: 3,
		ReadyInterval: time.Millisecond,
		StartupChecks: 2,
	}

	runCmd := func(t *testing.T, args ...string) (int, string, string) {
		t.Helper()
		var out, errOut bytes.Buffer
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		deps.agent = fakeAgentRT
		code := run(context.Background(), args, &out, &errOut, deps)
		return code, out.String(), errOut.String()
	}

	// Set active project via `kodema use shop`.
	if code, _, errOut := runCmd(t, "use", "shop"); code != 0 {
		t.Fatalf("use shop exit=%d err=%q", code, errOut)
	}

	// Start a `pi` harness with `--harness-arg --output --harness-arg json` to also
	// verify hoistGlobalFlags does NOT mis-hoist `--output` belonging to `--harness-arg`.
	code, out, errOut := runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"agent", "up",
		"--kind", "pi",
		"--provider", "anthropic",
		"--model", "claude-sonnet-4-6",
		"--harness-arg", "--output",
		"--harness-arg", "json",
		"--max-concurrency", "3",
		"--output", "json",
	)
	if code != 0 {
		t.Fatalf("agent up --kind pi exit=%d err=%q", code, errOut)
	}

	var upOut map[string]any
	if err := json.Unmarshal([]byte(out), &upOut); err != nil {
		t.Fatalf("decode up json %q: %v", out, err)
	}
	if upOut["service"] != "pi-shop" || upOut["kind"] != "pi" || upOut["status"] != "running" {
		t.Fatalf("unexpected upOut: %v", upOut)
	}
	if portAllocs != 0 {
		t.Fatalf("CLI harness should allocate 0 loopback ports, got %d", portAllocs)
	}
	if len(started) != 1 || started[0].Name != "service" {
		t.Fatalf("expected 1 started process (service), got %+v", started)
	}
	svcArgStr := strings.Join(started[0].Args, " ")
	for _, want := range []string{
		"--kind pi",
		"--service pi-shop",
		"--provider anthropic",
		"--model claude-sonnet-4-6",
		"--harness-arg --output",
		"--harness-arg json",
		"--max-concurrency 3",
	} {
		if !strings.Contains(svcArgStr, want) {
			t.Fatalf("service args %q missing %q", svcArgStr, want)
		}
	}

	// Verify real OS permissions (0700 dirs, 0600 files) and NO OpenCode files on disk.
	agentDir := filepath.Join(stateRoot, "kodema", "agents", "pi-shop")
	for _, dir := range []string{agentDir, filepath.Join(agentDir, "service-state"), filepath.Join(agentDir, "logs")} {
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("stat %s: %v", dir, err)
		}
		if info.Mode().Perm() != 0o700 {
			t.Fatalf("dir %s mode = %04o; want 0700", dir, info.Mode().Perm())
		}
	}
	for _, forbidden := range []string{
		filepath.Join(agentDir, "opencode.password"),
		filepath.Join(agentDir, "xdg-config"),
	} {
		if _, err := os.Stat(forbidden); !os.IsNotExist(err) {
			t.Fatalf("unexpected OpenCode path %s exists for pi agent", forbidden)
		}
	}
	for _, f := range []string{filepath.Join(agentDir, "service.token"), filepath.Join(agentDir, "state.json")} {
		info, err := os.Stat(f)
		if err != nil {
			t.Fatalf("stat %s: %v", f, err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("file %s mode = %04o; want 0600", f, info.Mode().Perm())
		}
	}
	stateBytes, _ := os.ReadFile(filepath.Join(agentDir, "state.json"))
	if strings.Contains(string(stateBytes), issuedToks["pi-shop"]) || strings.Contains(out, issuedToks["pi-shop"]) {
		t.Fatal("secret token leaked into state.json or stdout")
	}

	// Offline status, logs (default service.log + --opencode rejected), down, and post-down status.
	code, out, errOut = runCmd(t, "agent", "status", "--output", "json")
	if code != 0 || !strings.Contains(out, `"status":"running"`) || !strings.Contains(out, `"kind":"pi"`) {
		t.Fatalf("offline status exit=%d out=%q err=%q", code, out, errOut)
	}

	code, out, errOut = runCmd(t, "agent", "logs")
	if code != 0 || !strings.Contains(out, "service cli harness ready") {
		t.Fatalf("offline logs exit=%d out=%q err=%q", code, out, errOut)
	}

	code, _, errOut = runCmd(t, "agent", "logs", "--opencode")
	if code == 0 || !strings.Contains(errOut, "does not run opencode serve") {
		t.Fatalf("logs --opencode on pi exit=%d err=%q; want clean error", code, errOut)
	}

	code, out, errOut = runCmd(t, "agent", "down", "--output", "json")
	if code != 0 || !strings.Contains(out, `"status":"stopped"`) || !strings.Contains(out, `"service_stopped":true`) {
		t.Fatalf("offline down exit=%d out=%q err=%q", code, out, errOut)
	}
	if len(stopped) != 1 || stopped[0] != 62001 {
		t.Fatalf("stopped PIDs = %v; want [62001]", stopped)
	}

	code, out, errOut = runCmd(t, "agent", "status", "--output", "json")
	if code != 0 || !strings.Contains(out, `"status":"stopped"`) {
		t.Fatalf("post-down status exit=%d out=%q err=%q", code, out, errOut)
	}
}
