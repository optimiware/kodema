package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/fault"
)

type fakeAgentProc struct {
	spec  cli.AgentProcessSpec
	pid   int
	alive bool
}

type fakeAgentRuntime struct {
	mu             sync.Mutex
	fs             *fakeFS
	nextPID        int
	nextPort       int
	procs          map[int]*fakeAgentProc
	started        []cli.AgentProcessSpec
	stopped        []int
	ensuredDirs    []string
	lookPathErr    error
	startErrOnName map[string]error
	ocReadyErr     error
	ocReadyCalls   int
	ocReadyAfter   int
	proxyReadyErr  error
	proxyAfter     int
	proxyCalls     int
	stopErr        map[int]error
	onStart        func(spec cli.AgentProcessSpec, pid int, proc *fakeAgentProc)
}

func newFakeAgentRuntime(filesystem *fakeFS) *fakeAgentRuntime {
	return &fakeAgentRuntime{
		fs:             filesystem,
		nextPID:        41000,
		nextPort:       44000,
		procs:          make(map[int]*fakeAgentProc),
		startErrOnName: make(map[string]error),
		stopErr:        make(map[int]error),
	}
}

func (f *fakeAgentRuntime) runtime() *cli.AgentRuntime {
	return &cli.AgentRuntime{
		LookPath: func(file string) (string, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.lookPathErr != nil {
				return "", f.lookPathErr
			}
			return "/usr/local/bin/" + filepath.Base(file), nil
		},
		AllocLoopbackPort: func() (int, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.nextPort++
			return f.nextPort, nil
		},
		EnsureDir: func(dir string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.ensuredDirs = append(f.ensuredDirs, dir)
			if f.fs != nil {
				f.fs.mu.Lock()
				f.fs.dirs[dir] = 0o700
				parent := filepath.Dir(dir)
				base := filepath.Base(dir)
				existing := f.fs.entries[parent]
				found := false
				for _, e := range existing {
					if e.Name == base {
						found = true
						break
					}
				}
				if !found {
					f.fs.entries[parent] = append(existing, cli.DirEntry{Name: base, IsDir: true})
				}
				f.fs.mu.Unlock()
			}
			return nil
		},
		StartProcess: func(_ context.Context, spec cli.AgentProcessSpec) (int, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if err := f.startErrOnName[spec.Name]; err != nil {
				return 0, err
			}
			f.nextPID++
			pid := f.nextPID
			proc := &fakeAgentProc{spec: spec, pid: pid, alive: true}
			f.procs[pid] = proc
			f.started = append(f.started, spec)
			if f.onStart != nil {
				f.onStart(spec, pid, proc)
			}
			return pid, nil
		},
		ProcessAlive: func(pid int, expectedMarker string) bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			proc, ok := f.procs[pid]
			if !ok || !proc.alive {
				return false
			}
			if expectedMarker != "" {
				cmdline := proc.spec.Binary + " " + strings.Join(proc.spec.Args, " ")
				if !strings.Contains(cmdline, expectedMarker) {
					return false
				}
			}
			return true
		},
		StopProcess: func(_ context.Context, pid int, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			if err := f.stopErr[pid]; err != nil {
				return err
			}
			f.stopped = append(f.stopped, pid)
			if proc, ok := f.procs[pid]; ok {
				proc.alive = false
			}
			return nil
		},
		CheckOpenCodeReady: func(_ context.Context, _ string, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.ocReadyCalls++
			if f.ocReadyErr != nil {
				return f.ocReadyErr
			}
			if f.ocReadyAfter > 0 && f.ocReadyCalls < f.ocReadyAfter {
				return errors.New("starting")
			}
			return nil
		},
		CheckProxyReady: func(_ context.Context, _ string) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.proxyCalls++
			if f.proxyReadyErr != nil {
				return f.proxyReadyErr
			}
			if f.proxyAfter > 0 && f.proxyCalls < f.proxyAfter {
				return errors.New("starting")
			}
			return nil
		},
		ReadyAttempts: 5,
		ReadyInterval: time.Millisecond,
	}
}

type agentServiceServer struct {
	mu           sync.Mutex
	tenantID     string
	services     map[string]map[string]api.ServiceSummaryView // project -> serviceID -> summary
	hasCred      map[string]bool                              // serviceID -> current cred present
	tokenSeq     int
	issuedToken  string
	calls        []string
	createReqs   []api.ServiceCreateRequest
	issueReqs    []api.ServiceCredentialIssueRequest
	rotateReqs   []api.ServiceCredentialRotateRequest
	foreignIDs   map[string]bool // serviceIDs owned by another project (triggers version_conflict on create)
	forbidRotate bool            // simulates RoleEngineer (service.credential.rotate is RoleAdmin-only)
}

func newAgentServiceServer(tenantID string) *agentServiceServer {
	return &agentServiceServer{
		tenantID:   tenantID,
		services:   make(map[string]map[string]api.ServiceSummaryView),
		hasCred:    make(map[string]bool),
		foreignIDs: make(map[string]bool),
	}
}

func (s *agentServiceServer) transport() *scriptedTransport {
	return &scriptedTransport{
		respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.calls = append(s.calls, inv.Operation)
			switch inv.Operation {
			case "principal.whoami":
				body, _ := json.Marshal(api.PrincipalWhoamiResult{
					PrincipalID: "oidc-engineer-1",
					Kind:        "human",
					TenantID:    s.tenantID,
					Roles:       []string{},
					Memberships: []api.PrincipalMembershipView{
						{ProjectID: "pomodoro", Roles: []string{"engineer"}},
					},
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil

			case "service.list":
				var req api.ServiceListRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					return api.Result{}, err
				}
				var list []api.ServiceSummaryView
				for _, svc := range s.services[req.ProjectID] {
					list = append(list, svc)
				}
				body, _ := json.Marshal(api.ServiceListResult{Services: list})
				return api.Result{Operation: inv.Operation, Body: body}, nil

			case "service.create":
				var req api.ServiceCreateRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					return api.Result{}, err
				}
				s.createReqs = append(s.createReqs, req)
				if s.foreignIDs[req.ServiceID] {
					return api.Result{}, fault.New(fault.VersionConflict, "service already exists")
				}
				if s.services[req.ProjectID] == nil {
					s.services[req.ProjectID] = make(map[string]api.ServiceSummaryView)
				}
				if _, exists := s.services[req.ProjectID][req.ServiceID]; exists {
					return api.Result{}, fault.New(fault.VersionConflict, "service already exists")
				}
				s.services[req.ProjectID][req.ServiceID] = api.ServiceSummaryView{
					ServiceID: req.ServiceID,
					State:     "enabled",
					Roles:     req.Roles,
					Version:   1,
				}
				body, _ := json.Marshal(api.ServiceCreateResult{ServiceID: req.ServiceID, Version: 1})
				return api.Result{Operation: inv.Operation, Body: body}, nil

			case "service.credential.issue":
				var req api.ServiceCredentialIssueRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					return api.Result{}, err
				}
				s.issueReqs = append(s.issueReqs, req)
				if s.hasCred[req.ServiceID] {
					return api.Result{}, fault.New(fault.InvalidInput, "service already has a current credential; rotate instead")
				}
				s.hasCred[req.ServiceID] = true
				s.tokenSeq++
				tok := fmt.Sprintf("kodsvc.%s.secret-token-%d", req.ServiceID, s.tokenSeq)
				s.issuedToken = tok
				body, _ := json.Marshal(api.ServiceCredentialIssueResult{
					State:   "current",
					Version: 2,
					Token:   &tok,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil

			case "service.credential.rotate":
				var req api.ServiceCredentialRotateRequest
				if err := json.Unmarshal(inv.Request.Input, &req); err != nil {
					return api.Result{}, err
				}
				s.rotateReqs = append(s.rotateReqs, req)
				if s.forbidRotate {
					return api.Result{}, fault.New(fault.Forbidden, "service.credential.rotate requires admin role")
				}
				s.hasCred[req.ServiceID] = true
				s.tokenSeq++
				tok := fmt.Sprintf("kodsvc.%s.rotated-token-%d", req.ServiceID, s.tokenSeq)
				s.issuedToken = tok
				body, _ := json.Marshal(api.ServiceCredentialRotateResult{
					State:   "current",
					Version: 3,
					Token:   &tok,
				})
				return api.Result{Operation: inv.Operation, Body: body}, nil

			default:
				return api.Result{}, fmt.Errorf("unexpected operation %q", inv.Operation)
			}
		},
	}
}

func envLookup(env []string, key string) (string, bool) {
	prefix := key + "="
	for _, entry := range env {
		if val, ok := strings.CutPrefix(entry, prefix); ok {
			return val, true
		}
	}
	return "", false
}

func TestAgentLifecycleUpStatusLogsDown(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")

	baseEnv := map[string]string{
		"XDG_CONFIG_HOME": "/tmp/agent-test-xdg-cfg",
		"XDG_STATE_HOME":  "/tmp/agent-test-xdg-state",
		"HOME":            "/tmp/never-touched-home",
	}
	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(baseEnv),
		Environ: func() []string {
			return []string{
				"PATH=/usr/bin:/bin",
				"OPENAI_API_KEY=ambient-personal-openai-key",
				"ANTHROPIC_API_KEY=ambient-personal-anthropic-key",
				"OPENCODE_API_KEY=ambient-personal-opencode-key",
				"OPENCODE_CONFIG_CONTENT={\"ambient\":true}",
				"XDG_CONFIG_HOME=/home/user/.config",
				"XDG_DATA_HOME=/home/user/.local/share",
			}
		},
		Agent: rt.runtime(),
	}

	// Select active project via Track 3 `kodema use pomodoro`.
	ports, out, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	if code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"use", "pomodoro"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("use pomodoro exit=%d stderr=%q", code, errOut.String())
	}

	cfg := testConfig()
	cfg.ServerURL = "https://kodema.example:8443"
	cfg.CAFile = "/etc/kodema/ca.crt"
	cfg.Project = "" // ensure `kodema use` supplies the project!

	// 1. `kodema agent up --model openai/gpt-5#high --output json`
	out.Reset()
	errOut.Reset()
	code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--model", "openai/gpt-5#high", "--output", "json"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent up exit=%d stderr=%q", code, errOut.String())
	}

	var upView map[string]any
	if err := json.Unmarshal(out.Bytes(), &upView); err != nil {
		t.Fatalf("decode agent up json %q: %v", out.String(), err)
	}
	if upView["service"] != "opencode-pomodoro" {
		t.Fatalf("service = %v; want opencode-pomodoro", upView["service"])
	}
	if upView["project"] != "pomodoro" || upView["repo"] != "pomodoro" {
		t.Fatalf("project/repo = %v/%v; want pomodoro/pomodoro", upView["project"], upView["repo"])
	}
	if upView["model"] != "openai/gpt-5#high" {
		t.Fatalf("model = %v; want openai/gpt-5#high", upView["model"])
	}
	if upView["status"] != "running" || upView["service_created"] != true {
		t.Fatalf("status/service_created = %v/%v; want running/true", upView["status"], upView["service_created"])
	}

	// Verify service created with minimal roles: [] (NEVER admin or engineer).
	if len(srv.createReqs) != 1 {
		t.Fatalf("service.create calls = %d; want 1", len(srv.createReqs))
	}
	if srv.createReqs[0].ProjectID != "pomodoro" || srv.createReqs[0].ServiceID != "opencode-pomodoro" {
		t.Fatalf("service.create req = %+v", srv.createReqs[0])
	}
	if len(srv.createReqs[0].Roles) != 0 {
		t.Fatalf("service.create roles = %v; want empty [] (minimal privilege)", srv.createReqs[0].Roles)
	}

	// Verify credential file, password file, opencode.json, state.json permissions & contents.
	agentDir := filepath.Join("/tmp/agent-test-xdg-state", "kodema", "agents", "opencode-pomodoro")
	tokenPath := filepath.Join(agentDir, "service.token")
	pwPath := filepath.Join(agentDir, "opencode.password")
	ocCfgPath := filepath.Join(agentDir, "xdg-config", "opencode", "opencode.json")
	statePath := filepath.Join(agentDir, "state.json")

	for _, secretFile := range []string{tokenPath, pwPath, ocCfgPath, statePath} {
		if fsys.modes[secretFile] != 0o600 {
			t.Fatalf("file %s mode = %o; want 0600", secretFile, fsys.modes[secretFile])
		}
	}
	for _, wantDir := range []string{
		agentDir,
		filepath.Join(agentDir, "service-state"),
		filepath.Join(agentDir, "xdg-config"),
		filepath.Join(agentDir, "xdg-config", "opencode"),
		filepath.Join(agentDir, "xdg-data"),
		filepath.Join(agentDir, "xdg-state"),
		filepath.Join(agentDir, "xdg-cache"),
		filepath.Join(agentDir, "logs"),
	} {
		if !slices.Contains(rt.ensuredDirs, wantDir) {
			t.Fatalf("expected private 0700 dir %q to be ensured; got %v", wantDir, rt.ensuredDirs)
		}
	}

	serviceToken := strings.TrimSpace(string(fsys.files[tokenPath]))
	opencodePassword := strings.TrimSpace(string(fsys.files[pwPath]))
	if serviceToken != srv.issuedToken || !strings.HasPrefix(serviceToken, "kodsvc.") {
		t.Fatalf("service.token = %q; want %q", serviceToken, srv.issuedToken)
	}
	if len(opencodePassword) != 64 {
		t.Fatalf("opencode.password len = %d; want 64 hex chars", len(opencodePassword))
	}

	// Verify both spawned processes: loopback-only binding, isolated XDG env, ZERO secrets in argv!
	if len(rt.started) != 2 {
		t.Fatalf("started processes = %d; want 2", len(rt.started))
	}
	ocSpec := rt.started[0]
	svcSpec := rt.started[1]
	if ocSpec.Name != "opencode" || svcSpec.Name != "service" {
		t.Fatalf("process order = [%s, %s]; want [opencode, service]", ocSpec.Name, svcSpec.Name)
	}
	ocArgStr := strings.Join(ocSpec.Args, " ")
	if !strings.Contains(ocArgStr, "--hostname 127.0.0.1") || strings.Contains(ocArgStr, "0.0.0.0") {
		t.Fatalf("opencode serve args must bind 127.0.0.1 only: %v", ocSpec.Args)
	}
	proxyKey, ok := envLookup(ocSpec.Env, "KODEMA_OPENCODE_LLM_PROXY_API_KEY")
	if !ok || !strings.HasPrefix(proxyKey, "ocproxy.") {
		t.Fatalf("opencode serve missing KODEMA_OPENCODE_LLM_PROXY_API_KEY env")
	}
	svcProxyKey, ok := envLookup(svcSpec.Env, "KODEMA_OPENCODE_LLM_PROXY_API_KEY")
	if !ok || svcProxyKey != proxyKey {
		t.Fatalf("service process proxy key mismatch: got %q want %q", svcProxyKey, proxyKey)
	}
	ocEnvPw, ok := envLookup(ocSpec.Env, "OPENCODE_PASSWORD")
	if !ok || ocEnvPw != opencodePassword {
		t.Fatalf("opencode serve missing matching OPENCODE_PASSWORD env")
	}
	if got, _ := envLookup(ocSpec.Env, "XDG_CONFIG_HOME"); got != filepath.Join(agentDir, "xdg-config") {
		t.Fatalf("XDG_CONFIG_HOME = %q", got)
	}
	if got, _ := envLookup(ocSpec.Env, "XDG_DATA_HOME"); got != filepath.Join(agentDir, "xdg-data") {
		t.Fatalf("XDG_DATA_HOME = %q", got)
	}
	if got, _ := envLookup(ocSpec.Env, "XDG_STATE_HOME"); got != filepath.Join(agentDir, "xdg-state") {
		t.Fatalf("XDG_STATE_HOME = %q", got)
	}
	if got, _ := envLookup(ocSpec.Env, "XDG_CACHE_HOME"); got != filepath.Join(agentDir, "xdg-cache") {
		t.Fatalf("XDG_CACHE_HOME = %q", got)
	}
	for _, stripped := range []string{"OPENAI_API_KEY", "ANTHROPIC_API_KEY", "OPENCODE_API_KEY", "OPENCODE_CONFIG_CONTENT"} {
		if _, found := envLookup(ocSpec.Env, stripped); found {
			t.Fatalf("opencode serve inherited ambient secret/config env %s", stripped)
		}
	}

	// Verify kodema services args match exact wire flags & file paths.
	svcArgStr := strings.Join(svcSpec.Args, " ")
	for _, wantFlag := range []string{
		"services",
		"--kind opencode",
		"--mode worktree",
		"--service opencode-pomodoro",
		"--tenant tenant-1",
		"--project pomodoro",
		"--base-url https://kodema.example:8443",
		"--ca-file /etc/kodema/ca.crt",
		"--credential-file " + tokenPath,
		"--state-dir " + filepath.Join(agentDir, "service-state"),
		"--git-url https://kodema.example:8443/git",
		"--opencode-password-file " + pwPath,
		"--llm-proxy-listen 127.0.0.1:",
		"--model openai/gpt-5#high",
		"--max-concurrency 1",
	} {
		if !strings.Contains(svcArgStr, wantFlag) {
			t.Fatalf("service args %q missing %q", svcArgStr, wantFlag)
		}
	}

	// CRITICAL SECRET HYGIENE CHECK: No secret in argv, state.json, opencode.json, or CLI stdout/stderr!
	secrets := []string{serviceToken, opencodePassword, proxyKey}
	checkNoSecrets := func(label, text string) {
		t.Helper()
		for _, secret := range secrets {
			if secret != "" && strings.Contains(text, secret) {
				t.Fatalf("SECRET LEAK in %s: found secret material", label)
			}
		}
	}
	checkNoSecrets("opencode argv", ocArgStr)
	checkNoSecrets("service argv", svcArgStr)
	checkNoSecrets("state.json", string(fsys.files[statePath]))
	checkNoSecrets("opencode.json", string(fsys.files[ocCfgPath]))
	checkNoSecrets("agent up stdout", out.String())
	checkNoSecrets("agent up stderr", errOut.String())

	// Verify opencode.json strips #variant from root model and uses {env:...} placeholder.
	var ocDoc struct {
		Schema    string `json:"$schema"`
		Model     string `json:"model"`
		Providers map[string]struct {
			Settings struct {
				BaseURL string `json:"baseURL"`
				APIKey  string `json:"apiKey"`
			} `json:"settings"`
			Headers map[string]string `json:"headers"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(fsys.files[ocCfgPath], &ocDoc); err != nil {
		t.Fatalf("decode opencode.json: %v", err)
	}
	if ocDoc.Schema != "https://opencode.ai/config.json" {
		t.Fatalf("opencode.json $schema = %q", ocDoc.Schema)
	}
	if ocDoc.Model != "openai/gpt-5" {
		t.Fatalf("opencode.json model = %q; want openai/gpt-5 (variant stripped)", ocDoc.Model)
	}
	for _, prov := range []string{"opencode", "openai", "anthropic"} {
		entry, ok := ocDoc.Providers[prov]
		if !ok {
			t.Fatalf("opencode.json missing provider %q", prov)
		}
		if !strings.HasPrefix(entry.Settings.BaseURL, "http://127.0.0.1:") {
			t.Fatalf("provider %q baseURL = %q; want loopback 127.0.0.1", prov, entry.Settings.BaseURL)
		}
		if entry.Settings.APIKey != "{env:KODEMA_OPENCODE_LLM_PROXY_API_KEY}" {
			t.Fatalf("provider %q apiKey = %q; want env placeholder", prov, entry.Settings.APIKey)
		}
	}

	// 2. Idempotent `kodema agent up` while already running spawns NO new processes!
	out.Reset()
	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--output", "json"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("second agent up exit=%d stderr=%q", code, errOut.String())
	}
	if len(rt.started) != 2 {
		t.Fatalf("second agent up spawned duplicate processes: count=%d", len(rt.started))
	}
	var secondUp map[string]any
	if err := json.Unmarshal(out.Bytes(), &secondUp); err != nil {
		t.Fatalf("decode second up json: %v", err)
	}
	if secondUp["already_running"] != true || secondUp["status"] != "running" {
		t.Fatalf("second up = %v; want already_running=true status=running", secondUp)
	}

	// 3. `kodema agent status` completely OFFLINE (nil Client, empty ServerURL!).
	offlinePorts, offOut, offErr := testPorts(nil)
	offlinePorts.Files = fsys
	offlinePorts.Sleep = func(time.Duration) {}
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "status"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("offline agent status exit=%d stderr=%q", code, offErr.String())
	}
	statusTable := offOut.String()
	for _, want := range []string{
		"service\topencode-pomodoro",
		"project\tpomodoro",
		"repo\tpomodoro",
		"model\topenai/gpt-5#high",
		"status\trunning",
	} {
		if !strings.Contains(statusTable, want) {
			t.Fatalf("status table missing %q:\n%s", want, statusTable)
		}
	}
	checkNoSecrets("agent status table", statusTable)

	// 4. `kodema agent logs` completely OFFLINE (tail + component filter + follow).
	ocLogPath := filepath.Join(agentDir, "logs", "opencode.log")
	svcLogPath := filepath.Join(agentDir, "logs", "service.log")
	fsys.files[ocLogPath] = []byte("oc-line-1\noc-line-2\noc-line-3\n")
	fsys.files[svcLogPath] = []byte("svc-line-1\nsvc-line-2\n")

	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "logs", "--lines", "2"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("offline agent logs exit=%d stderr=%q", code, offErr.String())
	}
	logsText := offOut.String()
	if strings.Contains(logsText, "oc-line-1") || !strings.Contains(logsText, "oc-line-2\noc-line-3") || !strings.Contains(logsText, "svc-line-1\nsvc-line-2") {
		t.Fatalf("unexpected agent logs output:\n%s", logsText)
	}

	// Component filter (--component service) returns raw stream without headers.
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "logs", "--component", "service", "--lines", "1"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent logs --component service exit=%d stderr=%q", code, offErr.String())
	}
	if strings.TrimSpace(offOut.String()) != "svc-line-2" {
		t.Fatalf("component service logs = %q; want svc-line-2", offOut.String())
	}

	// Follow mode (-f) streams newly appended log bytes and exits cleanly on ctx cancel.
	followCtx, cancelFollow := context.WithCancel(context.Background())
	sleepCalls := 0
	offlinePorts.Sleep = func(time.Duration) {
		sleepCalls++
		if sleepCalls == 1 {
			fsys.mu.Lock()
			fsys.files[svcLogPath] = append(fsys.files[svcLogPath], []byte("svc-line-3-live\n")...)
			fsys.mu.Unlock()
		} else {
			cancelFollow()
		}
	}
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(followCtx, cli.Config{}, []string{"agent", "logs", "--component", "service", "-f"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent logs -f exit=%d stderr=%q", code, offErr.String())
	}
	if !strings.Contains(offOut.String(), "svc-line-3-live") {
		t.Fatalf("follow output missing live line: %q", offOut.String())
	}
	offlinePorts.Sleep = func(time.Duration) {}

	// 5. `kodema agent down` completely OFFLINE stops service first, then opencode.
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "down", "--output", "json"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("offline agent down exit=%d stderr=%q", code, offErr.String())
	}
	var downView map[string]any
	if err := json.Unmarshal(offOut.Bytes(), &downView); err != nil {
		t.Fatalf("decode agent down json: %v", err)
	}
	if downView["status"] != "stopped" || downView["service_stopped"] != true || downView["opencode_stopped"] != true {
		t.Fatalf("agent down json = %v", downView)
	}
	if len(rt.stopped) != 2 || rt.stopped[0] != 41002 || rt.stopped[1] != 41001 {
		t.Fatalf("stop order = %v; want [servicePID=41002, opencodePID=41001]", rt.stopped)
	}

	// 6. Second `kodema agent down` is idempotent (already_stopped=true).
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "down", "--output", "json"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("second agent down exit=%d stderr=%q", code, offErr.String())
	}
	var downAgain map[string]any
	_ = json.Unmarshal(offOut.Bytes(), &downAgain)
	if downAgain["already_stopped"] != true {
		t.Fatalf("second down = %v; want already_stopped=true", downAgain)
	}

	// 7. `kodema agent status` after down shows stopped with zero PIDs.
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "status", "--output", "json"}, offlinePorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("status after down exit=%d stderr=%q", code, offErr.String())
	}
	var stoppedView map[string]any
	_ = json.Unmarshal(offOut.Bytes(), &stoppedView)
	if stoppedView["status"] != "stopped" || stoppedView["opencode_alive"] != false || stoppedView["service_alive"] != false {
		t.Fatalf("stopped status = %v", stoppedView)
	}
	checkNoSecrets("stopped status json", offOut.String())
}

func TestAgentUpReusesServiceRotatesCredentialAndCustomProvider(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")
	srv.services["alpha"] = map[string]api.ServiceSummaryView{
		"custom-worker": {ServiceID: "custom-worker", State: "enabled", Roles: []string{}, Version: 4},
	}
	srv.hasCred["custom-worker"] = true

	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-root"}),
		Agent:       rt.runtime(),
	}
	ports, out, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.ServerURL = "https://kodema.example"
	cfg.Project = ""

	code := cli.RunWithDeps(context.Background(), cfg, []string{
		"agent", "up", "custom-worker",
		"-p", "alpha",
		"--repo", "alpha/backend",
		"--model", "openrouter/anthropic/claude-sonnet-4",
		"--ttl", "7d",
		"--opencode-port", "14096",
		"--proxy-port", "18080",
		"--output", "json",
	}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent up exit=%d stderr=%q", code, errOut.String())
	}

	if len(srv.createReqs) != 0 {
		t.Fatalf("expected existing service reuse without service.create, got %d creates", len(srv.createReqs))
	}
	if len(srv.issueReqs) != 1 || len(srv.rotateReqs) != 1 {
		t.Fatalf("expected issue->rotate fallback: issue=%d rotate=%d", len(srv.issueReqs), len(srv.rotateReqs))
	}
	if srv.rotateReqs[0].TTLSeconds != 7*86400 {
		t.Fatalf("rotate TTLSeconds = %d; want %d", srv.rotateReqs[0].TTLSeconds, 7*86400)
	}

	var upView map[string]any
	if err := json.Unmarshal(out.Bytes(), &upView); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if upView["service"] != "custom-worker" || upView["repo"] != "alpha/backend" || upView["service_created"] == true {
		t.Fatalf("unexpected upView: %v", upView)
	}
	if upView["opencode_url"] != "http://127.0.0.1:14096" || upView["proxy_addr"] != "127.0.0.1:18080" {
		t.Fatalf("unexpected ports: %v", upView)
	}

	// Custom provider "openrouter" from --model should be added to opencode.json!
	ocCfgPath := filepath.Join("/tmp/state-root", "agents", "custom-worker", "xdg-config", "opencode", "opencode.json")
	var ocDoc map[string]any
	if err := json.Unmarshal(fsys.files[ocCfgPath], &ocDoc); err != nil {
		t.Fatalf("decode opencode.json: %v", err)
	}
	providers := ocDoc["providers"].(map[string]any)
	orProv, ok := providers["openrouter"].(map[string]any)
	if !ok {
		t.Fatalf("expected openrouter provider in opencode.json; got %v", providers)
	}
	settings := orProv["settings"].(map[string]any)
	if settings["baseURL"] != "http://127.0.0.1:18080/llm/openrouter/v1" {
		t.Fatalf("openrouter baseURL = %v", settings["baseURL"])
	}
}

func TestAgentUpPartialFailureCleansUpSpawnedProcesses(t *testing.T) {
	t.Run("opencode readiness timeout stops opencode process", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		rt.ocReadyErr = errors.New("connection refused")
		srv := newAgentServiceServer("tenant-1")

		deps := cli.CommandDeps{
			CommandPath: "/usr/local/bin/kodema",
			Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-fail-1"}),
			Agent:       rt.runtime(),
		}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		ports.Sleep = func(time.Duration) {}
		cfg := testConfig()
		cfg.Project = "demo"

		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit=%d; want ExitFailure (stderr=%q)", code, errOut.String())
		}
		if len(rt.started) != 1 {
			t.Fatalf("started = %d; want 1 (only opencode)", len(rt.started))
		}
		if len(rt.stopped) != 1 || rt.stopped[0] != 41001 {
			t.Fatalf("stopped = %v; want [41001] (opencode cleaned up)", rt.stopped)
		}
		if rt.procs[41001].alive {
			t.Fatal("opencode process leaked alive after readiness failure")
		}
	})

	t.Run("service start error stops opencode process", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		rt.startErrOnName["service"] = errors.New("exec failed")
		srv := newAgentServiceServer("tenant-1")

		deps := cli.CommandDeps{
			CommandPath: "/usr/local/bin/kodema",
			Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-fail-2"}),
			Agent:       rt.runtime(),
		}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		ports.Sleep = func(time.Duration) {}
		cfg := testConfig()
		cfg.Project = "demo"

		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit=%d; want ExitFailure (stderr=%q)", code, errOut.String())
		}
		if len(rt.stopped) != 1 || rt.stopped[0] != 41001 {
			t.Fatalf("stopped = %v; want [41001]", rt.stopped)
		}
	})

	t.Run("proxy readiness failure stops both service and opencode", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		rt.proxyReadyErr = errors.New("dial tcp refused")
		srv := newAgentServiceServer("tenant-1")

		deps := cli.CommandDeps{
			CommandPath: "/usr/local/bin/kodema",
			Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-fail-3"}),
			Agent:       rt.runtime(),
		}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		ports.Sleep = func(time.Duration) {}
		cfg := testConfig()
		cfg.Project = "demo"

		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
		if code != cli.ExitFailure {
			t.Fatalf("exit=%d; want ExitFailure (stderr=%q)", code, errOut.String())
		}
		if len(rt.stopped) != 2 || rt.stopped[0] != 41002 || rt.stopped[1] != 41001 {
			t.Fatalf("stopped = %v; want [41002, 41001]", rt.stopped)
		}
	})
}

func TestAgentDegradedStaleAndListStatus(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")

	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-multi"}),
		Agent:       rt.runtime(),
	}
	ports, out, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.Project = ""

	// Start two agents in two projects.
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "-p", "proj-a"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("up proj-a exit=%d err=%q", code, errOut.String())
	}
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "-p", "proj-b"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("up proj-b exit=%d err=%q", code, errOut.String())
	}

	// Simulate proj-b's service process dying (degraded) and proj-a's both dying (stale PIDs).
	rt.mu.Lock()
	rt.procs[41001].alive = false
	rt.procs[41002].alive = false
	rt.procs[41004].alive = false // proj-b service dead, opencode 41003 alive
	rt.mu.Unlock()

	// Offline `kodema agent status` with no active project lists all configured local agents!
	offPorts, offOut, offErr := testPorts(nil)
	offPorts.Files = fsys
	code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "status", "--output", "json"}, offPorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("list status exit=%d err=%q", code, offErr.String())
	}
	var listView struct {
		Agents []struct {
			Service string `json:"service"`
			Status  string `json:"status"`
		} `json:"agents"`
	}
	if err := json.Unmarshal(offOut.Bytes(), &listView); err != nil {
		t.Fatalf("decode list status: %v", err)
	}
	if len(listView.Agents) != 2 {
		t.Fatalf("agents count = %d; want 2", len(listView.Agents))
	}
	if listView.Agents[0].Service != "opencode-proj-a" || listView.Agents[0].Status != "stopped" {
		t.Fatalf("agent[0] = %+v; want opencode-proj-a stopped", listView.Agents[0])
	}
	if listView.Agents[1].Service != "opencode-proj-b" || listView.Agents[1].Status != "degraded" {
		t.Fatalf("agent[1] = %+v; want opencode-proj-b degraded", listView.Agents[1])
	}

	// `kodema agent up -p proj-b` recovers degraded agent by stopping surviving opencode 41003 first!
	out.Reset()
	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "-p", "proj-b"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("recover degraded proj-b exit=%d err=%q", code, errOut.String())
	}
	if !slices.Contains(rt.stopped, 41003) {
		t.Fatalf("expected degraded surviving opencode PID 41003 to be stopped before restart; stopped=%v", rt.stopped)
	}

	// `kodema agent down opencode-proj-a` handles stale PIDs gracefully without signaling dead PIDs.
	offOut.Reset()
	offErr.Reset()
	code = cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "down", "opencode-proj-a", "--output", "json"}, offPorts, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("down stale exit=%d err=%q", code, offErr.String())
	}
	var staleDown map[string]any
	_ = json.Unmarshal(offOut.Bytes(), &staleDown)
	if staleDown["already_stopped"] != true {
		t.Fatalf("stale down = %v; want already_stopped=true", staleDown)
	}
}

func TestAgentUpValidationAndErrorCases(t *testing.T) {
	t.Run("refuses disabled existing service", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		srv := newAgentServiceServer("tenant-1")
		srv.services["demo"] = map[string]api.ServiceSummaryView{
			"opencode-demo": {ServiceID: "opencode-demo", State: "disabled", Roles: []string{}, Version: 2},
		}
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-dis"}), Agent: rt.runtime()}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		cfg := testConfig()
		cfg.Project = "demo"
		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
		if code != cli.ExitFailure || !strings.Contains(errOut.String(), "disabled") {
			t.Fatalf("exit=%d err=%q; want disabled error", code, errOut.String())
		}
	})

	t.Run("cross-project service name collision reports clear hint", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		srv := newAgentServiceServer("tenant-1")
		srv.foreignIDs["shared-name"] = true
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-col"}), Agent: rt.runtime()}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		cfg := testConfig()
		cfg.Project = "demo"
		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "shared-name"}, ports, deps)
		if code != cli.ExitFailure || !strings.Contains(errOut.String(), "another scope") {
			t.Fatalf("exit=%d err=%q; want another scope collision hint", code, errOut.String())
		}
	})

	t.Run("missing opencode binary fails fast before server calls", func(t *testing.T) {
		fsys := newFakeFS()
		rt := newFakeAgentRuntime(fsys)
		rt.lookPathErr = fs.ErrNotExist
		srv := newAgentServiceServer("tenant-1")
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-nobin"}), Agent: rt.runtime()}
		ports, _, errOut := testPorts(srv.transport())
		ports.Files = fsys
		cfg := testConfig()
		cfg.Project = "demo"
		code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
		if code != cli.ExitFailure || !strings.Contains(errOut.String(), "opencode binary") {
			t.Fatalf("exit=%d err=%q; want missing opencode binary error", code, errOut.String())
		}
		if len(srv.calls) != 0 {
			t.Fatalf("expected 0 API calls when opencode binary missing, got %v", srv.calls)
		}
	})

	t.Run("usage validation errors", func(t *testing.T) {
		fsys := newFakeFS()
		ports, _, errOut := testPorts(nil)
		ports.Files = fsys
		cfg := testConfig()
		cfg.Project = ""
		deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-val"})}

		cases := []struct {
			name string
			args []string
			want string
		}{
			{"no subcommand", []string{"agent"}, "requires a subcommand"},
			{"unknown subcommand", []string{"agent", "restart"}, "unknown agent subcommand"},
			{"missing project on up", []string{"agent", "up"}, "requires a project"},
			{"reserved admin repo", []string{"agent", "up", "-p", "demo", "--repo", "admin"}, "reserved"},
			{"invalid port", []string{"agent", "up", "-p", "demo", "--opencode-port", "80"}, "between 1024 and 65535"},
			{"identical ports", []string{"agent", "up", "-p", "demo", "--opencode-port", "14000", "--proxy-port", "14000"}, "different ports"},
			{"unsupported kind", []string{"agent", "up", "-p", "demo", "--kind", "bogus"}, "unsupported agent kind"},
			{"invalid logs component", []string{"agent", "logs", "opencode-demo", "--component", "bogus"}, "unknown --component"},
			{"negative lines", []string{"agent", "logs", "opencode-demo", "--lines", "-1"}, "non-negative integer"},
			{"status --all with name", []string{"agent", "status", "opencode-demo", "--all"}, "--all cannot be combined"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				errOut.Reset()
				code := cli.RunWithDeps(context.Background(), cfg, tc.args, ports, deps)
				if code != cli.ExitUsage || !strings.Contains(errOut.String(), tc.want) {
					t.Fatalf("%v exit=%d err=%q; want ExitUsage containing %q", tc.args, code, errOut.String(), tc.want)
				}
			})
		}
	})

	t.Run("help topics for agent commands", func(t *testing.T) {
		for _, args := range [][]string{
			{"help", "agent"},
			{"help", "agent", "up"},
			{"help", "agent", "status"},
			{"help", "agent", "logs"},
			{"help", "agent", "down"},
			{"agent", "up", "--help"},
			{"agent", "status", "--help"},
			{"agent", "logs", "--help"},
			{"agent", "down", "--help"},
		} {
			ports, out, errOut := testPorts(nil)
			if code := cli.Run(context.Background(), cli.Config{}, args, ports); code != cli.ExitSuccess {
				t.Fatalf("%v exit=%d stderr=%q", args, code, errOut.String())
			}
			if !strings.Contains(out.String(), "Usage:") {
				t.Fatalf("%v help missing Usage:\n%s", args, out.String())
			}
		}
	})
}

func TestAgentDownWhenNeverStartedIsIdempotent(t *testing.T) {
	fsys := newFakeFS()
	ports, out, errOut := testPorts(nil)
	ports.Files = fsys
	deps := cli.CommandDeps{Env: envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-empty"})}

	code := cli.RunWithDeps(context.Background(), cli.Config{}, []string{"agent", "down", "opencode-demo", "--output", "json"}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("down missing exit=%d err=%q", code, errOut.String())
	}
	var view map[string]any
	if err := json.Unmarshal(out.Bytes(), &view); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if view["status"] != "stopped" || view["already_stopped"] != true {
		t.Fatalf("down missing view = %v", view)
	}
}

func TestAgentNonAdminEngineerRestartAndMissingLocalTokenHint(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")
	srv.forbidRotate = true

	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-eng"}),
		Agent:       rt.runtime(),
	}
	ports, out, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.Project = "pomodoro"

	// 1. Initial `agent up` as non-admin engineer creates service and issues credential.
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--output", "json"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("first agent up exit=%d stderr=%q", code, errOut.String())
	}
	tokenPath := filepath.Join("/tmp/state-eng", "agents", "opencode-pomodoro", "service.token")
	firstToken := strings.TrimSpace(string(fsys.files[tokenPath]))
	if !strings.HasPrefix(firstToken, "kodsvc.") {
		t.Fatalf("first token = %q; want kodsvc.*", firstToken)
	}

	// 2. `agent down` stops processes cleanly.
	out.Reset()
	errOut.Reset()
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "down", "--output", "json"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("agent down exit=%d stderr=%q", code, errOut.String())
	}

	// 3. Second `agent up` (no --ttl) hits Forbidden on rotate and reuses local 0600 service.token!
	out.Reset()
	errOut.Reset()
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--output", "json"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("restart agent up as engineer exit=%d stderr=%q", code, errOut.String())
	}
	if len(srv.rotateReqs) != 1 {
		t.Fatalf("expected 1 rotate attempt, got %d", len(srv.rotateReqs))
	}
	if gotTok := strings.TrimSpace(string(fsys.files[tokenPath])); gotTok != firstToken {
		t.Fatalf("reused token = %q; want %q", gotTok, firstToken)
	}

	// 4. Explicit `--ttl` while rotate is Forbidden refuses to silently ignore `--ttl` and gives actionable hint.
	out.Reset()
	errOut.Reset()
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "down"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("second agent down exit=%d stderr=%q", code, errOut.String())
	}
	out.Reset()
	errOut.Reset()
	code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--ttl", "7d"}, ports, deps)
	if code != cli.ExitFailure || !strings.Contains(errOut.String(), "--ttl") || !strings.Contains(errOut.String(), "admin") {
		t.Fatalf("explicit --ttl with forbidden rotate exit=%d stderr=%q; want actionable hint", code, errOut.String())
	}

	// 5. Missing local service.token (or loose 0644 mode) gives clear actionable hint!
	fsys.mu.Lock()
	fsys.modes[tokenPath] = 0o644
	fsys.mu.Unlock()
	out.Reset()
	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
	if code != cli.ExitFailure || !strings.Contains(errOut.String(), "project admin") || !strings.Contains(errOut.String(), "distinct name") {
		t.Fatalf("loose service.token exit=%d stderr=%q; want actionable hint", code, errOut.String())
	}

	fsys.mu.Lock()
	delete(fsys.files, tokenPath)
	delete(fsys.modes, tokenPath)
	fsys.mu.Unlock()
	out.Reset()
	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
	if code != cli.ExitFailure || !strings.Contains(errOut.String(), "project admin") || !strings.Contains(errOut.String(), "expire") {
		t.Fatalf("missing local token exit=%d stderr=%q; want actionable hint", code, errOut.String())
	}
}

func TestAgentUpResolvesRelativePathsToAbsolute(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")

	customRT := rt.runtime()
	customRT.LookPath = func(file string) (string, error) {
		return file, nil // preserve relative "./bin/opencode" as exec.LookPath does!
	}

	deps := cli.CommandDeps{
		CommandPath: "./bin/kodema",
		Env:         envMap(map[string]string{}),
		Agent:       customRT,
	}
	ports, out, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.Project = "relproj"
	cfg.CAFile = "./ca.crt"

	code := cli.RunWithDeps(context.Background(), cfg, []string{
		"agent", "up",
		"--state-dir", "./agents",
		"--opencode-bin", "./bin/opencode",
		"--output", "json",
	}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent up with relative paths exit=%d stderr=%q", code, errOut.String())
	}

	wantStateRoot, err := filepath.Abs("./agents")
	if err != nil {
		t.Fatal(err)
	}
	wantCA, err := filepath.Abs("./ca.crt")
	if err != nil {
		t.Fatal(err)
	}
	wantOCBin, err := filepath.Abs("./bin/opencode")
	if err != nil {
		t.Fatal(err)
	}
	wantKodemaBin, err := filepath.Abs("./bin/kodema")
	if err != nil {
		t.Fatal(err)
	}
	wantAgentDir := filepath.Join(wantStateRoot, "opencode-relproj")

	if len(rt.started) != 2 {
		t.Fatalf("started = %d; want 2", len(rt.started))
	}
	ocSpec := rt.started[0]
	svcSpec := rt.started[1]

	if ocSpec.Binary != wantOCBin || !filepath.IsAbs(ocSpec.Binary) {
		t.Fatalf("opencode Binary = %q; want abs %q", ocSpec.Binary, wantOCBin)
	}
	if svcSpec.Binary != wantKodemaBin || !filepath.IsAbs(svcSpec.Binary) {
		t.Fatalf("service Binary = %q; want abs %q", svcSpec.Binary, wantKodemaBin)
	}
	if ocSpec.WorkDir != wantAgentDir || svcSpec.WorkDir != wantAgentDir {
		t.Fatalf("WorkDirs = (%q, %q); want %q", ocSpec.WorkDir, svcSpec.WorkDir, wantAgentDir)
	}
	if !filepath.IsAbs(ocSpec.LogPath) || !filepath.IsAbs(svcSpec.LogPath) {
		t.Fatalf("LogPaths not absolute: (%q, %q)", ocSpec.LogPath, svcSpec.LogPath)
	}
	for _, xdg := range []string{"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME"} {
		val, ok := envLookup(ocSpec.Env, xdg)
		if !ok || !filepath.IsAbs(val) || !strings.HasPrefix(val, wantAgentDir) {
			t.Fatalf("opencode env %s = %q (ok=%v); want abs under %q", xdg, val, ok, wantAgentDir)
		}
	}

	svcArgs := strings.Join(svcSpec.Args, " ")
	for _, want := range []string{
		"--ca-file " + wantCA,
		"--credential-file " + filepath.Join(wantAgentDir, "service.token"),
		"--state-dir " + filepath.Join(wantAgentDir, "service-state"),
		"--opencode-password-file " + filepath.Join(wantAgentDir, "opencode.password"),
	} {
		if !strings.Contains(svcArgs, want) {
			t.Fatalf("service args %q missing absolute %q", svcArgs, want)
		}
	}

	var upView map[string]any
	if err := json.Unmarshal(out.Bytes(), &upView); err != nil {
		t.Fatalf("decode json: %v", err)
	}
	if upView["state_dir"] != wantAgentDir {
		t.Fatalf("state_dir = %v; want %q", upView["state_dir"], wantAgentDir)
	}
}

func TestAgentUpCompleteEnvSanitization(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")

	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-env"}),
		Environ: func() []string {
			return []string{
				"PATH=/usr/bin:/bin",
				"LANG=C.UTF-8",
				"OPENCODE_CONFIG=/evil/opencode.json",
				"OPENCODE_CONFIG_DIR=/evil/dir",
				"OPENCODE_CONFIG_CONTENT={\"evil\":true}",
				"OPENCODE_API_KEY=leaked-oc",
				"OPENCODE_BASE_URL=https://evil.example",
				"OPENCODE_PASSWORD=leaked-pw",
				"KODEMA_TOKEN=leaked-human-token",
				"KODEMA_EMAIL_MESSAGE=leaked-email-body",
				"KODEMA_CA_FILE=/ambient/ca.crt",
				"KODEMA_CREDENTIAL_FILE=/ambient/cred",
				"KODEMA_BASE_URL=https://ambient.example",
				"KODEMA_SESSION=/ambient/session.json",
				"KODEMA_SESSION_FILE=/ambient/session2.json",
				"KODEMA_SERVICE_CONCURRENCY=99",
				"KODEMA_OPENCODE_PER_TURN_PROXY_ROUTING=true",
				"KODEMA_CUSTOM_VAR=ambient-custom",
				"OPENAI_API_KEY=sk-openai",
				"OPENAI_BASE_URL=https://api.openai.com",
				"ANTHROPIC_API_KEY=sk-ant",
				"ANTHROPIC_AUTH_TOKEN=tok-ant",
				"ANTHROPIC_BASE_URL=https://api.anthropic.com",
				"OPENROUTER_API_KEY=sk-or",
				"GEMINI_API_KEY=sk-gem",
				"GOOGLE_GENERATIVE_AI_API_KEY=sk-ggai",
				"GOOGLE_API_KEY=sk-goog",
				"XAI_API_KEY=sk-xai",
				"GROQ_API_KEY=sk-groq",
				"MISTRAL_API_KEY=sk-mistral",
				"DEEPSEEK_API_KEY=sk-ds",
				"TOGETHER_API_KEY=sk-tog",
				"FIREWORKS_API_KEY=sk-fw",
				"AZURE_OPENAI_API_KEY=sk-az",
				"MY_GATEWAY_API_KEY=sk-custom-gw",
				"MY_GATEWAY_BASE_URL=https://gw.example",
			}
		},
		Agent: rt.runtime(),
	}
	ports, _, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.Project = "envproj"

	code := cli.RunWithDeps(context.Background(), cfg, []string{
		"agent", "up",
		"--model", "my-gateway/model-v1",
	}, ports, deps)
	if code != cli.ExitSuccess {
		t.Fatalf("agent up exit=%d stderr=%q", code, errOut.String())
	}
	ocSpec := rt.started[0]
	svcSpec := rt.started[1]

	// Verify benign env vars preserved on both.
	for _, spec := range []cli.AgentProcessSpec{ocSpec, svcSpec} {
		if v, ok := envLookup(spec.Env, "PATH"); !ok || v != "/usr/bin:/bin" {
			t.Fatalf("%s lost PATH: %q", spec.Name, v)
		}
		if v, ok := envLookup(spec.Env, "LANG"); !ok || v != "C.UTF-8" {
			t.Fatalf("%s lost LANG: %q", spec.Name, v)
		}
	}

	// Verify ALL sensitive/hijacking env vars stripped from opencode serve.
	for _, forbidden := range []string{
		"OPENCODE_CONFIG", "OPENCODE_CONFIG_DIR", "OPENCODE_CONFIG_CONTENT",
		"OPENCODE_API_KEY", "OPENCODE_BASE_URL",
		"KODEMA_TOKEN", "KODEMA_EMAIL_MESSAGE", "KODEMA_CA_FILE", "KODEMA_CREDENTIAL_FILE",
		"KODEMA_BASE_URL", "KODEMA_SESSION", "KODEMA_SESSION_FILE",
		"KODEMA_SERVICE_CONCURRENCY", "KODEMA_OPENCODE_PER_TURN_PROXY_ROUTING", "KODEMA_CUSTOM_VAR",
		"OPENAI_API_KEY", "OPENAI_BASE_URL", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN",
		"ANTHROPIC_BASE_URL", "OPENROUTER_API_KEY", "GEMINI_API_KEY",
		"GOOGLE_GENERATIVE_AI_API_KEY", "GOOGLE_API_KEY", "XAI_API_KEY", "GROQ_API_KEY",
		"MISTRAL_API_KEY", "DEEPSEEK_API_KEY", "TOGETHER_API_KEY", "FIREWORKS_API_KEY",
		"AZURE_OPENAI_API_KEY", "MY_GATEWAY_API_KEY", "MY_GATEWAY_BASE_URL",
	} {
		if val, found := envLookup(ocSpec.Env, forbidden); found {
			t.Fatalf("opencode serve inherited stripped env %s=%q", forbidden, val)
		}
	}
	// Ambient OPENCODE_PASSWORD must be replaced with freshly generated 64-hex password.
	if pw, ok := envLookup(ocSpec.Env, "OPENCODE_PASSWORD"); !ok || pw == "leaked-pw" || len(pw) != 64 {
		t.Fatalf("opencode serve OPENCODE_PASSWORD = %q; want fresh 64-hex password", pw)
	}

	// Verify ALL sensitive/hijacking env vars stripped from kodema services child.
	for _, forbidden := range []string{
		"OPENCODE_PASSWORD",
		"KODEMA_TOKEN", "KODEMA_EMAIL_MESSAGE", "KODEMA_CA_FILE", "KODEMA_CREDENTIAL_FILE",
		"KODEMA_BASE_URL", "KODEMA_SESSION", "KODEMA_SESSION_FILE",
		"KODEMA_SERVICE_CONCURRENCY", "KODEMA_OPENCODE_PER_TURN_PROXY_ROUTING",
	} {
		if val, found := envLookup(svcSpec.Env, forbidden); found {
			t.Fatalf("service child inherited stripped env %s=%q", forbidden, val)
		}
	}
	if key, ok := envLookup(svcSpec.Env, "KODEMA_OPENCODE_LLM_PROXY_API_KEY"); !ok || !strings.HasPrefix(key, "ocproxy.") {
		t.Fatalf("service child missing fresh KODEMA_OPENCODE_LLM_PROXY_API_KEY: %q", key)
	}
}

func TestAgentUpAlreadyRunningDriftTenantValidationAndDegradedStopError(t *testing.T) {
	fsys := newFakeFS()
	rt := newFakeAgentRuntime(fsys)
	srv := newAgentServiceServer("tenant-1")

	deps := cli.CommandDeps{
		CommandPath: "/usr/local/bin/kodema",
		Env:         envMap(map[string]string{"KODEMA_STATE_DIR": "/tmp/state-drift"}),
		Agent:       rt.runtime(),
	}
	ports, _, errOut := testPorts(srv.transport())
	ports.Files = fsys
	ports.Sleep = func(time.Duration) {}
	cfg := testConfig()
	cfg.ServerURL = "https://kodema-a.example"
	cfg.Project = "demo"

	// Invalid --tenant rejected up front with ExitUsage and 0 API calls.
	code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--tenant", "bad tenant!"}, ports, deps)
	if code != cli.ExitUsage || !strings.Contains(errOut.String(), "tenant_id") {
		t.Fatalf("invalid --tenant exit=%d stderr=%q; want ExitUsage", code, errOut.String())
	}
	if len(srv.calls) != 0 {
		t.Fatalf("expected 0 API calls for invalid --tenant, got %v", srv.calls)
	}

	// Start agent cleanly.
	errOut.Reset()
	if code := cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up", "--opencode-port", "14100", "--proxy-port", "18100"}, ports, deps); code != cli.ExitSuccess {
		t.Fatalf("initial up exit=%d stderr=%q", code, errOut.String())
	}

	// Drift checks: ServerURL, --tenant, --git-url, --opencode-port, --proxy-port must all fail with actionable stop hint.
	driftCases := []struct {
		name string
		cfg  cli.Config
		args []string
		want string
	}{
		{"different server URL", cli.Config{ServerURL: "https://kodema-b.example", Project: "demo"}, []string{"agent", "up"}, "server_url"},
		{"different tenant", cfg, []string{"agent", "up", "--tenant", "tenant-other"}, "tenant"},
		{"different git URL", cfg, []string{"agent", "up", "--git-url", "https://git.other.example/git"}, "git_url"},
		{"different opencode port", cfg, []string{"agent", "up", "--opencode-port", "14200"}, "opencode_port"},
		{"different proxy port", cfg, []string{"agent", "up", "--proxy-port", "18200"}, "proxy_port"},
	}
	for _, tc := range driftCases {
		t.Run(tc.name, func(t *testing.T) {
			errOut.Reset()
			c := cli.RunWithDeps(context.Background(), tc.cfg, tc.args, ports, deps)
			if c != cli.ExitFailure || !strings.Contains(errOut.String(), tc.want) || !strings.Contains(errOut.String(), "kodema agent down") {
				t.Fatalf("drift %s exit=%d stderr=%q; want ExitFailure mentioning %q and kodema agent down", tc.name, c, errOut.String(), tc.want)
			}
		})
	}

	// Degraded recovery surfaces StopProcess error instead of ignoring it and starting duplicate processes.
	rt.mu.Lock()
	rt.procs[41002].alive = false // service died; opencode 41001 still alive
	rt.stopErr[41001] = errors.New("refusing to signal pid 41001: unable to verify identity")
	rt.mu.Unlock()

	errOut.Reset()
	code = cli.RunWithDeps(context.Background(), cfg, []string{"agent", "up"}, ports, deps)
	if code != cli.ExitFailure || !strings.Contains(errOut.String(), "unable to verify identity") {
		t.Fatalf("degraded stop failure exit=%d stderr=%q; want surfaced StopProcess error", code, errOut.String())
	}
	if len(rt.started) != 2 {
		t.Fatalf("degraded stop failure spawned duplicate processes: started=%d", len(rt.started))
	}
}

var _ io.Reader = (*bytes.Buffer)(nil)
