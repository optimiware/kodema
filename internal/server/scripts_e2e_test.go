package server_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/runtime/process"
	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	shellapp "github.com/optimiware/kodema/internal/server"
	processdriver "github.com/optimiware/kodema/internal/server/drivers/process"
)

type autoProvisionProcessWorkspace struct {
	inner         *process.Adapter
	workspaceRoot string
}

func (w autoProvisionProcessWorkspace) Status(ctx context.Context, ws id.WorkspaceID) (reconcile.WorkspaceObservation, error) {
	return w.inner.Status(ctx, ws)
}

func (w autoProvisionProcessWorkspace) Retain(ctx context.Context, ws id.WorkspaceID) error {
	dir, err := process.WorkspaceDir(w.workspaceRoot, ws)
	if err == nil {
		_ = os.MkdirAll(dir, 0o755)
	}
	return w.inner.Retain(ctx, ws)
}

func (w autoProvisionProcessWorkspace) Release(ctx context.Context, ws id.WorkspaceID) error {
	return w.inner.Release(ctx, ws)
}

func runGitE2E(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=Kodema E2E",
		"GIT_AUTHOR_EMAIL=e2e@kodema.local",
		"GIT_COMMITTER_NAME=Kodema E2E",
		"GIT_COMMITTER_EMAIL=e2e@kodema.local",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=/dev/null",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

// TestScriptsMountEndToEndExecutesMountedGitScriptFromPATH wires a real bare
// Git repository and Git companion HTTP server (`kodema git serve`) to a real
// Shell server (`ProfileDevelopment` + real OS process runtime), admits a
// pipeline declaring `scripts: [platform/toolkit]`, runs a step that invokes a
// mounted Git script directly from PATH (without `git` or Git credentials
// inside the step), verifies stdout from the executed script, verifies `PATH`
// ordering (system `sh` is never shadowed), and verifies unauthorized callers
// are refused at admission time with 403 forbidden.
func TestScriptsMountEndToEndExecutesMountedGitScriptFromPATH(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	const (
		tenantID         = "tenant-scripts-e2e"
		projectID        = "project-scripts-e2e"
		tenantAdminToken = "dev-scripts-tenant-admin-token"
		engToken         = "dev-scripts-eng-token"
		viewToken        = "dev-scripts-viewer-token"
		provSecret       = "e2e-scripts-provision-secret"
	)

	// 1. Provision real Git companion storage and committed admin/conf/git.conf.
	storageRoot := filepath.Join(tmp, "git-repos")
	journalDir := filepath.Join(tmp, "git-journal")
	tokenFile := filepath.Join(tmp, "git-provision-token")
	if err := os.WriteFile(tokenFile, []byte(provSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	hookBinary := filepath.Join(tmp, "kodema-hook")
	if err := os.WriteFile(hookBinary, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := gitapp.ProvisionTenant(ctx, gitapp.ProvisionConfig{
		TenantID:         id.TenantID(tenantID),
		StorageRoot:      storageRoot,
		JournalDirectory: journalDir,
		HookBinary:       hookBinary,
	}); err != nil {
		t.Fatalf("ProvisionTenant: %v", err)
	}

	adminBare := filepath.Join(storageRoot, tenantID, "admin")
	adminWork := t.TempDir()
	runGitE2E(t, adminWork, "clone", adminBare, ".")
	conf := `
repo admin
    option resource = git-admin
    RW+ = @admin

repo platform/toolkit
    option resource = git-platform-toolkit
    - = @viewer
    R = @engineer
`
	if err := os.WriteFile(filepath.Join(adminWork, "conf", "git.conf"), []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, adminWork, "add", "conf/git.conf")
	runGitE2E(t, adminWork, "commit", "-m", "add platform/toolkit read policy")
	runGitE2E(t, adminWork, "push", "origin", "HEAD:refs/heads/main")

	// Create real bare repo platform/toolkit with bin/greet, bin/lib/msg.txt,
	// and a hostile bin/sh that must NEVER shadow system /bin/sh.
	toolkitBare := filepath.Join(storageRoot, tenantID, "platform", "toolkit")
	if err := os.MkdirAll(filepath.Dir(toolkitBare), 0o755); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, tmp, "init", "--bare", toolkitBare)
	toolkitWork := t.TempDir()
	runGitE2E(t, toolkitWork, "init", "-b", "main")
	if err := os.MkdirAll(filepath.Join(toolkitWork, "bin", "lib"), 0o755); err != nil {
		t.Fatal(err)
	}
	greetScript := "#!/bin/sh\nset -eu\ndir=$(dirname \"$0\")\ncat \"$dir/lib/msg.txt\"\n"
	if err := os.WriteFile(filepath.Join(toolkitWork, "bin", "greet"), []byte(greetScript), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(toolkitWork, "bin", "lib", "msg.txt"), []byte("hello-from-mounted-git-script\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(toolkitWork, "bin", "sh"), []byte("#!/bin/sh\necho SHADOWED_SYSTEM_SH\nexit 99\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, toolkitWork, "add", "-A")
	runGitE2E(t, toolkitWork, "commit", "-m", "initial toolkit scripts")
	runGitE2E(t, toolkitWork, "push", toolkitBare, "HEAD:refs/heads/main")

	// 2. Start real Git companion HTTP server.
	registry, err := actors.NewRegistry(actors.Config{TenantID: id.TenantID(tenantID)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = registry.Close() }()
	gitSrv, err := gitapp.New(gitapp.Config{
		TenantID:           id.TenantID(tenantID),
		StorageRoot:        storageRoot,
		JournalDirectory:   journalDir,
		HookBinary:         hookBinary,
		ProvisionTokenFile: tokenFile,
		ResourceIDs:        map[string]string{"admin": "git-admin"},
		Verify:             noopGitVerifier{},
		Actors:             noopGitReadVerifier{},
		ActorHandles:       registry,
		HookActors:         registry,
	})
	if err != nil {
		t.Fatalf("gitapp.New: %v", err)
	}
	defer func() { _ = gitSrv.Close() }()
	gitHTTP := httptest.NewServer(gitSrv.Handler())
	defer gitHTTP.Close()

	// 3. Start real Kodema Shell server wired to the real Git companion and
	// real OS process runtime.
	dataDir := filepath.Join(tmp, "kodema-data")
	wsRoot := filepath.Join(dataDir, "workspaces")
	procDriver, err := processdriver.New(processdriver.Config{
		StateDir: filepath.Join(dataDir, "process"),
	})
	if err != nil {
		t.Fatalf("processdriver.New: %v", err)
	}
	procAdapter, err := process.New(process.Config{
		Root:          filepath.Join(dataDir, "runtime"),
		WorkspaceRoot: wsRoot,
		KodemaURL:     "http://127.0.0.1:8080",
		Executor:      procDriver,
		Observer:      procDriver,
		Files:         procDriver,
		Cleanup:       process.CleanupPolicy{Attempts: 1},
	})
	if err != nil {
		t.Fatalf("process.New: %v", err)
	}
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projectID}
	expiry := time.Now().Add(time.Hour)
	app, err := shellapp.New(ctx, shellapp.Config{
		Profile:              shellapp.ProfileDevelopment,
		InstallationID:       "inst-scripts-e2e",
		DataDir:              dataDir,
		DefaultActionTimeout: time.Minute,
		LoopInterval:         20 * time.Millisecond,
		Adapters: &shellapp.Adapters{
			Runtime:       procAdapter,
			Workspace:     autoProvisionProcessWorkspace{inner: procAdapter, workspaceRoot: wsRoot},
			RuntimeCloser: func(c context.Context) error { return procDriver.Close(c) },
		},
		Installation: installation.Config{
			Environment: installation.EnvironmentDevelopment,
			State:       installation.StateMemory,
			Messaging:   installation.MessagingMemory,
			Runtime:     installation.RuntimeProcess,
			Keys:        installation.KeyEphemeral,
			PublicURL:   "http://127.0.0.1:8080",
		},
		GitCompanion: &shellapp.GitCompanionConfig{
			AdminURL:       gitHTTP.URL,
			PublicGitURL:   "https://127.0.0.1:8443/git",
			ServiceID:      "git",
			TrustedOrigins: []string{"https://127.0.0.1:8443"},
			TokenFile:      tokenFile,
		},
		Dev: &shellapp.DevelopmentConfig{
			Bootstrap: &shellapp.Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Scripts E2E",
				ProjectID:      projectID,
				ProjectName:    "Scripts Project",
				AdminPrincipal: "prn-eng",
				AdminRoles:     []string{"admin", "engineer"},
			},
			Tokens: []shellapp.DevToken{
				{
					Credential: tenantAdminToken,
					Principal: identity.Principal{
						ID:      "prn-eng",
						Kind:    identity.KindHuman,
						Scope:   tenancy.Scope{TenantID: tenantID},
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: engToken,
					Principal: identity.Principal{
						ID:      "prn-eng",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: viewToken,
					Principal: identity.Principal{
						ID:      "prn-viewer",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleEngineer, tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("shellapp.New: %v", err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	serveCtx, serveCancel := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- app.Serve(serveCtx, listener)
	}()
	defer func() {
		serveCancel()
		<-serveDone
		_ = app.Close(context.Background())
	}()

	baseURL := "http://" + listener.Addr().String()
	doAPI := func(method, path, token, idemKey string, input any) (int, []byte) {
		var bodyReader io.Reader
		if input != nil {
			encodedInput, err := json.Marshal(input)
			if err != nil {
				t.Fatal(err)
			}
			envelope, err := json.Marshal(api.Request{
				IdempotencyKey: idemKey,
				Input:          encodedInput,
			})
			if err != nil {
				t.Fatal(err)
			}
			bodyReader = bytes.NewReader(envelope)
		}
		req, err := http.NewRequestWithContext(ctx, method, baseURL+path, bodyReader)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		if input != nil {
			req.Header.Set("Content-Type", api.MediaType)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, raw
	}

	// Grant prn-viewer membership in project so it passes Shell RBAC on
	// pipeline.start and reaches Git companion policy denial (`- = @viewer`).
	status, grantRaw := doAPI(http.MethodPut, "/api/v1/projects/"+projectID+"/memberships/prn-viewer",
		tenantAdminToken, "grant-viewer-e2e", api.MembershipGrantRequest{Roles: []string{"engineer", "viewer"}})
	if status != api.HTTPStatusSuccess {
		t.Fatalf("membership.grant status = %d; body = %s", status, grantRaw)
	}

	pipelineYAML := []byte(`
scripts:
  - platform/toolkit
actions:
  - name: run-script
    image: registry.example.com/tools/alpine@sha256:cae662172fd450bb0cd710a769079c05bfc5d8e35efa6576edc7d0377afdd4a2
    commands:
      - greet
      - sh -c 'echo system-sh-ok'
`)

	// 4. Unauthorized caller (@viewer denied in git.conf) is refused at admission time.
	deniedStatus, deniedRaw := doAPI(http.MethodPost, "/api/v1/projects/"+projectID+"/executions",
		viewToken, "e2e-scripts-start-denied", api.PipelineStartRequest{YAML: pipelineYAML})
	if deniedStatus != http.StatusForbidden {
		t.Fatalf("unauthorized caller status = %d (%s); want 403 forbidden", deniedStatus, deniedRaw)
	}

	// 5. Authorized @engineer admits and runs the pipeline step invoking `greet` from PATH.
	startStatus, respBytes := doAPI(http.MethodPost, "/api/v1/projects/"+projectID+"/executions",
		engToken, "e2e-scripts-start-1", api.PipelineStartRequest{YAML: pipelineYAML})
	if startStatus != api.HTTPStatusSuccess {
		t.Fatalf("pipeline.start status = %d; body = %s", startStatus, respBytes)
	}
	var envelope api.Result
	if err := json.Unmarshal(respBytes, &envelope); err != nil {
		t.Fatalf("decode envelope: %v (%s)", err, respBytes)
	}
	var startResult api.PipelineStartResult
	if err := json.Unmarshal(envelope.Body, &startResult); err != nil {
		t.Fatalf("decode startResult: %v (%s)", err, envelope.Body)
	}
	if startResult.ExecutionID == "" {
		t.Fatalf("empty execution_id: %s", respBytes)
	}

	// 6. Wait for execution to succeed and verify logs contain mounted Git script output.
	execPath := "/api/v1/executions/" + startResult.ExecutionID
	var finalState string
	var actionID string
	var lastInspectRaw []byte
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		_, raw := doAPI(http.MethodGet, execPath, engToken, "", nil)
		lastInspectRaw = raw
		var res api.Result
		if err := json.Unmarshal(raw, &res); err == nil {
			var inspected api.ExecutionInspectResult
			if err := json.Unmarshal(res.Body, &inspected); err == nil {
				finalState = inspected.State
				if len(inspected.Actions) > 0 {
					actionID = inspected.Actions[0].ActionID
				}
				if finalState == "succeeded" || finalState == "failed" {
					break
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if finalState != "succeeded" {
		t.Fatalf("execution %s state = %q; want succeeded (inspect=%s)", startResult.ExecutionID, finalState, lastInspectRaw)
	}

	// Verify retained action logs contain output from `greet` and system `sh`.
	var combinedLogs string
	logDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(logDeadline) {
		_, raw := doAPI(http.MethodGet, execPath+"/logs", engToken, "",
			api.ExecutionLogsReadRequest{ActionID: actionID, Stream: "stdout"})
		var res api.Result
		if err := json.Unmarshal(raw, &res); err == nil {
			var logs api.ExecutionLogsReadResult
			if err := json.Unmarshal(res.Body, &logs); err == nil {
				var b strings.Builder
				for _, c := range logs.Chunks {
					b.Write(c.Data)
				}
				combinedLogs = b.String()
				if strings.Contains(combinedLogs, "hello-from-mounted-git-script") && strings.Contains(combinedLogs, "system-sh-ok") {
					break
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(combinedLogs, "hello-from-mounted-git-script") {
		t.Fatalf("action logs missing mounted script output; got %q", combinedLogs)
	}
	if !strings.Contains(combinedLogs, "system-sh-ok") || strings.Contains(combinedLogs, "SHADOWED_SYSTEM_SH") {
		t.Fatalf("mounted script shadowed system sh; logs = %q", combinedLogs)
	}
}
