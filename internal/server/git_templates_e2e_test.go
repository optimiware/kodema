package server_test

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
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/adapter/runtime/process"
	gitapp "github.com/optimiware/kodema/internal/apps/git/app"
	"github.com/optimiware/kodema/internal/apps/git/app/actors"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	shellapp "github.com/optimiware/kodema/internal/server"
	processdriver "github.com/optimiware/kodema/internal/server/drivers/process"
)

type staticCredSource string

func (s staticCredSource) Credential(context.Context) (client.Credential, error) {
	return client.Credential{Kind: client.KindSession, Token: string(s), ExpiresAt: time.Now().Add(time.Hour)}, nil
}

// TestGitTemplatesEndToEndRenderApplyAndRunWithAutoPinnedScripts exercises the
// full Layer 3B flow across a real bare Git companion (`kodema git serve`),
// a real Kodema Shell server (`ProfileDevelopment` + real OS process runtime),
// and the public HTTP client:
//  1. `POST /api/v1/projects/{project}/pipelines/render` expands `git://`
//     macro + relative `./` sub-template with auto-pinned 40-hex `scripts:`,
//     refuses unauthorized readers (403) and local `./` paths (400).
//  2. `pipeline.apply` stores canonical flat YAML with exact 40-hex script pin.
//  3. Inline `pipeline.start` with `uses: git://...` runs the expanded macro
//     and executes the auto-pinned script from `/kodema/scripts` on PATH.
func TestGitTemplatesEndToEndRenderApplyAndRunWithAutoPinnedScripts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmp := t.TempDir()
	const (
		tenantID         = "tenant-gittpl-e2e"
		projectID        = "project-gittpl-e2e"
		tenantAdminToken = "dev-gittpl-tenant-admin-token"
		engToken         = "dev-gittpl-eng-token"
		viewToken        = "dev-gittpl-viewer-token"
		provSecret       = "e2e-gittpl-provision-secret"
	)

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

repo platform/templates
    option resource = git-platform-templates
    - = @viewer
    R = @engineer
`
	if err := os.WriteFile(filepath.Join(adminWork, "conf", "git.conf"), []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, adminWork, "add", "conf/git.conf")
	runGitE2E(t, adminWork, "commit", "-m", "configure platform/templates read policy")
	runGitE2E(t, adminWork, "push", "origin", "HEAD:refs/heads/main")

	// Seed bare repo platform/templates with ci/macro.yaml -> ./step.yaml and bin/hello-plugin.
	tplBare := filepath.Join(storageRoot, tenantID, "platform", "templates")
	if err := os.MkdirAll(filepath.Dir(tplBare), 0o755); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, tmp, "init", "--bare", tplBare)
	tplWork := t.TempDir()
	runGitE2E(t, tplWork, "init", "-b", "main")
	if err := os.MkdirAll(filepath.Join(tplWork, "ci"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tplWork, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	macroYAML := `kind: template
params:
  - name: who
    required: true
scripts:
  - path: bin
actions:
  - name: greet
    uses: ./step.yaml
    with:
      who: "{{ params.who }}"
`
	stepYAML := `kind: template
params:
  - name: who
    required: true
action:
  image: registry.example.com/tools/shell:1.0
  commands:
    - hello-plugin "{{ params.who }}"
`
	pluginScript := "#!/bin/sh\nset -eu\necho \"hello-from-git-template:$1\"\n"
	if err := os.WriteFile(filepath.Join(tplWork, "ci", "macro.yaml"), []byte(macroYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tplWork, "ci", "step.yaml"), []byte(stepYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tplWork, "bin", "hello-plugin"), []byte(pluginScript), 0o755); err != nil {
		t.Fatal(err)
	}
	runGitE2E(t, tplWork, "add", "-A")
	runGitE2E(t, tplWork, "commit", "-m", "v1 template + plugin script")
	v1SHA := runGitE2E(t, tplWork, "rev-parse", "HEAD")
	runGitE2E(t, tplWork, "tag", "-a", "v1", "-m", "v1")
	runGitE2E(t, tplWork, "push", tplBare, "HEAD:refs/heads/main", "refs/tags/v1")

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
		InstallationID:       "inst-gittpl-e2e",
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
				TenantName:     "GitTpl E2E",
				ProjectID:      projectID,
				ProjectName:    "GitTpl Project",
				AdminPrincipal: "human-admin",
				AdminRoles:     []string{"admin", "engineer"},
			},
			Tokens: []shellapp.DevToken{
				{
					Credential: tenantAdminToken,
					Principal: identity.Principal{
						ID:      "human-admin",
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
						ID:      "human-eng",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleEngineer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: viewToken,
					Principal: identity.Principal{
						ID:      "human-viewer",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleViewer},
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
	defer func() { _ = app.Close(context.Background()) }()

	// Start the server background controller loop so admitted executions activate.
	runCtx, stopRun := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- app.Run(runCtx)
	}()
	defer func() {
		stopRun()
		<-runDone
	}()

	// Grant memberships for human-eng and human-viewer.
	invokeREST := func(token, method, path string, body any) (int, []byte) {
		var r io.Reader
		if body != nil {
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			r = bytes.NewReader(raw)
		}
		req := httptest.NewRequest(method, path, r)
		req.Header.Set("Content-Type", api.MediaType)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		app.Handler().ServeHTTP(rec, req)
		return rec.Code, rec.Body.Bytes()
	}

	for _, member := range []struct {
		id   string
		role string
	}{
		{"human-eng", "engineer"},
		{"human-viewer", "viewer"},
	} {
		if code, body := invokeREST(tenantAdminToken, http.MethodPut, "/api/v1/projects/"+projectID+"/memberships/"+member.id, api.Request{
			IdempotencyKey: "m-" + member.id,
			Input:          json.RawMessage(`{"roles":["` + member.role + `"]}`),
		}); code != http.StatusOK {
			t.Fatalf("membership.grant %s %d: %s", member.id, code, body)
		}
	}

	apiServer := httptest.NewServer(app.Handler())
	defer apiServer.Close()

	engClient := &client.HTTPTransport{
		BaseURL:      apiServer.URL,
		RoundTripper: apiServer.Client().Transport,
		Source:       staticCredSource(engToken),
		Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	}
	viewClient := &client.HTTPTransport{
		BaseURL:      apiServer.URL,
		RoundTripper: apiServer.Client().Transport,
		Source:       staticCredSource(viewToken),
		Retry:        client.RetryPolicy{MaxAttempts: 1, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond},
	}

	pipelineSrc := []byte(`actions:
  - name: demo
    uses: git://platform/templates//ci/macro.yaml@v1
    with:
      who: kodema-world
`)

	// 1. Server render endpoint succeeds for authorized engineer.
	rendered, err := engClient.RenderPipeline(ctx, api.PipelineRenderRequest{
		ProjectID: projectID,
		YAML:      pipelineSrc,
	})
	if err != nil {
		t.Fatalf("eng RenderPipeline: %v", err)
	}
	if strings.Contains(string(rendered.YAML), "uses:") {
		t.Fatalf("rendered YAML still contains uses:\n%s", rendered.YAML)
	}
	if !strings.Contains(string(rendered.YAML), v1SHA) || !strings.Contains(string(rendered.YAML), "demo-greet") {
		t.Fatalf("rendered YAML missing auto-pinned SHA %s or demo-greet:\n%s", v1SHA, rendered.YAML)
	}

	// 2. Server render endpoint denies unauthorized viewer (403 Forbidden from git.conf).
	if _, err := viewClient.RenderPipeline(ctx, api.PipelineRenderRequest{
		ProjectID: projectID,
		YAML:      pipelineSrc,
	}); err == nil {
		t.Fatal("viewer RenderPipeline succeeded; want forbidden")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
		t.Fatalf("viewer RenderPipeline fault = (%v, %q); want forbidden", err, class)
	}

	// 3. Server render endpoint refuses local ./ templates (400 InvalidInput).
	if _, err := engClient.RenderPipeline(ctx, api.PipelineRenderRequest{
		ProjectID: projectID,
		YAML:      []byte("actions:\n  - name: local\n    uses: ./local.yaml\n"),
	}); err == nil {
		t.Fatal("local ./ RenderPipeline succeeded; want invalid_input")
	} else if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("local ./ RenderPipeline fault = (%v, %q); want invalid_input", err, class)
	}

	// 4. Unauthenticated render returns 401.
	if code, _ := invokeREST("", http.MethodPost, "/api/v1/projects/"+projectID+"/pipelines/render", api.PipelineRenderRequest{
		ProjectID: projectID,
		YAML:      pipelineSrc,
	}); code != http.StatusUnauthorized {
		t.Fatalf("unauth render status = %d; want 401", code)
	}

	// 5. pipeline.apply expands git:// templates server-side and stores flat canonical YAML.
	applyInput, _ := json.Marshal(api.PipelineApplyRequest{
		ProjectID: projectID,
		Name:      "git-tpl-demo",
		YAML:      pipelineSrc,
	})
	applyRes, err := engClient.Invoke(ctx, api.Invocation{
		Operation: "pipeline.apply",
		Request:   api.Request{Input: applyInput, IdempotencyKey: "apply-git-tpl-1"},
	})
	if err != nil {
		t.Fatalf("pipeline.apply: %v", err)
	}
	var applied api.PipelineApplyResult
	if err := json.Unmarshal(applyRes.Body, &applied); err != nil {
		t.Fatal(err)
	}
	readInput, _ := json.Marshal(api.PipelineReadRequest{ProjectID: projectID, PipelineID: applied.PipelineID})
	readRes, err := engClient.Invoke(ctx, api.Invocation{
		Operation: "pipeline.read",
		Request:   api.Request{Input: readInput},
	})
	if err != nil {
		t.Fatalf("pipeline.read: %v", err)
	}
	var stored api.PipelineReadResult
	if err := json.Unmarshal(readRes.Body, &stored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(stored.YAML, rendered.YAML) {
		t.Fatalf("stored YAML != rendered YAML:\nstored:\n%s\nrendered:\n%s", stored.YAML, rendered.YAML)
	}

	// 6. Inline pipeline.start with uses: git://... runs on the real process runtime
	// and executes the auto-pinned script from /kodema/scripts!
	startInput, _ := json.Marshal(api.PipelineStartRequest{
		ProjectID: projectID,
		YAML:      pipelineSrc,
	})
	startRes, err := engClient.Invoke(ctx, api.Invocation{
		Operation: "pipeline.start",
		Request:   api.Request{Input: startInput, IdempotencyKey: "start-git-tpl-1"},
	})
	if err != nil {
		t.Fatalf("pipeline.start inline git://: %v", err)
	}
	var started api.PipelineStartResult
	if err := json.Unmarshal(startRes.Body, &started); err != nil {
		t.Fatal(err)
	}

	// Poll execution until terminal.
	var finalExec api.ExecutionInspectResult
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		inspectInput, _ := json.Marshal(api.ExecutionInspectRequest{ExecutionID: started.ExecutionID})
		inspectRes, err := engClient.Invoke(ctx, api.Invocation{
			Operation: "execution.inspect",
			Request:   api.Request{Input: inspectInput},
		})
		if err != nil {
			t.Fatalf("execution.inspect: %v", err)
		}
		if err := json.Unmarshal(inspectRes.Body, &finalExec); err != nil {
			t.Fatal(err)
		}
		if finalExec.State == "succeeded" || finalExec.State == "failed" || finalExec.State == "cancelled" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if finalExec.State != "succeeded" {
		t.Fatalf("execution state = %q failure=%+v; want succeeded", finalExec.State, finalExec.Failure)
	}
	if len(finalExec.Actions) != 1 || finalExec.Actions[0].Name != "demo-greet" {
		t.Fatalf("execution actions = %+v", finalExec.Actions)
	}

	// Read stdout logs and confirm the mounted git plugin script ran.
	logsInput, _ := json.Marshal(api.ExecutionLogsReadRequest{
		ExecutionID: started.ExecutionID,
		ActionID:    finalExec.Actions[0].ActionID,
		Stream:      "stdout",
	})
	logsRes, err := engClient.Invoke(ctx, api.Invocation{
		Operation: "execution.logs.read",
		Request:   api.Request{Input: logsInput},
	})
	if err != nil {
		t.Fatalf("execution.logs.read: %v", err)
	}
	var logs api.ExecutionLogsReadResult
	if err := json.Unmarshal(logsRes.Body, &logs); err != nil {
		t.Fatal(err)
	}
	var stdout strings.Builder
	for _, chunk := range logs.Chunks {
		stdout.Write(chunk.Data)
	}
	if !strings.Contains(stdout.String(), "hello-from-git-template:kodema-world") {
		t.Fatalf("execution stdout = %q; want hello-from-git-template:kodema-world", stdout.String())
	}
}
