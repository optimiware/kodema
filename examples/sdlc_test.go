package examples_test

import (
	"bytes"
	"context"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/docs/scaffold"
	"github.com/optimiware/kodema/internal/engine/definition"
	kernelengine "github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/installation"
	shellapp "github.com/optimiware/kodema/internal/server"
)

var requiredSDLCStarterPipelines = []string{
	"coding-build.yaml", "coding-verify.yaml", "coding-delivery.yaml",
	"implement.yaml",
	"verify-and-merge.yaml",
	"build-and-publish.yaml",
}

// TestSDLCStarterExamplesMatchScaffoldAndValidate proves that:
//  1. examples/sdlc/ contains the exact starter inventory + README.md,
//  2. every file in examples/sdlc/ matches the embedded scaffold.Render(DefaultOptions())
//     byte-for-byte so `kodema pipeline init` and the reference examples never drift,
//  3. every pipeline renders cleanly via pipeline.RenderPipelineYAML with zero
//     remaining `uses:` fields, decodes via pipeline.Decode, validates via
//     definition.Validate, pins container images to sha256 digests, uses valid
//     role/service assignments, and invokes only real `kodema` CLI subcommands,
//  4. parameterized scaffold renders (project, repo, resource_id, custom branch,
//     custom digest-pinned image) also expand and validate identically.
func TestSDLCStarterExamplesMatchScaffoldAndValidate(t *testing.T) {
	shipped := sortedExampleYAML(t, "sdlc")
	requireSameExampleInventory(t, "examples/sdlc pipelines", shipped, requiredSDLCStarterPipelines)

	defaultBundle, err := scaffold.Render(scaffold.DefaultOptions())
	if err != nil {
		t.Fatalf("scaffold.Render(DefaultOptions()): %v", err)
	}
	for _, f := range defaultBundle {
		rel := "sdlc/" + f.Name
		diskBytes := readExample(t, rel)
		if !bytes.Equal(diskBytes, f.Content) {
			t.Fatalf("%s is out of sync with internal/docs/scaffold default output (re-run `kodema pipeline init --dir examples/sdlc --force`)", rel)
		}
		if containsCredential(diskBytes) {
			t.Fatalf("%s carries credential material", rel)
		}
	}

	assertMarkdownLinksResolve(t, examplePath("sdlc/README.md"))

	validateBundle := func(t *testing.T, label string, files []scaffold.File) map[string]definition.Pipeline {
		t.Helper()
		decodedByName := make(map[string]definition.Pipeline, 3)
		for _, f := range files {
			if !strings.HasSuffix(f.Name, ".yaml") {
				continue
			}
			rel := label + "/" + f.Name
			rendered, err := pipeline.RenderPipelineYAML(f.Content, pipeline.RenderOptions{})
			if err != nil {
				t.Fatalf("RenderPipelineYAML(%s): %v", rel, err)
			}
			if bytes.Contains(rendered, []byte("uses:")) {
				t.Fatalf("%s rendered YAML still contains uses:\n%s", rel, string(rendered))
			}
			if strings.HasPrefix(f.Name, "coding-") {
				policy, err := pipeline.InspectCoding(rendered)
				if err != nil {
					t.Fatal(err)
				}
				intent := map[string]string{"coding-build.yaml": "build", "coding-verify.yaml": "stage", "coding-delivery.yaml": "delivery"}[f.Name]
				if err := policy.ValidateIntent(intent, policy.CompletesThread); err != nil {
					t.Fatalf("%s %v", rel, err)
				}
				if intent == "build" && (!bytes.Contains(rendered, []byte("push-work")) || !bytes.Contains(rendered, []byte("--coding --from implement")) || !bytes.Contains(rendered, []byte("KODEMA_CODING_CONTEXT"))) {
					t.Fatalf("%s missing managed producer or exact check", rel)
				}
			}
			decoded, err := pipeline.Decode(rendered, pipeline.DefaultLimits)
			if err != nil {
				t.Fatalf("pipeline.Decode(%s): %v", rel, err)
			}
			if err := definition.Validate(decoded); err != nil {
				t.Fatalf("definition.Validate(%s): %v", rel, err)
			}
			assertPinnedImages(t, rel, decoded)
			for _, action := range decoded.Actions {
				if action.Request != nil {
					assertAssignment(t, rel, action)
				}
				if action.Container != nil {
					for _, command := range action.Container.Commands {
						for _, match := range kodemaInvocation.FindAllStringSubmatch(command, -1) {
							subcommand := match[1]
							if !realKodemaSubcommand(t, subcommand) {
								t.Fatalf("%s action %q invokes `kodema %s`; the real CLI has no %q subcommand", rel, action.Name, subcommand, subcommand)
							}
						}
					}
				}
			}
			decodedByName[f.Name] = decoded
		}
		return decodedByName
	}

	t.Run("default canonical bundle", func(t *testing.T) {
		byName := validateBundle(t, "examples/sdlc", defaultBundle)
		rawByName := make(map[string]string, len(defaultBundle))
		for _, f := range defaultBundle {
			rawByName[f.Name] = string(f.Content)
		}

		impl := byName["implement.yaml"]
		if !strings.Contains(rawByName["implement.yaml"], "\ncompletes_thread: false\n") {
			t.Fatalf("implement.yaml must declare completes_thread: false")
		}
		assertKinds(t, "sdlc/implement.yaml", impl, "container")
		for _, out := range []string{"branch", "candidate", "summary_key"} {
			if !hasOutput(impl.Actions[0], out) {
				t.Fatalf("implement.yaml must declare output %q", out)
			}
		}

		vm := byName["verify-and-merge.yaml"]
		if !strings.Contains(rawByName["verify-and-merge.yaml"], "\ncompletes_thread: false\n") {
			t.Fatalf("verify-and-merge.yaml must declare completes_thread: false")
		}
		assertKinds(t, "sdlc/verify-and-merge.yaml", vm, "container", "request", "container")
		defaults := make(map[string]string, len(vm.InputSpecs))
		for _, spec := range vm.InputSpecs {
			if spec.Default != nil {
				defaults[string(spec.Key)] = *spec.Default
			}
		}
		if defaults["target_ref"] != "refs/heads/main" || defaults["expected_base"] != "auto" {
			t.Fatalf("verify-and-merge.yaml defaults = %+v; want target_ref=refs/heads/main and expected_base=auto", defaults)
		}
		if vm.Actions[1].Request.Assignment != "role/reviewer" {
			t.Fatalf("verify-and-merge.yaml review assignment = %q; want role/reviewer", vm.Actions[1].Request.Assignment)
		}
		outputReference(t, "sdlc/verify-and-merge.yaml", vm.Actions[1], "candidate", "verify", "candidate")
		outputReference(t, "sdlc/verify-and-merge.yaml", vm.Actions[1], "report_key", "verify", "report_key")
		mergeCmds := strings.Join(vm.Actions[2].Container.Commands, "\n")
		if !strings.Contains(mergeCmds, "kodema step merge") || !strings.Contains(mergeCmds, "--rebase") {
			t.Fatalf("verify-and-merge.yaml merge action must invoke `kodema step merge` with `--rebase`")
		}

		bp := byName["build-and-publish.yaml"]
		if !strings.Contains(rawByName["build-and-publish.yaml"], "\ncompletes_thread: true\n") {
			t.Fatalf("build-and-publish.yaml must declare completes_thread: true")
		}
		assertKinds(t, "sdlc/build-and-publish.yaml", bp, "container", "container")
		if !hasOutput(bp.Actions[0], "artifact") {
			t.Fatalf("build-and-publish.yaml build action must declare artifact output")
		}
	})

	t.Run("parameterized scaffold bundle", func(t *testing.T) {
		customBundle, err := scaffold.Render(scaffold.Options{
			Project:    "shop",
			Repository: "shop/web",
			TargetRef:  "trunk",
			Image:      "registry.example.com/kodema/git-tools@sha256:d4735e3a265e16eee03f59718b9b5d03019c07d8b6c51f90da3a666eec13ab35",
		})
		if err != nil {
			t.Fatalf("scaffold.Render(custom): %v", err)
		}
		byName := validateBundle(t, "custom-sdlc", customBundle)
		vm := byName["verify-and-merge.yaml"]
		defaults := make(map[string]string, len(vm.InputSpecs))
		for _, spec := range vm.InputSpecs {
			if spec.Default != nil {
				defaults[string(spec.Key)] = *spec.Default
			}
		}
		if defaults["repository"] != "shop/web" || defaults["resource_id"] != "git-shop-web" || defaults["target_ref"] != "refs/heads/trunk" {
			t.Fatalf("custom verify-and-merge defaults = %+v; want repository=shop/web, resource_id=git-shop-web, target_ref=refs/heads/trunk", defaults)
		}
	})
}

// TestSDLCStarterHermeticLifecycleEndToEnd executes the canonical 3-pipeline
// Reference SDLC (`implement.yaml` -> `verify-and-merge.yaml` ->
// `build-and-publish.yaml`) hermetically against Kodema's real Shell + Kernel:
//   - Stage 1 (`implement.yaml`) runs with `completes_thread: false` (task stays open),
//   - Stage 2 (`verify-and-merge.yaml`) runs `verify` -> `review` (`revise` appends
//     feedback without alerting `role/operator`),
//   - Stage 2 re-runs and settles `review` with `pass` -> immediately advances to
//     same-execution `merge` (verifying `@execution` approval via `actor.verify`
//     with NO `service/merge-coordinator` and NO `decision_id` plumbing),
//   - Stage 3 (`build-and-publish.yaml`) builds & publishes `build.artifact` and
//     automatically closes the task (`completes_thread: true` -> `done`).
func TestSDLCStarterHermeticLifecycleEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		tenantID        = "tenant-starter"
		projectID       = "project-starter"
		tenantAdminCred = "dev-tenant-admin-starter"
		adminCred       = "dev-admin-starter"
		reviewerCred    = "dev-reviewer-starter"
		operatorCred    = "dev-operator-starter"
		gitServiceID    = "git-edge"
		gitResourceID   = "git-shop"
		baseSHA         = "1111111111111111111111111111111111111111"
		candV1          = "2222222222222222222222222222222222222222"
		candV2          = "3333333333333333333333333333333333333333"
		mergedSHA       = "4444444444444444444444444444444444444444"
		artifactDigest  = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)

	tmp := t.TempDir()
	rt := newSDLCHermeticRuntime()
	scope := tenancy.Scope{TenantID: tenantID, ProjectID: projectID}
	expiry := time.Now().Add(2 * time.Hour)

	app, err := shellapp.New(ctx, shellapp.Config{
		Profile:              shellapp.ProfileDevelopment,
		InstallationID:       "inst-starter-sdlc",
		DataDir:              filepath.Join(tmp, "shell-data"),
		DefaultActionTimeout: 2 * time.Minute,
		LoopInterval:         10 * time.Millisecond,
		Installation: installation.Config{
			Environment: installation.EnvironmentDevelopment,
			State:       installation.StateMemory,
			Messaging:   installation.MessagingMemory,
			Runtime:     installation.RuntimeProcess,
			Keys:        installation.KeyEphemeral,
			PublicURL:   "http://127.0.0.1:8080",
		},
		Dev: &shellapp.DevelopmentConfig{
			Bootstrap: &shellapp.Bootstrap{
				TenantID:       tenantID,
				TenantName:     "Tenant Starter",
				ProjectID:      projectID,
				ProjectName:    "Project Starter",
				AdminPrincipal: "admin-1",
				AdminRoles:     []string{"admin", "engineer", "reviewer", "operator", "viewer"},
			},
			Tokens: []shellapp.DevToken{
				{
					Credential: tenantAdminCred,
					Principal: identity.Principal{
						ID:      "admin-1",
						Kind:    identity.KindHuman,
						Scope:   tenancy.Scope{TenantID: tenantID},
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer, tenancy.RoleReviewer, tenancy.RoleOperator, tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: adminCred,
					Principal: identity.Principal{
						ID:      "admin-1",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleAdmin, tenancy.RoleEngineer, tenancy.RoleReviewer, tenancy.RoleOperator, tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: reviewerCred,
					Principal: identity.Principal{
						ID:      "reviewer-1",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleReviewer, tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
				{
					Credential: operatorCred,
					Principal: identity.Principal{
						ID:      "operator-1",
						Kind:    identity.KindHuman,
						Scope:   scope,
						Roles:   []tenancy.Role{tenancy.RoleOperator, tenancy.RoleViewer},
						Enabled: true,
						Version: 1,
					},
					ExpiresAt: expiry,
				},
			},
		},
		Adapters: &shellapp.Adapters{
			Runtime:   rt,
			Workspace: rt,
		},
	})
	if err != nil {
		t.Fatalf("shellapp.New: %v", err)
	}

	appCtx, cancelApp := context.WithCancel(ctx)
	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- app.Run(appCtx)
	}()
	defer func() {
		cancelApp()
		<-runErrCh
	}()

	srv := httptest.NewServer(app.Handler())
	defer srv.Close()

	newTransport := func(cred string) *client.HTTPTransport {
		return &client.HTTPTransport{
			BaseURL:      srv.URL,
			RoundTripper: srv.Client().Transport,
			Source:       sdlcStaticCred(cred),
			Retry: client.RetryPolicy{
				MaxAttempts: 1,
				BaseDelay:   10 * time.Millisecond,
				MaxDelay:    50 * time.Millisecond,
			},
		}
	}

	tenantAdminTr := newTransport(tenantAdminCred)
	adminTr := newTransport(adminCred)
	reviewerTr := newTransport(reviewerCred)
	operatorTr := newTransport(operatorCred)

	var gitTr *client.HTTPTransport
	var mergeVerifiedSameExecution bool

	rt.onStart = func(_ kernelengine.StartRequest, prep kernelengine.PrepareRequest) error {
		execTr := newTransport(prep.Credential)
		inspected := invokeSDLC[api.ExecutionInspectRequest, api.ExecutionInspectResult](
			t, ctx, execTr, "execution.inspect", api.ExecutionInspectRequest{ExecutionID: string(prep.Identity.ExecutionID)}, nil, "",
		)
		submitOutputs := func(outputs map[string]string) {
			invokeSDLC[api.ExecutionActionOutputsRequest, api.ExecutionActionOutputsResult](
				t, ctx, execTr, "execution.action.outputs", api.ExecutionActionOutputsRequest{
					ExecutionID: string(prep.Identity.ExecutionID),
					ActionID:    string(prep.Identity.ActionID),
					Outputs:     outputs,
				}, &inspected.Version, "out-"+string(prep.Identity.ActionID),
			)
		}

		switch string(prep.ActionName) {
		case "implement":
			summaryText := "dry-run summary"
			putRes := invokeSDLC[api.KVPutRequest, api.KVPutResult](t, ctx, execTr, "kv.put", api.KVPutRequest{
				ProjectID:   projectID,
				Text:        &summaryText,
				ContentType: "text/plain",
			}, nil, "kv-summary-"+string(prep.Identity.ExecutionID))
			submitOutputs(map[string]string{
				"branch":      "refs/heads/work/" + string(prep.ThreadID),
				"candidate":   candV1,
				"summary_key": putRes.Key,
			})
		case "verify":
			reportText := "verify dry-run ok"
			putRes := invokeSDLC[api.KVPutRequest, api.KVPutResult](t, ctx, execTr, "kv.put", api.KVPutRequest{
				ProjectID:   projectID,
				Text:        &reportText,
				ContentType: "text/plain",
			}, nil, "kv-report-"+string(prep.Identity.ExecutionID))
			submitOutputs(map[string]string{
				"branch":     prep.Inputs["branch"],
				"candidate":  prep.Inputs["candidate"],
				"report_key": putRes.Key,
			})
		case "merge":
			// Verify same-execution `@execution` approval directly via actor.verify
			// with NO decision_id and NO merge-coordinator service!
			verifyRes := invokeSDLC[api.VerifyRequest, api.VerifyResponse](
				t, ctx, gitTr, "actor.verify", api.VerifyRequest{
					ActorCredential: prep.Credential,
					ResourceID:      gitResourceID,
					Operation:       "git.ref.update",
					Approval:        "role/reviewer",
					Subject: api.Subject{Fields: []api.SubjectField{
						{Name: "ref", Kind: "string", Value: "refs/heads/main"},
						{Name: "expected_base", Kind: "string", Value: baseSHA},
						{Name: "candidate", Kind: "string", Value: candV2},
					}},
				}, nil, "",
			)
			if !verifyRes.Approval {
				t.Fatalf("same-execution actor.verify returned approval=false for merge action")
			}
			mergeVerifiedSameExecution = true
			submitOutputs(map[string]string{
				"commit": mergedSHA,
			})
		case "build":
			submitOutputs(map[string]string{
				"artifact": artifactDigest,
			})
		case "publish":
			if got := prep.Outputs["build"]["artifact"]; got != artifactDigest {
				t.Fatalf("publish received build.artifact = %q; want %q", got, artifactDigest)
			}
		}
		return nil
	}

	// Provision memberships, git-edge service, and Git resource binding.
	invokeSDLC[api.MembershipGrantRequest, api.MembershipGrantResult](
		t, ctx, tenantAdminTr, "membership.grant", api.MembershipGrantRequest{
			ProjectID:   projectID,
			PrincipalID: "reviewer-1",
			Roles:       []string{"reviewer", "viewer"},
		}, nil, "grant-reviewer",
	)
	invokeSDLC[api.MembershipGrantRequest, api.MembershipGrantResult](
		t, ctx, tenantAdminTr, "membership.grant", api.MembershipGrantRequest{
			ProjectID:   projectID,
			PrincipalID: "operator-1",
			Roles:       []string{"operator", "viewer"},
		}, nil, "grant-operator",
	)
	gitSvcCreate := invokeSDLC[api.ServiceCreateRequest, api.ServiceCreateResult](
		t, ctx, adminTr, "service.create", api.ServiceCreateRequest{ProjectID: projectID, ServiceID: gitServiceID, Roles: []string{"viewer"}}, nil, "create-git-svc",
	)
	gitSvcCred := invokeSDLC[api.ServiceCredentialIssueRequest, api.ServiceCredentialIssueResult](
		t, ctx, adminTr, "service.credential.issue", api.ServiceCredentialIssueRequest{ServiceID: gitServiceID, TTLSeconds: 3600}, &gitSvcCreate.Version, "issue-git-svc",
	)
	if gitSvcCred.Token == nil {
		t.Fatal("git-edge service credential token is nil")
	}
	gitTr = newTransport(*gitSvcCred.Token)

	invokeSDLC[api.ResourceBindingRegisterRequest, api.ResourceBindingRegisterResult](
		t, ctx, adminTr, "resource.binding.register", api.ResourceBindingRegisterRequest{
			ProjectID:        projectID,
			BindingID:        gitResourceID,
			ResourceID:       gitResourceID,
			EnforcingService: gitServiceID,
			TrustedOrigins:   []string{"https://git.example.invalid"},
			Operations:       []string{"git.read", "git.ref.update"},
			ReportableEvents: []string{"git.ref.updated"},
		}, nil, "bind-git-shop",
	)

	// Apply starter pipelines (server expands built-in kodema/*@v1 uses:).
	applyPipeline := func(name, rel string) string {
		res := invokeSDLC[api.PipelineApplyRequest, api.PipelineApplyResult](
			t, ctx, adminTr, "pipeline.apply", api.PipelineApplyRequest{
				ProjectID: projectID,
				Name:      name,
				YAML:      readExample(t, rel),
			}, nil, "apply-"+name,
		)
		return res.PipelineID
	}
	for _, name := range []string{"coding-build", "coding-verify", "coding-delivery", "coding-service", "pattern-c-backend", "pattern-c-frontend"} {
		dir := "sdlc/"
		if name == "coding-service" || strings.HasPrefix(name, "pattern-c-") {
			dir = "agentic-sdlc/"
		}
		if applyPipeline(name, dir+name+".yaml") == "" {
			t.Fatalf("missing applied ID: %s", name)
		}
	}
	implID := applyPipeline("implement", "sdlc/implement.yaml")
	verifyMergeID := applyPipeline("verify-and-merge", "sdlc/verify-and-merge.yaml")
	buildPublishID := applyPipeline("build-and-publish", "sdlc/build-and-publish.yaml")

	// Stage 1: Implement (`completes_thread: false`).
	stage1 := invokeSDLC[api.ThreadCreateAndStartRequest, api.ThreadCreateAndStartResult](
		t, ctx, adminTr, "thread.create_and_start", api.ThreadCreateAndStartRequest{
			ProjectID:  projectID,
			Title:      "Starter 3-pipeline SDLC dry run",
			PipelineID: implID,
			Inputs: map[string]string{
				"repository": "shop",
			},
		}, nil, "start-stage-1",
	)
	exec1 := waitSDLCExecution(t, ctx, adminTr, stage1.ExecutionID, func(res api.ExecutionInspectResult) bool {
		return res.State == "succeeded"
	}, "stage 1 succeeded")
	implOut := exec1.Actions[0].Outputs

	taskAfter1 := waitSDLCThread(t, ctx, adminTr, stage1.ThreadID, "open")

	// Stage 2 (attempt 1): Revise decision keeps task open without operator alert.
	stage2v1 := invokeSDLC[api.ThreadStartRequest, api.ThreadStartResult](
		t, ctx, adminTr, "thread.start", api.ThreadStartRequest{
			ThreadID:   stage1.ThreadID,
			PipelineID: verifyMergeID,
			Inputs: map[string]string{
				"repository":    "shop",
				"resource_id":   gitResourceID,
				"branch":        implOut["branch"],
				"candidate":     implOut["candidate"],
				"summary_key":   implOut["summary_key"],
				"expected_base": baseSHA,
			},
		}, &taskAfter1.LifecycleVersion, "start-stage-2-v1",
	)
	const feedback = "Please add unit test coverage for edge cases."
	resolveSDLCRequest(t, ctx, adminTr, reviewerTr, stage2v1.ExecutionID, 1, "revise", feedback, nil, "resolve-revise")
	waitSDLCExecution(t, ctx, adminTr, stage2v1.ExecutionID, func(res api.ExecutionInspectResult) bool {
		return res.State == "failed"
	}, "stage 2 v1 revised")

	taskAfterRevise := waitSDLCThread(t, ctx, adminTr, stage1.ThreadID, "open")
	operatorInbox := invokeSDLC[api.ThreadInboxRequest, api.ThreadInboxResult](
		t, ctx, operatorTr, "thread.inbox", api.ThreadInboxRequest{ProjectID: projectID}, nil, "",
	)
	for _, item := range operatorInbox.Items {
		if item.Kind == "failed_thread" && item.ThreadID == stage1.ThreadID {
			t.Fatalf("operator inbox should not receive failed_thread after revise: %+v", item)
		}
	}

	// Stage 2 (attempt 2): Approve -> same-execution merge runs automatically.
	stage2v2 := invokeSDLC[api.ThreadStartRequest, api.ThreadStartResult](
		t, ctx, adminTr, "thread.start", api.ThreadStartRequest{
			ThreadID:   stage1.ThreadID,
			PipelineID: verifyMergeID,
			Inputs: map[string]string{
				"repository":    "shop",
				"resource_id":   gitResourceID,
				"branch":        implOut["branch"],
				"candidate":     candV2,
				"summary_key":   implOut["summary_key"],
				"expected_base": baseSHA,
			},
		}, &taskAfterRevise.LifecycleVersion, "start-stage-2-v2",
	)
	resolveSDLCRequest(t, ctx, adminTr, reviewerTr, stage2v2.ExecutionID, 1, "pass", "LGTM", map[string]string{"approved": "true"}, "resolve-pass")
	exec2 := waitSDLCExecution(t, ctx, adminTr, stage2v2.ExecutionID, func(res api.ExecutionInspectResult) bool {
		return res.State == "succeeded"
	}, "stage 2 v2 succeeded (verify + review + same-execution merge)")

	if !mergeVerifiedSameExecution {
		t.Fatal("same-execution merge action did not execute and verify approval")
	}
	if got := exec2.Actions[2].Outputs["commit"]; got != mergedSHA {
		t.Fatalf("stage 2 merge.commit = %q; want %q", got, mergedSHA)
	}
	taskAfter2 := waitSDLCThread(t, ctx, adminTr, stage1.ThreadID, "open")

	// Stage 3: Build once & publish immutable artifact (`completes_thread: true`).
	stage3 := invokeSDLC[api.ThreadStartRequest, api.ThreadStartResult](
		t, ctx, adminTr, "thread.start", api.ThreadStartRequest{
			ThreadID:   stage1.ThreadID,
			PipelineID: buildPublishID,
			Inputs: map[string]string{
				"repository": "shop",
				"commit":     exec2.Actions[2].Outputs["commit"],
			},
		}, &taskAfter2.LifecycleVersion, "start-stage-3",
	)
	exec3 := waitSDLCExecution(t, ctx, adminTr, stage3.ExecutionID, func(res api.ExecutionInspectResult) bool {
		return res.State == "succeeded"
	}, "stage 3 succeeded")
	if got := exec3.Actions[0].Outputs["artifact"]; got != artifactDigest {
		t.Fatalf("stage 3 build.artifact = %q; want %q", got, artifactDigest)
	}

	waitSDLCThread(t, ctx, adminTr, stage1.ThreadID, "done")
}
