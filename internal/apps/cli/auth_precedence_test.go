package cli_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/cli"
	"github.com/optimiware/kodema/internal/fault"
)

func TestResolveAuthPrecedenceAndShadowingDiagnostics(t *testing.T) {
	t.Run("rejects explicit --credential-file combined with --session", func(t *testing.T) {
		_, err := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
			ExplicitCredentialFile:  true,
			ExplicitSessionFile:     true,
			RejectBothExplicitFlags: true,
			CredentialFile:          "/tmp/cred",
			SessionFile:             "/tmp/sess.json",
		})
		if err == nil {
			t.Fatal("expected error when both --credential-file and --session are explicit")
		}
	})

	t.Run("explicit KODEMA_TOKEN wins over ambient KODEMA_CREDENTIAL_FILE and warns without leaking token", func(t *testing.T) {
		const secretTok = "kodsvc.svc1.supersecretvalue12345"
		dec, err := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
			EnvToken:          secretTok,
			EnvCredentialFile: "/home/u/.kodema/admin-token",
			CredentialFile:    "/home/u/.kodema/admin-token",
		})
		if err != nil {
			t.Fatalf("ResolveAuthPrecedence: %v", err)
		}
		if dec.Kind != cli.AuthEnvToken {
			t.Fatalf("Kind = %q; want env_token", dec.Kind)
		}
		if !strings.Contains(dec.Warning, "KODEMA_TOKEN") || !strings.Contains(dec.Warning, "KODEMA_CREDENTIAL_FILE") {
			t.Fatalf("Warning = %q; want shadowing diagnostic", dec.Warning)
		}
		if strings.Contains(dec.Warning, secretTok) {
			t.Fatalf("Warning leaked secret token: %q", dec.Warning)
		}
	})

	t.Run("ambient KODEMA_CREDENTIAL_FILE warns when shadowing a readable human session", func(t *testing.T) {
		dec, err := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
			CredentialFile:     "/home/u/.kodema/admin-token",
			EnvCredentialFile:  "/home/u/.kodema/admin-token",
			SessionFile:        "/home/u/.config/kodema/session.json",
			HasReadableSession: true,
		})
		if err != nil {
			t.Fatalf("ResolveAuthPrecedence: %v", err)
		}
		if dec.Kind != cli.AuthEnvCredentialFile {
			t.Fatalf("Kind = %q; want env_credential_file", dec.Kind)
		}
		if !strings.Contains(dec.Warning, "KODEMA_CREDENTIAL_FILE") || !strings.Contains(dec.Warning, "human session") {
			t.Fatalf("Warning = %q; want shadowing diagnostic", dec.Warning)
		}
	})

	t.Run("identical KODEMA_TOKEN and KODEMA_CREDENTIAL_FILE suppresses redundant cred-file warning", func(t *testing.T) {
		dec, err := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
			EnvToken:                      "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.sig",
			EnvCredentialFile:             "/home/u/.kodema/tenant-admin-token",
			EnvTokenMatchesCredentialFile: true,
			HasReadableSession:            false,
		})
		if err != nil {
			t.Fatalf("ResolveAuthPrecedence: %v", err)
		}
		if dec.Kind != cli.AuthEnvToken {
			t.Fatalf("Kind = %q; want env_token", dec.Kind)
		}
		if dec.Warning != "" {
			t.Fatalf("Warning = %q; want empty when KODEMA_TOKEN matches KODEMA_CREDENTIAL_FILE", dec.Warning)
		}
	})

	t.Run("identical KODEMA_TOKEN and KODEMA_CREDENTIAL_FILE still warns about saved human session", func(t *testing.T) {
		dec, err := cli.ResolveAuthPrecedence(cli.AuthPrecedenceInput{
			EnvToken:                      "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhZG1pbiJ9.sig",
			EnvCredentialFile:             "/home/u/.kodema/tenant-admin-token",
			EnvTokenMatchesCredentialFile: true,
			HasReadableSession:            true,
		})
		if err != nil {
			t.Fatalf("ResolveAuthPrecedence: %v", err)
		}
		if dec.Kind != cli.AuthEnvToken {
			t.Fatalf("Kind = %q; want env_token", dec.Kind)
		}
		if !strings.Contains(dec.Warning, "human session") || strings.Contains(dec.Warning, "KODEMA_CREDENTIAL_FILE") {
			t.Fatalf("Warning = %q; want human-session-only warning", dec.Warning)
		}
	})
}

func TestStaticTokenCredentialSourceBearerUsability(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name  string
		token string
	}{
		{"jwt admin token", "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJhZG1pbiIsIm9yZ19pZCI6InRlbmFudC1sb2NhbCJ9.signature"},
		{"service token", "kodsvc.svc-1.secretvalue"},
		{"execution token", "kodex.exec-1.signature"},
		{"trimmed whitespace", "  kodsvc.svc-2.secretvalue\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trimmed := strings.TrimSpace(tc.token)
			staticSource := cli.StaticTokenCredentialSource{Token: tc.token}
			fileSource := client.FileCredentialSource{
				Path:     "/fake/token",
				ReadFile: func(string) ([]byte, error) { return []byte(tc.token), nil },
			}

			gotHeader, err := client.Bearer(context.Background(), staticSource, now)
			if err != nil {
				t.Fatalf("client.Bearer(StaticTokenCredentialSource): %v", err)
			}
			wantHeader, err := client.Bearer(context.Background(), fileSource, now)
			if err != nil {
				t.Fatalf("client.Bearer(FileCredentialSource): %v", err)
			}
			if gotHeader != "Bearer "+trimmed || gotHeader != wantHeader {
				t.Fatalf("Bearer header = %q; want %q (FileCredentialSource=%q)", gotHeader, "Bearer "+trimmed, wantHeader)
			}
		})
	}

	t.Run("rejects empty, oversized, and canceled", func(t *testing.T) {
		assertUnauth := func(t *testing.T, label string, err error) {
			t.Helper()
			if class, ok := fault.ClassOf(err); !ok || class != fault.Unauthenticated {
				t.Fatalf("%s err = %v; want Unauthenticated", label, err)
			}
		}
		_, err := client.Bearer(context.Background(), cli.StaticTokenCredentialSource{Token: "   "}, now)
		assertUnauth(t, "empty token", err)

		oversized := strings.Repeat("a", api.MaxCredentialBytes+1)
		_, err = client.Bearer(context.Background(), cli.StaticTokenCredentialSource{Token: oversized}, now)
		assertUnauth(t, "oversized token", err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = client.Bearer(ctx, cli.StaticTokenCredentialSource{Token: "kodsvc.svc-1.ok"}, now)
		assertUnauth(t, "canceled ctx", err)
	})
}

func TestPhase5CLIErgonomicsInitNoUseApproveNoteAndTenantSecrets(t *testing.T) {
	t.Run("init --no-use creates project without mutating active context", func(t *testing.T) {
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "project.create":
				b, _ := json.Marshal(api.ProjectCreateResult{ProjectID: "kanban-lite", Version: 1})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "repository.create":
				b, _ := json.Marshal(api.RepositoryCreateResult{Name: "kanban-lite", DefaultBranch: "main"})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, out, errOut := testPorts(tr)
		fs := newFakeFS()
		ports.Files = fs
		cfg := testConfig()
		cfg.Output = cli.OutputTable
		code := cli.RunWithDeps(context.Background(), cfg, []string{"init", "kanban-lite", "--no-use"}, ports, cli.CommandDeps{
			ContextFile: "/tmp/test-context.json",
		})
		if code != cli.ExitSuccess {
			t.Fatalf("init --no-use exit = %d; stderr=%q", code, errOut.String())
		}
		if _, err := fs.ReadFile("/tmp/test-context.json"); err == nil {
			t.Fatal("init --no-use unexpectedly wrote active context file")
		}
		if !strings.Contains(out.String(), "active_project\t(unchanged)") {
			t.Fatalf("stdout = %q; want active_project unchanged", out.String())
		}
	})

	t.Run("approve --note sets decision note", func(t *testing.T) {
		var gotNote string
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			switch inv.Operation {
			case "execution.inspect":
				b, _ := json.Marshal(api.ExecutionInspectResult{
					ExecutionID: "exec-1", State: "running", Version: 3,
					Actions: []api.ExecutionAction{
						{Index: 0, ActionID: "act-1", Name: "review", Kind: "request", State: "running", Version: 1, Assignment: "role/reviewer"},
					},
				})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "execution.request.resolve":
				var req api.ExecutionRequestResolveRequest
				_ = json.Unmarshal(inv.Request.Input, &req)
				gotNote = req.Note
				b, _ := json.Marshal(api.ExecutionRequestResolveResult{ExecutionVersion: 4, ActionVersion: 2})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		ports, _, errOut := testPorts(tr)
		code := cli.Run(context.Background(), testConfig(), []string{"approve", "exec-1", "--note", "Looks solid"}, ports)
		if code != cli.ExitSuccess {
			t.Fatalf("approve --note exit = %d; stderr=%q", code, errOut.String())
		}
		if gotNote != "Looks solid" {
			t.Fatalf("resolve note = %q; want Looks solid", gotNote)
		}
	})

	t.Run("secret set/list/delete --tenant-wide omits project_id and refuses --project", func(t *testing.T) {
		var ops []api.Invocation
		tr := &scriptedTransport{respond: func(_ context.Context, _ int, inv api.Invocation) (api.Result, error) {
			ops = append(ops, inv)
			switch inv.Operation {
			case "secret.write":
				b, _ := json.Marshal(api.SecretWriteResult{SecretID: "sec-1", Name: "OPENCODE_API_KEY", Version: 1})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "secret.metadata.list":
				b, _ := json.Marshal(api.SecretMetadataListResult{Secrets: []api.SecretMetadataView{{SecretID: "sec-1", Name: "OPENCODE_API_KEY", Version: 1}}})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "secret.metadata.read":
				b, _ := json.Marshal(api.SecretMetadataReadResult{SecretID: "sec-1", Name: "OPENCODE_API_KEY", Version: 1})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			case "secret.delete":
				b, _ := json.Marshal(api.SecretDeleteResult{Version: 2})
				return api.Result{Operation: inv.Operation, Body: b}, nil
			default:
				t.Fatalf("unexpected op %s", inv.Operation)
				return api.Result{}, nil
			}
		}}
		cfg := testConfig()
		cfg.Project = "project-ambient"
		for _, argv := range [][]string{
			{"secret", "set", "OPENCODE_API_KEY", "sk-test", "--tenant-wide"},
			{"secret", "list", "--tenant-wide"},
			{"secret", "delete", "OPENCODE_API_KEY", "--tenant-wide"},
		} {
			ports, _, errOut := testPorts(tr)
			if code := cli.Run(context.Background(), cfg, argv, ports); code != cli.ExitSuccess {
				t.Fatalf("%v exit = %d; stderr=%q", argv, code, errOut.String())
			}
		}
		for _, inv := range ops {
			var m map[string]any
			_ = json.Unmarshal(inv.Request.Input, &m)
			if pid, _ := m["project_id"].(string); pid != "" {
				t.Fatalf("%s unexpectedly carried project_id=%q with --tenant-wide", inv.Operation, pid)
			}
		}
		ports, _, errOut := testPorts(tr)
		if code := cli.Run(context.Background(), cfg, []string{"secret", "set", "OPENCODE_API_KEY", "sk-test", "--tenant-wide", "--project", "p1"}, ports); code != cli.ExitUsage {
			t.Fatalf("expected ExitUsage when combining --tenant-wide and --project; got %d (%q)", code, errOut.String())
		}
	})
}
