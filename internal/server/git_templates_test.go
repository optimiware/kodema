package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestHTTPRepositoryProvisionerFetchGitTemplate(t *testing.T) {
	ctx := context.Background()
	const token = "tpl-provision-secret"
	sha := strings.Repeat("a", 40)
	validBody := []byte("kind: template\naction:\n  image: img:1\n  commands: [echo ok]\n")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != gitCompanionExportTemplatePath {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var req gitCompanionExportTemplateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch req.Path {
		case "ok.yaml":
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    req.Repository,
				Commit:        sha,
				Path:          req.Path,
				Size:          int64(len(validBody)),
				ContentBase64: base64.StdEncoding.EncodeToString(validBody),
			})
		case "bad-sha.yaml":
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    req.Repository,
				Commit:        "not-a-sha",
				Path:          req.Path,
				Size:          int64(len(validBody)),
				ContentBase64: base64.StdEncoding.EncodeToString(validBody),
			})
		case "bad-b64.yaml":
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    req.Repository,
				Commit:        sha,
				Path:          req.Path,
				Size:          4,
				ContentBase64: "!!!not-base64!!!",
			})
		case "oversize.yaml":
			big := strings.Repeat("a", pipeline.MaxGitTemplateBytes+1)
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    req.Repository,
				Commit:        sha,
				Path:          req.Path,
				Size:          int64(len(big)),
				ContentBase64: base64.StdEncoding.EncodeToString([]byte(big)),
			})
		case "denied.yaml":
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(api.Error{Code: api.CodeForbidden, Message: "read denied"})
		case "wrong-repo.yaml":
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    "other/repo",
				Commit:        sha,
				Path:          req.Path,
				Size:          int64(len(validBody)),
				ContentBase64: base64.StdEncoding.EncodeToString(validBody),
			})
		case "wrong-path.yaml":
			_ = json.NewEncoder(w).Encode(gitCompanionExportTemplateResponse{
				Repository:    req.Repository,
				Commit:        sha,
				Path:          "other.yaml",
				Size:          int64(len(validBody)),
				ContentBase64: base64.StdEncoding.EncodeToString(validBody),
			})
		default:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(api.Error{Code: api.CodeNotFound, Message: "not found"})
		}
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	provisioner, err := newHTTPRepositoryProvisioner(Config{
		GitCompanion: &GitCompanionConfig{
			AdminURL:  srv.URL,
			TokenFile: tokenFile,
		},
	})
	if err != nil {
		t.Fatalf("newHTTPRepositoryProvisioner: %v", err)
	}
	defer func() { _ = provisioner.Close(ctx) }()

	scope := tenancy.Scope{TenantID: id.TenantID("t-1"), ProjectID: id.ProjectID("p-1")}
	actor := authorize.Principal{
		ID:      id.PrincipalID("u-eng"),
		Kind:    identity.KindHuman,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
	}

	// 1. Valid fetch.
	res, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
		Repository: "platform/templates",
		Path:       "ok.yaml",
		Ref:        "v1",
	})
	if err != nil {
		t.Fatalf("FetchGitTemplate ok: %v", err)
	}
	if res.ResolvedSHA != sha || string(res.Content) != string(validBody) {
		t.Fatalf("FetchGitTemplate ok = %+v", res)
	}

	// 2. Invalid SHA fails closed.
	if _, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
		Repository: "platform/templates", Path: "bad-sha.yaml", Ref: "v1",
	}); err == nil {
		t.Fatal("bad-sha succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
		t.Fatalf("bad-sha class = %q; want dependency_unavailable", class)
	}

	// 3. Bad base64 fails closed.
	if _, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
		Repository: "platform/templates", Path: "bad-b64.yaml", Ref: "v1",
	}); err == nil {
		t.Fatal("bad-b64 succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
		t.Fatalf("bad-b64 class = %q; want dependency_unavailable", class)
	}

	// 4. Oversize (>64KiB) fails with invalid_input.
	if _, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
		Repository: "platform/templates", Path: "oversize.yaml", Ref: "v1",
	}); err == nil {
		t.Fatal("oversize succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.InvalidInput {
		t.Fatalf("oversize class = %q; want invalid_input", class)
	}

	// 5. Forbidden propagates.
	if _, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
		Repository: "platform/templates", Path: "denied.yaml", Ref: "v1",
	}); err == nil {
		t.Fatal("denied succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.Forbidden {
		t.Fatalf("denied class = %q; want forbidden", class)
	}

	// 6. Disabled actor fails closed before HTTP call.
	disabled := actor
	disabled.Enabled = false
	if _, err := provisioner.FetchGitTemplate(ctx, scope, disabled, pipeline.GitTemplateRequest{
		Repository: "platform/templates", Path: "ok.yaml", Ref: "v1",
	}); err == nil {
		t.Fatal("disabled actor succeeded")
	} else if class, _ := fault.ClassOf(err); class != fault.Forbidden {
		t.Fatalf("disabled actor class = %q; want forbidden", class)
	}

	// 7. Response repository/path echo mismatch fails closed.
	for _, p := range []string{"wrong-repo.yaml", "wrong-path.yaml"} {
		if _, err := provisioner.FetchGitTemplate(ctx, scope, actor, pipeline.GitTemplateRequest{
			Repository: "platform/templates", Path: p, Ref: "v1",
		}); err == nil {
			t.Fatalf("%s succeeded", p)
		} else if class, _ := fault.ClassOf(err); class != fault.DependencyUnavailable {
			t.Fatalf("%s class = %q; want dependency_unavailable", p, class)
		}
	}
}
