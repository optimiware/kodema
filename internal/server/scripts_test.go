package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func TestHTTPRepositoryProvisioner_ScriptsCachingAndCollisions(t *testing.T) {
	ctx := context.Background()
	scope := tenancy.Scope{TenantID: "t-cache", ProjectID: "p-1"}
	actor := authorize.Principal{
		ID:      "prn-eng",
		Kind:    identity.KindHuman,
		Scope:   scope,
		Roles:   []tenancy.Role{tenancy.RoleEngineer},
		Enabled: true,
	}

	commitA := strings.Repeat("a", 40)
	commitB := strings.Repeat("b", 40)
	var exportHits atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != gitCompanionExportScriptsPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req gitCompanionExportScriptsRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !req.ResolveOnly {
			exportHits.Add(1)
		}
		makeFile := func(path, content string, exec bool) gitCompanionExportedScriptFile {
			f := gitCompanionExportedScriptFile{
				Path:       path,
				Size:       int64(len(content)),
				Executable: exec,
			}
			if !req.ResolveOnly {
				f.DataBase64 = base64.StdEncoding.EncodeToString([]byte(content))
			}
			return f
		}
		var resp gitCompanionExportScriptsResponse
		switch req.Repository {
		case "org/repo-a":
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitA,
				ResolvedPath: "bin",
				Files:        []gitCompanionExportedScriptFile{makeFile("deploy", "#!/bin/sh\necho a\n", true)},
			}
		case "org/repo-b":
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitB,
				ResolvedPath: "bin",
				Files:        []gitCompanionExportedScriptFile{makeFile("check", "#!/bin/sh\necho b\n", true)},
			}
		case "org/collide-same":
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitB,
				ResolvedPath: "bin",
				Files:        []gitCompanionExportedScriptFile{makeFile("deploy", "#!/bin/sh\necho dup\n", true)},
			}
		case "org/collide-dir":
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitB,
				ResolvedPath: "bin",
				Files:        []gitCompanionExportedScriptFile{makeFile("deploy/sub", "#!/bin/sh\necho sub\n", true)},
			}
		case "org/half-files-1", "org/half-files-2":
			files := make([]gitCompanionExportedScriptFile, 33)
			prefix := "a"
			if req.Repository == "org/half-files-2" {
				prefix = "b"
			}
			for i := range files {
				files[i] = makeFile(fmt.Sprintf("%s-%02d", prefix, i), "x", true)
			}
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitA,
				ResolvedPath: "bin",
				Files:        files,
			}
		case "org/half-bytes-1", "org/half-bytes-2":
			name := "part1"
			if req.Repository == "org/half-bytes-2" {
				name = "part2"
			}
			resp = gitCompanionExportScriptsResponse{
				Repository:   req.Repository,
				Commit:       commitA,
				ResolvedPath: "bin",
				Files:        []gitCompanionExportedScriptFile{makeFile(name, strings.Repeat("z", 300*1024), true)},
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("secret-token\n"), 0o600); err != nil {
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

	// 1. ResolveScripts pins commits and resolved paths.
	pinned, err := provisioner.ResolveScripts(ctx, scope, actor, []definition.ScriptMount{
		{Repository: "org/repo-a", Ref: "refs/heads/main"},
		{Repository: "org/repo-b", Ref: "refs/heads/main"},
	})
	if err != nil {
		t.Fatalf("ResolveScripts: %v", err)
	}
	if len(pinned) != 2 || pinned[0].Commit != commitA || pinned[0].Path != "bin" || pinned[1].Commit != commitB {
		t.Fatalf("pinned = %+v", pinned)
	}

	// 2. ExportScripts caches immutable (tenant, repo, commit, path) exports.
	files1, err := provisioner.ExportScripts(ctx, scope.TenantID, pinned)
	if err != nil {
		t.Fatalf("first ExportScripts: %v", err)
	}
	if len(files1) != 2 || files1[0].Path != "check" || files1[1].Path != "deploy" {
		t.Fatalf("files1 = %+v", files1)
	}
	if got := exportHits.Load(); got != 2 {
		t.Fatalf("export HTTP hits after first ExportScripts = %d; want 2", got)
	}

	// Mutating returned slice bytes must not corrupt cache.
	files1[0].Data[0] = 'X'

	files2, err := provisioner.ExportScripts(ctx, scope.TenantID, pinned)
	if err != nil {
		t.Fatalf("second ExportScripts: %v", err)
	}
	if got := exportHits.Load(); got != 2 {
		t.Fatalf("export HTTP hits after cached ExportScripts = %d; want 2 (cache hit)", got)
	}
	if string(files2[0].Data) != "#!/bin/sh\necho b\n" {
		t.Fatalf("cached script data was corrupted: %q", files2[0].Data)
	}

	// 3. Cross-repo filename collision refused at admission time.
	_, err = provisioner.ResolveScripts(ctx, scope, actor, []definition.ScriptMount{
		{Repository: "org/repo-a", Ref: "refs/heads/main"},
		{Repository: "org/collide-same", Ref: "refs/heads/main"},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("same-filename collision = (%v, %q); want invalid_input", err, class)
	}

	// 4. Cross-repo file-vs-directory collision refused at admission time.
	_, err = provisioner.ResolveScripts(ctx, scope, actor, []definition.ScriptMount{
		{Repository: "org/repo-a", Ref: "refs/heads/main"},
		{Repository: "org/collide-dir", Ref: "refs/heads/main"},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("file/dir collision = (%v, %q); want invalid_input", err, class)
	}

	// 5. Aggregate > 64 files across two mounts refused at admission time.
	_, err = provisioner.ResolveScripts(ctx, scope, actor, []definition.ScriptMount{
		{Repository: "org/half-files-1", Ref: "refs/heads/main"},
		{Repository: "org/half-files-2", Ref: "refs/heads/main"},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("aggregate >64 files = (%v, %q); want invalid_input", err, class)
	}

	// 6. Aggregate > 512 KiB across two mounts refused at admission time.
	_, err = provisioner.ResolveScripts(ctx, scope, actor, []definition.ScriptMount{
		{Repository: "org/half-bytes-1", Ref: "refs/heads/main"},
		{Repository: "org/half-bytes-2", Ref: "refs/heads/main"},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("aggregate >512 KiB = (%v, %q); want invalid_input", err, class)
	}

	// 7. ExportScripts refuses unpinned commit.
	_, err = provisioner.ExportScripts(ctx, id.TenantID("t-cache"), []definition.ScriptMount{
		{Repository: "org/repo-a", Ref: "refs/heads/main"},
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("unpinned ExportScripts = (%v, %q); want invalid_input", err, class)
	}

	// 8. ResolveScripts fails closed on disabled, unscoped, or cross-project actors.
	badActors := []struct {
		name  string
		actor authorize.Principal
	}{
		{
			name: "disabled",
			actor: authorize.Principal{
				ID:      "prn-disabled",
				Kind:    identity.KindHuman,
				Scope:   scope,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: false,
			},
		},
		{
			name: "empty-tenant",
			actor: authorize.Principal{
				ID:      "prn-unscoped",
				Kind:    identity.KindHuman,
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
		},
		{
			name: "other-project",
			actor: authorize.Principal{
				ID:      "prn-other-proj",
				Kind:    identity.KindHuman,
				Scope:   tenancy.Scope{TenantID: scope.TenantID, ProjectID: "p-other"},
				Roles:   []tenancy.Role{tenancy.RoleEngineer},
				Enabled: true,
			},
		},
	}
	for _, tc := range badActors {
		_, err = provisioner.ResolveScripts(ctx, scope, tc.actor, []definition.ScriptMount{
			{Repository: "org/repo-a", Ref: "refs/heads/main"},
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.Forbidden {
			t.Fatalf("ResolveScripts(%s actor) = (%v, %q); want forbidden", tc.name, err, class)
		}
	}
}
