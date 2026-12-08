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

	// 4. `kodema member list` MUST NOT inherit `kodema use` or `KODEMA_PROJECT`, even with both set.
	t.Setenv("KODEMA_PROJECT", "env-proj")
	code, _, errOut = runCmd(t,
		"--server", server.URL,
		"--credential-file", credFile,
		"member", "list",
	)
	if code != 2 {
		t.Fatalf("member list without explicit --project exit=%d stderr=%q; want 2", code, errOut)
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
	if got := requests[len(requests)-2].Path; got != "/api/v1/projects/explicit-hoisted/memberships" {
		t.Fatalf("hoisted member list path = %q", got)
	}
	if got := requests[len(requests)-1].Path; got != "/api/v1/projects/explicit-short/memberships" {
		t.Fatalf("-p member list path = %q", got)
	}
}
