package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"go.yaml.in/yaml/v3"
)

// Run the generated checkout and the authenticated tools/call scripts
// against real Git, relocating only the child mount point.
type codingSandbox struct {
	*fakeSandboxManager
	t                  *testing.T
	dir, origin, child string
}

func (s *codingSandbox) run(ctx context.Context, script string) (string, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", strings.ReplaceAll(script, "cd /workspace", "cd "+shellQuote(s.dir)))
	cmd.Env = append(os.Environ(), "KODEMA_GIT_URL="+s.origin, "KODEMA_EXECUTION="+s.child, "GIT_CONFIG_GLOBAL=/dev/null")
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("child: %w", err)
	}
	return string(out), nil
}

type startCapture struct {
	request api.PipelineStartRequest
	key     string
}

func (c *startCapture) Invoke(_ context.Context, inv api.Invocation) (api.Result, error) {
	switch inv.Operation {
	case OperationSecretWrite:
		return api.Result{Operation: inv.Operation, Body: []byte(`{"secret_id":"sandbox","name":"SANDBOX_TOKEN","version":1}`)}, nil
	case OperationPipelineStart:
		c.key = inv.Request.IdempotencyKey
		if err := json.Unmarshal(inv.Request.Input, &c.request); err != nil {
			return api.Result{}, err
		}
	}
	return api.Result{}, fmt.Errorf("stop at admission")
}

func TestCodingSandboxStartCarriesParent(t *testing.T) {
	c := &startCapture{}
	m, err := NewKodemaExecutionSandboxManager(KodemaExecutionSandboxConfig{TenantID: "tenant", ProjectID: "project", Handler: c})
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 40)
	parent := api.WorkAttempt{ExecutionID: "parent", ActionID: "producer", ExpectedActionVersion: 3}
	_, err = m.Acquire(t.Context(), SandboxRequest{ThreadID: "t1", ExecutionID: parent.ExecutionID, ActionID: parent.ActionID, Image: "agent:1", Repository: "app", BaseRef: sha, CheckoutCommit: sha, WorkAttempt: &parent, TrustedOrigins: []string{"https://git.example"}})
	if err == nil || c.key == "" || c.request.WorkAttempt == nil || *c.request.WorkAttempt != parent || c.request.ProjectID != "project" || !strings.Contains(string(c.request.YAML), sha) {
		t.Fatalf("child missing parent attempt: %v", err)
	}
}

func (s *codingSandbox) Acquire(ctx context.Context, req SandboxRequest) (SandboxLease, error) {
	if req.WorkAttempt == nil || *req.WorkAttempt != (api.WorkAttempt{ExecutionID: "e1", ActionID: "a1", ExpectedActionVersion: 3}) || len(req.Caches) != 0 {
		s.t.Fatalf("sandbox request %+v", req)
	}
	raw, err := BuildSandboxPipelineYAML(req, "SANDBOX_TOKEN")
	if err != nil {
		return SandboxLease{}, err
	}
	var pipeline struct{ Actions []struct{ Commands []string } }
	if err = yaml.Unmarshal(raw, &pipeline); err != nil {
		return SandboxLease{}, err
	}
	script, _, ok := strings.Cut(pipeline.Actions[0].Commands[0], "POD_IP=")
	if !ok || strings.Contains(script, "ls-remote") || !strings.Contains(script, req.CheckoutCommit) {
		s.t.Fatalf("unpinned script %s", script)
	}
	if _, err = s.run(ctx, script); err != nil {
		return SandboxLease{}, err
	}
	return s.fakeSandboxManager.Acquire(ctx, req)
}

func (s *codingSandbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Params struct {
			Name      string
			Arguments struct{ Command string }
		}
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Params.Name != "bash" || r.Header.Get("Authorization") != "Bearer sandbox-ephemeral-token" {
		w.WriteHeader(400)
		return
	}
	cmd := req.Params.Arguments.Command
	if strings.Contains(cmd, "'push'") && (!strings.Contains(cmd, "kodema.work=e1:a1:3") || !strings.Contains(cmd, "--force-with-lease=refs/heads/work/t1:'")) {
		s.t.Error("missing parent locator or absence lease")
	}
	out, err := s.run(r.Context(), cmd)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"result": map[string]any{"content": []map[string]string{{"type": "text", "text": "exit_code: 0\nstdout:\n" + out}}}})
}

func TestCodingSandboxParentAndCheckout(t *testing.T) {
	for _, child := range []string{"sbox-exec-1", "other"} {
		t.Run(child, func(t *testing.T) {
			f := newCodingFixture(t)
			s := &codingSandbox{fakeSandboxManager: &fakeSandboxManager{}, t: t, dir: t.TempDir(), origin: f.manager.remoteBaseURL, child: child}
			server := httptest.NewServer(s)
			defer server.Close()
			s.endpointURL = server.URL
			drv := &fakeDriver{name: "opencode", fn: func(ctx context.Context, r TurnRequest, _ func(TurnEvent)) (TurnResult, error) {
				if child == "other" || r.Workdir != "" || r.CheckoutCommit != f.w.BaseCommit || gitTest(t, s.dir, "rev-parse", "HEAD") != f.w.BaseCommit || !r.MCPServers["sandbox"].Enabled {
					t.Fatal("wrong sandbox tool binding")
				}
				return TurnResult{Text: "done"}, os.WriteFile(filepath.Join(s.dir, "fix"), []byte("ok"), 0600)
			}}
			a := f.adapter(t, drv)
			a.executionMode = ExecutionModeSandbox
			a.sandboxes = s
			a.sandbox = SandboxConfig{DefaultSandboxImage: "example.org/agent:1", DefaultSandboxCaches: []string{"cache"}}
			if err := a.RunOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(s.released) != 1 || len(f.resolves) != 1 {
				t.Fatalf("missing release or resolution: %+v", f.resolves)
			}
			if child == "other" {
				if f.resolves[0].Decision != "fail" {
					t.Fatal("wrong child accepted")
				}
				return
			}
			if f.resolves[0].Decision != "pass" || f.resolves[0].Outputs["sha"] != gitTest(t, f.remote, "rev-parse", f.w.WorkRef) {
				t.Fatalf("resolution %+v", f.resolves)
			}
			record, _, err := f.store.LoadAction(t.Context(), "tenant", "project", "e1", "a1")
			if err != nil || record.ChildID != child || record.Lease.WorkAttempt.ExecutionID != "e1" {
				t.Fatal("lost parent binding")
			}
		})
	}
}
