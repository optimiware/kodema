package clientcmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
)

func TestClientcmdGitTemplatesRenderApplyAndRunWiring(t *testing.T) {
	isolateUserConfig(t)
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_SERVER_URL", "")
	t.Setenv("KODEMA_URL", "")
	t.Setenv("KODEMA_CA_FILE", "")
	t.Setenv("KODEMA_CREDENTIAL_FILE", "")
	t.Setenv("KODEMA_PROJECT", "")
	t.Setenv("KODEMA_DEFAULT_PROJECT", "")

	workDir := t.TempDir()
	localWrapper := `kind: template
params:
  - name: target
    required: true
action:
  uses: git://platform/templates//ci/deploy.yaml@v1
  with:
    target: "{{ params.target }}"
`
	if err := os.WriteFile(filepath.Join(workDir, "wrapper.yaml"), []byte(localWrapper), 0o600); err != nil {
		t.Fatal(err)
	}
	offlineFile := filepath.Join(workDir, "offline.yaml")
	offlineSrc := `actions:
  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: registry.example.com/kodema/golang@sha256:1111111111111111111111111111111111111111111111111111111111111111
`
	if err := os.WriteFile(offlineFile, []byte(offlineSrc), 0o600); err != nil {
		t.Fatal(err)
	}
	mixedFile := filepath.Join(workDir, "mixed.yaml")
	mixedSrc := `actions:
  - name: deploy
    uses: ./wrapper.yaml
    with:
      target: prod
`
	if err := os.WriteFile(mixedFile, []byte(mixedSrc), 0o600); err != nil {
		t.Fatal(err)
	}

	credFile := filepath.Join(t.TempDir(), "cred")
	if err := os.WriteFile(credFile, []byte("kodsvc.ci.token"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Offline-only file renders locally with ZERO HTTP requests even when --server is set.
	{
		httpHits := 0
		deps := defaultCLIDeps()
		deps.httpTransport = templateTestRoundTripper(func(*http.Request) (*http.Response, error) {
			httpHits++
			t.Fatalf("unexpected HTTP request for offline-only pipeline render")
			return nil, nil
		})
		var out, errOut bytes.Buffer
		code := run(context.Background(), []string{
			"--server", "https://kodema.example.com",
			"--credential-file", credFile,
			"--project", "proj-1",
			"pipeline", "render", offlineFile,
		}, &out, &errOut, deps)
		if code != 0 {
			t.Fatalf("offline pipeline render exit = %d; stderr=%q", code, errOut.String())
		}
		if httpHits != 0 {
			t.Fatalf("offline render made %d HTTP hits; want 0", httpHits)
		}
		if strings.Contains(out.String(), "uses:") || !strings.Contains(out.String(), "name: verify") {
			t.Fatalf("unexpected offline render output:\n%s", out.String())
		}
	}

	// 2. Mixed local ./ wrapper -> git:// fails cleanly when no server is configured.
	{
		var out, errOut bytes.Buffer
		code := run(context.Background(), []string{"pipeline", "render", mixedFile}, &out, &errOut, defaultCLIDeps())
		if code == 0 {
			t.Fatalf("git:// render without server succeeded:\n%s", out.String())
		}
		if !strings.Contains(errOut.String(), "git://") || !strings.Contains(errOut.String(), "--server") {
			t.Fatalf("stderr = %q; want actionable server/project message", errOut.String())
		}
	}

	// 3. Mixed local ./ wrapper -> git:// expands ./wrapper.yaml locally and calls
	// POST /api/v1/projects/proj-1/pipelines/render with git://-only YAML.
	{
		const serverFlatYAML = "actions:\n  - name: deploy\n    image: registry.example.com/tools:1\n    commands:\n      - deploy prod\n"
		var capturedPath string
		var capturedReq api.PipelineRenderRequest
		deps := defaultCLIDeps()
		deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
			capturedPath = req.URL.Path
			raw, _ := io.ReadAll(req.Body)
			if err := json.Unmarshal(raw, &capturedReq); err != nil {
				t.Fatalf("decode render request: %v (%s)", err, raw)
			}
			respBytes, _ := json.Marshal(api.PipelineRenderResult{YAML: []byte(serverFlatYAML)})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.MediaType}},
				Body:       io.NopCloser(bytes.NewReader(respBytes)),
			}, nil
		})
		var out, errOut bytes.Buffer
		code := run(context.Background(), []string{
			"--server", "https://kodema.example.com",
			"--credential-file", credFile,
			"pipeline", "render", mixedFile, "--project", "proj-1",
		}, &out, &errOut, deps)
		if code != 0 {
			t.Fatalf("git:// pipeline render exit = %d; stderr=%q", code, errOut.String())
		}
		if capturedPath != "/api/v1/projects/proj-1/pipelines/render" {
			t.Fatalf("render path = %q; want /api/v1/projects/proj-1/pipelines/render", capturedPath)
		}
		if strings.Contains(string(capturedReq.YAML), "./wrapper.yaml") {
			t.Fatalf("server render received unexpanded local wrapper:\n%s", capturedReq.YAML)
		}
		if !strings.Contains(string(capturedReq.YAML), "git://platform/templates//ci/deploy.yaml@v1") || !strings.Contains(string(capturedReq.YAML), "target: prod") {
			t.Fatalf("server render payload missing expanded git:// action:\n%s", capturedReq.YAML)
		}
		if out.String() != serverFlatYAML {
			t.Fatalf("stdout = %q; want %q", out.String(), serverFlatYAML)
		}
	}

	// 4. `kodema pipeline apply` expands local ./ wrapper and sends git:// YAML to pipeline.apply.
	{
		var uploadedYAML []byte
		deps := defaultCLIDeps()
		deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(req.Body)
			var env api.Request
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			var applyReq api.PipelineApplyRequest
			if err := json.Unmarshal(env.Input, &applyReq); err != nil {
				t.Fatalf("decode apply input: %v", err)
			}
			uploadedYAML = applyReq.YAML
			resBody, _ := json.Marshal(api.PipelineApplyResult{PipelineID: "pipe-git-1", Version: 1})
			resEnv, _ := json.Marshal(api.Result{Operation: "pipeline.apply", Body: resBody})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.MediaType}},
				Body:       io.NopCloser(bytes.NewReader(resEnv)),
			}, nil
		})
		var out, errOut bytes.Buffer
		code := run(context.Background(), []string{
			"--server", "https://kodema.example.com",
			"--credential-file", credFile,
			"--project", "proj-1",
			"pipeline", "apply", mixedFile,
		}, &out, &errOut, deps)
		if code != 0 {
			t.Fatalf("pipeline apply exit = %d; stderr=%q", code, errOut.String())
		}
		if strings.Contains(string(uploadedYAML), "./wrapper.yaml") || !strings.Contains(string(uploadedYAML), "git://platform/templates//ci/deploy.yaml@v1") {
			t.Fatalf("pipeline apply uploaded unexpected YAML:\n%s", uploadedYAML)
		}
	}

	// 5. `kodema run --detach` expands local ./ wrapper and sends git:// YAML to pipeline.start.
	{
		var uploadedYAML []byte
		deps := defaultCLIDeps()
		deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(req.Body)
			var env api.Request
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			var startReq api.PipelineStartRequest
			if err := json.Unmarshal(env.Input, &startReq); err != nil {
				t.Fatalf("decode start input: %v", err)
			}
			uploadedYAML = startReq.YAML
			resBody, _ := json.Marshal(api.PipelineStartResult{ExecutionID: "exec-git-1", Version: 1})
			resEnv, _ := json.Marshal(api.Result{Operation: "pipeline.start", Body: resBody})
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{api.MediaType}},
				Body:       io.NopCloser(bytes.NewReader(resEnv)),
			}, nil
		})
		var out, errOut bytes.Buffer
		code := run(context.Background(), []string{
			"--server", "https://kodema.example.com",
			"--credential-file", credFile,
			"--project", "proj-1",
			"run", mixedFile, "--detach",
		}, &out, &errOut, deps)
		if code != 0 {
			t.Fatalf("kodema run exit = %d; stderr=%q", code, errOut.String())
		}
		if strings.Contains(string(uploadedYAML), "./wrapper.yaml") || !strings.Contains(string(uploadedYAML), "git://platform/templates//ci/deploy.yaml@v1") {
			t.Fatalf("kodema run uploaded unexpected YAML:\n%s", uploadedYAML)
		}
		if strings.TrimSpace(out.String()) != "exec-git-1" {
			t.Fatalf("kodema run --detach stdout = %q; want exec-git-1", out.String())
		}
	}
}
