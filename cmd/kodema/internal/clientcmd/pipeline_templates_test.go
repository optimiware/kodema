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
	"github.com/optimiware/kodema/internal/control/pipeline"
)

type templateTestRoundTripper func(*http.Request) (*http.Response, error)

func (fn templateTestRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func TestClientcmdPipelineTemplatesAndRenderOfflineAndApplyPreRender(t *testing.T) {
	isolateUserConfig(t)
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_SERVER_URL", "")
	t.Setenv("KODEMA_URL", "")
	t.Setenv("KODEMA_CA_FILE", "")
	t.Setenv("KODEMA_CREDENTIAL_FILE", "")

	// 1. `kodema pipeline templates` runs offline with no server/config.
	var out, errOut bytes.Buffer
	code := run(context.Background(), []string{"pipeline", "templates", "--output", "json"}, &out, &errOut, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline templates exit = %d; stderr=%q", code, errOut.String())
	}
	var listPayload struct {
		Templates []struct {
			Ref string `json:"ref"`
		} `json:"templates"`
	}
	if err := json.Unmarshal(out.Bytes(), &listPayload); err != nil {
		t.Fatalf("decode templates json: %v\n%s", err, out.String())
	}
	if len(listPayload.Templates) != 5 {
		t.Fatalf("templates len = %d; want 5", len(listPayload.Templates))
	}

	// 2. `kodema pipeline templates show kodema/verify-go@v1` runs offline.
	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{"pipeline", "templates", "show", "kodema/verify-go@v1"}, &out, &errOut, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline templates show exit = %d; stderr=%q", code, errOut.String())
	}
	if !strings.Contains(out.String(), "kodema/verify-go@v1") || !strings.Contains(out.String(), "kodema step capture") {
		t.Fatalf("unexpected template show output:\n%s", out.String())
	}

	// 3. `kodema pipeline render <file>` expands local ./ + built-in templates offline.
	workDir := t.TempDir()
	tplDir := filepath.Join(workDir, "templates")
	if err := os.MkdirAll(tplDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	localTpl := `kind: template
params:
  - name: image
    required: true
action:
  image: "{{ params.image }}"
  commands:
    - echo custom-local-step
`
	if err := os.WriteFile(filepath.Join(tplDir, "local.yaml"), []byte(localTpl), 0o600); err != nil {
		t.Fatalf("write local template: %v", err)
	}
	pipelineFile := filepath.Join(workDir, "ci.yaml")
	pipelineSrc := `actions:
  - name: custom
    uses: ./templates/local.yaml
    with:
      image: registry.example.com/kodema/base@sha256:1111111111111111111111111111111111111111111111111111111111111111
  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: registry.example.com/kodema/golang@sha256:2222222222222222222222222222222222222222222222222222222222222222
`
	if err := os.WriteFile(pipelineFile, []byte(pipelineSrc), 0o600); err != nil {
		t.Fatalf("write pipeline file: %v", err)
	}

	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{"pipeline", "render", pipelineFile}, &out, &errOut, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline render exit = %d; stderr=%q", code, errOut.String())
	}
	if strings.Contains(out.String(), "uses:") {
		t.Fatalf("rendered output still contains uses:\n%s", out.String())
	}
	decoded, err := pipeline.Decode(out.Bytes(), pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode rendered output: %v\n%s", err, out.String())
	}
	if len(decoded.Actions) != 2 || decoded.Actions[0].Name != "custom" || decoded.Actions[1].Name != "verify" {
		t.Fatalf("decoded actions = %+v", decoded.Actions)
	}

	// 4. `kodema pipeline apply <file>` pre-renders local ./ templates before HTTP upload.
	credFile := filepath.Join(t.TempDir(), "cred")
	if err := os.WriteFile(credFile, []byte("kodsvc.ci.token"), 0o600); err != nil {
		t.Fatalf("write cred: %v", err)
	}
	var uploadedBody []byte
	deps := defaultCLIDeps()
	deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		uploadedBody = body
		respPayload, _ := json.Marshal(api.Result{
			Operation: "pipeline.apply",
			Body:      json.RawMessage(`{"pipeline_id":"pipe-1","version":1}`),
		})
		return &http.Response{
			StatusCode: api.HTTPStatusSuccess,
			Header:     http.Header{"Content-Type": []string{api.MediaType}},
			Body:       io.NopCloser(bytes.NewReader(respPayload)),
		}, nil
	})
	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{
		"--server", "https://kodema.example.com",
		"--credential-file", credFile,
		"--project", "shop",
		"pipeline", "apply", pipelineFile,
	}, &out, &errOut, deps)
	if code != 0 {
		t.Fatalf("kodema pipeline apply exit = %d; stderr=%q", code, errOut.String())
	}
	var applyEnvelope struct {
		Input struct {
			YAML []byte `json:"yaml"`
		} `json:"input"`
	}
	if err := json.Unmarshal(uploadedBody, &applyEnvelope); err != nil {
		t.Fatalf("decode uploaded body: %v\n%s", err, string(uploadedBody))
	}
	if len(applyEnvelope.Input.YAML) == 0 {
		t.Fatalf("uploaded YAML is empty: %s", string(uploadedBody))
	}
	if bytes.Contains(applyEnvelope.Input.YAML, []byte("uses:")) {
		t.Fatalf("uploaded YAML still contains uses:\n%s", applyEnvelope.Input.YAML)
	}
	if _, err := pipeline.Decode(applyEnvelope.Input.YAML, pipeline.DefaultLimits); err != nil {
		t.Fatalf("uploaded YAML did not decode: %v", err)
	}

	// 5. `kodema run <file> --detach` pre-renders local ./ templates before pipeline.start.
	var runUploadedBody []byte
	deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		runUploadedBody = body
		respPayload, _ := json.Marshal(api.Result{
			Operation: "pipeline.start",
			Body:      json.RawMessage(`{"execution_id":"exec-tpl-1","version":1}`),
		})
		return &http.Response{
			StatusCode: api.HTTPStatusSuccess,
			Header:     http.Header{"Content-Type": []string{api.MediaType}},
			Body:       io.NopCloser(bytes.NewReader(respPayload)),
		}, nil
	})
	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{
		"--server", "https://kodema.example.com",
		"--credential-file", credFile,
		"--project", "shop",
		"run", "--detach", pipelineFile,
	}, &out, &errOut, deps)
	if code != 0 {
		t.Fatalf("kodema run exit = %d; stderr=%q", code, errOut.String())
	}
	var startEnvelope struct {
		Input api.PipelineStartRequest `json:"input"`
	}
	if err := json.Unmarshal(runUploadedBody, &startEnvelope); err != nil {
		t.Fatalf("decode run uploaded body: %v\n%s", err, string(runUploadedBody))
	}
	if len(startEnvelope.Input.YAML) == 0 || bytes.Contains(startEnvelope.Input.YAML, []byte("uses:")) {
		t.Fatalf("kodema run uploaded unexpanded YAML:\n%s", startEnvelope.Input.YAML)
	}
	if _, err := pipeline.Decode(startEnvelope.Input.YAML, pipeline.DefaultLimits); err != nil {
		t.Fatalf("kodema run uploaded YAML did not decode: %v", err)
	}

	// 6. Multi-file `kodema pipeline apply <dir>` applies both plain and templated
	// pipelines cleanly while ignoring local templates stored in a subdirectory.
	plainFile := filepath.Join(workDir, "plain.yaml")
	plainSrc := "# plain pipeline\nactions:\n  - name: hello\n    image: registry.example.com/kodema/base@sha256:1111111111111111111111111111111111111111111111111111111111111111\n    commands:\n      - echo hello\n"
	if err := os.WriteFile(plainFile, []byte(plainSrc), 0o600); err != nil {
		t.Fatalf("write plain.yaml: %v", err)
	}
	applied := make(map[string][]byte)
	deps.httpTransport = templateTestRoundTripper(func(req *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(req.Body)
		var env struct {
			Input struct {
				Name string `json:"name"`
				YAML []byte `json:"yaml"`
			} `json:"input"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			t.Fatalf("decode multi-apply body: %v", err)
		}
		applied[env.Input.Name] = env.Input.YAML
		respPayload, _ := json.Marshal(api.Result{
			Operation: "pipeline.apply",
			Body:      json.RawMessage(`{"pipeline_id":"pipe-dir","version":1}`),
		})
		return &http.Response{
			StatusCode: api.HTTPStatusSuccess,
			Header:     http.Header{"Content-Type": []string{api.MediaType}},
			Body:       io.NopCloser(bytes.NewReader(respPayload)),
		}, nil
	})
	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{
		"--server", "https://kodema.example.com",
		"--credential-file", credFile,
		"--project", "shop",
		"pipeline", "apply", workDir,
	}, &out, &errOut, deps)
	if code != 0 {
		t.Fatalf("kodema pipeline apply <dir> exit = %d; stderr=%q", code, errOut.String())
	}
	if len(applied) != 2 {
		t.Fatalf("applied pipelines = %d (%v); want 2 (ci, plain)", len(applied), applied)
	}
	if string(applied["plain"]) != plainSrc {
		t.Fatalf("plain pipeline bytes were altered:\ngot:  %q\nwant: %q", string(applied["plain"]), plainSrc)
	}
	if bytes.Contains(applied["ci"], []byte("uses:")) {
		t.Fatalf("ci pipeline in dir apply still contains uses:\n%s", applied["ci"])
	}
	if _, err := pipeline.Decode(applied["ci"], pipeline.DefaultLimits); err != nil {
		t.Fatalf("ci pipeline in dir apply failed Decode: %v", err)
	}
}

func TestClientcmdPipelineInitOfflineAndRenderRoundTrip(t *testing.T) {
	isolateUserConfig(t)
	t.Setenv("KODEMA_SERVER", "")
	t.Setenv("KODEMA_SERVER_URL", "")
	t.Setenv("KODEMA_URL", "")
	t.Setenv("KODEMA_CA_FILE", "")
	t.Setenv("KODEMA_CREDENTIAL_FILE", "")
	t.Setenv("KODEMA_PROJECT", "")
	t.Setenv("KODEMA_DEFAULT_PROJECT", "")

	// 1. Run `kodema pipeline init` 100% offline with --project and --branch.
	destDir := filepath.Join(t.TempDir(), "sdlc")
	var out, errOut bytes.Buffer
	code := run(context.Background(), []string{
		"pipeline", "init",
		"--dir", destDir,
		"--project", "shop",
		"--branch", "main",
		"--output", "json",
	}, &out, &errOut, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline init exit = %d; stderr=%q", code, errOut.String())
	}
	var initRes struct {
		Dir        string   `json:"dir"`
		Project    string   `json:"project"`
		Repository string   `json:"repository"`
		ResourceID string   `json:"resource_id"`
		TargetRef  string   `json:"target_ref"`
		Files      []string `json:"files"`
	}
	if err := json.Unmarshal(out.Bytes(), &initRes); err != nil {
		t.Fatalf("decode init json: %v\n%s", err, out.String())
	}
	if initRes.Project != "shop" || initRes.Repository != "shop" || initRes.ResourceID != "git-shop" ||
		initRes.TargetRef != "refs/heads/main" || len(initRes.Files) != 7 {
		t.Fatalf("unexpected init json: %+v", initRes)
	}

	// 2. Render every generated YAML file offline with `kodema pipeline render`
	// and verify each decodes cleanly with zero remaining `uses:`.
	for _, name := range []string{"coding-build.yaml", "coding-verify.yaml", "coding-delivery.yaml", "implement.yaml", "verify-and-merge.yaml", "build-and-publish.yaml"} {
		out.Reset()
		errOut.Reset()
		code = run(context.Background(), []string{"pipeline", "render", filepath.Join(destDir, name)}, &out, &errOut, defaultCLIDeps())
		if code != 0 {
			t.Fatalf("kodema pipeline render %s exit = %d; stderr=%q", name, code, errOut.String())
		}
		if bytes.Contains(out.Bytes(), []byte("uses:")) {
			t.Fatalf("rendered %s still contains uses:\n%s", name, out.String())
		}
		if _, err := pipeline.Decode(out.Bytes(), pipeline.DefaultLimits); err != nil {
			t.Fatalf("rendered %s failed pipeline.Decode: %v", name, err)
		}
	}

	// 3. Respect active `kodema use <project>` offline when --project is omitted.
	ctxDir := t.TempDir()
	ctxFile := filepath.Join(ctxDir, "context.json")
	if err := os.WriteFile(ctxFile, []byte(`{"project":"billing"}`), 0o600); err != nil {
		t.Fatalf("write context.json: %v", err)
	}
	t.Setenv("KODEMA_CONTEXT_FILE", ctxFile)
	destDir2 := filepath.Join(t.TempDir(), "billing-sdlc")
	out.Reset()
	errOut.Reset()
	code = run(context.Background(), []string{
		"pipeline", "init",
		"--dir", destDir2,
		"--output", "json",
	}, &out, &errOut, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline init (kodema use) exit = %d; stderr=%q", code, errOut.String())
	}
	var initRes2 struct {
		Project    string `json:"project"`
		Repository string `json:"repository"`
		ResourceID string `json:"resource_id"`
	}
	if err := json.Unmarshal(out.Bytes(), &initRes2); err != nil {
		t.Fatalf("decode init2 json: %v\n%s", err, out.String())
	}
	if initRes2.Project != "billing" || initRes2.Repository != "billing" || initRes2.ResourceID != "git-billing" {
		t.Fatalf("kodema use defaults = %+v; want billing/billing/git-billing", initRes2)
	}
}
