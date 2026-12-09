//go:build linux || darwin

package clientcmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/script"
)

// TestHelperKodemaStepCLI is re-executed by the temporary `kodema` wrapper
// script inside TestRenderBuiltinTemplatesExecuteRealStepCLI so rendered
// template commands run directly against Layer 1's real clientcmd CLI.
func TestHelperKodemaStepCLI(t *testing.T) {
	if os.Getenv("KODEMA_E2E_STEP_HELPER") != "1" {
		return
	}
	sep := -1
	for i, arg := range os.Args {
		if arg == "--" {
			sep = i
			break
		}
	}
	if sep < 0 {
		t.Fatalf("missing -- separator in helper args: %v", os.Args)
	}
	args := os.Args[sep+1:]
	code := Run(context.Background(), args, os.Stdout, os.Stderr, nil)
	os.Exit(code)
}

func TestRenderBuiltinTemplatesExecuteRealStepCLI(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git binary not available")
	}
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skip("/bin/sh not available")
	}

	isolateUserConfig(t)
	tmp := t.TempDir()

	// 1. Create a real local bare Git repository with push-option recording.
	gitBaseDir := filepath.Join(tmp, "git")
	bareRepo := filepath.Join(gitBaseDir, "demo")
	if err := os.MkdirAll(gitBaseDir, 0o755); err != nil {
		t.Fatalf("mkdir git base: %v", err)
	}
	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Kodema E2E",
			"GIT_AUTHOR_EMAIL=e2e@kodema.local",
			"GIT_COMMITTER_NAME=Kodema E2E",
			"GIT_COMMITTER_EMAIL=e2e@kodema.local",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v in %s failed: %v\n%s", args, dir, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGit(gitBaseDir, "init", "--bare", "demo")
	runGit(bareRepo, "config", "receive.advertisePushOptions", "true")

	pushOptsFile := filepath.Join(tmp, "push-options.txt")
	hookScript := fmt.Sprintf("#!/bin/sh\nset -eu\ncount=\"${GIT_PUSH_OPTION_COUNT:-0}\"\ni=0\nwhile [ \"$i\" -lt \"$count\" ]; do\n  eval \"val=\\$GIT_PUSH_OPTION_$i\"\n  printf '%%s\\n' \"$val\" >> %q\n  i=$((i + 1))\ndone\n", pushOptsFile)
	hookPath := filepath.Join(bareRepo, "hooks", "pre-receive")
	if err := os.WriteFile(hookPath, []byte(hookScript), 0o755); err != nil {
		t.Fatalf("write pre-receive hook: %v", err)
	}

	seedDir := filepath.Join(tmp, "seed")
	if err := os.MkdirAll(seedDir, 0o755); err != nil {
		t.Fatalf("mkdir seed: %v", err)
	}
	runGit(seedDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(seedDir, "README.md"), []byte("hello from main\n"), 0o644); err != nil {
		t.Fatalf("write README: %v", err)
	}
	runGit(seedDir, "add", "README.md")
	runGit(seedDir, "commit", "-m", "initial main commit")
	runGit(seedDir, "remote", "add", "origin", bareRepo)
	runGit(seedDir, "push", "-u", "origin", "refs/heads/main:refs/heads/main")

	// Create candidate work branch with a feature file, then advance main with a disjoint file so --rebase is exercised.
	runGit(seedDir, "checkout", "-b", "work/task-e2e")
	if err := os.WriteFile(filepath.Join(seedDir, "feature.txt"), []byte("feature payload\n"), 0o644); err != nil {
		t.Fatalf("write feature.txt: %v", err)
	}
	runGit(seedDir, "add", "feature.txt")
	runGit(seedDir, "commit", "-m", "add feature")
	candCommit := runGit(seedDir, "rev-parse", "HEAD")
	runGit(seedDir, "push", "origin", "HEAD:refs/heads/work/task-e2e")

	runGit(seedDir, "checkout", "main")
	if err := os.WriteFile(filepath.Join(seedDir, "main-only.txt"), []byte("main update\n"), 0o644); err != nil {
		t.Fatalf("write main-only.txt: %v", err)
	}
	runGit(seedDir, "add", "main-only.txt")
	runGit(seedDir, "commit", "-m", "advance main disjointly")
	runGit(seedDir, "push", "origin", "HEAD:refs/heads/main")

	// 2. Stand up an HTTP server implementing kv.put for real `kodema step capture`.
	var (
		kvMu    sync.Mutex
		kvStore = map[string][]byte{}
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/projects/proj-e2e/kv" {
			http.NotFound(w, r)
			return
		}
		var env api.Request
		if err := json.NewDecoder(r.Body).Decode(&env); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var req api.KVPutRequest
		if err := json.Unmarshal(env.Input, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, _, err := req.DecodeBytes()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(data)
		key := api.KVKeyPrefix + hex.EncodeToString(sum[:])
		kvMu.Lock()
		kvStore[key] = append([]byte(nil), data...)
		kvMu.Unlock()

		resBody, _ := json.Marshal(api.KVPutResult{
			Key:         key,
			ProjectID:   "proj-e2e",
			SizeBytes:   int64(len(data)),
			ContentType: req.ContentType,
			CreatedAt:   time.Now().UTC(),
		})
		w.Header().Set("Content-Type", api.MediaType)
		_ = json.NewEncoder(w).Encode(api.Result{
			Operation: "kv.put",
			Body:      resBody,
		})
	}))
	defer server.Close()

	tokenFile := filepath.Join(tmp, "token")
	if err := os.WriteFile(tokenFile, []byte("kodex.e2e-token"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	// 3. Render a templated pipeline using `kodema pipeline render` (Layer 2).
	sharedWorkdir := filepath.Join(tmp, "workspace", "repo")
	pipelineFile := filepath.Join(tmp, "e2e-pipeline.yaml")
	pipelineYAML := fmt.Sprintf(`inputs:
  - repository
actions:
  - name: code
    image: registry.example.com/kodema/base@sha256:1111111111111111111111111111111111111111111111111111111111111111
    outputs: [branch, commit]
    commands:
      - echo seed-placeholder
  - name: verify
    uses: kodema/verify-go@v1
    with:
      image: registry.example.com/kodema/golang@sha256:2222222222222222222222222222222222222222222222222222222222222222
      workdir: %q
      from: code
      depth: 1
      command: "cat feature.txt && echo E2E_VERIFY_OK"
      max_bytes: 4096
  - name: merge
    uses: kodema/merge-main@v1
    with:
      image: registry.example.com/kodema/git@sha256:3333333333333333333333333333333333333333333333333333333333333333
      workdir: %q
      from: code
      target_ref: refs/heads/main
      decision_id: dec_e2e_123
      rebase: true
`, sharedWorkdir, sharedWorkdir)
	if err := os.WriteFile(pipelineFile, []byte(pipelineYAML), 0o600); err != nil {
		t.Fatalf("write pipeline file: %v", err)
	}

	var renderOut, renderErr bytes.Buffer
	code := run(context.Background(), []string{"pipeline", "render", pipelineFile}, &renderOut, &renderErr, defaultCLIDeps())
	if code != 0 {
		t.Fatalf("kodema pipeline render exit=%d stderr=%q", code, renderErr.String())
	}
	decoded, err := pipeline.Decode(renderOut.Bytes(), pipeline.DefaultLimits)
	if err != nil {
		t.Fatalf("Decode rendered pipeline: %v\n%s", err, renderOut.String())
	}
	if len(decoded.Actions) != 3 {
		t.Fatalf("decoded actions len = %d; want 3", len(decoded.Actions))
	}

	// 4. Prepare a simulated /kodema root and a PATH wrapper invoking real `kodema step` via this test binary.
	kodemaRoot := filepath.Join(tmp, "kodema-root")
	for rel, content := range map[string]string{
		"inputs/repository":   "demo\n",
		"outputs/code/branch": "refs/heads/work/task-e2e\n",
		"outputs/code/commit": candCommit + "\n",
	} {
		full := filepath.Join(kodemaRoot, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	binDir := filepath.Join(tmp, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	wrapperPath := filepath.Join(binDir, "kodema")
	wrapper := fmt.Sprintf(`#!/bin/sh
set -eu
if [ "$1" = "step" ] && [ $# -ge 2 ]; then
  sub="$2"
  shift 2
  exec %q -test.run=^TestHelperKodemaStepCLI$ -- step "$sub" --root %q "$@"
fi
exec %q -test.run=^TestHelperKodemaStepCLI$ -- "$@"
`, os.Args[0], kodemaRoot, os.Args[0])
	if err := os.WriteFile(wrapperPath, []byte(wrapper), 0o755); err != nil {
		t.Fatalf("write wrapper: %v", err)
	}

	runRenderedAction := func(actionName string, actionEnv []definition.EnvVar, commands []string) string {
		t.Helper()
		renderedScript, err := script.Render(commands)
		if err != nil {
			t.Fatalf("script.Render(%q) failed: %v", actionName, err)
		}
		cmd := exec.Command("/bin/sh", "-c", renderedScript)
		env := append(os.Environ(),
			"KODEMA_E2E_STEP_HELPER=1",
			"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
			"KODEMA_GIT_URL=file://"+gitBaseDir,
			"KODEMA_URL="+server.URL,
			"KODEMA_CREDENTIAL_FILE="+tokenFile,
			"KODEMA_PROJECT=proj-e2e",
			"KODEMA_ACTION="+actionName,
			"KODEMA_CONFIG=",
			"KODEMA_CA_FILE=",
			"KODEMA_SESSION="+filepath.Join(tmp, "session.json"),
		)
		for _, ev := range actionEnv {
			env = append(env, string(ev.Name)+"="+ev.Value)
		}
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("rendered action %q failed: %v\nscript:\n%s\noutput:\n%s", actionName, err, renderedScript, string(out))
		}
		return string(out)
	}

	// 5. Execute `verify` (kodema/verify-go@v1) rendered commands end-to-end against real `kodema step`.
	verifyAct := decoded.Actions[1]
	verifyOut := runRenderedAction(string(verifyAct.Name), verifyAct.Container.Env, verifyAct.Container.Commands)
	if !strings.Contains(verifyOut, "feature payload") || !strings.Contains(verifyOut, "E2E_VERIFY_OK") {
		t.Fatalf("verify output missing expected lines:\n%s", verifyOut)
	}
	logKeyBytes, err := os.ReadFile(filepath.Join(kodemaRoot, "outputs", "verify", "test_log"))
	if err != nil {
		t.Fatalf("read verify test_log output: %v", err)
	}
	logKey := strings.TrimSpace(string(logKeyBytes))
	kvMu.Lock()
	capturedLog, ok := kvStore[logKey]
	kvMu.Unlock()
	if !ok {
		t.Fatalf("verify test_log key %q not found in KV store", logKey)
	}
	if !strings.Contains(string(capturedLog), "E2E_VERIFY_OK") {
		t.Fatalf("KV captured log = %q; want E2E_VERIFY_OK", string(capturedLog))
	}

	// 6. Execute `merge` (kodema/merge-main@v1) in the same shared shallow workdir against real `kodema step`.
	mergeAct := decoded.Actions[2]
	runRenderedAction(string(mergeAct.Name), mergeAct.Container.Env, mergeAct.Container.Commands)

	mergedCommitBytes, err := os.ReadFile(filepath.Join(kodemaRoot, "outputs", "merge", "commit"))
	if err != nil {
		t.Fatalf("read merge commit output: %v", err)
	}
	mergedCommit := strings.TrimSpace(string(mergedCommitBytes))
	bareMainHead := runGit(bareRepo, "rev-parse", "refs/heads/main")
	if mergedCommit != bareMainHead {
		t.Fatalf("merge commit output = %q; want bare refs/heads/main = %q", mergedCommit, bareMainHead)
	}
	// Verify both main-only.txt and feature.txt are present on rebased main.
	treeFiles := runGit(bareRepo, "ls-tree", "--name-only", "refs/heads/main")
	for _, want := range []string{"README.md", "main-only.txt", "feature.txt"} {
		if !strings.Contains(treeFiles, want) {
			t.Fatalf("rebased main tree missing %q; files:\n%s", want, treeFiles)
		}
	}
	pushOpts, err := os.ReadFile(pushOptsFile)
	if err != nil {
		t.Fatalf("read push options: %v", err)
	}
	if !strings.Contains(string(pushOpts), "kodema.decision_id=dec_e2e_123") {
		t.Fatalf("pre-receive push options = %q; want kodema.decision_id=dec_e2e_123", string(pushOpts))
	}
}
