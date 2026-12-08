package clientcmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/optimiware/kodema/api"
)

func TestClientcmdStepInAndCapturePreserveFlagsAndExitCode(t *testing.T) {
	emptyHome := t.TempDir()
	t.Setenv("HOME", emptyHome)
	t.Setenv("XDG_CONFIG_HOME", emptyHome)
	t.Setenv("KODEMA_CONFIG", "")
	t.Setenv("KODEMA_CA_FILE", "")
	t.Setenv("KODEMA_SESSION", filepath.Join(t.TempDir(), "session.json"))

	root := t.TempDir()
	// 1. step in with --default --output must NOT have --output hoisted as a global flag.
	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{"step", "in", "missing_key", "--default", "--output", "--root", root}, &out, &errOut, nil)
	if code != 0 {
		t.Fatalf("step in exit=%d stderr=%q", code, errOut.String())
	}
	if out.String() != "--output" {
		t.Fatalf("step in out=%q; want %q", out.String(), "--output")
	}

	// 2. step capture through clientcmd preserves exact non-zero child exit code 17 and uploads KV.
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("kodex.test-token"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/projects/proj-1/kv":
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
			resBody, _ := json.Marshal(api.KVPutResult{
				Key:         key,
				ProjectID:   "proj-1",
				SizeBytes:   int64(len(data)),
				ContentType: req.ContentType,
				CreatedAt:   time.Now().UTC(),
			})
			w.Header().Set("Content-Type", api.MediaType)
			_ = json.NewEncoder(w).Encode(api.Result{
				Operation: "kv.put",
				Body:      resBody,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	t.Setenv("KODEMA_URL", server.URL)
	t.Setenv("KODEMA_CREDENTIAL_FILE", tokenFile)
	t.Setenv("KODEMA_PROJECT", "proj-1")
	t.Setenv("KODEMA_ACTION", "verify")

	out.Reset()
	errOut.Reset()
	code = Run(context.Background(), []string{
		"step", "capture", "test_log", "--root", root, "--",
		"sh", "-c", "echo captured-line; exit 17",
	}, &out, &errOut, nil)
	if code != 17 {
		t.Fatalf("step capture exit=%d want 17 (stdout=%q stderr=%q)", code, out.String(), errOut.String())
	}
	keyBytes, err := os.ReadFile(filepath.Join(root, "outputs", "verify", "test_log"))
	if err != nil {
		t.Fatalf("read test_log output: %v (stderr=%q)", err, errOut.String())
	}
	if !api.ValidKVKey(string(keyBytes)) {
		t.Fatalf("test_log = %q; want valid kv key", string(keyBytes))
	}
}
