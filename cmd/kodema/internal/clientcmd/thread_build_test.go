package clientcmd

import (
	"bytes"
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

// Exercise global flag routing, mounted input, HTTP retry and public errors
// together. Simulate loss after receipt commit, then an intentional change in
// guard presence with the same key. No read or new key is allowed on replay.
func TestThreadBuildWireRetry(t *testing.T) {
	isolateUserConfig(t)
	token := filepath.Join(t.TempDir(), "test-token")
	if err := os.WriteFile(token, []byte("kodex.test-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var first []byte
	calls := 0
	instruction := strings.Repeat("界", api.ThreadMaxBodyBytes/3-1) + "✓"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if r.Method != "POST" || r.URL.Path != "/api/v1/threads/t1/start" {
			t.Errorf("unexpected operation %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected route", 400)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		var envelope api.Request
		var req api.ThreadStartRequest
		if json.Unmarshal(body, &envelope) != nil || json.Unmarshal(envelope.Input, &req) != nil || req.Intent != "build" || req.Instruction != instruction || envelope.ExpectedVersion == nil || *envelope.ExpectedVersion != 1 || envelope.IdempotencyKey != "first" {
			t.Error("incorrect admission envelope")
		}
		w.Header().Set("Content-Type", "application/json")
		switch calls {
		case 1:
			first = body
			if req.ExpectedWorkCommit != nil {
				t.Error("omitted guard became an assertion")
			}
			panic(http.ErrAbortHandler)
		case 2:
			if !bytes.Equal(body, first) {
				t.Error("retry changed admission")
			}
			io.WriteString(w, `{"operation":"thread.start","body":{"execution_id":"e1","lifecycle_version":2},"replayed":true}`)
		case 3:
			if req.ExpectedWorkCommit == nil || *req.ExpectedWorkCommit != "" {
				t.Error("lost explicit guard")
			}
			w.WriteHeader(422)
			io.WriteString(w, `{"code":"changed_idempotency_content","message":"Guard changed."}`)
		default:
			t.Error("unexpected retry")
			http.Error(w, "unexpected retry", 400)
		}
	}))
	defer server.Close()
	invoke := func(text string, extra ...string) (int, string, string) {
		deps := defaultCLIDeps()
		deps.httpTransport = server.Client().Transport
		deps.stdin = strings.NewReader(text)
		var out, stderr bytes.Buffer
		args := []string{"--server", server.URL, "--credential-file", token, "thread", "build", "t1", "--stdin", "--expected-version", "1", "--idempotency-key", "first", "--output", "json"}
		code := run(t.Context(), append(args, extra...), &out, &stderr, deps)
		return code, out.String(), stderr.String()
	}
	if code, _, _ := invoke(instruction + "\n"); code == 0 {
		t.Fatal("overlong instruction accepted")
	}
	if code, out, stderr := invoke(instruction); code != 0 || !strings.Contains(out, `"execution_id":"e1"`) {
		t.Fatalf("replay: %d %s %s", code, out, stderr)
	}
	if code, _, stderr := invoke(instruction, "--expected-work-commit", "none"); code == 0 || !strings.Contains(stderr, "Guard changed") {
		t.Fatalf("changed guard: %d %s", code, stderr)
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 3 {
		t.Fatalf("got %d requests", calls)
	}
}
