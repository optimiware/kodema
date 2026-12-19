package server

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

func TestLiveRefHeadRefusesUnconfirmedObservation(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("worker-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	q := api.GitObservationRequest{GitRepository: api.GitRepository{
		TenantID: "north", ProjectID: "shop", BindingID: "binding", ServiceID: "git", RepositoryBindingVersion: 3,
		Repository: "shop/cart", ResourceID: "git-cart"},
		GuardID: strings.Repeat("a", 32), Actor: api.Actor{Kind: "human", ID: "bob"}, Roles: []string{"engineer"},
		Ref: "refs/heads/work/t1", TargetRef: "refs/heads/main", FenceReceives: true}
	b0, c1 := strings.Repeat("a", 40), strings.Repeat("1", 40)
	result := api.GitObservationResult{GitObservationRequest: q, TargetCommit: b0, Found: true, Commit: c1, ObjectFormat: "sha1", Retained: true}
	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	status, body := 200, string(encoded)
	p, err := newHTTPRepositoryProvisioner(Config{GitCompanion: &GitCompanionConfig{
		AdminURL: "https://git-{tenant}.example", TokenFile: token, RoundTripper: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Authorization") != "Bearer worker-secret" || r.URL.String() != "https://git-north.example/_kodema/ref-head" {
				t.Fatal("incorrect authenticated endpoint")
			}
			payload, _ := io.ReadAll(r.Body)
			if strings.Contains(string(payload), "secret") {
				t.Fatal("credential leaked into observation")
			}
			if _, err := api.DecodeGitObservationRequest(payload); err != nil {
				t.Fatalf("invalid request: %v", err)
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
		}),
	}})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := p.ObserveGit(t.Context(), q); err != nil || got.Commit != c1 || got.TargetCommit != b0 {
		t.Fatalf("matching response: %+v %v", got, err)
	}
	for _, change := range [][2]string{
		{"north", "south"}, {`"shop"`, `"other"`}, {`"git"`, `"other"`}, {`"binding"`, `"other"`},
		{`"repository_binding_version":3`, `"repository_binding_version":4`}, {"git-cart", "git-private"},
		{"shop/cart", "shop/web"}, {"work/t1", "work/t2"}, {"heads/main", "heads/next"},
		{"bob", "alice"}, {"engineer", "admin"}, {"sha1", "sha256"}, {c1, strings.Repeat("0", 40)},
		{c1, "1234"}, {c1, strings.Repeat("F", 40)}, {b0, strings.Repeat("0", 40)},
		{`"retained":true`, `"retained":false`}, {`"fence_receives":true`, `"fence_receives":false`},
		{`"found":true`, `"found":false`}, {`"found":true`, `"found":null`},
		{`"found":true`, `"found":false,"found":true`}, {`"found":true`, `"Found":true`},
		{`"found":true`, `"found":true,"extra":42`}, {`"found":true,`, ``},
	} {
		body = strings.Replace(string(encoded), change[0], change[1], 1)
		if _, err := p.ObserveGit(t.Context(), q); err == nil {
			t.Errorf("accepted mismatch: %v", change)
		}
	}
	deleted := strings.Replace(string(encoded), `"found":true,"commit":"`+c1+`"`, `"found":false`, 1)
	body = deleted
	if got, err := p.ObserveGit(t.Context(), q); err != nil || got.Found || got.Commit != "" {
		t.Fatalf("confirmed missing ref: %+v %v", got, err)
	}
	for _, bad := range []string{deleted + `{}`, strings.Replace(deleted, `"found":false`, `"found":false,"commit":""`, 1),
		`{"found":false}`, ``, strings.Repeat(" ", gitCompanionMaxResponseBytes) + deleted} {
		body = bad
		if _, err := p.ObserveGit(t.Context(), q); err == nil {
			t.Error("accepted malformed absence")
		}
	}
	for code, want := range map[int]fault.Class{401: fault.DependencyUnavailable, 403: fault.Forbidden, 404: fault.NotFound, 503: fault.DependencyUnavailable, 307: fault.DependencyUnavailable} {
		status, body = code, `{"code":"not_found","message":"worker-secret"}`
		_, err := p.ObserveGit(t.Context(), q)
		if class, _ := fault.ClassOf(err); class != want || strings.Contains(err.Error(), "worker-secret") {
			t.Fatalf("status %d: %v", status, err)
		}
	}
}
