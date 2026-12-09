package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/optimiware/kodema/api"
)

func TestOpenAPIEndpointServesContract(t *testing.T) {
	environment := newTestEnvironment(t)
	app := environment.startApp(t)
	handler := app.Handler()

	wantBytes, err := api.OpenAPIJSON()
	if err != nil {
		t.Fatalf("api.OpenAPIJSON: %v", err)
	}

	t.Run("GET unauthenticated returns OpenAPI 3.1 JSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, api.OpenAPIPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200; body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
			t.Fatalf("Content-Type = %q; want %q", got, "application/json; charset=utf-8")
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Fatalf("X-Content-Type-Options = %q; want nosniff", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "public, max-age=300" {
			t.Fatalf("Cache-Control = %q; want %q", got, "public, max-age=300")
		}
		if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBytes)) {
			t.Fatalf("Content-Length = %q; want %d", got, len(wantBytes))
		}
		if !bytes.Equal(rec.Body.Bytes(), wantBytes) {
			t.Fatalf("served bytes differ from api.OpenAPIJSON() (got=%d bytes, want=%d bytes)", rec.Body.Len(), len(wantBytes))
		}
		var doc map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatalf("served body is not valid JSON: %v", err)
		}
		if doc["openapi"] != "3.1.0" {
			t.Fatalf("openapi = %v; want 3.1.0", doc["openapi"])
		}
	})

	t.Run("GET ignores presented Authorization header", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, api.OpenAPIPath, nil)
		req.Header.Set("Authorization", "Bearer bogus-token-ignored")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d; want 200; body=%s", rec.Code, rec.Body.String())
		}
		if !bytes.Equal(rec.Body.Bytes(), wantBytes) {
			t.Fatal("served bytes differ from api.OpenAPIJSON()")
		}
	})

	t.Run("HEAD returns headers and empty body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodHead, api.OpenAPIPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("HEAD status = %d; want 200", rec.Code)
		}
		if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
			t.Fatalf("HEAD Content-Type = %q; want %q", got, "application/json; charset=utf-8")
		}
		if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
			t.Fatalf("HEAD X-Content-Type-Options = %q; want nosniff", got)
		}
		if got := rec.Header().Get("Cache-Control"); got != "public, max-age=300" {
			t.Fatalf("HEAD Cache-Control = %q; want %q", got, "public, max-age=300")
		}
		if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBytes)) {
			t.Fatalf("HEAD Content-Length = %q; want %d", got, len(wantBytes))
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("HEAD body len = %d; want 0", rec.Body.Len())
		}
	})

	t.Run("POST returns 405 Method Not Allowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, api.OpenAPIPath, nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST status = %d; want 405; body=%s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Allow"); got != "GET, HEAD" {
			t.Fatalf("Allow = %q; want %q", got, "GET, HEAD")
		}
		var pubErr api.Error
		if err := json.Unmarshal(rec.Body.Bytes(), &pubErr); err != nil {
			t.Fatalf("decode error body: %v", err)
		}
		if pubErr.Code != api.CodeInvalidInput {
			t.Fatalf("error code = %q; want %q", pubErr.Code, api.CodeInvalidInput)
		}
	})

	t.Run("query string and request body are refused with 400", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			req  *http.Request
		}{
			{
				name: "query string",
				req:  httptest.NewRequest(http.MethodGet, api.OpenAPIPath+"?format=json", nil),
			},
			{
				name: "request body",
				req:  httptest.NewRequest(http.MethodGet, api.OpenAPIPath, strings.NewReader(`{}`)),
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, tc.req)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("%s status = %d; want 400; body=%s", tc.name, rec.Code, rec.Body.String())
				}
				var pubErr api.Error
				if err := json.Unmarshal(rec.Body.Bytes(), &pubErr); err != nil {
					t.Fatalf("decode error body: %v", err)
				}
				if pubErr.Code != api.CodeInvalidInput {
					t.Fatalf("error code = %q; want %q", pubErr.Code, api.CodeInvalidInput)
				}
			})
		}
	})
}
