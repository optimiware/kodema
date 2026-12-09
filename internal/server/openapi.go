package server

import (
	"net/http"
	"strconv"
	"sync"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

const openAPIMediaType = api.MediaType + "; charset=utf-8"

var (
	openAPIOnce  sync.Once
	openAPIBytes []byte
	openAPIErr   error
)

func cachedOpenAPIJSON() ([]byte, error) {
	openAPIOnce.Do(func() {
		openAPIBytes, openAPIErr = api.OpenAPIJSON()
	})
	return openAPIBytes, openAPIErr
}

// serveOpenAPI serves GET and HEAD requests to api.OpenAPIPath with the cached
// OpenAPI 3.1.0 JSON document. It follows the same unauthenticated public
// discovery posture as /.well-known/kodema-configuration and
// /.well-known/oauth-protected-resource: no credential is required or parsed,
// query strings/fragments and request bodies are refused, and non-GET/HEAD
// methods return 405 Method Not Allowed.
func (handler *publicHandler) serveOpenAPI(writer http.ResponseWriter, request *http.Request) {
	if request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "query strings and fragments are not part of any public route"))
		return
	}
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		writeHTTPFixedError(writer, http.StatusMethodNotAllowed, api.Error{
			Code:    api.CodeInvalidInput,
			Message: "the OpenAPI discovery route accepts only GET and HEAD",
		})
		return
	}
	if hasHTTPRequestBody(request) {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "the OpenAPI discovery route does not accept a request body"))
		return
	}

	encoded, err := cachedOpenAPIJSON()
	if err != nil {
		writeHTTPError(writer, fault.Wrap(fault.InternalFailure, "internal failure", err))
		return
	}

	writer.Header().Set("Content-Type", openAPIMediaType)
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	writer.Header().Set("Cache-Control", "public, max-age=300")
	writer.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	writer.WriteHeader(http.StatusOK)
	if request.Method == http.MethodHead {
		return
	}
	_, _ = writer.Write(encoded)
}
