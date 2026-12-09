package server

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	transportops "github.com/optimiware/kodema/internal/transport/ops"
)

type pipelineRenderConfig struct {
	Principals authorize.CurrentPrincipal
	Scopes     transportops.ScopeResolver
	Pipelines  *pipeline.Management
}

// pipelineRenderHandler serves POST /api/v1/projects/{project}/pipelines/render
// for authorized server-side compile-time template rendering (including
// `kodema/*@v1` and authorized `git://` templates). It persists nothing and
// starts no execution.
type pipelineRenderHandler struct {
	principals authorize.CurrentPrincipal
	scopes     transportops.ScopeResolver
	pipelines  *pipeline.Management
}

func newPipelineRenderHandler(cfg pipelineRenderConfig) (*pipelineRenderHandler, error) {
	switch {
	case cfg.Principals == nil:
		return nil, fault.New(fault.InvalidInput, "pipeline render requires a principal resolver")
	case cfg.Scopes == nil:
		return nil, fault.New(fault.InvalidInput, "pipeline render requires a scope resolver")
	case cfg.Pipelines == nil:
		return nil, fault.New(fault.InvalidInput, "pipeline render requires pipeline management")
	}
	return &pipelineRenderHandler{
		principals: cfg.Principals,
		scopes:     cfg.Scopes,
		pipelines:  cfg.Pipelines,
	}, nil
}

// ServePipelineRender handles POST /api/v1/projects/{project}/pipelines/render.
func (handler *pipelineRenderHandler) ServePipelineRender(writer http.ResponseWriter, request *http.Request, projectID string) {
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeHTTPFixedError(writer, http.StatusMethodNotAllowed, api.Error{
			Code:    api.CodeInvalidInput,
			Message: "the pipeline render endpoint accepts only POST",
		})
		return
	}
	if request.URL != nil && (request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "") {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "query strings and fragments are not allowed on the pipeline render endpoint"))
		return
	}

	ctx := request.Context()
	credential := strictBearerCredential(request.Header.Get("Authorization"))
	authCtx := ctx
	if parsedProject, parseErr := id.ParseProjectID(projectID); parseErr == nil {
		authCtx = authorize.WithTargetProject(ctx, parsedProject)
	}
	principal, err := handler.principals.Resolve(authCtx, credential)
	if err != nil {
		writeHTTPError(writer, err)
		return
	}
	if err := principal.Validate(); err != nil {
		writeHTTPError(writer, fault.Wrap(fault.Unauthenticated, "principal is invalid", err))
		return
	}
	if principal.Kind == identity.KindExecution {
		if principal.Scope.ProjectScoped() && projectID != string(principal.Scope.ProjectID) {
			writeHTTPError(writer, fault.New(fault.NotFound, "project is not visible"))
			return
		}
		writeHTTPError(writer, fault.New(fault.Forbidden, "execution credentials cannot render pipelines"))
		return
	}

	resolution, err := handler.scopes.Resolve(ctx, principal, transportops.Call{
		Operation: authorize.OperationName("pipeline.read"),
		Params:    map[string]string{"project": projectID},
	})
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	if request.Body == nil {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "pipeline render request body is empty"))
		return
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, api.MaxYAMLRequestBytes+1))
	if err != nil {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "pipeline render request body is unreadable"))
		return
	}
	if len(raw) > api.MaxYAMLRequestBytes {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "pipeline render request body exceeds maximum size"))
		return
	}
	var payload api.PipelineRenderRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "pipeline render request body is malformed"))
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "pipeline render request body contains trailing data"))
		return
	}
	if payload.ProjectID != "" && payload.ProjectID != projectID {
		writeHTTPError(writer, fault.New(fault.InvalidInput, "project_id does not match route project"))
		return
	}
	if err := payload.Validate(); err != nil {
		writeHTTPError(writer, fault.Wrap(fault.InvalidInput, err.Error(), err))
		return
	}

	rendered, err := handler.pipelines.Render(ctx, pipeline.RenderCommand{
		Actor: principal,
		Scope: resolution.Scope,
		YAML:  payload.YAML,
	})
	if err != nil {
		writeHTTPError(writer, err)
		return
	}

	encoded, err := json.Marshal(api.PipelineRenderResult{YAML: rendered})
	if err != nil {
		writeHTTPError(writer, fault.New(fault.InternalFailure, "internal failure"))
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(api.HTTPStatusSuccess)
	_, _ = writer.Write(encoded)
}
