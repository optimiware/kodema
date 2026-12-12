package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// PipelineRenderer expands compile-time templates (including authorized
// `git://` templates) on the server without persisting a pipeline or starting
// an execution. HTTPTransport implements PipelineRenderer alongside Transport.
type PipelineRenderer interface {
	RenderPipeline(ctx context.Context, request api.PipelineRenderRequest) (api.PipelineRenderResult, error)
}

var _ PipelineRenderer = (*HTTPTransport)(nil)

// RenderPipeline calls POST /api/v1/projects/{project}/pipelines/render to
// expand compile-time templates on the server and return canonical flat YAML.
func (transport *HTTPTransport) RenderPipeline(ctx context.Context, request api.PipelineRenderRequest) (api.PipelineRenderResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return api.PipelineRenderResult{}, err
	}
	if strings.TrimSpace(request.ProjectID) == "" {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, "project_id is required to render pipelines on the server")
	}
	if err := request.Validate(); err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, publicMessage(err))
	}
	path, err := api.ProjectPipelineRenderPath(request.ProjectID)
	if err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, publicMessage(err))
	}
	if transport.RoundTripper == nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, "the HTTP transport has no RoundTripper")
	}
	if transport.Source == nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, "the HTTP transport has no credential source")
	}
	base, err := parseBaseURL(transport.BaseURL)
	if err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, err.Error())
	}
	if transport.Retry.MaxAttempts > 0 {
		if err := transport.Retry.Validate(); err != nil {
			return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, err.Error())
		}
	}

	body, err := json.Marshal(request)
	if err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, "cannot encode pipeline render request")
	}
	if len(body) > api.MaxYAMLRequestBytes {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, "pipeline render request exceeds maximum size")
	}
	target := *base
	target.Path = strings.TrimRight(base.Path, "/") + path
	target.RawPath = ""

	data, err := transport.sendJSON(ctx, jsonRequest{
		method: http.MethodPost, target: &target, body: body, limit: api.MaxYAMLRequestBytes,
	})
	if err != nil {
		return api.PipelineRenderResult{}, err
	}
	var decoded api.PipelineRenderResult
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the pipeline render response is malformed")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the pipeline render response contains trailing data")
	}
	if err := decoded.Validate(); err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the pipeline render response is invalid")
	}
	return decoded, nil
}
