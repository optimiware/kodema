package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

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
	retry := transport.Retry
	if retry.MaxAttempts <= 0 {
		retry = RetryPolicy{MaxAttempts: 1, BaseDelay: defaultStreamBaseDly, MaxDelay: defaultStreamMaxDly}
	} else if err := retry.Validate(); err != nil {
		return api.PipelineRenderResult{}, fault.New(fault.InvalidInput, err.Error())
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

	now := time.Now
	if transport.Now != nil {
		now = transport.Now
	}
	maxResp := transport.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = api.MaxYAMLRequestBytes
	}

	var lastErr error
	for attempt := 1; attempt <= retry.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return api.PipelineRenderResult{}, err
		}
		header, err := Bearer(ctx, transport.Source, now())
		if err != nil {
			return api.PipelineRenderResult{}, err
		}
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(body))
		if err != nil {
			return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "cannot build the pipeline render request")
		}
		httpReq.Header.Set("Content-Type", api.MediaType)
		httpReq.Header.Set("Accept", api.MediaType)
		httpReq.Header.Set("Authorization", header)
		httpReq.ContentLength = int64(len(body))

		resp, err := transport.RoundTripper.RoundTrip(httpReq)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return api.PipelineRenderResult{}, ctxErr
			}
			lastErr = fault.New(fault.DependencyUnavailable, "the public endpoint is unavailable")
			if attempt == retry.MaxAttempts {
				return api.PipelineRenderResult{}, lastErr
			}
			if err := wait(ctx, transport.Sleep, retry, attempt); err != nil {
				return api.PipelineRenderResult{}, err
			}
			continue
		}

		data, readErr := readBounded(resp.Body, maxResp)
		_ = resp.Body.Close()
		if readErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return api.PipelineRenderResult{}, ctxErr
			}
			return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the pipeline render response is unreadable or oversized")
		}
		if resp.StatusCode == api.HTTPStatusSuccess {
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

		public, err := decodeError(data)
		if err != nil {
			return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the response is not a valid public error")
		}
		class, ok := fault.ClassFor(fault.Code(public.Code))
		if !ok {
			return api.PipelineRenderResult{}, fault.New(fault.InternalFailure, "the response code is not a public code")
		}
		failure := fault.New(class, public.Message)
		lastErr = failure
		// Render is read-only/idempotent, so transient unavailability may retry.
		if !RetryAllowed(fault.Code(public.Code), false, false) || attempt == retry.MaxAttempts {
			return api.PipelineRenderResult{}, failure
		}
		if err := wait(ctx, transport.Sleep, retry, attempt); err != nil {
			return api.PipelineRenderResult{}, err
		}
	}
	return api.PipelineRenderResult{}, lastErr
}
