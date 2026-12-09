package api

import "strings"

// PipelineRenderRequest is the JSON request payload accepted by
// POST /api/v1/projects/{project}/pipelines/render for server-side compile-time
// template preview/expansion (including authorized `git://` templates).
type PipelineRenderRequest struct {
	ProjectID string `json:"project_id,omitempty" schema:"id"`
	YAML      []byte `json:"yaml" schema:"yaml"`
}

// Validate checks the optional project identity and bounded YAML document.
func (request PipelineRenderRequest) Validate() error {
	if request.ProjectID != "" && !validID(request.ProjectID) {
		return invalid("project_id is invalid")
	}
	return validatePipelineYAML(request.YAML)
}

// PipelineRenderResult is the JSON response returned by
// POST /api/v1/projects/{project}/pipelines/render containing canonical flat
// Kodema YAML (or exact input bytes when no `uses:` templates were present).
type PipelineRenderResult struct {
	YAML []byte `json:"yaml" schema:"yaml"`
}

// Validate checks the bounded rendered YAML document.
func (result PipelineRenderResult) Validate() error {
	return validatePipelineYAML(result.YAML)
}

// ProjectPipelineRenderPath returns the HTTP path for server-side compile-time
// pipeline template rendering within one project. It sits outside the
// 66-operation JSON RPC route table alongside /events/stream, /mcp, and
// /.well-known/kodema-configuration.
func ProjectPipelineRenderPath(projectID string) (string, error) {
	if !validID(projectID) {
		return "", invalid("project_id is invalid")
	}
	return "/api/v1/projects/" + projectID + "/pipelines/render", nil
}

// ParseProjectPipelineRenderPath matches
// /api/v1/projects/{project}/pipelines/render and returns the raw project path
// segment. Callers authenticate before resolving or rejecting project visibility.
func ParseProjectPipelineRenderPath(path string) (string, bool) {
	if !strings.HasPrefix(path, "/api/v1/projects/") || !strings.HasSuffix(path, "/pipelines/render") {
		return "", false
	}
	if strings.ContainsAny(path, "?#* ") {
		return "", false
	}
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segments) != 6 {
		return "", false
	}
	if segments[0] != "api" || segments[1] != "v1" || segments[2] != "projects" ||
		segments[4] != "pipelines" || segments[5] != "render" {
		return "", false
	}
	if segments[3] == "" {
		return "", false
	}
	return segments[3], true
}
