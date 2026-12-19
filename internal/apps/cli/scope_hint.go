package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
)

// hintedError attaches a client-side stderr hint to an error while preserving
// its error text and unwrap chain for fault/api classification.
type hintedError struct {
	err  error
	hint string
}

func (e *hintedError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *hintedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

// errorHint returns the client-side hint attached to err, if any.
func errorHint(err error) string {
	if hinted, ok := errors.AsType[*hintedError](err); ok {
		return hinted.hint
	}
	return continuityHint(err)
}

// projectScopeHintTransport wraps a client.Transport to attach an actionable
// client-side hint when a project-scoped JWT credential hits a uniform
// "not_found: project is not visible" error for a different target project.
// The hint is derived exclusively from local JWT claims and request inputs and
// never reveals server-side existence of foreign projects.
type projectScopeHintTransport struct {
	inner  client.Transport
	config Config
	ports  Ports
	deps   CommandDeps
}

var (
	_ client.EventStreamer    = projectScopeHintTransport{}
	_ client.PipelineRenderer = projectScopeHintTransport{}
	_ client.ThreadPublisher  = projectScopeHintTransport{}
	_ client.ThreadStreamer   = projectScopeHintTransport{}
	_ client.ThreadClient     = projectScopeHintTransport{}
)

// resolveThreadClient returns a client.ThreadClient backed by transport when
// the underlying transport actually implements client.ThreadClient. When
// transport is wrapped in projectScopeHintTransport, it checks the inner
// transport before returning the wrapper so project-scope hints remain
// attached while transports without thread support fall back cleanly.
func resolveThreadClient(transport client.Transport) (client.ThreadClient, bool) {
	if transport == nil {
		return nil, false
	}
	inner := transport
	for {
		wrapped, ok := inner.(projectScopeHintTransport)
		if !ok {
			break
		}
		inner = wrapped.inner
	}
	if _, ok := inner.(client.ThreadClient); !ok {
		return nil, false
	}
	tc, ok := transport.(client.ThreadClient)
	return tc, ok
}

func (t projectScopeHintTransport) Invoke(ctx context.Context, invocation api.Invocation) (api.Result, error) {
	result, err := t.inner.Invoke(ctx, invocation)
	if err == nil {
		return result, nil
	}
	return result, annotateProjectScopeHint(ctx, err, invocation, t.config, t.ports, t.deps)
}

func (t projectScopeHintTransport) StreamEvents(ctx context.Context, request client.EventStreamRequest) (client.EventStream, error) {
	streamer, ok := t.inner.(client.EventStreamer)
	if !ok {
		return nil, fmt.Errorf("the configured client does not support live event streaming")
	}
	stream, err := streamer.StreamEvents(ctx, request)
	if err == nil {
		return stream, nil
	}
	input, _ := json.Marshal(map[string]string{"project_id": request.ProjectID})
	synthetic := api.Invocation{
		Operation: "event.subscribe",
		Request:   api.Request{Input: input},
	}
	return nil, annotateProjectScopeHint(ctx, err, synthetic, t.config, t.ports, t.deps)
}

func (t projectScopeHintTransport) RenderPipeline(ctx context.Context, request api.PipelineRenderRequest) (api.PipelineRenderResult, error) {
	renderer, ok := t.inner.(client.PipelineRenderer)
	if !ok {
		return api.PipelineRenderResult{}, fmt.Errorf("the configured client does not support server-side pipeline rendering")
	}
	result, err := renderer.RenderPipeline(ctx, request)
	if err == nil {
		return result, nil
	}
	input, _ := json.Marshal(map[string]string{"project_id": request.ProjectID})
	synthetic := api.Invocation{
		Operation: "pipeline.read",
		Request:   api.Request{Input: input},
	}
	return api.PipelineRenderResult{}, annotateProjectScopeHint(ctx, err, synthetic, t.config, t.ports, t.deps)
}

func (t projectScopeHintTransport) PublishThreadFrame(ctx context.Context, opts client.ThreadPublishOptions) (api.ThreadPublishResult, error) {
	publisher, ok := t.inner.(client.ThreadPublisher)
	if !ok {
		return api.ThreadPublishResult{}, fmt.Errorf("the configured client does not support live thread publishing")
	}
	result, err := publisher.PublishThreadFrame(ctx, opts)
	if err == nil {
		return result, nil
	}
	input, _ := json.Marshal(map[string]string{"project_id": opts.ProjectID})
	synthetic := api.Invocation{
		Operation: "thread.publish",
		Request:   api.Request{Input: input},
	}
	return api.ThreadPublishResult{}, annotateProjectScopeHint(ctx, err, synthetic, t.config, t.ports, t.deps)
}

func (t projectScopeHintTransport) StreamThread(ctx context.Context, request client.ThreadStreamRequest) (client.ThreadStream, error) {
	streamer, ok := t.inner.(client.ThreadStreamer)
	if !ok {
		return nil, fmt.Errorf("the configured client does not support live thread streaming")
	}
	stream, err := streamer.StreamThread(ctx, request)
	if err == nil {
		return stream, nil
	}
	input, _ := json.Marshal(map[string]string{"project_id": request.ProjectID})
	synthetic := api.Invocation{
		Operation: "thread.stream",
		Request:   api.Request{Input: input},
	}
	return nil, annotateProjectScopeHint(ctx, err, synthetic, t.config, t.ports, t.deps)
}

func annotateProjectScopeHint(ctx context.Context, err error, invocation api.Invocation, config Config, ports Ports, deps CommandDeps) error {
	if !isProjectNotVisibleError(err) {
		return err
	}
	token := resolvePresentedToken(ctx, config, ports, deps)
	if token == "" {
		return err
	}
	tokenProject, ok := parseJWTProjectID(token)
	if !ok {
		return err
	}
	targetProject := invocationTargetProject(invocation, resolveProject("", config, ports, deps))
	if targetProject != "" && tokenProject == targetProject {
		return err
	}
	return &hintedError{
		err:  err,
		hint: projectScopeMismatchHint(tokenProject, targetProject),
	}
}

func isProjectNotVisibleError(err error) bool {
	if err == nil || !isNotFoundError(err) {
		return false
	}
	return strings.Contains(strings.ToLower(publicMessage(err)), "project is not visible")
}

// resolvePresentedToken returns the bearer token from the active local
// credential source without logging or exposing it.
func resolvePresentedToken(ctx context.Context, config Config, ports Ports, deps CommandDeps) string {
	if ports.Credential != nil {
		if cred, err := ports.Credential.Credential(ctx); err == nil {
			if token := strings.TrimSpace(cred.Token); token != "" {
				return token
			}
		}
	}
	if config.CredentialFile != "" {
		if ports.Files != nil {
			if data, err := ports.Files.ReadFile(config.CredentialFile); err == nil {
				if token := strings.TrimSpace(string(data)); token != "" {
					return token
				}
			}
		}
		// Never fall through to a saved human session when an explicit
		// credential file was configured.
		return ""
	}
	if deps.Login.Store != nil {
		if record, err := deps.Login.Store.LoadRecord(ctx); err == nil {
			if token := strings.TrimSpace(record.Token); token != "" {
				return token
			}
		}
	}
	if ports.Session != nil {
		if cred, err := ports.Session.Load(ctx); err == nil {
			if token := strings.TrimSpace(cred.Token); token != "" {
				return token
			}
		}
	}
	return ""
}

// parseJWTProjectID extracts a non-empty string project_id claim from the
// payload of a compact JWT without verifying signatures. Non-JWT tokens and
// JWTs without a string project_id claim return ("", false).
func parseJWTProjectID(token string) (string, bool) {
	payload, ok := decodeJWTPayload(token)
	if !ok {
		return "", false
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		return "", false
	}
	projectID, ok := claims["project_id"].(string)
	if !ok {
		return "", false
	}
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return "", false
	}
	return projectID, true
}

func invocationTargetProject(invocation api.Invocation, fallbackConfigProject string) string {
	if len(invocation.Request.Input) > 0 {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(invocation.Request.Input, &fields); err == nil {
			if raw, ok := fields["project_id"]; ok {
				var projectID string
				if err := json.Unmarshal(raw, &projectID); err == nil {
					if trimmed := strings.TrimSpace(projectID); trimmed != "" {
						return trimmed
					}
				}
			}
		}
	}
	return strings.TrimSpace(fallbackConfigProject)
}

func projectScopeMismatchHint(tokenProject, targetProject string) string {
	if targetProject != "" {
		return fmt.Sprintf(
			"the active credential is scoped to project %q (request targeted %q); use a credential for that project or a tenant-scoped credential (--credential-file, KODEMA_CREDENTIAL_FILE, or KODEMA_TENANT_ADMIN_CREDENTIAL_FILE) or run 'kodema login'",
			tokenProject, targetProject,
		)
	}
	return fmt.Sprintf(
		"the active credential is scoped to project %q; use a credential for the target project or a tenant-scoped credential (--credential-file, KODEMA_CREDENTIAL_FILE, or KODEMA_TENANT_ADMIN_CREDENTIAL_FILE) or run 'kodema login'",
		tokenProject,
	)
}
