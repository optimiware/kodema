package git

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
)

// ErrBodyTooLarge reports a smart-HTTP request body above the configured
// bound. The backend receives this error from its body reader; the handler
// maps it to 413 instead of exposing the backend's internal error.
var ErrBodyTooLarge = errors.New("smart HTTP request body is too large")

var (
	errMalformedRoute   = errors.New("malformed smart HTTP route")
	errWriteDenied      = errors.New("actor may read but may not write")
	errRepositoryHidden = errors.New("repository is not visible to the actor")
)

// ErrRepositoryUnregistered reports a requested repository with no registered
// resource identity. The smart-HTTP edge reports it exactly like a credential
// failure so a client cannot use the status to learn whether a repository
// exists.
var ErrRepositoryUnregistered = errors.New("repository has no registered resource identity")

// UnregisteredRepositoryError returns the edge refusal for a repository with no
// registered resource identity. The production repository-to-resource resolvers
// return it, and it carries the unauthenticated class rather than a server-fault
// class: the edge must answer the uniform 401 challenge, never a 500 that would
// reveal the repository is unmapped.
func UnregisteredRepositoryError(repository string) error {
	return fault.Wrap(fault.Unauthenticated,
		fmt.Sprintf("repository %q has no registered resource identity", repository),
		ErrRepositoryUnregistered)
}

// DefaultSmartHTTPMaxBodyBytes bounds one smart-HTTP request body when the
// configuration leaves the bound unset.
const DefaultSmartHTTPMaxBodyBytes int64 = 512 << 20

// ProvisionHTTPPath is the authenticated HTTP endpoint on `kodema git serve`
// that idempotently initializes a bare repository and appends its default
// stanza (with `option resource = <resource-id>`) to `admin/conf/git.conf`.
const ProvisionHTTPPath = "/_kodema/repositories"

// GrantHTTPPath is the authenticated HTTP endpoint on `kodema git serve` that
// declaratively adds a principal access rule to a repository stanza in
// `admin/conf/git.conf`.
const GrantHTTPPath = "/_kodema/repositories/grant"

// ProtectHTTPPath is the authenticated HTTP endpoint on `kodema git serve`
// that upgrades a repository branch in `admin/conf/git.conf` to governed
// protection (`RW refs/heads/<branch> = @execution`, `option approve`, and
// `option approve-rebase = disjoint`).
const ProtectHTTPPath = "/_kodema/repositories/protect"

// RefHeadHTTPPath is the authenticated HTTP endpoint on `kodema git serve`
// that resolves the live commit SHA of one anchored ref in a repository after
// verifying its resource_id against the tenant's trusted policy.
const RefHeadHTTPPath = "/_kodema/ref-head"

const KeepRefsHTTPPath = "/_kodema/keep-refs"

// Continuity is the optional live-only, authenticated worker boundary.
type Continuity interface {
	AuthorizeGitRepair(context.Context, api.GitObservationRequest) error
	ObserveGit(context.Context, api.GitObservationRequest) (api.GitObservationResult, error)
	KeepGit(context.Context, api.GitKeepRequest) error
}

// maxProvisionHTTPBodyBytes bounds one JSON repository provisioning, policy
// mutation, or ref-head query request.
const maxProvisionHTTPBodyBytes int64 = 16 << 10

// ProvisionHTTPRequest is the JSON payload accepted by POST /_kodema/repositories.
type ProvisionHTTPRequest struct {
	Repository    string `json:"repository"`
	ResourceID    string `json:"resource_id"`
	DefaultBranch string `json:"default_branch,omitempty"`
	Policy        string `json:"policy,omitempty"`
	Init          *bool  `json:"init,omitempty"`
}

// ProvisionHTTPResponse is the JSON response returned by POST /_kodema/repositories.
type ProvisionHTTPResponse struct {
	Repository    string `json:"repository"`
	ResourceID    string `json:"resource_id"`
	DefaultBranch string `json:"default_branch"`
	Policy        string `json:"policy,omitempty"`
	InitialCommit string `json:"initial_commit,omitempty"`
	Created       bool   `json:"created"`
}

// GrantHTTPRequest is the JSON payload accepted by POST /_kodema/repositories/grant.
type GrantHTTPRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id,omitempty"`
	Principal  string `json:"principal"`
	Refs       string `json:"refs,omitempty"`
	Permission string `json:"permission"`
}

// GrantHTTPResponse is the JSON response returned by POST /_kodema/repositories/grant.
type GrantHTTPResponse struct {
	Repository   string `json:"repository"`
	Principal    string `json:"principal"`
	Refs         string `json:"refs,omitempty"`
	Permission   string `json:"permission"`
	Changed      bool   `json:"changed"`
	PolicyCommit string `json:"policy_commit,omitempty"`
}

// ProtectHTTPRequest is the JSON payload accepted by POST /_kodema/repositories/protect.
type ProtectHTTPRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id,omitempty"`
	Branch     string `json:"branch,omitempty"`
	Reviewer   string `json:"reviewer,omitempty"`
}

// ProtectHTTPResponse is the JSON response returned by POST /_kodema/repositories/protect.
type ProtectHTTPResponse struct {
	Repository    string `json:"repository"`
	Branch        string `json:"branch"`
	Reviewer      string `json:"reviewer"`
	ApproveRebase string `json:"approve_rebase"`
	Changed       bool   `json:"changed"`
	PolicyCommit  string `json:"policy_commit,omitempty"`
}

// RepositoryProvisionFunc provisions one repository and its default policy on
// behalf of an authenticated, authorized HTTP provisioning request.
type RepositoryProvisionFunc func(ctx context.Context, request ProvisionHTTPRequest) (ProvisionHTTPResponse, error)

// RepositoryGrantFunc grants one principal access rule on a repository stanza
// in `admin/conf/git.conf`.
type RepositoryGrantFunc func(ctx context.Context, request GrantHTTPRequest) (GrantHTTPResponse, error)

// RepositoryProtectFunc upgrades one repository branch in `admin/conf/git.conf`
// to governed execution-only + reviewer approval + disjoint rebase protection.
type RepositoryProtectFunc func(ctx context.Context, request ProtectHTTPRequest) (ProtectHTTPResponse, error)

// RefHeadHTTPRequest is the JSON payload accepted by POST /_kodema/ref-head.
type RefHeadHTTPRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id"`
	Ref        string `json:"ref"`
}

// RefHeadHTTPResponse is the JSON response returned by POST /_kodema/ref-head.
// When Found is false, the endpoint returns HTTP 404 with Code/Message set so
// callers can inspect either the HTTP status or the structured Found flag.
type RefHeadHTTPResponse struct {
	Code       string `json:"code,omitempty"`
	Message    string `json:"message,omitempty"`
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id"`
	Ref        string `json:"ref"`
	Found      bool   `json:"found"`
	Commit     string `json:"commit,omitempty"`
}

// RefHeadQueryFunc resolves the live HEAD commit of one ref for an
// authenticated control-plane query after verifying the repository's
// authoritative resource_id binding.
type RefHeadQueryFunc func(ctx context.Context, request RefHeadHTTPRequest) (RefHeadHTTPResponse, error)

// GitBackendRequest is one validated smart-HTTP backend invocation. It carries
// only the resolved service, repository, path, allow-listed environment and
// allow-listed request headers. It never carries the Authorization header or a
// raw actor credential.
type GitBackendRequest struct {
	// NativeRunning is synchronous: a receive may outlive the HTTP
	// worker from successful process start until confirmed normal wait.
	NativeRunning func(bool)  `json:"-"`
	Service       string      `json:"service"`
	Repository    string      `json:"repository"`
	Path          string      `json:"path"`
	Environment   []string    `json:"environment,omitempty"`
	Headers       http.Header `json:"-"`
}

// GitResponseWriter is the backend response sink. It exposes status, headers
// and body writes; the handler filters headers through an allow-list.
type GitResponseWriter interface {
	Header() http.Header
	WriteHeader(status int)
	Write([]byte) (int, error)
}

// GitBackend runs one validated smart-HTTP exchange. A concrete adapter maps
// it to `git http-backend` (CGI) or an equivalent native command; the unit
// stage injects a deterministic fake.
type GitBackend interface {
	Serve(ctx context.Context, request GitBackendRequest, body io.Reader, response GitResponseWriter) error
}

// ReadActorVerifier authenticates one forwarded actor credential for a
// repository-level read: it calls the public `git.read` resource operation with
// an empty subject and no approval, then returns the local rule identity. The
// read contract forbids a `git.ref.read` verification record, so the
// read path uses this repository-level verification and then the local ordered
// read rules; updates keep the `git.ref.update` verification path inside
// Service.Update.
type ReadActorVerifier interface {
	VerifyReadActor(ctx context.Context, repository, credential string) (Identity, error)
}

// ActorHandleIssuer turns one authenticated credential into an opaque handle
// for the backend environment. The handle, never the raw credential, is placed
// in KODEMA_ACTOR_REF.
type ActorHandleIssuer interface {
	IssueActor(ctx context.Context, credential string) (string, error)
}

// SmartHTTPConfig is the complete smart-HTTP adapter dependency set.
type SmartHTTPConfig struct {
	Service      *Service
	Backend      GitBackend
	Actors       ReadActorVerifier
	ActorHandles ActorHandleIssuer
	// ResourceID resolves the registered resource metadata identity for a
	// tenant-relative repository. Either ResourceID or ResourceIDContext is
	// required so the backend environment always carries the registered
	// identity the hook reports against.
	ResourceID func(repository string) (string, error)
	// ResourceIDContext resolves the registered resource metadata identity with
	// the request context. When set, it takes precedence over ResourceID.
	ResourceIDContext func(ctx context.Context, repository string) (string, error)
	// SourceEvent mints the unique per-request push identity placed in the
	// backend environment as KODEMA_SOURCE_EVENT. It is required: a repeated
	// identical push must never reuse an earlier journal identity.
	SourceEvent func() (string, error)
	// Provisioner optionally enables POST /_kodema/repositories for HTTP
	// repository provisioning. When nil, requests to ProvisionHTTPPath refuse
	// with 404.
	Provisioner RepositoryProvisionFunc
	// PolicyGranter optionally enables POST /_kodema/repositories/grant.
	PolicyGranter RepositoryGrantFunc
	// PolicyProtector optionally enables POST /_kodema/repositories/protect.
	PolicyProtector RepositoryProtectFunc
	// ScriptExporter optionally enables POST /_kodema/repositories/export-scripts
	// for authorized script resolution and export. When nil, requests to
	// ExportScriptsHTTPPath refuse with 404.
	ScriptExporter ScriptExportFunc
	// TemplateExporter optionally enables POST /_kodema/repositories/export-template
	// for authorized compile-time template reads. When nil, requests to
	// ExportTemplateHTTPPath refuse with 404.
	TemplateExporter TemplateExportFunc
	// RefHead optionally enables POST /_kodema/ref-head for authenticated
	// control-plane live ref-HEAD queries. When nil, requests to
	// RefHeadHTTPPath refuse with 404.
	RefHead    RefHeadQueryFunc
	Continuity Continuity
	// BeginReceive enters after repository authorization, before effect
	// verification in pre-receive, and holds through the native exchange.
	// The release argument is true only with affirmative stop evidence.
	BeginReceive func(repository string) func(bool)
	// ProvisionToken optionally supplies the current shared bearer token that
	// authorizes the control plane to call POST /_kodema/repositories* and
	// POST /_kodema/ref-head. Direct human admin credentials verified against
	// the `admin` repository are also accepted whenever the corresponding admin
	// handler is configured.
	ProvisionToken func() (string, error)
	MaxBodyBytes   int64
	Timeout        time.Duration
}

// SmartHTTP is the independent Git smart-HTTP front handler. It authenticates
// the actor, applies the local read/write-at-all rules, and streams the
// validated exchange to the injected backend.
type SmartHTTP struct {
	service           *Service
	backend           GitBackend
	actors            ReadActorVerifier
	handles           ActorHandleIssuer
	resourceID        func(string) (string, error)
	resourceIDContext func(context.Context, string) (string, error)
	sourceEvent       func() (string, error)
	provisioner       RepositoryProvisionFunc
	policyGranter     RepositoryGrantFunc
	policyProtector   RepositoryProtectFunc
	scriptExporter    ScriptExportFunc
	templateExporter  TemplateExportFunc
	refHead           RefHeadQueryFunc
	continuity        Continuity
	beginReceive      func(string) func(bool)
	provisionToken    func() (string, error)
	maxBody           int64
	timeout           time.Duration
}

var _ http.Handler = (*SmartHTTP)(nil)

// NewSmartHTTP validates every boundary and returns the handler.
func NewSmartHTTP(config SmartHTTPConfig) (*SmartHTTP, error) {
	switch {
	case config.Service == nil:
		return nil, fmt.Errorf("smart HTTP service is missing")
	case config.Backend == nil:
		return nil, fmt.Errorf("smart HTTP backend is missing")
	case config.Actors == nil:
		return nil, fmt.Errorf("smart HTTP read actor verifier is missing")
	case config.ActorHandles == nil:
		return nil, fmt.Errorf("smart HTTP actor handle issuer is missing")
	case config.ResourceID == nil && config.ResourceIDContext == nil:
		return nil, fmt.Errorf("smart HTTP resource resolver is missing")
	case config.SourceEvent == nil:
		return nil, fmt.Errorf("smart HTTP source event source is missing")
	}
	maxBody := config.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultSmartHTTPMaxBodyBytes
	}
	return &SmartHTTP{
		service:           config.Service,
		backend:           config.Backend,
		actors:            config.Actors,
		handles:           config.ActorHandles,
		resourceID:        config.ResourceID,
		resourceIDContext: config.ResourceIDContext,
		sourceEvent:       config.SourceEvent,
		provisioner:       config.Provisioner,
		policyGranter:     config.PolicyGranter,
		policyProtector:   config.PolicyProtector,
		scriptExporter:    config.ScriptExporter,
		templateExporter:  config.TemplateExporter,
		refHead:           config.RefHead,
		continuity:        config.Continuity,
		beginReceive:      config.BeginReceive,
		provisionToken:    config.ProvisionToken,
		maxBody:           maxBody,
		timeout:           config.Timeout,
	}, nil
}

// NewSourceEventID returns the crypto/rand-backed per-request push identity
// generator used by production composition. Tests inject a deterministic
// generator so they can assert distinct and repeated deliveries.
func NewSourceEventID() func() (string, error) {
	return func() (string, error) {
		var raw [16]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return "", fmt.Errorf("generate source event id: %w", err)
		}
		return hex.EncodeToString(raw[:]), nil
	}
}

// smartRoute is one parsed smart-HTTP route.
type smartRoute struct {
	service    string
	repository string
	action     string
	method     string
}

// ServeHTTP implements http.Handler for the three smart protocol routes.
func (handler *SmartHTTP) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	ctx := request.Context()
	if handler.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, handler.timeout)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		writeRefusal(writer, statusForContext(err))
		return
	}

	if request.URL != nil {
		switch request.URL.Path {
		case ProvisionHTTPPath:
			handler.serveProvisionHTTP(ctx, writer, request)
			return
		case GrantHTTPPath:
			handler.serveGrantHTTP(ctx, writer, request)
			return
		case ProtectHTTPPath:
			handler.serveProtectHTTP(ctx, writer, request)
			return
		case ExportScriptsHTTPPath:
			handler.serveExportScriptsHTTP(ctx, writer, request)
			return
		case ExportTemplateHTTPPath:
			handler.serveExportTemplateHTTP(ctx, writer, request)
			return
		case RefHeadHTTPPath, KeepRefsHTTPPath:
			handler.serveRefHeadHTTP(ctx, writer, request)
			return
		}
	}

	route, err := parseSmartRoute(request)
	if err != nil {
		writeRefusal(writer, http.StatusBadRequest)
		return
	}
	credential, ok := smartCredential(request)
	if !ok {
		writeUnauthorized(writer)
		return
	}
	identity, err := handler.actors.VerifyReadActor(ctx, route.repository, credential)
	if err != nil {
		status, retry := verificationStatus(err)
		writeStatusRefusal(writer, status, retry)
		return
	}
	if err := handler.authorize(ctx, route, identity); err != nil {
		status, retry := refusalStatus(err)
		writeStatusRefusal(writer, status, retry)
		return
	}

	handle, err := handler.handles.IssueActor(ctx, credential)
	if err != nil || handle == "" || strings.Contains(handle, credential) || !validActorHandle(handle) {
		writeRefusal(writer, http.StatusInternalServerError)
		return
	}
	resourceID, err := handler.resolveResourceID(ctx, route.repository)
	if err != nil {
		// The repository-to-resource resolution uses the class table, never a
		// special case: an unregistered repository is deliberately reported as
		// a credential refusal so its existence stays hidden.
		status, retry := verificationStatus(err)
		writeStatusRefusal(writer, status, retry)
		return
	}
	if !validJournalID(resourceID) {
		writeRefusal(writer, http.StatusInternalServerError)
		return
	}
	path, err := handler.service.repositoryPath(route.repository)
	if err != nil {
		status, retry := refusalStatus(err)
		writeStatusRefusal(writer, status, retry)
		return
	}

	var body io.Reader
	if route.method == http.MethodPost {
		if request.ContentLength > handler.maxBody {
			writeRefusal(writer, http.StatusRequestEntityTooLarge)
			return
		}
		body = &boundedReader{reader: request.Body, remaining: handler.maxBody}
		// An authorized slow sender must not hold the receive fence
		// indefinitely. Context cancellation alone doesn't unblock Body.Read.
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, 5*time.Minute)
			defer cancel()
		}
		rc := http.NewResponseController(writer)
		deadline, _ := ctx.Deadline()
		_ = rc.SetReadDeadline(deadline)
		closed := make(chan struct{})
		stop := context.AfterFunc(ctx, func() {
			defer close(closed)
			_ = rc.SetReadDeadline(time.Now())
			_ = request.Body.Close()
		})
		defer func() {
			if !stop() {
				<-closed
			}
			_ = rc.SetReadDeadline(time.Time{})
		}()
	}
	environment := []string{
		EnvActorRef + "=" + handle,
		EnvRepository + "=" + route.repository,
		EnvResourceID + "=" + resourceID,
	}
	if route.service == "git-receive-pack" {
		sourceEvent, err := handler.sourceEvent()
		if err != nil || !validJournalID(sourceEvent) {
			writeRefusal(writer, http.StatusInternalServerError)
			return
		}
		environment = append(environment, EnvSourceEvent+"="+sourceEvent)
	}
	backendRequest := GitBackendRequest{
		Service:     route.service,
		Repository:  route.repository,
		Path:        path,
		Environment: environment,
		Headers:     allowRequestHeaders(request.Header),
	}
	if route.service == "git-receive-pack" && body != nil && handler.beginReceive != nil {
		release := handler.beginReceive(route.repository)
		if release == nil {
			writeRefusal(writer, http.StatusServiceUnavailable)
			return
		}
		running := false
		backendRequest.NativeRunning = func(active bool) { running = active }
		defer func() { release(!running) }()
	}
	response := newBackendResponse(writer)
	if err := handler.backend.Serve(ctx, backendRequest, body, response); err != nil {
		if response.written() {
			return
		}
		switch {
		case errors.Is(err, ErrBodyTooLarge):
			writeRefusal(writer, http.StatusRequestEntityTooLarge)
		case errors.Is(err, context.DeadlineExceeded):
			writeRefusal(writer, http.StatusGatewayTimeout)
		case errors.Is(err, context.Canceled):
			writeRefusal(writer, http.StatusRequestTimeout)
		default:
			writeRefusal(writer, http.StatusBadGateway)
		}
		return
	}
	if !response.written() {
		response.WriteHeader(http.StatusOK)
	}
}

func (handler *SmartHTTP) resolveResourceID(ctx context.Context, repository string) (string, error) {
	if handler.resourceIDContext != nil {
		return handler.resourceIDContext(ctx, repository)
	}
	return handler.resourceID(repository)
}

// authorize applies the repository-level read or write-at-all decision. The
// read decision is repository-level through AuthorizeRead; the exact per-ref
// decision for a receive stays in the update hook. A server that may not write
// is refused as write-denied when it may at least read the repository, and is
// otherwise hidden.
func (handler *SmartHTTP) authorize(ctx context.Context, route smartRoute, identity Identity) error {
	switch route.service {
	case "git-upload-pack":
		decision, err := handler.service.AuthorizeRead(ctx, route.repository, identity)
		if err != nil {
			return err
		}
		if decision != DecisionAllow {
			return ErrPolicyDenied
		}
		return nil
	case "git-receive-pack":
		write, err := handler.service.authorizeAny(ctx, route.repository, identity, UpdateCreate)
		if err != nil {
			return err
		}
		if write == DecisionAllow {
			return nil
		}
		read, err := handler.service.AuthorizeRead(ctx, route.repository, identity)
		if err != nil {
			return err
		}
		if read == DecisionAllow {
			return errWriteDenied
		}
		return errRepositoryHidden
	default:
		return errMalformedRoute
	}
}

// authorizeAny is the repository-level form of AuthorizeRead/Authorize: it
// reuses the same ordered rule matcher and permission coverage, but asks
// whether any ref is visible because the smart-HTTP advertisement has no single
// attempt ref. It is an admission check, not a replacement for the hook's exact
// per-ref update decision.
func (service *Service) authorizeAny(ctx context.Context, repository string, identity Identity, update UpdateKind) (Decision, error) {
	if err := identity.Validate(); err != nil {
		return DecisionDeny, err
	}
	if !update.Valid() {
		return DecisionDeny, fmt.Errorf("unknown update kind %q", update)
	}
	policy, err := service.currentPolicy(ctx, repository)
	if err != nil {
		return DecisionDeny, err
	}
	allowServiceClass := policy.allowsServiceClass()
	var denies []Rule
	for _, rule := range policy.Rules {
		if !ruleMatchesIdentity(rule.Principals, identity, allowServiceClass) {
			continue
		}
		if rule.Permission == PermissionDeny {
			denies = append(denies, rule)
			continue
		}
		if !rule.Permission.covers(update) {
			continue
		}
		if ruleVisible(rule, denies) {
			return DecisionAllow, nil
		}
	}
	return DecisionDeny, nil
}

// ruleVisible reports whether an allow rule covers at least one ref not
// already denied by an earlier matching deny rule.
func ruleVisible(allow Rule, denies []Rule) bool {
	if allow.Ref == "" {
		// A ref-less allow covers every ref; only a ref-less deny or the
		// all-refs `refs/` prefix denies it entirely.
		for _, deny := range denies {
			if deny.Ref == "" || deny.Ref == "refs/" {
				return false
			}
		}
		return true
	}
	for _, deny := range denies {
		if deny.Ref == "" {
			return false
		}
		if strings.HasSuffix(allow.Ref, "/") {
			if strings.HasSuffix(deny.Ref, "/") && strings.HasPrefix(allow.Ref, deny.Ref) {
				return false
			}
			continue
		}
		if deny.Ref == allow.Ref {
			return false
		}
		if strings.HasSuffix(deny.Ref, "/") && strings.HasPrefix(allow.Ref, deny.Ref) {
			return false
		}
	}
	return true
}

// parseSmartRoute validates the path, method and service query. Encoded
// slashes, traversal, empty segments and unbounded names refuse before any
// repository lookup.
func parseSmartRoute(request *http.Request) (smartRoute, error) {
	if request.URL == nil {
		return smartRoute{}, errMalformedRoute
	}
	escaped := strings.ToLower(request.URL.EscapedPath())
	if strings.Contains(escaped, "%2f") || strings.Contains(escaped, "%5c") {
		return smartRoute{}, errMalformedRoute
	}
	path := request.URL.Path
	if !strings.HasPrefix(path, "/") || strings.Contains(path, "\\") {
		return smartRoute{}, errMalformedRoute
	}
	segments := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(segments) < 2 {
		return smartRoute{}, errMalformedRoute
	}
	var action string
	var repositoryParts []string
	switch {
	case len(segments) >= 3 && segments[len(segments)-2] == "info" && segments[len(segments)-1] == "refs":
		action = "info/refs"
		repositoryParts = segments[:len(segments)-2]
	case segments[len(segments)-1] == "git-upload-pack", segments[len(segments)-1] == "git-receive-pack":
		action = segments[len(segments)-1]
		repositoryParts = segments[:len(segments)-1]
	default:
		return smartRoute{}, errMalformedRoute
	}
	if len(repositoryParts) == 0 {
		return smartRoute{}, errMalformedRoute
	}
	for _, part := range repositoryParts {
		if part == "" || part == "." || part == ".." {
			return smartRoute{}, errMalformedRoute
		}
	}
	repository := strings.Join(repositoryParts, "/")
	// A trailing `.git` is a transport suffix; repositories are configured by
	// their tenant-relative name without it.
	repository = strings.TrimSuffix(repository, ".git")
	if !validRepositoryName(repository) {
		return smartRoute{}, errMalformedRoute
	}

	route := smartRoute{repository: repository, action: action, method: request.Method}
	switch action {
	case "info/refs":
		if request.Method != http.MethodGet {
			return smartRoute{}, errMalformedRoute
		}
		values, ok := request.URL.Query()["service"]
		if !ok || len(values) != 1 {
			return smartRoute{}, errMalformedRoute
		}
		if values[0] != "git-upload-pack" && values[0] != "git-receive-pack" {
			return smartRoute{}, errMalformedRoute
		}
		route.service = values[0]
	case "git-upload-pack", "git-receive-pack":
		if request.Method != http.MethodPost {
			return smartRoute{}, errMalformedRoute
		}
		if !validRequestContentType(request, action) {
			return smartRoute{}, errMalformedRoute
		}
		route.service = action
	default:
		return smartRoute{}, errMalformedRoute
	}
	return route, nil
}

// validRequestContentType checks the exact Git request media type.
func validRequestContentType(request *http.Request, service string) bool {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil {
		return false
	}
	if service == "git-upload-pack" {
		return mediaType == "application/x-git-upload-pack-request"
	}
	return mediaType == "application/x-git-receive-pack-request"
}

// smartCredential extracts the bearer token or the credential-helper password
// for username `kodema`. The credential is returned only to the injected
// verification/handle boundaries.
func smartCredential(request *http.Request) (string, bool) {
	header := request.Header.Get("Authorization")
	if header == "" {
		return "", false
	}
	scheme, value, ok := strings.Cut(header, " ")
	if !ok {
		return "", false
	}
	switch {
	case strings.EqualFold(scheme, "Bearer"):
		token := strings.TrimSpace(value)
		if token == "" || len(token) > api.MaxCredentialBytes {
			return "", false
		}
		return token, true
	case strings.EqualFold(scheme, "Basic"):
		username, bearerToken, ok := request.BasicAuth()
		if !ok || (username != "kodema" && username != "x-access-token") || bearerToken == "" || len(bearerToken) > api.MaxCredentialBytes {
			return "", false
		}
		return bearerToken, true
	default:
		return "", false
	}
}

// validActorHandle bounds the opaque backend handle. A handle is never a raw
// credential: it is a short opaque reference resolved by the hook's
// ActorSource.
func validActorHandle(value string) bool {
	if value == "" || len(value) > 256 {
		return false
	}
	for index := 0; index < len(value); index++ {
		character := value[index]
		switch {
		case character >= 'a' && character <= 'z':
		case character >= 'A' && character <= 'Z':
		case character >= '0' && character <= '9':
		case character == '-', character == '_', character == '.', character == ':':
		default:
			return false
		}
	}
	return true
}

// boundedReader allows exactly max bytes and reports ErrBodyTooLarge when the
// underlying body has more.
type boundedReader struct {
	reader    io.Reader
	remaining int64
	exceeded  bool
}

func (reader *boundedReader) Read(buffer []byte) (int, error) {
	if reader.exceeded {
		return 0, ErrBodyTooLarge
	}
	if reader.remaining == 0 {
		var probe [1]byte
		read, err := reader.reader.Read(probe[:])
		if read > 0 {
			reader.exceeded = true
			return 0, ErrBodyTooLarge
		}
		if err != nil {
			return 0, err
		}
		return 0, nil
	}
	if int64(len(buffer)) > reader.remaining {
		buffer = buffer[:reader.remaining]
	}
	read, err := reader.reader.Read(buffer)
	reader.remaining -= int64(read)
	return read, err
}

// backendRequestHeaders is the allow-list forwarded to the backend. The
// Authorization, Cookie and arbitrary X-* headers are never forwarded.
var backendRequestHeaders = map[string]bool{
	"Accept":           true,
	"Content-Encoding": true,
	"Content-Type":     true,
	"Git-Protocol":     true,
	"User-Agent":       true,
}

func allowRequestHeaders(source http.Header) http.Header {
	headers := make(http.Header)
	for key, values := range source {
		if !backendRequestHeaders[http.CanonicalHeaderKey(key)] {
			continue
		}
		headers[http.CanonicalHeaderKey(key)] = append([]string(nil), values...)
	}
	return headers
}

// backendResponseHeaders is the allow-list returned to the Git client.
var backendResponseHeaders = map[string]bool{
	"Cache-Control":    true,
	"Content-Encoding": true,
	"Content-Length":   true,
	"Content-Type":     true,
	"Expires":          true,
	"Git-Protocol":     true,
	"Pragma":           true,
}

// backendResponse filters backend headers and preserves the write-once status.
type backendResponse struct {
	target http.ResponseWriter
	header http.Header
	wrote  bool
}

func newBackendResponse(target http.ResponseWriter) *backendResponse {
	return &backendResponse{target: target, header: make(http.Header)}
}

func (response *backendResponse) Header() http.Header {
	return response.header
}

func (response *backendResponse) WriteHeader(status int) {
	if response.wrote {
		return
	}
	if status < 100 || status > 999 {
		status = http.StatusOK
	}
	response.wrote = true
	target := response.target.Header()
	for key, values := range response.header {
		if !backendResponseHeaders[http.CanonicalHeaderKey(key)] {
			continue
		}
		target[http.CanonicalHeaderKey(key)] = append([]string(nil), values...)
	}
	response.target.WriteHeader(status)
}

func (response *backendResponse) Write(body []byte) (int, error) {
	if !response.wrote {
		response.WriteHeader(http.StatusOK)
	}
	return response.target.Write(body)
}

// Flush lets a streaming backend adapter type-assert the response sink to a
// flusher without exposing the underlying http.ResponseWriter.
func (response *backendResponse) Flush() {
	if !response.wrote {
		response.WriteHeader(http.StatusOK)
	}
	if flusher, ok := response.target.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (response *backendResponse) written() bool {
	return response.wrote
}

// writeUnauthorized emits the uniform Basic challenge without revealing
// whether a repository exists.
func writeUnauthorized(writer http.ResponseWriter) {
	writer.Header().Set("WWW-Authenticate", `Basic realm="kodema"`)
	writeRefusal(writer, http.StatusUnauthorized)
}

// writeRefusal writes one sanitized, bodyless-detail refusal.
func writeRefusal(writer http.ResponseWriter, status int) {
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_, _ = io.WriteString(writer, http.StatusText(status)+"\n")
}

// retryAfterSeconds is the small whole-second Retry-After hint attached to a
// transient server failure. Git clients retry the smart-HTTP exchange after
// the delay; a missing or large value makes them give up or hammer the edge.
const retryAfterSeconds = 2

// writeStatusRefusal writes one sanitized refusal. A transient failure carries
// a bounded Retry-After hint; an authentication failure keeps the Basic
// challenge and never the hint.
func writeStatusRefusal(writer http.ResponseWriter, status int, retry bool) {
	if retry {
		writer.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
	}
	if status == http.StatusUnauthorized {
		writeUnauthorized(writer)
		return
	}
	writeRefusal(writer, status)
}

// verificationStatus maps one failed actor verification to the smart-HTTP
// status and reports whether the failure is transient (and so carries a
// Retry-After hint):
//
//	unauthenticated (invalid, expired or cleared token)  401 + Basic challenge
//	forbidden (authenticated, no authority)              403
//	not_found (repository hidden)                        404
//	invalid_input                                        400
//	changed_idempotency_content                          409
//	version_conflict                                     503 + Retry-After
//	dependency_unavailable                               503 + Retry-After
//	uncertain_external_effect                            503 + Retry-After
//	deadline_expired                                     503 + Retry-After
//	unsupported_capability                               500
//	internal_failure                                     500
//	unclassified error                                   500
//
// An unclassified error is a safe server failure, never a credential verdict:
// the edge must not tell Git its credential is bad when the verifier itself
// failed, and the generic body keeps the private cause out of the response.
func verificationStatus(err error) (int, bool) {
	switch {
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout, false
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable, true
	}
	class, ok := fault.ClassOf(err)
	if !ok {
		return http.StatusInternalServerError, false
	}
	switch class {
	case fault.Unauthenticated:
		return http.StatusUnauthorized, false
	case fault.Forbidden:
		return http.StatusForbidden, false
	case fault.NotFound:
		return http.StatusNotFound, false
	case fault.InvalidInput:
		return http.StatusBadRequest, false
	case fault.ChangedIdempotencyContent:
		return http.StatusConflict, false
	case fault.VersionConflict, fault.DependencyUnavailable, fault.UncertainExternalEffect, fault.DeadlineExpired:
		return http.StatusServiceUnavailable, true
	default:
		return http.StatusInternalServerError, false
	}
}

// refusalStatus maps an authorization/dependency error to the uniform status
// and whether it is a transient failure carrying a Retry-After hint. It covers
// both the authorization path (which can hit an unavailable committed policy
// or a conflicting store version) and the repository path resolution.
func refusalStatus(err error) (int, bool) {
	switch {
	case errors.Is(err, ErrInvalidRepository):
		return http.StatusBadRequest, false
	case errors.Is(err, ErrRepositoryUnknown):
		return http.StatusNotFound, false
	case errors.Is(err, ErrPolicyDenied):
		return http.StatusNotFound, false
	case errors.Is(err, errRepositoryHidden):
		return http.StatusNotFound, false
	case errors.Is(err, errWriteDenied):
		return http.StatusForbidden, false
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout, false
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, false
	default:
		// An unavailable committed policy (missing admin repository or ref,
		// unreadable blob) or a conflicting store version is a transient
		// dependency failure. The body stays the generic status text, so no
		// path, policy or store content reaches the client.
		class, ok := fault.ClassOf(err)
		if ok {
			switch class {
			case fault.Forbidden:
				return http.StatusForbidden, false
			case fault.VersionConflict, fault.DependencyUnavailable, fault.UncertainExternalEffect, fault.DeadlineExpired:
				return http.StatusServiceUnavailable, true
			}
		}
		return http.StatusInternalServerError, false
	}
}

func statusForContext(err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	return http.StatusRequestTimeout
}

// authorizeAdminHTTP validates the HTTP method, query/fragment constraints, and
// caller authorization for admin repository endpoints (`/_kodema/repositories*`).
// It authorizes either a configured control-plane provision token (constant-time
// compared) or a verified human `@admin` actor permitted to update the tenant's
// `admin` policy ref. Services and non-admin humans are always refused.
func (handler *SmartHTTP) authorizeAdminHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request, action string) bool {
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeJSONError(writer, http.StatusMethodNotAllowed, api.CodeInvalidInput, action+" requires POST")
		return false
	}
	if request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "query strings and fragments are not allowed")
		return false
	}
	credential, ok := smartCredential(request)
	if !ok {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication is required")
		return false
	}
	if handler.provisionToken != nil {
		expected, err := handler.provisionToken()
		if err == nil && expected != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(expected)) == 1 {
			return true
		}
	}
	identity, err := handler.actors.VerifyReadActor(ctx, "admin", credential)
	if err != nil {
		status, retry := verificationStatus(err)
		if retry {
			writer.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
		}
		if status == http.StatusUnauthorized {
			writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
			writeJSONError(writer, status, api.CodeUnauthenticated, "authentication failed")
			return false
		}
		code := api.CodeInternalFailure
		if status == http.StatusForbidden {
			code = api.CodeForbidden
		} else if status == http.StatusServiceUnavailable {
			code = api.CodeDependencyUnavailable
		}
		writeJSONError(writer, status, code, http.StatusText(status))
		return false
	}
	decision, err := handler.service.AuthorizeAdminProvision(ctx, identity)
	if err != nil {
		status, retry := refusalStatus(err)
		if retry {
			writer.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds))
		}
		writeJSONError(writer, status, api.CodeDependencyUnavailable, http.StatusText(status))
		return false
	}
	if decision != DecisionAllow {
		writeJSONError(writer, http.StatusForbidden, api.CodeForbidden, "admin role is required for "+action)
		return false
	}
	return true
}

func decodeAdminHTTPJSON(writer http.ResponseWriter, request *http.Request, label string, target any) bool {
	if request.Body == nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is empty")
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, maxProvisionHTTPBodyBytes+1))
	if err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is unreadable")
		return false
	}
	if int64(len(raw)) > maxProvisionHTTPBodyBytes {
		writeJSONError(writer, http.StatusRequestEntityTooLarge, api.CodeInvalidInput, "request body is too large")
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "invalid "+label+" payload")
		return false
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "trailing data in "+label+" payload")
		return false
	}
	return true
}

func writeAdminHTTPError(writer http.ResponseWriter, err error, fallbackMsg string) {
	switch {
	case errors.Is(err, ErrRepositoryUnknown):
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "repository is not configured in policy")
	case errors.Is(err, ErrResourceMismatch):
		writeJSONError(writer, http.StatusConflict, api.CodeVersionConflict, "repository is bound to a different resource_id")
	case errors.Is(err, ErrInvalidRepository):
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid")
	default:
		if class, ok := fault.ClassOf(err); ok {
			if code, ok := fault.CodeFor(class); ok {
				status, statusOK := api.HTTPStatus(string(code))
				if !statusOK {
					status = http.StatusInternalServerError
				}
				msg, _ := fault.MessageOf(err)
				if msg == "" {
					msg = string(code)
				}
				writeJSONError(writer, status, string(code), msg)
				return
			}
		}
		writeJSONError(writer, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, fallbackMsg)
	}
}

func writeAdminHTTPResult(writer http.ResponseWriter, result any) {
	encoded, err := json.Marshal(result)
	if err != nil {
		writeJSONError(writer, http.StatusInternalServerError, api.CodeInternalFailure, "internal failure")
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(encoded)
}

// serveProvisionHTTP handles authenticated, idempotent repository provisioning
// over HTTP (`POST /_kodema/repositories`). It authorizes either a configured
// control-plane provision token (constant-time compared) or a verified human
// `@admin` actor permitted to update the tenant's `admin` policy ref.
func (handler *SmartHTTP) serveProvisionHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.provisioner == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "repository provisioning is not enabled")
		return
	}
	if !handler.authorizeAdminHTTP(ctx, writer, request, "repository provisioning") {
		return
	}
	var payload ProvisionHTTPRequest
	if !decodeAdminHTTPJSON(writer, request, "repository provisioning", &payload) {
		return
	}
	payload.Repository = strings.TrimSuffix(strings.TrimSpace(payload.Repository), ".git")
	payload.ResourceID = strings.TrimSpace(payload.ResourceID)
	payload.DefaultBranch = strings.TrimSpace(payload.DefaultBranch)
	payload.Policy = strings.TrimSpace(payload.Policy)
	if payload.DefaultBranch == "" {
		payload.DefaultBranch = api.DefaultRepositoryBranch
	}
	if payload.Policy == "" {
		payload.Policy = api.RepositoryPolicyGoverned
	}
	if !api.ValidRepositoryName(payload.Repository) || payload.Repository == "admin" || strings.HasPrefix(payload.Repository, "admin/") {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid or reserved")
		return
	}
	if !validJournalID(payload.ResourceID) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "resource_id is invalid")
		return
	}
	if !api.ValidBranchName(payload.DefaultBranch) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "default_branch is invalid")
		return
	}
	if !api.ValidRepositoryPolicy(payload.Policy) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "policy must be governed or open")
		return
	}

	result, err := handler.provisioner(ctx, payload)
	if err != nil {
		writeAdminHTTPError(writer, err, "repository provisioning failed")
		return
	}
	if result.Repository == "" {
		result.Repository = payload.Repository
	}
	if result.ResourceID == "" {
		result.ResourceID = payload.ResourceID
	}
	if result.DefaultBranch == "" {
		result.DefaultBranch = payload.DefaultBranch
	}
	if result.Policy == "" {
		result.Policy = payload.Policy
	}
	writeAdminHTTPResult(writer, result)
}

// serveGrantHTTP handles authenticated declarative Git policy grant mutations
// (`POST /_kodema/repositories/grant`).
func (handler *SmartHTTP) serveGrantHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.policyGranter == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "repository policy grants are not enabled")
		return
	}
	if !handler.authorizeAdminHTTP(ctx, writer, request, "repository policy grant") {
		return
	}
	var payload GrantHTTPRequest
	if !decodeAdminHTTPJSON(writer, request, "repository grant", &payload) {
		return
	}
	payload.Repository = strings.TrimSuffix(strings.TrimSpace(payload.Repository), ".git")
	payload.ResourceID = strings.TrimSpace(payload.ResourceID)
	payload.Principal = strings.TrimSpace(payload.Principal)
	payload.Refs = strings.TrimSpace(payload.Refs)
	payload.Permission = strings.TrimSpace(payload.Permission)
	if !api.ValidRepositoryName(payload.Repository) || payload.Repository == "admin" || strings.HasPrefix(payload.Repository, "admin/") {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid or reserved")
		return
	}
	if payload.ResourceID != "" && !validJournalID(payload.ResourceID) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "resource_id is invalid")
		return
	}
	if !PrincipalRef(payload.Principal).Valid() {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "principal is invalid")
		return
	}
	if payload.Refs != "" && !api.ValidGitRef(payload.Refs) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "refs is invalid")
		return
	}
	if !api.ValidGitGrantPermission(payload.Permission) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "permission must be R, RW, or RW+")
		return
	}

	result, err := handler.policyGranter(ctx, payload)
	if err != nil {
		writeAdminHTTPError(writer, err, "repository policy grant failed")
		return
	}
	if result.Repository == "" {
		result.Repository = payload.Repository
	}
	if result.Principal == "" {
		result.Principal = payload.Principal
	}
	if result.Refs == "" {
		result.Refs = payload.Refs
	}
	if result.Permission == "" {
		result.Permission = payload.Permission
	}
	writeAdminHTTPResult(writer, result)
}

// serveProtectHTTP handles authenticated declarative Git branch protection
// upgrades (`POST /_kodema/repositories/protect`).
func (handler *SmartHTTP) serveProtectHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.policyProtector == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "repository branch protection is not enabled")
		return
	}
	if !handler.authorizeAdminHTTP(ctx, writer, request, "repository branch protection") {
		return
	}
	var payload ProtectHTTPRequest
	if !decodeAdminHTTPJSON(writer, request, "repository protect", &payload) {
		return
	}
	payload.Repository = strings.TrimSuffix(strings.TrimSpace(payload.Repository), ".git")
	payload.ResourceID = strings.TrimSpace(payload.ResourceID)
	payload.Branch = strings.TrimSpace(payload.Branch)
	payload.Reviewer = strings.TrimSpace(payload.Reviewer)
	if payload.Branch == "" {
		payload.Branch = api.DefaultRepositoryBranch
	}
	if payload.Reviewer == "" {
		payload.Reviewer = api.DefaultRepositoryReviewerRole
	}
	if !api.ValidRepositoryName(payload.Repository) || payload.Repository == "admin" || strings.HasPrefix(payload.Repository, "admin/") {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid or reserved")
		return
	}
	if payload.ResourceID != "" && !validJournalID(payload.ResourceID) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "resource_id is invalid")
		return
	}
	if !api.ValidBranchName(payload.Branch) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "branch is invalid")
		return
	}
	if !validHumanRoleName(payload.Reviewer) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "reviewer role is invalid")
		return
	}

	result, err := handler.policyProtector(ctx, payload)
	if err != nil {
		writeAdminHTTPError(writer, err, "repository branch protection failed")
		return
	}
	if result.Repository == "" {
		result.Repository = payload.Repository
	}
	if result.Branch == "" {
		result.Branch = payload.Branch
	}
	if result.Reviewer == "" {
		result.Reviewer = payload.Reviewer
	}
	if result.ApproveRebase == "" {
		result.ApproveRebase = string(ApproveRebaseDisjoint)
	}
	writeAdminHTTPResult(writer, result)
}

func writeJSONError(writer http.ResponseWriter, status int, code, message string) {
	encoded, err := json.Marshal(api.Error{Code: code, Message: message})
	if err != nil {
		encoded = []byte(`{"code":"internal_failure","message":"internal failure"}`)
		status = http.StatusInternalServerError
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_, _ = writer.Write(encoded)
}

// serveExportScriptsHTTP handles authenticated script resolution and export
// over HTTP (`POST /_kodema/repositories/export-scripts`). It uses the exact
// same constant-time provisionToken boundary as POST /_kodema/repositories.
func (handler *SmartHTTP) serveExportScriptsHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.scriptExporter == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "script export is not enabled")
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeJSONError(writer, http.StatusMethodNotAllowed, api.CodeInvalidInput, "script export requires POST")
		return
	}
	if request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "query strings and fragments are not allowed")
		return
	}
	credential, ok := smartCredential(request)
	if !ok {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication is required")
		return
	}
	authorized := false
	if handler.provisionToken != nil {
		expected, err := handler.provisionToken()
		if err == nil && expected != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(expected)) == 1 {
			authorized = true
		}
	}
	if !authorized {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication failed")
		return
	}

	if request.Body == nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is empty")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, maxProvisionHTTPBodyBytes+1))
	if err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is unreadable")
		return
	}
	if int64(len(raw)) > maxProvisionHTTPBodyBytes {
		writeJSONError(writer, http.StatusRequestEntityTooLarge, api.CodeInvalidInput, "request body is too large")
		return
	}
	var payload ExportScriptsHTTPRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "invalid script export payload")
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "trailing data in script export payload")
		return
	}

	result, err := handler.scriptExporter(ctx, payload)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok {
			if code, ok := fault.CodeFor(class); ok {
				status, statusOK := api.HTTPStatus(string(code))
				if !statusOK {
					status = http.StatusInternalServerError
				}
				msg, _ := fault.MessageOf(err)
				if msg == "" {
					msg = string(code)
				}
				writeJSONError(writer, status, string(code), msg)
				return
			}
		}
		writeJSONError(writer, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "script export failed")
		return
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		writeJSONError(writer, http.StatusInternalServerError, api.CodeInternalFailure, "internal failure")
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(encoded)
}

// serveExportTemplateHTTP handles authorized compile-time template reads over
// HTTP (`POST /_kodema/repositories/export-template`). It uses the exact same
// constant-time provisionToken boundary as POST /_kodema/repositories/export-scripts.
func (handler *SmartHTTP) serveExportTemplateHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.templateExporter == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "template export is not enabled")
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeJSONError(writer, http.StatusMethodNotAllowed, api.CodeInvalidInput, "template export requires POST")
		return
	}
	if request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "query strings and fragments are not allowed")
		return
	}
	credential, ok := smartCredential(request)
	if !ok {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication is required")
		return
	}
	authorized := false
	if handler.provisionToken != nil {
		expected, err := handler.provisionToken()
		if err == nil && expected != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(expected)) == 1 {
			authorized = true
		}
	}
	if !authorized {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication failed")
		return
	}

	if request.Body == nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is empty")
		return
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, maxProvisionHTTPBodyBytes+1))
	if err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is unreadable")
		return
	}
	if int64(len(raw)) > maxProvisionHTTPBodyBytes {
		writeJSONError(writer, http.StatusRequestEntityTooLarge, api.CodeInvalidInput, "request body is too large")
		return
	}
	var payload ExportTemplateHTTPRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "invalid template export payload")
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "trailing data in template export payload")
		return
	}

	result, err := handler.templateExporter(ctx, payload)
	if err != nil {
		if class, ok := fault.ClassOf(err); ok {
			if code, ok := fault.CodeFor(class); ok {
				status, statusOK := api.HTTPStatus(string(code))
				if !statusOK {
					status = http.StatusInternalServerError
				}
				msg, _ := fault.MessageOf(err)
				if msg == "" {
					msg = string(code)
				}
				writeJSONError(writer, status, string(code), msg)
				return
			}
		}
		writeJSONError(writer, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "template export failed")
		return
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		writeJSONError(writer, http.StatusInternalServerError, api.CodeInternalFailure, "internal failure")
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(http.StatusOK)
	_, _ = writer.Write(encoded)
}

// serveRefHeadHTTP handles authenticated control-plane live ref-HEAD queries
// (`POST /_kodema/ref-head`). Only the configured shared provision token is
// accepted (constant-time compared), and the handler always verifies that
// resource_id matches the repository's authoritative policy binding before
// inspecting the repository ref.
func (handler *SmartHTTP) serveRefHeadHTTP(ctx context.Context, writer http.ResponseWriter, request *http.Request) {
	if handler.refHead == nil && handler.continuity == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "ref-head query is not enabled")
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writeJSONError(writer, http.StatusMethodNotAllowed, api.CodeInvalidInput, "ref-head query requires POST")
		return
	}
	if request.URL.RawQuery != "" || request.URL.ForceQuery || request.URL.Fragment != "" {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "query strings and fragments are not allowed")
		return
	}
	credential, ok := smartCredential(request)
	if !ok {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication is required")
		return
	}
	if handler.provisionToken == nil {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication failed")
		return
	}
	expected, err := handler.provisionToken()
	if err != nil {
		writeJSONError(writer, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "provision credential is unavailable")
		return
	}
	if expected == "" || subtle.ConstantTimeCompare([]byte(credential), []byte(expected)) != 1 {
		writer.Header().Set("WWW-Authenticate", `Bearer realm="kodema"`)
		writeJSONError(writer, http.StatusUnauthorized, api.CodeUnauthenticated, "authentication failed")
		return
	}

	if request.Body == nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is empty")
		return
	}
	limit := int64(maxProvisionHTTPBodyBytes)
	if request.URL.Path == KeepRefsHTTPPath {
		limit = 512 << 10 // 4096 full SHA-256 object names plus envelope
	}
	raw, err := io.ReadAll(io.LimitReader(request.Body, limit+1))
	if err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "request body is unreadable")
		return
	}
	if int64(len(raw)) > limit {
		writeJSONError(writer, http.StatusRequestEntityTooLarge, api.CodeInvalidInput, "request body is too large")
		return
	}
	var members map[string]json.RawMessage
	if request.URL.Path == KeepRefsHTTPPath || json.Unmarshal(raw, &members) == nil && members["tenant_id"] != nil {
		handler.serveContinuity(ctx, writer, request.URL.Path, raw)
		return
	}
	if handler.refHead == nil {
		writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "ref-head query is not enabled")
		return
	}
	var payload RefHeadHTTPRequest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "invalid ref-head query payload")
		return
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "trailing data in ref-head query payload")
		return
	}
	payload.Repository = strings.TrimSuffix(strings.TrimSpace(payload.Repository), ".git")
	payload.ResourceID = strings.TrimSpace(payload.ResourceID)
	payload.Ref = strings.TrimSpace(payload.Ref)
	if err := validateRepositoryName(payload.Repository); err != nil {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid")
		return
	}
	if !validJournalID(payload.ResourceID) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "resource_id is invalid")
		return
	}
	if !validExactRef(payload.Ref) {
		writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "ref is invalid")
		return
	}

	result, err := handler.refHead(ctx, payload)
	if err != nil {
		switch {
		case errors.Is(err, ErrResourceMismatch):
			writeJSONError(writer, http.StatusForbidden, api.CodeForbidden, "repository resource_id does not match authoritative policy binding")
		case errors.Is(err, ErrRepositoryUnregistered):
			writeJSONError(writer, http.StatusNotFound, api.CodeNotFound, "repository is not registered")
		case errors.Is(err, ErrInvalidRepository):
			writeJSONError(writer, http.StatusBadRequest, api.CodeInvalidInput, "repository name is invalid")
		default:
			if class, ok := fault.ClassOf(err); ok {
				if code, ok := fault.CodeFor(class); ok {
					status, statusOK := api.HTTPStatus(string(code))
					if !statusOK {
						status = http.StatusInternalServerError
					}
					msg, _ := fault.MessageOf(err)
					if msg == "" {
						msg = string(code)
					}
					writeJSONError(writer, status, string(code), msg)
					return
				}
			}
			writeJSONError(writer, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "ref-head resolution failed")
		}
		return
	}
	if result.Repository == "" {
		result.Repository = payload.Repository
	}
	if result.ResourceID == "" {
		result.ResourceID = payload.ResourceID
	}
	if result.Ref == "" {
		result.Ref = payload.Ref
	}
	status := http.StatusOK
	if !result.Found || result.Commit == "" || isNullObjectID(result.Commit) {
		result.Found = false
		result.Commit = ""
		result.Code = api.CodeNotFound
		result.Message = fmt.Sprintf("ref %q on repository %q does not exist (unborn or deleted)", result.Ref, result.Repository)
		status = http.StatusNotFound
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		writeJSONError(writer, http.StatusInternalServerError, api.CodeInternalFailure, "internal failure")
		return
	}
	writer.Header().Set("Content-Type", api.MediaType)
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_, _ = writer.Write(encoded)
}

func (handler *SmartHTTP) serveContinuity(ctx context.Context, w http.ResponseWriter, path string, raw []byte) {
	if handler.continuity == nil {
		writeJSONError(w, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "live Git unavailable")
		return
	}
	var result any
	var err error
	if path == KeepRefsHTTPPath {
		q, invalid := api.DecodeGitKeepRequest(raw)
		if invalid != nil {
			writeJSONError(w, http.StatusBadRequest, api.CodeInvalidInput, "invalid retention request")
			return
		}
		err = handler.continuity.KeepGit(ctx, q)
		result = api.GitKeepResult{GitRepository: q.GitRepository, Operation: q.Operation, GuardID: q.GuardID}
	} else {
		q, invalid := api.DecodeGitObservationRequest(raw)
		if invalid != nil {
			writeJSONError(w, http.StatusBadRequest, api.CodeInvalidInput, "invalid live observation")
			return
		}
		if q.AuthorizeOnly {
			err = handler.continuity.AuthorizeGitRepair(ctx, q)
			result = api.GitRepairAccessResult{GitObservationRequest: q, Authorized: err == nil}
		} else {
			result, err = handler.continuity.ObserveGit(ctx, q)
		}
	}
	if err != nil {
		switch class, _ := fault.ClassOf(err); class {
		case fault.Forbidden:
			writeJSONError(w, http.StatusForbidden, api.CodeForbidden, "Git access refused")
		case fault.NotFound:
			writeJSONError(w, http.StatusNotFound, api.CodeNotFound, "Git dependency missing")
		case fault.VersionConflict:
			writeJSONError(w, http.StatusConflict, api.CodeVersionConflict, "Git observation conflict")
		default:
			writeJSONError(w, http.StatusServiceUnavailable, api.CodeDependencyUnavailable, "live Git unavailable")
		}
		return
	}
	w.Header().Set("Content-Type", api.MediaType)
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(result)
}
