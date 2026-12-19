package server

import (
	"bytes"
	"container/list"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/identity"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
	"github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	opsapp "github.com/optimiware/kodema/internal/server/ops"
)

const (
	gitCompanionProvisionPath         = "/_kodema/repositories"
	gitCompanionGrantPath             = "/_kodema/repositories/grant"
	gitCompanionProtectPath           = "/_kodema/repositories/protect"
	gitCompanionExportScriptsPath     = "/_kodema/repositories/export-scripts"
	gitCompanionExportTemplatePath    = "/_kodema/repositories/export-template"
	gitCompanionRefHeadPath           = "/_kodema/ref-head"
	gitCompanionKeepPath              = "/_kodema/keep-refs"
	gitCompanionTenantPlaceholder     = "{tenant}"
	gitCompanionTenantCheckValue      = "tenant-check"
	gitCompanionMaxResponseBytes      = 64 << 10
	gitCompanionMaxTemplateResponse   = 256 << 10
	gitCompanionMaxExportResponse     = 2 << 20
	gitCompanionDefaultTimeout        = 30 * time.Second
	gitCompanionDefaultServiceID      = "git"
	gitCompanionDialTimeout           = 30 * time.Second
	gitCompanionDialKeepAlive         = 30 * time.Second
	gitCompanionMaxIdleConns          = 100
	gitCompanionIdleConnTimeout       = 90 * time.Second
	gitCompanionTLSHandshakeTimeout   = 10 * time.Second
	gitCompanionExpectContinueTimeout = 1 * time.Second
	maxScriptCacheEntries             = 64
	maxScriptCacheBytes               = 16 << 20
)

// GitCompanionConfig configures the Shell composition's optional HTTP boundary
// to the independent Userland Git companion (`kodema git serve`). Shell never
// accesses Git storage or `conf/git.conf` directly; it calls the Git companion
// over HTTP to provision repositories and derives default binding origins and
// clone URLs from this configuration.
type GitCompanionConfig struct {
	// Tenants explicitly selects companion-backed tenants in mixed
	// installations. Empty means all tenants; errors never change routing.
	Tenants []string
	// AdminURL is the base URL of the Git companion HTTP server (for example
	// "http://kodema-default-git:8081" or "https://git-{tenant}.svc:8081").
	// A "{tenant}" placeholder is replaced by the owning tenant ID per request.
	AdminURL string
	// PublicGitURL is the client-facing Git HTTP base URL used to render
	// clone_url (for example "https://127.0.0.1:8443/git" or
	// "https://kodema-git-{tenant}.kodema-system.svc.cluster.local:8443").
	// A "{tenant}" placeholder is replaced by the owning tenant ID per request.
	// When empty, it falls back to "<Installation.PublicURL>/git" when PublicURL
	// is set.
	PublicGitURL string
	// ServiceID is the default enforcing service ID for repository bindings
	// created via repository.create (for example "git" or "kodema-git-{tenant}").
	// A "{tenant}" placeholder is replaced by the owning tenant ID per request.
	// Defaults to "git".
	ServiceID string
	// TrustedOrigins are the default trusted origins for repository bindings
	// created via repository.create. Each entry may contain a "{tenant}"
	// placeholder that is replaced by the owning tenant ID per request. When
	// empty, defaults to the installation's public URL and workload URL
	// (deduplicated).
	TrustedOrigins []string
	// TokenFile is the path to the bearer token file presented to the Git
	// companion's provisioning endpoint (for example
	// "/etc/kodema/git-provision/{tenant}/token"). A "{tenant}" placeholder is
	// replaced by the validated owning tenant ID per request. It is read on
	// every request so rotations take effect without restarting the server.
	TokenFile string
	// CAFile optionally trusts a PEM CA certificate bundle when AdminURL uses
	// HTTPS.
	CAFile string
	// RoundTripper optionally overrides the HTTP transport (for tests).
	RoundTripper http.RoundTripper
}

func (cfg *GitCompanionConfig) validate() error {
	if cfg == nil {
		return nil
	}
	for _, tenant := range cfg.Tenants {
		if _, err := id.ParseTenantID(tenant); err != nil {
			return fault.New(fault.InvalidInput, "invalid Git companion tenant")
		}
	}
	adminURL := strings.TrimSpace(cfg.AdminURL)
	if adminURL == "" {
		return fault.New(fault.InvalidInput, "git companion configuration requires an admin URL")
	}
	if err := validateGitCompanionHTTPURL(strings.ReplaceAll(adminURL, gitCompanionTenantPlaceholder, gitCompanionTenantCheckValue), "git companion admin URL"); err != nil {
		return err
	}
	if cfg.PublicGitURL != "" {
		publicGitURL := strings.TrimSpace(cfg.PublicGitURL)
		if publicGitURL == "" {
			return fault.New(fault.InvalidInput, "git companion public git URL is empty")
		}
		if err := validateGitCompanionHTTPURL(strings.ReplaceAll(publicGitURL, gitCompanionTenantPlaceholder, gitCompanionTenantCheckValue), "git companion public git URL"); err != nil {
			return err
		}
	}
	if cfg.ServiceID != "" {
		expandedServiceID := strings.ReplaceAll(strings.TrimSpace(cfg.ServiceID), gitCompanionTenantPlaceholder, gitCompanionTenantCheckValue)
		if _, err := service.ParseServiceID(expandedServiceID); err != nil {
			return fault.Wrap(fault.InvalidInput, "git companion service ID is invalid", err)
		}
	}
	for _, rawOrigin := range cfg.TrustedOrigins {
		origin := strings.TrimRight(strings.TrimSpace(rawOrigin), "/")
		if origin == "" {
			return fault.New(fault.InvalidInput, "git companion trusted origin is empty")
		}
		expandedOrigin := strings.ReplaceAll(origin, gitCompanionTenantPlaceholder, gitCompanionTenantCheckValue)
		if err := resource.ValidateTrustedOrigins([]string{expandedOrigin}); err != nil {
			return fault.Wrap(fault.InvalidInput, "git companion trusted origin is invalid", err)
		}
	}
	if strings.TrimSpace(cfg.TokenFile) == "" {
		return fault.New(fault.InvalidInput, "git companion configuration requires a provision token file")
	}
	return nil
}

func validateGitCompanionHTTPURL(raw, label string) error {
	if strings.ContainsAny(raw, " \t\r\n") {
		return fault.New(fault.InvalidInput, label+" must be an absolute http(s) URL without userinfo, query or fragment")
	}
	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return fault.New(fault.InvalidInput, label+" must be an absolute http(s) URL without userinfo, query or fragment")
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return fault.New(fault.InvalidInput, label+" must use http or https")
	}
	return nil
}

type httpRepositoryProvisioner struct {
	tenants        []string
	adminURL       string
	publicGitURL   string
	serviceID      string
	trustedOrigins []string
	tokenFile      string
	client         *http.Client
	ownedTransport *http.Transport
	scriptCache    *scriptExportCache
}

var (
	_ opsapp.RepositoryProvisioner = (*httpRepositoryProvisioner)(nil)
	_ pipeline.ScriptResolver      = (*httpRepositoryProvisioner)(nil)
	_ pipeline.GitTemplateFetcher  = (*httpRepositoryProvisioner)(nil)
	_ ScriptExporter               = (*httpRepositoryProvisioner)(nil)
	_ readers.LiveRefHeadQuery     = (*httpRepositoryProvisioner)(nil)
	_ readers.CodingCompanion      = (*httpRepositoryProvisioner)(nil)
)

func newGitCompanionTransport() *http.Transport {
	return &http.Transport{
		Proxy: nil,
		DialContext: (&net.Dialer{
			Timeout:   gitCompanionDialTimeout,
			KeepAlive: gitCompanionDialKeepAlive,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          gitCompanionMaxIdleConns,
		IdleConnTimeout:       gitCompanionIdleConnTimeout,
		TLSHandshakeTimeout:   gitCompanionTLSHandshakeTimeout,
		ExpectContinueTimeout: gitCompanionExpectContinueTimeout,
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12},
	}
}

func newHTTPRepositoryProvisioner(cfg Config) (*httpRepositoryProvisioner, error) {
	if cfg.GitCompanion == nil {
		return nil, nil
	}
	if err := cfg.GitCompanion.validate(); err != nil {
		return nil, err
	}
	rt := cfg.GitCompanion.RoundTripper
	var ownedTransport *http.Transport
	if rt == nil {
		transport := newGitCompanionTransport()
		if caFile := strings.TrimSpace(cfg.GitCompanion.CAFile); caFile != "" {
			pemData, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fault.Wrap(fault.InvalidInput, "git companion CA file is unreadable", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemData) {
				return nil, fault.New(fault.InvalidInput, "git companion CA file contains no valid PEM certificate")
			}
			transport.TLSClientConfig.RootCAs = pool
		}
		ownedTransport = transport
		rt = transport
	}
	serviceID := strings.TrimSpace(cfg.GitCompanion.ServiceID)
	if serviceID == "" {
		serviceID = gitCompanionDefaultServiceID
	}
	publicGitURL := strings.TrimRight(strings.TrimSpace(cfg.GitCompanion.PublicGitURL), "/")
	if publicGitURL == "" {
		if pub := strings.TrimRight(strings.TrimSpace(cfg.Installation.PublicURL), "/"); pub != "" {
			publicGitURL = pub + "/git"
		}
	}
	origins := deriveDefaultGitTrustedOrigins(cfg.GitCompanion.TrustedOrigins, cfg.Installation.PublicURL, cfg.WorkloadURL)
	return &httpRepositoryProvisioner{
		tenants:        slices.Clone(cfg.GitCompanion.Tenants),
		adminURL:       strings.TrimRight(strings.TrimSpace(cfg.GitCompanion.AdminURL), "/"),
		publicGitURL:   publicGitURL,
		serviceID:      serviceID,
		trustedOrigins: origins,
		tokenFile:      strings.TrimSpace(cfg.GitCompanion.TokenFile),
		ownedTransport: ownedTransport,
		scriptCache:    newScriptExportCache(maxScriptCacheEntries, maxScriptCacheBytes),
		client: &http.Client{
			Transport: rt,
			Timeout:   gitCompanionDefaultTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

// Close releases idle connections on the composition-owned HTTP transport.
func (p *httpRepositoryProvisioner) Close(context.Context) error {
	if p == nil || p.ownedTransport == nil {
		return nil
	}
	p.ownedTransport.CloseIdleConnections()
	return nil
}

func deriveDefaultGitTrustedOrigins(explicit []string, publicURL, workloadURL string) []string {
	seen := make(map[string]bool)
	out := make([]string, 0, len(explicit)+2)
	add := func(raw string) {
		trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
		if trimmed == "" || seen[trimmed] {
			return
		}
		seen[trimmed] = true
		out = append(out, trimmed)
	}
	if len(explicit) > 0 {
		for _, origin := range explicit {
			add(origin)
		}
		return out
	}
	add(publicURL)
	add(workloadURL)
	return out
}

func expandGitCompanionTenant(template string, tenantID id.TenantID) string {
	if tenantID == "" || !strings.Contains(template, gitCompanionTenantPlaceholder) {
		return template
	}
	return strings.ReplaceAll(template, gitCompanionTenantPlaceholder, string(tenantID))
}

func (p *httpRepositoryProvisioner) DefaultServiceID(tenantID id.TenantID) string {
	return expandGitCompanionTenant(p.serviceID, tenantID)
}

func (p *httpRepositoryProvisioner) DefaultTrustedOrigins(tenantID id.TenantID) []string {
	if len(p.trustedOrigins) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(p.trustedOrigins))
	out := make([]string, 0, len(p.trustedOrigins))
	for _, raw := range p.trustedOrigins {
		expanded := strings.TrimRight(expandGitCompanionTenant(raw, tenantID), "/")
		if expanded == "" || seen[expanded] {
			continue
		}
		seen[expanded] = true
		out = append(out, expanded)
	}
	return out
}

func (p *httpRepositoryProvisioner) CloneURL(tenantID id.TenantID, repository string) string {
	repo := strings.TrimLeft(strings.TrimSpace(repository), "/")
	if p.publicGitURL == "" || repo == "" {
		return ""
	}
	if !strings.HasSuffix(repo, ".git") {
		repo += ".git"
	}
	baseURL := strings.TrimRight(expandGitCompanionTenant(p.publicGitURL, tenantID), "/")
	return baseURL + "/" + repo
}

type gitCompanionProvisionRequest struct {
	Repository    string `json:"repository"`
	ResourceID    string `json:"resource_id"`
	DefaultBranch string `json:"default_branch,omitempty"`
	Policy        string `json:"policy,omitempty"`
	Init          *bool  `json:"init,omitempty"`
}

type gitCompanionProvisionResponse struct {
	Repository    string `json:"repository"`
	ResourceID    string `json:"resource_id"`
	DefaultBranch string `json:"default_branch"`
	Policy        string `json:"policy,omitempty"`
	InitialCommit string `json:"initial_commit,omitempty"`
	Created       bool   `json:"created"`
}

type gitCompanionGrantRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id,omitempty"`
	Principal  string `json:"principal"`
	Refs       string `json:"refs,omitempty"`
	Permission string `json:"permission"`
}

type gitCompanionGrantResponse struct {
	Repository   string `json:"repository"`
	Principal    string `json:"principal"`
	Refs         string `json:"refs,omitempty"`
	Permission   string `json:"permission"`
	Changed      bool   `json:"changed"`
	PolicyCommit string `json:"policy_commit,omitempty"`
}

type gitCompanionProtectRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id,omitempty"`
	Branch     string `json:"branch,omitempty"`
	Reviewer   string `json:"reviewer,omitempty"`
}

type gitCompanionProtectResponse struct {
	Repository    string `json:"repository"`
	Branch        string `json:"branch"`
	Reviewer      string `json:"reviewer"`
	ApproveRebase string `json:"approve_rebase"`
	Changed       bool   `json:"changed"`
	PolicyCommit  string `json:"policy_commit,omitempty"`
}

type gitCompanionRefHeadRequest struct {
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id"`
	Ref        string `json:"ref"`
}

type gitCompanionRefHeadResponse struct {
	Code       string `json:"code,omitempty"`
	Message    string `json:"message,omitempty"`
	Repository string `json:"repository"`
	ResourceID string `json:"resource_id"`
	Ref        string `json:"ref"`
	Found      bool   `json:"found"`
	Commit     string `json:"commit,omitempty"`
}

func (p *httpRepositoryProvisioner) readCompanionToken(tenant id.TenantID) (id.TenantID, string, error) {
	resolvedTenant := tenant
	if strings.Contains(p.tokenFile, gitCompanionTenantPlaceholder) || strings.Contains(p.adminURL, gitCompanionTenantPlaceholder) {
		parsed, err := id.ParseTenantID(string(tenant))
		if err != nil {
			return "", "", fault.Wrap(fault.InvalidInput,
				"git companion tenant ID is invalid", err)
		}
		resolvedTenant = parsed
	}
	tokenFile := expandGitCompanionTenant(p.tokenFile, resolvedTenant)
	tokenBytes, err := os.ReadFile(tokenFile)
	if err != nil {
		return "", "", fault.Wrap(fault.DependencyUnavailable,
			"git companion provision credential is unavailable", err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		return "", "", fault.New(fault.DependencyUnavailable,
			"git companion provision credential is empty")
	}
	return resolvedTenant, token, nil
}

func (p *httpRepositoryProvisioner) doGitCompanionJSON(ctx context.Context, tenantID id.TenantID, path string, reqPayload any, respTarget any) (id.TenantID, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tenant, token, err := p.readCompanionToken(tenantID)
	if err != nil {
		return "", err
	}

	payload, err := json.Marshal(reqPayload)
	if err != nil {
		return "", fault.Wrap(fault.InternalFailure,
			"encode git companion request", err)
	}
	baseURL := expandGitCompanionTenant(p.adminURL, tenant)
	targetURL := strings.TrimRight(baseURL, "/") + path
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return "", fault.Wrap(fault.InternalFailure,
			"build git companion request", err)
	}
	httpReq.Header.Set("Content-Type", api.MediaType)
	httpReq.Header.Set("Accept", api.MediaType)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", fault.Wrap(fault.DependencyUnavailable,
			"git companion service is unavailable", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, gitCompanionMaxResponseBytes+1))
	if err != nil || len(body) > gitCompanionMaxResponseBytes {
		return "", fault.New(fault.DependencyUnavailable,
			"git companion returned an unreadable response")
	}
	if resp.StatusCode != http.StatusOK {
		if path == gitCompanionRefHeadPath || path == gitCompanionKeepPath {
			// No forwarded body, credentials, or observed values in errors.
			switch resp.StatusCode {
			case http.StatusForbidden:
				return "", fault.New(fault.Forbidden, "Git access refused")
			case http.StatusNotFound:
				var e api.Error
				if jsonv2.Unmarshal(body, &e) == nil && e.Code == api.CodeNotFound {
					return "", fault.New(fault.NotFound, "Git repository, target or object missing")
				}
			case http.StatusConflict:
				return "", fault.New(fault.VersionConflict, "Git observation conflict")
			}
			return "", fault.New(fault.DependencyUnavailable, "Git companion unavailable")
		}
		return "", mapGitCompanionError(resp.StatusCode, body)
	}
	if raw, ok := respTarget.(*json.RawMessage); ok {
		*raw = body // strict live-only codec below consumes the entire body
		return tenant, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(respTarget); err != nil {
		return "", fault.Wrap(fault.DependencyUnavailable,
			"git companion returned a malformed response", err)
	}
	return tenant, nil
}

func (p *httpRepositoryProvisioner) AuthorizeGitRepair(ctx context.Context, q api.GitObservationRequest) error {
	tenant := id.TenantID(q.TenantID)
	if !q.Valid() || !q.AuthorizeOnly || q.ServiceID != p.DefaultServiceID(tenant) || len(p.tenants) > 0 && !slices.Contains(p.tenants, q.TenantID) {
		return fault.New(fault.Forbidden, "Git binding refused")
	}
	var raw json.RawMessage
	if _, err := p.doGitCompanionJSON(ctx, tenant, gitCompanionRefHeadPath, q, &raw); err != nil {
		return err
	}
	var result api.GitRepairAccessResult
	if jsonv2.Unmarshal(raw, &result, jsonv2.RejectUnknownMembers(true)) != nil || !result.Authorized || !reflect.DeepEqual(result.GitObservationRequest, q) {
		return fault.New(fault.DependencyUnavailable, "unconfirmed Git authorization")
	}
	return nil
}

func (p *httpRepositoryProvisioner) ObserveGit(ctx context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	if len(p.tenants) > 0 && !slices.Contains(p.tenants, q.TenantID) {
		return api.GitObservationResult{}, fault.New(fault.DependencyUnavailable, "no live Git companion for this tenant")
	}
	tenant := id.TenantID(q.TenantID)
	if !q.Valid() || q.ServiceID != p.DefaultServiceID(tenant) {
		return api.GitObservationResult{}, fault.New(fault.Forbidden, "Git binding refused")
	}
	var raw json.RawMessage
	if _, err := p.doGitCompanionJSON(ctx, tenant, gitCompanionRefHeadPath, q, &raw); err != nil {
		return api.GitObservationResult{}, err
	}
	result, err := api.DecodeGitObservationResult(raw, q)
	if err != nil {
		return api.GitObservationResult{}, fault.New(fault.DependencyUnavailable, "unconfirmed Git observation")
	}
	return result, nil
}

func (p *httpRepositoryProvisioner) KeepGit(ctx context.Context, q api.GitKeepRequest) error {
	if len(p.tenants) > 0 && !slices.Contains(p.tenants, q.TenantID) {
		return fault.New(fault.DependencyUnavailable, "no live Git companion for this tenant")
	}
	tenant := id.TenantID(q.TenantID)
	if !q.Valid() || q.ServiceID != p.DefaultServiceID(tenant) {
		return fault.New(fault.Forbidden, "Git binding refused")
	}
	var raw json.RawMessage
	if _, err := p.doGitCompanionJSON(ctx, tenant, gitCompanionKeepPath, q, &raw); err != nil {
		return err
	}
	var result api.GitKeepResult
	if jsonv2.Unmarshal(raw, &result, jsonv2.RejectUnknownMembers(true)) != nil ||
		result.GitRepository != q.GitRepository || result.Operation != q.Operation || result.GuardID != q.GuardID {
		return fault.New(fault.DependencyUnavailable, "unconfirmed Git retention")
	}
	return nil
}

// ProtectLegacy covers historical paths absent from the live binding inventory.
// KeepGit supplies the same pinned tenant endpoint, token and response checks.
func (p *httpRepositoryProvisioner) ProtectLegacy(ctx context.Context, tenant string, oids []string) error {
	var nonce [16]byte
	rand.Read(nonce[:])
	return p.KeepGit(ctx, api.GitKeepRequest{
		GitRepository: api.GitRepository{TenantID: tenant, ServiceID: p.DefaultServiceID(id.TenantID(tenant))},
		Operation:     api.GitProtectLegacy, GuardID: hex.EncodeToString(nonce[:]), AddOnly: true, Attempts: oids,
	})
}

func (p *httpRepositoryProvisioner) ProvisionRepository(ctx context.Context, req opsapp.RepositoryProvisionRequest) (opsapp.RepositoryProvisionResult, error) {
	var decoded gitCompanionProvisionResponse
	tenant, err := p.doGitCompanionJSON(ctx, req.TenantID, gitCompanionProvisionPath, gitCompanionProvisionRequest{
		Repository:    req.Repository,
		ResourceID:    req.ResourceID,
		DefaultBranch: req.DefaultBranch,
		Policy:        req.Policy,
		Init:          req.Init,
	}, &decoded)
	if err != nil {
		return opsapp.RepositoryProvisionResult{}, err
	}
	repoName := decoded.Repository
	if repoName == "" {
		repoName = req.Repository
	}
	branch := decoded.DefaultBranch
	if branch == "" {
		branch = req.DefaultBranch
	}
	policy := decoded.Policy
	if policy == "" {
		policy = req.Policy
	}
	return opsapp.RepositoryProvisionResult{
		Repository:    repoName,
		DefaultBranch: branch,
		Policy:        policy,
		InitialCommit: decoded.InitialCommit,
		CloneURL:      p.CloneURL(tenant, repoName),
		Created:       decoded.Created,
	}, nil
}

func (p *httpRepositoryProvisioner) GrantRepository(ctx context.Context, req opsapp.RepositoryGrantRequest) (opsapp.RepositoryGrantResult, error) {
	var decoded gitCompanionGrantResponse
	if _, err := p.doGitCompanionJSON(ctx, req.TenantID, gitCompanionGrantPath, gitCompanionGrantRequest{
		Repository: req.Repository,
		ResourceID: req.ResourceID,
		Principal:  req.Principal,
		Refs:       req.Refs,
		Permission: req.Permission,
	}, &decoded); err != nil {
		return opsapp.RepositoryGrantResult{}, err
	}
	repoName := decoded.Repository
	if repoName == "" {
		repoName = req.Repository
	}
	principal := decoded.Principal
	if principal == "" {
		principal = req.Principal
	}
	refs := decoded.Refs
	if refs == "" {
		refs = req.Refs
	}
	perm := decoded.Permission
	if perm == "" {
		perm = req.Permission
	}
	return opsapp.RepositoryGrantResult{
		Repository:   repoName,
		Principal:    principal,
		Refs:         refs,
		Permission:   perm,
		Changed:      decoded.Changed,
		PolicyCommit: decoded.PolicyCommit,
	}, nil
}

func (p *httpRepositoryProvisioner) ProtectRepository(ctx context.Context, req opsapp.RepositoryProtectRequest) (opsapp.RepositoryProtectResult, error) {
	var decoded gitCompanionProtectResponse
	if _, err := p.doGitCompanionJSON(ctx, req.TenantID, gitCompanionProtectPath, gitCompanionProtectRequest{
		Repository: req.Repository,
		ResourceID: req.ResourceID,
		Branch:     req.Branch,
		Reviewer:   req.Reviewer,
	}, &decoded); err != nil {
		return opsapp.RepositoryProtectResult{}, err
	}
	repoName := decoded.Repository
	if repoName == "" {
		repoName = req.Repository
	}
	branch := decoded.Branch
	if branch == "" {
		branch = req.Branch
	}
	reviewer := decoded.Reviewer
	if reviewer == "" {
		reviewer = req.Reviewer
	}
	approveRebase := decoded.ApproveRebase
	if approveRebase == "" {
		approveRebase = api.DefaultRepositoryApproveRebaseMode
	}
	return opsapp.RepositoryProtectResult{
		Repository:    repoName,
		Branch:        branch,
		Reviewer:      reviewer,
		ApproveRebase: approveRebase,
		Changed:       decoded.Changed,
		PolicyCommit:  decoded.PolicyCommit,
	}, nil
}

// QueryRefHead queries the live Git companion (`POST /_kodema/ref-head`) for
// the current commit SHA of one anchored ref on a repository whose binding has
// already been verified in the owning project scope.
func (p *httpRepositoryProvisioner) QueryRefHead(
	ctx context.Context,
	tenantID id.TenantID,
	repository string,
	resourceID resource.ResourceID,
	ref string,
) (string, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tenant, token, err := p.readCompanionToken(tenantID)
	if err != nil {
		return "", false, err
	}
	payload, err := json.Marshal(gitCompanionRefHeadRequest{
		Repository: repository,
		ResourceID: string(resourceID),
		Ref:        ref,
	})
	if err != nil {
		return "", false, fault.Wrap(fault.InternalFailure,
			"encode git ref-head request", err)
	}
	baseURL := expandGitCompanionTenant(p.adminURL, tenant)
	targetURL := strings.TrimRight(baseURL, "/") + gitCompanionRefHeadPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return "", false, fault.Wrap(fault.InternalFailure,
			"build git ref-head request", err)
	}
	httpReq.Header.Set("Content-Type", api.MediaType)
	httpReq.Header.Set("Accept", api.MediaType)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", false, ctxErr
		}
		return "", false, fault.Wrap(fault.DependencyUnavailable,
			"git companion service is unavailable", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, gitCompanionMaxResponseBytes+1))
	if err != nil || len(body) > gitCompanionMaxResponseBytes {
		return "", false, fault.New(fault.DependencyUnavailable,
			"git companion returned an unreadable response")
	}
	if resp.StatusCode == http.StatusNotFound {
		var decoded gitCompanionRefHeadResponse
		if err := json.Unmarshal(body, &decoded); err == nil && !decoded.Found && decoded.Repository != "" {
			return "", false, nil
		}
		return "", false, mapGitCompanionError(resp.StatusCode, body)
	}
	if resp.StatusCode != http.StatusOK {
		return "", false, mapGitCompanionError(resp.StatusCode, body)
	}
	var decoded gitCompanionRefHeadResponse
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return "", false, fault.Wrap(fault.DependencyUnavailable,
			"git companion returned a malformed ref-head response", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return "", false, fault.New(fault.DependencyUnavailable,
			"git companion returned trailing data in ref-head response")
	}
	if !decoded.Found {
		return "", false, nil
	}
	return strings.TrimSpace(decoded.Commit), true, nil
}

func mapGitCompanionError(status int, body []byte) error {
	if status == http.StatusUnauthorized {
		return fault.New(fault.DependencyUnavailable, "git companion rejected the server provision credential")
	}
	if status >= 300 && status < 400 {
		return fault.New(fault.DependencyUnavailable, fmt.Sprintf("git companion returned unexpected redirect status %d", status))
	}
	var apiErr api.Error
	if err := json.Unmarshal(body, &apiErr); err == nil && apiErr.Code != "" {
		if class, ok := fault.ClassFor(fault.Code(apiErr.Code)); ok {
			msg := strings.TrimSpace(apiErr.Message)
			if msg == "" {
				msg = string(class)
			}
			return fault.New(class, msg)
		}
	}
	switch status {
	case http.StatusBadRequest:
		return fault.New(fault.InvalidInput, "git companion refused the repository request")
	case http.StatusForbidden:
		return fault.New(fault.Forbidden, "git companion refused repository access")
	case http.StatusNotFound:
		return fault.New(fault.NotFound, "git companion reported resource or ref not found")
	case http.StatusConflict:
		return fault.New(fault.VersionConflict, "repository already exists with a conflicting resource binding")
	case http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusBadGateway:
		return fault.New(fault.DependencyUnavailable, "git companion service is temporarily unavailable")
	default:
		return fault.New(fault.DependencyUnavailable, fmt.Sprintf("git companion returned status %d", status))
	}
}

type gitCompanionActor struct {
	Roles     []string `json:"roles,omitempty"`
	Execution bool     `json:"execution,omitempty"`
	ServiceID string   `json:"service_id,omitempty"`
}

type gitCompanionExportScriptsRequest struct {
	TenantID    string             `json:"tenant_id,omitempty"`
	Repository  string             `json:"repository"`
	Ref         string             `json:"ref,omitempty"`
	Commit      string             `json:"commit,omitempty"`
	Path        string             `json:"path,omitempty"`
	ResolveOnly bool               `json:"resolve_only,omitempty"`
	Actor       *gitCompanionActor `json:"actor,omitempty"`
}

type gitCompanionExportedScriptFile struct {
	Path       string `json:"path"`
	Size       int64  `json:"size"`
	Executable bool   `json:"executable"`
	DataBase64 string `json:"data_base64,omitempty"`
}

type gitCompanionExportScriptsResponse struct {
	Repository   string                           `json:"repository"`
	Commit       string                           `json:"commit"`
	ResolvedPath string                           `json:"resolved_path,omitempty"`
	Files        []gitCompanionExportedScriptFile `json:"files"`
}

func gitActorFromPrincipal(scope tenancy.Scope, actor authorize.Principal) (*gitCompanionActor, error) {
	if !actor.Enabled {
		return nil, fault.New(fault.Forbidden, "actor is disabled")
	}
	if actor.Scope.TenantID == "" || !actor.Scope.Contains(scope) {
		return nil, fault.New(fault.Forbidden, "actor scope does not match admission scope")
	}
	switch actor.Kind {
	case identity.KindHuman:
		if len(actor.Roles) == 0 {
			return nil, fault.New(fault.Forbidden, "actor holds no roles to read script repositories")
		}
		roles := make([]string, len(actor.Roles))
		for index, role := range actor.Roles {
			roles[index] = string(role)
		}
		return &gitCompanionActor{Roles: roles}, nil
	case identity.KindService:
		if actor.ID == "" {
			return nil, fault.New(fault.Forbidden, "service actor identity is empty")
		}
		return &gitCompanionActor{ServiceID: string(actor.ID)}, nil
	case identity.KindExecution:
		return &gitCompanionActor{Execution: true}, nil
	default:
		return nil, fault.New(fault.Forbidden, "actor identity is required to authorize script repositories")
	}
}

// ResolveScripts authorizes every declared script mount against the tenant's
// Git companion (committed admin/conf/git.conf), pins each mount to its exact
// 40-hex commit SHA and resolved path, and enforces aggregate file-count,
// total-byte, and cross-repository path-collision bounds before admission
// commits.
func (p *httpRepositoryProvisioner) ResolveScripts(
	ctx context.Context,
	scope tenancy.Scope,
	actor authorize.Principal,
	mounts []definition.ScriptMount,
) ([]definition.ScriptMount, error) {
	if len(mounts) == 0 {
		return nil, nil
	}
	if err := scope.Validate(); err != nil {
		return nil, err
	}
	if err := definition.ValidateScriptMounts(mounts); err != nil {
		return nil, err
	}
	gitActor, err := gitActorFromPrincipal(scope, actor)
	if err != nil {
		return nil, err
	}

	pinned := make([]definition.ScriptMount, 0, len(mounts))
	seenPaths := make(map[string]string)
	var (
		totalFiles int
		totalBytes int64
	)
	for _, mount := range mounts {
		resp, err := p.callExportScripts(ctx, scope.TenantID, gitCompanionExportScriptsRequest{
			TenantID:    string(scope.TenantID),
			Repository:  mount.Repository,
			Ref:         mount.Ref,
			Commit:      mount.Commit,
			Path:        mount.Path,
			ResolveOnly: true,
			Actor:       gitActor,
		})
		if err != nil {
			return nil, err
		}
		if !definition.IsHexCommit(resp.Commit) {
			return nil, fault.New(fault.DependencyUnavailable,
				fmt.Sprintf("git companion returned an invalid commit for script repository %q", mount.Repository))
		}
		if resp.ResolvedPath != "" {
			if err := definition.ValidateScriptPath(resp.ResolvedPath); err != nil {
				return nil, fault.Wrap(fault.DependencyUnavailable,
					fmt.Sprintf("git companion returned an invalid resolved script path for %q", mount.Repository), err)
			}
		}
		if len(resp.Files) == 0 {
			return nil, fault.New(fault.NotFound,
				fmt.Sprintf("script repository %q contains no files", mount.Repository))
		}
		for _, file := range resp.Files {
			if err := definition.ValidateScriptFilePath(file.Path); err != nil {
				return nil, err
			}
			if file.Size < 0 {
				return nil, fault.New(fault.DependencyUnavailable, "git companion returned a negative script file size")
			}
			if prevRepo, dup := seenPaths[file.Path]; dup {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("script path %q collides between repositories %q and %q", file.Path, prevRepo, mount.Repository))
			}
			for existingPath, existingRepo := range seenPaths {
				if scriptPathsCollide(existingPath, file.Path) {
					return nil, fault.New(fault.InvalidInput,
						fmt.Sprintf("script path %q from %q collides with %q from %q", file.Path, mount.Repository, existingPath, existingRepo))
				}
			}
			seenPaths[file.Path] = mount.Repository
			totalFiles++
			if totalFiles > definition.MaxScriptFiles {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("merged script mounts exceed maximum of %d files", definition.MaxScriptFiles))
			}
			totalBytes += file.Size
			if totalBytes > definition.MaxScriptTotalBytes {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("merged script mounts exceed maximum total size of %d bytes", definition.MaxScriptTotalBytes))
			}
		}
		resolvedMount := mount
		resolvedMount.Commit = resp.Commit
		resolvedMount.Path = resp.ResolvedPath
		pinned = append(pinned, resolvedMount)
	}
	return pinned, nil
}

// ExportScripts materializes the read-only script files for a container's
// admission-pinned script mounts, consulting the bounded in-memory cache keyed
// by immutable (tenantID, repository, commit, path) before calling the Git
// companion.
func (p *httpRepositoryProvisioner) ExportScripts(
	ctx context.Context,
	tenantID id.TenantID,
	mounts []definition.ScriptMount,
) ([]reconcile.ScriptFile, error) {
	if len(mounts) == 0 {
		return nil, nil
	}
	if _, err := id.ParseTenantID(string(tenantID)); err != nil {
		return nil, fault.Wrap(fault.InvalidInput, "script export tenant ID is invalid", err)
	}
	if err := definition.ValidateScriptMounts(mounts); err != nil {
		return nil, err
	}

	merged := make([]reconcile.ScriptFile, 0)
	seenPaths := make(map[string]string)
	var totalBytes int64
	for _, mount := range mounts {
		if !definition.IsHexCommit(mount.Commit) {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script mount %q is not pinned to a 40-hex commit", mount.Repository))
		}
		files, err := p.exportOnePinnedMount(ctx, tenantID, mount)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if err := definition.ValidateScriptFilePath(file.Path); err != nil {
				return nil, err
			}
			if prevRepo, dup := seenPaths[file.Path]; dup {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("script path %q collides between repositories %q and %q", file.Path, prevRepo, mount.Repository))
			}
			for existingPath, existingRepo := range seenPaths {
				if scriptPathsCollide(existingPath, file.Path) {
					return nil, fault.New(fault.InvalidInput,
						fmt.Sprintf("script path %q from %q collides with %q from %q", file.Path, mount.Repository, existingPath, existingRepo))
				}
			}
			seenPaths[file.Path] = mount.Repository
			if len(merged)+1 > definition.MaxScriptFiles {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("merged script mounts exceed maximum of %d files", definition.MaxScriptFiles))
			}
			totalBytes += int64(len(file.Data))
			if totalBytes > definition.MaxScriptTotalBytes {
				return nil, fault.New(fault.InvalidInput,
					fmt.Sprintf("merged script mounts exceed maximum total size of %d bytes", definition.MaxScriptTotalBytes))
			}
			merged = append(merged, file)
		}
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i].Path < merged[j].Path })
	return merged, nil
}

func (p *httpRepositoryProvisioner) exportOnePinnedMount(
	ctx context.Context,
	tenantID id.TenantID,
	mount definition.ScriptMount,
) ([]reconcile.ScriptFile, error) {
	key := scriptCacheKey{
		tenantID:   tenantID,
		repository: mount.Repository,
		commit:     mount.Commit,
		path:       mount.Path,
	}
	if p.scriptCache != nil {
		if cached, ok := p.scriptCache.get(key); ok {
			return cached, nil
		}
	}
	resp, err := p.callExportScripts(ctx, tenantID, gitCompanionExportScriptsRequest{
		TenantID:    string(tenantID),
		Repository:  mount.Repository,
		Commit:      mount.Commit,
		Path:        mount.Path,
		ResolveOnly: false,
	})
	if err != nil {
		return nil, err
	}
	if resp.Commit != mount.Commit {
		return nil, fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned commit %q; expected pinned %q", resp.Commit, mount.Commit))
	}
	if len(resp.Files) == 0 {
		return nil, fault.New(fault.NotFound,
			fmt.Sprintf("script repository %q contains no files at pinned commit %q", mount.Repository, mount.Commit))
	}
	if len(resp.Files) > definition.MaxScriptFiles {
		return nil, fault.New(fault.InvalidInput,
			fmt.Sprintf("script repository %q exceeds maximum of %d files", mount.Repository, definition.MaxScriptFiles))
	}
	files := make([]reconcile.ScriptFile, 0, len(resp.Files))
	var mountBytes int64
	for _, item := range resp.Files {
		if err := definition.ValidateScriptFilePath(item.Path); err != nil {
			return nil, err
		}
		data, err := base64.StdEncoding.DecodeString(item.DataBase64)
		if err != nil {
			return nil, fault.Wrap(fault.DependencyUnavailable,
				fmt.Sprintf("git companion returned malformed base64 for script %q", item.Path), err)
		}
		if item.Size < 0 || int64(len(data)) != item.Size {
			return nil, fault.New(fault.DependencyUnavailable,
				fmt.Sprintf("git companion returned size mismatch for script %q", item.Path))
		}
		mountBytes += int64(len(data))
		if mountBytes > definition.MaxScriptTotalBytes {
			return nil, fault.New(fault.InvalidInput,
				fmt.Sprintf("script repository %q exceeds maximum total size of %d bytes", mount.Repository, definition.MaxScriptTotalBytes))
		}
		files = append(files, reconcile.ScriptFile{
			Path:       item.Path,
			Data:       data,
			Executable: item.Executable,
		})
	}
	if p.scriptCache != nil {
		p.scriptCache.put(key, files)
	}
	return cloneScriptFiles(files), nil
}

func (p *httpRepositoryProvisioner) callExportScripts(
	ctx context.Context,
	tenantID id.TenantID,
	req gitCompanionExportScriptsRequest,
) (gitCompanionExportScriptsResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tenant := tenantID
	if strings.Contains(p.tokenFile, gitCompanionTenantPlaceholder) || strings.Contains(p.adminURL, gitCompanionTenantPlaceholder) {
		parsed, err := id.ParseTenantID(string(tenantID))
		if err != nil {
			return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.InvalidInput,
				"git companion tenant ID is invalid", err)
		}
		tenant = parsed
	}
	tokenFile := expandGitCompanionTenant(p.tokenFile, tenant)
	tokenBytes, err := os.ReadFile(tokenFile)
	if err != nil {
		return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"git companion provision credential is unavailable", err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	if token == "" {
		return gitCompanionExportScriptsResponse{}, fault.New(fault.DependencyUnavailable,
			"git companion provision credential is empty")
	}

	payload, err := json.Marshal(req)
	if err != nil {
		return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.InternalFailure,
			"encode git script export request", err)
	}
	baseURL := expandGitCompanionTenant(p.adminURL, tenant)
	targetURL := strings.TrimRight(baseURL, "/") + gitCompanionExportScriptsPath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.InternalFailure,
			"build git script export request", err)
	}
	httpReq.Header.Set("Content-Type", api.MediaType)
	httpReq.Header.Set("Accept", api.MediaType)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return gitCompanionExportScriptsResponse{}, ctxErr
		}
		return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"git companion service is unavailable", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, gitCompanionMaxExportResponse+1))
	if err != nil || len(body) > gitCompanionMaxExportResponse {
		return gitCompanionExportScriptsResponse{}, fault.New(fault.DependencyUnavailable,
			"git companion returned an unreadable script export response")
	}
	if resp.StatusCode != http.StatusOK {
		return gitCompanionExportScriptsResponse{}, mapGitCompanionError(resp.StatusCode, body)
	}
	var decoded gitCompanionExportScriptsResponse
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return gitCompanionExportScriptsResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"git companion returned a malformed script export response", err)
	}
	return decoded, nil
}

type gitCompanionExportTemplateRequest struct {
	TenantID   string             `json:"tenant_id,omitempty"`
	Repository string             `json:"repository"`
	Ref        string             `json:"ref"`
	Path       string             `json:"path"`
	Actor      *gitCompanionActor `json:"actor,omitempty"`
}

type gitCompanionExportTemplateResponse struct {
	Repository    string `json:"repository"`
	Commit        string `json:"commit"`
	Path          string `json:"path"`
	Size          int64  `json:"size"`
	ContentBase64 string `json:"content_base64"`
}

// FetchGitTemplate authorizes and fetches one compile-time `uses: git://...`
// template file from the tenant's Git companion (`POST /_kodema/repositories/export-template`).
func (p *httpRepositoryProvisioner) FetchGitTemplate(
	ctx context.Context,
	scope tenancy.Scope,
	actor authorize.Principal,
	req pipeline.GitTemplateRequest,
) (pipeline.GitTemplateResult, error) {
	if err := scope.Validate(); err != nil {
		return pipeline.GitTemplateResult{}, err
	}
	gitActor, err := gitActorFromPrincipal(scope, actor)
	if err != nil {
		return pipeline.GitTemplateResult{}, err
	}
	resp, err := p.callExportTemplate(ctx, scope.TenantID, gitCompanionExportTemplateRequest{
		TenantID:   string(scope.TenantID),
		Repository: req.Repository,
		Ref:        req.Ref,
		Path:       req.Path,
		Actor:      gitActor,
	})
	if err != nil {
		return pipeline.GitTemplateResult{}, err
	}
	if !definition.IsHexCommit(resp.Commit) {
		return pipeline.GitTemplateResult{}, fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned an invalid commit for template repository %q", req.Repository))
	}
	if resp.Repository != req.Repository {
		return pipeline.GitTemplateResult{}, fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned unexpected repository %q for template request %q", resp.Repository, req.Repository))
	}
	if resp.Path != req.Path {
		return pipeline.GitTemplateResult{}, fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned unexpected path %q for template request %q", resp.Path, req.Path))
	}
	if resp.Size < 0 || resp.Size > pipeline.MaxGitTemplateBytes {
		return pipeline.GitTemplateResult{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template file %q exceeds maximum size of %d bytes", req.Path, pipeline.MaxGitTemplateBytes))
	}
	content, err := base64.StdEncoding.DecodeString(resp.ContentBase64)
	if err != nil {
		return pipeline.GitTemplateResult{}, fault.Wrap(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned malformed base64 for template %q", req.Path), err)
	}
	if int64(len(content)) != resp.Size {
		return pipeline.GitTemplateResult{}, fault.New(fault.DependencyUnavailable,
			fmt.Sprintf("git companion returned size mismatch for template %q", req.Path))
	}
	if len(content) > pipeline.MaxGitTemplateBytes {
		return pipeline.GitTemplateResult{}, fault.New(fault.InvalidInput,
			fmt.Sprintf("template file %q exceeds maximum size of %d bytes", req.Path, pipeline.MaxGitTemplateBytes))
	}
	return pipeline.GitTemplateResult{
		Content:     content,
		ResolvedSHA: resp.Commit,
	}, nil
}

func (p *httpRepositoryProvisioner) callExportTemplate(
	ctx context.Context,
	tenantID id.TenantID,
	req gitCompanionExportTemplateRequest,
) (gitCompanionExportTemplateResponse, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	tenant, token, err := p.readCompanionToken(tenantID)
	if err != nil {
		return gitCompanionExportTemplateResponse{}, err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return gitCompanionExportTemplateResponse{}, fault.Wrap(fault.InternalFailure,
			"encode git template export request", err)
	}
	baseURL := expandGitCompanionTenant(p.adminURL, tenant)
	targetURL := strings.TrimRight(baseURL, "/") + gitCompanionExportTemplatePath
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		return gitCompanionExportTemplateResponse{}, fault.Wrap(fault.InternalFailure,
			"build git template export request", err)
	}
	httpReq.Header.Set("Content-Type", api.MediaType)
	httpReq.Header.Set("Accept", api.MediaType)
	httpReq.Header.Set("Authorization", "Bearer "+token)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return gitCompanionExportTemplateResponse{}, ctxErr
		}
		return gitCompanionExportTemplateResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"git companion service is unavailable", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, gitCompanionMaxTemplateResponse+1))
	if err != nil || len(body) > gitCompanionMaxTemplateResponse {
		return gitCompanionExportTemplateResponse{}, fault.New(fault.DependencyUnavailable,
			"git companion returned an unreadable template export response")
	}
	if resp.StatusCode != http.StatusOK {
		return gitCompanionExportTemplateResponse{}, mapGitCompanionError(resp.StatusCode, body)
	}
	var decoded gitCompanionExportTemplateResponse
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decoded); err != nil {
		return gitCompanionExportTemplateResponse{}, fault.Wrap(fault.DependencyUnavailable,
			"git companion returned a malformed template export response", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return gitCompanionExportTemplateResponse{}, fault.New(fault.DependencyUnavailable,
			"git companion returned trailing data in template export response")
	}
	return decoded, nil
}

func scriptPathsCollide(left, right string) bool {
	if left == right {
		return true
	}
	return strings.HasPrefix(left, right+"/") || strings.HasPrefix(right, left+"/")
}

func cloneScriptFiles(files []reconcile.ScriptFile) []reconcile.ScriptFile {
	if len(files) == 0 {
		return nil
	}
	out := make([]reconcile.ScriptFile, len(files))
	for i, f := range files {
		out[i] = reconcile.ScriptFile{
			Path:       f.Path,
			Data:       append([]byte(nil), f.Data...),
			Executable: f.Executable,
		}
	}
	return out
}

type scriptCacheKey struct {
	tenantID   id.TenantID
	repository string
	commit     string
	path       string
}

type scriptCacheEntry struct {
	key   scriptCacheKey
	files []reconcile.ScriptFile
	bytes int64
}

type scriptExportCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int64
	totalBytes int64
	items      map[scriptCacheKey]*list.Element
	order      *list.List
}

func newScriptExportCache(maxEntries int, maxBytes int64) *scriptExportCache {
	return &scriptExportCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		items:      make(map[scriptCacheKey]*list.Element),
		order:      list.New(),
	}
}

func (c *scriptExportCache) get(key scriptCacheKey) ([]reconcile.ScriptFile, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.items[key]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(elem)
	entry := elem.Value.(*scriptCacheEntry)
	return cloneScriptFiles(entry.files), true
}

func (c *scriptExportCache) put(key scriptCacheKey, files []reconcile.ScriptFile) {
	var size int64
	for _, f := range files {
		size += int64(len(f.Data))
	}
	if size > c.maxBytes || c.maxEntries <= 0 {
		return
	}
	copied := cloneScriptFiles(files)

	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*scriptCacheEntry)
		c.totalBytes -= entry.bytes
		entry.files = copied
		entry.bytes = size
		c.totalBytes += size
		c.order.MoveToFront(elem)
	} else {
		entry := &scriptCacheEntry{key: key, files: copied, bytes: size}
		elem := c.order.PushFront(entry)
		c.items[key] = elem
		c.totalBytes += size
	}
	for c.order.Len() > c.maxEntries || c.totalBytes > c.maxBytes {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		entry := oldest.Value.(*scriptCacheEntry)
		delete(c.items, entry.key)
		c.totalBytes -= entry.bytes
		c.order.Remove(oldest)
	}
}
