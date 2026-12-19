package git

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// Sentinel errors reported by the independent Git service. Every refusal that
// is part of the contract is distinguishable with errors.Is.
var (
	// ErrInvalidRepository reports a malformed tenant-relative repository name.
	ErrInvalidRepository = errors.New("invalid repository name")
	// ErrRepositoryUnknown reports a repository the tenant config does not name.
	ErrRepositoryUnknown = errors.New("repository is not configured")
	// ErrPolicyDenied reports an attempt the ordered rules refuse.
	ErrPolicyDenied = errors.New("access rules refuse the attempt")
	// ErrApprovalRequired reports an approval-guarded ref without approval.
	ErrApprovalRequired = errors.New("approval is required")
	// ErrStaleBase reports an observed ref that is not the expected base.
	ErrStaleBase = errors.New("observed ref is not the expected base")
	// ErrUncertain reports a ref effect that may or may not have happened.
	ErrUncertain = errors.New("ref effect outcome is uncertain")
	// ErrNoJournalEntry reports a recovery without a durable receive entry.
	ErrNoJournalEntry = errors.New("no journal entry for the source event")
	// ErrSourceEventConflict reports a stable source event reused with
	// different content.
	ErrSourceEventConflict = errors.New("source event id was reused with different content")
	// ErrResourceMismatch reports a repository whose configured static resource
	// identity and committed policy `option resource` declaration disagree.
	ErrResourceMismatch = errors.New("repository resource id disagrees with policy")
)

// RefusalError carries sanitized, credential-free refusal diagnostics for
// structured server logs and safe one-line Git client messages while
// preserving errors.Is matching against Cause.
type RefusalError struct {
	// Category is a stable machine-readable refusal category for logs.
	Category string
	// ClientMessage is a sanitized one-line reason suffix safe for the Git client.
	ClientMessage string
	// ActorID is the verified principal id when verification succeeded; it is
	// never a credential or actor handle.
	ActorID string
	// Ref is the target ref associated with the refusal when known.
	Ref string
	// Cause is the underlying sentinel or wrapped error.
	Cause error
}

// Error returns a sanitized description of the refusal.
func (err *RefusalError) Error() string {
	if err == nil {
		return ""
	}
	if err.ClientMessage != "" && err.Cause != nil {
		return fmt.Sprintf("%s: %v", err.ClientMessage, err.Cause)
	}
	if err.Cause != nil {
		return err.Cause.Error()
	}
	return err.ClientMessage
}

// Unwrap exposes the underlying cause for errors.Is / errors.As.
func (err *RefusalError) Unwrap() error {
	if err == nil {
		return nil
	}
	return err.Cause
}

// PolicySource supplies the current parsed tenant git.conf. The service reads
// it for every attempt and never caches the rules, so an accepted admin push
// changes the next attempt.
type PolicySource interface {
	Current(context.Context) (Config, error)
}

// CandidateChecks reads independent, immutable passing checks. The trust
// boundary is the service configuration, never a workload or push option.
type CandidateChecks interface {
	PassingCheck(ctx context.Context, resource, ref, candidate string) (checkID string, err error)
}

// ServiceConfig is the complete dependency set of one tenant-bound Git service.
// Every boundary is required: a missing seam would silently skip verification,
// journaling or observation.
type ServiceConfig struct {
	// ReceivePending vetoes old-tip refusal while a native receive may
	// still apply, including after a worker restart.
	ReceivePending func(string) bool
	// ManagedSettled refuses a new managed receive while the previous
	// journal entry for this repository and ref is unresolved.
	ManagedSettled      func(context.Context, string, string) error
	Checks              CandidateChecks
	RequireAppliedCheck bool
	TenantID            id.TenantID
	Storage             Storage
	Policies            PolicySource
	Executor            CommandExecutor
	Observer            RefObserver
	Journal             JournalStore
	Verify              VerificationClient
	Retention           RetentionQuery
	Clock               Clock
	ResourceIDs         map[string]string
}

// UpdateRequest is one received ref update attempt.
type UpdateRequest struct {
	WorkAttempt *api.WorkAttempt
	// ResourceID is the registered resource metadata identity.
	ResourceID string
	// Repository is the tenant-relative repository name.
	Repository string
	// Ref is an anchored ref; it is never a rule prefix.
	Ref string
	// ExpectedBase is the observed base; empty means the ref must not exist.
	ExpectedBase string
	// Candidate is the new commit; a delete has no journal representation.
	Candidate string
	// ApprovedBase and ApprovedCandidate optionally identify an earlier
	// approved `(expected_base, candidate)` pair supplied via Git push options
	// (`kodema.approved_base` and `kodema.approved_candidate`) for opt-in
	// `option approve-rebase.<ref> = disjoint` verification.
	ApprovedBase      string
	ApprovedCandidate string
	// DecisionID optionally identifies an immutable cross-execution approval
	// decision supplied via Git push option (`kodema.decision_id`).
	DecisionID string
	// ActorCredential is the forwarded actor credential. It is used only for
	// verification and is never persisted.
	ActorCredential string
	// SourceEventID is the stable receive-event identity.
	SourceEventID string
}

// UpdateResult is the settled outcome of one serialized receive attempt.
type UpdateResult struct {
	Entry    JournalEntry
	Ref      RefState
	Report   api.ReportResponse
	Reported bool
}

// RecoveryResult is the reconciliation of one durable receive entry.
type RecoveryResult struct {
	Entry    JournalEntry
	Outcome  RecoveryOutcome
	Report   api.ReportResponse
	Reported bool
}

// RetentionPlan is the retained-commit discovery result for one repository.
type RetentionPlan struct {
	Repository string
	Commits    []string
	Pages      int
}

// BackupManifest is one tenant-scoped backup description. It carries no
// credential material.
type BackupManifest struct {
	TenantID   id.TenantID
	Repository string
	Path       string
	Refs       []RefState
	Retained   []string
}

// Service is the tenant-bound independent Git service. It implements the
// smart-HTTP read authorization seam and the atomic ref receive sequence. It
// starts no process itself and never imports Shell or Kernel internals.
type Service struct {
	receivePending      func(string) bool
	managedSettled      func(context.Context, string, string) error
	checks              CandidateChecks
	requireAppliedCheck bool
	tenant              id.TenantID
	storage             Storage
	policies            PolicySource
	executor            CommandExecutor
	observer            RefObserver
	journal             JournalStore
	verify              VerificationClient
	retention           RetentionQuery
	clock               Clock
	keepRefs            *KeepRefStore
	resourceIDs         map[string]string

	locks lockTable
}

// NewService validates the tenant and every boundary and returns the service.
func NewService(config ServiceConfig) (*Service, error) {
	tenant, err := id.ParseTenantID(string(config.TenantID))
	if err != nil {
		return nil, fmt.Errorf("git service tenant: %w", err)
	}
	switch {
	case config.RequireAppliedCheck && config.Checks == nil:
		return nil, fmt.Errorf("applied candidate checks are required but no evidence source is configured")
	case config.Storage == nil:
		return nil, fmt.Errorf("git service storage boundary is missing")
	case config.Policies == nil:
		return nil, fmt.Errorf("git service policy source is missing")
	case config.Executor == nil:
		return nil, fmt.Errorf("git service command executor is missing")
	case config.Observer == nil:
		return nil, fmt.Errorf("git service ref observer is missing")
	case config.Journal == nil:
		return nil, fmt.Errorf("git service journal is missing")
	case config.Verify == nil:
		return nil, fmt.Errorf("git service verification client is missing")
	case config.Retention == nil:
		return nil, fmt.Errorf("git service retention query is missing")
	case config.Clock == nil:
		return nil, fmt.Errorf("git service clock is missing")
	}
	keepRefs, err := NewKeepRefStore(config.Storage, config.Executor)
	if err != nil {
		return nil, err
	}
	var resourceIDs map[string]string
	if len(config.ResourceIDs) > 0 {
		resourceIDs = make(map[string]string, len(config.ResourceIDs))
		for repository, resourceID := range config.ResourceIDs {
			repository = strings.TrimSpace(repository)
			resourceID = strings.TrimSpace(resourceID)
			if repository == "" || resourceID == "" {
				continue
			}
			if !validJournalID(resourceID) {
				return nil, fmt.Errorf("git service resource id %q for repository %q is invalid", resourceID, repository)
			}
			resourceIDs[repository] = resourceID
		}
	}
	return &Service{
		checks: config.Checks, requireAppliedCheck: config.RequireAppliedCheck,
		tenant:         tenant,
		storage:        config.Storage,
		policies:       config.Policies,
		executor:       config.Executor,
		observer:       config.Observer,
		journal:        config.Journal,
		verify:         config.Verify,
		retention:      config.Retention,
		clock:          config.Clock,
		receivePending: config.ReceivePending,
		managedSettled: config.ManagedSettled,
		keepRefs:       keepRefs,
		resourceIDs:    resourceIDs,
	}, nil
}

// ResolveResourceID resolves a repository's registered resource metadata
// identity from the static ResourceIDs mapping when configured, or else from
// the committed tenant policy's `option resource` declaration. When both are
// present and disagree, the attempt is refused with fault.Forbidden so a
// policy commit can never spoof a static pin. When neither supplies a resource
// identity, UnregisteredRepositoryError is returned so smart HTTP answers the
// uniform authentication challenge without revealing repository existence.
func (service *Service) ResolveResourceID(ctx context.Context, repository string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := validateRepositoryName(repository); err != nil {
		return "", err
	}
	staticID := service.resourceIDs[repository]
	config, err := service.policies.Current(ctx)
	if err != nil {
		return "", err
	}
	policy, hasPolicy := config.Policy(repository)
	policyID := ""
	if hasPolicy {
		policyID = policy.ResourceID
	}
	if staticID != "" && policyID != "" && staticID != policyID {
		return "", fault.Wrap(fault.Forbidden,
			fmt.Sprintf("repository %q resource id disagrees with policy", repository),
			ErrResourceMismatch)
	}
	if staticID != "" {
		return staticID, nil
	}
	if policyID != "" {
		return policyID, nil
	}
	return "", UnregisteredRepositoryError(repository)
}

// VerifyResourceBinding checks that a supplied resource identity agrees with
// both the static ResourceIDs pin (if configured) and the repository policy's
// `option resource` declaration (if configured). A repository with neither
// binding is refused.
func (service *Service) VerifyResourceBinding(repository, resourceID string, policy RepositoryPolicy) error {
	staticID := service.resourceIDs[repository]
	if staticID != "" && policy.ResourceID != "" && staticID != policy.ResourceID {
		return fault.Wrap(fault.Forbidden,
			fmt.Sprintf("repository %q resource id disagrees with policy", repository),
			ErrResourceMismatch)
	}
	expected := staticID
	if expected == "" {
		expected = policy.ResourceID
	}
	if expected == "" || resourceID != expected {
		return fault.Wrap(fault.Forbidden,
			fmt.Sprintf("repository %q resource id disagrees with configured binding", repository),
			ErrResourceMismatch)
	}
	return nil
}

// VerifyRefHeadResource verifies that repository is registered in the tenant's
// trusted policy (or static ResourceIDs pin) and that its authoritative
// resource_id exactly equals resourceID. For the tenant's trusted admin
// repository, resourceID == "git-admin" is also accepted when neither static
// ResourceIDs nor conf/git.conf overrides its resource binding.
func (service *Service) VerifyRefHeadResource(ctx context.Context, repository, resourceID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateRepositoryName(repository); err != nil {
		return err
	}
	if !validJournalID(resourceID) {
		return fault.New(fault.InvalidInput, "resource_id is invalid")
	}
	expectedID, err := service.ResolveResourceID(ctx, repository)
	if err != nil {
		if errors.Is(err, ErrRepositoryUnregistered) && repository == "admin" {
			if resourceID == "git-admin" {
				return nil
			}
			return fault.Wrap(fault.Forbidden,
				fmt.Sprintf("repository %q resource_id does not match authoritative binding", repository),
				ErrResourceMismatch)
		}
		return err
	}
	if expectedID != resourceID {
		return fault.Wrap(fault.Forbidden,
			fmt.Sprintf("repository %q resource_id does not match authoritative binding", repository),
			ErrResourceMismatch)
	}
	return nil
}

// ResolveRefHead verifies repository's authoritative resource_id binding and
// returns the live observed state of one exact anchored ref. An unborn or
// missing ref returns RefState{Ref: ref, Commit: ""} with a nil error.
func (service *Service) ResolveRefHead(ctx context.Context, repository, resourceID, ref string) (RefState, error) {
	if !validExactRef(ref) {
		return RefState{}, fault.New(fault.InvalidInput, fmt.Sprintf("ref %q is invalid", ref))
	}
	if err := service.VerifyRefHeadResource(ctx, repository, resourceID); err != nil {
		return RefState{}, err
	}
	state, err := service.observer.Observe(ctx, repository, ref)
	if err != nil {
		return RefState{}, err
	}
	if isNullObjectID(state.Commit) {
		state.Commit = ""
	}
	return RefState{Ref: ref, Commit: state.Commit}, nil
}

// ObserveCoding reads one policy snapshot for both mapping and R. The worker
// has already verified its binding and, when requested, excluded receives.
// No work-tip equality is assumed: readers still restore the recorded checkout
// during drift, and only the operation owner can interpret a missing work ref.
func (service *Service) ObserveCoding(ctx context.Context, q api.GitObservationRequest) (api.GitObservationResult, error) {
	if err := service.AuthorizeCoding(ctx, q); err != nil {
		return api.GitObservationResult{}, err
	}
	return service.keepRefs.observe(ctx, service.tenant, q)
}

// AuthorizeCoding is checked before installing a guard, and again under it.
func (service *Service) AuthorizeCoding(ctx context.Context, q api.GitObservationRequest) error {
	denied := fault.New(fault.Forbidden, "Git access refused")
	if !q.Valid() || q.TenantID != string(service.tenant) || !validExactRef(q.Ref) || q.TargetRef != "" && !validExactRef(q.TargetRef) {
		return denied
	}
	var actor Identity
	switch q.Actor.Kind {
	case "human":
		actor.Roles = q.Roles
	case "service":
		actor.ServiceID, actor.ProjectScoped = q.Actor.ID, true
	case "execution":
		actor.Execution = true
	}
	policy, err := service.currentPolicy(ctx, q.Repository)
	if errors.Is(err, ErrRepositoryUnknown) {
		return denied
	}
	if err != nil {
		return err
	}
	if actor.Validate() != nil || service.VerifyResourceBinding(q.Repository, q.ResourceID, policy) != nil {
		return denied
	}
	if d, err := policy.AuthorizeRead(ReadRequest{Identity: actor}); err != nil || d != DecisionAllow {
		return denied
	}
	if _, protected := policy.ApprovalFor(q.Ref); protected {
		return denied
	}
	if q.Repair {
		for _, ref := range []string{q.Ref, q.RecoveryRef} {
			if ref == "" {
				continue
			}
			if _, protected := policy.ApprovalFor(ref); protected {
				return denied
			}
			if d, err := policy.Authorize(AccessRequest{Identity: actor, Ref: ref, Update: UpdateCreate}); err != nil || d != DecisionAllow {
				return denied
			}
		}
	}
	return nil
}

// validExactRef reports whether value is an exact anchored ref safe to pass to
// Git ref inspection commands (no wildcards, traversal, control characters,
// trailing slash/dot, lock suffix, or internal kodema keep-ref namespace).
func validExactRef(value string) bool {
	if value == "" || len(value) > 512 {
		return false
	}
	if !strings.HasPrefix(value, "refs/") {
		return false
	}
	if value == KeepRefNamespace || strings.HasPrefix(value, KeepRefNamespace+"/") {
		return false
	}
	if strings.HasSuffix(value, "/") || strings.HasSuffix(value, ".") {
		return false
	}
	if strings.Contains(value, "..") || strings.Contains(value, "@{") || strings.Count(value, "/") < 2 {
		return false
	}
	for index := 0; index < len(value); index++ {
		ch := value[index]
		switch ch {
		case '*', '?', '[', ']', '\\', '^', '~', ':', ' ', '\t', '\r', '\n', 0x7f:
			return false
		default:
			if ch < 0x20 {
				return false
			}
		}
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || strings.HasPrefix(segment, ".") || strings.HasSuffix(segment, ".lock") {
			return false
		}
	}
	return true
}

// KeepRefs reconciles this tenant's managed retained-commit refs for one
// repository against the authoritative retained set. The set comes from the
// caller's retention source; this service never applies a retention window of
// its own. An unavailable or failed source must never call this with an empty
// set, because that would release every keep ref.
func (service *Service) KeepRefs(ctx context.Context, repository string, retained []string) (KeepRefsResult, error) {
	if _, err := service.currentPolicy(ctx, repository); err != nil {
		return KeepRefsResult{}, err
	}
	return service.keepRefs.KeepRefs(ctx, service.tenant, repository, retained)
}

// AuthorizeRead decides one local smart-HTTP read. Users with scoped RBAC
// roles, service accounts and short-lived pipeline service accounts are all
// evaluated against the repository's current ordered rules at repository
// granularity. The actor is verified earlier through the public
// repository-level `git.read` operation; there is no `git.ref.read` resource
// operation and no per-ref read rule.
func (service *Service) AuthorizeRead(ctx context.Context, repository string, identity Identity) (Decision, error) {
	if err := identity.Validate(); err != nil {
		return DecisionDeny, err
	}
	policy, err := service.currentPolicy(ctx, repository)
	if err != nil {
		return DecisionDeny, err
	}
	return policy.AuthorizeRead(ReadRequest{Identity: identity})
}

// AuthorizeAdminProvision reports whether identity is a human administrator
// permitted to update the tenant's committed policy ref (`refs/heads/main` of
// the `admin` repository). Service and execution identities are always denied.
func (service *Service) AuthorizeAdminProvision(ctx context.Context, identity Identity) (Decision, error) {
	if err := identity.Validate(); err != nil {
		return DecisionDeny, err
	}
	if len(identity.Roles) == 0 || identity.Execution || identity.ServiceID != "" {
		return DecisionDeny, nil
	}
	policy, err := service.currentPolicy(ctx, "admin")
	if err != nil {
		return DecisionDeny, err
	}
	return policy.Authorize(AccessRequest{
		Identity: identity,
		Ref:      "refs/heads/main",
		Update:   UpdateFastForward,
	})
}

// ReadVerifier is the smart-HTTP read actor verifier. It resolves the
// requested repository's registered resource identity and verifies the
// forwarded credential through the public VerificationClient.Verify with the
// repository-level `git.read` resource operation. The request carries an
// EMPTY subject and NO approval. The verified principal and scoped roles are mapped to the local
// rule identity; a service identity is mapped by its service id even when the
// verification response also carries the service's RBAC roles, because those
// roles never grant a human-role match.
type ReadVerifier struct {
	verification      VerificationClient
	resourceID        func(repository string) (string, error)
	contextResourceID func(ctx context.Context, repository string) (string, error)
}

var _ ReadActorVerifier = (*ReadVerifier)(nil)

// NewReadVerifier validates the read-verification boundaries.
func NewReadVerifier(verification VerificationClient, resourceID func(repository string) (string, error)) (*ReadVerifier, error) {
	if verification == nil {
		return nil, fmt.Errorf("read verifier requires a verification client")
	}
	if resourceID == nil {
		return nil, fmt.Errorf("read verifier requires a resource identity resolver")
	}
	return &ReadVerifier{verification: verification, resourceID: resourceID}, nil
}

// WithResourceResolver returns a copy of the verifier that resolves repository
// resource identities with ctx. The original verifier is unchanged.
func (verifier *ReadVerifier) WithResourceResolver(resolve func(ctx context.Context, repository string) (string, error)) (*ReadVerifier, error) {
	if verifier == nil || verifier.verification == nil {
		return nil, fmt.Errorf("read verifier requires a verification client")
	}
	if resolve == nil {
		return nil, fmt.Errorf("read verifier requires a resource identity resolver")
	}
	return &ReadVerifier{
		verification:      verifier.verification,
		contextResourceID: resolve,
	}, nil
}

// VerifyReadActor verifies one smart-HTTP read actor.
func (verifier *ReadVerifier) VerifyReadActor(ctx context.Context, repository, credential string) (Identity, error) {
	var (
		resourceID string
		err        error
	)
	if verifier.contextResourceID != nil {
		resourceID, err = verifier.contextResourceID(ctx, repository)
	} else {
		resourceID, err = verifier.resourceID(repository)
	}
	if err != nil {
		return Identity{}, err
	}
	request := api.VerifyRequest{
		ActorCredential: credential,
		ResourceID:      resourceID,
		Operation:       string(api.ResourceOperationGitRead),
	}
	if err := request.Validate(); err != nil {
		return Identity{}, err
	}
	response, err := verifier.verification.Verify(ctx, request)
	if err != nil {
		return Identity{}, err
	}
	if err := response.Validate(); err != nil {
		return Identity{}, err
	}
	return identityFromVerified(response.Principal, response.Roles)
}

// Provision creates the tenant-scoped repository directory. Provisioning is
// idempotent and does not require rules: a repository may exist before its
// first rule line is accepted.
func (service *Service) Provision(ctx context.Context, repository string) (RepositoryLocation, error) {
	if err := ctx.Err(); err != nil {
		return RepositoryLocation{}, err
	}
	if err := validateRepositoryName(repository); err != nil {
		return RepositoryLocation{}, err
	}
	location, err := service.storage.EnsureRepository(service.tenant, repository)
	if err != nil {
		return RepositoryLocation{}, err
	}
	return location, nil
}

// Prepare verifies the actor and the exact canonical `git.ref.update` subject,
// evaluates the current rules, enforces approval and persists an `intended`
// entry. It performs no ref effect. A permanent refusal after verification is
// recorded as a `refused` entry and returned with its sentinel error.
func (service *Service) Prepare(ctx context.Context, request UpdateRequest) (JournalEntry, error) {
	request = normalizeUpdateRequest(request)
	if err := validateUpdateRequest(request); err != nil {
		return JournalEntry{}, err
	}
	unlock := service.locks.lock(eventLockKey(request.SourceEventID))
	defer unlock()
	return service.prepareLocked(ctx, request)
}

// prepareLocked is Prepare with the stable-source-event lock already held.
func (service *Service) prepareLocked(ctx context.Context, request UpdateRequest) (JournalEntry, error) {
	if entry, ok, err := service.journal.Load(ctx, request.SourceEventID); err != nil {
		return JournalEntry{}, err
	} else if ok {
		if !sameUpdateContent(entry, request) {
			return entry, ErrSourceEventConflict
		}
		return entry, nil
	}

	policy, err := service.currentPolicy(ctx, request.Repository)
	if err != nil {
		return JournalEntry{}, err
	}
	if err := service.VerifyResourceBinding(request.Repository, request.ResourceID, policy); err != nil {
		return JournalEntry{}, err
	}
	approvalRole, guarded := policy.ApprovalFor(request.Ref)
	if guarded && request.WorkAttempt != nil {
		return JournalEntry{}, ErrPolicyDenied
	}
	rebaseMode, hasApproveRebase := policy.ApproveRebaseFor(request.Ref)
	useDisjointRebase := guarded &&
		hasApproveRebase &&
		rebaseMode == ApproveRebaseDisjoint &&
		request.ExpectedBase != "" &&
		request.ApprovedBase != "" &&
		request.ApprovedCandidate != "" &&
		(request.ExpectedBase != request.ApprovedBase || request.Candidate != request.ApprovedCandidate)

	verifyBase, verifyCandidate := request.ExpectedBase, request.Candidate
	if useDisjointRebase {
		verifyBase, verifyCandidate = request.ApprovedBase, request.ApprovedCandidate
	}
	identity, actorID, verificationID, approved, matched, err := service.verifyActorSubject(
		ctx, request, verifyBase, verifyCandidate, approvalRole, guarded,
	)
	if err != nil {
		return JournalEntry{}, err
	}

	// Preliminary write permission check before any repository command: a
	// principal with no write-covering rule for this ref cannot be allowed by
	// any later update-kind evaluation.
	preliminary := AccessRequest{Identity: identity, Ref: request.Ref, Update: UpdateCreate}
	if decision, err := policy.Authorize(preliminary); err != nil {
		return JournalEntry{}, err
	} else if decision != DecisionAllow {
		return service.refuse(ctx, request, verificationID, &RefusalError{
			Category:      "policy_denied",
			ClientMessage: "push denied by repository policy",
			ActorID:       actorID,
			Ref:           request.Ref,
			Cause:         ErrPolicyDenied,
		})
	}

	path, err := service.repositoryPath(request.Repository)
	if err != nil {
		return JournalEntry{}, err
	}
	kind, err := service.updateKind(ctx, path, request)
	if err != nil {
		return JournalEntry{}, err
	}
	exact := AccessRequest{Identity: identity, Ref: request.Ref, Update: kind}
	if decision, err := policy.Authorize(exact); err != nil {
		return JournalEntry{}, err
	} else if decision != DecisionAllow {
		return service.refuse(ctx, request, verificationID, &RefusalError{
			Category:      "policy_denied",
			ClientMessage: "push denied by repository policy",
			ActorID:       actorID,
			Ref:           request.Ref,
			Cause:         ErrPolicyDenied,
		})
	}
	if guarded && (!approvalEligible(identity, request.DecisionID) || !approved) {
		category := "approval_mismatch"
		clientMessage := fmt.Sprintf("approval subject mismatch or missing role/%s approval", approvalRole)
		if !approvalEligible(identity, request.DecisionID) {
			category = "approval_required"
			clientMessage = protectedRefRefusalMessage(approvalRole)
		}
		return service.refuse(ctx, request, verificationID, &RefusalError{
			Category:      category,
			ClientMessage: clientMessage,
			ActorID:       actorID,
			Ref:           request.Ref,
			Cause:         ErrApprovalRequired,
		})
	}
	approvalID := verificationID
	var reviewedCheck, appliedCheck string
	if guarded && service.checks != nil {
		reviewedCheck, err = service.checks.PassingCheck(ctx, request.ResourceID, request.Ref, verifyCandidate)
		if err != nil {
			return JournalEntry{}, err
		}
		appliedCheck = reviewedCheck
		if useDisjointRebase {
			appliedCheck, err = service.checks.PassingCheck(ctx, request.ResourceID, request.Ref, request.Candidate)
			if err != nil {
				return JournalEntry{}, err
			}
		}
		if service.requireAppliedCheck && appliedCheck == "" {
			return service.refuse(ctx, request, verificationID, &RefusalError{Category: "candidate_check_required", ClientMessage: "missing passing check for the applied candidate", Ref: request.Ref, ActorID: actorID, Cause: ErrPolicyDenied})
		}
	}
	if useDisjointRebase {
		if kind != UpdateFastForward {
			return service.refuse(ctx, request, verificationID, &RefusalError{
				Category:      "disjoint_rebase_refused",
				ClientMessage: "disjoint rebase refused: push is not a fast-forward of current target ref; fresh review required",
				ActorID:       actorID,
				Ref:           request.Ref,
				Cause:         ErrApprovalRequired,
			})
		}
		if err := service.verifyDisjointRebase(ctx, path, request, actorID); err != nil {
			var refusal *RefusalError
			if errors.As(err, &refusal) {
				return service.refuse(ctx, request, verificationID, err)
			}
			return JournalEntry{}, err
		}
		// Mint a verification record for the exact pushed (oldOID, newOID)
		// effect subject so verified git.ref.updated reporting links to the
		// pushed commit and passes Shell's subject-linkage validation.
		effectIdentity, effectActorID, effectVerificationID, _, _, err := service.verifyActorSubject(
			ctx, request, request.ExpectedBase, request.Candidate, "", false,
		)
		if err != nil {
			return JournalEntry{}, err
		}
		exact.Identity = effectIdentity
		permission, err := policy.Authorize(exact)
		if err != nil {
			return JournalEntry{}, err
		}
		if !approvalEligible(effectIdentity, request.DecisionID) || effectActorID != actorID || identity.Execution != effectIdentity.Execution || identity.ServiceID != effectIdentity.ServiceID || permission != DecisionAllow {
			return service.refuse(ctx, request, verificationID, &RefusalError{
				Category:      "approval_required",
				ClientMessage: protectedRefRefusalMessage(approvalRole),
				ActorID:       effectActorID,
				Ref:           request.Ref,
				Cause:         ErrApprovalRequired,
			})
		}
		verificationID = effectVerificationID
	}

	entry := service.entryFor(request, verificationID, JournalIntended)
	if guarded {
		entry.ActorID = actorID
		mode := "exact"
		if useDisjointRebase {
			mode = "disjoint"
		}
		entry.Evidence = &api.GitUpdateEvidence{ReviewedBase: verifyBase, ReviewedCandidate: verifyCandidate, ApprovalVerificationID: approvalID,
			ApprovalRole: approvalRole, DecisionID: request.DecisionID, MatchedRequestID: matched, PolicyRevision: policy.Revision,
			Mode: mode, Equivalent: useDisjointRebase, TestEvidence: "absent", ReviewedCheckID: reviewedCheck, AppliedCheckID: appliedCheck}
		if appliedCheck != "" {
			entry.Evidence.TestEvidence = "passed"
		}
	}
	if err := entry.Validate(); err != nil {
		return entry, err
	}
	if err := service.journal.Record(ctx, entry); err != nil {
		return entry, err
	}
	return entry, nil
}

// prepareBatch verifies and journals every request in a pre-receive batch. It
// performs no ref effect and sends no report for a fresh intent: the native
// receive-pack ref transaction is the atomic all-or-nothing boundary. A
// duplicate delivery of the same source event is settled from observation only,
// so a stored intent is never applied from its stored compare-and-swap. A
// permanent refusal or an unobservable duplicate rejects the whole batch before
// any effect.
func (service *Service) prepareBatch(ctx context.Context, requests []UpdateRequest) ([]JournalEntry, []JournalEntry, error) {
	normalized := make([]UpdateRequest, len(requests))
	seen := make(map[string]bool, len(requests))
	for index, request := range requests {
		request = normalizeUpdateRequest(request)
		if err := validateUpdateRequest(request); err != nil {
			return nil, nil, err
		}
		if seen[request.SourceEventID] {
			return nil, nil, fmt.Errorf("batch repeats source event id %q", request.SourceEventID)
		}
		seen[request.SourceEventID] = true
		normalized[index] = request
	}
	entries := make([]JournalEntry, 0, len(normalized))
	fresh := make([]JournalEntry, 0, len(normalized))
	for _, request := range normalized {
		entry, createdIntended, err := service.prepareBatchEntry(ctx, request)
		if err != nil {
			service.refuseBatchEntries(ctx, fresh)
			return nil, nil, err
		}
		if createdIntended {
			fresh = append(fresh, entry)
		}
		entries = append(entries, entry)
	}
	return entries, fresh, nil
}

// refuseBatchEntries settles freshly created pre-receive intents to refused
// when a later batch ref or precheck rejects the push before receive-pack runs.
func (service *Service) refuseBatchEntries(ctx context.Context, entries []JournalEntry) {
	if ctx == nil {
		ctx = context.Background()
	}
	settleCtx := context.WithoutCancel(ctx)
	for _, entry := range entries {
		unlock := service.locks.lock(eventLockKey(entry.SourceEventID))
		latest, ok, err := service.journal.Load(settleCtx, entry.SourceEventID)
		if err == nil && ok && latest.State == JournalIntended {
			_, _ = service.recordRefused(settleCtx, latest, nil)
		}
		unlock()
	}
}

// prepareBatchEntry prepares one batch ref under its stable-source-event lock.
// A missing entry is verified and journaled as an intent. An existing entry is
// a duplicate delivery: a reported entry is a no-op, an accepted entry retries
// its report, and an intended or uncertain entry is reconciled from observed
// ref state only. The boolean reports whether this call freshly created a
// JournalIntended entry.
func (service *Service) prepareBatchEntry(ctx context.Context, request UpdateRequest) (JournalEntry, bool, error) {
	unlock := service.locks.lock(eventLockKey(request.SourceEventID))
	defer unlock()
	if request.WorkAttempt != nil {
		// Serialize the pending-intent check with creation, not with the
		// network transfer. The journal fences the gap to native CAS/post.
		release := service.locks.lock(refLockKey(request.Repository, request.Ref))
		defer release()
		if service.managedSettled == nil {
			return JournalEntry{}, false, ErrUncertain
		}
		if err := service.managedSettled(ctx, request.Repository, request.Ref); err != nil {
			return JournalEntry{}, false, err
		}
	}

	entry, ok, err := service.journal.Load(ctx, request.SourceEventID)
	if err != nil {
		return JournalEntry{}, false, err
	}
	if !ok {
		prepared, err := service.prepareLocked(ctx, request)
		if err != nil {
			return prepared, false, err
		}
		return prepared, prepared.State == JournalIntended, nil
	}
	if request.WorkAttempt != nil || !sameUpdateContent(entry, request) {
		return entry, false, ErrSourceEventConflict
	}
	switch entry.State {
	case JournalReported:
		return entry, false, nil
	case JournalRefused:
		return entry, false, ErrPolicyDenied
	case JournalAccepted:
		reported, _, err := service.reportLocked(ctx, entry)
		return reported, false, err
	case JournalIntended, JournalUncertain:
		recovery, err := service.recoverLocked(ctx, request.SourceEventID, false)
		if err != nil {
			return recovery.Entry, false, err
		}
		switch recovery.Entry.State {
		case JournalReported:
			return recovery.Entry, false, nil
		case JournalRefused:
			return recovery.Entry, false, ErrPolicyDenied
		case JournalUncertain:
			return recovery.Entry, false, ErrUncertain
		default:
			return recovery.Entry, false, fmt.Errorf("journal state %q cannot settle a batch", recovery.Entry.State)
		}
	default:
		return entry, false, fmt.Errorf("journal state %q is unknown", entry.State)
	}
}

// Apply loads the latest durable entry, observes the ref and performs the
// compare-and-swap only when the ref still equals the expected base. It never
// re-verifies or re-evaluates policy. A stale base, an executor error, an
// unobservable ref or a lost acceptance write settles the entry as uncertain or
// refused instead of blindly retrying.
func (service *Service) Apply(ctx context.Context, entry JournalEntry) (JournalEntry, error) {
	unlock := service.locks.lock(eventLockKey(entry.SourceEventID))
	defer unlock()
	return service.applyLocked(ctx, entry)
}

// applyLocked is Apply with the stable-source-event lock already held.
func (service *Service) applyLocked(ctx context.Context, entry JournalEntry) (JournalEntry, error) {
	latest, ok, err := service.journal.Load(ctx, entry.SourceEventID)
	if err != nil {
		return entry, err
	}
	if !ok {
		return entry, ErrNoJournalEntry
	}
	entry = latest
	if entry.Managed {
		// Managed writes must pass through receive-pack, never a delayed Apply.
		return entry, ErrPolicyDenied
	}
	switch entry.State {
	case JournalAccepted, JournalReported, JournalRefused:
		return entry, nil
	case JournalUncertain:
		// An uncertain effect is never replayed blindly.
		return entry, ErrUncertain
	case JournalIntended:
	default:
		return entry, fmt.Errorf("journal state %q cannot be applied", entry.State)
	}

	observed, err := service.observer.Observe(ctx, entry.Repository, entry.Ref)
	if err != nil {
		return service.recordUncertain(ctx, entry)
	}
	if observed.Ref != entry.Ref {
		return service.recordUncertain(ctx, entry)
	}
	if observed.Commit == entry.Candidate {
		return service.recordAccepted(ctx, entry)
	}
	if observed.Commit != entry.ExpectedBase {
		return service.recordRefused(ctx, entry, ErrStaleBase)
	}

	path, err := service.repositoryPath(entry.Repository)
	if err != nil {
		return service.recordUncertain(ctx, entry)
	}
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", path, "update-ref", entry.Ref, entry.Candidate, entry.ExpectedBase},
	})
	if err != nil {
		return service.recordUncertain(ctx, entry)
	}
	if result.ExitCode != 0 {
		return service.recordRefused(ctx, entry, ErrStaleBase)
	}
	return service.recordAccepted(ctx, entry)
}

// Report reports only a durably accepted entry and records `reported` after a
// successful report. It never performs a ref update; a retry repeats the same
// report identity and content.
func (service *Service) Report(ctx context.Context, entry JournalEntry) (api.ReportResponse, error) {
	unlock := service.locks.lock(eventLockKey(entry.SourceEventID))
	defer unlock()
	latest, ok, err := service.journal.Load(ctx, entry.SourceEventID)
	if err != nil {
		return api.ReportResponse{}, err
	}
	if !ok {
		return api.ReportResponse{}, ErrNoJournalEntry
	}
	_, response, err := service.reportLocked(ctx, latest)
	return response, err
}

// reportLocked reports an entry that is already the latest durable state.
func (service *Service) reportLocked(ctx context.Context, entry JournalEntry) (JournalEntry, api.ReportResponse, error) {
	switch entry.State {
	case JournalReported:
		// The journal carries no report event id. A replay therefore
		// repeats the stable receive identity rather than inventing a new one,
		// and no client call is made.
		return entry, api.ReportResponse{
			VerificationID: entry.VerificationID,
			EventID:        entry.SourceEventID,
			Replayed:       true,
		}, nil
	case JournalAccepted:
	default:
		return entry, api.ReportResponse{}, fmt.Errorf("journal entry in state %q is not reportable", entry.State)
	}

	request, err := entry.ReportRequest()
	if err != nil {
		return entry, api.ReportResponse{}, err
	}
	response, err := service.verify.Report(ctx, request)
	if err != nil {
		return entry, api.ReportResponse{}, err
	}
	if err := response.Validate(); err != nil {
		return entry, api.ReportResponse{}, err
	}
	if entry.Managed && response.VerificationID != entry.VerificationID {
		return entry, api.ReportResponse{}, ErrUncertain
	}
	reported := entry
	reported.State = JournalReported
	reported.At = service.clock.Now()
	if err := reported.Validate(); err != nil {
		return entry, api.ReportResponse{}, err
	}
	if err := service.journal.Record(ctx, reported); err != nil {
		return entry, api.ReportResponse{}, err
	}
	return reported, response, nil
}

// Update is the serialized receive entry point. Per repository/ref and per
// stable source event id exactly one attempt runs at a time. An identical
// duplicate delivery settles the existing entry without verifying or reporting
// twice; changed content under the same source event id refuses. A duplicate
// that finds a pre-effect `intended` entry reconciles it from observed ref state
// only: the stored verification may be stale (revoked actor or changed rules)
// and the supplied credential was never checked, so the stored compare-and-swap
// is never applied.
func (service *Service) Update(ctx context.Context, request UpdateRequest) (UpdateResult, error) {
	request = normalizeUpdateRequest(request)
	if err := validateUpdateRequest(request); err != nil {
		return UpdateResult{}, err
	}
	eventUnlock := service.locks.lock(eventLockKey(request.SourceEventID))
	defer eventUnlock()
	refUnlock := service.locks.lock(refLockKey(request.Repository, request.Ref))
	defer refUnlock()

	entry, ok, err := service.journal.Load(ctx, request.SourceEventID)
	if err != nil {
		return UpdateResult{}, err
	}
	if ok {
		if !sameUpdateContent(entry, request) {
			return UpdateResult{Entry: entry}, ErrSourceEventConflict
		}
		if entry.State == JournalIntended {
			// A duplicate delivery must not act on the stored intent: the
			// verification behind it may be stale and the supplied credential
			// was never checked. Reconcile from observation only.
			return service.reconcileLocked(ctx, entry)
		}
		return service.settleLocked(ctx, entry)
	}
	entry, err = service.prepareLocked(ctx, request)
	if err != nil {
		return UpdateResult{Entry: entry}, err
	}
	return service.settleLocked(ctx, entry)
}

// settleLocked drives one durable entry to its settled state. It is the shared
// continuation for a fresh attempt and a duplicate delivery.
func (service *Service) settleLocked(ctx context.Context, entry JournalEntry) (UpdateResult, error) {
	// Only a durably accepted effect proves the observed ref; a refusal or an
	// unknown outcome must not claim the candidate is present.
	ref := RefState{Ref: entry.Ref, Commit: entry.Candidate}
	switch entry.State {
	case JournalReported:
		return UpdateResult{Entry: entry, Ref: ref, Reported: true}, nil
	case JournalRefused:
		return UpdateResult{Entry: entry}, nil
	case JournalAccepted:
		reported, response, err := service.reportLocked(ctx, entry)
		if err != nil {
			return UpdateResult{Entry: reported}, err
		}
		return UpdateResult{Entry: reported, Ref: ref, Report: response, Reported: true}, nil
	case JournalIntended:
		applied, err := service.applyLocked(ctx, entry)
		if err != nil {
			return UpdateResult{Entry: applied}, err
		}
		return service.settleLocked(ctx, applied)
	case JournalUncertain:
		return service.reconcileLocked(ctx, entry)
	default:
		return UpdateResult{Entry: entry}, fmt.Errorf("journal state %q is unknown", entry.State)
	}
}

// reconcileLocked settles an entry from observed ref state only. It never
// verifies an actor, re-evaluates policy or performs a ref effect, so a
// duplicate delivery can never push a ref from stale authority. An observed
// candidate records acceptance and reports; an observed base records a refusal
// so a new delivery must verify afresh; anything else stays uncertain.
func (service *Service) reconcileLocked(ctx context.Context, entry JournalEntry) (UpdateResult, error) {
	recovery, err := service.recoverLocked(ctx, entry.SourceEventID, false)
	if err != nil {
		return UpdateResult{Entry: recovery.Entry}, err
	}
	result := UpdateResult{Entry: recovery.Entry, Report: recovery.Report, Reported: recovery.Reported}
	if recovery.Outcome == RecoveryApplied {
		result.Ref = RefState{Ref: recovery.Entry.Ref, Commit: recovery.Entry.Candidate}
	}
	if recovery.Outcome == RecoveryUnknown {
		return result, ErrUncertain
	}
	return result, nil
}

// Recover reconciles an intended or uncertain entry from observed ref state.
// An accepted entry is report-only; reported and refused entries are settled
// no-ops. Recovery never replays an unknown effect and never re-pushes.
func (service *Service) Recover(ctx context.Context, sourceEventID string) (RecoveryResult, error) {
	unlock := service.locks.lock(eventLockKey(sourceEventID))
	defer unlock()
	return service.recoverLocked(ctx, sourceEventID, false)
}

// Only post-receive gets the native list of successful CAS operations. Two
// simultaneous receives can have identical old/new pairs and different actors.
func (service *Service) confirmReceive(ctx context.Context, sourceEventID string) (RecoveryResult, error) {
	unlock := service.locks.lock(eventLockKey(sourceEventID))
	defer unlock()
	return service.recoverLocked(ctx, sourceEventID, true)
}

func (service *Service) recoverLocked(ctx context.Context, sourceEventID string, confirmed bool) (RecoveryResult, error) {
	entry, ok, err := service.journal.Load(ctx, sourceEventID)
	if err != nil {
		return RecoveryResult{}, err
	}
	if !ok {
		return RecoveryResult{}, ErrNoJournalEntry
	}
	if confirmed && entry.Managed && (entry.State == JournalIntended || entry.State == JournalUncertain) {
		entry, err = service.recordAccepted(ctx, entry)
		if err != nil {
			return RecoveryResult{}, err
		}
	}
	switch entry.State {
	case JournalReported:
		return RecoveryResult{Entry: entry, Reported: true}, nil
	case JournalUnproven:
		return RecoveryResult{Entry: entry, Outcome: RecoveryUnknown}, nil
	case JournalRefused:
		return RecoveryResult{Entry: entry}, nil
	case JournalAccepted:
		reported, response, err := service.reportLocked(ctx, entry)
		if err != nil {
			return RecoveryResult{Entry: reported}, err
		}
		return RecoveryResult{Entry: reported, Outcome: RecoveryApplied, Report: response, Reported: true}, nil
	case JournalIntended, JournalUncertain:
	default:
		return RecoveryResult{Entry: entry}, fmt.Errorf("journal state %q cannot be recovered", entry.State)
	}

	observed, err := service.observer.Observe(ctx, entry.Repository, entry.Ref)
	if err != nil {
		// Without repository evidence neither outcome is proven; leave the
		// durable state untouched rather than guessing.
		return RecoveryResult{Entry: entry}, err
	}
	outcome, err := entry.Reconcile(observed)
	if err != nil {
		return RecoveryResult{Entry: entry}, err
	}
	switch outcome {
	case RecoveryApplied:
		accepted, err := service.recordAccepted(ctx, entry)
		if err != nil {
			return RecoveryResult{Entry: accepted}, err
		}
		reported, response, err := service.reportLocked(ctx, accepted)
		if err != nil {
			return RecoveryResult{Entry: reported}, err
		}
		return RecoveryResult{Entry: reported, Outcome: RecoveryApplied, Report: response, Reported: true}, nil
	case RecoveryNotApplied:
		if service.receivePending != nil && service.receivePending(entry.Repository) {
			return RecoveryResult{Entry: entry, Outcome: RecoveryUnknown}, ErrUncertain
		}
		refused, err := service.recordRefused(ctx, entry, nil)
		if err != nil {
			return RecoveryResult{Entry: refused}, err
		}
		return RecoveryResult{Entry: refused, Outcome: RecoveryNotApplied}, nil
	default:
		uncertain, err := service.recordUncertain(ctx, entry)
		if err != nil && !errors.Is(err, ErrUncertain) {
			return RecoveryResult{Entry: uncertain}, err
		}
		return RecoveryResult{Entry: uncertain, Outcome: RecoveryUnknown}, nil
	}
}

// verifyActorSubject verifies one canonical `git.ref.update` subject and turns
// the verified principal into the local rule identity. The forwarded actor
// credential is the only credential used and is never retained.
func (service *Service) verifyActorSubject(
	ctx context.Context,
	request UpdateRequest,
	expectedBase string,
	candidate string,
	approvalRole string,
	requireApproval bool,
) (Identity, string, string, bool, string, error) {
	verify := api.VerifyRequest{
		WorkAttempt:     request.WorkAttempt,
		ActorCredential: request.ActorCredential,
		ResourceID:      request.ResourceID,
		Operation:       string(api.ResourceOperationGitRefUpdate),
		Subject: api.Subject{Fields: []api.SubjectField{
			{Name: "operation", Kind: "string", Value: string(api.ResourceOperationGitRefUpdate)},
			{Name: "resource", Kind: "string", Value: request.ResourceID},
			{Name: "ref", Kind: "string", Value: request.Ref},
			{Name: "expected_base", Kind: "string", Value: expectedBase},
			{Name: "candidate", Kind: "string", Value: candidate},
		}},
	}
	if requireApproval {
		verify.Approval = "role/" + approvalRole
		if request.DecisionID != "" {
			verify.DecisionID = request.DecisionID
		}
	}
	if err := verify.Validate(); err != nil {
		return Identity{}, "", "", false, "", err
	}
	var pin api.CodingPin
	if a := request.WorkAttempt; a != nil {
		reader, ok := service.verify.(WorkRepositoryReader)
		if !ok {
			return Identity{}, "", "", false, "", ErrResourceMismatch
		}
		var err error
		pin, err = reader.WorkRepository(ctx, a.ExecutionID)
		if err != nil {
			return Identity{}, "", "", false, "", err
		}
		if pin.Repository != request.Repository || pin.RepositoryResourceID != request.ResourceID || pin.WorkRef != request.Ref {
			return Identity{}, "", "", false, "", ErrResourceMismatch
		}
	}
	// The authenticated Git client supplies the actual served path for
	// ordinary pushes that might collide with a reserved thread name.
	var response api.VerifyResponse
	var err error
	pathClient, hasPath := service.verify.(interface {
		VerifyWorkPath(context.Context, api.VerifyRequest, string) (api.VerifyResponse, error)
	})
	if suffix, work := strings.CutPrefix(request.Ref, "refs/heads/work/"); work && id.Valid(suffix) && request.WorkAttempt == nil && hasPath {
		response, err = pathClient.VerifyWorkPath(ctx, verify, request.Repository)
	} else {
		response, err = service.verify.Verify(ctx, verify)
	}
	if err != nil {
		if requireApproval {
			if classified := classifyApprovalVerifyError(request.Ref, approvalRole, err); classified != nil {
				return Identity{}, "", "", false, "", classified
			}
		}
		return Identity{}, "", "", false, "", err
	}
	if err := response.Validate(); err != nil {
		return Identity{}, "", "", false, "", err
	}
	if request.WorkAttempt != nil {
		if err := service.checkWorkPush(ctx, request, response, pin); err != nil {
			return Identity{}, "", "", false, "", err
		}
	} else if response.WorkPush != nil {
		return Identity{}, "", "", false, "", ErrPolicyDenied
	}
	identity, err := identityFromVerified(response.Principal, response.Roles)
	if err != nil {
		return Identity{}, "", "", false, "", err
	}
	return identity, response.Principal.ID, response.VerificationID, response.Approval, response.MatchedRequestID, nil
}

func (service *Service) checkWorkPush(ctx context.Context, req UpdateRequest, response api.VerifyResponse, pin api.CodingPin) error {
	p := response.WorkPush
	if p == nil || p.Validate() != nil || p.WorkAttempt != *req.WorkAttempt ||
		p.RepositoryBindingVersion != pin.RepositoryBindingVersion || p.WorkRevision != pin.WorkRevision ||
		p.CheckoutCommit != pin.CheckoutCommit || (p.OldTip == "") != pin.WorkRefUnborn ||
		p.OldTip != req.ExpectedBase || req.Candidate == p.CheckoutCommit ||
		len(req.Candidate) != len(p.CheckoutCommit) ||
		(response.Principal.Kind != "execution" && (response.Principal.Kind != "service" || !response.Principal.ProjectScoped)) {
		return ErrPolicyDenied
	}
	path, err := service.repositoryPath(req.Repository)
	if err != nil {
		return err
	}
	run := func(args ...string) (CommandResult, error) {
		return service.executor.Run(ctx, Command{Name: "git", Args: append([]string{"--no-replace-objects", "-C", path}, args...)})
	}
	if r, err := run("symbolic-ref", "-q", req.Ref); err != nil || r.ExitCode != 1 {
		return ErrPolicyDenied
	}
	for _, oid := range []string{p.CheckoutCommit, req.Candidate} {
		r, err := run("cat-file", "-t", oid)
		if err != nil || r.ExitCode != 0 || strings.TrimSpace(string(r.Stdout)) != "commit" {
			return ErrPolicyDenied
		}
	}
	if r, err := run("merge-base", "--is-ancestor", p.CheckoutCommit, req.Candidate); err != nil || r.ExitCode != 0 {
		return ErrPolicyDenied
	}
	return nil
}

// classifyApprovalVerifyError maps known server-side approval refusals on a
// guarded ref to a safe RefusalError that preserves ErrApprovalRequired and
// the original fault for errors.Is / fault.ClassOf callers.
func classifyApprovalVerifyError(ref, approvalRole string, err error) error {
	class, ok := fault.ClassOf(err)
	if !ok || class != fault.Forbidden {
		return nil
	}
	message, _ := fault.MessageOf(err)
	switch message {
	case "approval evidence requires an execution actor":
		return &RefusalError{
			Category:      "approval_required",
			ClientMessage: protectedRefRefusalMessage(approvalRole),
			Ref:           ref,
			Cause:         fmt.Errorf("%w: %w", ErrApprovalRequired, err),
		}
	case "no matching approval evidence":
		return &RefusalError{
			Category:      "approval_mismatch",
			ClientMessage: fmt.Sprintf("approval subject mismatch or missing role/%s approval", approvalRole),
			Ref:           ref,
			Cause:         fmt.Errorf("%w: %w", ErrApprovalRequired, err),
		}
	default:
		return nil
	}
}

// identityFromVerified maps one verified principal to the local rule identity.
// A verified role list belongs to a human; execution and service identities
// must not carry one. A service response may still carry its scoped RBAC roles
// (the Shell verification fact includes them), so the service is mapped by its
// service id and those roles are deliberately dropped: they never grant a
// human-role rule match.
func identityFromVerified(principal api.VerifiedPrincipal, roles []string) (Identity, error) {
	var identity Identity
	switch principal.Kind {
	case "human":
		identity = Identity{Roles: append([]string(nil), roles...)}
	case "execution":
		if len(roles) > 0 {
			return Identity{}, fmt.Errorf("verified execution identity must not carry roles")
		}
		identity = Identity{Execution: true}
	case "service":
		identity = Identity{
			ServiceID:     principal.ID,
			ProjectScoped: principal.ProjectScoped,
		}
	default:
		return Identity{}, fmt.Errorf("verified principal kind %q is unknown", principal.Kind)
	}
	if err := identity.Validate(); err != nil {
		return Identity{}, err
	}
	return identity, nil
}

// updateKind determines the attempted update from the expected base and the
// repository ancestry. A create needs no repository command.
func (service *Service) updateKind(ctx context.Context, path string, request UpdateRequest) (UpdateKind, error) {
	if request.ExpectedBase == "" {
		return UpdateCreate, nil
	}
	result, err := service.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", path, "merge-base", "--is-ancestor", request.ExpectedBase, request.Candidate},
	})
	if err != nil {
		return "", err
	}
	switch result.ExitCode {
	case 0:
		return UpdateFastForward, nil
	case 1:
		return UpdateRewind, nil
	default:
		return "", fmt.Errorf("merge-base exited %d; the update kind is unknown", result.ExitCode)
	}
}

// currentPolicy validates the repository name and reads the current tenant
// rules for every attempt.
func (service *Service) currentPolicy(ctx context.Context, repository string) (RepositoryPolicy, error) {
	if err := validateRepositoryName(repository); err != nil {
		return RepositoryPolicy{}, err
	}
	config, err := service.policies.Current(ctx)
	if err != nil {
		return RepositoryPolicy{}, err
	}
	policy, ok := config.Policy(repository)
	if !ok {
		return RepositoryPolicy{}, fmt.Errorf("%w: repository %q", ErrRepositoryUnknown, repository)
	}
	return policy, nil
}

// repositoryPath resolves the tenant-scoped repository path through the storage
// boundary.
func (service *Service) repositoryPath(repository string) (string, error) {
	if err := validateRepositoryName(repository); err != nil {
		return "", err
	}
	path, err := service.storage.RepositoryPath(service.tenant, repository)
	if err != nil {
		if errors.Is(err, ErrInvalidRepository) {
			return "", err
		}
		return "", fmt.Errorf("repository %q: %w", repository, err)
	}
	return path, nil
}

// entryFor builds one journal entry for the request.
func (service *Service) entryFor(request UpdateRequest, verificationID string, state JournalState) JournalEntry {
	tenant := ""
	if request.WorkAttempt != nil {
		tenant = string(service.tenant)
	}
	return JournalEntry{
		ManagedTenant:  tenant,
		Managed:        request.WorkAttempt != nil,
		Version:        JournalVersion,
		ResourceID:     request.ResourceID,
		Repository:     request.Repository,
		Ref:            request.Ref,
		ExpectedBase:   request.ExpectedBase,
		Candidate:      request.Candidate,
		SourceEventID:  request.SourceEventID,
		VerificationID: verificationID,
		State:          state,
		At:             service.clock.Now(),
	}
}

// refuse records a permanent pre-effect refusal. The intent never reached the
// repository.
func (service *Service) refuse(ctx context.Context, request UpdateRequest, verificationID string, cause error) (JournalEntry, error) {
	entry := service.entryFor(request, verificationID, JournalRefused)
	if err := entry.Validate(); err != nil {
		return entry, err
	}
	if err := service.journal.Record(ctx, entry); err != nil {
		return entry, err
	}
	return entry, cause
}

// recordAccepted durably records a proven effect. A lost acceptance write is
// uncertainty, not a success and not permission to replay.
func (service *Service) recordAccepted(ctx context.Context, entry JournalEntry) (JournalEntry, error) {
	accepted := entry
	accepted.State = JournalAccepted
	accepted.At = service.clock.Now()
	if err := accepted.Validate(); err != nil {
		return service.recordUncertain(ctx, entry)
	}
	if err := service.journal.Record(ctx, accepted); err != nil {
		return service.recordUncertain(ctx, entry)
	}
	return accepted, nil
}

// recordUncertain durably records an unknown outcome when possible. The
// returned error is always ErrUncertain: an unknown effect is never proof of
// execution or non-execution.
func (service *Service) recordUncertain(ctx context.Context, entry JournalEntry) (JournalEntry, error) {
	uncertain := entry
	uncertain.State = JournalUncertain
	uncertain.At = service.clock.Now()
	if err := uncertain.Validate(); err == nil {
		_ = service.journal.Record(ctx, uncertain)
	}
	return uncertain, ErrUncertain
}

// recordRefused durably records a proven non-effect.
func (service *Service) recordRefused(ctx context.Context, entry JournalEntry, cause error) (JournalEntry, error) {
	refused := entry
	refused.State = JournalRefused
	refused.At = service.clock.Now()
	if err := refused.Validate(); err != nil {
		return refused, err
	}
	if err := service.journal.Record(ctx, refused); err != nil {
		return refused, err
	}
	return refused, cause
}

// normalizeUpdateRequest canonicalizes Git's 40-zero (SHA-1) or 64-zero
// (SHA-256) null object ID in ExpectedBase to the empty string used for unborn
// ref creation. Non-null bases are preserved unchanged so exact SHA equality
// continues to apply.
func normalizeUpdateRequest(request UpdateRequest) UpdateRequest {
	if isNullObjectID(request.ExpectedBase) {
		request.ExpectedBase = ""
	}
	return request
}

// isNullObjectID reports whether value is Git's standard all-zero null object
// ID (40 zeros for SHA-1 or 64 zeros for SHA-256).
func isNullObjectID(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	for index := 0; index < len(value); index++ {
		if value[index] != '0' {
			return false
		}
	}
	return true
}

// validateUpdateRequest checks the bounded request before any verification or
// repository command. A delete (empty candidate) is not representable in the
// journal and refuses here.
func validateUpdateRequest(request UpdateRequest) error {
	if err := validateRepositoryName(request.Repository); err != nil {
		return err
	}
	if !validRef(request.Ref) || strings.HasSuffix(request.Ref, "/") {
		return fmt.Errorf("ref %q is not an anchored attempt ref", request.Ref)
	}
	if request.ExpectedBase != "" && !validJournalID(request.ExpectedBase) {
		return fmt.Errorf("expected base %q is invalid", request.ExpectedBase)
	}
	if !validJournalID(request.Candidate) {
		return fmt.Errorf("candidate %q is invalid", request.Candidate)
	}
	if request.ApprovedBase != "" || request.ApprovedCandidate != "" {
		if request.ApprovedBase == "" || request.ApprovedCandidate == "" {
			return fmt.Errorf("approved base and approved candidate must both be set")
		}
		if !validStrictCommitOID(request.ApprovedBase) {
			return fmt.Errorf("approved base %q is not a valid 40-hex commit oid", request.ApprovedBase)
		}
		if !validStrictCommitOID(request.ApprovedCandidate) {
			return fmt.Errorf("approved candidate %q is not a valid 40-hex commit oid", request.ApprovedCandidate)
		}
	}
	if request.DecisionID != "" {
		if _, err := id.ParseDecisionID(request.DecisionID); err != nil {
			return fmt.Errorf("decision id %q is invalid", request.DecisionID)
		}
	}
	if !validJournalID(request.SourceEventID) {
		return fmt.Errorf("source event id %q is invalid", request.SourceEventID)
	}
	if !validJournalID(request.ResourceID) {
		return fmt.Errorf("resource id %q is invalid", request.ResourceID)
	}
	if request.ActorCredential == "" {
		return fmt.Errorf("actor credential is empty")
	}
	if len(request.ActorCredential) > api.MaxCredentialBytes {
		return fmt.Errorf("actor credential is %d bytes; at most %d are allowed", len(request.ActorCredential), api.MaxCredentialBytes)
	}
	return nil
}

// approvalEligible reports whether the verified local identity is allowed to
// satisfy an approval-guarded ref update. Executions are always eligible (with
// same-execution evidence or a cross-execution decision ID); service accounts
// are eligible only when presenting a verified cross-execution decision ID.
// Humans can never push directly to an approval-guarded ref.
func approvalEligible(identity Identity, decisionID string) bool {
	if identity.Execution {
		return true
	}
	return identity.ServiceID != "" && decisionID != ""
}

// sameUpdateContent reports whether a durable entry describes the same attempt
// as the delivered request. The forwarded credential is intentionally not part
// of the comparison or the durable entry.
func sameUpdateContent(entry JournalEntry, request UpdateRequest) bool {
	if entry.Managed != (request.WorkAttempt != nil) {
		return false
	}
	if e := entry.Evidence; e != nil {
		base, candidate := request.ApprovedBase, request.ApprovedCandidate
		if base == "" && candidate == "" {
			base, candidate = request.ExpectedBase, request.Candidate
		}
		if e.DecisionID != request.DecisionID || e.ReviewedBase != base || e.ReviewedCandidate != candidate {
			return false
		}
	}
	return entry.ResourceID == request.ResourceID &&
		entry.Repository == request.Repository &&
		entry.Ref == request.Ref &&
		entry.ExpectedBase == request.ExpectedBase &&
		entry.Candidate == request.Candidate
}

func eventLockKey(sourceEventID string) string {
	return "event\x00" + sourceEventID
}

func refLockKey(repository, ref string) string {
	return "ref\x00" + repository + "\x00" + ref
}

// lockTable is a keyed mutex. It serializes one repository/ref or one stable
// source event at a time without blocking independent keys.
type lockTable struct {
	mutex   sync.Mutex
	entries map[string]*lockEntry
}

type lockEntry struct {
	mutex sync.Mutex
	refs  int
}

// lock acquires key and returns an idempotent release function.
func (table *lockTable) lock(key string) func() {
	table.mutex.Lock()
	if table.entries == nil {
		table.entries = make(map[string]*lockEntry)
	}
	entry, ok := table.entries[key]
	if !ok {
		entry = &lockEntry{}
		table.entries[key] = entry
	}
	entry.refs++
	table.mutex.Unlock()

	entry.mutex.Lock()
	var once sync.Once
	return func() {
		once.Do(func() {
			entry.mutex.Unlock()
			table.mutex.Lock()
			entry.refs--
			if entry.refs == 0 {
				delete(table.entries, key)
			}
			table.mutex.Unlock()
		})
	}
}
