package server

import (
	"context"
	"crypto/rand"
	"net/http"

	"github.com/optimiware/kodema/api"
	executionstore "github.com/optimiware/kodema/internal/adapter/store/units/execution"
	identitystore "github.com/optimiware/kodema/internal/adapter/store/units/identity"
	"github.com/optimiware/kodema/internal/adapter/store/units/platform"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/adapter/store/units/work"
	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/event"
	shellExecution "github.com/optimiware/kodema/internal/control/execution"
	"github.com/optimiware/kodema/internal/control/gateway"
	"github.com/optimiware/kodema/internal/control/inbox"
	"github.com/optimiware/kodema/internal/control/kv"
	shellLog "github.com/optimiware/kodema/internal/control/log"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/request"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/secret"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	tenancyadmin "github.com/optimiware/kodema/internal/control/tenancy/admin"
	"github.com/optimiware/kodema/internal/control/thread"
	"github.com/optimiware/kodema/internal/control/token"
	"github.com/optimiware/kodema/internal/control/trigger"
	"github.com/optimiware/kodema/internal/control/turn"
	"github.com/optimiware/kodema/internal/control/verify"
	kernelengine "github.com/optimiware/kodema/internal/engine/reconcile"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
	"github.com/optimiware/kodema/internal/installation"
	"github.com/optimiware/kodema/internal/server/bridges"
	"github.com/optimiware/kodema/internal/server/drivers/gitkeep"
	opsapp "github.com/optimiware/kodema/internal/server/ops"
	"github.com/optimiware/kodema/internal/transport/httpapi"
	"github.com/optimiware/kodema/internal/transport/mcp"
	transportops "github.com/optimiware/kodema/internal/transport/ops"
)

// wireApp connects the completed capability services to the neutral store
// adapters and the single operation router.
func wireApp(ctx context.Context, builder *builder, environment *environment) (*App, error) {
	cfg := builder.cfg
	clock := environment.clock
	ids := environment.ids
	logger := builder.logger
	authorizer := authorize.NewMatrix()
	// The operations counters are composed before every decorated port so the
	// health/operations listener can expose refusals and dependency errors.
	operations := newOperationsMetrics()

	// Wrap store.Executor and store.Controller with a lightweight post-commit
	// wakeup hub so live HTTP SSE streams wake immediately when domain or
	// kernel transitions commit event rows.
	eventHub := newEventWakeupHub()
	notifyingStore := &eventNotifyingStore{inner: environment.store, hub: eventHub}
	notifyingController := &eventNotifyingController{inner: environment.controller, hub: eventHub}

	identityAdapter, err := identitystore.New(identitystore.Config{
		Executor: notifyingStore,
		Scanner:  environment.scanner,
		Clock:    clock,
		IDs:      ids,
	})
	if err != nil {
		return nil, err
	}
	receiptLookup, err := readers.NewReceiptLookup(environment.scanner)
	if err != nil {
		return nil, err
	}
	bindingReader, err := readers.NewBindingReader(environment.scanner)
	if err != nil {
		return nil, err
	}
	cursorReader, err := readers.NewCursorReader(environment.scanner)
	if err != nil {
		return nil, err
	}
	refHeadReader, err := readers.NewRefHeadReader(environment.scanner)
	if err != nil {
		return nil, err
	}
	executionReader, err := readers.NewExecutionReader(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	ownershipReader, err := readers.NewOwnershipReader(notifyingStore)
	if err != nil {
		return nil, err
	}
	verificationReader, err := readers.NewVerificationReader(notifyingStore)
	if err != nil {
		return nil, err
	}

	eventReader, err := platform.NewEventReader(environment.scanner)
	if err != nil {
		return nil, err
	}
	ingressAdapter, err := platform.NewIngressAdapter(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	recordAdapter, err := platform.NewRecordAdapter(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	reportAdapter, err := platform.NewReportAdapter(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	evidenceReader, err := platform.NewEvidenceReader(environment.scanner)
	if err != nil {
		return nil, err
	}
	decisionReader, err := platform.NewDecisionReader(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	secretLookup, err := platform.NewSecretLookup(environment.scanner)
	if err != nil {
		return nil, err
	}
	workloadPolicy, err := bridges.NewWorkloadNamePolicy(cfg.SecretRules)
	if err != nil {
		return nil, err
	}
	activationPolicy := newProxyOwnedSecretPolicy(workloadPolicy, cfg.Models)
	activationSecrets, err := secret.NewResolver(secret.ResolverConfig{
		InstallationID: cfg.InstallationID,
		Policy:         activationPolicy,
		Lookup:         secretLookup,
		Cipher:         environment.cipher,
	})
	if err != nil {
		return nil, err
	}

	taskAdapter, err := work.NewTask(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	inboxAdapter, err := work.NewInbox(notifyingStore, environment.scanner)
	if err != nil {
		return nil, err
	}
	inboxAdapter.SetClock(clock.Now)

	turnScopeLister := func(ctx context.Context) ([]tenancy.Scope, error) {
		tenants := configuredRetentionTenants(cfg)
		projects := configuredRetentionProjects(cfg)
		if cfg.Dev != nil && cfg.Dev.Bootstrap.TenantID != "" {
			tenants = append(tenants, cfg.Dev.Bootstrap.TenantID)
			if cfg.Dev.Bootstrap.ProjectID != "" {
				projects = append(projects, tenancy.Scope{TenantID: cfg.Dev.Bootstrap.TenantID, ProjectID: cfg.Dev.Bootstrap.ProjectID})
			}
		}
		seen := make(map[tenancy.Scope]struct{})
		var out []tenancy.Scope
		add := func(sc tenancy.Scope) {
			if !sc.ProjectScoped() {
				return
			}
			if _, ok := seen[sc]; !ok {
				seen[sc] = struct{}{}
				out = append(out, sc)
			}
		}
		for _, p := range projects {
			add(p)
		}
		for _, tid := range tenants {
			if tid == "" {
				continue
			}
			cursor := ""
			for {
				page, qErr := environment.scanner.Query(ctx, tenancy.Scope{TenantID: tid}, store.ScanQuery{
					Table:   "projects",
					OrderBy: []store.Order{{Column: "id"}},
					After:   cursor,
					Limit:   store.MaxQueryLimit,
				})
				if qErr != nil {
					break
				}
				for _, row := range page.Rows {
					if pid, ok := row.Values["id"].(string); ok && pid != "" {
						add(tenancy.Scope{TenantID: tid, ProjectID: id.ProjectID(pid)})
					}
				}
				if !page.HasMore || page.Next == "" || page.Next == cursor || len(page.Rows) == 0 {
					break
				}
				cursor = page.Next
			}
		}
		return out, nil
	}
	turnStoreAdapter, err := work.NewTurns(notifyingStore, environment.scanner, turnScopeLister)
	if err != nil {
		return nil, err
	}
	var deliveryCoordinator *threadDeliveryCoordinator
	turnService, err := turn.NewService(turn.ServiceConfig{
		Store:     turnStoreAdapter,
		Services:  identityAdapter,
		Authority: identityAdapter,
		Clock:     clock,
		IDs:       ids,
		OnCommit: func(scope tenancy.Scope, threadID id.ThreadID) {
			if deliveryCoordinator != nil {
				deliveryCoordinator.Notify(scope, threadID)
			}
		},
	})
	if err != nil {
		return nil, err
	}
	deliveryCoordinator, err = newThreadDeliveryCoordinator(threadDeliveryConfig{
		Bus:    environment.threadBus,
		Store:  turnStoreAdapter,
		Turns:  turnService,
		Clock:  clock,
		Logger: logger,
		OnDelivered: func(scope tenancy.Scope, _ id.ThreadID) {
			eventHub.notify(scope)
		},
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("thread-delivery", deliveryCoordinator.Close)

	threadRetention, err := newThreadRetentionSweeper(threadRetentionConfig{
		Store:     notifyingStore,
		Scanner:   environment.scanner,
		TurnStore: turnStoreAdapter,
		Bus:       environment.threadBus,
		Scopes:    turnScopeLister,
		Clock:     clock,
		Logger:    logger,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("thread-retention-sweeper", threadRetention.Close)
	pipelinesAdapter, err := work.NewPipelines(notifyingStore, environment.scanner, nil)
	if err != nil {
		return nil, err
	}
	triggersAdapter, err := work.NewTriggers(notifyingStore, environment.scanner, notifyingController, clock.Now, ids.NewEventID)
	if err != nil {
		return nil, err
	}

	factsPermission, err := bridges.NewPermissionSource(authorize.ExecOwnThreadContent, clock)
	if err != nil {
		return nil, err
	}
	executionFacts, err := platform.NewExecutionReader(environment.controller, factsPermission)
	if err != nil {
		return nil, err
	}
	ownership, err := opsapp.NewOwnership(executionFacts, opsapp.RegistryPermissions{}, environment.scanner)
	if err != nil {
		return nil, err
	}

	tenancyAdmin, err := tenancyadmin.NewService(tenancyadmin.Config{
		Clock:             clock,
		IDs:               ids,
		TenantCreate:      identityAdapter,
		TenantKeyRotation: identityAdapter,
		ProjectCreate:     identityAdapter,
		ProjectUpdate:     identityAdapter,
		MembershipGrant:   identityAdapter,
		MembershipRevoke:  identityAdapter,
		MembershipQuery:   identityAdapter,
	})
	if err != nil {
		return nil, err
	}
	bindingService, err := resource.NewService(resource.Config{
		Clock:    clock,
		IDs:      ids,
		Bindings: identityAdapter,
		Deletes:  identityAdapter,
		Reads:    identityAdapter,
		Queries:  identityAdapter,
	})
	if err != nil {
		return nil, err
	}
	var (
		repositoryProvisioner opsapp.RepositoryProvisioner
		scriptResolver        pipeline.ScriptResolver
		gitTemplateFetcher    pipeline.GitTemplateFetcher
		scriptExporter        ScriptExporter
		liveRefHeadQuery      readers.LiveRefHeadQuery
		companion             readers.CodingCompanion
	)
	if cfg.GitCompanion != nil {
		provisioner, err := newHTTPRepositoryProvisioner(cfg)
		if err != nil {
			return nil, err
		}
		builder.addStop("git-companion-transport", provisioner.Close)
		repositoryProvisioner = provisioner
		scriptResolver = provisioner
		gitTemplateFetcher = provisioner
		scriptExporter = provisioner
		liveRefHeadQuery = provisioner
		companion = provisioner
	}
	pipelineManagement, err := pipeline.NewManagement(pipeline.ManagementConfig{
		Clock:        clock,
		IDs:          ids,
		Authorizer:   authorizer,
		Authority:    identityAdapter,
		Changes:      pipelinesAdapter,
		Reader:       pipelinesAdapter,
		Services:     identityAdapter,
		GitTemplates: gitTemplateFetcher,
	})
	if err != nil {
		return nil, err
	}
	admissionRefHeads, err := readers.NewAdmissionRefHeadResolverWithLive(environment.scanner, refHeadReader, liveRefHeadQuery)
	if err != nil {
		return nil, err
	}
	codingGit := &readers.CodingGit{
		DB: notifyingStore, Scanner: environment.scanner, Principals: identityAdapter, Now: clock.Now, Live: companion,
		CleanupFailure: func(err error) {
			logger.Warn("Git observation guard requires reconciliation", "class", loopFailureDetail(err))
		},
	}
	admissionRefHeads.Coding = codingGit
	admission, err := pipeline.NewAdmissionService(pipeline.AdmissionConfig{
		Resolver:     environment.registry,
		Reader:       pipelinesAdapter,
		Scripts:      scriptResolver,
		GitTemplates: gitTemplateFetcher,
		RefHeads:     admissionRefHeads,
	})
	if err != nil {
		return nil, err
	}
	kvStore, err := kv.NewStoreBackend(notifyingStore)
	if err != nil {
		return nil, err
	}
	executionStore, engineState := executionstore.NewPublishing(notifyingStore, environment.scanner, notifyingController, thread.Publisher{
		Git: admissionRefHeads.Coding, Proofs: evidenceReader, ProofLock: platform.AppliedWorkLock, Objects: kvStore,
	})
	executionService, err := shellExecution.NewService(shellExecution.Config{
		Clock:       clock,
		IDs:         ids,
		Authorizer:  authorizer,
		Authority:   identityAdapter,
		Reader:      executionStore,
		State:       executionStore,
		Transitions: executionStore,
		Starts:      executionStore,
	})
	if err != nil {
		return nil, err
	}
	requestService, err := request.NewService(request.Config{
		Clock:       clock,
		IDs:         ids,
		Authorizer:  authorizer,
		Authority:   identityAdapter,
		State:       executionStore,
		Activations: executionStore,
		Resolutions: executionStore,
		RefHeads:    refHeadReader,
	})
	if err != nil {
		return nil, err
	}
	secretManager, err := secret.NewManager(secret.ManagerConfig{
		InstallationID: cfg.InstallationID,
		KeyVersion:     environment.keyVersion,
		Clock:          clock,
		IDs:            ids,
		Executor:       notifyingStore,
		Scanner:        environment.scanner,
		Cipher:         environment.cipher,
		Lookup:         secretLookup,
	})
	if err != nil {
		return nil, err
	}
	kvService, err := kv.NewService(kv.Config{
		Clock:    clock,
		IDs:      ids,
		Executor: notifyingStore,
		Scanner:  environment.scanner,
	})
	if err != nil {
		return nil, err
	}
	serviceInvalidator, err := bridges.NewInvalidator(environment.invalidator)
	if err != nil {
		return nil, err
	}
	serviceAdmin, err := service.NewAdmin(service.AdminConfig{
		Authorizer:    authorizer,
		Authority:     identityAdapter,
		Principals:    identityAdapter,
		Services:      identityAdapter,
		Port:          identityAdapter,
		Invalidations: serviceInvalidator,
		Clock:         clock,
		IDs:           ids,
	})
	if err != nil {
		return nil, err
	}
	executionIdentities := &executionIdentities{controller: environment.controller}
	runtimeDeliverer, err := bridges.NewDeliverer(environment.runtime, executionIdentities)
	if err != nil {
		return nil, err
	}
	// A preparation owns its initial credential delivery directly in the
	// PrepareRequest; the wrapper intercepts only that post-commit delivery.
	deliverer := &activationDeliverer{inner: runtimeDeliverer}
	derivation, err := bridges.NewDerivationKeyResolver(bridges.DerivationKeyConfig{
		Cipher:     environment.cipher,
		Associated: tenantDerivationAssociated(cfg.InstallationID, secret.MinKeyVersion),
	})
	if err != nil {
		return nil, err
	}
	tokenManager, err := token.NewManager(token.ManagerConfig{
		Keys:          identityAdapter,
		Resolver:      derivation,
		Credentials:   identityAdapter,
		Principals:    identityAdapter,
		Services:      identityAdapter,
		Mutations:     identityAdapter,
		Receipts:      receiptLookup,
		Deliverer:     deliverer,
		Invalidations: environment.invalidator,
		Clock:         clock,
		Random:        rand.Reader,
		Bounds:        cfg.tokenBounds(),
	})
	if err != nil {
		return nil, err
	}
	// The renewal loop is composed for every profile that mints workload
	// credentials at activation (development, test and production all wire the
	// activation materializer above). It reads durable running executions, so a
	// composition with no workload credential simply has nothing to renew.
	renewal, err := newRenewalLoop(renewalLoopConfig{
		Controller:  environment.controller,
		Credentials: identityAdapter,
		Manager:     tokenManager,
		Deliverer:   deliverer,
		Clock:       clock,
		IDs:         ids,
		RenewBefore: cfg.RenewBefore,
		Interval:    cfg.RenewInterval,
		Logger:      logger,
	})
	if err != nil {
		return nil, err
	}

	// Retention enforcement. Durable compositions own a store the sweeper
	// can read and delete through; the shared persistent builder installs it.
	// The loop runs immediately at startup and then once per interval.
	var retention *retentionLoop
	if environment.retention != nil || cfg.GitStorageRoot != "" {
		if environment.retention == nil {
			return nil, fault.Wrap(fault.InvalidInput,
				"retained-commit keep refs are configured but this composition has no durable retention store",
				ErrKeepRefsWithoutRetainedCommits)
		}
		retentionSweeper, err := installation.NewRetentionSweeper(
			installation.RetentionPolicy{RawContentOptIn: hasRecordedModelContent(cfg.Models)},
			environment.retention,
		)
		if err != nil {
			return nil, err
		}
		var commits retainedCommitReader
		var keepRefs retainedCommitKeeper
		if companion != nil || cfg.GitStorageRoot != "" {
			reader, ok := environment.retention.(retainedCommitReader)
			if !ok {
				// A retention store that cannot enumerate retained commits would
				// either skip the sweep or be mistaken for "nothing retained",
				// releasing every keep ref. Refuse startup instead.
				return nil, fault.Wrap(fault.InvalidInput,
					"retained-commit keep refs are configured but the durable store cannot supply retained commits",
					ErrKeepRefsWithoutRetainedCommits)
			}
			commits = reader
			// The serving worker owns pin/receive serialization. A second
			// mounted-root sweeper would bypass that fence.
			keepRefs = companion
			if companion == nil || cfg.GitStorageRoot != "" && len(cfg.GitCompanion.Tenants) > 0 {
				keepRefs, err = gitkeep.New(gitkeep.Config{
					StorageRoot:  cfg.GitStorageRoot,
					Repositories: cfg.GitRepositories,
				})
				if err != nil {
					return nil, err
				}
				if companion != nil {
					keepRefs = tenantKeepers{companion: companion, mounted: keepRefs, tenants: cfg.GitCompanion.Tenants}
				}
			}
		}
		retention, err = newRetentionLoop(retentionLoopConfig{
			Sweeper: retentionSweeper,
			Scopes: controllerRetentionScopes{
				controller: environment.controller,
				scanner:    environment.scanner,
				tenants:    configuredRetentionTenants(cfg),
				projects:   configuredRetentionProjects(cfg),
			},
			Commits:  commits,
			KeepRefs: keepRefs,
			Clock:    clock,
			Interval: DefaultRetentionInterval,
			Logger:   logger,
		})
		if err != nil {
			return nil, err
		}
	}
	// Development and the injected test form authenticate the derived
	// execution credential the composition delivers. The durable compositions
	// (production and the durable test profile) keep the token resolver and
	// never construct the static development authenticator.
	principals := environment.principal
	if !cfg.durable() {
		combined, err := newCombinedPrincipalResolver(environment.principal, tokenManager, environment.credentials, clock)
		if err != nil {
			return nil, err
		}
		principals = combined
	}
	activation, err := newActivationMaterializer(activationMaterializerConfig{
		Resolver:    activationSecrets,
		Scripts:     scriptExporter,
		Lookup:      environment.credentials,
		Credentials: identityAdapter,
		TenantKeys:  identityAdapter,
		Derivation:  derivation,
		Manager:     tokenManager,
		Controller:  environment.controller,
		IDs:         ids,
		Clock:       clock,
		Models:      cfg.Models,
		WorkloadURL: cfg.workloadBaseURL(),
	})
	if err != nil {
		return nil, err
	}
	credentialAdmin, err := token.NewCredentialAdmin(token.CredentialAdminConfig{
		Authorizer:  authorizer,
		Authority:   identityAdapter,
		Principals:  identityAdapter,
		Services:    identityAdapter,
		Credentials: identityAdapter,
		Manager:     tokenManager,
		Receipts:    receiptLookup,
		Clock:       clock,
		IDs:         ids,
	})
	if err != nil {
		return nil, err
	}
	execReader, err := newControllerExecutionReader(environment.controller)
	if err != nil {
		return nil, err
	}
	threadSettler, err := newThreadSettler(threadSettlerConfig{
		Bus:    environment.threadBus,
		Tasks:  taskAdapter,
		Store:  notifyingStore,
		Clock:  clock,
		Logger: logger,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("thread-settler", threadSettler.Close)
	threadEmitter, err := newThreadEmitter(threadEmitterConfig{
		Bus:        environment.threadBus,
		Settler:    threadSettler,
		Executions: execReader,
		Actions:    execReader,
		Clock:      clock,
		Logger:     logger,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("thread-emitter", threadEmitter.Close)
	notifyingStore.onEvents = threadEmitter.ObserveEvents
	notifyingController.onEvents = threadEmitter.ObserveEvents

	var coding *thread.CodingAdmission
	if companion != nil {
		coding = &thread.CodingAdmission{Reader: identityAdapter, Fences: taskAdapter,
			RepairGit: codingGit, Repairs: taskAdapter,
			Workspace: thread.GitWorkspace{Reader: admissionRefHeads.Coding}}
	}
	taskService, err := thread.NewService(thread.ServiceConfig{
		Coding:     coding,
		Clock:      clock,
		IDs:        ids,
		Authorizer: authorizer,
		Authority:  identityAdapter,
		Principals: identityAdapter,
		Pipelines:  pipelinesAdapter,
		Reader:     taskAdapter,
		Executions: executionReader,
		Aggregates: executionStore,
		Admission:  admission,
		Creates:    taskAdapter,
		Edits:      taskAdapter,
		Starts:     taskAdapter,
		Asks:       taskAdapter,
		Replies:    taskAdapter,
		Cancels:    taskAdapter,
		Completes:  taskAdapter,
		Progress:   taskAdapter,
		// ThreadSnapshots intentionally omitted: execution admission builds an
		// immutable bounded WorkOrder from Postgres thread metadata/brief/handoffs
		// with zero dependency on live JetStream room reads.
		DefaultTimeout: cfg.DefaultActionTimeout,
	})
	if err != nil {
		return nil, err
	}
	inboxService, err := inbox.NewService(inbox.ServiceConfig{
		Authorizer: authorizer,
		Authority:  identityAdapter,
		Principals: identityAdapter,
		Queries:    inboxAdapter,
	})
	if err != nil {
		return nil, err
	}
	logReader, err := shellLog.NewReader(shellLog.ReaderConfig{
		Authorizer: authorizer,
		Authority:  identityAdapter,
		Principals: identityAdapter,
		Ownership:  ownershipReader,
		Sink:       environment.logSink,
		Clock:      clock,
	})
	if err != nil {
		return nil, err
	}
	verifier, err := verify.New(verify.Config{
		Principals: principals,
		Bindings:   bindingReader,
		Evidence:   evidenceReader,
		Decisions:  decisionReader,
		Membership: identityAdapter,
		Records:    recordAdapter,
		Clock:      clock,
		NewID:      identitySource{IDs: ids}.NewVerificationID,
	})
	if err != nil {
		return nil, err
	}
	reporter, err := verify.NewReporter(verify.ReportConfig{
		Authorizer:    authorizer,
		Authority:     identityAdapter,
		Bindings:      bindingReader,
		Verifications: verificationReader,
		Reports:       reportAdapter,
		Clock:         clock,
		IDs:           ids,
	})
	if err != nil {
		return nil, err
	}

	bindingAuth, err := newBindingAuthenticator(principals)
	if err != nil {
		return nil, err
	}
	// The optional configured model gateway is constructed before the operation
	// bindings so an incomplete enabled configuration refuses startup. A nil
	// configuration returns the disabled port without touching any dependency.
	// The composition adopts the provider transport and stops it at shutdown.
	var sharedModelTransport http.RoundTripper
	var sharedBudgetTracker *gateway.BudgetTracker
	if cfg.Models != nil {
		if err := cfg.Models.validate(cfg.Profile); err != nil {
			return nil, err
		}
		var stopModels func(context.Context) error
		sharedModelTransport, stopModels = cfg.Models.transportFor()
		builder.addStop("model-gateway-transport", stopModels)
		sharedBudgetTracker, err = newSharedBudgetTracker(cfg.Models, environment.store, environment.scanner, clock, ids.NewEventID, eventHub.notify)
		if err != nil {
			return nil, err
		}
	}
	modelInvocation, _, err := newConfiguredModels(modelGatewayDependencies{
		Config:         cfg.Models,
		Profile:        cfg.Profile,
		InstallationID: cfg.InstallationID,
		Controller:     environment.controller,
		Credentials:    bindingAuth,
		Authorizer:     authorizer,
		Authority:      identityAdapter,
		Lookup:         secretLookup,
		Cipher:         environment.cipher,
		Store:          environment.store,
		Scanner:        environment.scanner,
		BudgetTracker:  sharedBudgetTracker,
		IDs:            ids,
		Clock:          clock,
		Transport:      sharedModelTransport,
	})
	if err != nil {
		return nil, err
	}
	llmProxy, _, err := newLLMProxyHandler(llmProxyDependencies{
		Config:         cfg.Models,
		Profile:        cfg.Profile,
		InstallationID: cfg.InstallationID,
		Controller:     environment.controller,
		Turns:          turnService,
		Principals:     bindingAuth,
		Authority:      identityAdapter,
		Lookup:         secretLookup,
		Cipher:         environment.cipher,
		Store:          environment.store,
		Scanner:        environment.scanner,
		BudgetTracker:  sharedBudgetTracker,
		NewUsageID:     ids.NewUsageID,
		NewEventID:     ids.NewEventID,
		OnBudgetEvent:  eventHub.notify,
		Clock:          clock,
		Transport:      sharedModelTransport,
	})
	if err != nil {
		return nil, err
	}
	// The optional external tool proxy is constructed before the operation
	// bindings so an incomplete enabled configuration refuses startup. A nil
	// configuration returns the disabled port without touching any dependency.
	toolInvocation, err := newConfiguredTools(toolProxyDependencies{
		Config:         cfg.ToolProxy,
		InstallationID: cfg.InstallationID,
		Controller:     environment.controller,
		Credentials:    bindingAuth,
		Authorizer:     authorizer,
		Authority:      identityAdapter,
		Lookup:         secretLookup,
		Cipher:         environment.cipher,
		Store:          environment.store,
		IDs:            ids,
		Clock:          clock,
	})
	if err != nil {
		return nil, err
	}
	eventIngress, err := event.NewIngress(event.IngressConfig{
		Credentials:  bindingAuth,
		Authority:    identityAdapter,
		Authorizer:   authorizer,
		Port:         ingressAdapter,
		Clock:        clock,
		NewEventID:   ids.NewEventID,
		NewReceiptID: ids.NewReceiptID,
	})
	if err != nil {
		return nil, err
	}
	eventReadService, err := event.NewReader(event.ReadConfig{
		Authorizer: authorizer,
		Authority:  identityAdapter,
		Principals: identityAdapter,
		Port:       eventReader,
	})
	if err != nil {
		return nil, err
	}
	eventSubscriber, err := event.NewSubscriber(event.SubscribeConfig{
		Authorizer: authorizer,
		Authority:  identityAdapter,
		Principals: identityAdapter,
		Cursor:     cursorReader,
		Validity:   environment.validity,
		Clock:      clock,
	})
	if err != nil {
		return nil, err
	}

	tenantKeys := tenantKeySource{
		cipher:     environment.cipher,
		keyVersion: environment.keyVersion,
		associated: tenantDerivationAssociated(cfg.InstallationID, environment.keyVersion),
	}
	bindings, err := opsapp.Bindings(opsapp.Dependencies{
		ReviewGit:       codingGit,
		Tenancy:         tenancyAdmin,
		Bindings:        bindingService,
		Pipelines:       pipelineManagement,
		Admission:       admission,
		Executions:      executionService,
		Receipts:        receiptLookup,
		Secrets:         secretManager,
		KV:              kvService,
		Authority:       identityAdapter,
		Scanner:         environment.scanner,
		Services:        serviceAdmin,
		Credentials:     credentialAdmin,
		Tasks:           taskService,
		Turns:           turnService,
		Inbox:           inboxService,
		Requests:        requestService,
		Logs:            logReader,
		Verifier:        verifier,
		ActorActions:    actorActions{principals: principals, identities: executionIdentities},
		Reports:         &metricsReports{inner: reporter, metrics: operations},
		Events:          &eventPublication{ingress: eventIngress, credentials: bindingAuth},
		EventRead:       eventReadService,
		EventSubscribe:  eventSubscriber,
		Models:          modelInvocation,
		Tools:           toolInvocation,
		Repositories:    repositoryProvisioner,
		IDs:             identitySource{IDs: ids},
		TenantKeys:      tenantKeys,
		ActionTimeout:   cfg.DefaultActionTimeout,
		OnThreadComment: threadEmitter.EmitThreadComment,
	})
	if err != nil {
		return nil, err
	}

	if err := builder.before("router"); err != nil {
		return nil, err
	}
	router, err := transportops.NewRouter(transportops.Config{
		Principals: principals,
		Scopes:     ownership,
		Executions: ownership,
		Bindings:   bindings,
	})
	if err != nil {
		return nil, err
	}
	// The optional public discovery document is validated at construction and
	// served from a static provider that copies it on every call. Without it the
	// fixed route stays a clean 404, so kodema login reports that the login
	// configuration is unavailable instead of inventing OAuth endpoints.
	restConfig := httpapi.Config{Router: router}
	document, discoveryConfigured, err := cfg.discoveryDocument()
	if err != nil {
		return nil, err
	}
	if discoveryConfigured {
		provider, err := newStaticDiscovery(document)
		if err != nil {
			return nil, err
		}
		restConfig.Discovery = provider
	} else if cfg.Profile == ProfileProduction && cfg.Production != nil &&
		cfg.Production.OIDC.JWKSURL != "" {
		// Production human authentication is configured but interactive login
		// has no published client configuration. Service-only deployments are
		// legitimate, so this is one startup warning rather than a refusal.
		logger.Warn("public login discovery is not configured; interactive login is unavailable",
			"profile", string(cfg.Profile),
			"route", api.DiscoveryPath)
	}
	restEdge, err := httpapi.NewEdgeWithConfig(restConfig)
	if err != nil {
		return nil, err
	}
	mcpEdge, err := mcp.NewEdge(mcp.Config{
		Router:     router,
		Principals: principals,
		ServerInfo: api.MCPImplementation{Name: "kodema", Version: cfg.ServerVersion},
	})
	if err != nil {
		return nil, err
	}
	var brokerWakeup eventWakeupSubscriber
	if candidate, ok := environment.publisher.(eventWakeupSubscriber); ok {
		brokerWakeup = candidate
	}
	eventStreamHandler, err := newProjectEventStreamHandler(projectEventStreamConfig{
		Principals:   principals,
		Scopes:       ownership,
		Subscriber:   eventSubscriber,
		Reader:       eventReadService,
		Hub:          eventHub,
		BrokerWakeup: brokerWakeup,
		Clock:        clock,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("event-stream", eventStreamHandler.Close)
	pipelineRenderHandler, err := newPipelineRenderHandler(pipelineRenderConfig{
		Principals: principals,
		Scopes:     ownership,
		Pipelines:  pipelineManagement,
	})
	if err != nil {
		return nil, err
	}

	threadRoomHandler, err := newThreadRoomHandler(threadRoomConfig{
		Principals: principals,
		Scopes:     ownership,
		Authority:  identityAdapter,
		Validity:   environment.validity,
		Tasks:      taskAdapter,
		Executions: execReader,
		Store:      notifyingStore,
		Scanner:    environment.scanner,
		KV:         kvStore,
		Bus:        environment.threadBus,
		Turns:      turnService,
		Delivery:   deliveryCoordinator,
		Clock:      clock,
		IDs:        ids,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("thread-room-handler", threadRoomHandler.Close)

	handler := newPublicHandler(restEdge, mcpEdge, cfg.MCPPath, restConfig.Discovery, llmProxy, eventStreamHandler, pipelineRenderHandler, threadRoomHandler)

	tracked, err := newTrackedRuntime(environment.runtime, closePolicyForRuntime(cfg.Installation.Runtime))
	if err != nil {
		return nil, err
	}
	tracked.activation = activation
	// The Kernel removes workloads directly, so the engine sees a decorator
	// that drains the runtime log seam into the retained sink before the real
	// removal. App.runtime stays the tracked runtime so an explicit stop is
	// forgotten only after confirmed evidence, and the process runtime still
	// stops its own workloads on close. Durable Podman/Kubernetes workloads stay
	// running across a controller close and are adopted by the next controller.
	executionScopes, err := newControllerExecutionScopes(environment.controller)
	if err != nil {
		return nil, err
	}
	logCursors, err := newFileLogCursorStore(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	collecting, err := newLogCollectingRuntime(logCollectionConfig{
		Inner:     tracked,
		Sink:      environment.logSink,
		Live:      environment.liveLog,
		Scopes:    executionScopes,
		Cursors:   logCursors,
		PageBytes: shellLog.DefaultBounds.MaxChunkBytes,
	})
	if err != nil {
		return nil, err
	}
	builder.addStop("live-log-runtime", collecting.Close)
	engine := kernelengine.New(newPreparationState(engineState, activation), collecting, environment.workspace, clock)
	dispatcher, err := event.NewDispatcher(event.DispatcherConfig{
		Outbox: environment.outbox,
		Publisher: &metricsPublisher{
			inner:     environment.publisher,
			metrics:   operations,
			onPublish: func(envelope event.Envelope) { eventHub.notify(envelope.Scope) },
		},
		BatchSize: 64,
		Idle: func(ctx context.Context) error {
			return clock.Sleep(ctx, cfg.LoopInterval)
		},
	})
	if err != nil {
		return nil, err
	}
	processor, err := trigger.NewProcessor(trigger.ProcessorConfig{
		Events:         triggersAdapter,
		Candidates:     pipelinesAdapter,
		Selections:     triggersAdapter,
		Select:         triggersAdapter,
		Admission:      admission,
		Start:          &metricsStart{inner: triggersAdapter, metrics: operations},
		Completion:     triggersAdapter,
		Clock:          clock,
		IDs:            ids,
		DefaultTimeout: cfg.DefaultActionTimeout,
		Idle: func(ctx context.Context) error {
			return clock.Sleep(ctx, cfg.LoopInterval)
		},
	})
	if err != nil {
		return nil, err
	}

	if err := builder.before("seed"); err != nil {
		return nil, err
	}
	if err := seedFirstAdmin(ctx, environment.store, environment.scanner, ids, environment.cipher,
		cfg.InstallationID, environment.keyVersion, environment.seed, clock); err != nil {
		return nil, err
	}

	if cfg.Profile == ProfileTest && cfg.Test != nil {
		logger.Warn("test composition: single host with a local keyfile; never use this profile in production",
			"profile", string(cfg.Profile),
			"store", "postgres",
			"runtime", string(cfg.Installation.Runtime),
			"keys", string(cfg.Installation.Keys),
			"messaging", "nats")
	} else if cfg.Profile != ProfileProduction {
		logger.Warn("development composition uses explicitly ephemeral adapters",
			"profile", string(cfg.Profile),
			"store", "memory",
			"runtime", "process",
			"keys", "ephemeral",
			"messaging", "in-process",
			"authenticator", "DevAuthenticator",
			"first_admin_seed", environment.seed != nil)
	}

	settlement := newTaskSettlement(environment.controller, environment.controller, environment.scanner, taskService)
	settlement.store = notifyingStore
	settlement.onSettled = threadSettler.Trigger

	return &App{
		cfg:           cfg,
		logger:        logger,
		handler:       handler,
		engine:        engine,
		events:        dispatcher,
		trigger:       processor,
		metrics:       operations,
		metricsSource: newMetricsSource(environment.outbox, triggersAdapter, environment.controller, operations),
		eventStream:   eventStreamHandler,
		threadRoom:    threadRoomHandler,
		settlement:    settlement,
		runtime:       tracked,
		renewal:       renewal,
		retention:     retention,
		clock:         clock,
		gate:          newDispatchGate(!cfg.dispatchDisabled),
		done:          make(chan struct{}),
	}, nil
}
