package readers_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/optimiware/kodema/internal/adapter/store/memory"
	"github.com/optimiware/kodema/internal/adapter/store/units/readers"
	"github.com/optimiware/kodema/internal/control/pipeline"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/service"
	"github.com/optimiware/kodema/internal/control/store"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

func seedGitBindingWithMetadata(
	t *testing.T,
	backend *memory.Store,
	scope tenancy.Scope,
	bindingID string,
	resourceID resource.ResourceID,
	serviceID service.ServiceID,
	ops []string,
	reportableEvents []string,
	meta map[string]string,
) {
	t.Helper()
	operations, err := jsonMarshal(ops)
	if err != nil {
		t.Fatalf("encode operations: %v", err)
	}
	origins, err := jsonMarshal([]string{"https://git.example.test"})
	if err != nil {
		t.Fatalf("encode origins: %v", err)
	}
	reportable, err := jsonMarshal(reportableEvents)
	if err != nil {
		t.Fatalf("encode reportable: %v", err)
	}
	metadata, err := jsonMarshal(meta)
	if err != nil {
		t.Fatalf("encode metadata: %v", err)
	}
	if _, err := backend.Execute(context.Background(), scope, store.Unit{
		Writes: []store.Write{{
			Table:  "resource_bindings",
			ID:     bindingID,
			Insert: true,
			Values: map[string]any{
				"resource_id":       string(resourceID),
				"service_id":        string(serviceID),
				"origins":           origins,
				"operations":        operations,
				"reportable_events": reportable,
				"metadata":          metadata,
				"version":           int64(1),
				"created_at":        testNow,
			},
		}},
	}); err != nil {
		t.Fatalf("seed git binding %s: %v", bindingID, err)
	}
}

func TestAdmissionRefHeadResolverResolvesByResourceIDAndRepoNameWithStrictScoping(t *testing.T) {
	const (
		sha1 = "1111111111111111111111111111111111111111"
		sha2 = "2222222222222222222222222222222222222222"
		sha3 = "3333333333333333333333333333333333333333"
	)

	backend := newStore()
	scopeA := testScope()
	scopeOtherProject := tenancy.Scope{TenantID: scopeA.TenantID, ProjectID: id.ProjectID("project-other")}
	scopeOtherTenant := otherScope()

	refReader, err := readers.NewRefHeadReader(backend)
	if err != nil {
		t.Fatalf("NewRefHeadReader: %v", err)
	}
	resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
	if err != nil {
		t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
	}

	seedGitBindingWithMetadata(t, backend, scopeA, "bind-web", "git-shop-web", "git",
		[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
		[]string{"git.ref.updated"},
		map[string]string{"kind": "git", "repository": "shop/web", "default_branch": "develop"},
	)
	seedGitBindingWithMetadata(t, backend, scopeA, "bind-non-git", "bucket-assets", "s3-svc",
		[]string{"artifact.publish"},
		[]string{},
		map[string]string{"kind": "artifact"},
	)

	// Unborn ref before any push fails with NotFound and an actionable hint.
	_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      scopeA,
		Repository: "git-shop-web",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("unborn ref error = %v; want NotFound", err)
	}

	// Push initial commit and follow-up commit on default_branch ("develop") and "main".
	commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-1", "git-shop-web", "refs/heads/develop", "", sha1, false, "corr-1")
	commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-2", "git-shop-web", "refs/heads/develop", sha1, sha2, false, "corr-2")
	commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-3", "git-shop-web", "refs/heads/main", "", sha3, false, "corr-3")

	// Empty ref resolves binding metadata default_branch ("develop" -> "refs/heads/develop") to latest sha2.
	got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      scopeA,
		Repository: "git-shop-web",
	})
	if err != nil {
		t.Fatalf("ResolveRefHead by resource_id: %v", err)
	}
	if got.ResourceID != "git-shop-web" || got.Ref != "refs/heads/develop" || got.Commit != sha2 {
		t.Fatalf("got = %+v; want resource=git-shop-web ref=refs/heads/develop commit=%s", got, sha2)
	}

	// Lookup by repository name ("shop/web") with short branch name ("main") resolves sha3.
	gotByName, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      scopeA,
		Repository: "shop/web",
		Ref:        "main",
	})
	if err != nil {
		t.Fatalf("ResolveRefHead by repo name: %v", err)
	}
	if gotByName.ResourceID != "git-shop-web" || gotByName.Ref != "refs/heads/main" || gotByName.Commit != sha3 {
		t.Fatalf("gotByName = %+v; want resource=git-shop-web ref=refs/heads/main commit=%s", gotByName, sha3)
	}

	// Deleted ref is refused with NotFound.
	commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-4", "git-shop-web", "refs/heads/temp", "", sha1, false, "corr-4")
	commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-5", "git-shop-web", "refs/heads/temp", sha1, strings.Repeat("0", 40), true, "corr-5")
	_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      scopeA,
		Repository: "git-shop-web",
		Ref:        "refs/heads/temp",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
		t.Fatalf("deleted ref error = %v; want NotFound", err)
	}

	// Strict cross-project and cross-tenant isolation: neither other project nor other tenant sees git-shop-web.
	for name, foreign := range map[string]tenancy.Scope{
		"other project same tenant": scopeOtherProject,
		"other tenant":              scopeOtherTenant,
	} {
		t.Run(name, func(t *testing.T) {
			for _, repo := range []string{"git-shop-web", "shop/web"} {
				_, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
					Scope:      foreign,
					Repository: repo,
					Ref:        "refs/heads/develop",
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
					t.Fatalf("%s (%s) error = %v; want NotFound", name, repo, err)
				}
			}
		})
	}

	// Non-git resource binding is refused as InvalidInput.
	_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      scopeA,
		Repository: "bucket-assets",
		Ref:        "refs/heads/main",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("non-git binding error = %v; want InvalidInput", err)
	}

	// Tenant-wide scope (missing ProjectID) is refused as InvalidInput.
	_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
		Scope:      tenancy.Scope{TenantID: scopeA.TenantID},
		Repository: "git-shop-web",
		Ref:        "refs/heads/develop",
	})
	if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
		t.Fatalf("tenant-wide scope error = %v; want InvalidInput", err)
	}
}

type fakeLiveRefHeadQuery struct {
	calls []struct {
		tenantID   id.TenantID
		repository string
		resourceID resource.ResourceID
		ref        string
	}
	commit string
	found  bool
	err    error
}

func (f *fakeLiveRefHeadQuery) QueryRefHead(
	_ context.Context,
	tenantID id.TenantID,
	repository string,
	resourceID resource.ResourceID,
	ref string,
) (string, bool, error) {
	f.calls = append(f.calls, struct {
		tenantID   id.TenantID
		repository string
		resourceID resource.ResourceID
		ref        string
	}{tenantID, repository, resourceID, ref})
	if f.err != nil {
		return "", false, f.err
	}
	return f.commit, f.found, nil
}

type paginatedFastPathScanner struct {
	inner store.Scanner
	pages []store.QueryPage
	calls int
}

func (s *paginatedFastPathScanner) Query(ctx context.Context, scope tenancy.Scope, query store.ScanQuery) (store.QueryPage, error) {
	if query.Table == "resource_bindings" && query.Equals["resource_id"] != nil {
		idx := s.calls
		s.calls++
		if idx < len(s.pages) {
			return s.pages[idx], nil
		}
		return store.QueryPage{}, nil
	}
	return s.inner.Query(ctx, scope, query)
}

func TestAdmissionRefHeadResolverCompositeLiveCompanionAndEdgeCases(t *testing.T) {
	const (
		sha1   = "1111111111111111111111111111111111111111"
		sha256 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	)

	t.Run("uses live Git companion when configured and never falls back to stale event when unborn", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-web", "git-shop-web", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "shop/web.git", "default_branch": "main"},
		)
		// Seed a stale git.ref.updated event in the store.
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-stale", "git-shop-web", "refs/heads/main", "", sha1, false, "corr-stale")

		// 1. Live companion returns a 64-char SHA-256 commit (different from the stale event).
		liveFound := &fakeLiveRefHeadQuery{commit: sha256, found: true}
		resolver, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, liveFound)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "shop/web",
		})
		if err != nil {
			t.Fatalf("ResolveRefHead(live found): %v", err)
		}
		if got.Commit != sha256 || got.ResourceID != "git-shop-web" || got.Ref != "refs/heads/main" {
			t.Fatalf("got = %+v; want commit=%s resource=git-shop-web ref=refs/heads/main", got, sha256)
		}
		if len(liveFound.calls) != 1 || liveFound.calls[0].repository != "shop/web" || liveFound.calls[0].resourceID != "git-shop-web" {
			t.Fatalf("live calls = %+v; want repo=shop/web resource_id=git-shop-web", liveFound.calls)
		}

		// 2. Live companion reports ref is unborn/deleted -> MUST NOT fall back to the stale sha1 event!
		liveUnborn := &fakeLiveRefHeadQuery{found: false}
		resolverUnborn, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, liveUnborn)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive(unborn): %v", err)
		}
		_, err = resolverUnborn.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "git-shop-web",
			Ref:        "refs/heads/main",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("live unborn with stale store event err = %v; want NotFound (must not fall back to stale event)", err)
		}

		// 3. When live companion is nil, falls back to RefHeadReader (events store).
		resolverStoreOnly, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, nil)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive(nil): %v", err)
		}
		gotStore, err := resolverStoreOnly.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "shop/web.git",
			Ref:        "main",
		})
		if err != nil {
			t.Fatalf("store-only ResolveRefHead: %v", err)
		}
		if gotStore.Commit != sha1 {
			t.Fatalf("store-only commit = %q; want %q", gotStore.Commit, sha1)
		}
	})

	t.Run("ambiguous metadata repository fails with InvalidInput while explicit resource_id succeeds", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-a", "git-web-a", "git",
			[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "shop/web"},
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-b", "git-web-b", "git",
			[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "shop/web.git"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-a", "git-web-a", "refs/heads/main", "", sha256, false, "corr-a")

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "shop/web",
			Ref:        "refs/heads/main",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("ambiguous repo err = %v; want InvalidInput", err)
		}

		// Explicit resource_id disambiguates cleanly and supports 64-char SHA-256 OIDs.
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "git-web-a",
			Ref:        "refs/heads/main",
		})
		if err != nil {
			t.Fatalf("explicit resource_id ResolveRefHead: %v", err)
		}
		if got.ResourceID != "git-web-a" || got.Commit != sha256 {
			t.Fatalf("got = %+v; want resource=git-web-a commit=%s", got, sha256)
		}
	})

	t.Run("git-admin matches admin when metadata repository is empty", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-admin", "git-admin", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git"},
		)
		live := &fakeLiveRefHeadQuery{commit: sha1, found: true}
		resolver, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, live)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "admin",
		})
		if err != nil {
			t.Fatalf("ResolveRefHead(admin): %v", err)
		}
		if got.ResourceID != "git-admin" || got.Commit != sha1 {
			t.Fatalf("got = %+v; want resource=git-admin commit=%s", got, sha1)
		}
		if len(live.calls) != 1 || live.calls[0].repository != "admin" || live.calls[0].resourceID != "git-admin" {
			t.Fatalf("live calls = %+v; want repo=admin resource_id=git-admin", live.calls)
		}
	})

	t.Run("fast path paginates when page.HasMore is true", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		nonGitOps, _ := jsonMarshal([]string{"artifact.publish"})
		gitOps, _ := jsonMarshal([]string{string(resource.OperationGitRefUpdate)})
		origins, _ := jsonMarshal([]string{"https://git.example.test"})
		emptyArr, _ := jsonMarshal([]string{})
		reportable, _ := jsonMarshal([]string{"git.ref.updated"})
		nonGitMeta, _ := jsonMarshal(map[string]string{"kind": "artifact"})
		gitMeta, _ := jsonMarshal(map[string]string{"kind": "git", "repository": "shop/web"})

		scanner := &paginatedFastPathScanner{
			inner: backend,
			pages: []store.QueryPage{
				{
					Rows: []store.Row{{
						Table: "resource_bindings",
						Values: map[string]any{
							"id":                "bind-1",
							"tenant_id":         string(scopeA.TenantID),
							"project_id":        string(scopeA.ProjectID),
							"resource_id":       "git-shop-web",
							"service_id":        "other-svc",
							"origins":           origins,
							"operations":        nonGitOps,
							"reportable_events": emptyArr,
							"metadata":          nonGitMeta,
							"version":           int64(1),
							"created_at":        testNow,
						},
					}},
					HasMore: true,
					Next:    "cursor-2",
				},
				{
					Rows: []store.Row{{
						Table: "resource_bindings",
						Values: map[string]any{
							"id":                "bind-2",
							"tenant_id":         string(scopeA.TenantID),
							"project_id":        string(scopeA.ProjectID),
							"resource_id":       "git-shop-web",
							"service_id":        "git",
							"origins":           origins,
							"operations":        gitOps,
							"reportable_events": reportable,
							"metadata":          gitMeta,
							"version":           int64(1),
							"created_at":        testNow,
						},
					}},
					HasMore: false,
				},
			},
		}
		live := &fakeLiveRefHeadQuery{commit: sha1, found: true}
		resolver, err := readers.NewAdmissionRefHeadResolverWithLive(scanner, refReader, live)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "git-shop-web",
		})
		if err != nil {
			t.Fatalf("paginated fast-path ResolveRefHead: %v", err)
		}
		if got.ResourceID != "git-shop-web" || got.Commit != sha1 || scanner.calls != 2 {
			t.Fatalf("got = %+v, scanner.calls = %d; want commit=%s calls=2", got, scanner.calls, sha1)
		}
	})
}

type paginatedBindingScanner struct {
	inner store.Scanner
	pages []store.QueryPage
	calls int
}

func (s *paginatedBindingScanner) Query(ctx context.Context, scope tenancy.Scope, query store.ScanQuery) (store.QueryPage, error) {
	if query.Table == "resource_bindings" && len(query.Equals) == 0 {
		idx := s.calls
		s.calls++
		if idx < len(s.pages) {
			return s.pages[idx], nil
		}
		return store.QueryPage{}, nil
	}
	return s.inner.Query(ctx, scope, query)
}

func makeGitBindingRow(t *testing.T, scope tenancy.Scope, bindingID, resourceID, repoName, defaultBranch string) store.Row {
	t.Helper()
	gitOps, err := jsonMarshal([]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)})
	if err != nil {
		t.Fatalf("encode ops: %v", err)
	}
	origins, err := jsonMarshal([]string{"https://git.example.test"})
	if err != nil {
		t.Fatalf("encode origins: %v", err)
	}
	reportable, err := jsonMarshal([]string{"git.ref.updated"})
	if err != nil {
		t.Fatalf("encode reportable: %v", err)
	}
	metaMap := map[string]string{"kind": "git"}
	if repoName != "" {
		metaMap["repository"] = repoName
	}
	if defaultBranch != "" {
		metaMap["default_branch"] = defaultBranch
	}
	metadata, err := jsonMarshal(metaMap)
	if err != nil {
		t.Fatalf("encode metadata: %v", err)
	}
	return store.Row{
		Table: "resource_bindings",
		Values: map[string]any{
			"id":                bindingID,
			"tenant_id":         string(scope.TenantID),
			"project_id":        string(scope.ProjectID),
			"resource_id":       resourceID,
			"service_id":        "git",
			"origins":           origins,
			"operations":        gitOps,
			"reportable_events": reportable,
			"metadata":          metadata,
			"version":           int64(1),
			"created_at":        testNow,
		},
	}
}

func TestAdmissionRefHeadResolverProjectDefaultFallback(t *testing.T) {
	const (
		sha1 = "1111111111111111111111111111111111111111"
		sha2 = "2222222222222222222222222222222222222222"
		sha3 = "3333333333333333333333333333333333333333"
	)

	t.Run("zero non-admin git bindings fails closed with NotFound", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		// Seed non-git binding, standard git-admin (empty metadata), and custom resource pointing to admin/admin-sub.
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-non-git", "bucket-assets", "s3-svc",
			[]string{"artifact.publish"}, []string{}, map[string]string{"kind": "artifact"},
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "git-admin", "git-admin", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			nil,
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-admin-alias", "res-admin-custom", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "admin.git"},
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-admin-sub", "res-admin-sub", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "admin/policy"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-admin", "git-admin", "refs/heads/main", "", sha1, false, "corr-admin")

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope:      scopeA,
			Repository: "",
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("zero non-admin git bindings error = %v; want NotFound", err)
		}
	})

	t.Run("single non-admin git binding auto-resolves while ignoring git-admin and non-git bindings", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "git-admin", "git-admin", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			nil,
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-artifact", "bucket-assets", "s3-svc",
			[]string{"artifact.publish"}, []string{}, map[string]string{"kind": "artifact"},
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-app", "git-app", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "shop/app", "default_branch": "develop"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-1", "git-app", "refs/heads/develop", "", sha1, false, "corr-1")
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-2", "git-app", "refs/heads/main", "", sha2, false, "corr-2")

		// Store-backed resolution uses default_branch ("develop") when Ref is empty.
		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if err != nil {
			t.Fatalf("ResolveRefHead(empty repo, default ref): %v", err)
		}
		if got.ResourceID != "git-app" || got.Ref != "refs/heads/develop" || got.Commit != sha1 {
			t.Fatalf("got = %+v; want resource=git-app ref=refs/heads/develop commit=%s", got, sha1)
		}

		// Explicit Ref overrides default_branch.
		gotMain, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
			Ref:   "main",
		})
		if err != nil {
			t.Fatalf("ResolveRefHead(empty repo, main): %v", err)
		}
		if gotMain.ResourceID != "git-app" || gotMain.Ref != "refs/heads/main" || gotMain.Commit != sha2 {
			t.Fatalf("gotMain = %+v; want resource=git-app ref=refs/heads/main commit=%s", gotMain, sha2)
		}

		// Live companion receives verified repo/resource_id and unborn fails closed without falling back to store events.
		live := &fakeLiveRefHeadQuery{commit: sha3, found: true}
		liveResolver, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, live)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive: %v", err)
		}
		gotLive, err := liveResolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if err != nil {
			t.Fatalf("live ResolveRefHead(empty repo): %v", err)
		}
		if gotLive.ResourceID != "git-app" || gotLive.Ref != "refs/heads/develop" || gotLive.Commit != sha3 {
			t.Fatalf("gotLive = %+v; want resource=git-app ref=refs/heads/develop commit=%s", gotLive, sha3)
		}
		if len(live.calls) != 1 || live.calls[0].repository != "shop/app" || live.calls[0].resourceID != "git-app" {
			t.Fatalf("live calls = %+v; want repo=shop/app resource_id=git-app", live.calls)
		}

		liveUnborn := &fakeLiveRefHeadQuery{found: false}
		unbornResolver, err := readers.NewAdmissionRefHeadResolverWithLive(backend, refReader, liveUnborn)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive(unborn): %v", err)
		}
		_, err = unbornResolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("live unborn error = %v; want NotFound", err)
		}
		if !strings.Contains(err.Error(), "shop/app") {
			t.Fatalf("live unborn error %q should name resolved repository shop/app", err.Error())
		}
	})

	t.Run("multiple git bindings select unique repository matching project_id", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope() // ProjectID == "project-a"
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "git-admin", "git-admin", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			nil,
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-extra", "git-extra", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "extra/lib"},
		)
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-default", "git-project-a", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": string(scopeA.ProjectID) + ".git"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-extra", "git-extra", "refs/heads/main", "", sha1, false, "corr-1")
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-default", "git-project-a", "refs/heads/main", "", sha2, false, "corr-2")

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if err != nil {
			t.Fatalf("ResolveRefHead(multi-repo with project default): %v", err)
		}
		if got.ResourceID != "git-project-a" || got.Ref != "refs/heads/main" || got.Commit != sha2 {
			t.Fatalf("got = %+v; want resource=git-project-a ref=refs/heads/main commit=%s", got, sha2)
		}
	})

	t.Run("multiple git bindings without unique project_id match fail closed with InvalidInput", func(t *testing.T) {
		for name, repos := range map[string][]struct {
			id   resource.ResourceID
			repo string
		}{
			"no repo matches project_id": {
				{id: "git-alpha", repo: "team/alpha"},
				{id: "git-beta", repo: "team/beta"},
			},
			"two distinct resource_ids both match project_id": {
				{id: "git-proj-1", repo: string(testScope().ProjectID)},
				{id: "git-proj-2", repo: string(testScope().ProjectID) + ".git"},
			},
		} {
			t.Run(name, func(t *testing.T) {
				backend := newStore()
				scopeA := testScope()
				refReader, err := readers.NewRefHeadReader(backend)
				if err != nil {
					t.Fatalf("NewRefHeadReader: %v", err)
				}
				for i, r := range repos {
					seedGitBindingWithMetadata(t, backend, scopeA, "bind-"+string(r.id), r.id, "git",
						[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
						map[string]string{"kind": "git", "repository": r.repo},
					)
					commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-"+string(rune('a'+i)), string(r.id), "refs/heads/main", "", sha1, false, "corr")
				}

				resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
				if err != nil {
					t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
				}
				_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
					Scope: scopeA,
				})
				if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
					t.Fatalf("%s error = %v; want InvalidInput", name, err)
				}
				if !strings.Contains(err.Error(), "multiple git repositories") {
					t.Fatalf("error %q should explain project has multiple git repositories", err.Error())
				}
			})
		}
	})

	t.Run("admin repository is never selected implicitly even when project_id is admin", func(t *testing.T) {
		backend := newStore()
		adminProjectScope := tenancy.Scope{TenantID: testScope().TenantID, ProjectID: id.ProjectID("admin")}
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, adminProjectScope, "git-admin", "git-admin", "git",
			[]string{string(resource.OperationGitRead), string(resource.OperationGitRefUpdate)},
			[]string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "admin"},
		)
		commitVerifiedGitRefUpdated(t, backend, adminProjectScope, "evt-admin", "git-admin", "refs/heads/main", "", sha1, false, "corr-admin")

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: adminProjectScope,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("admin project with only git-admin error = %v; want NotFound", err)
		}
	})

	t.Run("strict cross-project and cross-tenant isolation for empty repository lookup", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		scopeOtherProject := tenancy.Scope{TenantID: scopeA.TenantID, ProjectID: id.ProjectID("project-other")}
		scopeOtherTenant := otherScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-a", "git-a", "git",
			[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "project-a"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-a", "git-a", "refs/heads/main", "", sha1, false, "corr-a")

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		for name, foreign := range map[string]tenancy.Scope{
			"other project same tenant": scopeOtherProject,
			"other tenant":              scopeOtherTenant,
		} {
			_, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
				Scope: foreign,
			})
			if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
				t.Fatalf("%s empty-repo ResolveRefHead error = %v; want NotFound", name, err)
			}
		}
	})

	t.Run("paginates all binding pages before choosing default or failing as ambiguous", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		foreignScope := tenancy.Scope{TenantID: scopeA.TenantID, ProjectID: id.ProjectID("project-other")}
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}

		// Case 1: Page 1 has git-admin + foreign-scope row + extra repo; Page 2 has the project-a default repo.
		scannerDefault := &paginatedBindingScanner{
			inner: backend,
			pages: []store.QueryPage{
				{
					Rows: []store.Row{
						makeGitBindingRow(t, scopeA, "bind-admin", "git-admin", "", ""),
						makeGitBindingRow(t, foreignScope, "bind-foreign", "git-foreign", "project-other", "main"),
						makeGitBindingRow(t, scopeA, "bind-extra", "git-extra", "extra/lib", "main"),
					},
					HasMore: true,
					Next:    "cursor-2",
				},
				{
					Rows: []store.Row{
						makeGitBindingRow(t, scopeA, "bind-default", "git-project-a", string(scopeA.ProjectID), "main"),
					},
					HasMore: false,
				},
			},
		}
		live := &fakeLiveRefHeadQuery{commit: sha2, found: true}
		resolver, err := readers.NewAdmissionRefHeadResolverWithLive(scannerDefault, refReader, live)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive: %v", err)
		}
		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if err != nil {
			t.Fatalf("paginated default ResolveRefHead: %v", err)
		}
		if got.ResourceID != "git-project-a" || got.Commit != sha2 || scannerDefault.calls != 2 {
			t.Fatalf("got = %+v, calls = %d; want resource=git-project-a commit=%s calls=2", got, scannerDefault.calls, sha2)
		}

		// Case 2: Page 1 has repo-a; Page 2 has repo-b (neither matches project-a) -> must scan page 2 and fail with InvalidInput.
		scannerAmbiguous := &paginatedBindingScanner{
			inner: backend,
			pages: []store.QueryPage{
				{
					Rows: []store.Row{
						makeGitBindingRow(t, scopeA, "bind-1", "git-one", "team/one", "main"),
					},
					HasMore: true,
					Next:    "cursor-2",
				},
				{
					Rows: []store.Row{
						makeGitBindingRow(t, scopeA, "bind-2", "git-two", "team/two", "main"),
					},
					HasMore: false,
				},
			},
		}
		resolverAmbiguous, err := readers.NewAdmissionRefHeadResolverWithLive(scannerAmbiguous, refReader, live)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolverWithLive(ambiguous): %v", err)
		}
		_, err = resolverAmbiguous.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{
			Scope: scopeA,
		})
		if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
			t.Fatalf("paginated ambiguous error = %v; want InvalidInput", err)
		}
		if scannerAmbiguous.calls != 2 {
			t.Fatalf("scannerAmbiguous.calls = %d; want 2 (must scan all pages)", scannerAmbiguous.calls)
		}
	})

	t.Run("excludes case, leading-slash, and .git admin variants while keeping admin-tools", func(t *testing.T) {
		backend := newStore()
		scopeA := testScope()
		refReader, err := readers.NewRefHeadReader(backend)
		if err != nil {
			t.Fatalf("NewRefHeadReader: %v", err)
		}
		for i, adminRepo := range []string{"Admin", "ADMIN.GIT", "admin.git/policy", "/admin", "/admin/sub"} {
			resID := resource.ResourceID(fmt.Sprintf("res-admin-%d", i))
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-"+string(resID), resID, "git",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": adminRepo},
			)
			commitVerifiedGitRefUpdated(t, backend, scopeA, fmt.Sprintf("evt-adm-%d", i), string(resID), "refs/heads/main", "", sha1, false, "corr-adm")
		}

		resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
		if err != nil {
			t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
		}
		_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{Scope: scopeA})
		if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
			t.Fatalf("admin variant bindings error = %v; want NotFound", err)
		}

		// A legitimate repository whose name starts with "admin-" is NOT excluded.
		seedGitBindingWithMetadata(t, backend, scopeA, "bind-admin-tools", "git-admin-tools", "git",
			[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
			map[string]string{"kind": "git", "repository": "admin-tools"},
		)
		commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-tools", "git-admin-tools", "refs/heads/main", "", sha2, false, "corr-tools")

		got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{Scope: scopeA})
		if err != nil {
			t.Fatalf("ResolveRefHead with admin-tools: %v", err)
		}
		if got.ResourceID != "git-admin-tools" || got.Commit != sha2 {
			t.Fatalf("got = %+v; want resource=git-admin-tools commit=%s", got, sha2)
		}
	})

	t.Run("duplicate resource_id bindings exclude admin aliases, preserve default_branch, and fail closed on conflict", func(t *testing.T) {
		t.Run("secondary admin binding excludes the resource completely", func(t *testing.T) {
			backend := newStore()
			scopeA := testScope()
			refReader, err := readers.NewRefHeadReader(backend)
			if err != nil {
				t.Fatalf("NewRefHeadReader: %v", err)
			}
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-1-empty", "res-shared-admin", "git",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git"},
			)
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-2-admin", "res-shared-admin", "git-2",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": "admin"},
			)
			commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-1", "res-shared-admin", "refs/heads/main", "", sha1, false, "corr-1")

			resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
			if err != nil {
				t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
			}
			_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{Scope: scopeA})
			if class, ok := fault.ClassOf(err); !ok || class != fault.NotFound {
				t.Fatalf("resource with secondary admin binding error = %v; want NotFound", err)
			}
		})

		t.Run("secondary binding with default_branch for same resource_id is preserved", func(t *testing.T) {
			backend := newStore()
			scopeA := testScope()
			refReader, err := readers.NewRefHeadReader(backend)
			if err != nil {
				t.Fatalf("NewRefHeadReader: %v", err)
			}
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-1-base", "git-app", "git",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": "shop/app"},
			)
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-2-branch", "git-app", "git-2",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": "shop/app", "default_branch": "develop"},
			)
			commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-dev", "git-app", "refs/heads/develop", "", sha3, false, "corr-dev")

			resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
			if err != nil {
				t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
			}
			got, err := resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{Scope: scopeA})
			if err != nil {
				t.Fatalf("ResolveRefHead with secondary default_branch binding: %v", err)
			}
			if got.ResourceID != "git-app" || got.Ref != "refs/heads/develop" || got.Commit != sha3 {
				t.Fatalf("got = %+v; want resource=git-app ref=refs/heads/develop commit=%s", got, sha3)
			}
		})

		t.Run("conflicting repository names on same resource_id fail closed with InvalidInput", func(t *testing.T) {
			backend := newStore()
			scopeA := testScope()
			refReader, err := readers.NewRefHeadReader(backend)
			if err != nil {
				t.Fatalf("NewRefHeadReader: %v", err)
			}
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-1-alpha", "git-conflict", "git",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": "team/alpha"},
			)
			seedGitBindingWithMetadata(t, backend, scopeA, "bind-2-beta", "git-conflict", "git-2",
				[]string{string(resource.OperationGitRefUpdate)}, []string{"git.ref.updated"},
				map[string]string{"kind": "git", "repository": "team/beta"},
			)
			commitVerifiedGitRefUpdated(t, backend, scopeA, "evt-conflict", "git-conflict", "refs/heads/main", "", sha1, false, "corr-c")

			resolver, err := readers.NewAdmissionRefHeadResolver(backend, refReader)
			if err != nil {
				t.Fatalf("NewAdmissionRefHeadResolver: %v", err)
			}
			_, err = resolver.ResolveRefHead(context.Background(), pipeline.RefHeadResolveRequest{Scope: scopeA})
			if class, ok := fault.ClassOf(err); !ok || class != fault.InvalidInput {
				t.Fatalf("conflicting resource_id metadata error = %v; want InvalidInput", err)
			}
		})
	})
}
