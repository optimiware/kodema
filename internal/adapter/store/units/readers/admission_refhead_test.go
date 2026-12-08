package readers_test

import (
	"context"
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
