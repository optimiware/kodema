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
