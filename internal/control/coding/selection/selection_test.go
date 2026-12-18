package selection_test

import (
	"testing"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/control/coding/selection"
	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/id"
)

func TestBuildPrecedence(t *testing.T) {
	project := tenancy.Project{CodingDefaultsVersion: 4, CodingDefaults: &tenancy.CodingDefaults{
		DefaultCodingPipelineID: "service", DefaultAgentServiceID: "agent-a", DefaultRepositoryResourceID: "git-cart",
		DefaultTargetRef: "refs/heads/main",
	}}
	inputs := map[id.InputKey]string{"suite": ""}
	one, err := selection.Select(project, selection.Request{PipelineID: "container", Inputs: inputs,
		RepositoryResourceID: "git-web", TargetRef: "refs/heads/dev", CompletesThread: new(false)})
	if err != nil {
		t.Fatal(err)
	}
	inputs["suite"] = "modified"
	if suite, present := one.Inputs["suite"]; !present || suite != "" || one.PipelineID != "container" ||
		one.AgentServiceID != "" || one.RepositoryResourceID != "git-web" || one.TargetRef != "refs/heads/dev" || one.DefaultsVersion != 0 {
		t.Fatalf("one-shot override: %+v", one)
	}
	next, err := selection.Select(project, selection.Request{})
	if err != nil || next.PipelineID != "service" || next.AgentServiceID != "agent-a" || next.Inputs != nil ||
		next.DefaultsVersion != 4 || next.RepositoryResourceID != "git-cart" || next.TargetRef != "refs/heads/main" {
		t.Fatalf("fresh Build: %+v, %v", next, err)
	}
	for _, bad := range []selection.Request{
		{AgentServiceID: "agent-b"}, {CompletesThread: new(true)}, {TargetRef: "main"},
		{TargetRef: "refs/heads/internal/keep"}, {TargetRef: "refs/heads/work/t1"},
		{RepositoryResourceID: "shop/cart"}, {RepositoryResourceID: "git-admin"},
	} {
		if _, err := selection.Select(project, bad); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}

func TestRepositoryNeverGuesses(t *testing.T) {
	scope := tenancy.Scope{TenantID: "north", ProjectID: "shop"}
	b := func(s tenancy.Scope, key, path, branch string) selection.Binding {
		return selection.Binding{Binding: resource.Binding{
			Scope: s, ResourceID: resource.ResourceID(key), Metadata: map[string]string{"repository": path, "default_branch": branch},
			Operations: []resource.Operation{resource.OperationGitRead, resource.OperationGitRefUpdate}, ReportableEvents: []string{"git.ref.updated"},
		}}
	}
	candidates := []selection.Binding{
		b(tenancy.Scope{TenantID: "south", ProjectID: "shop"}, "git-foreign", "shop", "main"),
		b(tenancy.Scope{TenantID: "north", ProjectID: "other"}, "git-other", "other", "main"),
		b(scope, "git-admin", "not-admin", "main"), b(scope, "id", "admin", "main"),
		b(scope, "id2", "admin/restricted", "main"), b(scope, "id3", "shop/.git/repo", "main"),
		b(scope, "git-web", "shop/web", "release/next"),
	}
	got, target, err := selection.Repository(scope, selection.Choice{}, candidates)
	if err != nil || got.ResourceID != "git-web" || target != "refs/heads/release/next" {
		t.Fatalf("binding: %+v, %q, %v", got, target, err)
	}
	_, _, err = selection.Repository(scope, selection.Choice{}, append(candidates, b(scope, "git-shop", "shop", "main")))
	if e, ok := err.(*api.Error); !ok || e.Details.Reason != "ambiguous_repository" {
		t.Fatalf("preferred project-name match over ambiguity: %v", err)
	}
	for _, branch := range []string{"", "HEAD", "work/topic", "refs/heads/main", "unsafe.lock"} {
		if _, _, err := selection.Repository(scope, selection.Choice{}, []selection.Binding{b(scope, "git-shop", "shop", branch)}); err == nil {
			t.Errorf("accepted fallback branch %q", branch)
		}
	}
}
