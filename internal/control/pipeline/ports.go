package pipeline

import (
	"context"

	"github.com/optimiware/kodema/internal/control/authorize"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/engine/definition"
)

// Definition reads and writes commit through the operation registry
// (pipeline.apply, pipeline.read, pipeline.update, pipeline.delete) and the
// immutable admission/start commit is pinned by task.StartUnit, which carries
// the admitted Snapshot. Registry resolution, Git script resolution and YAML
// decoding sit behind consumer-owned adapter seams; a pipeline repository split
// here would separate the snapshot from the execution it admits.

// ScriptResolver authorizes and resolves Git-backed `scripts:` mounts at
// admission time. Implementations verify that actor holds read (`R`) permission
// on every declared repository in scope's tenant, resolve each ref to an exact
// lowercase 40-hex commit SHA (and resolved relative path when discovered), and
// reject missing, unauthorized, oversized, or colliding script sets before any
// execution starts.
type ScriptResolver interface {
	ResolveScripts(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, mounts []definition.ScriptMount) ([]definition.ScriptMount, error)
}

// GitTemplateRequest identifies one compile-time template YAML file to read
// from a tenant-scoped Git repository.
type GitTemplateRequest struct {
	Repository string
	Path       string
	Ref        string
}

// GitTemplateResult carries the raw template YAML bytes and the exact lowercase
// 40-hex commit SHA resolved by the Git companion.
type GitTemplateResult struct {
	Content     []byte
	ResolvedSHA string
}

// GitTemplateFetcher authorizes and reads one compile-time `uses: git://...`
// template file from a tenant-scoped bare Git repository without creating a
// working-tree checkout. Implementations verify read (`R`) permission for actor
// against the tenant's committed `admin/conf/git.conf`, refuse `admin`,
// symlinks, gitlinks, non-blob objects, and files exceeding MaxGitTemplateBytes,
// and return the exact lowercase 40-hex resolved commit SHA.
type GitTemplateFetcher interface {
	FetchGitTemplate(ctx context.Context, scope tenancy.Scope, actor authorize.Principal, request GitTemplateRequest) (GitTemplateResult, error)
}
