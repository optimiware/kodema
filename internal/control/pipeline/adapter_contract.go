// Package pipeline declares the registry-resolution seam.
//
// Admission resolves every image to an immutable sha256 digest before it
// reaches the snapshot. A mutable tag is never a pinned reference, and a short
// or non-sha256 digest is refused. Resolution is a pre-admission effect and is
// never held inside a domain transaction.
//
// No registry client, credential store or network call exists here.
package pipeline

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/optimiware/kodema/internal/control/resource"
	"github.com/optimiware/kodema/internal/control/tenancy"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// ImageReference is one parsed immutable image reference. Reference is the
// repository (and optional tag) portion; Digest is the exact pinned digest.
type ImageReference struct {
	Reference string
	Digest    string
}

// ParseImageReference parses one reference that must carry an immutable sha256
// digest. Mutable tags, bare repositories and short/non-sha256 digests are
// refused.
func ParseImageReference(value string) (ImageReference, error) {
	parts := strings.Split(value, "@")
	if len(parts) != 2 {
		return ImageReference{}, fault.New(fault.InvalidInput, "image reference must carry an immutable sha256 digest")
	}
	repository := parts[0]
	digest := parts[1]
	if repository == "" || strings.ContainsAny(repository, " \t\r\n") {
		return ImageReference{}, fault.New(fault.InvalidInput, "image reference repository is invalid")
	}
	if !validImageDigest(digest) {
		return ImageReference{}, fault.New(fault.InvalidInput, "image reference digest must be a full sha256 digest")
	}
	return ImageReference{Reference: repository, Digest: digest}, nil
}

// Validate checks that the reference and digest are still usable.
func (reference ImageReference) Validate() error {
	if reference.Reference == "" {
		return fault.New(fault.InvalidInput, "image reference repository is empty")
	}
	if !validImageDigest(reference.Digest) {
		return fault.New(fault.InvalidInput, "image digest must be a full sha256 digest")
	}
	return nil
}

// ResolveRequest asks the registry adapter for the immutable digest of one
// reference. It is a pre-admission read and carries no lifecycle authority.
type ResolveRequest struct {
	Reference string
}

// Validate checks that a reference is present.
func (request ResolveRequest) Validate() error {
	if request.Reference == "" {
		return fault.New(fault.InvalidInput, "resolve request reference is empty")
	}
	return nil
}

// ResolvedImage is one registry answer. Only a full sha256 digest is a valid
// immutable result.
type ResolvedImage struct {
	Reference string
	Digest    string
}

// Validate checks the resolved repository and digest.
func (resolved ResolvedImage) Validate() error {
	if resolved.Reference == "" {
		return fault.New(fault.InvalidInput, "resolved image reference is empty")
	}
	if !validImageDigest(resolved.Digest) {
		return fault.New(fault.InvalidInput, "resolved image digest must be a full sha256 digest")
	}
	return nil
}

// ErrImageReference marks a resolver refusal of the reference text itself: the
// text cannot name an image, so no retry can succeed. A resolver reports it as
// the cause of an invalid_input fault whose message says what is wrong with the
// reference. Admission treats every other resolver failure as an unavailable
// registry.
var ErrImageReference = errors.New("image reference is invalid")

// Resolver resolves a reference to an immutable sha256 digest before admission.
type Resolver interface {
	Resolve(context.Context, ResolveRequest) (ResolvedImage, error)
}

// RefHeadResolveRequest asks the ref-head adapter for the current pinned commit
// SHA of a Git ref on a project-registered repository at admission time.
// Repository names a registered resource_id or repository name within Scope;
// when empty, implementations resolve the project's default non-admin Git
// repository binding within Scope (the sole non-admin Git binding, or the
// unique binding matching Scope.ProjectID when multiple exist), failing closed
// if none exist or selection is ambiguous.
type RefHeadResolveRequest struct {
	Scope      tenancy.Scope
	Repository string
	Ref        string
}

// RefHeadResolveResult is the pinned commit SHA resolved for one repository
// ref at admission time. Commit is always a non-zero 40- or 64-char lowercase
// hex Git OID.
type RefHeadResolveResult struct {
	ResourceID resource.ResourceID
	Ref        string
	Commit     string
}

// RefHeadResolver resolves a project-scoped Git repository ref HEAD to its
// exact commit SHA at admission time (for `expected_base: auto`). When
// RefHeadResolveRequest.Repository is empty, implementations resolve the
// project's default non-admin Git repository binding within Scope (failing
// closed with NotFound when none exist or InvalidInput when multiple bindings
// are ambiguous). Implementations must enforce strict tenant + project scoping
// and never return mutable refs or all-zero null OIDs.
type RefHeadResolver interface {
	ResolveRefHead(context.Context, RefHeadResolveRequest) (RefHeadResolveResult, error)
}

// NormalizeGitRef validates a Git ref or branch name and normalizes bare branch
// names (such as "main" or "release/v1") to "refs/heads/<branch>".
func NormalizeGitRef(raw string) (string, error) {
	if raw == "" {
		return "", fault.New(fault.InvalidInput, "git ref is empty")
	}
	if len(raw) > id.MaxIDLength*4 {
		return "", fault.New(fault.InvalidInput, "git ref is too long")
	}
	ref := raw
	if !strings.HasPrefix(ref, "refs/") {
		if strings.HasPrefix(ref, "/") {
			return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q is invalid", raw))
		}
		ref = "refs/heads/" + ref
	}
	if len(ref) > id.MaxIDLength*4 || strings.HasSuffix(ref, "/") || strings.HasSuffix(ref, ".") {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q is invalid", raw))
	}
	if strings.Contains(ref, "..") || strings.Contains(ref, "@{") || strings.Count(ref, "/") < 2 {
		return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q is invalid", raw))
	}
	for index := 0; index < len(ref); index++ {
		ch := ref[index]
		switch ch {
		case '*', '?', '[', ']', '\\', '^', '~', ':', ' ', '\t', '\r', '\n', 0x7f:
			return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q contains invalid characters", raw))
		default:
			if ch < 0x20 {
				return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q contains control characters", raw))
			}
		}
	}
	for segment := range strings.SplitSeq(ref, "/") {
		if segment == "" || segment == "." || strings.HasPrefix(segment, ".") || strings.HasSuffix(segment, ".lock") {
			return "", fault.New(fault.InvalidInput, fmt.Sprintf("git ref %q has an invalid path segment", raw))
		}
	}
	return ref, nil
}

// IsValidGitCommitSHA reports whether value is a non-zero lowercase 40-char
// (SHA-1) or 64-char (SHA-256) Git commit object ID.
func IsValidGitCommitSHA(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	allZero := true
	for index := 0; index < len(value); index++ {
		ch := value[index]
		if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return false
		}
		if ch != '0' {
			allZero = false
		}
	}
	return !allZero
}

func validImageDigest(value string) bool {
	const prefix = "sha256:"
	if !strings.HasPrefix(value, prefix) {
		return false
	}
	hexValue := strings.TrimPrefix(value, prefix)
	if len(hexValue) != 64 {
		return false
	}
	_, err := hex.DecodeString(hexValue)
	return err == nil
}
