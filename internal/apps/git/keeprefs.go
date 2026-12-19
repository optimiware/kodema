package git

// Retained-commit keep refs.
//
// A rewinding `RW+` update moves a branch back and leaves the discarded
// commits unreachable; a later `git gc` would then prune them even though an
// execution's retained evidence still names them. This file keeps one direct
// ref per retained commit under refs/kodema/keep/<sha>, so the commit and its
// ancestry stay reachable until no retained execution names it.
//
// The mechanism is deliberately policy-free: the caller supplies the
// authoritative retained set (the Shell's retention store in production).
// It never invents a window, never treats an unavailable source as "nothing is
// retained", and only releases a keep ref when the supplied set omits its
// commit. Missing or malformed commit names are skipped, never blamed on the
// repository.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/internal/fault"
	"github.com/optimiware/kodema/internal/id"
)

// KeepRefNamespace is the whole managed namespace. Smart-HTTP advertisement
// hides this namespace so clients never see retention bookkeeping.
const KeepRefNamespace = "refs/kodema"

// KeepRefPrefix is the managed namespace for retained-commit refs. A ref here
// points directly at the commit named by its suffix.
const KeepRefPrefix = KeepRefNamespace + "/keep/"

// MaxKeepRefs bounds one sweep so a corrupt retention source cannot force an
// unbounded number of native commands.
const MaxKeepRefs = api.MaxGitKeepRefs

// KeepRefsResult is the evidence of one keep-ref sweep.
type KeepRefsResult struct {
	Repository string
	Kept       []string
	Released   []string
	Missing    []string
	Invalid    []string
}

// KeepRefStore manages retained-commit refs for one storage boundary. It runs
// native Git commands and holds no retention policy.
type KeepRefStore struct {
	storage  Storage
	executor CommandExecutor
}

// NewKeepRefStore validates the native boundaries.
func NewKeepRefStore(storage Storage, executor CommandExecutor) (*KeepRefStore, error) {
	if storage == nil {
		return nil, fmt.Errorf("keep refs require a storage boundary")
	}
	if executor == nil {
		return nil, fmt.Errorf("keep refs require a command executor")
	}
	return &KeepRefStore{storage: storage, executor: executor}, nil
}

// KeepRefs reconciles the keep refs of one tenant-scoped repository with the
// authoritative retained commit set. It creates or refreshes a ref for every
// retained commit that still exists as a commit and releases every other
// managed ref. Running it with the same set is idempotent: an already-correct
// ref is not written again.
func (store *KeepRefStore) KeepRefs(ctx context.Context, tenant id.TenantID, repository string, retained []string) (KeepRefsResult, error) {
	return store.reconcile(ctx, tenant, repository, retained, false, true)
}

// KeepScoped reconciles only a complete per-repository scan. Unlike the
// legacy tenant-wide set, a missing object here is not an expected miss in
// another repository. Never discard old protection on an incomplete read.
func (store *KeepRefStore) KeepScoped(ctx context.Context, tenant id.TenantID, repository string, retained []string) error {
	return store.KeepEvidence(ctx, tenant, repository, retained, nil)
}

// KeepEvidence protects confirmed pins first. A verification alone is merely
// an attempt: an object missing from storage after quarantine is expected.
// Uncertain reads still veto deletion of any existing keep.
func (store *KeepRefStore) KeepEvidence(ctx context.Context, tenant id.TenantID, repository string, required, attempts []string) error {
	return store.keepEvidence(ctx, tenant, repository, required, attempts, true)
}

// ProtectEvidence is deliberately non-destructive, including for an empty
// or partially mapped legacy set.
func (store *KeepRefStore) ProtectEvidence(ctx context.Context, tenant id.TenantID, repository string, required, attempts []string) error {
	return store.keepEvidence(ctx, tenant, repository, required, attempts, false)
}

func (store *KeepRefStore) keepEvidence(ctx context.Context, tenant id.TenantID, repository string, required, attempts []string, prune bool) error {
	if required == nil || len(required)+len(attempts) > MaxKeepRefs {
		return fmt.Errorf("incomplete retained set")
	}
	for _, oid := range required {
		if !validCommitID(oid) {
			return fmt.Errorf("invalid retained commit")
		}
	}
	_, err := store.reconcile(ctx, tenant, repository, required, true, prune, attempts...)
	return err
}

func (store *KeepRefStore) reconcile(ctx context.Context, tenant id.TenantID, repository string, retained []string, scoped, prune bool, attempts ...string) (KeepRefsResult, error) {
	if ctx == nil {
		return KeepRefsResult{}, fmt.Errorf("keep ref sweep requires a context")
	}
	if err := ctx.Err(); err != nil {
		return KeepRefsResult{}, err
	}
	if _, err := id.ParseTenantID(string(tenant)); err != nil {
		return KeepRefsResult{}, fmt.Errorf("%w: tenant %q", ErrInvalidRepository, tenant)
	}
	path, err := store.storage.RepositoryPath(tenant, repository)
	if err != nil {
		return KeepRefsResult{}, err
	}
	result := KeepRefsResult{Repository: repository}

	candidates, invalid, err := retainedCommits(retained)
	if err != nil {
		return KeepRefsResult{}, err
	}
	result.Invalid = invalid
	wanted := make(map[string]bool, len(candidates))
	var incomplete error
	for _, commit := range candidates {
		if scoped {
			// A tag which peels to a commit is not itself a commit. Require
			// both exact object identity and type, including the hash width.
			r, err := store.executor.Run(ctx, Command{Name: "git", Args: []string{
				"--no-replace-objects", "--git-dir", path, "rev-parse", "--verify", commit + "^{commit}",
			}})
			if err != nil || r.ExitCode != 0 || strings.TrimSuffix(string(r.Stdout), "\n") != commit {
				incomplete = fault.New(fault.DependencyUnavailable, "retained Git commit unavailable")
				continue
			}
			wanted[commit] = true
			continue
		}
		exists, err := store.commitExists(ctx, path, commit)
		if err != nil {
			return KeepRefsResult{}, err
		}
		if !exists {
			result.Missing = append(result.Missing, commit)
			continue
		}
		wanted[commit] = true
	}

	existing, err := store.existingKeepRefs(ctx, path, scoped)
	if err != nil {
		return KeepRefsResult{}, err
	}

	// Create and refresh every wanted ref before releasing anything. A failed
	// create therefore leaves the previous keep set in place instead of
	// stripping protection from a commit that is still retained.
	kept := make([]string, 0, len(wanted))
	for commit := range wanted {
		kept = append(kept, commit)
	}
	sort.Strings(kept)
	for _, commit := range kept {
		ref := KeepRefPrefix + commit
		if current, ok := existing[ref]; ok && current == commit {
			result.Kept = append(result.Kept, commit)
			continue
		}
		if err := store.updateRef(ctx, path, scoped, ref, commit); err != nil {
			incomplete = err
			continue
		}
		result.Kept = append(result.Kept, commit)
	}
	var probes []string
	for _, oid := range attempts {
		if wanted[oid] {
			continue
		}
		if !validCommitID(oid) {
			return result, fmt.Errorf("invalid verification candidate")
		}
		ref := KeepRefPrefix + oid
		// Preserve existing protection even on an absent or corrupt attempt.
		wanted[oid] = true
		if existing[ref] != oid {
			probes = append(probes, oid)
		}
	}
	if len(probes) > 0 {
		if err := store.protectAttempts(ctx, path, probes); err != nil {
			return result, err
		}
	}
	if incomplete != nil || !prune {
		return result, incomplete
	}
	for ref, commit := range existing {
		suffix := strings.TrimPrefix(ref, KeepRefPrefix)
		if wanted[suffix] {
			continue
		}
		// Release with a compare-and-swap on the observed object. A concurrent
		// writer that moved the ref is not silently overwritten; the next
		// sweep re-observes it.
		if err := store.updateRef(ctx, path, scoped, "-d", ref, commit); err != nil {
			return KeepRefsResult{}, err
		}
		result.Released = append(result.Released, suffix)
	}
	sort.Strings(result.Released)
	sort.Strings(result.Missing)
	sort.Strings(result.Invalid)
	return result, nil
}

// A pathless pass may probe thousands of objects per repository. Batch the
// validated, unique OIDs so even the last repository gets a turn within the
// companion deadline. Only exact commit matches can become keep refs.
func (store *KeepRefStore) protectAttempts(ctx context.Context, path string, probes []string) error {
	result, err := store.executor.Run(ctx, Command{Name: "git", Args: []string{
		"--no-replace-objects", "--git-dir", path, "cat-file", "--batch-check=%(objectname) %(objecttype)", "--buffer",
	}, Stdin: strings.Join(probes, "\n") + "\n"})
	if err != nil {
		return err
	}
	output := string(result.Stdout)
	var updates strings.Builder
	var incomplete error
	if result.ExitCode != 0 || len(result.Stderr) != 0 {
		incomplete = errors.New("verification object lookup failed")
	}
	for _, oid := range probes {
		line, rest, ok := strings.Cut(output, "\n")
		if !ok {
			return errors.New("incomplete verification object lookup")
		}
		output = rest
		switch line {
		case oid + " missing":
			continue // unaccepted proposal or object in another repository
		case oid + " commit":
			fmt.Fprintf(&updates, "update %s%s %s\n", KeepRefPrefix, oid, oid)
		default:
			incomplete = errors.New("unexpected verification object")
		}
	}
	if output != "" {
		return errors.New("unexpected verification object lookup output")
	}
	if updates.Len() != 0 {
		result, err = store.executor.Run(ctx, Command{Name: "git", Args: []string{
			"--git-dir", path, "-c", "core.fsync=reference", "update-ref", "--no-deref", "--stdin",
		}, Stdin: updates.String()})
		if err != nil {
			return err
		}
		if result.ExitCode != 0 {
			return errors.New("verification keep update failed")
		}
	}
	return incomplete
}

// commitExists reports whether the commit name resolves to a commit object.
// Exit 1 is a missing object; any other non-zero exit or executor failure is an
// uncertainty that aborts the sweep before a ref is released.
func (store *KeepRefStore) commitExists(ctx context.Context, path, commit string) (bool, error) {
	result, err := store.executor.Run(ctx, Command{
		Name: "git",
		Args: []string{"-C", path, "rev-parse", "--verify", "--quiet", commit + "^{commit}"},
	})
	if err != nil {
		return false, err
	}
	switch result.ExitCode {
	case 0:
		return true, nil
	case 1:
		// Git uses exit 1 for "not a valid object name". The commit is simply
		// absent here (another repository may still have it), so it is skipped.
		return false, nil
	default:
		return false, fmt.Errorf("rev-parse keep commit %s exited %d: %s", commit, result.ExitCode, strings.TrimSpace(string(result.Stderr)))
	}
}

// existingKeepRefs reads the managed refs. The format keeps the ref and its
// object separate so a concurrent move is detected by the delete CAS.
func (store *KeepRefStore) existingKeepRefs(ctx context.Context, path string, scoped bool) (map[string]string, error) {
	args := []string{"-C", path, "for-each-ref", "--format=%(refname) %(objectname)", KeepRefPrefix}
	if scoped {
		args = []string{"--git-dir", path, "for-each-ref", "--format=%(refname) %(objectname) %(symref)", KeepRefPrefix}
	}
	execution, err := store.executor.Run(ctx, Command{
		Name: "git",
		Args: args,
	})
	if err != nil {
		return nil, err
	}
	if execution.ExitCode != 0 || len(execution.Stderr) != 0 {
		return nil, fmt.Errorf("for-each-ref keep refs exited %d", execution.ExitCode)
	}
	refs := make(map[string]string)
	for _, line := range strings.Split(string(execution.Stdout), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 || !validCommitID(fields[1]) {
			return nil, fmt.Errorf("keep-ref line %q is malformed", line)
		}
		if !strings.HasPrefix(fields[0], KeepRefPrefix) || !validCommitID(strings.TrimPrefix(fields[0], KeepRefPrefix)) {
			return nil, fmt.Errorf("keep-ref %q is outside the managed namespace", fields[0])
		}
		refs[fields[0]] = fields[1]
	}
	return refs, nil
}

func (store *KeepRefStore) updateRef(ctx context.Context, path string, scoped bool, args ...string) error {
	prefix := []string{"-C", path, "update-ref"}
	if scoped {
		prefix = []string{"--git-dir", path, "-c", "core.fsync=reference", "update-ref", "--no-deref"}
	}
	result, err := store.executor.Run(ctx, Command{
		Name: "git",
		Args: append(prefix, args...),
	})
	if err != nil {
		if scoped && args[0] == "-d" {
			return errors.Join(ErrUncertain, err)
		}
		return err
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("git update-ref exited %d", result.ExitCode)
	}
	return nil
}

// retainedCommits normalizes, validates and deduplicates one authoritative
// retained set. Invalid or empty names are reported separately and never
// become refs. Exceeding the bound is an error: dropping names from an
// over-large set would release refs the caller still asked to keep.
func retainedCommits(retained []string) (valid, invalid []string, err error) {
	seen := make(map[string]bool, len(retained))
	for _, value := range retained {
		commit := strings.ToLower(strings.TrimSpace(value))
		if !validCommitID(commit) {
			if strings.TrimSpace(value) != "" {
				invalid = append(invalid, value)
			}
			continue
		}
		if seen[commit] {
			continue
		}
		seen[commit] = true
		valid = append(valid, commit)
	}
	if len(valid) > MaxKeepRefs {
		return nil, nil, fmt.Errorf("retained commit set has %d commits; at most %d are allowed", len(valid), MaxKeepRefs)
	}
	sort.Strings(valid)
	sort.Strings(invalid)
	return valid, invalid, nil
}

// validCommitID accepts exactly the full object names Git can write: a
// lowercase hexadecimal SHA-1 or SHA-256. Abbreviated names are refused
// because a keep ref must name one immutable object.
func validCommitID(value string) bool {
	if len(value) != 40 && len(value) != 64 {
		return false
	}
	for _, character := range value {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return strings.Trim(value, "0") != ""
}

// observe creates direct keep refs synchronously, independently of periodic
// discovery. Git must accept each object as an actual commit of this repo's
// storage format, not a tag it can peel, an abbreviation or a replacement.
func (store *KeepRefStore) observe(ctx context.Context, tenant id.TenantID, q api.GitObservationRequest) (api.GitObservationResult, error) {
	var zero api.GitObservationResult
	if q.FenceReceives && q.RecoveryRef != "" {
		// Probe both names under the same repository-wide decision guard.
		// Reuse the direct-ref, namespace and prepare/abort creation checks.
		probe := q
		probe.Ref, probe.RecoveryRef = q.RecoveryRef, ""
		fresh, err := store.observe(ctx, tenant, probe)
		if err != nil {
			return zero, err
		}
		if fresh.Found {
			return zero, fault.New(fault.VersionConflict, "recovery work ref occupied")
		}
	}
	path, err := store.storage.RepositoryPath(tenant, q.Repository)
	if err != nil {
		return zero, err
	}
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return zero, fault.New(fault.NotFound, "repository missing")
	} else if err != nil {
		return zero, err
	}
	run := func(args ...string) (CommandResult, error) {
		return store.executor.Run(ctx, Command{Name: "git", Args: append([]string{"--no-replace-objects", "--git-dir", path}, args...)})
	}
	checked := func(args ...string) (string, error) {
		r, err := run(args...)
		if err != nil || r.ExitCode != 0 {
			return "", fault.New(fault.DependencyUnavailable, "Git object observation failed")
		}
		return strings.TrimSuffix(string(r.Stdout), "\n"), nil
	}
	format, err := checked("rev-parse", "--show-object-format=storage")
	if err != nil || format != "sha1" && format != "sha256" {
		return zero, fault.New(fault.DependencyUnavailable, "repository format unavailable")
	}
	if bare, err := checked("rev-parse", "--is-bare-repository"); err != nil || bare != "true" {
		return zero, fault.New(fault.DependencyUnavailable, "bare repository unavailable")
	}
	tip := func(ref string) (string, error) {
		// show-ref --exists distinguishes missing (2) from lookup errors (1).
		// Even a dangling symref must never be interpreted as an unborn branch.
		if r, err := run("symbolic-ref", "-q", ref); err != nil || r.ExitCode != 1 {
			return "", fault.New(fault.DependencyUnavailable, "not a direct Git ref")
		}
		r, err := run("show-ref", "--exists", ref)
		if err != nil || r.ExitCode != 0 && r.ExitCode != 2 {
			return "", fault.New(fault.DependencyUnavailable, "Git ref unavailable")
		}
		if r.ExitCode == 2 {
			return "", nil
		}
		return checked("show-ref", "--verify", "--hash", ref)
	}
	result := api.GitObservationResult{GitObservationRequest: q, ObjectFormat: format}
	if q.TargetRef != "" {
		result.TargetCommit, err = tip(q.TargetRef)
		if err != nil {
			return zero, err
		}
		if result.TargetCommit == "" {
			return zero, fault.New(fault.NotFound, "target ref missing")
		}
	}
	if q.FenceReceives {
		// An absent exact ref can still be uncreatable: a packed or loose
		// ancestor is a file, or the proposed name already has descendants.
		for parent := q.Ref[:strings.LastIndexByte(q.Ref, '/')]; strings.HasPrefix(parent, "refs/heads/"); parent = parent[:strings.LastIndexByte(parent, '/')] {
			r, err := run("show-ref", "--exists", parent)
			if err != nil || r.ExitCode != 2 {
				if err == nil && r.ExitCode == 0 {
					return zero, fault.New(fault.VersionConflict, "work ref prefix occupied")
				}
				return zero, fault.New(fault.DependencyUnavailable, "Git ref namespace unavailable")
			}
		}
		r, err := run("for-each-ref", "--count=1", "--format=%(refname)", "--", q.Ref+"/")
		if err != nil || r.ExitCode != 0 || len(r.Stderr) != 0 {
			return zero, fault.New(fault.DependencyUnavailable, "Git ref namespace unavailable")
		}
		if len(r.Stdout) != 0 {
			return zero, fault.New(fault.VersionConflict, "work ref has descendants")
		}
	}
	result.Commit, err = tip(q.Ref)
	if err != nil {
		return zero, err
	}
	result.Found = result.Commit != ""
	if q.FenceReceives && !result.Found {
		// for-each-ref omits dangling symbolic children. Have Git itself
		// prepare the exact creation, then abort without publishing any ref.
		// Both inputs have already passed strict ref/OID validation.
		commit := q.CheckoutCommit
		if commit == "" {
			commit = result.TargetCommit
		}
		if !validCommitID(commit) {
			return zero, fault.New(fault.DependencyUnavailable, "unconfirmed checkout")
		}
		probe, err := store.executor.Run(ctx, Command{Name: "git",
			Args:  []string{"--no-replace-objects", "--git-dir", path, "update-ref", "--no-deref", "--stdin"},
			Stdin: "start\ncreate " + q.Ref + " " + commit + "\nprepare\nabort\n"})
		if err != nil || probe.ExitCode != 0 || string(probe.Stdout) != "start: ok\nprepare: ok\nabort: ok\n" {
			return zero, fault.New(fault.DependencyUnavailable, "work ref creation could not be confirmed")
		}
	}
	seen := make(map[string]bool)
	for _, oid := range []string{q.BaseCommit, q.CheckoutCommit, result.TargetCommit, result.Commit} {
		if oid == "" || seen[oid] {
			continue
		}
		seen[oid] = true
		if !validCommitID(oid) || (format == "sha1") != (len(oid) == 40) {
			return zero, fault.New(fault.DependencyUnavailable, "wrong Git object format")
		}
		kind, err := checked("cat-file", "-t", oid)
		if err != nil || kind != "commit" {
			return zero, fault.New(fault.DependencyUnavailable, "retained commit unavailable")
		}
		if err := store.updateRef(ctx, path, true, KeepRefPrefix+oid, oid); err != nil {
			return zero, err
		}
	}
	if q.RequireDescendant {
		if !result.Found || result.Commit == q.CheckoutCommit {
			return zero, fault.New(fault.VersionConflict, "not a strict descendant")
		}
		r, err := run("merge-base", "--is-ancestor", q.CheckoutCommit, result.Commit)
		if err != nil || r.ExitCode > 1 || r.ExitCode < 0 {
			return zero, fault.New(fault.DependencyUnavailable, "Git ancestry unavailable")
		}
		if r.ExitCode != 0 {
			return zero, fault.New(fault.VersionConflict, "unrelated Git history")
		}
		result.Descendant = true
	}
	result.Retained = true
	return result, nil
}
