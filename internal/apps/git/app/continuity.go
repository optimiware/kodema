package app

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/optimiware/kodema/api"
	"github.com/optimiware/kodema/client"
	"github.com/optimiware/kodema/internal/apps/git"
	"github.com/optimiware/kodema/internal/apps/git/app/native"
	"github.com/optimiware/kodema/internal/fault"
)

// checkBinding uses the worker's own authenticated public client. The service
// ID in the mounted credential is only a locator: Control must actually accept
// that credential in the named project. A provision token alone proves none
// of these facts. Do not infer scope from a repository name.
func (s *Server) checkBinding(ctx context.Context, repo api.GitRepository) error {
	denied := fault.New(fault.Forbidden, "Git binding refused")
	if s.transport == nil || s.credentialFile == "" {
		return fault.New(fault.DependencyUnavailable, "Git binding lookup unavailable")
	}
	cred, err := (client.FileCredentialSource{Path: s.credentialFile}).Credential(ctx)
	if err != nil {
		return fault.New(fault.DependencyUnavailable, "worker identity unavailable")
	}
	if !repo.Valid() || repo.TenantID != string(s.tenant) || !strings.HasPrefix(cred.Token, "kodsvc."+repo.ServiceID+".") {
		return denied
	}
	const op = "resource.binding.list"
	page := api.Page{Limit: api.MaxPageLimit}
	for i := 0; i < 128; i++ {
		input, err := json.Marshal(api.ResourceBindingListRequest{ProjectID: repo.ProjectID, Page: &page})
		if err != nil {
			return err
		}
		res, err := s.transport.Invoke(ctx, api.Invocation{Operation: op, Request: api.Request{Input: input}})
		if err != nil {
			return fault.New(fault.DependencyUnavailable, "binding read unavailable")
		}
		list, err := decodePublicResult[api.ResourceBindingListResult](res, op)
		if err != nil {
			return err
		}
		for _, b := range list.Bindings {
			if b.BindingID != repo.BindingID {
				continue
			}
			if b.EnforcingService != repo.ServiceID || b.ResourceID != repo.ResourceID ||
				b.Version != repo.RepositoryBindingVersion || b.Metadata["repository"] != repo.Repository ||
				!slices.Contains(b.Operations, "git.read") {
				return denied
			}
			return nil
		}
		if list.NextCursor == "" {
			return denied
		}
		if page.Cursor == list.NextCursor || len(list.Bindings) == 0 {
			break
		}
		page.Cursor = list.NextCursor
	}
	return fault.New(fault.DependencyUnavailable, "incomplete Git binding scan")
}

// A worker owns one durable volume and journal. A lost HTTP response, process
// crash or disconnect must NOT turn a pending decision into permission to
// receive or prune. Markers have no timer. Finish is idempotent and scoped to
// the exact binding and random ID. An orphan requires operator reconciliation.
func (s *Server) guardDir(repository string) string {
	digest := sha256.Sum256([]byte(string(s.tenant) + "\x00" + repository))
	return filepath.Join(s.journalDirectory, fmt.Sprintf("guards-%x", digest))
}

func guardName(repo api.GitRepository, guardID string) string {
	data, _ := json.Marshal(repo)
	return fmt.Sprintf("%x-%s", sha256.Sum256(data), guardID)
}

func syncGuardDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// Caller holds receiveMutex. A malformed or unreadable directory fails closed.
func (s *Server) hasGuard(repository string, decisionsOnly bool) (bool, error) {
	d, err := os.Open(s.guardDir(repository))
	if os.IsNotExist(err) {
		// A missing journal volume is not evidence of a clean repository.
		_, err = os.Stat(s.journalDirectory)
		return false, err
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = d.Close() }()
	for {
		names, err := d.Readdirnames(64)
		for _, name := range names {
			// Parallel ordinary pushes remain native Git's CAS race.
			// After restart no in-flight marker is owned by this worker.
			if decisionsOnly && s.activeReceives[repository][name] {
				continue
			}
			if !decisionsOnly || !strings.HasPrefix(name, "pin-") {
				return true, nil
			}
		}
		if err == io.EOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
}

func (s *Server) hold(repo api.GitRepository, guardID string, fenceReceives bool) error {
	s.receiveMutex.Lock()
	defer s.receiveMutex.Unlock()
	prefix := "pin-"
	// Even a reader must not reacquire a same-OID keep while an old
	// worker's native delete can still succeed with that OID as its CAS.
	if _, err := os.Lstat(filepath.Join(s.guardDir(repo.Repository), "prune")); !os.IsNotExist(err) {
		return fault.New(fault.DependencyUnavailable, "repository prune in progress")
	}
	if fenceReceives {
		busy, err := s.hasGuard(repo.Repository, true)
		if err != nil || busy || len(s.activeReceives[repo.Repository]) != 0 {
			return fault.New(fault.DependencyUnavailable, "receive in progress")
		}
		prefix = "decision-"
	}
	delete(s.scans, repo.Repository)
	return s.installGuard(repo.Repository, prefix+guardName(repo, guardID))
}

func (s *Server) installGuard(repository, name string) error {
	dir := s.guardDir(repository)
	if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	if err := syncGuardDir(s.journalDirectory); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(dir, name), 0700); err != nil {
		return err
	}
	return syncGuardDir(dir)
}

func (s *Server) finish(repo api.GitRepository, guardID string) error {
	s.receiveMutex.Lock()
	defer s.receiveMutex.Unlock()
	dir := s.guardDir(repo.Repository)
	for _, prefix := range []string{"pin-", "decision-"} {
		err := os.Remove(filepath.Join(dir, prefix+guardName(repo, guardID)))
		if err == nil {
			if err := syncGuardDir(dir); err != nil {
				return err
			}
			break
		}
		if !os.IsNotExist(err) {
			return err
		}
	}
	return native.EndPolicyFence(s.policyTenantDir(), guardName(repo, guardID))
}

func (s *Server) policyTenantDir() string {
	return filepath.Join(s.storageRoot, string(s.tenant))
}

// Lock order: repository provisioning mutex, tenant flock (released before
// taking receiveMutex), receiveMutex. Install policy exclusion first, then
// drain-check earlier admin receives. A new admin receive sees the marker
// under receiveMutex. Never hold a process lock over the Control callback.
func (s *Server) holdObservation(ctx context.Context, q api.GitObservationRequest) error {
	lock := s.repositoryProvisionLock(q.Repository)
	if !lock.TryLock() {
		return fault.New(fault.DependencyUnavailable, "repository busy")
	}
	defer lock.Unlock()
	if !q.Repair {
		return s.hold(q.GitRepository, q.GuardID, q.FenceReceives)
	}
	key := guardName(q.GitRepository, q.GuardID)
	dir := s.policyTenantDir()
	if err := native.BeginPolicyFence(ctx, dir, key); err != nil {
		return err
	}
	if s.hasActiveReceivePack(native.AdminRepository) {
		return errors.Join(fault.New(fault.DependencyUnavailable, "policy receive in progress"), native.EndPolicyFence(dir, key))
	}
	if err := s.hold(q.GitRepository, q.GuardID, true); err != nil {
		return errors.Join(err, native.EndPolicyFence(dir, key))
	}
	return nil
}

func (s *Server) settled(ctx context.Context, repository, ref string) error {
	d, err := os.Open(s.journalDirectory)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := d.Readdirnames(64)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		for _, name := range names {
			key, ok := strings.CutSuffix(name, ".json")
			if !ok {
				continue
			}
			entry, found, err := s.journal.Load(ctx, key)
			if err != nil {
				return err
			}
			if found && entry.Repository == repository && entry.Ref == ref && entry.State != git.JournalUnproven &&
				entry.State != git.JournalReported && entry.State != git.JournalRefused {
				return fault.New(fault.DependencyUnavailable, "unsettled receive")
			}
		}
	}
}

func (s *Server) AuthorizeGitRepair(ctx context.Context, q api.GitObservationRequest) error {
	if !q.Valid() || !q.AuthorizeOnly || q.TenantID != string(s.tenant) {
		return fault.New(fault.Forbidden, "Git access refused")
	}
	if err := s.checkBinding(ctx, q.GitRepository); err != nil {
		return err
	}
	return s.service.AuthorizeCoding(ctx, q)
}

func (s *Server) ObserveGit(ctx context.Context, q api.GitObservationRequest) (result api.GitObservationResult, err error) {
	if !q.Valid() || q.AuthorizeOnly || q.TenantID != string(s.tenant) {
		return result, fault.New(fault.Forbidden, "observation refused")
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if err = s.checkBinding(ctx, q.GitRepository); err != nil {
		return result, err
	}
	if err = s.service.AuthorizeCoding(ctx, q); err != nil {
		return result, err
	}
	// Serialize installation of a hold with a destructive sweep, not with
	// Control's HTTP callback or SQL. Busy callers retry before deciding.
	if err = s.holdObservation(ctx, q); err != nil {
		return result, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, s.finish(q.GitRepository, q.GuardID))
		}
	}()
	if err = s.checkBinding(ctx, q.GitRepository); err != nil {
		return result, err
	}
	if q.FenceReceives {
		if err = s.settled(ctx, q.Repository, q.Ref); err != nil {
			return result, err
		}
		if q.RecoveryRef != "" {
			if err = s.settled(ctx, q.Repository, q.RecoveryRef); err != nil {
				return result, err
			}
		}
	}
	return s.service.ObserveCoding(ctx, q)
}

// KeepGit uses a two-phase, one-shot ticket. Begin must precede the database
// snapshot. A pin acquired during the scan invalidates the ticket even if its
// caller has already committed and released the guard before Apply arrives.
func (s *Server) KeepGit(ctx context.Context, q api.GitKeepRequest) error {
	if q.TenantID != string(s.tenant) || !q.Valid() {
		return fault.New(fault.Forbidden, "retention refused")
	}
	if q.Operation == api.GitProtectLegacy {
		return s.protectLegacy(ctx, q)
	}
	if q.Operation == api.GitFinishObservation {
		// A changed/deleted binding cannot prevent releasing our own hold.
		return s.finish(q.GitRepository, q.GuardID)
	}
	if err := s.checkBinding(ctx, q.GitRepository); err != nil {
		return err
	}
	if err := s.service.VerifyRefHeadResource(ctx, q.Repository, q.ResourceID); err != nil {
		return err
	}
	lock := s.repositoryProvisionLock(q.Repository)
	if !lock.TryLock() {
		return fault.New(fault.DependencyUnavailable, "repository busy")
	}
	defer lock.Unlock()
	s.receiveMutex.Lock()
	busy, err := s.hasGuard(q.Repository, false)
	if err != nil || busy || len(s.activeReceives[q.Repository]) != 0 {
		s.receiveMutex.Unlock()
		return fault.New(fault.DependencyUnavailable, "retention guarded")
	}
	ticket := api.GitKeepResult{GitRepository: q.GitRepository, GuardID: q.GuardID}
	if q.Operation == api.GitBeginScan {
		s.scans[q.Repository] = ticket
		s.receiveMutex.Unlock()
		return nil
	}
	valid := q.Operation == api.GitApplyScan && q.Commits != nil && s.scans[q.Repository] == ticket
	if valid {
		delete(s.scans, q.Repository)
		if err := s.installGuard(q.Repository, "prune"); err != nil {
			s.receiveMutex.Unlock()
			return err
		}
	}
	s.receiveMutex.Unlock()
	if !valid {
		return fault.New(fault.VersionConflict, "stale retention scan")
	}
	keeper, err := git.NewKeepRefStore(s.storage, s.executor)
	if err != nil {
		return err
	}
	if q.AddOnly {
		err = keeper.ProtectEvidence(ctx, s.tenant, q.Repository, *q.Commits, q.Attempts)
	} else {
		err = keeper.KeepEvidence(ctx, s.tenant, q.Repository, *q.Commits, q.Attempts)
	}
	if errors.Is(err, git.ErrUncertain) {
		return err
	}
	// No defer: a panic or process loss conservatively preserves ownership.
	s.receiveMutex.Lock()
	defer s.receiveMutex.Unlock()
	dir := s.guardDir(q.Repository)
	if removeErr := os.Remove(filepath.Join(dir, "prune")); removeErr != nil {
		return errors.Join(err, removeErr)
	}
	return errors.Join(err, syncGuardDir(dir))
}

// protectLegacy has no repository selector or read result. Only a verified
// tenant worker can protect existing objects in its own durable volume when
// their historical repository mapping is unavailable. This never provisions
// repositories, follows another tenant's mappings, or deletes refs.
func (s *Server) protectLegacy(ctx context.Context, q api.GitKeepRequest) error {
	if s.transport == nil || s.localStorage == nil {
		return fault.New(fault.DependencyUnavailable, "tenant worker unavailable")
	}
	const op = "principal.whoami"
	res, err := s.transport.Invoke(ctx, api.Invocation{Operation: op, Request: api.Request{Input: json.RawMessage(`{}`)}})
	if err != nil {
		return fault.New(fault.DependencyUnavailable, "worker identity unavailable")
	}
	worker, err := decodePublicResult[api.PrincipalWhoamiResult](res, op)
	if err != nil {
		return err
	}
	if worker.Kind != "service" || worker.PrincipalID != q.ServiceID || worker.TenantID != string(s.tenant) || worker.ProjectID != "" {
		return fault.New(fault.Forbidden, "tenant worker required")
	}
	names, err := s.localStorage.RetentionRepositories(ctx, s.tenant)
	if err != nil {
		return err
	}
	// Bound the product of repositories and native object probes as well
	// as the wire batch, not just each dimension independently.
	if len(names) > 1024 || len(names)*len(q.Attempts) > 65536 {
		return fault.New(fault.DependencyUnavailable, "legacy Git protection exceeds scan limit")
	}
	keeper, err := git.NewKeepRefStore(s.storage, s.executor)
	if err != nil {
		return err
	}
	var failures []error
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "admin" || strings.HasPrefix(name, "admin/") {
			continue
		}
		// The same pin guard used by live reads excludes a surviving prune
		// and invalidates older tickets until protection has been installed.
		q.Repository = name
		lock := s.repositoryProvisionLock(name)
		if !lock.TryLock() {
			failures = append(failures, fault.New(fault.DependencyUnavailable, "repository busy"))
			continue
		}
		err = s.hold(q.GitRepository, q.GuardID, false)
		lock.Unlock()
		if err != nil {
			failures = append(failures, err)
			continue
		}
		err = keeper.ProtectEvidence(ctx, s.tenant, name, []string{}, q.Attempts)
		failures = append(failures, err, s.finish(q.GitRepository, q.GuardID))
	}
	return errors.Join(failures...)
}
