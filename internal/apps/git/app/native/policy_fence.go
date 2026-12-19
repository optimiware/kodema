package native

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"

	"github.com/optimiware/kodema/internal/fault"
)

// The CLI provisioner shares the tenant volume but need not know the
// worker's journal path. '@' cannot be part of a repository name.
const policyFenceDirectory = ".repair-@policy"

func policyFencePath(tenant, key string) string {
	return filepath.Join(tenant, policyFenceDirectory, fmt.Sprintf("%x", sha256.Sum256([]byte(key))))
}

// BeginPolicyFence serializes installation with in-flight native policy
// edits. Only the durable marker spans the external SQL decision. Distinct
// repairs can share policy read access, including across a worker restart.
func BeginPolicyFence(ctx context.Context, tenant, key string) error {
	release, err := acquireProvisionLock(ctx, tenant)
	if err != nil {
		return err
	}
	defer release()
	path := policyFencePath(tenant, key)
	dir := filepath.Dir(path)
	if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
		return fault.New(fault.DependencyUnavailable, "invalid policy fence directory")
	}
	if err := syncDirectory(tenant); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func EndPolicyFence(tenant, key string) error {
	path := policyFencePath(tenant, key)
	if err := os.Remove(path); err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

// PolicyFenced is also checked by the admin receive gate. Unreadable
// markers are never evidence that a decision finished.
func PolicyFenced(tenant string) bool {
	dir := filepath.Join(tenant, policyFenceDirectory)
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil || !info.IsDir() {
		return true
	}
	entries, err := os.ReadDir(dir)
	return err != nil || len(entries) > 0
}

func acquireProvisionLock(ctx context.Context, tenant string) (func(), error) {
	file, err := acquireProvisionFile(ctx, tenant)
	if err != nil {
		return nil, err
	}
	return func() { _ = file.Close() }, nil
}

func acquirePolicyMutationLock(ctx context.Context, tenant string) (*os.File, error) {
	file, err := acquireProvisionFile(ctx, tenant)
	if err != nil {
		return nil, err
	}
	if PolicyFenced(tenant) {
		_ = file.Close()
		return nil, fault.New(fault.DependencyUnavailable, "Git policy is fenced by a repair")
	}
	return file, nil
}

type policyUpdateLockKey struct{}

// PolicyUpdateLock is borrowed by the app executor only for the trusted
// policy CAS. Its duplicate must outlive a lost provisioner until Git exits.
func PolicyUpdateLock(ctx context.Context) *os.File {
	file, _ := ctx.Value(policyUpdateLockKey{}).(*os.File)
	return file
}
