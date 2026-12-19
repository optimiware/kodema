//go:build unix

package app

import (
	"fmt"
	"os"
	"sync"
	"syscall"
)

// Lock the directory inode itself, not a removable lock file. The offline
// command must exclude every worker, including one just starting up.
func lockJournal(dir string, offline bool) (func(), error) {
	file, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	mode := syscall.LOCK_SH
	if offline {
		mode = syscall.LOCK_EX
	}
	if err := syscall.Flock(int(file.Fd()), mode|syscall.LOCK_NB); err != nil {
		file.Close()
		return nil, fmt.Errorf("receive journal unavailable for exclusive maintenance: %w", err)
	}
	return sync.OnceFunc(func() { _ = file.Close() }), nil
}
