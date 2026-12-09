//go:build unix && !linux

package procutil

import (
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// killProcessGroup sends SIGTERM to -pgid, waits up to grace for exit, and
// escalates to SIGKILL on -pgid. Signaling is guarded by killMu and reaped to
// prevent signaling after cmd.Wait() has reaped the child leader.
func killProcessGroup(pgid int, grace time.Duration, waitDone <-chan struct{}, killMu *sync.Mutex, reaped *bool) {
	if pgid <= 0 {
		return
	}
	killMu.Lock()
	if !*reaped {
		_ = syscall.Kill(-pgid, syscall.SIGTERM)
	}
	killMu.Unlock()

	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-waitDone:
		return
	case <-timer.C:
		killMu.Lock()
		if !*reaped {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		killMu.Unlock()
		<-waitDone
	}
}

// waitAndSweepProcessGroup waits for cmd to exit and coordinates watcher
// shutdown via killMu and reaped on non-Linux Unix platforms.
func waitAndSweepProcessGroup(
	cmd *exec.Cmd,
	_ int,
	waitDone chan struct{},
	watcherDone <-chan struct{},
	killMu *sync.Mutex,
	reaped *bool,
) error {
	err := cmd.Wait()
	killMu.Lock()
	*reaped = true
	killMu.Unlock()
	close(waitDone)
	<-watcherDone
	return err
}
