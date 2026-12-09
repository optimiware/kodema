//go:build linux

package procutil

import (
	"os/exec"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	linuxPPID    = 1          // P_PID from <linux/wait.h>
	linuxWExited = 0x00000004 // WEXITED from <linux/wait.h>
	linuxWNoWait = 0x01000000 // WNOWAIT from <linux/wait.h>
)

// killProcessGroup sends SIGTERM to -pgid, waits up to grace for the leader to
// reach zombie state (waitDone), and escalates to SIGKILL on -pgid so no child
// or grandchild survives. Because waitAndSweepProcessGroup keeps the leader
// un-reaped (zombie) until after watcherDone closes, pgid is pinned by the
// kernel and cannot be reused while killProcessGroup is signaling.
func killProcessGroup(pgid int, grace time.Duration, waitDone <-chan struct{}, reapMu *sync.Mutex, reaped *bool) {
	if pgid <= 0 {
		return
	}
	signalIfUnreaped := func(sig syscall.Signal) bool {
		if reapMu != nil && reaped != nil {
			reapMu.Lock()
			defer reapMu.Unlock()
			if *reaped {
				return false
			}
		}
		_ = syscall.Kill(-pgid, sig)
		return true
	}
	if !signalIfUnreaped(syscall.SIGTERM) {
		return
	}
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-waitDone:
		return
	case <-timer.C:
		_ = signalIfUnreaped(syscall.SIGKILL)
		<-waitDone
	}
}

// waitAndSweepProcessGroup waits for the child leader to reach zombie state
// without reaping (waitid WEXITED|WNOWAIT) so pgid stays pinned by the kernel:
//  1. Wait for zombie without reaping -> pgid cannot be recycled.
//  2. Close waitDone and wait for watcherDone -> zero concurrent watcher kills.
//  3. Sweep any remaining detached grandchildren in -pgid with SIGKILL while
//     the zombie leader still pins pgid.
//  4. Call cmd.Wait() to reap the zombie and collect the exit status.
//
// If waitid fails (for example under a restrictive seccomp profile returning
// ENOSYS/EPERM), it falls back to waiting on cmd.Wait() while keeping the
// abort watcher armed until reap completes.
func waitAndSweepProcessGroup(
	cmd *exec.Cmd,
	pgid int,
	waitDone chan struct{},
	watcherDone <-chan struct{},
	reapMu *sync.Mutex,
	reaped *bool,
) error {
	var siginfo [16]uint64 // 128-byte aligned siginfo_t buffer
	var waitIDErrno syscall.Errno
	if pgid > 0 {
		for {
			_, _, errno := syscall.Syscall6(
				syscall.SYS_WAITID,
				linuxPPID,
				uintptr(pgid),
				uintptr(unsafe.Pointer(&siginfo[0])),
				linuxWExited|linuxWNoWait,
				0,
				0,
			)
			if errno == syscall.EINTR {
				continue
			}
			waitIDErrno = errno
			break
		}
	}

	if pgid > 0 && waitIDErrno == 0 {
		close(waitDone)
		<-watcherDone
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		return cmd.Wait()
	}

	err := cmd.Wait()
	if reapMu != nil && reaped != nil {
		reapMu.Lock()
		*reaped = true
		reapMu.Unlock()
	}
	close(waitDone)
	<-watcherDone
	return err
}
