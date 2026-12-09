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
func killProcessGroup(pgid int, grace time.Duration, waitDone <-chan struct{}, _ *sync.Mutex, _ *bool) {
	if pgid <= 0 {
		return
	}
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-waitDone:
		return
	case <-timer.C:
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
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
func waitAndSweepProcessGroup(
	cmd *exec.Cmd,
	pgid int,
	waitDone chan struct{},
	watcherDone <-chan struct{},
	_ *sync.Mutex,
	_ *bool,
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

	close(waitDone)
	<-watcherDone

	if pgid > 0 && waitIDErrno == 0 {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}

	return cmd.Wait()
}
