//go:build unix

// The which and value arguments the priority call takes.

package jobserver

import (
	"errors"
	"io"
	"os/exec"
	"syscall"
	"time"
)

// The which and value arguments the priority call takes.
const (
	// prioProcess selects a process by id for setpriority(2).
	prioProcess = 0
	// prioDarwinProcess selects a named process for Apple's background policy.
	prioDarwinProcess = 4
	// prioDarwinBG is Apple's "background" value: it lowers the process's CPU, disk and network priority.
	prioDarwinBG = 0x1000
	// prioDarwinNormal revokes the background policy.
	prioDarwinNormal = 0
)

// setNiceTo applies a nice value to one process.
func setNiceTo(pid, nice int) error {
	return syscall.Setpriority(prioProcess, pid, nice)
}

// processNice reads a process's nice value.
func processNice(pid int) (int, error) {
	return syscall.Getpriority(prioProcess, pid)
}

// setDarwinBackground puts a process into Apple's background state.
func setDarwinBackground(pid int) (Outcome, string) {
	if err := syscall.Setpriority(prioDarwinProcess, pid, prioDarwinBG); err != nil {
		return refused(err)
	}
	return OutcomeApplied, "background policy"
}

// clearDarwinBackground revokes Apple's background state.
func clearDarwinBackground(pid int) (Outcome, string) {
	if err := syscall.Setpriority(prioDarwinProcess, pid, prioDarwinNormal); err != nil {
		return refused(err)
	}
	return OutcomeReverted, "standard policy"
}

// freeze stops a process where it stands.
func freeze(pid int) (Outcome, string) {
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		return refused(err)
	}
	return OutcomeApplied, "SIGSTOP"
}

// thaw lets a stopped process run again.
func thaw(pid int) (Outcome, string) {
	if err := syscall.Kill(pid, syscall.SIGCONT); err != nil {
		return refused(err)
	}
	return OutcomeReverted, "SIGCONT"
}

// stopTest asks what a host's stop signal does to a process, and releases it
// to find out. Releasing is what tells the hosts apart. The child reads its
// input from that pipe, so a process that was suspended leaves as soon as the
// pipe closes.
func stopTest(pid int, stdin io.Closer, done <-chan struct{}, waitErr func() error) (bool, string) {
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		return false, "the stop signal was refused: " + err.Error()
	}
	time.Sleep(suspendProbeSettle)
	stopped := syscall.Kill(pid, 0) == nil
	_ = syscall.Kill(pid, syscall.SIGCONT)
	_ = stdin.Close()
	select {
	case <-done:
		err := waitErr()
		if endedBySignal(err) {
			return false, "the stop signal ended the process"
		}
		if err != nil || !stopped {
			return false, "the probe process left on its own: " + describeExit(err)
		}
		return true, "the stop signal suspended the process"
	case <-time.After(suspendProbeRelease):
	}
	return false, "the probe process never came back from the stop"
}

// aliveFor waits for a process to exist, and reports whether it did.
func aliveFor(pid int, wait time.Duration) bool {
	deadline := time.Now().Add(wait)
	for {
		if syscall.Kill(pid, 0) == nil {
			return true
		}
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// endedBySignal reports whether a process died by a signal rather than leaving
// on its own.
func endedBySignal(err error) bool {
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return false
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	return ok && status.Signaled()
}
