//go:build !unix

// The process controls a host outside the Unix family does not offer through this binary's syscall layer.

package jobserver

import (
	"io"
	"time"
)

// The process controls a host outside the Unix family does not offer through
// this binary's syscall layer.

func setNiceTo(int, int) error {
	return errNoPriority
}

func processNice(int) (int, error) {
	return 0, errNoPriority
}

func setDarwinBackground(int) (Outcome, string) {
	return OutcomeNotApplicable, "the background policy is macOS only"
}

func clearDarwinBackground(int) (Outcome, string) {
	return OutcomeNotApplicable, "the background policy is macOS only"
}

func freeze(int) (Outcome, string) {
	return OutcomeNotApplicable, "no process-suspend call on this host"
}

func thaw(int) (Outcome, string) {
	return OutcomeNotApplicable, "no process-suspend call on this host"
}

func stopTest(_ int, stdin io.Closer, _ <-chan struct{}, _ func() error) (bool, string) {
	_ = stdin.Close()
	return false, "no process-suspend call on this host"
}

func aliveFor(int, time.Duration) bool { return true }
