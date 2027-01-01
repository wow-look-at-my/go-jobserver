//go:build cosmo || linux

// affinityHere reports whether this host may carry the Linux CPU mask calls.

package jobserver

import (
	"math/bits"
	"syscall"
	"unsafe"
)

const (
	affinityMaskWords = 16
	affinityWordBits  = bits.UintSize
)

// affinityHere reports whether this host may carry the Linux CPU mask calls.
// One cosmo binary carries them onto every host it runs on.
func affinityHere() bool {
	switch hostOS() {
	case "linux", "windows":
		return true
	}
	return false
}

// setAffinitySyscall restricts a process to the given CPUs with
// sched_setaffinity(2).
func setAffinitySyscall(pid int, cpus []int) error {
	if !affinityHere() {
		return errNoAffinity
	}
	var mask [affinityMaskWords]uintptr
	for _, c := range cpus {
		if c < 0 || c >= affinityMaskWords*affinityWordBits {
			return syscall.EINVAL
		}
		mask[c/affinityWordBits] |= 1 << uint(c%affinityWordBits)
	}
	return affinityCall(pid, &mask)
}

// clearAffinitySyscall gives a process every CPU the host has.
func clearAffinitySyscall(pid, cpus int) error {
	if !affinityHere() {
		return errNoAffinity
	}
	var mask [affinityMaskWords]uintptr
	if cpus <= 0 {
		cpus = 1
	}
	if cpus > affinityMaskWords*affinityWordBits {
		cpus = affinityMaskWords * affinityWordBits
	}
	for c := 0; c < cpus; c++ {
		mask[c/affinityWordBits] |= 1 << uint(c%affinityWordBits)
	}
	return affinityCall(pid, &mask)
}

// getAffinitySyscall reads a process's CPU set with sched_getaffinity(2).
func getAffinitySyscall(pid int) ([]int, error) {
	if !affinityHere() {
		return nil, errNoAffinity
	}
	var mask [affinityMaskWords]uintptr
	_, _, errno := syscall.Syscall(syscall.SYS_SCHED_GETAFFINITY, uintptr(pid),
		unsafe.Sizeof(mask), uintptr(unsafe.Pointer(&mask)))
	if errno != 0 {
		return nil, errno
	}
	var out []int
	for word, w := range mask {
		for bit := 0; bit < affinityWordBits; bit++ {
			if w&(1<<uint(bit)) != 0 {
				out = append(out, word*affinityWordBits+bit)
			}
		}
	}
	return out, nil
}

// affinityCall passes a full-width CPU mask to the kernel.
func affinityCall(pid int, mask *[affinityMaskWords]uintptr) error {
	_, _, errno := syscall.Syscall(syscall.SYS_SCHED_SETAFFINITY, uintptr(pid),
		unsafe.Sizeof(*mask), uintptr(unsafe.Pointer(mask)))
	if errno != 0 {
		return errno
	}
	return nil
}
