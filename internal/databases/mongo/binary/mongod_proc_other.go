//go:build !linux
// +build !linux

package binary

import (
	"errors"
	"syscall"
)

// sampleMongodProc is unsupported off linux; the caller treats the error as
// "watchdog unavailable" and falls back to waiting on the process lifetime.
func sampleMongodProc(int) (uint64, error) {
	return 0, errors.New("proc progress sampling is linux-only")
}

// mongodDeathSignal is unsupported off linux; children are killed through the
// ordinary deferred context cancellation in wal-g's process wrapper.
func mongodDeathSignal() syscall.Signal {
	return syscall.Signal(0)
}

// setDeathSignal is a no-op off linux, where a parent-death signal cannot be
// requested from the OS.
func (mongodProcess *MongodProcess) setDeathSignal() {}
