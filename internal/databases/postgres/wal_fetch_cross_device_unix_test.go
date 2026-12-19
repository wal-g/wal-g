//go:build !windows

package postgres

import "syscall"

var crossDeviceTestError error = syscall.EXDEV
