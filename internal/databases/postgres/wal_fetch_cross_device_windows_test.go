//go:build windows

package postgres

import "golang.org/x/sys/windows"

var crossDeviceTestError error = windows.ERROR_NOT_SAME_DEVICE
