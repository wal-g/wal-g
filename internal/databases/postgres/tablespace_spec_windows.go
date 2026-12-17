//go:build windows

package postgres

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/wal-g/wal-g/utility"
	"golang.org/x/sys/windows"
)

func createTablespaceSymlink(target, linkpath string) error {
	err := os.Symlink(target, linkpath)
	if err == nil || !errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
		return err
	}
	// PostgreSQL on Windows uses NTFS directory junctions for pg_tblspc so that
	// tablespaces work without SeCreateSymbolicLinkPrivilege.
	return createDirectoryJunction(target, linkpath)
}

func tablespaceTargetsEqual(target1, target2 string) bool {
	return strings.EqualFold(
		utility.NormalizePath(filepath.ToSlash(target1)),
		utility.NormalizePath(filepath.ToSlash(target2)),
	)
}

// createDirectoryJunction creates an NTFS junction point (IO_REPARSE_TAG_MOUNT_POINT)
// at linkpath pointing to target.
func createDirectoryJunction(target, linkpath string) error {
	absTarget, err := filepath.Abs(filepath.FromSlash(target))
	if err != nil {
		return err
	}
	substituteTarget := formatJunctionSubstituteName(absTarget)

	subUTF16, err := windows.UTF16FromString(substituteTarget)
	if err != nil {
		return err
	}
	printUTF16, err := windows.UTF16FromString(absTarget)
	if err != nil {
		return err
	}

	subByteLen := (len(subUTF16) - 1) * 2
	printByteLen := (len(printUTF16) - 1) * 2
	pathBufLen := (len(subUTF16) + len(printUTF16)) * 2
	reparseDataLen := 8 + pathBufLen

	buf := make([]byte, 8+reparseDataLen)
	binary.LittleEndian.PutUint32(buf[0:4], windows.IO_REPARSE_TAG_MOUNT_POINT)
	binary.LittleEndian.PutUint16(buf[4:6], uint16(reparseDataLen))
	binary.LittleEndian.PutUint16(buf[6:8], 0)
	binary.LittleEndian.PutUint16(buf[8:10], 0)
	binary.LittleEndian.PutUint16(buf[10:12], uint16(subByteLen))
	binary.LittleEndian.PutUint16(buf[12:14], uint16(len(subUTF16)*2))
	binary.LittleEndian.PutUint16(buf[14:16], uint16(printByteLen))

	offset := 16
	for _, u := range subUTF16 {
		binary.LittleEndian.PutUint16(buf[offset:offset+2], u)
		offset += 2
	}
	for _, u := range printUTF16 {
		binary.LittleEndian.PutUint16(buf[offset:offset+2], u)
		offset += 2
	}

	nativeLink := filepath.FromSlash(linkpath)
	if err := os.Mkdir(nativeLink, 0750); err != nil {
		return err
	}

	linkPtr, err := windows.UTF16PtrFromString(nativeLink)
	if err != nil {
		_ = os.Remove(nativeLink)
		return err
	}
	handle, err := windows.CreateFile(
		linkPtr,
		windows.GENERIC_WRITE,
		0,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_FLAG_BACKUP_SEMANTICS,
		0,
	)
	if err != nil {
		_ = os.Remove(nativeLink)
		return err
	}

	var bytesReturned uint32
	err = windows.DeviceIoControl(
		handle,
		windows.FSCTL_SET_REPARSE_POINT,
		&buf[0],
		uint32(len(buf)),
		nil,
		0,
		&bytesReturned,
		nil,
	)
	closeErr := windows.CloseHandle(handle)
	if err != nil {
		_ = os.Remove(nativeLink)
		return err
	}
	return closeErr
}

func formatJunctionSubstituteName(absTarget string) string {
	switch {
	case strings.HasPrefix(absTarget, `\\?\`):
		return `\??\` + strings.TrimPrefix(absTarget, `\\?\`)
	case strings.HasPrefix(absTarget, `\\`):
		return `\??\UNC\` + strings.TrimPrefix(absTarget, `\\`)
	default:
		return `\??\` + absTarget
	}
}
