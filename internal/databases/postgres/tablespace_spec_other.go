//go:build !windows

package postgres

import "os"

func createTablespaceSymlink(target, linkpath string) error {
	return os.Symlink(target, linkpath)
}

func tablespaceTargetsEqual(target1, target2 string) bool {
	return target1 == target2
}
