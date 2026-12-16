package internal

import (
	"context"
	"strings"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

// PruneOldObjectVersions deletes non-current versions of a direct child metadata key.
// Use it for mutable metadata such as the binlog sentinel, with cleanup serialized per key.
func PruneOldObjectVersions(ctx context.Context, folder storage.Folder, name string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !folder.GetVersioningEnabled(ctx) {
		return nil
	}
	tracelog.InfoLogger.Printf("Pruning old versions of %q", name)
	return DeleteObjectsWhere(ctx, folder, true, func(object storage.Object) bool {
		return object.GetName() == name && object.GetVersionID() != "" &&
			!strings.Contains(object.GetAdditionalInfo(), "LATEST")
	}, func(string) bool { return false })
}
