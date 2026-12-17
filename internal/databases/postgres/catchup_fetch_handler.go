package postgres

import (
	"context"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

// HandleCatchupFetch is invoked to perform wal-g catchup-fetch
func HandleCatchupFetch(ctx context.Context, folder storage.Folder, dbDirectory, backupName string, useNewUnwrap bool) {
	dbDirectory = utility.ResolveSymlink(dbDirectory)

	backup, err := internal.GetBackupByName(ctx, backupName, utility.CatchupPath, folder)
	tracelog.ErrorLogger.FatalfOnError("Failed get backup by name: %v", err)

	pgBackup := ToPgBackup(backup)
	filesToUnwrap, err := pgBackup.GetFilesToUnwrap(ctx, "")
	tracelog.ErrorLogger.FatalfOnError("Failed get files to unwrap from backup: %v", err)

	_, _, err = pgBackup.GetSentinelAndFilesMetadata(ctx)
	tracelog.ErrorLogger.FatalfOnError("Failed get backup sentinel: %v", err)

	// testing the new unwrap implementation
	if useNewUnwrap {
		_, err = pgBackup.unwrapNew(ctx, dbDirectory, filesToUnwrap, true, false, true, ExtractProviderImpl{})
	} else {
		err = pgBackup.unwrapOld(ctx, dbDirectory, filesToUnwrap, true, true, ExtractProviderImpl{})
	}

	tracelog.ErrorLogger.FatalfOnError("Failed unwrap backup: %v", err)
}
