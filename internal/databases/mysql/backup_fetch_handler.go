package mysql

import (
	"context"
	"os/exec"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

var Backups internal.BackupOrder = internal.SortBackupsByNameTime

func NewTargetBackupSelector(userData, name string) (internal.BackupSelector, error) {
	if userData == "" && name == internal.LatestString {
		return Backups, nil
	}
	return internal.NewTargetBackupSelector(userData, name, NewGenericMetaFetcher())
}

func HandleBackupFetch(ctx context.Context, folder storage.Folder,
	targetBackupSelector internal.BackupSelector,
	restoreCmd *exec.Cmd,
	prepareCmd *exec.Cmd,
	useXbtoolExtract bool,
	inplace bool,
) {
	backup, err := targetBackupSelector.Select(ctx, folder)
	tracelog.ErrorLogger.FatalfOnError("Failed to get backup: %v", err)

	var sentinel StreamSentinelDto
	err = backup.FetchSentinel(ctx, &sentinel)
	tracelog.ErrorLogger.FatalfOnError("Failed to fetch sentinel: %v", err)

	// we should ba able to read & restore any backup we ever created:
	if sentinel.Tool == WalgXtrabackupTool {
		fetch := GetXtrabackupFetcher(restoreCmd, prepareCmd, useXbtoolExtract, inplace)
		fetch(ctx, folder, backup)
	} else {
		fetch := internal.GetBackupToCommandFetcher(restoreCmd)
		fetch(ctx, folder, backup)
		if prepareCmd != nil {
			err = prepareCmd.Run()
			tracelog.ErrorLogger.FatalfOnError("failed to prepare fetched backup: %v", err)
		}
	}
}
