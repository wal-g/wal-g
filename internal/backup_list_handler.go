package internal

import (
	"context"
	"os"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/printlist"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func HandleDefaultBackupList(ctx context.Context, folder storage.Folder, pretty, json bool) {
	BackupOrder(SortBackupTimeSlices).HandleBackupList(ctx, folder, pretty, json)
}

func (order BackupOrder) HandleBackupList(ctx context.Context, folder storage.Folder, pretty, json bool) {
	backupTimes, err := GetBackups(ctx, folder)
	err = FilterOutNoBackupFoundError(err, json)
	tracelog.ErrorLogger.FatalfOnError("Get backups from folder: %v", err)
	order(backupTimes)
	printableEntities := make([]printlist.Entity, len(backupTimes))
	for i := range backupTimes {
		printableEntities[i] = backupTimes[i]
	}
	err = printlist.List(printableEntities, os.Stdout, pretty, json)
	tracelog.ErrorLogger.FatalfOnError("Print backups: %v", err)
}
