package sqlserver

import (
	"context"
	"fmt"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
)

func HandleDatabaseList(ctx context.Context, backupName string) {
	storage, err := internal.ConfigureStorage(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	_, sentinel, err := fetchBackup(ctx, storage.RootFolder(), backupName)
	tracelog.ErrorLogger.FatalfOnError("can't read backup: %v", err)
	for _, name := range sentinel.Databases {
		fmt.Println(name)
	}
}
