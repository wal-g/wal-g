package sqlserver

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func HandleLogRestore(ctx context.Context, backupName string, untilTS string, dbnames []string, fromnames []string, noRecovery bool) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	st, err := internal.ConfigureStorage(ctx)
	tracelog.ErrorLogger.FatalOnError(err)

	folder := st.RootFolder()

	backup, sentinel, err := fetchBackup(ctx, folder, backupName)
	tracelog.ErrorLogger.FatalOnError(err)

	db, err := getSQLServerConnection(ctx)
	tracelog.ErrorLogger.FatalfOnError("failed to connect to SQLServer: %v", err)

	dbnames, fromnames, err = getDatabasesToRestore(sentinel, dbnames, fromnames)
	tracelog.ErrorLogger.FatalfOnError("failed to list databases to restore logs: %v", err)

	lock, err := RunOrReuseProxy(ctx, cancel, folder)
	tracelog.ErrorLogger.FatalOnError(err)
	defer lock.Close()

	stopAt, err := utility.ParseUntilTS(untilTS)
	tracelog.ErrorLogger.FatalfOnError("invalid util timestamp: %v", err)

	logs, err := getLogsSinceBackup(ctx, folder, backup.Name, stopAt)
	tracelog.ErrorLogger.FatalfOnError("failed to list log backups: %v", err)

	err = runParallel(func(i int) error {
		dbname := dbnames[i]
		fromname := fromnames[i]
		if err != nil {
			return err
		}
		backupMetadata, err := GetBackupProperties(ctx, db, folder, false, backup.Name, fromname)
		if err != nil {
			return err
		}
		var dbBackupProperties *BackupProperties
		for _, dbBackupProperties = range backupMetadata {
			if dbBackupProperties.DatabaseName == fromname {
				break
			}
		}
		prevBackupFinishdate := dbBackupProperties.BackupFinishDate
		for _, logBackupName := range logs {
			ok, err := doesLogBackupContainDB(ctx, folder, logBackupName, fromname)
			if err != nil {
				return err
			}
			if !ok {
				// some log backup may not contain particular database in case
				// it was created or dropped between base backups
				tracelog.WarningLogger.Printf("log backup %s does not contains logs for database %s",
					logBackupName, fromname)
				continue
			}
			CurrentBackupFinishdate, done, err := restoreSingleLog(ctx,
				db,
				folder,
				logBackupName,
				dbname,
				fromname,
				stopAt,
				sentinel.StopLocalTime,
				prevBackupFinishdate)
			if err != nil {
				return err
			}
			prevBackupFinishdate = CurrentBackupFinishdate
			if done {
				break
			}
		}
		if !noRecovery {
			return recoverSingleDatabase(ctx, db, dbname)
		}
		return nil
	}, len(dbnames), getDBConcurrency())
	tracelog.ErrorLogger.FatalfOnError("overall log restore failed: %v", err)

	tracelog.InfoLogger.Printf("log restore finished")
}

func restoreSingleLog(ctx context.Context,
	db *sql.DB,
	folder storage.Folder,
	logBackupName string,
	dbname string,
	fromname string,
	stopAt time.Time,
	backupStopTime time.Time,
	prevBackupFinishDate time.Time,
) (finishDate time.Time, done bool, err error) {
	baseURL := getLogBackupURL(logBackupName, fromname)
	basePath := getLogBackupPath(logBackupName, fromname)
	blobs, err := listBackupBlobs(ctx, folder.GetSubFolder(basePath))
	if err != nil {
		return prevBackupFinishDate, false, err
	}
	urls := buildRestoreUrls(baseURL, blobs)

	logBackupFileProperties, err := GetBackupProperties(ctx, db, folder, true, logBackupName, fromname)
	if err != nil {
		return prevBackupFinishDate, false, err
	}
	// SQL Server reads STOPAT and reports backup dates in the local time of the server which made the backup
	offset, err := backupUTCOffset(logBackupFileProperties[0], logBackupName)
	if err != nil {
		return prevBackupFinishDate, false, err
	}
	// prevBackupFinishDate can be in another offset (DST, time zone change), so it is compared with
	// stopAt only if stopAt is also before the end of the base backup, which the sentinel has as a moment
	beforeBackupStop := stopAt.Before(backupStopTime)
	stopAt = toServerTime(stopAt, offset)
	applied, err := IsLogAlreadyApplied(ctx, db, dbname, logBackupFileProperties[0])
	if err != nil {
		return prevBackupFinishDate, false, err
	}
	if applied {
		tracelog.InfoLogger.Printf("Skipping %s, log had already been applied", urls)
		finishDate = logBackupFileProperties[0].BackupFinishDate
		return finishDate, !finishDate.Before(stopAt), err
	}
	if beforeBackupStop && !prevBackupFinishDate.Before(stopAt) {
		tracelog.InfoLogger.Printf("Log Restore operation is inapplicable. STOPAT point left behind.")
		return prevBackupFinishDate, true, err
	}
	var sql string
	if logBackupFileProperties[0].BackupFinishDate.Before(stopAt) {
		sql = fmt.Sprintf("RESTORE LOG %s FROM %s WITH NORECOVERY",
			quoteName(dbname), urls)
	} else {
		sql = fmt.Sprintf("RESTORE LOG %s FROM %s WITH NORECOVERY, STOPAT = '%s'",
			quoteName(dbname), urls, stopAt.Format(TimeSQLServerFormat))
	}
	tracelog.InfoLogger.Printf("starting restore database [%s] log from %s", dbname, urls)
	tracelog.DebugLogger.Printf("SQL: %s", sql)
	_, err = db.ExecContext(ctx, sql)
	if err != nil {
		tracelog.ErrorLogger.Printf("database [%s] log restore failed: %v", dbname, err)
	} else {
		tracelog.InfoLogger.Printf("database [%s] log restore succefully finished", dbname)
	}
	finishDate = logBackupFileProperties[0].BackupFinishDate
	return finishDate, !finishDate.Before(stopAt), err
}
