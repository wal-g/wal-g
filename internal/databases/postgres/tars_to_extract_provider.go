package postgres

import (
	"context"
	"fmt"
	"regexp"
	"slices"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
)

var (
	pgControlTarRe   = regexp.MustCompile(`^.*?pg_control\.tar(\..+$|$)`)
	backupLabelTarRe = regexp.MustCompile(`^.*?backup_label\.tar(\..+$|$)`)
)

type MissingTarsError struct {
	error
}

func newMissingTarsError(backupName, storageName string, missingTars []string) MissingTarsError {
	return MissingTarsError{errors.Errorf(
		"backup '%s' in storage '%s' is incomplete: tars listed in the files metadata are missing in storage: %v",
		backupName, storageName, missingTars)}
}

func (err MissingTarsError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

type FilesToExtractProvider interface {
	Get(ctx context.Context, backup Backup, filesToUnwrap map[string]bool, skipRedundantTars bool) (
		tarsToExtract []internal.ReaderMaker, pgControlKey string, err error)
}

type FilesToExtractProviderImpl struct {
	// FailOnTarsCheck turns tars missing in storage into an error instead of a warning.
	// Only the PostgreSQL extract provider sets it; Greenplum leaves it off.
	FailOnTarsCheck bool
}

func (t FilesToExtractProviderImpl) Get(ctx context.Context, backup Backup, filesToUnwrap map[string]bool, skipRedundantTars bool) (
	concurrentTarsToExtract []internal.ReaderMaker, sequentialTarsToExtract []internal.ReaderMaker, err error) {
	_, filesMeta, err := backup.GetSentinelAndFilesMetadata(ctx)
	if err != nil {
		return nil, nil, err
	}

	tarNames, err := backup.GetTarNames(ctx)
	if err != nil {
		return nil, nil, err
	}
	tracelog.DebugLogger.Printf("Tars to extract: '%+v'\n", tarNames)

	err = checkMissingTars(backup.Name, backup.GetStorageName(), tarNames, filesMeta, filesToUnwrap,
		skipRedundantTars, t.FailOnTarsCheck)
	if err != nil {
		return nil, nil, err
	}

	concurrentTarsToExtract = make([]internal.ReaderMaker, 0, len(tarNames))
	sequentialTarsToExtract = make([]internal.ReaderMaker, 0, 2)

	for _, tarName := range tarNames {
		// Separate the pg_control tarName from the others to
		// extract it at the end, as to prevent server startup
		// with incomplete backup restoration.  But only if it
		// exists: it won't in the case of WAL-E backup
		// backwards compatibility.
		if pgControlTarRe.MatchString(tarName) {
			tarToExtract := internal.NewStorageReaderMaker(backup.GetTarPartitionFolder(), tarName)
			sequentialTarsToExtract = append(sequentialTarsToExtract, tarToExtract)
			continue
		}

		// wal-g creates fictional `backup_label.tar` at the end of backup.
		// It contains values from `pg_stop_backup`. Postgres datadir may have other `backup_label` file
		// from some exclusive backup (likely not ours).
		// We should override it in order to reach correct end of backup point.
		// so, we should extract our `backup_label` after extracting regular tars.
		if backupLabelTarRe.MatchString(tarName) {
			tarToExtract := internal.NewStorageReaderMaker(backup.GetTarPartitionFolder(), tarName)
			sequentialTarsToExtract = append(sequentialTarsToExtract, tarToExtract)
			continue
		}

		if skipRedundantTars && !shouldUnwrapTar(tarName, filesMeta, filesToUnwrap) {
			continue
		}

		tarToExtract := internal.NewStorageReaderMaker(backup.GetTarPartitionFolder(), tarName)
		concurrentTarsToExtract = append(concurrentTarsToExtract, tarToExtract)
	}
	return concurrentTarsToExtract, sequentialTarsToExtract, nil
}

// A tar missing in storage is also absent from tarNames, so without this check
// its files would be silently left out of the restore.
// Backups without TarFileSets (WAL-E, old WAL-G, WALG_WITHOUT_FILES_METADATA, remote backups) are not checked.
func checkMissingTars(backupName, storageName string, tarNames []string, filesMeta FilesMetadataDto,
	filesToUnwrap map[string]bool, skipRedundantTars bool, failOnTarsCheck bool) error {
	if len(filesMeta.TarFileSets) == 0 {
		tracelog.DebugLogger.Printf("Backup '%s': no tars in the files metadata, skipping the check for missing tars", backupName)
		return nil
	}

	storedTars := make(map[string]bool, len(tarNames))
	for _, tarName := range tarNames {
		storedTars[tarName] = true
	}

	var missingTars []string
	for tarName := range filesMeta.TarFileSets {
		// backup-push records an empty tar name when there is no backup_label tar.
		// The backup_label tar is not checked here: it is required only from the restored backup,
		// not from the parents of a delta backup.
		if tarName == "" || storedTars[tarName] || backupLabelTarRe.MatchString(tarName) {
			continue
		}
		if skipRedundantTars && !shouldUnwrapTar(tarName, filesMeta, filesToUnwrap) {
			continue
		}
		missingTars = append(missingTars, tarName)
	}
	if len(missingTars) == 0 {
		tracelog.DebugLogger.Printf("Backup '%s': all tars from the files metadata are present in storage", backupName)
		return nil
	}
	slices.Sort(missingTars)

	if failOnTarsCheck {
		return newMissingTarsError(backupName, storageName, missingTars)
	}
	tracelog.WarningLogger.Printf("Backup '%s' in storage '%s' is incomplete, tars missing in storage will not be restored: %v",
		backupName, storageName, missingTars)
	return nil
}
