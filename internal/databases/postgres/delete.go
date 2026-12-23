package postgres

import (
	"context"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

type DeleteHandler struct {
	internal.DeleteHandler
}

const (
	DeleteGarbageArchivesModifier = "ARCHIVES"
	DeleteGarbageBackupsModifier  = "BACKUPS"
)

func NewDeleteHandler(ctx context.Context, folder storage.Folder, permanentBackups, permanentWals map[PermanentObject]bool,
	useSentinelTime bool,
) (*DeleteHandler, error) {
	backupSentinels, err := internal.GetBackupSentinelObjects(ctx, folder)
	if err != nil {
		return nil, err
	}

	lessFunc := timelineAndSegmentNoLess
	var startTimeByBackupName map[string]time.Time
	if useSentinelTime {
		// If all backups in storage have metadata, we will use backup start time from sentinel.
		// Otherwise, for example in case when we are dealing with some ancient backup without
		// metadata included, fall back to the default timeline and segment number comparator.
		startTimeByBackupName, err = getBackupStartTimeMap(ctx, folder, backupSentinels)
		if err != nil {
			tracelog.WarningLogger.Printf("Failed to get sentinel backup start times: %v,"+
				" will fall back to timeline and segment number for ordering...\n", err)
		} else {
			lessFunc = makeLessFunc(startTimeByBackupName)
		}
	}
	postgresBackups, err := makeBackupObjects(ctx, folder, backupSentinels, startTimeByBackupName)
	if err != nil {
		return nil, err
	}

	if err := internal.ValidateBackupDependencies(postgresBackups); err != nil {
		return nil, err
	}
	deleteHandler :=
		&DeleteHandler{
			*internal.NewDeleteHandler(
				folder,
				postgresBackups,
				lessFunc,
				internal.SkipFolderFunc(isBackupReservationFolder),
				internal.IsPermanentFunc(
					makePermanentFunc(permanentBackups, permanentWals))),
		}

	return deleteHandler, nil
}

func newBackupObject(
	incrementBase, incrementFrom string,
	isFullBackup bool,
	creationTime time.Time,
	object storage.Object,
	storageName string,
) BackupObject {
	return BackupObject{
		Object:            object,
		isFullBackup:      isFullBackup,
		baseBackupName:    incrementBase,
		incrementFromName: incrementFrom,
		creationTime:      creationTime,
		BackupName:        DeduceBackupName(object),
		storageName:       storageName,
	}
}

var _ internal.BackupObject = BackupObject{}

type BackupObject struct {
	storage.Object
	BackupName        string
	isFullBackup      bool
	baseBackupName    string
	incrementFromName string
	creationTime      time.Time
	storageName       string
}

func (o BackupObject) IsFullBackup() bool {
	return o.isFullBackup
}

func (o BackupObject) GetBaseBackupName() string {
	return o.baseBackupName
}

func (o BackupObject) GetBackupTime() time.Time {
	return o.creationTime
}

func (o BackupObject) GetBackupName() string {
	return o.BackupName
}

func (o BackupObject) GetIncrementFromName() string {
	return o.incrementFromName
}

func (o BackupObject) GetStorage() string {
	return o.storageName
}

func makeBackupObjects(
	ctx context.Context,
	folder storage.Folder, objects []storage.Object, startTimeByBackupName map[string]time.Time,
) ([]internal.BackupObject, error) {
	backupObjects := make([]internal.BackupObject, 0, len(objects))
	for _, object := range objects {
		storageName := multistorage.GetStorage(object)
		incrementBase, incrementFrom, isFullBackup, err := getIncrementInfo(ctx, folder, object, storageName)
		if err != nil {
			return nil, err
		}
		postgresBackup := newBackupObject(
			incrementBase, incrementFrom, isFullBackup, object.GetLastModified(), object, storageName)

		if startTimeByBackupName != nil {
			postgresBackup.creationTime = startTimeByBackupName[postgresBackup.BackupName]
		}
		backupObjects = append(backupObjects, postgresBackup)
	}
	return backupObjects, nil
}

func makePermanentFunc(permanentBackups, permanentWals map[PermanentObject]bool) func(object storage.Object) bool {
	return func(object storage.Object) bool {
		storageName := multistorage.GetStorage(object)
		return IsPermanent(object.GetName(), storageName, permanentBackups, permanentWals)
	}
}

func makeLessFunc(startTimeByBackupName map[string]time.Time) func(storage.Object, storage.Object) bool {
	return func(object1 storage.Object, object2 storage.Object) bool {
		backupName1 := DeduceBackupName(object1)
		if backupName1 == "" {
			// we can't compare non-backup storage objects (probably WAL segments) by start time,
			// so use the segment number comparator instead
			return segmentNoLess(object1, object2)
		}
		backupName2 := DeduceBackupName(object2)
		if backupName2 == "" {
			return segmentNoLess(object1, object2)
		}

		startTime1, ok := startTimeByBackupName[backupName1]
		if !ok {
			return false
		}
		startTime2, ok := startTimeByBackupName[backupName2]
		if !ok {
			return false
		}
		return startTime1.Before(startTime2)
	}
}

// getBackupStartTimeMap returns a map for a fast lookup of the backup start time by the backup name
func getBackupStartTimeMap(ctx context.Context, folder storage.Folder, backups []storage.Object) (map[string]time.Time, error) {
	backupTimes := internal.GetBackupTimeSlices(backups)
	startTimeByBackupName := make(map[string]time.Time, len(backups))

	for _, backupTime := range backupTimes {
		backupDetails, err := GetBackupDetails(ctx, folder.GetSubFolder(utility.BaseBackupPath), backupTime)
		if err != nil {
			return nil, errors.Wrapf(err, "Failed to get metadata of backup %s",
				backupTime.BackupName)
		}
		startTimeByBackupName[backupDetails.BackupName] = backupDetails.StartTime
	}
	return startTimeByBackupName, nil
}

func segmentNoLess(object1 storage.Object, object2 storage.Object) bool {
	_, segmentNumber1, ok := TryFetchTimelineAndLogSegNo(object1.GetName())
	if !ok {
		return false
	}
	_, segmentNumber2, ok := TryFetchTimelineAndLogSegNo(object2.GetName())
	if !ok {
		return false
	}
	return segmentNumber1 < segmentNumber2
}

func timelineAndSegmentNoLess(object1 storage.Object, object2 storage.Object) bool {
	tl1, segNo1, ok := TryFetchTimelineAndLogSegNo(object1.GetName())
	if !ok {
		return false
	}
	tl2, segNo2, ok := TryFetchTimelineAndLogSegNo(object2.GetName())
	if !ok {
		return false
	}
	return tl1 < tl2 || tl1 == tl2 && segNo1 < segNo2
}

func getIncrementInfo(ctx context.Context, folder storage.Folder, object storage.Object, storageName string) (string, string, bool, error) {
	backup, err := NewBackupInStorage(ctx, folder.GetSubFolder(utility.BaseBackupPath), DeduceBackupName(object), storageName)
	if err != nil {
		return "", "", true, err
	}
	sentinel, err := backup.GetSentinel(ctx)
	if err != nil {
		return "", "", true, err
	}
	if err := internal.ValidateDeletionIncrement(backup.Name, sentinel.IncrementFrom, sentinel.IncrementFullName,
		sentinel.IncrementCount, sentinel.IncrementFromLSN != nil, true); err != nil {
		return "", "", false, err
	}
	if !sentinel.IsIncremental() {
		return "", "", true, nil
	}

	return *sentinel.IncrementFullName, *sentinel.IncrementFrom, false, nil
}

// HandleDeleteGarbage delete outdated WAL archives and leftover backup files
func (dh *DeleteHandler) HandleDeleteGarbage(ctx context.Context, args []string, confirm bool, deleteWithoutBackups bool) error {
	predicate := ExtractDeleteGarbagePredicate(args)
	folderFilter := func(string) bool { return true }
	backupSelector := internal.NewOldestNonPermanentSelector(NewGenericMetaFetcher())
	oldestBackup, err := backupSelector.Select(ctx, dh.Folder)
	if err != nil {
		if _, ok := err.(internal.NoBackupsFoundError); ok {
			tracelog.InfoLogger.Println("Couldn't find any non-permanent backups in storage.")
			if deleteWithoutBackups {
				tracelog.InfoLogger.Println("Will delete garbage anyway.")
				return dh.DeleteWhere(ctx, confirm, predicate, folderFilter)
			}
			tracelog.InfoLogger.Println("Not doing anything.")
			return nil
		}
		return err
	}

	target, err := dh.FindTargetByName(oldestBackup.Name)
	if err != nil {
		return err
	}

	// Objects are compared by name, and after pg_upgrade the new cluster starts again from timeline 1.
	// So a newer backup can precede the oldest one, and it must be kept with everything that follows it.
	firstBackup := dh.FirstNonPermanentBackup(target)
	isGarbage := func(object storage.Object) bool {
		return predicate(object) && timelineAndSegmentNoLess(object, firstBackup)
	}

	return dh.DeleteBeforeTargetWhere(ctx, target, confirm, isGarbage, folderFilter)
}

// IsGarbageWALSegment restricts Object Lock deferral to complete WAL segment files.
func IsGarbageWALSegment(obj storage.Object) bool {
	name, ok := strings.CutPrefix(obj.GetName(), utility.WalPath)
	if !ok || strings.Contains(obj.GetAdditionalInfo(), "DELETE") {
		return false
	}
	segment, ext, compressed := strings.Cut(name, ".")
	if compressed && (ext == "" || strings.Contains(ext, ".") || compression.FindDecompressor(ext) == nil) {
		return false
	}
	return isWalFilename(segment)
}

// ExtractDeleteGarbagePredicate extracts delete modifier the "delete garbage" command
func ExtractDeleteGarbagePredicate(args []string) func(storage.Object) bool {
	switch {
	case len(args) == 1 && args[0] == DeleteGarbageArchivesModifier:
		tracelog.InfoLogger.Printf("Archive-only mode selected. Will remove only outdated WAL files.")
		return storagePrefixFilter(utility.WalPath)
	case len(args) == 1 && args[0] == DeleteGarbageBackupsModifier:
		tracelog.InfoLogger.Printf("Backups-only mode selected. Will remove only leftover backup files.")
		return storagePrefixFilter(utility.BaseBackupPath)
	default:
		tracelog.InfoLogger.Printf("Running in default mode. Will remove outdated WAL files and leftover backup files.")
		return func(storage.Object) bool { return true }
	}
}

func storagePrefixFilter(prefix string) func(storage.Object) bool {
	return func(object storage.Object) bool {
		return strings.HasPrefix(object.GetName(), prefix)
	}
}
