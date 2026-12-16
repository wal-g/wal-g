package internal

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

type NoBackupsFoundError struct {
	error
}

type TimedBackup interface {
	Name() string
	StartTime() time.Time
	IsPermanent() bool
}

func SortTimedBackup(backups []TimedBackup) {
	slices.SortFunc(backups, func(a, b TimedBackup) int {
		return b.StartTime().Compare(a.StartTime())
	})
}

func NewNoBackupsFoundError() NoBackupsFoundError {
	return NoBackupsFoundError{errors.New("No backups found")}
}

func FilterOutNoBackupFoundError(err error, json bool) error {
	if _, isNoBackupsErr := err.(NoBackupsFoundError); isNoBackupsErr {
		// Having zero backups is not an error that should be handled in most cases.
		if !json {
			tracelog.InfoLogger.Println("No backups found")
		}
		return nil
	}
	return err
}

func (err NoBackupsFoundError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

func GetBackupByName(ctx context.Context, backupName, subfolder string, folder storage.Folder) (backup Backup, err error) {
	return BackupOrder(SortBackupTimeSlices).byName(ctx, backupName, folder.GetSubFolder(subfolder))
}

type BackupOrder func([]BackupTime)

func (order BackupOrder) Select(ctx context.Context, root storage.Folder) (Backup, error) {
	return order.latest(ctx, root.GetSubFolder(utility.BaseBackupPath))
}

func (order BackupOrder) ByName(ctx context.Context, name string, root storage.Folder) (Backup, error) {
	return order.byName(ctx, name, root.GetSubFolder(utility.BaseBackupPath))
}

func (order BackupOrder) byName(ctx context.Context, name string, base storage.Folder) (Backup, error) {
	if name == LatestString {
		return order.latest(ctx, base)
	}
	return GetSpecificBackup(ctx, base, name)
}

func GetLatestBackup(ctx context.Context, folder storage.Folder) (backup Backup, err error) {
	return BackupOrder(SortBackupTimeSlices).latest(ctx, folder)
}

func (order BackupOrder) latest(ctx context.Context, folder storage.Folder) (Backup, error) {
	backupTimes, err := GetBackups(ctx, folder)
	if err != nil {
		return Backup{}, err
	}
	order(backupTimes)

	latest := backupTimes[len(backupTimes)-1]
	tracelog.InfoLogger.Printf("LATEST backup is: '%s'\n", latest.BackupName)

	return NewBackupInStorage(ctx, folder, latest.BackupName, latest.StorageName)
}

func GetSpecificBackup(ctx context.Context, folder storage.Folder, name string) (Backup, error) {
	sentinelName := SentinelNameFromBackup(name)
	exists, storageName, err := multistorage.Exists(ctx, folder, sentinelName)
	if err != nil {
		return Backup{}, fmt.Errorf("checking sentinel file %q for existence: %w", sentinelName, err)
	}
	if !exists {
		return Backup{}, NewBackupNonExistenceError(name)
	}
	return NewBackupInStorage(ctx, folder, name, storageName)
}

func GetBackupSentinelObjects(ctx context.Context, folder storage.Folder) ([]storage.Object, error) {
	objects, _, err := folder.GetSubFolder(utility.BaseBackupPath).ListFolder(ctx)
	if err != nil {
		return nil, err
	}
	sentinelObjects := make([]storage.Object, 0, len(objects))
	for _, object := range objects {
		if !strings.HasSuffix(object.GetName(), utility.SentinelSuffix) {
			continue
		}
		sentinelObjects = append(sentinelObjects, object)
	}

	return sentinelObjects, nil
}

// GetBackups receives all backup descriptions from the folder.
func GetBackups(ctx context.Context, folder storage.Folder) (backups []BackupTime, err error) {
	backupObjects, _, err := folder.ListFolder(ctx)
	if err != nil {
		return nil, err
	}

	backups = GetBackupTimeSlices(backupObjects)

	count := len(backups)
	if count == 0 {
		return nil, NewNoBackupsFoundError()
	}
	return
}

func GetBackupsAndGarbage(ctx context.Context, folder storage.Folder) (backups []BackupTime, garbage []string, err error) {
	backupObjects, subFolders, err := folder.ListFolder(ctx)
	if err != nil {
		return nil, nil, err
	}

	backupTimes := GetBackupTimeSlices(backupObjects)
	garbage = GetGarbageFromPrefix(subFolders, backupTimes)

	return backupTimes, garbage, nil
}

func GetBackupTimeSlices(backupObjects []storage.Object) []BackupTime {
	backupTimes := make([]BackupTime, 0)
	for _, object := range backupObjects {
		key := object.GetName()
		if !strings.HasSuffix(key, utility.SentinelSuffix) {
			continue
		}
		storageName := multistorage.GetStorage(object)
		modTime := object.GetLastModified()
		backupName := strings.TrimSuffix(path.Base(key), utility.SentinelSuffix)
		backupTimes = append(backupTimes, BackupTime{backupName, modTime,
			utility.StripWalFileName(key), storageName})
	}
	return backupTimes
}

func SortBackupTimeSlices(backupTimes []BackupTime) {
	slices.SortStableFunc(backupTimes, func(a, b BackupTime) int {
		return a.Time.Compare(b.Time)
	})
}

func SortBackupsByNameTime(backups []BackupTime) {
	times := make(map[BackupTime]time.Time, len(backups))
	for _, b := range backups {
		times[b] = b.Time
		if stamp, ok := utility.TryFetchTimeRFC3999(b.BackupName); ok {
			if t, err := time.Parse(utility.BackupTimeFormat, stamp); err == nil {
				times[b] = t
			}
		}
	}
	slices.SortStableFunc(backups, func(a, b BackupTime) int {
		if cmp := times[a].Compare(times[b]); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.BackupName, b.BackupName)
	})
}

func GetGarbageFromPrefix(folders []storage.Folder, nonGarbage []BackupTime) []string {
	garbage := make([]string, 0)
	var keyFilter = make(map[string]string)
	for _, k := range nonGarbage {
		keyFilter[k.BackupName] = k.BackupName
	}
	for _, folder := range folders {
		backupName := utility.StripPrefixName(folder.GetPath())
		if _, ok := keyFilter[backupName]; ok {
			continue
		}
		garbage = append(garbage, backupName)
	}
	return garbage
}

func SentinelNameFromBackup(backupName string) string {
	return backupName + utility.SentinelSuffix
}

func MetadataNameFromBackup(backupName string) string {
	return backupName + "/" + utility.MetadataFileName
}

func StreamMetadataNameFromBackup(backupName string) string {
	return backupName + "/" + utility.StreamMetadataFileName
}

// UnwrapLatestModifier checks if LATEST is provided instead of BackupName
// if so, replaces it with the name of the latest backup
func UnwrapLatestModifier(ctx context.Context, backupName string, folder storage.Folder) (string, error) {
	if backupName != LatestString {
		return backupName, nil
	}

	latest, err := GetLatestBackup(ctx, folder)
	if err != nil {
		return "", err
	}
	tracelog.InfoLogger.Printf("LATEST backup is: '%s'\n", latest)
	return latest.Name, nil
}

func FolderSize(ctx context.Context, folder storage.Folder, path string) (int64, error) {
	dataObjects, _, err := folder.GetSubFolder(path).ListFolder(ctx)
	if err != nil {
		return 0, err
	}
	var size int64
	for _, obj := range dataObjects {
		size += obj.GetSize()
	}
	return size, nil
}

// SplitPurgingBackups partitions backups to delete and retain, if no retains policy than retain all backups
func SplitPurgingBackups(backups []TimedBackup,
	retainCount *int,
	retainAfter *time.Time) (purge, retain map[string]bool, err error) {
	retain = make(map[string]bool)
	purge = make(map[string]bool)
	retainAll := retainCount == nil && retainAfter == nil
	retainedCount := 0
	for i := range backups {
		backup := backups[i]
		if backup.IsPermanent() {
			tracelog.DebugLogger.Printf("Preserving backup due to keep permanent policy: %s", backup.Name())
			retain[backup.Name()] = true
			continue
		}

		if retainAll {
			tracelog.DebugLogger.Printf("Preserving backup due to an unspecified policy: %s", backup.Name())
			retain[backup.Name()] = true
			continue
		}

		if retainCount != nil && retainedCount < *retainCount { // TODO: fix condition, use func args
			retainedCount++
			tracelog.DebugLogger.Printf("Preserving backup due to retain count policy [%d/%d]: %s",
				retainedCount, *retainCount, backup.Name())
			retain[backup.Name()] = true
			continue
		}

		if retainAfter != nil && backup.StartTime().After(*retainAfter) { // TODO: fix condition, use func args
			tracelog.DebugLogger.Printf("Preserving backup due to retain time policy: %s", backup.Name())
			retain[backup.Name()] = true
			continue
		}
		purge[backup.Name()] = true
	}
	return purge, retain, nil
}

// DeleteGarbage purges given garbage keys
func DeleteGarbage(ctx context.Context, folder storage.Folder, garbage []string) error {
	var objects []storage.Object
	for _, prefix := range garbage {
		garbageObjects, err := storage.ListFolderRecursively(ctx, folder.GetSubFolder(prefix))
		if err != nil {
			return err
		}
		for _, obj := range garbageObjects {
			objects = append(objects, storage.NewLocalObjectWithVersion(
				path.Join(prefix, obj.GetName()),
				obj.GetLastModified(),
				obj.GetSize(),
				obj.GetVersionID(),
				obj.GetAdditionalInfo()),
			)
		}
	}
	tracelog.DebugLogger.Printf("Garbage keys will be deleted: %+v\n", objects)
	return folder.DeleteObjects(ctx, objects)
}

// DeleteBackups purges given backups files
// TODO: extract BackupLayout abstraction and provide DataPath(), SentinelPath(), Exists() methods
func DeleteBackups(ctx context.Context, folder storage.Folder, backups []string) error {
	keys := make([]storage.Object, 0, len(backups)*2)
	for i := range backups {
		backupName := backups[i]
		keys = append(keys, storage.NewLocalObject(SentinelNameFromBackup(backupName), time.Time{}, 0))

		dataObjects, err := storage.ListFolderRecursively(ctx, folder.GetSubFolder(backupName))
		if err != nil {
			return err
		}
		for _, obj := range dataObjects {
			keys = append(keys, storage.NewLocalObjectWithVersion(path.Join(backupName, obj.GetName()),
				obj.GetLastModified(), obj.GetSize(), obj.GetVersionID(), obj.GetAdditionalInfo()))
		}
	}

	tracelog.DebugLogger.Printf("Backup keys will be deleted: %+v\n", keys)
	if err := deleteObjectsPhased(ctx, folder, keys); err != nil {
		return err
	}
	return nil
}
