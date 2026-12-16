package internal

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"io"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

// region errors
type SentinelMarshallingError struct {
	error
}

func NewSentinelMarshallingError(sentinelName string, err error) SentinelMarshallingError {
	return SentinelMarshallingError{errors.Wrapf(err, "Failed to marshall sentinel file: '%s'", sentinelName)}
}

func (err SentinelMarshallingError) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

//endregion

// Backup provides basic functionality to fetch backup-related information from storages.
//
// WAL-G stores information about single backup in the following files:
//
// Sentinel file - contains useful information, such as backup start time, backup size, etc.
// see FetchSentinel, UploadSentinel
//
// Metadata file (only in Postgres) - Postgres sentinel files can be quite large (> 1GB),
// so the metadata file is useful for the quick fetch of backup-related information.
// see FetchMetadata, UploadMetadata
//
// Metadata file (only for MySQL) - stores information about backup format.
// WAL-G uses it to understand how to handle backup files during restore operations.
//
// All files of the backup must be stored in a single storage.
type Backup struct {
	Name string
	// base backup folder or catchup backup folder
	Folder storage.Folder
}

func NewBackup(folder storage.Folder, name string) (Backup, error) {
	err := multistorage.EnsureSingleStorageIsUsed(folder)
	if err != nil {
		return Backup{}, fmt.Errorf("create backup %s: %w", name, err)
	}
	return Backup{
		Name:   name,
		Folder: folder,
	}, nil
}

func NewBackupInStorage(ctx context.Context, folder storage.Folder, name, storage string) (Backup, error) {
	folder, err := multistorage.UseSpecificStorage(ctx, storage, folder)
	if err != nil {
		return Backup{}, fmt.Errorf("create backup %s in storage %s: %w", name, storage, err)
	}
	return Backup{
		Name:   name,
		Folder: folder,
	}, nil
}

// getStopSentinelPath returns sentinel path.
func (backup *Backup) getStopSentinelPath() string {
	return SentinelNameFromBackup(backup.Name)
}

func (backup *Backup) getMetadataPath() string {
	return backup.Name + "/" + utility.MetadataFileName
}

func (backup *Backup) GetTarPartitionFolder() storage.Folder {
	return backup.Folder.GetSubFolder(backup.Name + TarPartitionFolderName)
}

// SentinelExists checks that the sentinel file of the specified backup exists.
func (backup *Backup) SentinelExists(ctx context.Context) (bool, error) {
	return backup.Folder.Exists(ctx, backup.getStopSentinelPath())
}

func (backup *Backup) FetchSentinel(ctx context.Context, sentinelDto interface{}) error {
	return FetchDto(ctx, backup.Folder, sentinelDto, backup.getStopSentinelPath())
}

func (backup *Backup) FetchMetadata(ctx context.Context, metadataDto interface{}) error {
	return FetchDto(ctx, backup.Folder, metadataDto, backup.getMetadataPath())
}

func (backup *Backup) UploadMetadata(ctx context.Context, metadataDto interface{}) error {
	return UploadDto(ctx, backup.Folder, metadataDto, backup.getMetadataPath())
}

func (backup *Backup) UploadSentinel(ctx context.Context, sentinelDto interface{}) error {
	return UploadDto(ctx, backup.Folder, sentinelDto, backup.getStopSentinelPath())
}

// FetchDto gets data from path and de-serializes it to given object
func FetchDto(ctx context.Context, folder storage.Folder, dto interface{}, path string) error {
	backupReaderMaker := NewStorageReaderMaker(folder, path)
	reader, err := backupReaderMaker.Reader(ctx)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(reader, fmt.Sprintf("failed to close reader for %s", path))
	return errors.Wrap(jsonv2.UnmarshalRead(reader, dto, json.DefaultOptionsV1()), fmt.Sprintf("failed to fetch dto from %s", path))
}

// UploadDto serializes given object to JSON and puts it to path
func UploadDto(ctx context.Context, folder storage.Folder, dto interface{}, path string) error {
	r, w := io.Pipe()
	go func() {
		_ = w.CloseWithError(jsonv2.MarshalWrite(w, dto, json.DefaultOptionsV1()))
	}()
	ctx = storage.WithMetadataStorageClass(ctx)
	return folder.PutObject(ctx, path, r)
}

func (backup *Backup) CheckExistence(ctx context.Context) (bool, error) {
	exists, err := backup.SentinelExists(ctx)
	if err != nil {
		return false, errors.Wrap(err, "failed to check if backup sentinel exists")
	}
	return exists, nil
}

// AssureExists is similar to CheckExistence, but returns
// an error in two cases:
// 1. Backup does not exist
// 2. Failed to check if backup exist
func (backup *Backup) AssureExists(ctx context.Context) error {
	exists, err := backup.CheckExistence(ctx)
	if err != nil {
		return err
	}
	if !exists {
		return NewBackupNonExistenceError(backup.Name)
	}
	return nil
}

func (backup *Backup) GetStorageName() string {
	return multistorage.UsedStorages(backup.Folder)[0]
}

func UploadMetadata(ctx context.Context, uploader Uploader, metadataDto interface{}, backupName string) error {
	metadataName := MetadataNameFromBackup(backupName)
	return UploadDto(ctx, uploader.Folder(), metadataDto, metadataName)
}

func UploadSentinel(ctx context.Context, uploader Uploader, sentinelDto interface{}, backupName string) error {
	sentinelName := SentinelNameFromBackup(backupName)
	return UploadDto(ctx, uploader.Folder(), sentinelDto, sentinelName)
}

type ErrWaiter interface {
	Wait() error
}

// MetaConstructor - interface that helps with building meta-info about backup and generate MetaInfo
// see MongoMetaConstructor
// see RedisMetaConstructor
type MetaConstructor interface {
	Init(ctx context.Context) error
	Finalize(ctx context.Context, backupName string) error
	MetaInfo() interface{}
}
