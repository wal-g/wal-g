package greenplum

import (
	"context"

	"github.com/pkg/errors"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

type GenericMetaInteractor struct {
	GenericMetaFetcher
	GenericMetaSetter
}

func NewGenericMetaInteractor() GenericMetaInteractor {
	return GenericMetaInteractor{
		GenericMetaFetcher: NewGenericMetaFetcher(),
		GenericMetaSetter:  NewGenericMetaSetter(),
	}
}

type GenericMetaFetcher struct{}

func NewGenericMetaFetcher() GenericMetaFetcher {
	return GenericMetaFetcher{}
}

// TODO: Unit tests
func (mf GenericMetaFetcher) fetch(
	ctx context.Context,
	backupName string, backupFolder storage.Folder, specificStorage bool, storage string,
) (internal.GenericMetadata, error) {
	var backup internal.Backup
	var err error
	if specificStorage {
		backup, err = internal.NewBackupInStorage(ctx, backupFolder, backupName, storage)
	} else {
		backup, err = internal.NewBackup(backupFolder, backupName)
	}
	if err != nil {
		return internal.GenericMetadata{}, err
	}
	var sentinel BackupSentinelDto
	err = backup.FetchSentinel(ctx, &sentinel)
	if err != nil {
		return internal.GenericMetadata{}, err
	}

	return internal.GenericMetadata{
		BackupName:       backupName,
		UncompressedSize: sentinel.UncompressedSize,
		CompressedSize:   sentinel.CompressedSize,
		Hostname:         sentinel.Hostname,
		StartTime:        sentinel.StartTime,
		FinishTime:       sentinel.FinishTime,
		IsPermanent:      sentinel.IsPermanent,
		IncrementDetails: NewIncrementDetailsFetcher(ctx, backup),
		UserData:         sentinel.UserData,
	}, nil
}

func (mf GenericMetaFetcher) Fetch(ctx context.Context, backupName string, backupFolder storage.Folder) (internal.GenericMetadata, error) {
	return mf.fetch(ctx, backupName, backupFolder, false, "")
}

func (mf GenericMetaFetcher) FetchFromStorage(
	ctx context.Context, backupName string, backupFolder storage.Folder, storage string) (internal.GenericMetadata, error) {
	return mf.fetch(ctx, backupName, backupFolder, true, storage)
}

type GenericMetaSetter struct{}

func NewGenericMetaSetter() GenericMetaSetter {
	return GenericMetaSetter{}
}

// TODO: Unit tests
func (ms GenericMetaSetter) SetUserData(ctx context.Context, backupName string, backupFolder storage.Folder, userData interface{}) error {
	modifier := func(dto BackupSentinelDto) BackupSentinelDto {
		dto.UserData = userData
		return dto
	}
	return modifyBackupSentinel(ctx, backupName, backupFolder, modifier)
}

// TODO: Unit tests
func (ms GenericMetaSetter) SetIsPermanent(ctx context.Context, backupName string, backupFolder storage.Folder, isPermanent bool) error {
	modifier := func(dto BackupSentinelDto) BackupSentinelDto {
		dto.IsPermanent = isPermanent
		return dto
	}
	return modifyBackupSentinel(ctx, backupName, backupFolder, modifier)
}

func modifyBackupSentinel(ctx context.Context,
	backupName string, backupFolder storage.Folder, modifier func(BackupSentinelDto) BackupSentinelDto) error {
	backup, err := internal.NewBackup(backupFolder, backupName)
	if err != nil {
		return errors.Wrap(err, "failed to modify metadata")
	}
	var sentinel BackupSentinelDto
	err = backup.FetchSentinel(ctx, &sentinel)
	if err != nil {
		return errors.Wrap(err, "failed to fetch the existing backup metadata for modifying")
	}
	sentinel = modifier(sentinel)
	err = backup.UploadSentinel(ctx, sentinel)
	if err != nil {
		return errors.Wrap(err, "failed to upload the modified metadata to the storage")
	}
	return nil
}

type IncrementDetailsFetcher struct {
	ctx    context.Context //nolint:containedctx // IncrementDetails.Fetch interface method carries no ctx
	backup internal.Backup
}

func NewIncrementDetailsFetcher(ctx context.Context, backup internal.Backup) *IncrementDetailsFetcher {
	return &IncrementDetailsFetcher{ctx: ctx, backup: backup}
}

func (idf *IncrementDetailsFetcher) Fetch() (bool, internal.IncrementDetails, error) {
	var sentinel BackupSentinelDto

	err := idf.backup.FetchSentinel(idf.ctx, &sentinel)
	if err != nil {
		return false, internal.IncrementDetails{}, err
	}

	if !sentinel.IsIncremental() {
		return false, internal.IncrementDetails{}, nil
	}

	return true, internal.IncrementDetails{
		IncrementFrom:     *sentinel.IncrementFrom,
		IncrementFullName: *sentinel.IncrementFullName,
		IncrementCount:    *sentinel.IncrementCount,
	}, nil
}
