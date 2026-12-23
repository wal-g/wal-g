package ao

import (
	"context"
	"encoding/hex"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/crypto"
	"github.com/wal-g/wal-g/internal/fsutil"
	"github.com/wal-g/wal-g/internal/ioextensions"
	"github.com/wal-g/wal-g/internal/limiters"
	"github.com/wal-g/wal-g/internal/walparser"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
	"github.com/zeebo/xxh3"
)

type StorageUploader struct {
	uploader      internal.Uploader
	baseAoFiles   BackupFiles
	meta          *FilesMetadataDTO
	metaMutex     sync.Mutex
	crypter       crypto.Crypter
	bundleFiles   internal.BundleFiles
	isIncremental bool
	// minimal age to use the AO/AOCS file deduplication
	deduplicationMinAge time.Time
	// unique identifier of the new AO/AOCS segments created by this uploader
	newAoSegFilesID string
}

func NewStorageUploader(uploader internal.Uploader, baseAoFiles BackupFiles,
	crypter crypto.Crypter, files internal.BundleFiles, isIncremental bool, deduplicationAgeLimit time.Duration,
	newAoSegFilesID string) *StorageUploader {
	// Separate uploader for AO/AOCS relfiles, with a size counter of its own: cloning would share
	// the counter of the backup uploader, and WAL-G does not count these files in the backup size.
	//
	// No compressor: AO/AOCS segment files are already compressed in most cases.
	// TODO: lookup the compression details for each relation and compress it when compression is turned off
	aoSegUploader := internal.NewRegularUploader(nil, uploader.Folder())

	return &StorageUploader{
		uploader:            aoSegUploader,
		baseAoFiles:         baseAoFiles,
		meta:                NewFilesMetadataDTO(),
		crypter:             crypter,
		bundleFiles:         files,
		isIncremental:       isIncremental,
		deduplicationMinAge: time.Now().Add(-deduplicationAgeLimit),
		newAoSegFilesID:     newAoSegFilesID,
	}
}

func (u *StorageUploader) AddFile(ctx context.Context,
	cfi *internal.ComposeFileInfo, aoMeta RelFileMetadata, location *walparser.BlockLocation) error {
	err := u.addFile(ctx, cfi, aoMeta, location)
	switch err.(type) {
	case internal.FileNotExistError:
		// File was deleted before opening.
		// We should ignore file here as if it did not exist.
		tracelog.WarningLogger.Println(err)
		return nil
	}

	return err
}

func (u *StorageUploader) addFile(ctx context.Context,
	cfi *internal.ComposeFileInfo, aoMeta RelFileMetadata, location *walparser.BlockLocation) error {
	remoteFile, ok := u.baseAoFiles[cfi.Header.Name]
	if !ok {
		tracelog.DebugLogger.Printf("%s: no base file in storage, will perform a regular upload", cfi.Header.Name)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	if remoteFile.InitialUploadTS.Before(u.deduplicationMinAge) {
		tracelog.DebugLogger.Printf("%s: deduplication age limit passed (initial upload time: %s), will perform a regular upload",
			cfi.Header.Name, remoteFile.InitialUploadTS)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	if !u.isIncremental && remoteFile.IsIncremented {
		tracelog.DebugLogger.Printf("%s: backup isIncremental: %t, remote file isIncremented: %t, will perform a regular upload",
			cfi.Header.Name, u.isIncremental, remoteFile.IsIncremented)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	if aoMeta.modCount != remoteFile.ModCount {
		if !u.isIncremental || aoMeta.modCount == 0 {
			tracelog.DebugLogger.Printf("%s: isIncremental: %t, modCount: %d, will perform a regular upload",
				cfi.Header.Name, u.isIncremental, aoMeta.modCount)
			return u.regularAoUpload(ctx, cfi, aoMeta, location)
		}

		if aoMeta.eof <= remoteFile.EOF {
			tracelog.InfoLogger.Printf(
				"%s: less or equal EOF %d, but local modcount %d is different from the remote %d, will perform a regular upload",
				cfi.Header.Name, aoMeta.eof, aoMeta.modCount, remoteFile.ModCount)
			return u.regularAoUpload(ctx, cfi, aoMeta, location)
		}

		checksum, shouldIncrement, err := validateFileChecksum(ctx, cfi.Path, remoteFile.EOF, aoMeta.eof, remoteFile.Checksum)
		if err != nil || !shouldIncrement {
			tracelog.InfoLogger.Println("After checksum check will perform regular upload")
			return u.regularAoUpload(ctx, cfi, aoMeta, location)
		}

		tracelog.DebugLogger.Printf(
			"%s: EOF (local %d, remote %d), ModCount (local %d, remote %d), will perform an incremental upload",
			cfi.Header.Name, aoMeta.eof, remoteFile.EOF, aoMeta.modCount, remoteFile.ModCount)

		err = u.incrementalAoUpload(ctx, remoteFile.StoragePath, cfi, aoMeta, remoteFile.EOF, remoteFile.InitialUploadTS, checksum)
		if err == nil {
			return nil
		}

		tracelog.WarningLogger.Printf("%s: incremental upload failed, will perform a regular upload: %v",
			cfi.Header.Name, err)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	if aoMeta.eof != remoteFile.EOF {
		tracelog.WarningLogger.Printf(
			"%s: equal modcount %d, but local EOF %d is different from the remote %d, will perform a regular upload",
			cfi.Header.Name, aoMeta.modCount, aoMeta.eof, remoteFile.EOF)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	// Compaction can reuse a segment with different contents but the same EOF and modcount.
	if remoteFile.MTime.IsZero() || !cfi.FileInfo.ModTime().Equal(remoteFile.MTime) {
		tracelog.DebugLogger.Printf(
			"%s: local mtime %s differs from remote mtime %s or remote mtime is missing, will perform a regular upload",
			cfi.Header.Name, cfi.FileInfo.ModTime(), remoteFile.MTime)
		return u.regularAoUpload(ctx, cfi, aoMeta, location)
	}

	tracelog.DebugLogger.Printf(
		"%s: ModCount %d, EOF %d, MTime %s match the remote file %s, will skip this file",
		cfi.Header.Name, remoteFile.ModCount, remoteFile.EOF, remoteFile.MTime, remoteFile.StoragePath)
	return u.skipAoUpload(ctx, cfi, aoMeta, remoteFile)
}

func validateFileChecksum(ctx context.Context, path string, oldEOF int64, curEOF int64, previousChecksum string) (string, bool, error) {
	checksum, err := getCheckSum(ctx, path, oldEOF)
	if err != nil {
		tracelog.InfoLogger.Printf("failed to count checksum for file %s with error: %v", path, err)
		return "", false, err
	}
	if checksum != previousChecksum || previousChecksum == "" {
		tracelog.InfoLogger.Printf("%s: remote file has different checksum from local. Previous: %s Local: %s", path, previousChecksum, checksum)
		return "", false, nil
	}

	newChecksum, err := getCheckSum(ctx, path, curEOF)
	if err != nil {
		tracelog.InfoLogger.Printf("failed to count new checksum for file %s with error: %v", path, err)
		return "", false, err
	}
	return newChecksum, true, nil
}

func (u *StorageUploader) addAoFileMetadata(
	cfi *internal.ComposeFileInfo, storageKey string, aoMeta RelFileMetadata, isSkipped, isIncremented bool,
	initialUplTS time.Time, checksum string) {
	u.metaMutex.Lock()
	u.meta.addFile(cfi.Header.Name, storageKey, cfi.FileInfo.ModTime(),
		initialUplTS, aoMeta, cfi.Header.Mode, isSkipped, isIncremented, checksum)
	u.metaMutex.Unlock()
}

func (u *StorageUploader) GetFiles() *FilesMetadataDTO {
	return u.meta
}

// UploadedDataSize is the volume this backup pushed to the shared aosegments/ storage, as counted
// by the uploader after compression and encryption. Files reused from an older backup via
// deduplication never reach the uploader, so they are not counted.
func (u *StorageUploader) UploadedDataSize() (int64, error) {
	return u.uploader.UploadedDataSize()
}

func (u *StorageUploader) skipAoUpload(ctx context.Context, cfi *internal.ComposeFileInfo, aoMeta RelFileMetadata,
	remoteFile *BackupFileDesc) error {
	storageKey := remoteFile.StoragePath
	if err := u.extendChainRetention(ctx, storageKey); err != nil {
		tracelog.WarningLogger.Printf("%s: %v", cfi.Header.Name, err)
		return err
	}
	u.addAoFileMetadata(cfi, storageKey, aoMeta, true, remoteFile.IsIncremented, remoteFile.InitialUploadTS, remoteFile.Checksum)
	u.bundleFiles.AddSkippedFile(cfi.Header, cfi.FileInfo)
	tracelog.DebugLogger.Printf("Skipping %s AO relfile (already exists in storage as %s)", cfi.Path, storageKey)
	return nil
}

// Reverse makeDeltaFileStorageKey to reach the full file without listing storage.
func (u *StorageUploader) extendChainRetention(ctx context.Context, key string) error {
	for {
		objectPath := path.Join(StoragePath, key)
		if err := storage.ExtendRetention(ctx, u.uploader.Folder(), objectPath); err != nil {
			return errors.Wrapf(err, "failed to extend retention for AO object %q", objectPath)
		}
		i := strings.LastIndex(key, DeltaDelimiter)
		if i < 0 {
			return nil
		}
		key = key[:i] + KeySuffix
	}
}

func getCheckSum(ctx context.Context, filePath string, eof int64) (string, error) {
	file, err := fsutil.OpenReadOnlyMayBeDirectIO(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", internal.NewFileNotExistError(filePath)
		}
		return "", errors.Wrapf(err, "failed to open file '%s'\n", filePath)
	}
	defer file.Close()
	diskLimitedFileReader := limiters.NewDiskLimitReader(ctx, file)

	hasher := xxh3.New128()
	if _, err = io.CopyN(hasher, diskLimitedFileReader, eof); err != nil {
		return "", err
	}
	checksum := hex.EncodeToString(hasher.Sum(nil))
	return checksum, nil
}

func (u *StorageUploader) regularAoUpload(ctx context.Context,
	cfi *internal.ComposeFileInfo, aoMeta RelFileMetadata, location *walparser.BlockLocation) error {
	storageKey := makeFileStorageKey(aoMeta.relNameMd5, aoMeta.modCount, location, u.newAoSegFilesID)
	tracelog.DebugLogger.Printf("Uploading %s AO relfile to %s", cfi.Path, storageKey)
	fileReadCloser, err := internal.StartReadingFile(ctx, cfi.Header, cfi.FileInfo, cfi.Path)
	if err != nil {
		return err
	}

	defer fileReadCloser.Close()

	// Compute checksum while streaming the file to storage — zero extra I/O.
	// The hash is fed by a TeeReader that sits between the file reader and the
	// compressor/encryptor, so every byte is hashed exactly once as it is read.
	hasher := xxh3.New128()
	hashingReader := io.TeeReader(fileReadCloser, ioextensions.NewLimitedWriter(hasher, aoMeta.eof))

	if err = u.upload(ctx, hashingReader, storageKey); err != nil {
		return err
	}

	checksum := hex.EncodeToString(hasher.Sum(nil))
	u.addAoFileMetadata(cfi, storageKey, aoMeta, false, false, time.Now(), checksum)
	u.bundleFiles.AddFile(cfi.Header, cfi.FileInfo, false)
	return nil
}

func (u *StorageUploader) incrementalAoUpload(ctx context.Context,
	baseFileStorageKey string,
	cfi *internal.ComposeFileInfo, aoMeta RelFileMetadata, baseFileEOF int64, initialUploadTS time.Time, checksum string) error {
	if err := u.extendChainRetention(ctx, baseFileStorageKey); err != nil {
		return err
	}
	storageKey := makeDeltaFileStorageKey(baseFileStorageKey, aoMeta.modCount)
	tracelog.DebugLogger.Printf("Uploading %s AO relfile delta to %s", cfi.Path, storageKey)

	file, err := internal.StartReadingFile(ctx, cfi.Header, cfi.FileInfo, cfi.Path)
	if err != nil {
		return err
	}
	defer utility.LoggedClose(file, "")

	incrementalReader, err := NewIncrementalPageReader(ctx, file, aoMeta.eof, baseFileEOF)
	if err != nil {
		return err
	}
	defer incrementalReader.Close()

	if err = u.upload(ctx, incrementalReader, storageKey); err != nil {
		return err
	}

	u.addAoFileMetadata(cfi, storageKey, aoMeta, false, true, initialUploadTS, checksum)
	u.bundleFiles.AddFile(cfi.Header, cfi.FileInfo, true)
	return nil
}

func (u *StorageUploader) upload(ctx context.Context, reader io.Reader, storageKey string) error {
	uploadContents := internal.CompressAndEncrypt(ctx, reader, u.uploader.Compression(), u.crypter)
	uploadPath := path.Join(StoragePath, storageKey)
	return u.uploader.Upload(ctx, uploadPath, uploadContents)
}
