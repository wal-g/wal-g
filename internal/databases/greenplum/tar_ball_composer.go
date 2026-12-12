package greenplum

import (
	"archive/tar"
	"context"
	"fmt"
	"maps"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/spf13/viper"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/crypto"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/greenplum/pax"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"golang.org/x/sync/errgroup"
)

// workers will wait for the mtime second to end.
// In worst case workes will wait for next second for each file.
// So, increase queue size to reduce overall expected waiting time.
const fileBufferMultiplier = 10

type DeltaOptions struct {
	Heap bool
	AO   bool
}

type GpTarBallComposerMaker struct {
	relStorageMap    ao.RelFileStorageMap
	paxRelStorageMap pax.RelFileStorageMap
	bundleFiles      internal.BundleFiles
	TarFileSets      internal.TarFileSets
	uploader         internal.Uploader
	backupName       string
	delta            DeltaOptions
}

func NewGpTarBallComposerMaker(relStorageMap ao.RelFileStorageMap, paxRelStorageMap pax.RelFileStorageMap,
	uploader internal.Uploader, backupName string, delta DeltaOptions,
) (*GpTarBallComposerMaker, error) {
	return &GpTarBallComposerMaker{
		relStorageMap:    relStorageMap,
		paxRelStorageMap: paxRelStorageMap,
		bundleFiles:      &internal.RegularBundleFiles{},
		TarFileSets:      internal.NewRegularTarFileSets(),
		uploader:         uploader,
		backupName:       backupName,
		delta:            delta,
	}, nil
}

// The PostgreSQL bundle uses the base file list both for mtime skips and for page deltas.
// Exclude disabled files before the directory walk, including AO files below the shared-storage threshold.
func (maker *GpTarBallComposerMaker) filterDeltaBaseFiles(files internal.BackupFileList) {
	if maker.delta.Heap && maker.delta.AO {
		return
	}
	maps.DeleteFunc(files, func(name string, _ internal.BackupFileDescription) bool {
		if isAO, _, _ := maker.relStorageMap.Lookup(name); isAO {
			return !maker.delta.AO
		}
		if maker.delta.Heap {
			return false
		}
		isPAX, _, _ := maker.paxRelStorageMap.Lookup(name)
		return !isPAX
	})
}

func (maker *GpTarBallComposerMaker) Make(ctx context.Context, bundle *postgres.Bundle) (internal.TarBallComposer, error) {
	// checksums verification is not supported in Greenplum (yet)
	// TODO: Add support for checksum verification
	// GPDB 6 and Cloudberry store the same split LSN in page layout version 14.
	filePackerOptions := postgres.NewTarBallFilePackerOptions(false, false, false).WithAdditionalPageLayoutVersion(14)

	baseFiles, err := maker.loadBaseFiles(ctx, bundle.IncrementFromName)
	if err != nil {
		return nil, err
	}

	maker.filterDeltaBaseFiles(bundle.IncrementFromFiles)
	filePacker := postgres.NewTarBallFilePacker(bundle.DeltaMap, bundle.IncrementFromLsn, maker.bundleFiles, filePackerOptions)
	aoDedupAgeLimit, err := conf.GetDurationSetting(conf.GPAoDeduplicationAgeLimit)
	if err != nil {
		return nil, err
	}

	now := time.Now().UnixNano()
	newAoSegFilesID := strconv.FormatInt(now, 10)
	incrementAO := maker.delta.AO && bundle.IncrementFromName != ""
	aoStorageUploader := ao.NewStorageUploader(
		maker.uploader, baseFiles, bundle.Crypter, maker.bundleFiles, incrementAO, aoDedupAgeLimit, newAoSegFilesID)

	basePaxFiles, err := maker.loadBasePaxFiles(ctx, bundle.IncrementFromName)
	if err != nil {
		return nil, err
	}
	paxDedupAgeLimit, err := conf.GetDurationSetting(conf.GPPaxDeduplicationAgeLimit)
	if err != nil {
		return nil, err
	}
	newPaxFilesID := strconv.FormatInt(now, 10)
	paxStorageUploader := pax.NewStorageUploader(
		maker.uploader, basePaxFiles, bundle.Crypter, maker.bundleFiles, paxDedupAgeLimit, newPaxFilesID)

	return NewGpTarBallComposer(
		ctx,
		bundle.TarBallQueue,
		bundle.Crypter,
		maker.relStorageMap,
		maker.paxRelStorageMap,
		maker.bundleFiles,
		filePacker,
		aoStorageUploader,
		paxStorageUploader,
		maker.TarFileSets,
		maker.uploader,
		maker.backupName,
	)
}

func (maker *GpTarBallComposerMaker) loadBasePaxFiles(ctx context.Context, incrementFromName string) (pax.BackupFiles, error) {
	var base SegBackup
	if incrementFromName != "" {
		folder := maker.uploader.Folder()
		stor, err := multistorage.UsedStorage(folder)
		if err != nil {
			return nil, err
		}
		base, err = NewSegBackup(ctx, folder, incrementFromName, stor)
		if err != nil {
			return nil, err
		}
	} else {
		backup, err := internal.GetLatestBackup(ctx, maker.uploader.Folder())
		if err != nil {
			if _, ok := err.(internal.NoBackupsFoundError); ok {
				tracelog.InfoLogger.Println("No previous backup, leaving the base PAX files empty.")
				return pax.BackupFiles{}, nil
			}
			return nil, err
		}
		stor, err := multistorage.UsedStorage(backup.Folder)
		if err != nil {
			return nil, err
		}
		base, err = NewSegBackup(ctx, maker.uploader.Folder(), backup.Name, stor)
		if err != nil {
			return nil, err
		}
	}

	baseFilesMetadata, err := base.LoadPaxFilesMetadata(ctx)
	if err != nil {
		if _, ok := err.(storage.ObjectNotFoundError); !ok {
			return nil, fmt.Errorf("failed to fetch PAX files metadata for backup %s: %w", base.Name, err)
		}
		tracelog.WarningLogger.Printf(
			"PAX files metadata was not found for backup %s, leaving the base PAX files empty.", base.Name)
		return pax.BackupFiles{}, nil
	}
	return baseFilesMetadata.Files, nil
}

func (maker *GpTarBallComposerMaker) loadBaseFiles(ctx context.Context, incrementFromName string) (files ao.BackupFiles, err error) {
	var base SegBackup
	// In case of delta backup, use the provided backup name as the base. Otherwise, use the latest backup.
	if incrementFromName != "" {
		folder := maker.uploader.Folder()
		storage, err := multistorage.UsedStorage(folder)
		if err != nil {
			return nil, err
		}
		base, err = NewSegBackup(ctx, folder, incrementFromName, storage)
		if err != nil {
			return nil, err
		}
	} else {
		backup, err := internal.GetLatestBackup(ctx, maker.uploader.Folder())
		if err != nil {
			if _, ok := err.(internal.NoBackupsFoundError); ok {
				tracelog.InfoLogger.Println("Couldn't find previous backup, leaving the base files empty.")
				return ao.BackupFiles{}, nil
			}

			return nil, err
		}
		storage, err := multistorage.UsedStorage(backup.Folder)
		if err != nil {
			return nil, err
		}
		base, err = NewSegBackup(ctx, maker.uploader.Folder(), backup.Name, storage)
		if err != nil {
			return nil, err
		}
	}

	baseFilesMetadata, err := base.LoadAoFilesMetadata(ctx)
	if err != nil {
		if _, ok := err.(storage.ObjectNotFoundError); !ok {
			return nil, fmt.Errorf("failed to fetch AO files metadata for backup %s: %w", base.Name, err)
		}

		tracelog.WarningLogger.Printf(
			"AO files metadata was not found for backup %s, leaving the base files empty.", base.Name)
		return ao.BackupFiles{}, nil
	}

	return baseFilesMetadata.Files, nil
}

type GpTarBallComposer struct {
	backupName    string
	tarBallQueue  *internal.TarBallQueue
	tarFilePacker *postgres.TarBallFilePackerImpl
	crypter       crypto.Crypter

	addFileQueue chan *internal.ComposeFileInfo
	errorGroup   *errgroup.Group
	ctx          context.Context //nolint:containedctx // errgroup root feeds async addFile workers during filepath.Walk
	reqCtx       context.Context //nolint:containedctx // request ctx; outlives errorGroup ctx for post-Wait metadata uploads

	uploader internal.Uploader

	files            internal.BundleFiles
	tarFileSets      internal.TarFileSets
	tarFileSetsMutex sync.Mutex

	relStorageMap        ao.RelFileStorageMap
	aoStorageUploader    *ao.StorageUploader
	aoSegSizeThreshold   int64
	paxRelStorageMap     pax.RelFileStorageMap
	paxStorageUploader   *pax.StorageUploader
	paxFileSizeThreshold int64
}

func NewGpTarBallComposer(
	ctx context.Context,
	tarBallQueue *internal.TarBallQueue, crypter crypto.Crypter, relStorageMap ao.RelFileStorageMap,
	paxRelStorageMap pax.RelFileStorageMap,
	bundleFiles internal.BundleFiles, packer *postgres.TarBallFilePackerImpl, aoStorageUploader *ao.StorageUploader,
	paxStorageUploader *pax.StorageUploader,
	tarFileSets internal.TarFileSets, uploader internal.Uploader, backupName string,
) (*GpTarBallComposer, error) {
	errorGroup, egCtx := errgroup.WithContext(ctx)

	composer := &GpTarBallComposer{
		backupName:           backupName,
		tarBallQueue:         tarBallQueue,
		tarFilePacker:        packer,
		crypter:              crypter,
		relStorageMap:        relStorageMap,
		files:                bundleFiles,
		aoStorageUploader:    aoStorageUploader,
		aoSegSizeThreshold:   viper.GetInt64(conf.GPAoSegSizeThreshold),
		paxRelStorageMap:     paxRelStorageMap,
		paxStorageUploader:   paxStorageUploader,
		paxFileSizeThreshold: viper.GetInt64(conf.GPPaxFileSizeThreshold),
		uploader:             uploader.Clone(),
		tarFileSets:          tarFileSets,
		errorGroup:           errorGroup,
		ctx:                  egCtx,
		reqCtx:               ctx,
	}

	maxUploadDiskConcurrency, err := conf.GetMaxUploadDiskConcurrency()
	if err != nil {
		return nil, err
	}
	composer.addFileQueue = make(chan *internal.ComposeFileInfo, fileBufferMultiplier*maxUploadDiskConcurrency)
	for i := 0; i < maxUploadDiskConcurrency; i++ {
		composer.errorGroup.Go(func() error {
			return composer.addFileWorker(composer.addFileQueue)
		})
	}
	return composer, nil
}

func (c *GpTarBallComposer) AddFile(info *internal.ComposeFileInfo) {
	select {
	case c.addFileQueue <- info:
		return
	case <-c.ctx.Done():
		tracelog.ErrorLogger.Printf("AddFile: not doing anything, err: %v", c.ctx.Err())
		return
	}
}

func (c *GpTarBallComposer) AddHeader(fileInfoHeader *tar.Header, info os.FileInfo) error {
	tarBall, err := c.tarBallQueue.Deque(c.ctx)
	if err != nil {
		return c.errorGroup.Wait()
	}
	tarBall.SetUp(c.reqCtx, c.crypter)
	defer c.tarBallQueue.EnqueueBack(tarBall)
	c.tarFileSetsMutex.Lock()
	c.tarFileSets.AddFile(tarBall.Name(), fileInfoHeader.Name)
	c.tarFileSetsMutex.Unlock()
	c.files.AddFile(fileInfoHeader, info, false)
	return tarBall.TarWriter().WriteHeader(fileInfoHeader)
}

func (c *GpTarBallComposer) SkipFile(tarHeader *tar.Header, fileInfo os.FileInfo) {
	c.files.AddSkippedFile(tarHeader, fileInfo)
}

func (c *GpTarBallComposer) FinishComposing() (internal.TarFileSets, error) {
	close(c.addFileQueue)

	err := c.errorGroup.Wait()
	if err != nil {
		return nil, err
	}

	// The metadata carries the uploaded volume, so that the coordinator can sum it into the
	// cluster-wide journal without the segments reporting it back through any other channel.
	aoMeta := c.aoStorageUploader.GetFiles()
	aoMeta.UploadedSharedSize, err = c.aoStorageUploader.UploadedDataSize()
	if err != nil {
		return nil, fmt.Errorf("failed to get the uploaded AO files size: %w", err)
	}

	err = internal.UploadDto(c.reqCtx, c.uploader.Folder(), aoMeta, ao.GetFilesMetadataPath(c.backupName))
	if err != nil {
		return nil, fmt.Errorf("failed to upload AO files metadata: %v", err)
	}

	paxMeta := c.paxStorageUploader.GetFiles()
	paxMeta.UploadedSharedSize, err = c.paxStorageUploader.UploadedDataSize()
	if err != nil {
		return nil, fmt.Errorf("failed to get the uploaded PAX files size: %w", err)
	}

	err = internal.UploadDto(c.reqCtx, c.uploader.Folder(), paxMeta, pax.GetFilesMetadataPath(c.backupName))
	if err != nil {
		return nil, fmt.Errorf("failed to upload PAX files metadata: %v", err)
	}

	return c.tarFileSets, nil
}

func (c *GpTarBallComposer) GetFiles() internal.BundleFiles {
	return c.files
}

func (c *GpTarBallComposer) addFileWorker(tasks <-chan *internal.ComposeFileInfo) error {
	for {
		select {
		case <-c.ctx.Done():
			return nil
		case task, ok := <-tasks:
			if !ok {
				return nil
			}
			err := c.addFile(task)
			if err != nil {
				tracelog.ErrorLogger.Printf(
					"Received an error while adding the file %s: %v", task.Path, err)
				return err
			}
		}
	}
}

func (c *GpTarBallComposer) addFile(cfi *internal.ComposeFileInfo) error {
	// Start reading after the captured mtime's second has ended, so later writes can be
	// detected by the next backup even on filesystems with second-resolution timestamps.
	mtime := cfi.FileInfo.ModTime()
	now := time.Now()
	if mtime.Sub(now) > time.Second {
		return fmt.Errorf("file %q has mtime %s more than one second ahead of current time %s",
			cfi.Path, mtime.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
	}
	for ; now.Unix() <= mtime.Unix(); now = time.Now() {
		timer := time.NewTimer(mtime.Truncate(time.Second).Add(time.Second).Sub(now))
		select {
		case <-c.ctx.Done():
			timer.Stop()
			return c.ctx.Err()
		case <-timer.C:
		}
	}

	// WAL-G uploads AO/AOCS relfiles to a different location
	isAo, meta, location := c.relStorageMap.Lookup(cfi.Path)
	if isAo && cfi.FileInfo.Size() >= c.aoSegSizeThreshold {
		tracelog.DebugLogger.Printf("%s is an AO/AOCS file, will process it through an AO storage manager",
			cfi.Path)
		return c.aoStorageUploader.AddFile(c.ctx, cfi, meta, location)
	}

	// PAX files (Cloudberry) go to a separate storage prefix as well, with file-level dedup.
	isPax, paxMeta, paxKey := c.paxRelStorageMap.Lookup(cfi.Path)
	if isPax && cfi.FileInfo.Size() >= c.paxFileSizeThreshold {
		tracelog.DebugLogger.Printf("%s is a PAX file, will process it through the PAX storage manager",
			cfi.Path)
		// this PAX file visible in catalog => it was durably saved to disk. No partial file reads.
		return c.paxStorageUploader.AddFile(c.ctx, cfi, paxMeta, paxKey)
	}

	if isAo || isPax {
		tracelog.DebugLogger.Printf("%s is an AO/AOCS/PAX file, however it will be archived through a regular tar file packer",
			cfi.Path)
	} else {
		tracelog.DebugLogger.Printf("%s is not an AO/AOCS/PAX file, will process it through a regular tar file packer",
			cfi.Path)
	}
	tarBall, err := c.tarBallQueue.Deque(c.ctx)
	if err != nil {
		return err
	}
	tarBall.SetUp(c.reqCtx, c.crypter)
	c.tarFileSetsMutex.Lock()
	c.tarFileSets.AddFile(tarBall.Name(), cfi.Header.Name)
	c.tarFileSetsMutex.Unlock()
	c.errorGroup.Go(func() error {
		err := c.tarFilePacker.PackFileIntoTar(c.ctx, cfi, tarBall)
		if err != nil {
			return err
		}
		return c.tarBallQueue.CheckSizeAndEnqueueBack(tarBall)
	})
	return nil
}
