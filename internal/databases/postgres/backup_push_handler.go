package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/pkg/errors"
	"github.com/spf13/viper"
	"github.com/wal-g/tracelog"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/postgres/orioledb"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/printlist"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

type BackupInfo struct {
	Name    string
	Storage string
}

func (b BackupInfo) PrintableFields() []printlist.TableField {
	return []printlist.TableField{
		{
			Name:       "name",
			PrettyName: "Name of backup",
			Value:      b.Name,
		},
		{
			Name:       "storage",
			PrettyName: "Name of storage",
			Value:      b.Storage,
		},
	}
}

type backupFromFuture struct {
	error
}

func newBackupFromFuture(backupName string) backupFromFuture {
	return backupFromFuture{errors.Errorf("Finish LSN of backup %v greater than current LSN", backupName)}
}

func (err backupFromFuture) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

type backupFromOtherBD struct {
	error
}

func newBackupFromOtherBD() backupFromOtherBD {
	return backupFromOtherBD{errors.Errorf("Current database and database of base backup are not equal.")}
}

func (err backupFromOtherBD) Error() string {
	return fmt.Sprintf(tracelog.GetErrorFormatter(), err.error)
}

const waitForWALArchivePollInterval = time.Minute

// BackupArguments holds all arguments parsed from cmd to this handler class
type BackupArguments struct {
	Uploader                 internal.Uploader
	isPermanent              bool
	verifyPageChecksums      bool
	storeAllCorruptBlocks    bool
	userData                 interface{}
	forceIncremental         bool
	backupsFolder            string
	pgDataDirectory          string
	isFullBackup             bool
	deltaConfigurator        DeltaBackupConfigurator
	withoutFilesMetadata     bool
	composerInitFunc         func(ctx context.Context, handler *BackupHandler) error
	preventConcurrentBackups bool
	waitForWALArchive        bool
	checkBackupOrder         bool
	countJournals            bool
	json                     bool
	pretty                   bool
}

// CurBackupInfo holds all information that is harvest during the backup process
type CurBackupInfo struct {
	Name             string
	StartTime        time.Time
	startLSN         LSN
	endLSN           LSN
	uncompressedSize int64
	compressedSize   int64
	dataCatalogSize  int64
	incrementCount   int
	StartChkpNum     *uint32
}

func NewPrevBackupInfo(name string, sentinel BackupSentinelDto, filesMeta FilesMetadataDto) PrevBackupInfo {
	return PrevBackupInfo{
		name:             name,
		sentinelDto:      sentinel,
		filesMetadataDto: filesMeta,
	}
}

// PrevBackupInfo holds all information that is harvest during the backup process
type PrevBackupInfo struct {
	name             string
	sentinelDto      BackupSentinelDto
	filesMetadataDto FilesMetadataDto
}

// BackupWorkers holds the external objects that the handler uses to get the backup data / write the backup data
type BackupWorkers struct {
	Bundle      *Bundle
	QueryRunner *PgQueryRunner
}

// BackupPgInfo holds the PostgreSQL info that the handler queries before running the backup
type BackupPgInfo struct {
	PgVersion        int
	PgDataDirectory  string
	systemIdentifier *uint64
	Timeline         uint32
}

// BackupHandler is the main struct which is handling the backup process
type BackupHandler struct {
	CurBackupInfo  CurBackupInfo
	prevBackupInfo PrevBackupInfo
	Arguments      BackupArguments
	Workers        BackupWorkers
	PgInfo         BackupPgInfo
}

// NewBackupArguments creates a BackupArgument object to hold the arguments from the cmd
func NewBackupArguments(uploader internal.Uploader, pgDataDirectory string, backupsFolder string, isPermanent bool,
	verifyPageChecksums bool, isFullBackup bool, storeAllCorruptBlocks bool, tarBallComposerType TarBallComposerType,
	deltaConfigurator DeltaBackupConfigurator, userData interface{}, withoutFilesMetadata bool,
	countJournals bool, json bool, pretty bool) BackupArguments {
	return BackupArguments{
		Uploader:              uploader,
		pgDataDirectory:       pgDataDirectory,
		backupsFolder:         backupsFolder,
		isPermanent:           isPermanent,
		verifyPageChecksums:   verifyPageChecksums,
		isFullBackup:          isFullBackup,
		storeAllCorruptBlocks: storeAllCorruptBlocks,
		deltaConfigurator:     deltaConfigurator,
		userData:              userData,
		withoutFilesMetadata:  withoutFilesMetadata,
		countJournals:         countJournals,
		composerInitFunc: func(ctx context.Context, handler *BackupHandler) error {
			return configureTarBallComposer(ctx, handler, tarBallComposerType)
		},
		preventConcurrentBackups: false,
		json:                     json,
		pretty:                   pretty,
	}
}

func (ba *BackupArguments) EnablePreventConcurrentBackups() {
	ba.preventConcurrentBackups = true
	tracelog.InfoLogger.Println("Concurrent backups are disabled")
}

func (ba *BackupArguments) EnableWaitForWALArchive() {
	ba.waitForWALArchive = true
}

// EnableBackupOrderCheck forbids a backup if storage has a backup with a higher timeline or LSN.
func (ba *BackupArguments) EnableBackupOrderCheck() {
	ba.checkBackupOrder = true
}

func (bh *BackupHandler) createAndPushBackup(ctx context.Context) {
	var err error
	folder := bh.Arguments.Uploader.Folder()
	// TODO: AB: this subfolder switch look ugly.
	// I think typed storage folders could be better (i.e. interface BasebackupStorageFolder, WalStorageFolder etc)
	bh.Arguments.Uploader.ChangeDirectory(bh.Arguments.backupsFolder)
	tracelog.DebugLogger.Printf("Uploading folder: %s", bh.Arguments.Uploader.Folder())
	orioledbEnabled := orioledb.IsEnabled(bh.PgInfo.PgDataDirectory)
	if orioledbEnabled {
		tracelog.InfoLogger.Printf("Orioledb support enabled")
	}

	arguments := bh.Arguments
	crypter := internal.ConfigureCrypter()
	bh.Workers.Bundle = NewBundle(bh.PgInfo.PgDataDirectory, crypter, bh.prevBackupInfo.name,
		bh.prevBackupInfo.sentinelDto.BackupStartLSN, bh.prevBackupInfo.filesMetadataDto.Files, arguments.forceIncremental,
		viper.GetInt64(conf.TarSizeThresholdSetting))
	if orioledbEnabled && bh.prevBackupInfo.sentinelDto.BackupStartChkpNum != nil {
		bh.Workers.Bundle.IncrementFromChkpNum = bh.prevBackupInfo.sentinelDto.BackupStartChkpNum
	}

	err = bh.startBackup(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	err = bh.checkDataChecksums(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	err = bh.CheckArchiveCommand(ctx)
	tracelog.ErrorLogger.FatalOnError(err)

	if orioledbEnabled {
		chkpNum := orioledb.GetChkpNum(bh.PgInfo.PgDataDirectory)
		bh.CurBackupInfo.StartChkpNum = &chkpNum
	}
	err = bh.checkBackupOrder(ctx, folder, bh.CurBackupInfo.Name)
	tracelog.ErrorLogger.FatalOnError(err)
	err = bh.handleDeltaBackup(ctx, folder)
	tracelog.ErrorLogger.FatalOnError(err)
	err = reserveBackupName(ctx, folder, bh.Arguments.backupsFolder, bh.CurBackupInfo.Name)
	tracelog.ErrorLogger.FatalOnError(err)
	tarFileSets := bh.uploadBackup(ctx)
	sentinelDto, filesMetaDto, err := bh.setupDTO(ctx, tarFileSets)
	tracelog.ErrorLogger.FatalOnError(err)
	err = bh.waitForWALArchive(ctx, folder)
	tracelog.ErrorLogger.FatalOnError(err)
	bh.markBackups(ctx, folder, sentinelDto)
	bh.uploadMetadata(ctx, sentinelDto, filesMetaDto)

	storageNames := multistorage.UsedStorages(folder)
	if len(storageNames) == 0 {
		tracelog.ErrorLogger.Fatalf("No storages are used in the uploading folder")
	}

	createdBackup := BackupInfo{Name: bh.CurBackupInfo.Name, Storage: storageNames[0]}

	err = printlist.OneElement(createdBackup, os.Stdout, bh.Arguments.pretty, bh.Arguments.json)
	tracelog.ErrorLogger.FatalOnError(err)

	// logging backup set Name
	tracelog.InfoLogger.Printf("Wrote backup with name %s to storage %s", bh.CurBackupInfo.Name, storageNames[0])
}

func (bh *BackupHandler) startBackup(ctx context.Context) error {
	if err := bh.initQueryRunner(ctx); err != nil {
		return err
	}

	// If preventConcurrentBackups is set to true, we need to ensure that no backups are in progress
	if bh.Arguments.preventConcurrentBackups {
		err := bh.Workers.QueryRunner.TryGetLock(ctx)
		if err != nil {
			tracelog.WarningLogger.Println("Failed to get advisory lock")
			if strings.Contains(err.Error(), "Lock is already taken") {
				tracelog.WarningLogger.Println("Another process holds backup lock")
				pid, err1 := bh.Workers.QueryRunner.GetLockingPID(ctx)
				if err1 != nil {
					return fmt.Errorf("failed to acquire blocking process id: %v", err)
				}
				tracelog.InfoLogger.Printf("Process with id %d holds backup lock\n", pid)
				command := exec.Command("kill", fmt.Sprintf("%d", pid))
				_, err1 = command.Output()
				if err1 != nil {
					return fmt.Errorf("failed to kill blocking process: %v", err1)
				}
				tracelog.InfoLogger.Printf("Successfully killed process with id %d\n", pid)

				err1 = bh.Workers.QueryRunner.TryGetLock(ctx)
				if err1 != nil {
					return fmt.Errorf("failed to acquire lock: %v", err1)
				}
			} else {
				return fmt.Errorf("failed to acquire lock: %v", err)
			}
			tracelog.InfoLogger.Println("Successfully acquired backup lock")
		}
	}

	tracelog.DebugLogger.Println("Running StartBackup.")
	backupName, backupStartLSN, err := bh.Workers.Bundle.StartBackup(
		ctx, bh.Workers.QueryRunner, utility.CeilTimeUpToMicroseconds(time.Now()).String())
	if err != nil {
		return err
	}
	bh.CurBackupInfo.startLSN = backupStartLSN
	bh.CurBackupInfo.Name = backupName
	tracelog.InfoLogger.Printf("Started backup with name %s at LSN %s", backupName, backupStartLSN)
	bh.initBackupTerminator(ctx)
	return nil
}

func (bh *BackupHandler) initQueryRunner(ctx context.Context) error {
	if bh.Workers.QueryRunner == nil {
		// Keep supporting handlers constructed without a preinitialized runner.
		tracelog.DebugLogger.Println("Connecting to Postgres.")
		conn, err := Connect(ctx)
		if err != nil {
			return err
		}
		runner, err := NewPgQueryRunner(ctx, conn)
		if err != nil {
			utility.LoggedCloseContext(context.Background(), conn, "")
			return fmt.Errorf("failed to build query runner: %v", err)
		}
		bh.Workers.QueryRunner = runner
	}
	bh.Workers.QueryRunner.skipWaitForArchive = bh.Arguments.waitForWALArchive
	return nil
}

func (bh *BackupHandler) handleDeltaBackup(ctx context.Context, folder storage.Folder) error {
	if len(bh.prevBackupInfo.name) > 0 && bh.prevBackupInfo.sentinelDto.BackupStartLSN != nil {
		tracelog.InfoLogger.Println("Delta backup enabled")
		tracelog.DebugLogger.Printf("Previous backup: %s\nBackup start LSN: %s", bh.prevBackupInfo.name,
			bh.prevBackupInfo.sentinelDto.BackupStartLSN)
		if *bh.prevBackupInfo.sentinelDto.BackupFinishLSN > bh.CurBackupInfo.startLSN {
			tracelog.ErrorLogger.FatalOnError(newBackupFromFuture(bh.prevBackupInfo.name))
		}
		if bh.prevBackupInfo.sentinelDto.SystemIdentifier != nil &&
			bh.PgInfo.systemIdentifier != nil &&
			*bh.PgInfo.systemIdentifier != *bh.prevBackupInfo.sentinelDto.SystemIdentifier {
			tracelog.ErrorLogger.FatalOnError(newBackupFromOtherBD())
		}

		useWalDelta, _, err := configureWalDeltaUsage()
		tracelog.ErrorLogger.FatalOnError(err)

		if useWalDelta {
			ForceWalDetal, _ := conf.GetBoolSettingDefault(conf.ForceWalDetal, false)
			err := bh.Workers.Bundle.DownloadDeltaMap(ctx, internal.NewFolderReader(folder.GetSubFolder(utility.WalPath)), bh.CurBackupInfo.startLSN)
			if err == nil {
				tracelog.InfoLogger.Println("Successfully loaded delta map, delta backup will be made with provided " +
					"delta map")
			} else if ForceWalDetal {
				return errors.Wrapf(err, "Failed to load delta map from previous backup")
			} else {
				tracelog.WarningLogger.Printf("Error during loading delta map: '%v'. "+
					"Fallback to full scan delta backup\n", err)
			}
		}
		bh.CurBackupInfo.Name = bh.CurBackupInfo.Name + "_D_" + utility.StripWalFileName(bh.prevBackupInfo.name)
		tracelog.DebugLogger.Printf("Suffixing Backup name with Delta info: %s", bh.CurBackupInfo.Name)
	}
	return nil
}

func (bh *BackupHandler) setupDTO(ctx context.Context, tarFileSets internal.TarFileSets) (sentinelDto BackupSentinelDto,
	filesMeta FilesMetadataDto, err error) {
	var tablespaceSpec *TablespaceSpec
	if !bh.Workers.Bundle.TablespaceSpec.empty() {
		tablespaceSpec = &bh.Workers.Bundle.TablespaceSpec
	}
	sentinelDto = NewBackupSentinelDto(bh, tablespaceSpec)
	filesMeta.setFiles(bh.Workers.Bundle.GetFiles())
	filesMeta.TarFileSets = tarFileSets.Get()
	if !(viper.GetBool(conf.DisablePartialRestore)) {
		filesMeta.DatabasesByNames, err = bh.collectDatabaseNamesMetadata(ctx)
	}
	return sentinelDto, filesMeta, err
}

func (bh *BackupHandler) markBackups(ctx context.Context, folder storage.Folder, sentinelDto BackupSentinelDto) {
	// If pushing permanent delta backup, mark all previous backups permanent
	// Do this before uploading current meta to ensure that backups are marked in increasing order
	if bh.Arguments.isPermanent && sentinelDto.IsIncremental() {
		markBackupHandler := internal.NewBackupMarkHandler(NewGenericMetaInteractor(), folder)
		markBackupHandler.MarkBackup(ctx, bh.prevBackupInfo.name, true)
	}
}

func (bh *BackupHandler) SetComposerInitFunc(initFunc func(ctx context.Context, handler *BackupHandler) error) {
	bh.Arguments.composerInitFunc = initFunc
}

func configureTarBallComposer(ctx context.Context, bh *BackupHandler, tarBallComposerType TarBallComposerType) error {
	maker, err := NewTarBallComposerMaker(ctx, tarBallComposerType, bh.Workers.QueryRunner,
		bh.Arguments.Uploader, bh.CurBackupInfo.Name,
		NewTarBallFilePackerOptions(bh.Arguments.verifyPageChecksums, bh.Arguments.storeAllCorruptBlocks,
			viper.GetBool(conf.VerifyPageChecksumsRetry)),
		bh.Arguments.withoutFilesMetadata)
	if err != nil {
		return err
	}

	return bh.Workers.Bundle.SetupComposer(ctx, maker)
}

func (bh *BackupHandler) uploadBackup(ctx context.Context) internal.TarFileSets {
	bundle := bh.Workers.Bundle
	// Start a new tar bundle, walk the pgDataDirectory and upload everything there.
	tracelog.InfoLogger.Println("Starting a new tar bundle")
	err := bundle.StartQueue(internal.NewStorageTarBallMaker(bh.CurBackupInfo.Name, bh.Arguments.Uploader))
	tracelog.ErrorLogger.FatalOnError(err)

	err = bh.Arguments.composerInitFunc(ctx, bh)
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.InfoLogger.Println("Walking ...")
	err = filepath.Walk(bh.PgInfo.PgDataDirectory, bundle.HandleWalkedFSObject)
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.InfoLogger.Println("Packing ...")
	tarFileSets, err := bundle.FinishTarComposer()
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.DebugLogger.Println("Finishing queue ...")
	err = bundle.FinishQueue()
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.DebugLogger.Println("Uploading pg_control ...")
	err = bundle.UploadPgControl(ctx, bh.Arguments.Uploader.Compression().FileExtension())
	tracelog.ErrorLogger.FatalOnError(err)

	// Stops backup and write/upload postgres `backup_label` and `tablespace_map` Files
	tracelog.DebugLogger.Println("Stop backup and upload backup_label and tablespace_map")
	labelFilesTarBallName, labelFilesList, finishLsn, err := bundle.uploadLabelFiles(
		ctx, bh.Workers.QueryRunner,
		bh.Arguments.Uploader.Compression().FileExtension())
	tracelog.ErrorLogger.FatalOnError(err)
	bh.CurBackupInfo.endLSN = finishLsn
	bh.CurBackupInfo.uncompressedSize = bundle.TarBallQueue.AllTarballsSize.Load()
	bh.CurBackupInfo.compressedSize, err = bh.Arguments.Uploader.UploadedDataSize()
	bh.CurBackupInfo.dataCatalogSize = bundle.DataCatalogSize.Load()
	tracelog.ErrorLogger.FatalOnError(err)
	tarFileSets.AddFiles(labelFilesTarBallName, labelFilesList)
	timelineChanged := bundle.checkTimelineChanged(ctx, bh.Workers.QueryRunner)
	tracelog.DebugLogger.Printf("Labelfiles tarball name: %s", labelFilesTarBallName)
	tracelog.DebugLogger.Printf("Number of label files: %d", len(labelFilesList))
	tracelog.DebugLogger.Printf("Finish LSN: %s", bh.CurBackupInfo.endLSN)
	tracelog.DebugLogger.Printf("Uncompressed size: %d", bh.CurBackupInfo.uncompressedSize)
	tracelog.DebugLogger.Printf("Compressed size: %d", bh.CurBackupInfo.compressedSize)

	// Wait for all uploads to finish.
	tracelog.DebugLogger.Println("Waiting for all uploads to finish")
	bh.Arguments.Uploader.Finish()
	if bh.Arguments.Uploader.Failed() {
		tracelog.ErrorLogger.Fatalf("Uploading failed during '%s' backup.\n", bh.CurBackupInfo.Name)
	}
	if timelineChanged {
		tracelog.ErrorLogger.Fatalf("Cannot finish backup because of changed timeline.")
	}
	return tarFileSets
}

// HandleBackupPush handles the backup being read from Postgres or filesystem and being pushed to the repository
// TODO : unit tests
func (bh *BackupHandler) HandleBackupPush(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		cancel()
		if bh.Workers.QueryRunner != nil {
			bh.Workers.QueryRunner.Mu.Lock()
			defer bh.Workers.QueryRunner.Mu.Unlock()
			utility.LoggedCloseContext(context.Background(), bh.Workers.QueryRunner.Connection, "")
		}
	}()

	bh.CurBackupInfo.StartTime = utility.TimeNowCrossPlatformUTC()
	// Must capture before dispatch: handleBackupPushLocal/Remote call uploader.ChangeDirectory(...),
	// which mutates bh.Arguments.Uploader's stored folder in place.
	rootFolder := bh.Arguments.Uploader.Folder()

	if bh.Arguments.pgDataDirectory == "" {
		bh.handleBackupPushRemote(ctx)
	} else {
		bh.handleBackupPushLocal(ctx)
	}

	bh.handleJournalInfo(ctx, rootFolder)
}

// handleJournalInfo maintains a journal_<backup> object in storage tracking the WAL volume
// accumulated between this backup and the next one (see internal.JournalInfo).
func (bh *BackupHandler) handleJournalInfo(ctx context.Context, rootFolder storage.Folder) {
	if !bh.Arguments.countJournals {
		tracelog.InfoLogger.Printf("WAL journal counting mode is disabled: option is disabled")
		return
	}
	if bh.Arguments.isPermanent {
		tracelog.InfoLogger.Printf("WAL journal counting mode is disabled: the backup is permanent")
		return
	}

	finishTime := utility.TimeNowCrossPlatformUTC()

	mostRecentJournalInfo, err := internal.GetMostRecentJournalInfo(ctx, rootFolder, utility.WalPath)
	if err != nil {
		tracelog.WarningLogger.Printf("can not find the last journal info: %s", err.Error())
	}

	journalInfo := internal.NewEmptyJournalInfo(bh.CurBackupInfo.Name, mostRecentJournalInfo.CurrentBackupEnd, finishTime, utility.WalPath)

	if err := journalInfo.Upload(ctx, rootFolder); err != nil {
		tracelog.WarningLogger.Printf("can not upload the journal info: %s", err.Error())
		return
	}

	if err := journalInfo.UpdateIntervalSize(ctx, rootFolder, &internal.JournalFiles{}); err != nil {
		tracelog.WarningLogger.Printf("can not calculate journal size: %s", err.Error())
		return
	}

	tracelog.InfoLogger.Printf("uploaded journal info for %s", bh.CurBackupInfo.Name)
}

func (bh *BackupHandler) handleBackupPushRemote(ctx context.Context) {
	if bh.Arguments.forceIncremental {
		tracelog.ErrorLogger.Println("Delta backup not available for remote backup.")
		tracelog.ErrorLogger.Fatal("To run delta backup, supply [db_directory].")
	}
	// If no arg is parsed, try to run remote backup using pglogrepl's BASE_BACKUP functionality
	tracelog.InfoLogger.Println("Running remote backup through Postgres connection.")
	tracelog.InfoLogger.Println("Features like delta backup and partial restore are disabled, there might be a performance impact.")
	tracelog.InfoLogger.Println("To run with local backup functionalities, supply [db_directory].")
	if bh.PgInfo.PgVersion < 110000 && !bh.Arguments.verifyPageChecksums {
		tracelog.InfoLogger.Println("VerifyPageChecksums=false is only supported for streaming backup since PG11")
		bh.Arguments.verifyPageChecksums = true
	}
	bh.createAndPushRemoteBackup(ctx)
}

func (bh *BackupHandler) handleBackupPushLocal(ctx context.Context) {
	{
		// The 'data' path provided on the command line must point at the same directory as the one listed by the Postgresql server.
		// If mismatched, this means we aren't connected to the correct server. This is a fatal error.
		fromCli := bh.Arguments.pgDataDirectory
		fromServer := bh.PgInfo.PgDataDirectory // that value is expected to already be absolute and "unsymlinked"
		if utility.AbsResolveSymlink(fromCli) != fromServer {
			tracelog.ErrorLogger.Fatalf("Data directory from command line '%s' is not the same as Postgres' one '%s'", fromCli, fromServer)
		}
	}

	folder := bh.Arguments.Uploader.Folder()
	baseBackupFolder := folder.GetSubFolder(bh.Arguments.backupsFolder)
	tracelog.DebugLogger.Printf("Base backup folder: %s", baseBackupFolder.GetPath())

	bh.checkPgVersionAndPgControl()

	if bh.Arguments.isFullBackup {
		tracelog.InfoLogger.Println("Doing full backup.")
	} else {
		var err error
		bh.prevBackupInfo, bh.CurBackupInfo.incrementCount, err = bh.Arguments.deltaConfigurator.Configure(
			ctx,
			folder, bh.Arguments.isPermanent)
		tracelog.ErrorLogger.FatalOnError(err)
	}

	bh.createAndPushBackup(ctx)
}

func (bh *BackupHandler) createAndPushRemoteBackup(ctx context.Context) {
	var err error
	uploader := bh.Arguments.Uploader
	rootFolder := uploader.Folder()
	uploader.ChangeDirectory(utility.BaseBackupPath)
	tracelog.DebugLogger.Printf("Uploading folder: %s", uploader.Folder())

	var tarFileSets internal.TarFileSets
	if bh.Arguments.withoutFilesMetadata {
		tarFileSets = internal.NewNopTarFileSets()
	} else {
		tarFileSets = internal.NewRegularTarFileSets()
	}

	baseBackup := bh.runRemoteBackup(ctx, rootFolder)
	tracelog.InfoLogger.Println("Updating metadata")
	bh.CurBackupInfo.startLSN = LSN(baseBackup.StartLSN)
	bh.CurBackupInfo.endLSN = LSN(baseBackup.EndLSN)

	bh.CurBackupInfo.uncompressedSize = baseBackup.UncompressedSize
	bh.CurBackupInfo.compressedSize, err = bh.Arguments.Uploader.UploadedDataSize()
	tracelog.ErrorLogger.FatalOnError(err)
	sentinelDto := NewBackupSentinelDto(bh, baseBackup.GetTablespaceSpec())
	filesMetadataDto := NewFilesMetadataDto(baseBackup.Files, tarFileSets)
	bh.CurBackupInfo.Name = baseBackup.BackupName()
	err = bh.waitForWALArchive(ctx, rootFolder)
	tracelog.ErrorLogger.FatalOnError(err)
	tracelog.InfoLogger.Println("Uploading metadata")
	bh.uploadMetadata(ctx, sentinelDto, filesMetadataDto)
	// logging backup set Name
	tracelog.InfoLogger.Printf("Wrote backup with name %s", bh.CurBackupInfo.Name)
}

func (bh *BackupHandler) waitForWALArchive(ctx context.Context, rootFolder storage.Folder) error {
	if !bh.Arguments.waitForWALArchive {
		return nil
	}

	timeline, _, err := ParseWALFilename(utility.StripWalFileName(bh.CurBackupInfo.Name))
	if err != nil {
		return fmt.Errorf("failed to determine backup timeline: %w", err)
	}
	firstSegment := NewWalSegmentNo(bh.CurBackupInfo.startLSN)
	lastSegment := NewWalSegmentNo(bh.CurBackupInfo.endLSN - 1)
	walFolder := rootFolder.GetSubFolder(utility.WalPath)
	compressionExtension := bh.Arguments.Uploader.Compression().FileExtension()
	compressionExtensions := []string{compressionExtension}
	for _, decompressor := range compression.Decompressors {
		extension := decompressor.FileExtension()
		if extension != compressionExtension && extension != "" {
			compressionExtensions = append(compressionExtensions, extension)
		}
	}
	if compressionExtension != "" {
		compressionExtensions = append(compressionExtensions, "")
	}
	tracelog.InfoLogger.Printf(
		"Waiting for WAL segments %s through %s to be archived",
		firstSegment.GetFilename(timeline),
		lastSegment.GetFilename(timeline),
	)

	ticker := time.NewTicker(waitForWALArchivePollInterval)
	defer ticker.Stop()

	for segment := firstSegment; segment <= lastSegment; {
		walFilename := segment.GetFilename(timeline)
		found := false
		for i, extension := range compressionExtensions {
			_, err := walFolder.StatObject(ctx, utility.AddFileExtension(walFilename, extension))
			if err == nil {
				// Try the previous segment's format first, including on subsequent polls.
				copy(compressionExtensions[1:i+1], compressionExtensions[:i])
				compressionExtensions[0] = extension
				found = true
				break
			}
			var notFoundError storage.ObjectNotFoundError
			if !errors.As(err, &notFoundError) {
				return fmt.Errorf("failed to stat archived WAL segment %s: %w", walFilename, err)
			}
		}
		if found {
			segment = segment.Next()
			continue
		}

		tracelog.DebugLogger.Printf("Waiting for WAL segment %s", walFilename)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}

	tracelog.InfoLogger.Println("All WAL segments required for the backup are archived")
	return nil
}

func (bh *BackupHandler) uploadMetadata(ctx context.Context, sentinelDto BackupSentinelDto, filesMetaDto FilesMetadataDto) {
	curBackupName := bh.CurBackupInfo.Name
	meta := NewExtendedMetadataDto(bh.Arguments.isPermanent, bh.PgInfo.PgDataDirectory,
		bh.CurBackupInfo.StartTime, sentinelDto)

	err := bh.uploadExtendedMetadata(ctx, meta)
	if err != nil {
		tracelog.ErrorLogger.Fatalf("Failed to upload metadata file for backup %s: %v", curBackupName, err)
	}
	err = bh.uploadFilesMetadata(ctx, filesMetaDto)
	if err != nil {
		tracelog.ErrorLogger.Fatalf("Failed to upload files metadata for backup %s: %v", curBackupName, err)
	}
	err = internal.UploadSentinel(ctx, bh.Arguments.Uploader, NewBackupSentinelDtoV2(sentinelDto, meta), bh.CurBackupInfo.Name)
	if err != nil {
		tracelog.ErrorLogger.Fatalf("Failed to upload sentinel file for backup %s: %v", curBackupName, err)
	}
}

func (bh *BackupHandler) collectDatabaseNamesMetadata(ctx context.Context) (DatabasesByNames, error) {
	databases := make(DatabasesByNames)
	err := bh.Workers.QueryRunner.ForEachDatabase(ctx,
		func(currentRunner *PgQueryRunner, db PgDatabaseInfo) error {
			var err error
			info := NewDatabaseObjectsInfo(uint32(db.Oid))

			info.Tables, err = currentRunner.getTables(ctx)
			if err != nil {
				return err
			}

			databases[db.Name] = *info
			return nil
		})

	return databases, err
}

// NewBackupHandler returns a backup handler object, which can handle the backup
func NewBackupHandler(ctx context.Context, arguments BackupArguments) (bh *BackupHandler, err error) {
	// Local backups reuse the connection that loaded the server information.
	// Remote backups still need a temporary SQL connection before opening their
	// separate replication connection.
	keepRunner := arguments.pgDataDirectory != ""
	pgInfo, runner, err := GetPgServerInfo(ctx, keepRunner)
	if err != nil {
		return nil, err
	}

	bh = &BackupHandler{
		Arguments: arguments,
		PgInfo:    pgInfo,
		Workers:   BackupWorkers{QueryRunner: runner},
	}

	return bh, nil
}

func (bh *BackupHandler) runRemoteBackup(ctx context.Context, rootFolder storage.Folder) *StreamingBaseBackup {
	var diskLimit int32
	if viper.IsSet(conf.DiskRateLimitSetting) {
		// Note that BASE_BACKUP (pg protocol) allows to limit in kb/sec
		// Also note that the basebackup class  only enables this when set > 32kb/s
		diskLimit = int32(viper.GetInt64(conf.DiskRateLimitSetting)) / 1024
		if diskLimit > 32 {
			tracelog.InfoLogger.Printf("DiskIO limited to %d kb/s", diskLimit)
		}
	}
	// Connect to postgres and start/finish a nonexclusive backup.
	tracelog.DebugLogger.Println("Connecting to Postgres (replication connection)")
	conn, err := pgconn.Connect(ctx, "replication=yes")
	tracelog.ErrorLogger.FatalOnError(err)

	baseBackup := NewStreamingBaseBackup(bh.PgInfo.PgDataDirectory, viper.GetInt64(conf.TarSizeThresholdSetting), bh.PgInfo.PgVersion, conn)
	baseBackup.skipWaitForArchive = bh.Arguments.waitForWALArchive
	var bundleFiles internal.BundleFiles
	if bh.Arguments.withoutFilesMetadata {
		bundleFiles = &internal.NopBundleFiles{}
	} else {
		bundleFiles = &internal.RegularBundleFiles{}
	}
	tracelog.InfoLogger.Println("Starting remote backup")
	err = baseBackup.Start(ctx, bh.Arguments.verifyPageChecksums, diskLimit)
	tracelog.ErrorLogger.FatalOnError(err)
	err = bh.checkBackupOrder(ctx, rootFolder, baseBackup.BackupName())
	tracelog.ErrorLogger.FatalOnError(err)
	err = reserveBackupName(ctx, rootFolder, utility.BaseBackupPath, baseBackup.BackupName())
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.InfoLogger.Println("Streaming remote backup")
	err = baseBackup.Upload(ctx, bh.Arguments.Uploader, bundleFiles)
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.InfoLogger.Println("Finishing backup")
	tracelog.InfoLogger.Println("If wal-g hangs during this step, please Postgres log file for details.")
	err = baseBackup.Finish(ctx)
	tracelog.ErrorLogger.FatalOnError(err)

	tracelog.DebugLogger.Println("Closing Postgres connection (replication connection)")
	err = conn.Close(ctx)
	tracelog.ErrorLogger.FatalOnError(err)
	return baseBackup
}

func GetPgServerInfo(ctx context.Context, keepRunner bool) (pgInfo BackupPgInfo, runner *PgQueryRunner, err error) {
	// Creating a temporary connection to read slot info and wal_segment_size
	tracelog.DebugLogger.Println("Initializing tmp connection to read Postgres info")
	tmpConn, err := Connect(ctx)
	if err != nil {
		return pgInfo, nil, err
	}
	defer func() {
		// Ownership is transferred only when a runner is returned successfully.
		if runner == nil {
			utility.LoggedCloseContext(context.Background(), tmpConn, "")
		}
	}()

	queryRunner, err := NewPgQueryRunner(ctx, tmpConn)
	if err != nil {
		return pgInfo, nil, err
	}

	pgInfo.PgDataDirectory, err = queryRunner.GetDataDir(ctx)
	if err != nil {
		return pgInfo, nil, err
	}
	pgInfo.PgDataDirectory = utility.ResolveSymlink(pgInfo.PgDataDirectory)
	tracelog.DebugLogger.Printf("Datadir: %s", pgInfo.PgDataDirectory)

	// NewPgQueryRunner already loads the cluster-wide version and identifier.
	pgInfo.PgVersion = queryRunner.Version
	tracelog.DebugLogger.Printf("Postgres version: %d", queryRunner.Version)

	if queryRunner.SystemIdentifier == nil {
		// Preserve the retry for servers where the first read failed transiently.
		if err = queryRunner.getSystemIdentifier(ctx); err != nil {
			return pgInfo, nil, err
		}
	}
	pgInfo.systemIdentifier = queryRunner.SystemIdentifier
	tracelog.DebugLogger.Printf("Postgres SystemIdentifier: %d", queryRunner.Version)

	pgInfo.Timeline, err = queryRunner.ReadTimeline(ctx)
	if err != nil {
		return pgInfo, nil, err
	}
	tracelog.DebugLogger.Printf("Timeline: %d", pgInfo.Timeline)

	if !keepRunner {
		return pgInfo, nil, err
	}

	return pgInfo, queryRunner, err
}

// TODO : unit tests
//
//nolint:gocritic // hugeParam
func (bh *BackupHandler) uploadExtendedMetadata(ctx context.Context, meta ExtendedMetadataDto) (err error) {
	metaFile := storage.JoinPath(bh.CurBackupInfo.Name, utility.MetadataFileName)
	dtoBody, err := json.Marshal(meta)
	if err != nil {
		return internal.NewSentinelMarshallingError(metaFile, err)
	}
	tracelog.DebugLogger.Printf("Uploading metadata file (%s):\n%s", metaFile, dtoBody)
	ctx = storage.WithMetadataStorageClass(ctx)
	return bh.Arguments.Uploader.Upload(ctx, metaFile, bytes.NewReader(dtoBody))
}

func (bh *BackupHandler) uploadFilesMetadata(ctx context.Context, filesMetaDto FilesMetadataDto) error {
	if bh.Arguments.withoutFilesMetadata {
		tracelog.InfoLogger.Printf("Files metadata tracking is disabled, will not upload the %s", FilesMetadataName)
		return nil
	}

	return bh.Arguments.Uploader.UploadJSON(ctx, getFilesMetadataPath(bh.CurBackupInfo.Name), filesMetaDto)
}

func (bh *BackupHandler) checkPgVersionAndPgControl() {
	_, err := os.ReadFile(filepath.Join(bh.PgInfo.PgDataDirectory, PgControlPath))
	tracelog.ErrorLogger.FatalfOnError(
		"It looks like you are trying to backup not pg_data. PgControl file not found: %v\n", err)
	_, err = os.ReadFile(filepath.Join(bh.PgInfo.PgDataDirectory, "PG_VERSION"))
	tracelog.ErrorLogger.FatalfOnError(
		"It looks like you are trying to backup not pg_data. PG_VERSION file not found: %v\n", err)
}

func (bh *BackupHandler) initBackupTerminator(ctx context.Context) {
	errCh := make(chan error, 1)

	addSignalListener(errCh)
	addPgIsAliveChecker(ctx, bh.Workers.QueryRunner, errCh)

	terminator := NewBackupTerminator(bh.Workers.QueryRunner, bh.PgInfo.PgVersion, bh.PgInfo.PgDataDirectory)

	go func() {
		err := <-errCh
		tracelog.ErrorLogger.Printf("Error: %v, gracefully stopping the running backup...", err)
		terminator.TerminateBackup(ctx)
		tracelog.ErrorLogger.Fatal("Finished backup termination, will now exit")
	}()
}

func (bh *BackupHandler) checkDataChecksums(ctx context.Context) error {
	if bh.Arguments.verifyPageChecksums {
		tracelog.DebugLogger.Println("checkDataChecksums: Checking data_checksums setting.")

		dataChecksums, err := bh.Workers.QueryRunner.GetDataChecksums(ctx)
		if err != nil {
			return err
		}

		if dataChecksums != "on" {
			tracelog.WarningLogger.Println(
				"data_checksum is disabled in the database. " +
					"Skipping checksum validation, which may result in undetected data corruption.")

			// Set verifyPageChecksums to false if dataChecksums is not enable on DB
			bh.Arguments.verifyPageChecksums = false
		} else {
			tracelog.InfoLogger.Println("data_checksums is enabled in DB.")
		}
	} else {
		tracelog.DebugLogger.Println(
			"checkDataChecksums: Checking if data_checksums is enabled in DB is skipped " +
				"because the --verify parameter is not set.")
	}
	return nil
}

const backupOrderHint = "HINT: after a PostgreSQL major version upgrade, use a new storage path: " +
	"https://github.com/wal-g/wal-g/blob/master/docs/PostgreSQL.md#major-version-upgrade\n" +
	"HINT: otherwise, check that this server is not an old primary or a lagging replica " +
	"and that no other cluster uses the same storage path"

// checkBackupOrder returns an error if storage has a backup with a higher timeline or LSN than the new one.
// By default `delete` sorts backups from all alive storages in this order and would delete the new backup before the old ones.
func (bh *BackupHandler) checkBackupOrder(ctx context.Context, rootFolder storage.Folder, backupName string) error {
	if !bh.Arguments.checkBackupOrder {
		return nil
	}

	backups, err := getBackupsFromAliveStorages(ctx, rootFolder, bh.Arguments.backupsFolder)
	if err != nil {
		return fmt.Errorf("failed to check the timeline and LSN of backups in storage: %w", err)
	}

	newBackup := storage.NewLocalObject(backupName, time.Time{}, 0)
	highest, highestStorage, higherCount := newBackup, "", 0
	for _, backup := range backups {
		object := storage.NewLocalObject(backup.BackupName, time.Time{}, 0)
		if !timelineAndSegmentNoLess(newBackup, object) {
			continue
		}
		higherCount++
		if timelineAndSegmentNoLess(highest, object) {
			highest, highestStorage = object, backup.StorageName
		}
	}
	if higherCount == 0 {
		return nil
	}
	return fmt.Errorf("storage has %d backup(s) with a higher timeline or LSN than the new backup %s, "+
		"the highest is %s in storage %s\n%s",
		higherCount, backupName, highest.GetName(), highestStorage, backupOrderHint)
}

// getBackupsFromAliveStorages returns backups from all alive storages, not only from the one the new backup goes to.
// If another storage cannot be listed, it logs a warning and skips that storage.
func getBackupsFromAliveStorages(ctx context.Context, uploadFolder storage.Folder, backupsFolder string,
) ([]internal.BackupTime, error) {
	uploadStorage, err := multistorage.UsedStorage(uploadFolder)
	if err != nil {
		return nil, err
	}
	aliveFolder, err := multistorage.UseAllAliveStorages(ctx, uploadFolder)
	if err != nil {
		return nil, err
	}

	backups, err := internal.GetBackups(ctx, uploadFolder.GetSubFolder(backupsFolder))
	if _, noBackups := err.(internal.NoBackupsFoundError); err != nil && !noBackups {
		return nil, err
	}
	for _, name := range multistorage.UsedStorages(aliveFolder) {
		if name == uploadStorage {
			continue
		}
		var storageBackups []internal.BackupTime
		folder, err := multistorage.UseSpecificStorage(ctx, name, aliveFolder)
		if err == nil {
			storageBackups, err = internal.GetBackups(ctx, folder.GetSubFolder(backupsFolder))
		}
		if _, noBackups := err.(internal.NoBackupsFoundError); err != nil && !noBackups {
			tracelog.WarningLogger.Printf("Failed to check the timeline and LSN of backups in storage %s: %v", name, err)
			continue
		}
		backups = append(backups, storageBackups...)
	}
	return backups, nil
}

// CheckArchiveCommand verifies the archive_mode and archive_command settings.
func (bh *BackupHandler) CheckArchiveCommand(ctx context.Context) error {
	// Check if the server is in recovery mode (standby)
	standby, err := bh.Workers.QueryRunner.IsStandby(ctx)
	if err != nil {
		tracelog.ErrorLogger.Printf("CheckArchiveCommand: failed to determine standby mode: %v", err)
		return err
	}

	if standby {
		// If the server is in standby mode, no further checks are needed
		tracelog.DebugLogger.Println("Server is in standby mode. Skipping archive settings checks.")
		return nil
	}

	// Retrieve the current archive_mode setting
	archiveMode, err := bh.Workers.QueryRunner.GetArchiveMode(ctx)
	if err != nil {
		tracelog.ErrorLogger.Printf("CheckArchiveCommand: failed to get archive_mode: %v", err)
		return err
	}

	// Check if archive_mode is enabled
	if archiveMode != "on" && archiveMode != "always" {
		tracelog.WarningLogger.Println(
			"archive_mode is not enabled. This may cause inconsistent backups. " +
				"Please consider configuring WAL archiving.")
	} else {
		// Retrieve the current archive_command setting
		archiveCommand, err := bh.Workers.QueryRunner.GetArchiveCommand(ctx)
		if err != nil {
			tracelog.ErrorLogger.Printf("CheckArchiveCommand: failed to get archive_command: %v", err)
			return err
		}

		// Check if archive_command is properly configured
		if len(archiveCommand) == 0 || archiveCommand == "(disabled)" {
			tracelog.WarningLogger.Println(
				"archive_command is not configured. This may cause inconsistent backups. " +
					"Please consider configuring WAL archiving.")
		} else {
			tracelog.DebugLogger.Println("WAL archiving settings are configured.")
		}
	}

	return nil
}

func addSignalListener(errCh chan error) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM, syscall.SIGQUIT)

	go func() {
		sig := <-sigCh
		errCh <- fmt.Errorf("received interruption signal: %s", sig)
	}()
}

func addPgIsAliveChecker(ctx context.Context, queryRunner *PgQueryRunner, errCh chan error) {
	if !viper.IsSet(conf.PgAliveCheckInterval) {
		return
	}
	stateUpdateInterval, err := conf.GetDurationSetting(conf.PgAliveCheckInterval)
	tracelog.ErrorLogger.FatalOnError(err)
	tracelog.InfoLogger.Printf("Initializing the PG alive checker (interval=%s)...", stateUpdateInterval)
	pgWatcher := NewPgWatcher(ctx, queryRunner, stateUpdateInterval)

	go func() {
		err, ok := <-pgWatcher.Err
		// Normal backup completion cancels the watcher before closing the
		// connection; do not report that cleanup as a failed backup.
		if !ok || ctx.Err() != nil {
			return
		}
		errCh <- fmt.Errorf("PG alive check failed: %v", err)
	}()
}
