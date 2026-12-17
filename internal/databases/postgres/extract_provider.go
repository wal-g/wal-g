package postgres

import (
	"context"

	"github.com/spf13/viper"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
)

type ExtractProvider interface {
	Get(ctx context.Context, backup Backup, filesToUnwrap map[string]bool, skipRedundantTars bool,
		dbDataDir string, createNewIncrementalFiles bool) (
		interpreter IncrementalTarInterpreter,
		concurrentTarsToExtract []internal.ReaderMaker,
		sequentialTarsToExtract []internal.ReaderMaker,
		err error)
}

type ExtractProviderImpl struct {
	FilesToExtractProviderImpl
}

func (t ExtractProviderImpl) Get(
	ctx context.Context,
	backup Backup,
	filesToUnwrap map[string]bool,
	skipRedundantTars bool,
	dbDataDir string,
	createNewIncrementalFiles bool,
) (IncrementalTarInterpreter, []internal.ReaderMaker, []internal.ReaderMaker, error) {
	interpreter := t.getTarInterpreter(dbDataDir, backup, filesToUnwrap, createNewIncrementalFiles)
	filesProvider := t.FilesToExtractProviderImpl
	filesProvider.FailOnTarsCheck = viper.GetBool(conf.FailOnTarsCheckSetting)
	concurrentTarsToExtract, sequentialTarsToExtract, err := filesProvider.Get(ctx, backup, filesToUnwrap, skipRedundantTars)
	return interpreter, concurrentTarsToExtract, sequentialTarsToExtract, err
}

func (t ExtractProviderImpl) getTarInterpreter(dbDataDir string, backup Backup,
	filesToUnwrap map[string]bool, createNewIncrementalFiles bool) IncrementalTarInterpreter {
	return NewFileTarInterpreter(dbDataDir, *backup.SentinelDto, *backup.FilesMetadataDto,
		filesToUnwrap, createNewIncrementalFiles)
}
