package postgres_test

import (
	"bytes"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

const missingTarsTestBackupName = "base_000000010000000000000002"

func newBackupWithTars(t *testing.T, tarFileSets map[string][]string, storedTars ...string) postgres.Backup {
	folder := memory.NewFolder("", memory.NewKVS())
	for _, tarName := range storedTars {
		err := folder.PutObject(t.Context(),
			missingTarsTestBackupName+internal.TarPartitionFolderName+tarName, &bytes.Buffer{})
		require.NoError(t, err)
	}
	backup, err := postgres.NewBackup(folder, missingTarsTestBackupName)
	require.NoError(t, err)
	backup.SentinelDto = &postgres.BackupSentinelDto{}
	backup.FilesMetadataDto = &postgres.FilesMetadataDto{TarFileSets: tarFileSets}
	return backup
}

func setFailOnTarsCheck(t *testing.T) {
	old := viper.Get(conf.FailOnTarsCheckSetting)
	viper.Set(conf.FailOnTarsCheckSetting, true)
	t.Cleanup(func() { viper.Set(conf.FailOnTarsCheckSetting, old) })
}

func tarStoragePaths(tars []internal.ReaderMaker) []string {
	paths := make([]string, 0, len(tars))
	for _, tar := range tars {
		paths = append(paths, tar.StoragePath())
	}
	return paths
}

func getTarsToExtract(t *testing.T, failOnTarsCheck bool, backup postgres.Backup, filesToUnwrap map[string]bool,
	skipRedundantTars bool) (concurrent []string, sequential []string, err error) {
	concurrentTars, sequentialTars, err := postgres.FilesToExtractProviderImpl{FailOnTarsCheck: failOnTarsCheck}.Get(
		t.Context(), backup, filesToUnwrap, skipRedundantTars)
	return tarStoragePaths(concurrentTars), tarStoragePaths(sequentialTars), err
}

var regularTarFileSets = map[string][]string{
	"part_001.tar.br":     {"base/1/1"},
	"part_002.tar.br":     {"base/1/2"},
	"part_003.tar.br":     {"base/1/3"},
	"backup_label.tar.br": {"backup_label", "tablespace_map"},
}

func TestFilesToExtractProvider_AllTarsPresent(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "part_002.tar.br", "part_003.tar.br", "backup_label.tar.br", "pg_control.tar.br")

	concurrent, sequential, err := getTarsToExtract(t, false, backup, nil, false)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"part_001.tar.br", "part_002.tar.br", "part_003.tar.br"}, concurrent)
	assert.ElementsMatch(t, []string{"pg_control.tar.br", "backup_label.tar.br"}, sequential)
}

func TestFilesToExtractProvider_MissingTars(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "backup_label.tar.br", "pg_control.tar.br")

	_, _, err := getTarsToExtract(t, true, backup, nil, false)

	var missingTarsErr postgres.MissingTarsError
	require.ErrorAs(t, err, &missingTarsErr)
	assert.Contains(t, err.Error(), missingTarsTestBackupName)
	assert.Contains(t, err.Error(), "[part_002.tar.br part_003.tar.br]")
}

// The backup_label tar is required only from the restored backup,
// not from the parents of a delta backup, so the provider does not check it.
func TestFilesToExtractProvider_MissingBackupLabelTarIsNotChecked(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "part_002.tar.br", "part_003.tar.br", "pg_control.tar.br")

	for _, skipRedundantTars := range []bool{false, true} {
		_, sequential, err := getTarsToExtract(t, true, backup, map[string]bool{"base/1/1": true}, skipRedundantTars)

		require.NoError(t, err)
		assert.Equal(t, []string{"pg_control.tar.br"}, sequential)
	}
}

func TestFilesToExtractProvider_EmptyTarFileSets(t *testing.T) {
	backup := newBackupWithTars(t, nil, "part_001.tar.br", "pg_control.tar.br")

	concurrent, sequential, err := getTarsToExtract(t, false, backup, nil, false)

	require.NoError(t, err)
	assert.Equal(t, []string{"part_001.tar.br"}, concurrent)
	assert.Equal(t, []string{"pg_control.tar.br"}, sequential)
}

func TestFilesToExtractProvider_EmptyTarNameIsIgnored(t *testing.T) {
	tarFileSets := map[string][]string{
		"":                {},
		"part_001.tar.br": {"base/1/1"},
	}
	backup := newBackupWithTars(t, tarFileSets, "part_001.tar.br", "pg_control.tar.br")

	concurrent, _, err := getTarsToExtract(t, false, backup, nil, false)

	require.NoError(t, err)
	assert.Equal(t, []string{"part_001.tar.br"}, concurrent)
}

func TestFilesToExtractProvider_ExtraTarInStorage(t *testing.T) {
	tarFileSets := map[string][]string{
		"part_001.tar.br": {"base/1/1"},
	}
	backup := newBackupWithTars(t, tarFileSets, "part_001.tar.br", "copy_0.tar.br", "pg_control.tar.br")

	concurrent, _, err := getTarsToExtract(t, false, backup, nil, false)

	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"part_001.tar.br", "copy_0.tar.br"}, concurrent)
}

func TestFilesToExtractProvider_SkipRedundantTars_MissingUnneededTar(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "backup_label.tar.br", "pg_control.tar.br")
	filesToUnwrap := map[string]bool{"base/1/1": true}

	concurrent, sequential, err := getTarsToExtract(t, true, backup, filesToUnwrap, true)

	require.NoError(t, err)
	assert.Equal(t, []string{"part_001.tar.br"}, concurrent)
	assert.ElementsMatch(t, []string{"pg_control.tar.br", "backup_label.tar.br"}, sequential)
}

func TestFilesToExtractProvider_SkipRedundantTars_MissingNeededTar(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "part_003.tar.br", "backup_label.tar.br", "pg_control.tar.br")
	filesToUnwrap := map[string]bool{"base/1/1": true, "base/1/2": true}

	_, _, err := getTarsToExtract(t, true, backup, filesToUnwrap, true)

	var missingTarsErr postgres.MissingTarsError
	require.ErrorAs(t, err, &missingTarsErr)
	assert.Contains(t, err.Error(), "[part_002.tar.br]")
}

func TestFilesToExtractProvider_MissingTarsWarnByDefault(t *testing.T) {
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "backup_label.tar.br", "pg_control.tar.br")

	concurrent, sequential, err := getTarsToExtract(t, false, backup, nil, false)

	require.NoError(t, err)
	assert.Equal(t, []string{"part_001.tar.br"}, concurrent)
	assert.ElementsMatch(t, []string{"pg_control.tar.br", "backup_label.tar.br"}, sequential)
}

func TestExtractProvider_FailOnTarsCheckSetting(t *testing.T) {
	setFailOnTarsCheck(t)
	backup := newBackupWithTars(t, regularTarFileSets,
		"part_001.tar.br", "backup_label.tar.br", "pg_control.tar.br")

	_, _, _, err := postgres.ExtractProviderImpl{}.Get(t.Context(), backup, nil, false, t.TempDir(), false)

	var missingTarsErr postgres.MissingTarsError
	require.ErrorAs(t, err, &missingTarsErr)
}
