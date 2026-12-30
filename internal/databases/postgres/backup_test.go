package postgres_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/testtools"
	"github.com/wal-g/wal-g/utility"
)

func getMockBackupFromFiles(files internal.BackupFileList) postgres.Backup {
	return postgres.Backup{
		SentinelDto:      &postgres.BackupSentinelDto{},
		FilesMetadataDto: &postgres.FilesMetadataDto{Files: files},
	}
}

func TestGetFilesToUnwrap_SimpleFile(t *testing.T) {
	backup := getMockBackupFromFiles(testtools.NewBackupFileListBuilder().WithSimple().Build())

	files, _ := backup.GetFilesToUnwrap(t.Context(), "")
	assert.Contains(t, files, testtools.SimplePath)
}

func TestGetFilesToUnwrap_IncrementedFile(t *testing.T) {
	backup := getMockBackupFromFiles(testtools.NewBackupFileListBuilder().WithIncremented().Build())

	files, _ := backup.GetFilesToUnwrap(t.Context(), "")
	assert.Contains(t, files, testtools.IncrementedPath)
}

func TestGetFilesToUnwrap_SkippedFile(t *testing.T) {
	backup := getMockBackupFromFiles(testtools.NewBackupFileListBuilder().WithSkipped().Build())

	files, _ := backup.GetFilesToUnwrap(t.Context(), "")
	assert.Contains(t, files, testtools.SkippedPath)
}

func TestGetFilesToUnwrap_UnwrapAll(t *testing.T) {
	backup := getMockBackupFromFiles(testtools.NewBackupFileListBuilder().Build())

	files, _ := backup.GetFilesToUnwrap(t.Context(), "")
	assert.True(t, files == nil)
}

func TestGetFilesToUnwrap_NoMoreFiles(t *testing.T) {
	backup := getMockBackupFromFiles(testtools.NewBackupFileListBuilder().
		WithSimple().
		WithIncremented().
		WithSkipped().
		Build())

	files, _ := backup.GetFilesToUnwrap(t.Context(), "")
	expected := map[string]bool{
		testtools.SimplePath:      true,
		testtools.IncrementedPath: true,
		testtools.SkippedPath:     true,
	}
	for utilityPath := range postgres.UtilityFilePaths {
		expected[utilityPath] = true
	}
	assert.Equal(t, expected, files)
}

func TestCheckExistenceWhenBackupExists(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_000")
	require.NoError(t, err)
	exists, err := backup.CheckExistence(t.Context())
	assert.NoError(t, err)
	assert.True(t, exists)
}

func TestCheckExistenceWhenBackupNotExists(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_321")
	require.NoError(t, err)
	exists, err := backup.CheckExistence(t.Context())
	assert.NoError(t, err)
	assert.False(t, exists)
}

func TestGetTarNames(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_456")
	require.NoError(t, err)
	tarNames, err := backup.GetTarNames(t.Context())
	assert.NoError(t, err)
	assert.ElementsMatch(t, []string{"1", "2", "3"}, tarNames)
}

func TestIsPgControlRequired(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_456")
	require.NoError(t, err)
	_, err = backup.GetSentinel(t.Context())
	assert.NoError(t, err)
	assert.True(t, postgres.IsPgControlRequired(backup))
}

func TestIsPgControlNotRequiredForWALEBackups(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_000000010000DD170000000C_00743784")
	require.NoError(t, err)
	backup.SentinelDto = &postgres.BackupSentinelDto{}
	assert.False(t, postgres.IsPgControlRequired(backup))
}

func TestFetchSentinel(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	expectedSentinel := postgres.BackupSentinelDto{}
	expectedSentinelJson, _ := json.Marshal(expectedSentinel)
	_ = folder.PutObject(t.Context(), "base_789454598_backup_stop_sentinel.json", bytes.NewReader(expectedSentinelJson))
	backup, err := postgres.NewBackup(folder, "base_789454598")
	require.NoError(t, err)

	actualSentinel, err := backup.GetSentinel(t.Context())

	assert.NoError(t, err)
	assert.Equal(t, expectedSentinel, actualSentinel)
}

func TestGetSentinelAndFilesMetadataMissingFile(t *testing.T) {
	for _, tt := range []struct {
		name     string
		sentinel string
		required bool
	}{
		{"v2", `{"Version":2}`, true},
		{"tracking disabled", `{"Version":2,"FilesMetadataDisabled":true}`, false},
		{"unversioned", `{"LSN":42}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			folder := testtools.MakeDefaultInMemoryStorageFolder()
			backup, err := postgres.NewBackup(folder, "base_123")
			require.NoError(t, err)
			require.NoError(t, folder.PutObject(t.Context(), backup.Name+utility.SentinelSuffix, bytes.NewBufferString(tt.sentinel)))

			_, _, err = backup.GetSentinelAndFilesMetadata(t.Context())
			if tt.required {
				var missing storage.ObjectNotFoundError
				require.ErrorAs(t, err, &missing)
				assert.ErrorContains(t, err, postgres.FilesMetadataName)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGetSentinelAndFilesMetadataLegacyFields(t *testing.T) {
	const sentinel = `{
		"DeltaFrom": "base_123", "DeltaFullName": "base_123", "DeltaCount": 1,
		"DeltaFromLSN": 42, "Files": {"/base/1/123": {"IsSkipped": true}},
		"spec": {"base_prefix": "/pgdata", "tablespaces": []}
	}`
	folder := testtools.MakeDefaultInMemoryStorageFolder()
	backup, err := postgres.NewBackup(folder, "base_456_D_123")
	require.NoError(t, err)
	require.NoError(t, folder.PutObject(t.Context(), backup.Name+utility.SentinelSuffix, bytes.NewBufferString(sentinel)))

	dto, files, err := backup.GetSentinelAndFilesMetadata(t.Context())
	require.NoError(t, err)
	require.NotNil(t, dto.TablespaceSpec)
	require.NotNil(t, dto.IncrementFromLSN)
	assert.Equal(t, postgres.LSN(42), *dto.IncrementFromLSN)
	assert.True(t, files.Files["/base/1/123"].IsSkipped)
}

func TestFetchSentinelReturnErrorWhenSentinelNotExist(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), "base_78934085033849")
	require.NoError(t, err)
	_, err = backup.GetSentinel(t.Context())

	assert.Error(t, err)
}

func TestFetchSentinelReturnErrorWhenSentinelUnmarshallable(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	backupName := "base_000"
	backup, err := postgres.NewBackup(folder.GetSubFolder(utility.BaseBackupPath), backupName)
	require.NoError(t, err)
	errorMessage := fmt.Sprintf("failed to fetch dto from %s", backupName+utility.SentinelSuffix)

	_, err = backup.GetSentinel(t.Context())

	assert.Error(t, err)
	assert.Equal(t, errorMessage, err.Error()[:len(errorMessage)])
}

func TestGetLatestBackupName(t *testing.T) {
	var folder = testtools.MakeDefaultInMemoryStorageFolder()
	backupNames := []string{"base_123", "base_456", "base000"}
	for _, nameBackupPrefix := range backupNames {
		nameBackup := nameBackupPrefix + utility.SentinelSuffix
		_ = folder.PutObject(t.Context(), nameBackup, &bytes.Buffer{})

		latestBackup, err := internal.GetLatestBackup(t.Context(), folder)
		assert.NoError(t, err)
		assert.Equal(t, nameBackupPrefix, latestBackup.Name)
	}
}

func TestGetLatestBackupNameNoBackupsInFolder(t *testing.T) {
	folder := testtools.MakeDefaultInMemoryStorageFolder()
	baseBackupFolder := folder.GetSubFolder(utility.BaseBackupPath)
	backup, err := internal.GetLatestBackup(t.Context(), baseBackupFolder)

	assert.Error(t, err, internal.NoBackupsFoundError{})
	assert.Equal(t, backup.Name, "")
}

func TestGetLastBackupNameWithGarbage(t *testing.T) {
	folder := testtools.CreateMockStorageFolder(t.Context())
	subFolder := folder.GetSubFolder(utility.BaseBackupPath)
	latestBackup, err := internal.GetLatestBackup(t.Context(), subFolder)

	assert.NoError(t, err)
	assert.Equal(t, "base_000", latestBackup.Name)
}
