package postgres

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/utility"
)

func createTempDir(prefix string) (name string, err error) {
	cwd, err := filepath.Abs("./")
	if err != nil {
		return "", err
	}

	dir, err := os.MkdirTemp(cwd, prefix)
	if err != nil {
		return "", err
	}

	return dir, nil
}

func TestIsDirectoryEmpty_ReturnsTrue_WhenDirectoryIsEmpty(t *testing.T) {
	dir, err := createTempDir("empty")
	assert.NoError(t, err)
	defer os.Remove(dir)

	actual, _ := utility.IsDirectoryEmpty(dir, nil)

	assert.True(t, actual)
}

func TestIsDirectoryEmpty_ReturnsFalse_WhenOneFileIsInDirectory(t *testing.T) {
	dir, err := createTempDir("not_empty")
	assert.NoError(t, err)
	defer os.Remove(dir)

	file, err := os.CreateTemp(dir, "file")
	assert.NoError(t, err)
	defer os.Remove(file.Name())

	actual, _ := utility.IsDirectoryEmpty(dir, nil)

	assert.False(t, actual)
}

func TestIsDirectoryEmpty_ReturnsFalse_WhenSeveralFilesAreInDirectory(t *testing.T) {
	dir, err := createTempDir("not_empty")
	assert.NoError(t, err)
	defer os.Remove(dir)

	for i := 0; i < 3; i++ {
		file, err := os.CreateTemp(dir, "file")
		assert.NoError(t, err)
		defer os.Remove(file.Name())
	}

	actual, _ := utility.IsDirectoryEmpty(dir, nil)

	assert.False(t, actual)
}

func TestIsDirectoryEmpty_ReturnsFalse_WhenNestedDirectoryIsInDirectory(t *testing.T) {
	dir, err := createTempDir("not_empty")
	assert.NoError(t, err)
	defer os.Remove(dir)

	nested, err := os.MkdirTemp(dir, "nested")
	assert.NoError(t, err)
	defer os.Remove(nested)

	actual, _ := utility.IsDirectoryEmpty(dir, nil)

	assert.False(t, actual)
}

func TestIsDirectoryEmpty_ReturnsTrue_WhenDirectoryDoesntExist(t *testing.T) {
	dir, err := createTempDir("not_existing")
	assert.NoError(t, err)

	err = os.Remove(dir)
	assert.NoError(t, err)

	actual, _ := utility.IsDirectoryEmpty(dir, nil)

	assert.True(t, actual)
}

func TestIsDirectoryEmpty_ReturnsTrue_WhenWhitelistFilesInDirectory(t *testing.T) {
	dir, err := createTempDir("whitelisted_dir")
	assert.NoError(t, err)
	defer os.Remove(dir)

	for i := 0; i < 3; i++ {
		file, err := os.CreateTemp(dir, "whitelist_file")
		assert.NoError(t, err)
		defer os.Remove(file.Name())
	}

	whitelistRegexp := regexp.MustCompile(`^whitelist_file`)

	actual, _ := utility.IsDirectoryEmpty(dir, whitelistRegexp)

	assert.True(t, actual)
}

func TestCheckLabelTars(t *testing.T) {
	makeTars := func(names ...string) []internal.ReaderMaker {
		tars := make([]internal.ReaderMaker, 0, len(names))
		for _, name := range names {
			tars = append(tars, internal.NewStorageReaderMaker(nil, name))
		}
		return tars
	}
	newBackup := func(tarFileSets map[string][]string) Backup {
		backup, err := NewBackup(memory.NewFolder("", memory.NewKVS()), "base_000000010000000000000002")
		require.NoError(t, err)
		backup.SentinelDto = &BackupSentinelDto{}
		backup.FilesMetadataDto = &FilesMetadataDto{TarFileSets: tarFileSets}
		return backup
	}
	withLabel := newBackup(map[string][]string{"part_001.tar.br": {"base/1/1"}, "backup_label.tar.br": {"backup_label"}})
	withoutLabel := newBackup(map[string][]string{"part_001.tar.br": {"base/1/1"}, "": nil})

	assert.NoError(t, checkLabelTars(withLabel, UnwrapAll, makeTars("pg_control.tar.br", "backup_label.tar.br")))
	assert.NoError(t, checkLabelTars(withoutLabel, UnwrapAll, makeTars("pg_control.tar")))

	err := checkLabelTars(withLabel, UnwrapAll, makeTars("backup_label.tar.br"))
	assert.ErrorAs(t, err, &PgControlNotFoundError{})

	err = checkLabelTars(withLabel, UnwrapAll, makeTars("pg_control.tar.br"))
	assert.ErrorAs(t, err, &MissingTarsError{})
	assert.ErrorContains(t, err, "[backup_label.tar.br]")

	// Without files metadata only pg_control is checked.
	noMetadata := newBackup(nil)
	noMetadata.FilesMetadataDto = nil
	assert.NoError(t, checkLabelTars(noMetadata, UnwrapAll, makeTars("pg_control.tar.br")))
	err = checkLabelTars(noMetadata, UnwrapAll, nil)
	assert.ErrorAs(t, err, &PgControlNotFoundError{})

	// A full WAL-E backup has no pg_control tar.
	walE, err := NewBackup(memory.NewFolder("", memory.NewKVS()), "base_000000010000000000000002_00000040")
	require.NoError(t, err)
	walE.SentinelDto = &BackupSentinelDto{}
	assert.NoError(t, checkLabelTars(walE, UnwrapAll, nil))

	// With --mask only the requested files are required.
	assert.NoError(t, checkLabelTars(withLabel, map[string]bool{"/PG_VERSION": true}, nil))
	pgControlOnly := map[string]bool{PgControlPath: true}
	assert.NoError(t, checkLabelTars(withLabel, pgControlOnly, makeTars("pg_control.tar.br")))
	err = checkLabelTars(withLabel, pgControlOnly, makeTars("backup_label.tar.br"))
	assert.ErrorAs(t, err, &PgControlNotFoundError{})
}
