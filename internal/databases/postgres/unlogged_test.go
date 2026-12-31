package postgres_test

import (
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/testtools"
)

func writeRelationFiles(t *testing.T, dir string, names ...string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o700))
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("data"), 0o600))
	}
}

func TestWalkSkipsUnloggedRelations(t *testing.T) {
	dataDir := filepath.ToSlash(t.TempDir())

	writeRelationFiles(t, filepath.Join(dataDir, "base", "5"),
		// Unlogged relation, with a second segment.
		"100", "100.1", "100_fsm", "100_fsm.1", "100_vm", "100_init",
		// Permanent relations. 1001 shares a prefix with the unlogged one.
		"1001", "1001.1", "1001_fsm", "1001_vm",
		// Temporary relation, and a file which is not a relation.
		"t3_100", "PG_VERSION")
	// Not a database directory.
	writeRelationFiles(t, filepath.Join(dataDir, "extension"), "100", "100_init")
	expected := []string{
		"/base/5/100_init",
		"/base/5/1001", "/base/5/1001.1", "/base/5/1001_fsm", "/base/5/1001_vm",
		"/base/5/t3_100", "/base/5/PG_VERSION",
		"/extension/100", "/extension/100_init",
	}

	// Symlinks need a privilege on Windows, and WAL-G compares tablespace paths with forward slashes.
	if runtime.GOOS != "windows" {
		require.NoError(t, os.Mkdir(filepath.Join(dataDir, postgres.TablespaceFolder), 0o700))
		for oid, versionDir := range map[string]string{"300": "PG_18_202506291", "301": "GPDB_7_302307241"} {
			tablespaceDir := t.TempDir()
			writeRelationFiles(t, filepath.Join(tablespaceDir, versionDir, "5"), "200", "200.1", "200_init", "201")
			require.NoError(t, os.Symlink(tablespaceDir, filepath.Join(dataDir, postgres.TablespaceFolder, oid)))
			dbDir := path.Join("/", postgres.TablespaceFolder, oid, versionDir, "5")
			expected = append(expected, dbDir+"/200_init", dbDir+"/201")
		}
	}

	for name, composer := range map[string]postgres.TarBallComposerType{
		"regular":  postgres.RegularComposer,
		"rating":   postgres.RatingComposer,
		"copy":     postgres.CopyComposer,
		"database": postgres.DatabaseComposer,
	} {
		t.Run(name, func(t *testing.T) {
			bundle := postgres.NewBundle(dataDir, nil, "", nil, nil, false, 1<<20)
			require.NoError(t, bundle.StartQueue(internal.NewNopTarBallMaker()))
			require.NoError(t, bundle.SetupComposer(t.Context(), setupTestTarBallComposerMaker(composer, false)))
			require.NoError(t, filepath.Walk(dataDir, bundle.HandleWalkedFSObject))
			_, err := bundle.FinishTarComposer()
			require.NoError(t, err)
			require.NoError(t, bundle.FinishQueue())

			var stored []string
			bundle.GetFiles().Range(func(key, _ any) bool {
				relPath := key.(string)
				if info, err := os.Stat(filepath.Join(dataDir, relPath)); err == nil && info.Mode().IsRegular() {
					stored = append(stored, relPath)
				}
				return true
			})
			require.ElementsMatch(t, expected, stored)
		})
	}
}

// A tar of the previous backup which holds data of an unlogged relation must be repacked, not copied.
func TestCopyComposerRepacksTarsWithUnloggedRelations(t *testing.T) {
	dataDir := filepath.ToSlash(t.TempDir())
	dbDir := filepath.Join(dataDir, "base", "5")
	writeRelationFiles(t, dbDir, "100", "100_init", "1001", "1002")

	previousFiles := make(internal.BackupFileList)
	for _, name := range []string{"100", "1001", "1002"} {
		info, err := os.Stat(filepath.Join(dbDir, name))
		require.NoError(t, err)
		previousFiles["/base/5/"+name] = internal.BackupFileDescription{MTime: info.ModTime()}
	}
	previous := getMockBackupFromFiles(previousFiles)
	previous.Name = "previous"
	previous.Folder = testtools.MakeDefaultInMemoryStorageFolder()
	previous.FilesMetadataDto.TarFileSets = map[string][]string{
		"with_unlogged.tar.lz4":    {"/base/5/100", "/base/5/1001"},
		"without_unlogged.tar.lz4": {"/base/5/1002"},
	}
	for tarName := range previous.FilesMetadataDto.TarFileSets {
		tarPath := path.Join(previous.Name, internal.TarPartitionFolderName, tarName)
		require.NoError(t, previous.Folder.PutObject(t.Context(), tarPath, strings.NewReader("tar")))
	}

	bundle := postgres.NewBundle(dataDir, nil, "", nil, nil, false, 1<<20)
	require.NoError(t, bundle.StartQueue(internal.NewNopTarBallMaker()))
	composerMaker := postgres.NewCopyTarBallComposerMaker(previous, "new",
		postgres.NewTarBallFilePackerOptions(false, false, false))
	require.NoError(t, bundle.SetupComposer(t.Context(), composerMaker))
	require.NoError(t, filepath.Walk(dataDir, bundle.HandleWalkedFSObject))
	tarFileSets, err := bundle.FinishTarComposer()
	require.NoError(t, err)
	require.NoError(t, bundle.FinishQueue())

	for tarName, files := range tarFileSets.Get() {
		require.NotContains(t, files, "/base/5/100")
		if strings.HasPrefix(tarName, "copy_") {
			require.Equal(t, []string{"/base/5/1002"}, files)
		}
	}
	_, exists := bundle.GetFiles().Load("/base/5/1001")
	require.True(t, exists)
	copied, _, err := previous.Folder.GetSubFolder("new").GetSubFolder("tar_partitions").ListFolder(t.Context())
	require.NoError(t, err)
	require.Len(t, copied, 1)
}
