package postgres

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/utility"
)

func TestDaemonArchiverReadsRotatedPGPKey(t *testing.T) {
	archiveTestConfig(t)
	files := archiveTestFiles(t, 2)
	key, err := os.ReadFile("../../../test/testdata/waleGpgKey")
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), "key.asc")
	require.NoError(t, os.WriteFile(keyPath, key, 0600))
	pgdata := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(pgdata, "pg_wal"), 0700))
	for k, val := range map[string]any{
		conf.PgDataSetting:            pgdata,
		conf.PgpKeyPathSetting:        keyPath,
		conf.CompressionMethodSetting: "lz4",
		conf.UseWalDeltaSetting:       false,
		conf.UploadConcurrencySetting: 1,
	} {
		old := viper.Get(k)
		viper.Set(k, val)
		t.Cleanup(func() { viper.Set(k, old) })
	}
	st := memory.NewStorage("", memory.NewKVS())
	multi, err := multistorage.NewStorage(&multistorage.Config{}, st, nil)
	require.NoError(t, err)
	defer multi.Close()
	a, err := configureDaemonArchiver(t.Context(), multi)
	require.NoError(t, err)
	defer a.Close()

	archiveTestPush(t, a, files[0])
	require.NoError(t, os.WriteFile(keyPath, []byte("invalid key"), 0600))
	require.ErrorContains(t, a.Push(t.Context(), files[1]), "parse OpenPGP upload key")
	folder := st.RootFolder().GetSubFolder(utility.WalPath)
	exists, err := folder.Exists(t.Context(), filepath.Base(files[1])+".lz4")
	require.NoError(t, err)
	require.False(t, exists)

	require.NoError(t, os.WriteFile(keyPath, key, 0600))
	archiveTestPush(t, a, files[1])
	decoded, err := internal.DownloadAndDecompressStorageFile(
		t.Context(), internal.NewFolderReader(folder), filepath.Base(files[1]))
	require.NoError(t, err)
	defer decoded.Close()
	body, err := io.ReadAll(decoded)
	require.NoError(t, err)
	require.Equal(t, "test WAL", string(body))
}
