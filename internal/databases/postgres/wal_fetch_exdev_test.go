package postgres

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	conf "github.com/wal-g/wal-g/internal/config"
)

func prepareCachedWAL(t *testing.T, name string) (prefetchedPath, location string, dataFromPrefetch, dataFromStorage []byte) {
	t.Helper()
	dir := t.TempDir()
	old := viper.Get(conf.PrefetchDir)
	viper.Set(conf.PrefetchDir, dir)
	t.Cleanup(func() { viper.Set(conf.PrefetchDir, old) })

	dataFromPrefetch = make([]byte, WalSegmentSize)
	binary.LittleEndian.PutUint32(dataFromPrefetch, 0xD119)
	dataFromPrefetch[len(dataFromPrefetch)-1] = 1
	dataFromStorage = make([]byte, WalSegmentSize)
	binary.LittleEndian.PutUint32(dataFromStorage, 0xD119)
	dataFromStorage[len(dataFromStorage)-1] = 2

	prefetchDir, _, _, prefetchedPath := getPrefetchLocations(dir, name)
	require.NoError(t, os.MkdirAll(prefetchDir, 0700))
	require.NoError(t, os.WriteFile(prefetchedPath, dataFromPrefetch, 0600))
	location = filepath.Join(t.TempDir(), "RECOVERYXLOG")
	return prefetchedPath, location, dataFromPrefetch, dataFromStorage
}

func replaceRename(t *testing.T, err error) {
	t.Helper()
	old := renameFile
	renameFile = func(oldpath, newpath string) error {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: err}
	}
	t.Cleanup(func() { renameFile = old })
}

func TestWALFetchCopiesPrefetchedFileAcrossFilesystems(t *testing.T) {
	name := "000000010000000000000003"
	prefetchedPath, location, dataFromPrefetch, dataFromStorage := prepareCachedWAL(t, name)
	replaceRename(t, crossDeviceTestError)
	f := &prefetchTestFolder{data: dataFromStorage}

	err := HandleWALFetch(t.Context(), internal.NewFolderReader(f), name, location, NopPrefetcher{})
	require.NoError(t, err)

	body, err := os.ReadFile(location)
	require.NoError(t, err)
	require.Equal(t, dataFromPrefetch, body, "the cached segment must be copied")
	_, err = os.Stat(prefetchedPath)
	require.True(t, os.IsNotExist(err), "the copied segment must leave the cache: %v", err)
	require.Zero(t, f.calls.Load(), "a copied segment must not be downloaded")
}

func TestWALFetchDownloadsWhenCopyFails(t *testing.T) {
	name := "000000010000000000000003"
	_, location, _, dataFromStorage := prepareCachedWAL(t, name)
	replaceRename(t, crossDeviceTestError)
	oldCopy := copyPrefetched
	copyPrefetched = func(_, dst string) error {
		require.NoError(t, os.WriteFile(dst, []byte("partial"), 0600))
		return syscall.ENOSPC
	}
	t.Cleanup(func() { copyPrefetched = oldCopy })
	f := &prefetchTestFolder{data: dataFromStorage}

	err := HandleWALFetch(t.Context(), internal.NewFolderReader(f), name, location, NopPrefetcher{})
	require.NoError(t, err)

	body, err := os.ReadFile(location)
	require.NoError(t, err)
	require.Equal(t, dataFromStorage, body, "the segment must be downloaded from storage")
	require.Positive(t, f.calls.Load())
}
