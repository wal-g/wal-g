package storagetools

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/compression/lz4"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

func assertNoBackslashKeys(t *testing.T, kvs *memory.KVS) {
	t.Helper()
	kvs.Range(func(key string, _ memory.TimeStampedData) bool {
		require.NotContains(t, key, "\\", "stored object key must use POSIX separators")
		return true
	})
}

func TestHandlePutObjectUsesPOSIXPaths(t *testing.T) {
	t.Run("nested relative destination path", func(t *testing.T) {
		kvs := memory.NewKVS()
		folder := memory.NewFolder("test/", kvs)
		uploader := internal.NewRegularUploader(compression.Compressors[lz4.AlgorithmName], folder)

		err := HandlePutObject(t.Context(), strings.NewReader("payload"), "nested/dir/file.txt", uploader, false, false, true)
		require.NoError(t, err)

		exists, err := folder.Exists(t.Context(), "nested/dir/file.txt.lz4")
		require.NoError(t, err)
		require.True(t, exists)
		assertNoBackslashKeys(t, kvs)

		uploader2 := internal.NewRegularUploader(compression.Compressors[lz4.AlgorithmName], folder)
		err = HandlePutObject(t.Context(), strings.NewReader("payload2"), "nested/dir/file.txt", uploader2, false, false, true)
		require.ErrorContains(t, err, "already exists")
	})

	t.Run("leading slash destination paths", func(t *testing.T) {
		cases := []struct {
			dstPath string
			wantObj string
		}{
			{dstPath: "/nested/dir/leading.txt", wantObj: "nested/dir/leading.txt.lz4"},
			{dstPath: "/top.txt", wantObj: "top.txt.lz4"},
		}
		for _, tc := range cases {
			t.Run(tc.dstPath, func(t *testing.T) {
				kvs := memory.NewKVS()
				folder := memory.NewFolder("test/", kvs)
				uploader := internal.NewRegularUploader(compression.Compressors[lz4.AlgorithmName], folder)

				err := HandlePutObject(t.Context(), bytes.NewBufferString("payload"), tc.dstPath, uploader, false, false, true)
				require.NoError(t, err)

				exists, err := folder.Exists(t.Context(), tc.wantObj)
				require.NoError(t, err)
				require.True(t, exists)
				assertNoBackslashKeys(t, kvs)
			})
		}
	})
}
