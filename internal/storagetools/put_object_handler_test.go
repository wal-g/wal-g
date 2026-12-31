package storagetools

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/compression/lz4"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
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

func TestHandlePutObjectChecksStoredName(t *testing.T) {
	put := func(folder storage.Folder, content, dstPath string, overwrite, compress bool) error {
		uploader := internal.NewRegularUploader(compression.Compressors[lz4.AlgorithmName], folder)
		return HandlePutObject(t.Context(), strings.NewReader(content), dstPath, uploader, overwrite, false, compress)
	}
	read := func(folder storage.Folder, name string) string {
		reader, err := folder.ReadObject(t.Context(), name)
		require.NoError(t, err)
		defer reader.Close()
		content, err := io.ReadAll(reader)
		require.NoError(t, err)
		return string(content)
	}

	t.Run("uncompressed object is not overwritten without the flag", func(t *testing.T) {
		folder := memory.NewFolder("test/", memory.NewKVS())
		require.NoError(t, put(folder, "first", "dir/file", false, false))

		require.ErrorContains(t, put(folder, "second", "dir/file", false, false), "object dir/file already exists")
		require.Equal(t, "first", read(folder, "dir/file"))

		require.NoError(t, put(folder, "third", "dir/file", true, false))
		require.Equal(t, "third", read(folder, "dir/file"))
	})

	t.Run("compressed and uncompressed objects do not conflict", func(t *testing.T) {
		folder := memory.NewFolder("test/", memory.NewKVS())
		require.NoError(t, put(folder, "compressed", "dir/file", false, true))
		require.NoError(t, put(folder, "plain", "dir/file", false, false))
		require.Equal(t, "plain", read(folder, "dir/file"))
	})

	// S3 appends the object path to the folder path as is, so the leading slash has to be gone before the check.
	t.Run("leading slash", func(t *testing.T) {
		folder := &recordingFolder{Folder: memory.NewFolder("test/", memory.NewKVS())}
		require.NoError(t, put(folder, "payload", "/dir/file", false, true))
		require.Equal(t, []string{"dir/file.lz4"}, folder.checked)
	})
}

type recordingFolder struct {
	storage.Folder
	checked []string
}

func (f *recordingFolder) Exists(ctx context.Context, name string) (bool, error) {
	f.checked = append(f.checked, name)
	return f.Folder.Exists(ctx, name)
}
