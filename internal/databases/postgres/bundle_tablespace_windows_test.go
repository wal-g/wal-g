//go:build windows

package postgres

import (
	"archive/tar"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/compression/zstd"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/utility"
)

func TestBundleWalk_WindowsTablespaceJunction(t *testing.T) {
	for _, tc := range []struct {
		name      string
		slashPath bool
	}{
		{name: "forward_slashes", slashPath: true},
		{name: "native_backslashes", slashPath: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			pgData := filepath.Join(root, "pgdata")
			tblspcDir := filepath.Join(pgData, TablespaceFolder)
			globalDir := filepath.Join(pgData, "global")
			tsTarget := filepath.Join(root, "ts1")
			tsSubdir := filepath.Join(tsTarget, "PG_18_test", "16414")

			require.NoError(t, os.MkdirAll(tblspcDir, 0750))
			require.NoError(t, os.MkdirAll(globalDir, 0750))
			require.NoError(t, os.MkdirAll(tsSubdir, 0750))
			require.NoError(t, os.WriteFile(filepath.Join(globalDir, PgControl), []byte("pgcontrol"), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(tsSubdir, "16450"), []byte("tablespace-data"), 0600))

			junctionPath := filepath.Join(tblspcDir, "16415")
			require.NoError(t, createDirectoryJunction(tsTarget, junctionPath))

			// Confirm Go on Windows reports the NTFS junction as ModeIrregular, which
			// previously caused tar.FileInfoHeader to fail with "unknown file mode ?rw-rw-rw-".
			lstatInfo, err := os.Lstat(junctionPath)
			require.NoError(t, err)
			require.NotZero(t, lstatInfo.Mode()&os.ModeIrregular)

			walkRoot := pgData
			if tc.slashPath {
				walkRoot = filepath.ToSlash(pgData)
			}

			kvs := memory.NewKVS()
			folder := memory.NewFolder("in_memory/", kvs).GetSubFolder(utility.BaseBackupPath)
			compressor := compression.Compressors[zstd.AlgorithmName]
			require.NotNil(t, compressor)
			uploader := internal.NewRegularUploader(compressor, folder)

			bundle := NewBundle(walkRoot, nil, "", nil, nil, false, 1024*1024)
			tarBallMaker := internal.NewStorageTarBallMaker("base_test", uploader)
			require.NoError(t, bundle.StartQueue(tarBallMaker))
			composerMaker := NewRegularTarBallComposerMaker(
				NewTarBallFilePackerOptions(false, false, false),
				&internal.RegularBundleFiles{},
				internal.NewRegularTarFileSets(),
			)
			require.NoError(t, bundle.SetupComposer(t.Context(), composerMaker))

			require.NoError(t, filepath.Walk(walkRoot, bundle.HandleWalkedFSObject))

			tarFileSets, err := bundle.FinishTarComposer()
			require.NoError(t, err)
			require.NoError(t, bundle.FinishQueue())
			uploader.Finish()
			assert.False(t, uploader.Failed())
			assert.NotEmpty(t, tarFileSets.Get())

			assert.Equal(t, []string{"16415"}, bundle.TablespaceSpec.TablespaceNames())
			loc, ok := bundle.TablespaceSpec.location("16415")
			require.True(t, ok)
			assert.Equal(t, utility.NormalizePath(filepath.ToSlash(tsTarget)), loc.Location)
			assert.Equal(t, "pg_tblspc/16415", loc.Symlink)

			entries := readTarEntriesFromKVS(t, kvs, compressor)
			assert.Contains(t, entries, "/pg_tblspc")
			assert.Equal(t, "tablespace-data", string(entries["/pg_tblspc/16415/PG_18_test/16414/16450"]))
			assert.NotContains(t, entries, "/pg_tblspc/16415")

			// Verify prefaultWalkedFSObject skips irregular junction entries safely.
			require.NoError(t, bundle.StartQueue(internal.NewNopTarBallMaker()))
			require.NoError(t, filepath.Walk(walkRoot, func(path string, info os.FileInfo, walkErr error) error {
				return bundle.prefaultWalkedFSObject(t.Context(), path, info, walkErr)
			}))
			require.NoError(t, bundle.FinishQueue())
		})
	}
}

func readTarEntriesFromKVS(t *testing.T, kvs *memory.KVS, compressor compression.Compressor) map[string][]byte {
	t.Helper()
	dec := compression.GetDecompressorByCompressor(compressor)
	entries := make(map[string][]byte)

	kvs.Range(func(key string, value memory.TimeStampedData) bool {
		if !strings.Contains(key, "tar_partitions/") {
			return true
		}
		dataBytes := value.Data.Bytes()
		decompressed, err := dec.Decompress(bytes.NewReader(dataBytes))
		require.NoError(t, err)

		tr := tar.NewReader(decompressed)
		for {
			hdr, err := tr.Next()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			data, err := io.ReadAll(tr)
			require.NoError(t, err)
			entries[hdr.Name] = data
		}
		require.NoError(t, decompressed.Close())
		return true
	})
	return entries
}
