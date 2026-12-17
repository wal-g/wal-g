package greenplum_test

import (
	"archive/tar"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/greenplum/pax"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/multistorage/stats"
	"github.com/wal-g/wal-g/internal/walparser"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/zeebo/xxh3"
)

type retentionFolder struct {
	storage.Folder
	keys []string
	err  error
}

func (f *retentionFolder) GetSubFolder(string) storage.Folder {
	return f
}

func (f *retentionFolder) ExtendRetention(_ context.Context, key string) error {
	f.keys = append(f.keys, key)
	return f.err
}

func TestSharedFileSkipRetention(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"failure", errors.New("retention denied")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			primary := &retentionFolder{Folder: memory.NewFolder("", memory.NewKVS())}
			selected := &retentionFolder{Folder: memory.NewFolder("", memory.NewKVS()), err: tc.err}
			root := multistorage.NewFolder(map[string]storage.Folder{
				"primary": primary, "selected": internal.NewLimitedFolder(selected, nil),
			}, stats.NewNopCollector([]string{"primary", "selected"}))
			folder, err := multistorage.UseSpecificStorage(ctx, "selected", root)
			require.NoError(t, err)
			uploader := internal.NewRegularUploader(nil, folder)
			files := &internal.RegularBundleFiles{}
			initial := time.Now().Add(-time.Hour)

			aoHeader := &tar.Header{Name: "1663.1", Size: 100, ModTime: initial}
			aoUploader := ao.NewStorageUploader(uploader, ao.BackupFiles{
				aoHeader.Name: {StoragePath: "old_aoseg", MTime: initial, EOF: 100, ModCount: 4, InitialUploadTS: initial},
			}, nil, files, false, 24*time.Hour, "new")
			aoFile := internal.NewComposeFileInfo(aoHeader.Name, aoHeader.FileInfo(), true, false, aoHeader)
			err = aoUploader.AddFile(ctx, aoFile,
				ao.NewRelFileMetadata("relation", ao.AppendOptimized, 100, 4), nil)
			require.ErrorIs(t, err, tc.err)

			paxHeader := &tar.Header{Name: "16385_pax/3", Size: 100, ModTime: initial}
			paxUploader := pax.NewStorageUploader(uploader, pax.BackupFiles{
				paxHeader.Name: {StoragePath: "old_pax", Kind: pax.FileKindData, BlockID: 3, InitialUploadTS: initial},
			}, nil, files, 24*time.Hour, "new")
			paxFile := internal.NewComposeFileInfo(paxHeader.Name, paxHeader.FileInfo(), true, false, paxHeader)
			err = paxUploader.AddFile(ctx, paxFile,
				pax.RelFileMetadata{Kind: pax.FileKindData, BlockID: 3}, pax.FileKey{})
			require.ErrorIs(t, err, tc.err)

			require.Empty(t, primary.keys)
			require.Equal(t, []string{"aosegments/old_aoseg", "paxfiles/old_pax"}, selected.keys)
			for _, name := range []string{aoHeader.Name, paxHeader.Name} {
				_, recorded := files.Load(name)
				require.Equal(t, tc.err == nil, recorded)
			}
			if tc.err != nil {
				require.Empty(t, aoUploader.GetFiles().Files)
				require.Empty(t, paxUploader.GetFiles().Files)
				return
			}
			require.Equal(t, initial, aoUploader.GetFiles().Files[aoHeader.Name].InitialUploadTS)
			require.Equal(t, initial, paxUploader.GetFiles().Files[paxHeader.Name].InitialUploadTS)
		})
	}
}

func TestAOIncrementalRetention(t *testing.T) {
	const (
		previous = "old_D_5_D_7_aoseg"
		delta    = "old_D_5_D_7_D_9_aoseg"
	)
	data := []byte("base++")
	filename := filepath.Join(t.TempDir(), "1663.1")
	require.NoError(t, os.WriteFile(filename, data, 0600))
	info, err := os.Stat(filename)
	require.NoError(t, err)
	header, err := tar.FileInfoHeader(info, "")
	require.NoError(t, err)
	file := internal.NewComposeFileInfo(filename, info, true, false, header)
	initial := time.Now().Add(-time.Hour)

	for _, tc := range []struct {
		name         string
		skip         bool
		retentionErr error
	}{
		{name: "append"},
		{name: "skip", skip: true},
		{name: "fallback to full file", retentionErr: errors.New("retention denied")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := &retentionFolder{Folder: memory.NewFolder("", memory.NewKVS()), err: tc.retentionErr}
			base := &ao.BackupFileDesc{
				StoragePath: previous, IsIncremented: true, MTime: info.ModTime(), InitialUploadTS: initial,
				EOF: 4, ModCount: 7,
			}
			modCount := int64(9)
			if tc.skip {
				base.EOF = info.Size()
				modCount = base.ModCount
			}
			hash := xxh3.New128()
			_, err := hash.Write(data[:base.EOF])
			require.NoError(t, err)
			base.Checksum = hex.EncodeToString(hash.Sum(nil))
			uploader := ao.NewStorageUploader(internal.NewRegularUploader(nil, folder),
				ao.BackupFiles{header.Name: base}, nil, &internal.RegularBundleFiles{}, true, 24*time.Hour, "new")
			meta := ao.NewRelFileMetadata("relation", ao.AppendOptimized, info.Size(), modCount)
			require.NoError(t, uploader.AddFile(t.Context(), file, meta, walparser.NewBlockLocation(1009, 13, 1663, 1)))
			got := uploader.GetFiles().Files[header.Name]
			require.NotNil(t, got)
			hasDelta, err := folder.Exists(t.Context(), "aosegments/"+delta)
			require.NoError(t, err)
			if tc.retentionErr != nil {
				require.NotEmpty(t, folder.keys)
				require.False(t, hasDelta)
				require.False(t, got.IsIncremented)
				require.Equal(t, "1009_13_relation_1663_1_9_new_aoseg", got.StoragePath)
				return
			}
			require.ElementsMatch(t, []string{
				"aosegments/old_aoseg", "aosegments/old_D_5_aoseg", "aosegments/" + previous,
			}, folder.keys)
			require.Equal(t, initial, got.InitialUploadTS)
			require.True(t, got.IsIncremented)
			require.Equal(t, tc.skip, got.IsSkipped)
			require.Equal(t, !tc.skip, hasDelta)
			if tc.skip {
				require.Equal(t, previous, got.StoragePath)
			} else {
				require.Equal(t, delta, got.StoragePath)
			}
		})
	}
}
