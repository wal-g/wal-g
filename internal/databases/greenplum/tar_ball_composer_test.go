package greenplum

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zeebo/xxh3"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression/none"
	conf "github.com/wal-g/wal-g/internal/config"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"

	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/walparser"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

func TestGpTarBallComposerAddFileMTime(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mtimeOffset  time.Duration
		futureOffset time.Duration
		queueDelay   time.Duration
		wantWait     time.Duration
		cancel       bool
		wantError    bool
	}{
		{name: "whole second", wantWait: time.Second},
		{name: "fractional second", mtimeOffset: 200 * time.Millisecond,
			queueDelay: 250 * time.Millisecond, wantWait: 550 * time.Millisecond},
		{name: "aged in queue", queueDelay: 1500 * time.Millisecond},
		{name: "next second boundary", queueDelay: time.Second},
		{name: "cancel while waiting", cancel: true},
		{name: "future within current second", futureOffset: 500 * time.Millisecond, wantWait: time.Second},
		{name: "future across second boundary", mtimeOffset: 750 * time.Millisecond,
			futureOffset: 500 * time.Millisecond, wantWait: 1250 * time.Millisecond},
		{name: "exactly one second ahead", futureOffset: time.Second, wantWait: 2 * time.Second},
		{name: "more than one second ahead", futureOffset: time.Second + time.Nanosecond, wantError: true},
		{name: "far in the future", futureOffset: time.Hour, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				time.Sleep(tc.mtimeOffset)
				mtime := time.Now().Add(tc.futureOffset)
				header := &tar.Header{Name: "/base/13/1663.1", Size: 100, Mode: 0o600, ModTime: mtime}
				cfi := internal.NewComposeFileInfo(header.Name, header.FileInfo(), true, false, header)
				location := walparser.NewBlockLocation(1663, 13, 1663, 1)
				meta := ao.NewRelFileMetadata("relation", ao.AppendOptimized, 100, 4)
				baseFiles := ao.BackupFiles{
					header.Name: {
						StoragePath: "previous_aoseg", MTime: mtime, EOF: 100, ModCount: 4,
						InitialUploadTS: mtime,
					},
				}
				files := &internal.RegularBundleFiles{}
				uploader := ao.NewStorageUploader(
					internal.NewRegularUploader(nil, memory.NewFolder("", memory.NewKVS())),
					baseFiles, nil, files, true, 24*time.Hour, "new")
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				composer := &GpTarBallComposer{
					ctx: ctx, relStorageMap: ao.RelFileStorageMap{*location: meta}, aoStorageUploader: uploader,
				}

				time.Sleep(tc.queueDelay)
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- composer.addFile(cfi) }()
				if tc.wantWait > 0 || tc.cancel {
					synctest.Wait()
					_, processed := files.GetUnderlyingMap().Load(header.Name)
					require.False(t, processed, "AO processing must not start before the next second")
				}
				if tc.cancel {
					cancel()
					require.ErrorIs(t, <-done, context.Canceled)
					require.Empty(t, uploader.GetFiles().Files)
				} else if tc.wantError {
					err := <-done
					require.ErrorContains(t, err, "more than one second ahead of current time")
					require.ErrorContains(t, err, cfi.Path)
					require.ErrorContains(t, err, mtime.Format(time.RFC3339Nano))
					require.ErrorContains(t, err, start.Format(time.RFC3339Nano))
					require.Empty(t, uploader.GetFiles().Files)
				} else {
					require.NoError(t, <-done)
					got := uploader.GetFiles().Files[header.Name]
					require.NotNil(t, got)
					require.True(t, got.IsSkipped)
					require.True(t, got.MTime.Equal(mtime), "preserve the mtime captured before waiting")
				}
				require.Equal(t, tc.wantWait, time.Since(start))
			})
		})
	}
}

func TestSegmentBackupAODelta(t *testing.T) {
	const (
		name     = "/base/13/101.1"
		previous = "old"
	)
	// A page-aligned AO file with pd_upper == 0 would pass the heap page scanner.
	current := make([]byte, postgres.DatabasePageSize)
	copy(current, "old+appended")
	t.Setenv(conf.GPAoDeduplicationAgeLimit, "24h")
	t.Setenv(conf.GPPaxDeduplicationAgeLimit, "24h")
	dir := filepath.ToSlash(t.TempDir())
	path := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
	require.NoError(t, os.WriteFile(path, current, 0600))
	mtime := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(path, mtime, mtime))
	info, err := os.Stat(path)
	require.NoError(t, err)
	// An unchanged heap relation can use its base with either AO setting.
	const heapName = "/base/13/100"
	heapPath := filepath.Join(dir, heapName)
	require.NoError(t, os.WriteFile(heapPath, make([]byte, postgres.DatabasePageSize), 0600))
	require.NoError(t, os.Chtimes(heapPath, mtime, mtime))
	heapInfo, err := os.Stat(heapPath)
	require.NoError(t, err)
	for _, tc := range []struct {
		name       string
		aoDelta    bool
		sharedBase bool
		sameMTime  bool
		tar        bool
		wantSkip   bool
	}{
		{name: "shared full", sharedBase: true, sameMTime: true},
		{name: "shared delta", aoDelta: true, sharedBase: true},
		{name: "unchanged tar", tar: true, sameMTime: true, wantSkip: true},
		{name: "changed tar", tar: true},
		{name: "shared to tar", sharedBase: true, tar: true, sameMTime: true},
		{name: "tar to shared", sameMTime: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			threshold := len(current)
			if tc.tar {
				threshold++
			}
			t.Setenv(conf.GPAoSegSizeThreshold, strconv.Itoa(threshold))
			ctx := t.Context()
			folder := memory.NewFolder("", memory.NewKVS())
			checksum := xxh3.Hash128([]byte(previous)).Bytes()
			parent := ao.NewFilesMetadataDTO()
			if tc.sharedBase {
				parent.Files[name] = &ao.BackupFileDesc{
					StoragePath: "base_D_2_aoseg", IsIncremented: true, ModCount: 2, EOF: int64(len(previous)),
					InitialUploadTS: mtime, Checksum: fmt.Sprintf("%x", checksum),
				}
			}
			require.NoError(t, internal.UploadDto(ctx, folder, parent, ao.GetFilesMetadataPath("parent")))
			location := walparser.NewBlockLocation(1663, 13, 101, 1)
			relations := ao.RelFileStorageMap{
				*location: ao.NewRelFileMetadata("relation", ao.AppendOptimized, int64(len(current)), 3),
			}
			uploader := internal.NewRegularUploader(none.Compressor{}, folder)
			maker, err := NewGpTarBallComposerMaker(relations, nil, uploader,
				"child", tc.aoDelta)
			require.NoError(t, err)
			lsn := postgres.LSN(1)
			baseMTime := info.ModTime().Add(-time.Hour)
			if tc.sameMTime {
				baseMTime = info.ModTime()
			}
			base := internal.BackupFileList{
				heapName: {MTime: heapInfo.ModTime()},
				name:     {MTime: baseMTime},
			}
			bundle := postgres.NewBundle(dir, nil, "parent", &lsn, base, false, 1<<20)
			require.NoError(t, bundle.StartQueue(internal.NewStorageTarBallMaker("child", uploader)))
			require.NoError(t, bundle.SetupComposer(ctx, maker))
			require.NoError(t, bundle.HandleWalkedFSObject(path, info, nil))
			require.NoError(t, bundle.HandleWalkedFSObject(heapPath, heapInfo, nil))
			tarFiles, err := bundle.FinishTarComposer()
			require.NoError(t, err)

			require.NoError(t, bundle.FinishQueue())
			heap, ok := bundle.GetFiles().Load(heapName)
			require.True(t, ok)
			require.True(t, heap.(internal.BackupFileDescription).IsSkipped)

			var child ao.FilesMetadataDTO
			require.NoError(t, internal.FetchDto(ctx, folder, &child, ao.GetFilesMetadataPath("child")))
			if tc.tar {
				require.NotContains(t, child.Files, name)
				file, ok := bundle.GetFiles().Load(name)
				require.True(t, ok)
				desc := file.(internal.BackupFileDescription)
				require.Equal(t, tc.wantSkip, desc.IsSkipped)
				require.False(t, desc.IsIncremented)
				parts := tarFiles.Get()
				if tc.wantSkip {
					require.Empty(t, parts)
					return
				}
				require.Len(t, parts, 1)
				for part, members := range parts {
					require.Equal(t, []string{name}, members)
					reader, err := folder.ReadObject(ctx, internal.GetBackupTarPath("child", part))
					require.NoError(t, err)
					defer reader.Close()
					tr := tar.NewReader(reader)
					header, err := tr.Next()
					require.NoError(t, err)
					require.Equal(t, name, header.Name)
					data, err := io.ReadAll(tr)
					require.NoError(t, err)
					require.Equal(t, current, data)
				}
				return
			}
			file := child.Files[name]
			require.NotNil(t, file)
			require.Equal(t, tc.aoDelta, file.IsIncremented)
			reader, err := folder.ReadObject(ctx, ao.StoragePath+"/"+file.StoragePath)
			require.NoError(t, err)
			defer reader.Close()
			if tc.aoDelta {
				restored := filepath.Join(t.TempDir(), "restored")
				require.NoError(t, os.WriteFile(restored, []byte(previous), 0600))
				require.NoError(t, ao.ApplyFileIncrement(restored, reader, false))
				data, err := os.ReadFile(restored)
				require.NoError(t, err)
				require.Equal(t, current, data)
			} else {
				data, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.Equal(t, current, data)
			}
		})
	}
}
