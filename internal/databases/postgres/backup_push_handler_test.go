package postgres

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/compression/lz4"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/internal/multistorage/policies"
	"github.com/wal-g/wal-g/internal/multistorage/stats"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func journalInfoExists(t *testing.T, folder storage.Folder, backupName string) bool {
	t.Helper()
	exists, err := folder.GetSubFolder(utility.BaseBackupPath).Exists(t.Context(), internal.JournalPrefix+backupName)
	require.NoError(t, err)
	return exists
}

func TestHandleJournalInfo(t *testing.T) {
	// handleJournalInfo stamps CurrentBackupEnd using real wall-clock time
	// (utility.TimeNowCrossPlatformUTC), so the folder's LastModified clock must be real too.
	newFolder := func() storage.Folder {
		return memory.NewFolder("", memory.NewKVS())
	}

	t.Run("does nothing when count journals is disabled", func(t *testing.T) {
		folder := newFolder()

		bh := &BackupHandler{
			CurBackupInfo: CurBackupInfo{Name: "base_000000010000000000000001"},
			Arguments:     BackupArguments{countJournals: false},
		}
		bh.handleJournalInfo(t.Context(), folder)

		assert.False(t, journalInfoExists(t, folder, bh.CurBackupInfo.Name))
	})

	t.Run("does nothing for permanent backups", func(t *testing.T) {
		folder := newFolder()

		bh := &BackupHandler{
			CurBackupInfo: CurBackupInfo{Name: "base_000000010000000000000001"},
			Arguments:     BackupArguments{countJournals: true, isPermanent: true},
		}
		bh.handleJournalInfo(t.Context(), folder)

		assert.False(t, journalInfoExists(t, folder, bh.CurBackupInfo.Name))
	})

	t.Run("computes WAL volume accumulated between two backups", func(t *testing.T) {
		folder := newFolder()

		bh1 := &BackupHandler{
			CurBackupInfo: CurBackupInfo{Name: "base_000000010000000000000001"},
			Arguments:     BackupArguments{countJournals: true},
		}
		bh1.handleJournalInfo(t.Context(), folder)
		require.True(t, journalInfoExists(t, folder, bh1.CurBackupInfo.Name))

		// WAL segments archived between the two backups; storage object size is what
		// should end up counted (i.e. compressed size, not any uncompressed estimate).
		time.Sleep(time.Millisecond)
		err := folder.GetSubFolder(utility.WalPath).PutObject(
			t.Context(), "000000010000000000000001.lz4", bytes.NewBufferString(strings.Repeat("a", 5)))
		require.NoError(t, err)

		time.Sleep(time.Millisecond)
		err = folder.GetSubFolder(utility.WalPath).PutObject(
			t.Context(), "000000010000000000000002.lz4", bytes.NewBufferString(strings.Repeat("a", 10)))
		require.NoError(t, err)

		time.Sleep(time.Millisecond)
		bh2 := &BackupHandler{
			CurBackupInfo: CurBackupInfo{Name: "base_000000010000000000000003"},
			Arguments:     BackupArguments{countJournals: true},
		}
		bh2.handleJournalInfo(t.Context(), folder)

		ji1, err := internal.NewJournalInfo(t.Context(), bh1.CurBackupInfo.Name, folder, utility.WalPath)
		require.NoError(t, err)
		assert.Equal(t, int64(15), ji1.SizeToNextBackup)

		ji2, err := internal.NewJournalInfo(t.Context(), bh2.CurBackupInfo.Name, folder, utility.WalPath)
		require.NoError(t, err)
		assert.Equal(t, int64(0), ji2.SizeToNextBackup)
	})
}

func TestCheckBackupOrder(t *testing.T) {
	const newBackup = "base_000000020000000000000005"

	newFolder := func(backupNames ...string) storage.Folder {
		// an unfinished backup must be ignored
		objects := []string{"base_000000090000000000000001/tar_partitions/part_001.tar.lz4"}
		for _, name := range backupNames {
			objects = append(objects, internal.SentinelNameFromBackup(name))
		}
		folder := memory.NewFolder("", memory.NewKVS())
		for _, object := range objects {
			require.NoError(t, folder.PutObject(t.Context(), utility.BaseBackupPath+object, strings.NewReader("{}")))
		}
		return folder
	}
	broken := reservationInspectionFailure{Folder: newFolder(), list: true}

	for _, tc := range []struct {
		name     string
		folders  map[string]storage.Folder
		expected string
	}{
		{"no backups", map[string]storage.Folder{"default": newFolder()}, ""},
		{"lower, equal and unknown backups", map[string]storage.Folder{"default": newFolder(
			"base_000000020000000000000004", newBackup, "base_000000010000000000000009", "some_backup")}, ""},
		{"higher backups", map[string]storage.Folder{"default": newFolder(
			"base_000000020000000000000004", "base_000000020000000000000006_D_000000020000000000000004",
			"base_0000000A0000000000000002", "base_000000030000000000000001")},
			"storage has 3 backup(s) with a higher timeline or LSN than the new backup " + newBackup +
				", the highest is base_0000000A0000000000000002 in storage default\n" + backupOrderHint},
		{"higher backup after a broken failover storage", map[string]storage.Folder{
			"default": newFolder("base_000000020000000000000006"), "failover1": broken, "failover2": newFolder("base_000000030000000000000001")},
			"storage has 2 backup(s) with a higher timeline or LSN than the new backup " + newBackup +
				", the highest is base_000000030000000000000001 in storage failover2\n"},
		{"broken failover storage", map[string]storage.Folder{"default": newFolder(), "failover": broken}, ""},
		{"broken upload storage", map[string]storage.Folder{"default": broken, "failover": newFolder()}, "LIST unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := multistorage.NewFolder(tc.folders, stats.NewNopCollector(slices.Sorted(maps.Keys(tc.folders))))
			folder, err := multistorage.UseFirstAliveStorage(t.Context(), multistorage.SetPolicies(folder, policies.TakeFirstStorage))
			require.NoError(t, err)

			bh := &BackupHandler{Arguments: BackupArguments{backupsFolder: utility.BaseBackupPath}}
			require.NoError(t, bh.checkBackupOrder(t.Context(), folder, newBackup), "the check must be disabled by default")
			bh.Arguments.EnableBackupOrderCheck()
			err = bh.checkBackupOrder(t.Context(), folder, newBackup)
			if tc.expected == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.expected)
		})
	}
}

func TestWaitForWALArchiveLSNBoundaries(t *testing.T) {
	const timeline = uint32(3)
	startBoundary := WalSegmentNo(10).firstLsn()
	endBoundary := WalSegmentNo(12).firstLsn()
	tests := []struct {
		name        string
		start, end  LSN
		first, last WalSegmentNo
	}{
		{"start before boundary", startBoundary - 1, endBoundary + 1, 9, 12},
		{"start at boundary", startBoundary, endBoundary + 1, 10, 12},
		{"start after boundary", startBoundary + 1, endBoundary + 1, 10, 12},
		{"end before boundary", startBoundary, endBoundary - 1, 10, 11},
		{"end at boundary", startBoundary, endBoundary, 10, 11},
		{"end after boundary", startBoundary, endBoundary + 1, 10, 12},
		{"single segment ending at boundary", startBoundary, WalSegmentNo(11).firstLsn(), 10, 10},
		{"both LSNs within one segment", startBoundary + 1, startBoundary + 2, 10, 10},
		{"zero start LSN", 0, 1, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			folder := &archiveWaitRecordingFolder{
				Folder: memory.NewFolder("", memory.NewKVS()),
				calls:  &[]string{},
			}
			handler := &BackupHandler{
				CurBackupInfo: CurBackupInfo{
					Name:     "base_" + tt.first.GetFilename(timeline),
					startLSN: tt.start,
					endLSN:   tt.end,
				},
				Arguments: BackupArguments{
					Uploader:          internal.NewRegularUploader(lz4.Compressor{}, folder),
					waitForWALArchive: true,
				},
			}
			var expected []string
			for segment := tt.first; segment <= tt.last; segment++ {
				name := segment.GetFilename(timeline) + ".lz4"
				expected = append(expected, name)
				require.NoError(t, folder.GetSubFolder(utility.WalPath).PutObject(t.Context(), name, strings.NewReader("WAL")))
			}
			// Cancel up front so an unexpected lookup fails without waiting for a poll.
			// The memory folder still permits the expected objects to be inspected.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.NoError(t, handler.waitForWALArchive(ctx, folder))
			require.Equal(t, expected, *folder.calls)
		})
	}
}

func TestWaitForWALArchive(t *testing.T) {
	const timeline = uint32(3)
	firstSegment := WalSegmentNo(10)
	lastSegment := WalSegmentNo(12)

	newHandler := func(folder storage.Folder) *BackupHandler {
		return &BackupHandler{
			CurBackupInfo: CurBackupInfo{
				Name:     "base_" + firstSegment.GetFilename(timeline),
				startLSN: firstSegment.firstLsn() + 1,
				endLSN:   lastSegment.firstLsn() + 1,
			},
			Arguments: BackupArguments{
				Uploader:          internal.NewRegularUploader(lz4.Compressor{}, folder),
				waitForWALArchive: true,
			},
		}
	}

	t.Run("accepts every registered compression format and bare WAL files", func(t *testing.T) {
		extensions := []string{""}
		for _, decompressor := range compression.Decompressors {
			extensions = append(extensions, decompressor.FileExtension())
		}
		for _, extension := range extensions {
			t.Run(extension, func(t *testing.T) {
				folder := memory.NewFolder("", memory.NewKVS())
				walFolder := folder.GetSubFolder(utility.WalPath)
				for segment := firstSegment; segment <= lastSegment; segment++ {
					name := utility.AddFileExtension(segment.GetFilename(timeline), extension)
					require.NoError(t, walFolder.PutObject(t.Context(), name, strings.NewReader("WAL")))
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				require.NoError(t, newHandler(folder).waitForWALArchive(ctx, folder))
			})
		}
	})

	t.Run("tries the previous WAL extension first and adapts to format changes", func(t *testing.T) {
		folder := &archiveWaitRecordingFolder{
			Folder: memory.NewFolder("", memory.NewKVS()),
			calls:  &[]string{},
		}
		// Use formats registered on both Unix and Windows; gzip is Unix-only.
		extensions := []string{"lzma", "lzma", "lz4", "lz4", "", ""}
		walFolder := folder.GetSubFolder(utility.WalPath)
		for i, extension := range extensions {
			name := utility.AddFileExtension((firstSegment + WalSegmentNo(i)).GetFilename(timeline), extension)
			require.NoError(t, walFolder.PutObject(t.Context(), name, strings.NewReader("WAL")))
		}
		handler := newHandler(folder)
		handler.CurBackupInfo.endLSN = (firstSegment + WalSegmentNo(len(extensions)-1)).firstLsn() + 1
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		require.NoError(t, handler.waitForWALArchive(ctx, folder))
		require.Equal(t, firstSegment.GetFilename(timeline)+".lz4", (*folder.calls)[0])
		for i := 1; i < len(extensions); i++ {
			filename := (firstSegment + WalSegmentNo(i)).GetFilename(timeline)
			var calls []string
			for _, name := range *folder.calls {
				if strings.HasPrefix(name, filename) {
					calls = append(calls, name)
				}
			}
			require.NotEmpty(t, calls)
			require.Equal(t, utility.AddFileExtension(filename, extensions[i-1]), calls[0])
			if extensions[i] == extensions[i-1] {
				require.Len(t, calls, 1)
			}
		}
	})

	t.Run("returns storage errors without trying other formats", func(t *testing.T) {
		storageErr := errors.New("storage unavailable")
		folder := &archiveWaitRecordingFolder{
			Folder: memory.NewFolder("", memory.NewKVS()),
			calls:  &[]string{},
			err:    storageErr,
		}
		require.ErrorIs(t, newHandler(folder).waitForWALArchive(t.Context(), folder), storageErr)
		require.Len(t, *folder.calls, 1)
	})

	t.Run("wait is canceled while a required WAL segment is missing", func(t *testing.T) {
		folder := &archiveWaitRecordingFolder{
			Folder: memory.NewFolder("", memory.NewKVS()),
			calls:  &[]string{},
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		err := newHandler(folder).waitForWALArchive(ctx, folder)
		require.ErrorIs(t, err, context.Canceled)
		// The memory folder ignores cancellation, so a missing segment exercises
		// every candidate before the wait observes the canceled context.
		filename := firstSegment.GetFilename(timeline)
		expected := map[string]bool{filename: true}
		for _, decompressor := range compression.Decompressors {
			expected[utility.AddFileExtension(filename, decompressor.FileExtension())] = true
		}
		require.Len(t, *folder.calls, len(expected))
		for _, name := range *folder.calls {
			require.True(t, expected[name], "unexpected or duplicate lookup: %s", name)
			delete(expected, name)
		}
	})

	t.Run("does nothing when the option is disabled", func(t *testing.T) {
		folder := memory.NewFolder("", memory.NewKVS())
		handler := newHandler(folder)
		handler.Arguments.waitForWALArchive = false

		require.NoError(t, handler.waitForWALArchive(t.Context(), folder))
	})
}

type archiveWaitRecordingFolder struct {
	storage.Folder
	calls *[]string
	err   error
}

func (f *archiveWaitRecordingFolder) GetSubFolder(path string) storage.Folder {
	return &archiveWaitRecordingFolder{Folder: f.Folder.GetSubFolder(path), calls: f.calls, err: f.err}
}

func (f *archiveWaitRecordingFolder) StatObject(ctx context.Context, name string) (storage.Object, error) {
	*f.calls = append(*f.calls, name)
	if f.err != nil {
		return nil, f.err
	}
	return f.Folder.StatObject(ctx, name)
}
