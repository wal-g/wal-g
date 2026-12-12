package greenplum_test

import (
	"context"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/databases/greenplum"
	"github.com/wal-g/wal-g/internal/databases/greenplum/ao"
	"github.com/wal-g/wal-g/internal/databases/greenplum/pax"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/testtools"
	"github.com/wal-g/wal-g/utility"
)

type lockTestFolder struct {
	storage.Folder
	mu      sync.Mutex
	locks   map[string]time.Time
	failKey string
}

type lockTestSubfolder struct {
	storage.Folder
	root *lockTestFolder
}

func (f *lockTestFolder) GetSubFolder(name string) storage.Folder {
	return &lockTestSubfolder{Folder: f.Folder.GetSubFolder(name), root: f}
}

func (f *lockTestSubfolder) PutObject(ctx context.Context, key string, content io.Reader) error {
	if until := storage.RetentionDeadline(ctx); !until.IsZero() {
		f.root.mu.Lock()
		f.root.locks[path.Join(strings.TrimPrefix(f.GetPath(), f.root.GetPath()), key)] = until
		f.root.mu.Unlock()
	}
	return f.Folder.PutObject(ctx, key, content)
}

func (f *lockTestFolder) CompliancePeriod() time.Duration { return 7 * 24 * time.Hour }
func (f *lockTestFolder) RetainObject(ctx context.Context, key string, until time.Time) error {
	if key == f.failKey {
		return fmt.Errorf("access denied on %s", key)
	}
	if _, err := f.StatObject(ctx, key); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.locks[key] = until
	return nil
}

func TestGreenplumRetentionAtPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		root := &lockTestFolder{Folder: testtools.MakeDefaultInMemoryStorageFolder(), locks: map[string]time.Time{}}
		first := greenplumBackupFixture{topName: "first", segmentName: "base_000000020000000000000002",
			aoFiles:  ao.BackupFiles{"rel": {StoragePath: "reused"}, "old": {StoragePath: "first-only"}},
			paxFiles: pax.BackupFiles{"pax": {StoragePath: "reused"}}}
		next := greenplumBackupFixture{topName: "second", segmentName: "base_000000020000000000000003",
			aoFiles: ao.BackupFiles{"rel": {StoragePath: "reused"}}, paxFiles: first.paxFiles}
		aoKey := path.Join(coordinatorBasePath, ao.StoragePath, "reused")
		paxKey := path.Join(coordinatorBasePath, pax.StoragePath, "reused")
		oldKey := path.Join(coordinatorBasePath, ao.StoragePath, "first-only")
		putObjects(t, root, map[string]string{aoKey: "ao", paxKey: "pax", oldKey: "old"})
		history := path.Join(greenplum.FormatSegmentWalPath(-1), "00000002.history")
		firstWAL := walObject(-1, 2, 2) + ".lz4"
		putObjects(t, root, map[string]string{history: "1\t0/100\tpromotion", firstWAL: "compressed WAL"})
		publish := func(b greenplumBackupFixture, end uint64) error {
			point := greenplum.RestorePointMetadata{Name: "publish-" + b.topName, TimeLine: 2, LsnBySegment: map[int]string{-1: lsnIn(end)}}
			top := greenplum.BackupSentinelDto{RestorePoint: &point.Name, FinishTime: time.Now(),
				Segments: []greenplum.SegmentMetadata{{ContentID: -1, BackupName: b.segmentName}}}
			return greenplum.PublishBackup(t.Context(), root, &top, &point)
		}
		putGreenplumCoordinatorChain(t, root, []greenplumBackupFixture{first})
		require.NoError(t, publish(first, 2))
		firstDeadline := root.locks[oldKey]
		require.Equal(t, time.Now().UTC().Add(root.CompliancePeriod()), firstDeadline)
		time.Sleep(time.Hour)
		putGreenplumCoordinatorChain(t, root, []greenplumBackupFixture{next})
		sentinelKey := path.Join(utility.BaseBackupPath, internal.SentinelNameFromBackup("publish-second"))
		secondDeadline := time.Now().UTC().Add(root.CompliancePeriod())
		done := make(chan error, 1)
		go func() { done <- publish(next, 4) }()
		synctest.Wait()
		exists, err := root.Exists(t.Context(), sentinelKey)
		require.NoError(t, err)
		require.False(t, exists)
		putWal(t, root, -1, 2, 3, 4)
		require.NoError(t, <-done)
		require.Equal(t, firstDeadline, root.locks[oldKey])
		for _, key := range []string{sentinelKey, restorePointObject("publish-second"), aoKey, paxKey, history, firstWAL, walObject(-1, 2, 3), walObject(-1, 2, 4),
			path.Join(coordinatorBasePath, next.segmentName, "part.tar.lz4")} {
			require.Equal(t, secondDeadline, root.locks[key], key)
		}
		exists, err = root.Exists(t.Context(), sentinelKey)
		require.NoError(t, err)
		require.True(t, exists)

		next.topName = "gap"
		putWal(t, root, -1, 2, 6)
		require.ErrorContains(t, publish(next, 6), walObject(-1, 2, 5))
		exists, err = root.Exists(t.Context(), restorePointObject("publish-gap"))
		require.NoError(t, err)
		require.False(t, exists)

		root.failKey = aoKey
		next.topName = "denied"
		require.ErrorContains(t, publish(next, 4), "access denied")
		exists, err = root.Exists(t.Context(), path.Join(utility.BaseBackupPath, internal.SentinelNameFromBackup("publish-denied")))
		require.NoError(t, err)
		require.False(t, exists)
	})
}

func TestRetentionProtectsIncrementalBase(t *testing.T) {
	root := &lockTestFolder{Folder: testtools.MakeDefaultInMemoryStorageFolder(), locks: map[string]time.Time{}}
	full := greenplumBackupFixture{topName: "base", segmentName: "base_000000010000000000000002",
		aoFiles: ao.BackupFiles{"rel": {StoragePath: "full"}}}
	delta := greenplumBackupFixture{topName: "delta", segmentName: "base_000000010000000000000003_D_000000010000000000000002",
		aoFiles: ao.BackupFiles{"rel": {StoragePath: "delta", IsIncremented: true}}}
	putGreenplumCoordinatorChain(t, root, []greenplumBackupFixture{full, delta})
	fullKey, deltaKey := path.Join(coordinatorBasePath, ao.StoragePath, "full"), path.Join(coordinatorBasePath, ao.StoragePath, "delta")
	putObjects(t, root, map[string]string{fullKey: "base", deltaKey: "delta"})
	point := greenplum.RestorePointMetadata{Name: "rp", TimeLine: 1, LsnBySegment: map[int]string{-1: lsnIn(2)}}
	top := greenplum.BackupSentinelDto{RestorePoint: &point.Name, FinishTime: time.Now(),
		Segments: []greenplum.SegmentMetadata{{ContentID: -1, BackupName: delta.segmentName}}}
	require.NoError(t, greenplum.PublishBackup(t.Context(), root, &top, &point))
	until := root.locks[restorePointObject(point.Name)]
	require.False(t, until.IsZero())
	for _, key := range []string{fullKey, deltaKey,
		path.Join(coordinatorBasePath, internal.SentinelNameFromBackup(full.segmentName)),
		path.Join(coordinatorBasePath, full.segmentName, "part.tar.lz4")} {
		require.Equal(t, until, root.locks[key], key)
	}
}
