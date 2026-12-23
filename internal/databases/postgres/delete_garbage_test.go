package postgres

import (
	"fmt"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

type garbageTestBackup struct {
	name      string
	startTime time.Time
	permanent bool
	deltaBase string
}

func putGarbageTestBackup(t *testing.T, folder storage.Folder, backup garbageTestBackup) {
	t.Helper()
	sentinel := `{"LSN":1,"FinishLSN":2}`
	if backup.deltaBase != "" {
		sentinel = fmt.Sprintf(`{"LSN":1,"FinishLSN":2,"DeltaLSN":1,"DeltaFrom":%[1]q,"DeltaFullName":%[1]q,"DeltaCount":1}`,
			backup.deltaBase)
	}
	for name, content := range map[string]string{
		backup.name + utility.SentinelSuffix:             sentinel,
		backup.name + "/tar_partitions/part_001.tar.lz4": "data",
		backup.name + "/" + utility.MetadataFileName:     garbageTestMetadata(backup),
	} {
		require.NoError(t, folder.PutObject(t.Context(), path.Join(utility.BaseBackupPath, name), strings.NewReader(content)))
	}
}

func garbageTestMetadata(backup garbageTestBackup) string {
	return fmt.Sprintf(`{"start_time":%q,"start_lsn":1,"finish_lsn":2,"is_permanent":%t}`,
		backup.startTime.Format(time.RFC3339), backup.permanent)
}

func TestDeleteGarbageKeepsBackupsOfAllTimelines(t *testing.T) {
	const (
		oldCluster = "base_000000020000000000000003"
		newCluster = "base_00000001000000000000000B"
		newDelta   = "base_00000001000000000000000D_D_00000001000000000000000B"
		leftover   = "base_000000010000000000000009"
	)
	start := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		args    []string
		backups []garbageTestBackup
		kept    []string
		deleted []string
	}{
		{
			// pg_upgrade restarts at timeline 1, so the newer backup has the lower name.
			name: "newer backup on a lower timeline",
			backups: []garbageTestBackup{
				{name: oldCluster, startTime: start},
				{name: newCluster, startTime: start.Add(time.Hour)},
			},
			kept: []string{
				"basebackups_005/" + oldCluster + "/tar_partitions/part_001.tar.lz4",
				"basebackups_005/" + newCluster + utility.SentinelSuffix,
				"basebackups_005/" + newCluster + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000B.lz4",
				"wal_005/00000001000000000000000C.lz4",
				"wal_005/000000020000000000000002.lz4",
				"wal_005/000000020000000000000003.lz4",
				"wal_005/00000002.history.lz4",
			},
			deleted: []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000A.lz4",
			},
		},
		{
			name: "newer backup on a lower timeline, ARCHIVES",
			args: []string{DeleteGarbageArchivesModifier},
			backups: []garbageTestBackup{
				{name: oldCluster, startTime: start},
				{name: newCluster, startTime: start.Add(time.Hour)},
			},
			kept: []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000B.lz4",
				"wal_005/00000001000000000000000C.lz4",
			},
			deleted: []string{"wal_005/00000001000000000000000A.lz4"},
		},
		{
			// After a promotion name order and time order agree: nothing changes.
			name: "newer backup on a higher timeline",
			backups: []garbageTestBackup{
				{name: newCluster, startTime: start},
				{name: "base_00000002000000000000000E", startTime: start.Add(time.Hour)},
			},
			kept: []string{
				"basebackups_005/" + newCluster + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000B.lz4",
				"wal_005/000000020000000000000002.lz4",
			},
			deleted: []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000A.lz4",
			},
		},
		{
			// A permanent backup keeps its own files but does not hold back the cleanup.
			name: "permanent backup on a lower timeline",
			backups: []garbageTestBackup{
				{name: oldCluster, startTime: start},
				{name: newCluster, startTime: start.Add(time.Hour), permanent: true},
			},
			kept: []string{
				"basebackups_005/" + newCluster + "/tar_partitions/part_001.tar.lz4",
				"basebackups_005/" + oldCluster + "/tar_partitions/part_001.tar.lz4",
				"wal_005/000000020000000000000003.lz4",
			},
			deleted: []string{
				"wal_005/00000001000000000000000C.lz4",
				"wal_005/000000020000000000000002.lz4",
			},
		},
		{
			name: "delta of a permanent backup is the oldest",
			backups: []garbageTestBackup{
				{name: newCluster, startTime: start, permanent: true},
				{name: newDelta, startTime: start.Add(time.Hour), deltaBase: newCluster},
				{name: "base_00000001000000000000000F", startTime: start.Add(2 * time.Hour)},
			},
			kept: []string{
				"basebackups_005/" + newCluster + "/tar_partitions/part_001.tar.lz4",
				"basebackups_005/" + newDelta + "/tar_partitions/part_001.tar.lz4",
				"basebackups_005/base_00000001000000000000000F/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000D.lz4",
			},
			deleted: []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000A.lz4",
				"wal_005/00000001000000000000000C.lz4",
			},
		},
		{
			name: "delta of a permanent backup on a lower timeline",
			backups: []garbageTestBackup{
				{name: oldCluster, startTime: start},
				{name: newCluster, startTime: start.Add(time.Hour), permanent: true},
				{name: newDelta, startTime: start.Add(2 * time.Hour), deltaBase: newCluster},
			},
			kept: []string{
				"basebackups_005/" + newCluster + "/tar_partitions/part_001.tar.lz4",
				"basebackups_005/" + newDelta + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000D.lz4",
				"wal_005/000000020000000000000003.lz4",
			},
			deleted: []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000A.lz4",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := memory.NewFolder("", memory.NewKVS())
			for _, backup := range tc.backups {
				putGarbageTestBackup(t, folder, backup)
			}
			for _, name := range []string{
				"basebackups_005/" + leftover + "/tar_partitions/part_001.tar.lz4",
				"wal_005/00000001000000000000000A.lz4",
				"wal_005/00000001000000000000000B.lz4",
				"wal_005/00000001000000000000000C.lz4",
				"wal_005/00000001000000000000000D.lz4",
				"wal_005/000000020000000000000002.lz4",
				"wal_005/000000020000000000000003.lz4",
				"wal_005/00000002.history.lz4",
			} {
				require.NoError(t, folder.PutObject(t.Context(), name, strings.NewReader("data")))
			}

			permanentBackups, permanentWals, err := GetPermanentBackupsAndWalsChecked(t.Context(), folder)
			require.NoError(t, err)
			handler, err := NewDeleteHandler(t.Context(), folder, permanentBackups, permanentWals, false)
			require.NoError(t, err)
			require.NoError(t, handler.HandleDeleteGarbage(t.Context(), tc.args, true, false))

			for _, name := range tc.kept {
				exists, err := folder.Exists(t.Context(), name)
				require.NoError(t, err)
				require.True(t, exists, "%s must be kept", name)
			}
			for _, name := range tc.deleted {
				exists, err := folder.Exists(t.Context(), name)
				require.NoError(t, err)
				require.False(t, exists, "%s must be deleted", name)
			}
		})
	}
}
