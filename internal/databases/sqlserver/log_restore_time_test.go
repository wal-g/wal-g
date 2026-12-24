package sqlserver

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/memory"
	"github.com/wal-g/wal-g/utility"
)

func TestGetLogsSinceBackupComparesInUTC(t *testing.T) {
	ctx := context.Background()
	folder := memory.NewFolder("", memory.NewKVS())
	for _, name := range []string{"wal_20261224T090000Z", "wal_20261224T110000Z", "wal_20261224T130000Z"} {
		require.NoError(t, folder.PutObject(ctx, utility.WalPath+name+"/db", strings.NewReader("")))
	}

	// 10:00 UTC, written in zones on both sides of it
	for _, zone := range []int{0, 6, -5} {
		stopAt := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC).In(time.FixedZone("", zone*3600))
		logs, err := getLogsSinceBackup(ctx, folder, "base_20261224T080000Z", stopAt)
		require.NoError(t, err)
		assert.Equal(t, []string{"wal_20261224T090000Z", "wal_20261224T110000Z"}, logs, "zone %+d", zone)
	}
}

func TestToServerTime(t *testing.T) {
	stopAt, err := time.Parse(time.RFC3339, "2026-12-24T05:00:00-05:00")
	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC), toServerTime(stopAt, 6*time.Hour))
}

func TestWallClock(t *testing.T) {
	fromDriver := time.Date(2026, 12, 24, 15, 0, 3, 0, time.FixedZone("", 6*3600))
	assert.Equal(t, time.Date(2026, 12, 24, 15, 0, 3, 0, time.UTC), wallClock(fromDriver))
}

func TestBackupUTCOffset(t *testing.T) {
	name := "wal_20261224T090000Z"
	start := func(h, m int) time.Time { return time.Date(2026, 12, 24, h, m, 0, 0, time.UTC) }
	quarters := func(n int64) sql.NullInt64 { return sql.NullInt64{Int64: n, Valid: true} }
	for _, tc := range []struct {
		header BackupProperties
		want   time.Duration
	}{
		{BackupProperties{TimeZone: quarters(24)}, 6 * time.Hour},
		{BackupProperties{TimeZone: quarters(-20)}, -5 * time.Hour},
		{BackupProperties{BackupStartDate: start(15, 3)}, 6 * time.Hour},
		{BackupProperties{BackupStartDate: start(3, 59)}, -5 * time.Hour},
		{BackupProperties{TimeZone: quarters(127), BackupStartDate: start(14, 45)}, 5*time.Hour + 45*time.Minute},
	} {
		offset, err := backupUTCOffset(&tc.header, name)
		require.NoError(t, err)
		assert.Equal(t, tc.want, offset)
	}
}
