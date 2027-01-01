package sqlserver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	conf "github.com/wal-g/wal-g/internal/config"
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

// logServer stands for SQL Server: it reports one log backup made in UTC and records the RESTORE statements
type logServer struct{ restores []string }

func (s *logServer) Connect(context.Context) (driver.Conn, error) { return s, nil }
func (s *logServer) Driver() driver.Driver                        { return nil }
func (s *logServer) Prepare(string) (driver.Stmt, error)          { return nil, driver.ErrSkip }
func (s *logServer) Begin() (driver.Tx, error)                    { return nil, driver.ErrSkip }
func (s *logServer) Close() error                                 { return nil }

func (s *logServer) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if strings.HasPrefix(query, "RESTORE HEADERONLY") {
		finish := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
		return &oneRow{[]string{"BackupFinishDate", "LastLSN", "TimeZone"}, []driver.Value{finish, "2", int64(0)}}, nil
	}
	return &oneRow{[]string{"redo_start_lsn"}, []driver.Value{"1"}}, nil
}

func (s *logServer) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	s.restores = append(s.restores, query)
	return driver.ResultNoRows, nil
}

type oneRow struct {
	columns []string
	values  []driver.Value
}

func (r *oneRow) Columns() []string { return r.columns }
func (r *oneRow) Close() error      { return nil }
func (r *oneRow) Next(dest []driver.Value) error {
	if r.values == nil {
		return io.EOF
	}
	copy(dest, r.values)
	r.values = nil
	return nil
}

func TestRestoreSingleLogAfterUTCOffsetDrop(t *testing.T) {
	viper.Set(conf.SQLServerBlobHostname, "backup.local")
	t.Cleanup(func() { viper.Set(conf.SQLServerBlobHostname, nil) })
	utc := func(h, m int) time.Time { return time.Date(2026, 12, 24, h, m, 0, 0, time.UTC) }
	// the base backup was made at UTC+06:00 and finished at 10:00 UTC, the log backup at UTC+00:00
	baseFinishDate, backupStopTime := utc(16, 0), utc(10, 0)

	for _, tc := range []struct {
		stopAt   time.Time
		restores int
	}{
		{utc(11, 30), 1}, // after the base backup
		{utc(9, 0), 0},   // within it
	} {
		server := &logServer{}
		db := sql.OpenDB(server)
		_, done, err := restoreSingleLog(context.Background(), db, memory.NewFolder("", memory.NewKVS()),
			"wal_20261224T110000Z", "d", "d", tc.stopAt, backupStopTime, baseFinishDate)
		require.NoError(t, err)
		require.NoError(t, db.Close())
		assert.Len(t, server.restores, tc.restores, "--until %s", tc.stopAt)
		assert.Equal(t, tc.restores == 0, done, "--until %s", tc.stopAt)
	}
}
