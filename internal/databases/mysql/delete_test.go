package mysql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/wal-g/wal-g/pkg/storages/storage"
)

func TestLessFuncComparesBinlogTimeInUTC(t *testing.T) {
	backupTime := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	less := makeLessFunc(nil)

	for _, zone := range []*time.Location{
		time.FixedZone("UTC-5", -5*60*60),
		time.UTC,
		time.FixedZone("UTC+9", 9*60*60),
	} {
		t.Run(zone.String(), func(t *testing.T) {
			// File storage reports modification times in the local zone, backup names are in UTC.
			object := func(name string, modified time.Time) storage.Object {
				return storage.NewLocalObject(name, modified.In(zone), 1)
			}
			backup := object("basebackups_005/stream_20261230T120000Z_backup_stop_sentinel.json", backupTime.Add(time.Minute))
			older := object("binlog_005/mysql-bin.000001.lz4", backupTime.Add(-time.Hour))
			newer := object("binlog_005/mysql-bin.000002.lz4", backupTime.Add(time.Hour))

			assert.True(t, less(older, backup))
			assert.False(t, less(backup, older))
			assert.False(t, less(newer, backup))
			assert.True(t, less(backup, newer))
		})
	}
}
