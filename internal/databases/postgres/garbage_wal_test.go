package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

func TestGarbageWALSegment(t *testing.T) {
	const segment = "000000010000000000000001"
	wal := utility.WalPath + segment
	for _, name := range []string{wal, wal + ".lz4"} {
		require.True(t, IsGarbageWALSegment(storage.NewLocalObject(name, time.Time{}, 0)))
	}
	for _, name := range []string{
		wal + ".backup.lz4", wal + ".unknown", wal + utility.SentinelSuffix,
		utility.BaseBackupPath + segment + ".lz4", utility.WalPath + "00000011.history",
	} {
		require.False(t, IsGarbageWALSegment(storage.NewLocalObject(name, time.Time{}, 0)))
	}
	require.False(t, IsGarbageWALSegment(storage.NewLocalObjectWithVersion(wal, time.Time{}, 0, "v", "LATEST DELETE")))
}
