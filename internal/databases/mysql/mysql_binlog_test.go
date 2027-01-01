package mysql

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/wal-g/wal-g/internal/compression/lz4"
	"github.com/wal-g/wal-g/pkg/storages/memory"
)

const testFilenameSmall = "testdata/binlog_small_test"
const testFilenameBig = "testdata/binlog_big_test"

func TestGetBinlogStartTimestamp(t *testing.T) {
	var tests = []struct {
		name        string
		testLogPath string
		exp         time.Time
	}{
		{"Small instance", testFilenameSmall, time.Unix(int64(1566047760), 0)},
		{"Big real instance", testFilenameBig, time.Unix(int64(1565528401), 0)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetBinlogStartTimestamp(tt.testLogPath, mysql.MySQLFlavor)
			if err != nil {
				t.Errorf("parseFirstTimestampFromHeader(%s) error %v", tt.testLogPath, err)
			}
			if got != tt.exp {
				t.Errorf("parseFirstTimestampFromHeader(%s) got %v, want %v", tt.testLogPath, got, tt.exp)
			}
		})
	}
}

func TestBinlogNum(t *testing.T) {
	assert.Equal(t, 1, BinlogNum("foo.bar.000001"))
	assert.Equal(t, 1, BinlogNum("foo.bar.01"))
	assert.Equal(t, 1, BinlogNum("foo.bar.1"))
	assert.Equal(t, 1, BinlogNum("foo.000001"))
	assert.Equal(t, 1, BinlogNum("foo.01"))
	assert.Equal(t, 1, BinlogNum("foo.1"))
	assert.Equal(t, 123456, BinlogNum("foo.123456"))
	assert.Equal(t, 123456789, BinlogNum("foo.123456789"))
}

func TestGetBinlogPreviousGTIDsRemoteDoesNotRequireTempDir(t *testing.T) {
	binlogData, err := os.ReadFile(testFilenameSmall)
	require.NoError(t, err)
	require.Less(t, len(binlogData), BinlogReadHeaderSize)

	folder := memory.NewFolder("", memory.NewKVS())
	binlogName := filepath.Base(testFilenameSmall)
	require.NoError(t, folder.PutObject(t.Context(), binlogName, bytes.NewReader(binlogData)))

	expectedGTIDSet, err := GetBinlogPreviousGTIDs(testFilenameSmall, mysql.MySQLFlavor)
	require.NoError(t, err)

	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing"))
	actualGTIDSet, err := GetBinlogPreviousGTIDsRemote(t.Context(), folder, binlogName, mysql.MySQLFlavor)
	require.NoError(t, err)

	assert.Equal(t, expectedGTIDSet.String(), actualGTIDSet.String())
}

func TestGetLastUploadedBinlogBeforeGTIDChecksOldestBinlog(t *testing.T) {
	folder := memory.NewFolder("", memory.NewKVS())
	const name = "mysql-bin.000003"
	data, err := os.ReadFile(filepath.Join("testdata/binlogs", name))
	require.NoError(t, err)
	require.NoError(t, folder.GetSubFolder(BinlogPath).PutObject(t.Context(), name+".lz4", compressLZ4(t, data)))

	previous, err := GetBinlogPreviousGTIDs(filepath.Join("testdata/binlogs", name), mysql.MySQLFlavor)
	require.NoError(t, err)
	require.NotEmpty(t, previous.String())

	found, err := getLastUploadedBinlogBeforeGTID(t.Context(), folder, previous, mysql.MySQLFlavor)
	require.NoError(t, err)
	assert.Equal(t, name, found)

	empty := mysql.NewMysqlGTIDSet()
	found, err = getLastUploadedBinlogBeforeGTID(t.Context(), folder, &empty, mysql.MySQLFlavor)
	require.NoError(t, err)
	assert.Empty(t, found)
}

func compressLZ4(t *testing.T, data []byte) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	writer := lz4.Compressor{}.NewWriter(&buf)
	_, err := writer.Write(data)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return &buf
}

func TestUncompressedBinlogs(t *testing.T) {
	binlogData, err := os.ReadFile(testFilenameSmall)
	require.NoError(t, err)

	folder := memory.NewFolder("", memory.NewKVS())
	binlogs := []string{binlog1, binlog2}
	for _, name := range binlogs {
		require.NoError(t, folder.GetSubFolder(BinlogPath).PutObject(t.Context(), name, bytes.NewReader(binlogData)))
	}

	t.Run("fetch", func(t *testing.T) {
		dstDir := t.TempDir()
		handler := newIndexHandler(dstDir)
		future := time.Now().Add(time.Hour)
		require.NoError(t, fetchLogs(t.Context(), folder, dstDir, time.Time{}, future, future, handler))
		assert.Equal(t, binlogs, handler.binlogs)
		for _, name := range binlogs {
			got, err := os.ReadFile(filepath.Join(dstDir, name))
			require.NoError(t, err)
			assert.Equal(t, binlogData, got)
		}
	})

	t.Run("find", func(t *testing.T) {
		gtid, err := GetBinlogPreviousGTIDsRemote(t.Context(), folder.GetSubFolder(BinlogPath), binlog2, mysql.MySQLFlavor)
		require.NoError(t, err)
		name, err := getLastUploadedBinlogBeforeGTID(t.Context(), folder, gtid, mysql.MySQLFlavor)
		require.NoError(t, err)
		assert.Equal(t, binlog2, name)
	})
}
