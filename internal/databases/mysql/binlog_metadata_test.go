package mysql

import (
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/stretchr/testify/require"
)

func TestAddBinlogMetadata(t *testing.T) {
	var anotherServerUuid = "00000000-0000-0000-0000-0000000000bb"
	cases := []struct {
		name                 string
		gtidArchivedInitial  string
		uploadedBinlogFile   string
		successorFile        string
		expectedGtidArchived string
	}{
		{
			name:                 "initialize checkpoint",
			gtidArchivedInitial:  "",
			uploadedBinlogFile:   binlog3,
			successorFile:        binlog4,
			expectedGtidArchived: testDataBinlogServerUuid + ":3",
		},
		{
			name:                 "advance checkpoint after upload",
			gtidArchivedInitial:  testDataBinlogServerUuid + ":1",
			uploadedBinlogFile:   binlog2,
			successorFile:        binlog3,
			expectedGtidArchived: testDataBinlogServerUuid + ":1-2",
		},
		{
			name:                 "preserve gaps",
			gtidArchivedInitial:  testDataBinlogServerUuid + ":1",
			uploadedBinlogFile:   binlog4,
			successorFile:        binlog5,
			expectedGtidArchived: testDataBinlogServerUuid + ":1:4",
		},
		{
			name:                 "preserve transactions from another UUID",
			gtidArchivedInitial:  anotherServerUuid + ":1-5",
			uploadedBinlogFile:   binlog1,
			successorFile:        binlog2,
			expectedGtidArchived: anotherServerUuid + ":1-5," + testDataBinlogServerUuid + ":1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			archiveHelper, err := newBinlogArchiveHelper(BinlogSentinelDto{GTIDArchived: tc.gtidArchivedInitial}, mysql.MySQLFlavor, nil, false)
			require.NoError(t, err)
			binlog := openPushTestFile(t, tc.uploadedBinlogFile, archiveHelper)
			next := openPushTestFile(t, tc.successorFile, archiveHelper)

			err = archiveHelper.addBinlogMetadata(&binlog.metadata, &next.metadata)
			sentinel := archiveHelper.toDTO()

			require.NoError(t, err)
			require.Equal(t, tc.expectedGtidArchived, sentinel.GTIDArchived)
			require.Equal(t, tc.uploadedBinlogFile, sentinel.LastUploadedBinlog)
		})
	}
}

func openPushTestFile(t *testing.T, name string, archiveHelper binlogArchiveHelper) *openedBinlog {
	t.Helper()
	binlog, err := openBinlogFile("testdata/binlogs", name, archiveHelper)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, binlog.file.Close()) })
	require.NotNil(t, binlog.metadata.previousGTIDs)
	return binlog
}
