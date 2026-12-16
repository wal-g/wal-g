package mysql

import (
	"os"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/wal-g/tracelog"
)

type mariadbBinlogArchiveHelper struct {
	archived           *mysql.MariadbGTIDSet
	lastUploadedBinlog string
}

func newMariaDBBinlogArchiveHelper(dto BinlogSentinelDto) *mariadbBinlogArchiveHelper {
	archived, err := mysql.ParseMariadbGTIDSet(dto.GTIDArchived)
	if err != nil {
		tracelog.WarningLogger.Printf("Failed to parse binlog sentinel metadata; using an empty sentinel: %v", err)
		dto = BinlogSentinelDto{}
		archived = &mysql.MariadbGTIDSet{Sets: make(map[uint32]*mysql.MariadbGTID)}
	}
	return &mariadbBinlogArchiveHelper{
		archived:           archived.(*mysql.MariadbGTIDSet),
		lastUploadedBinlog: dto.LastUploadedBinlog,
	}
}

func (*mariadbBinlogArchiveHelper) readPreviousGTIDs(file *os.File) (mysql.GTIDSet, error) {
	return readBinlogFilePreviousGTIDs(file, mysql.MariaDBFlavor)
}

func (m *mariadbBinlogArchiveHelper) newGTIDFilter(folder string) binlogGtidFilter {
	return &mariadbGtidFilter{
		binlogsFolder: folder,
		flavor:        mysql.MariaDBFlavor,
		gtidArchived:  m.archived,
	}
}

func (m *mariadbBinlogArchiveHelper) addBinlogMetadata(binlog, nextBinlog *BinlogMetadata) error {
	m.lastUploadedBinlog = binlog.BinlogName
	if nextBinlog.previousGTIDs == nil {
		tracelog.WarningLogger.Printf("Skipping GTID metadata update for binlog %s: metadata unavailable", binlog.BinlogName)
		return nil
	}
	// Update("") would insert a synthetic GTID for domain 0.
	if nextBinlog.previousGTIDs.IsEmpty() {
		return nil
	}
	return m.archived.Update(nextBinlog.previousGTIDs.String())
}

// MariaDB gap tracking is not implemented yet.
func (*mariadbBinlogArchiveHelper) updateGaps(*BinlogMetadata) (bool, error) {
	return false, nil
}

func (m *mariadbBinlogArchiveHelper) toDTO() BinlogSentinelDto {
	return BinlogSentinelDto{
		GTIDArchived:       m.archived.String(),
		LastUploadedBinlog: m.lastUploadedBinlog,
	}
}
