package mysql

import (
	"fmt"
	"os"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/wal-g/tracelog"
)

type mysqlBinlogArchiveHelper struct {
	archived           *mysql.MysqlGTIDSet
	lastUploadedBinlog string
	gapTracking        *gapTrackingMetadata
	maxGapArraySize    int
	gtidPurged         mysql.GTIDSet
	trackGaps          bool
}

func newMySQLBinlogArchiveHelper(dto BinlogSentinelDto, gtidPurged mysql.GTIDSet, trackGaps bool) *mysqlBinlogArchiveHelper {
	archived, err := mysql.ParseMysqlGTIDSet(dto.GTIDArchived)
	var gapTracking *gapTrackingMetadata
	if err == nil {
		gapTracking, err = parseGapTrackingMetadata(dto.GapTracking)
	}
	if err != nil {
		tracelog.WarningLogger.Printf("Failed to parse binlog sentinel metadata; using an empty sentinel: %v", err)
		dto = BinlogSentinelDto{}
		gapTracking = nil
		empty := mysql.NewMysqlGTIDSet()
		archived = &empty
	}
	return &mysqlBinlogArchiveHelper{
		archived:           archived.(*mysql.MysqlGTIDSet),
		lastUploadedBinlog: dto.LastUploadedBinlog,
		gapTracking:        gapTracking,
		maxGapArraySize:    maxBinlogGapEntries,
		gtidPurged:         gtidPurged,
		trackGaps:          trackGaps,
	}
}

func (*mysqlBinlogArchiveHelper) readPreviousGTIDs(file *os.File) (mysql.GTIDSet, error) {
	return readBinlogFilePreviousGTIDs(file, mysql.MySQLFlavor)
}

func (*mysqlBinlogArchiveHelper) binlogGTIDs(binlog, nextBinlog *BinlogMetadata) (*mysql.MysqlGTIDSet, error) {
	if binlog.previousGTIDs == nil || nextBinlog.previousGTIDs == nil {
		return nil, fmt.Errorf("binlog metadata unavailable")
	}
	gtids := nextBinlog.previousGTIDs.Clone().(*mysql.MysqlGTIDSet)
	gtidSetMinus(gtids, binlog.previousGTIDs.(*mysql.MysqlGTIDSet))
	return gtids, nil
}

func (m *mysqlBinlogArchiveHelper) newGTIDFilter(folder string) binlogGtidFilter {
	return &mysqlGtidFilter{
		binlogsFolder: folder,
		flavor:        mysql.MySQLFlavor,
		gtidArchived:  m.archived,
	}
}

func (m *mysqlBinlogArchiveHelper) addBinlogMetadata(binlog, nextBinlog *BinlogMetadata) error {
	m.lastUploadedBinlog = binlog.BinlogName
	if binlog.previousGTIDs == nil || nextBinlog.previousGTIDs == nil {
		tracelog.WarningLogger.Printf("Skipping GTID metadata update for binlog %s: metadata unavailable", binlog.BinlogName)
		return nil
	}
	gtids, err := m.binlogGTIDs(binlog, nextBinlog)
	if err != nil {
		return err
	}
	return m.archived.Update(gtids.String())
}

// toDTO returns a fresh sentinel DTO for storage.
func (m *mysqlBinlogArchiveHelper) toDTO() BinlogSentinelDto {
	dto := BinlogSentinelDto{
		GTIDArchived:       m.archived.String(),
		LastUploadedBinlog: m.lastUploadedBinlog,
	}
	if m.gapTracking == nil {
		return dto
	}
	dto.GapTracking = &GapTrackingState{GapWithoutLocation: m.gapTracking.withoutLocation.String()}
	for _, gap := range m.gapTracking.gaps {
		dto.GapTracking.Gaps = append(dto.GapTracking.Gaps, BinlogGap{
			GTIDSet: gap.gtids.String(), ReplayStopBinlog: gap.replayStopBinlog,
		})
	}
	return dto
}
