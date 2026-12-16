package mysql

import (
	"fmt"
	"os"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// binlogArchiveHelper keeps parsed archive state independently of storage operations.
type binlogArchiveHelper interface {
	newGTIDFilter(string) binlogGtidFilter
	readPreviousGTIDs(*os.File) (mysql.GTIDSet, error)
	addBinlogMetadata(binlog, nextBinlog *BinlogMetadata) error
	updateGaps(binlog *BinlogMetadata) (bool, error)
	toDTO() BinlogSentinelDto
}

func newBinlogArchiveHelper(dto BinlogSentinelDto, flavor string,
	gtidPurged mysql.GTIDSet, trackGaps bool) (binlogArchiveHelper, error) {
	switch flavor {
	case mysql.MySQLFlavor:
		return newMySQLBinlogArchiveHelper(dto, gtidPurged, trackGaps), nil
	case mysql.MariaDBFlavor:
		return newMariaDBBinlogArchiveHelper(dto), nil
	default:
		return nil, fmt.Errorf("unsupported flavor type: %s", flavor)
	}
}
