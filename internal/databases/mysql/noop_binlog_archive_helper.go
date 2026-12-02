package mysql

import (
	"os"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// noopBinlogArchiveHelper skips metadata work when GTID checking is disabled.
type noopBinlogArchiveHelper struct{}

func (noopBinlogArchiveHelper) newGTIDFilter(string) binlogGtidFilter {
	return nil
}

func (noopBinlogArchiveHelper) readPreviousGTIDs(*os.File) (mysql.GTIDSet, error) {
	return nil, nil
}

func (noopBinlogArchiveHelper) addBinlogMetadata(_, _ *BinlogMetadata) error {
	return nil
}

func (noopBinlogArchiveHelper) updateGaps(*BinlogMetadata) (bool, error) {
	return false, nil
}

func (noopBinlogArchiveHelper) toDTO() BinlogSentinelDto {
	return BinlogSentinelDto{}
}
