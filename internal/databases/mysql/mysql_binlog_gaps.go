package mysql

import (
	"fmt"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/wal-g/tracelog"
)

type gapTrackingMetadata struct {
	withoutLocation *mysql.MysqlGTIDSet
	gaps            []gapMetadata
}

type gapMetadata struct {
	gtids            *mysql.MysqlGTIDSet
	replayStopBinlog string
}

// Only gaps with a known location count toward this limit.
const maxBinlogGapEntries = 10

// updateGaps detects gaps in the MySQL archive.
//
// Before uploading a binlog file, we check that the archive contains all transactions that
// were executed before that file started. If transactions are missing, there is a gap.
//
// Returns true when the sentinel needs to be uploaded before uploading binlogs.
// When tracking is disabled, cleared gap metadata is saved after a successful binlog upload.
func (m *mysqlBinlogArchiveHelper) updateGaps(binlog *BinlogMetadata) (bool, error) {
	if !m.trackGaps {
		m.gapTracking = nil
		return false, nil
	}
	replayStopBinlog := m.lastUploadedBinlog
	changed := false
	// On the first check we do not know where existing gaps occurred.
	if m.gapTracking == nil {
		empty := mysql.NewMysqlGTIDSet()
		m.gapTracking = &gapTrackingMetadata{withoutLocation: &empty}
		replayStopBinlog = UnknownGapLocation
		changed = true
		tracelog.InfoLogger.Printf("Initialized MySQL binlog gap tracking")
	}

	gap, err := m.calculateGap(binlog)
	if err != nil {
		return false, err
	}
	if !gap.IsEmpty() {
		if err := m.appendGap(gap, replayStopBinlog); err != nil {
			return false, err
		}
		changed = true
		tracelog.WarningLogger.Printf("Detected MySQL binlog gap after %q; missing GTIDs: %s", replayStopBinlog, gap.String())
	}
	if len(m.gapTracking.gaps) > m.maxGapArraySize {
		if err := m.compactGaps(); err != nil {
			return false, err
		}
		changed = true
		tracelog.WarningLogger.Printf("Binlog gap limit exceeded; merged the oldest gap into GapWithoutLocation")
	}
	return changed, nil
}

// calculateGap returns missing transactions that have not already been recorded as gaps.
func (m *mysqlBinlogArchiveHelper) calculateGap(binlog *BinlogMetadata) (*mysql.MysqlGTIDSet, error) {
	if binlog.previousGTIDs == nil {
		return nil, fmt.Errorf("cannot calculate binlog gaps without the first binlog's previous GTIDs")
	}
	if m.gtidPurged == nil {
		return nil, fmt.Errorf("cannot calculate binlog gaps without purged GTIDs")
	}
	allGaps, err := m.allGapsSet()
	if err != nil {
		return nil, err
	}

	// Expected archived GTIDs include purged transactions after a reset during restore.
	result := binlog.previousGTIDs.Clone().(*mysql.MysqlGTIDSet)
	if err := result.Update(m.gtidPurged.String()); err != nil {
		return nil, err
	}
	gtidSetMinus(result, m.archived)
	// Exclude gaps that are already recorded.
	gtidSetMinus(result, allGaps)
	return result, nil
}

// allGapsSet combines recorded gap GTIDs into one set.
func (m *mysqlBinlogArchiveHelper) allGapsSet() (*mysql.MysqlGTIDSet, error) {
	if m.gapTracking == nil {
		empty := mysql.NewMysqlGTIDSet()
		return &empty, nil
	}
	result := m.gapTracking.withoutLocation.Clone().(*mysql.MysqlGTIDSet)
	for _, gap := range m.gapTracking.gaps {
		if err := result.Update(gap.gtids.String()); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// appendGap merges GTIDs into the gap with the same binlog name, or adds a new gap.
func (m *mysqlBinlogArchiveHelper) appendGap(gtids *mysql.MysqlGTIDSet, replayStopBinlog string) error {
	if replayStopBinlog == UnknownGapLocation {
		return m.gapTracking.withoutLocation.Update(gtids.String())
	}
	for _, existing := range m.gapTracking.gaps {
		if existing.replayStopBinlog == replayStopBinlog {
			return existing.gtids.Update(gtids.String())
		}
	}
	m.gapTracking.gaps = append(m.gapTracking.gaps, gapMetadata{
		gtids: gtids.Clone().(*mysql.MysqlGTIDSet), replayStopBinlog: replayStopBinlog,
	})
	return nil
}

// compactGaps merges the oldest located gap into GapWithoutLocation.
func (m *mysqlBinlogArchiveHelper) compactGaps() error {
	if len(m.gapTracking.gaps) == 0 {
		return nil
	}
	if err := m.gapTracking.withoutLocation.Update(m.gapTracking.gaps[0].gtids.String()); err != nil {
		return err
	}
	m.gapTracking.gaps = m.gapTracking.gaps[1:]
	return nil
}

func parseGapTrackingMetadata(dto *GapTrackingState) (*gapTrackingMetadata, error) {
	if dto == nil {
		return nil, nil
	}
	unknown, err := mysql.ParseMysqlGTIDSet(dto.GapWithoutLocation)
	if err != nil {
		return nil, fmt.Errorf("failed to parse binlog gap without location: %w", err)
	}
	state := &gapTrackingMetadata{withoutLocation: unknown.(*mysql.MysqlGTIDSet)}
	for _, gap := range dto.Gaps {
		gtids, err := mysql.ParseMysqlGTIDSet(gap.GTIDSet)
		if err != nil {
			return nil, fmt.Errorf("failed to parse binlog gap after %q: %w", gap.ReplayStopBinlog, err)
		}
		state.gaps = append(state.gaps, gapMetadata{
			gtids: gtids.(*mysql.MysqlGTIDSet), replayStopBinlog: gap.ReplayStopBinlog,
		})
	}
	return state, nil
}
