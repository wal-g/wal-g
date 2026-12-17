package postgres

import (
	"context"
	"fmt"
	"slices"

	"github.com/wal-g/wal-g/internal"
)

// VisitRecoveryWAL enumerates the archive needed to replay a physical backup to
// a record end. At a mid-segment fork the child's complete WAL contains the
// inherited prefix. At an exact boundary the preceding segment belongs to the parent.
//
//nolint:gocyclo // Keep timeline validation and WAL segment boundary calculations together.
func VisitRecoveryWAL(ctx context.Context, reader internal.StorageFolderReader, start, stop, target LSN,
	baseTLI, targetTLI uint32, visit func(string) error) error {
	if start == 0 || start > stop || stop > target || baseTLI == 0 || targetTLI < baseTLI {
		return fmt.Errorf("invalid recovery interval %s..%s..%s on timelines %d..%d", start, stop, target, baseTLI, targetTLI)
	}
	var history []walSendHistoryEntry
	if targetTLI != baseTLI {
		ancestors, err := readArchiveTimelineHistory(ctx, reader, targetTLI)
		if err != nil {
			return err
		}
		base := slices.IndexFunc(ancestors, func(entry walSendHistoryEntry) bool { return entry.timeline == baseTLI })
		if base == -1 {
			return fmt.Errorf("timeline %d is not an ancestor of %d", baseTLI, targetTLI)
		}
		history = ancestors[base:]
	}
	first := NewWalSegmentNo(start - 1)
	for _, entry := range append(history, walSendHistoryEntry{timeline: targetTLI, end: target}) {
		if entry.end < stop || entry.end > target {
			return fmt.Errorf("timeline %d forks at %s outside backup stop and target interval", entry.timeline, entry.end)
		}
		if entry.timeline > 1 {
			if err := visit(fmt.Sprintf(walHistoryFileFormat, entry.timeline)); err != nil {
				return err
			}
		}
		limit := NewWalSegmentNo(entry.end)
		if entry.timeline == targetTLI {
			limit = NewWalSegmentNo(target - 1).Next()
		}
		for ; first < limit; first++ {
			if err := visit(first.GetFilename(entry.timeline)); err != nil {
				return err
			}
		}
	}
	return nil
}
