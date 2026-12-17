package greenplum

import (
	"context"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/internal/compression"
	"github.com/wal-g/wal-g/internal/copy"
	"github.com/wal-g/wal-g/internal/databases/postgres"
	"github.com/wal-g/wal-g/internal/multistorage"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
	"golang.org/x/sync/errgroup"
)

const retentionConcurrency = 8

// publishBackup is the cluster commit barrier. Segment sentinels and shared
// objects already exist. Publish the cluster sentinel after its dependencies.
func publishBackup(ctx context.Context, root storage.Folder, sentinel *BackupSentinelDto, point *RestorePointMetadata) error {
	name, err := multistorage.UsedStorage(root)
	if err != nil {
		return err
	}
	selected, _, err := multistorage.PinStorage(ctx, root, name)
	if err != nil {
		return err
	}
	base := root.GetSubFolder(utility.BaseBackupPath)
	sentinelKey := internal.SentinelNameFromBackup(point.Name)
	pointKey := RestorePointMetadataFileName(point.Name)
	retention, ok := selected.(storage.ObjectRetention)
	if !ok || retention.CompliancePeriod() == 0 {
		// Preserve the existing publication order outside explicit compliance mode.
		if err := internal.UploadDto(ctx, base, sentinel, sentinelKey); err != nil {
			return err
		}
		return internal.UploadDto(ctx, base, point, pointKey)
	}
	until := sentinel.FinishTime.Add(retention.CompliancePeriod()).UTC()
	// S3 serializes the lock timestamp at limited precision. Use the same
	// whole second for every HEAD comparison and both publication writes.
	if until.Nanosecond() != 0 {
		until = until.Truncate(time.Second).Add(time.Second)
	}
	if err := retainBackup(ctx, selected, retention, until, sentinel, point); err != nil {
		return fmt.Errorf("protect Greenplum backup %q: %w", point.Name, err)
	}
	if !time.Now().Before(until) {
		return fmt.Errorf("retention deadline passed before publication of %q", point.Name)
	}
	ctx = storage.WithRetentionDeadline(ctx, until)
	if err := internal.UploadDto(ctx, base, point, pointKey); err != nil {
		return fmt.Errorf("upload restore point %q: %w", point.Name, err)
	}
	return internal.UploadDto(ctx, base, sentinel, sentinelKey)
}

func retainBackup(ctx context.Context, root storage.Folder, retention storage.ObjectRetention, until time.Time,
	sentinel *BackupSentinelDto, point *RestorePointMetadata) error {
	if len(sentinel.Segments) == 0 || !greenplumRestorePointMatchesBackup(sentinel, *point) {
		return fmt.Errorf("restore point %q does not match backup segments", point.Name)
	}
	// Once per segment backup in the incremental chain, inventory only its
	// own payload prefix (roughly one entry per tar). Shared keys come from
	// its AO/PAX manifests, including those of incremental ancestors.
	plan := copy.NewScopedPlan(root, nil)
	state, err := newGreenplumCopyState(ctx, plan, false, retentionConcurrency)
	if err != nil {
		return err
	}
	for _, segment := range sentinel.Segments {
		if _, err := addGreenplumSegmentChain(ctx, plan, segment.ContentID, segment.BackupName, state); err != nil {
			return err
		}
	}
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(retentionConcurrency)
	for _, entry := range plan.Entries() {
		if groupCtx.Err() != nil {
			break
		}
		group.Go(func() error { return retention.RetainObject(groupCtx, entry.SourcePath, until) })
	}
	for _, segment := range sentinel.Segments {
		if groupCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			backup := state.segmentBackups[segmentBackupKey(segment.ContentID, segment.BackupName)]
			err := retainSegmentWAL(groupCtx, root, retention, until, segment.ContentID, backup, point)
			if err != nil {
				return fmt.Errorf("protect WAL for segment %d: %w", segment.ContentID, err)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

//nolint:gocyclo // Keep the stop WAL and restore point checks together so each file is retained only once.
func retainSegmentWAL(ctx context.Context, root storage.Folder, retention storage.ObjectRetention, until time.Time,
	contentID int, backup postgres.Backup, point *RestorePointMetadata) error {
	meta, err := backup.FetchMeta(ctx)
	if err != nil {
		return err
	}
	startTLI, err := postgres.ParseTimelineFromBackupName(backup.Name)
	if err != nil {
		return err
	}
	end, err := postgres.ParseLSN(point.LsnBySegment[contentID])
	if err != nil {
		return err
	}
	if meta.StartLsn == 0 || meta.FinishLsn < meta.StartLsn || end < meta.FinishLsn {
		return fmt.Errorf("invalid recovery interval %s..%s..%s", meta.StartLsn, meta.FinishLsn, end)
	}
	endTLI := point.TimelineBySegment[contentID]
	if endTLI == 0 && contentID == -1 {
		endTLI = point.TimeLine
	}
	if endTLI == 0 {
		return fmt.Errorf("restore point %q is missing the WAL timeline for segment %d", point.Name, contentID)
	}
	folder := FormatSegmentWalPath(contentID)
	archives := walRetention{retention: retention, until: until, prefix: folder, suffixes: []string{""}}
	for _, decompressor := range compression.Decompressors {
		archives.suffixes = append(archives.suffixes, "."+decompressor.FileExtension())
	}
	endpoint := walSegmentNoOfRecordEnd(end).GetFilename(endTLI)
	if err := archives.waitForEndpoint(ctx, endpoint); err != nil {
		return err
	}
	// Verify the backup's own stop WAL even when a later timeline also
	// contains its prefix at a mid-segment fork.
	stopWAL := walSegmentNoOfRecordEnd(meta.FinishLsn).GetFilename(startTLI)
	if stopWAL != endpoint {
		if err := archives.retain(ctx, stopWAL); err != nil {
			return err
		}
	}
	reader := internal.NewFolderReader(root.GetSubFolder(folder))
	return postgres.VisitRecoveryWAL(ctx, reader, meta.StartLsn, meta.FinishLsn, end, startTLI, endTLI, func(name string) error {
		if name == endpoint || name == stopWAL {
			return nil
		}
		return archives.retain(ctx, name)
	})
}

type walRetention struct {
	retention storage.ObjectRetention
	until     time.Time
	prefix    string
	suffixes  []string
}

// WAL archiving runs independently. Retry only the missing endpoint without
// repeating the inventory or extending previously protected versions again.
func (w *walRetention) waitForEndpoint(ctx context.Context, endpoint string) error {
	ctx, cancel := context.WithTimeout(ctx, DefaultCopyWALWaitTimeout)
	defer cancel()
	for {
		err := w.retain(ctx, endpoint)
		var missing storage.ObjectNotFoundError
		if !errors.As(err, &missing) {
			return err
		}
		if err := sleepContext(ctx, copyWaitInitialDelay); err != nil {
			return fmt.Errorf("waiting for WAL %s: %w", endpoint, err)
		}
	}
}

func (w *walRetention) retain(ctx context.Context, name string) error {
	key := path.Join(w.prefix, name)
	for i, suffix := range w.suffixes {
		err := w.retention.RetainObject(ctx, key+suffix, w.until)
		if err == nil {
			// Probe the last successful compression extension first for the next WAL.
			w.suffixes[0], w.suffixes[i] = suffix, w.suffixes[0]
			return nil
		}
		var missing storage.ObjectNotFoundError
		if !errors.As(err, &missing) {
			return err
		}
	}
	return storage.NewObjectNotFoundError(key)
}
