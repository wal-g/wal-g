package postgres

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/wal-g/wal-g/internal"
	"github.com/wal-g/wal-g/pkg/storages/storage"
	"github.com/wal-g/wal-g/utility"
)

// HandleDeletePolicy previews the backup selection and WAL boundary using metadata
// alone. Only confirmed runs need concrete object versions and journal accounting.
func HandleDeletePolicy(ctx context.Context, root storage.Folder, destination string,
	policy internal.RetentionPolicy, now time.Time, confirmed bool) error {
	p, err := internal.NewPolicyDeletionPlan(ctx, root, destination, utility.BackupNamePrefix, LoadDeletionBackup, policy, now)
	if err != nil {
		return err
	}
	defer p.Close()
	if err := checkPolicyCatalog(p); err != nil {
		return err
	}
	size, err := policyWALSegmentSize(p)
	if err != nil {
		return &internal.IncompleteDeletionError{Reasons: []string{err.Error()}}
	}
	apply := confirmed && len(p.Selected) > 0
	if apply {
		if err := p.PrepareTargets(ctx, nil); err != nil {
			return err
		}
	}
	if err := planRecoveryWALs(ctx, p, apply, size); err != nil {
		return err
	}
	// Recovery deletion can report deferred cleanup after mutating storage.
	// Policy deletion requires a known forward WAL boundary before the first write.
	if len(p.Unresolved) > 0 {
		return &internal.IncompleteDeletionError{Reasons: p.Unresolved}
	}
	if apply {
		if err := internal.PlanDeletionJournals(ctx, p, utility.WalPath); err != nil {
			return err
		}
	}
	return p.Execute(ctx, confirmed)
}

// Check the entire catalog, including deletion candidates. A backup from an
// unrelated cluster or timeline must not be aged out by another history.
func checkPolicyCatalog(p *internal.DeletionPlan) error {
	var systemID uint64
	var timeline uint32
	for _, name := range slices.Sorted(maps.Keys(p.Backups)) {
		b := p.Backups[name]
		data := b.Metadata.(DeletionBackupMetadata)
		if err := checkPolicyBackup(p, name, &data); err != nil {
			return err
		}
		id := data.Meta.SystemIdentifier
		if id == nil {
			id = data.Sentinel.SystemIdentifier
		}
		if id == nil || *id == 0 || (systemID != 0 && *id != systemID) {
			return fmt.Errorf("unknown or conflicting system identifier for %s", name)
		}
		systemID = *id
		tli, err := policyTimeline(name, &data.Sentinel)
		if err != nil {
			return err
		}
		if timeline != 0 && timeline != tli {
			return fmt.Errorf("conflicting backup timelines at %s: delete policy requires a single timeline after promotion", name)
		}
		timeline = tli
	}
	return nil
}

func checkPolicyBackup(p *internal.DeletionPlan, name string, data *DeletionBackupMetadata) error {
	b := p.Backups[name]
	s := &data.Sentinel
	if !recoveryBackupName.MatchString(name) || recoveryDeltaName.MatchString(name) != (b.Parent != "") {
		return fmt.Errorf("invalid backup name or delta metadata for %s", name)
	}
	if !data.LogsKnown || s.BackupFinishLSN == nil || data.Meta.StartTime.After(b.FinishTime) {
		return fmt.Errorf("invalid backup boundaries for %s", name)
	}
	if b.Parent != "" {
		parent := p.Backups[b.Parent].Metadata.(DeletionBackupMetadata)
		if *s.IncrementFromLSN != parent.Meta.StartLsn || parent.Meta.FinishLsn > data.Meta.StartLsn {
			return fmt.Errorf("conflicting parent LSN for %s", name)
		}
	}
	return nil
}

func policyTimeline(name string, s *BackupSentinelDto) (uint32, error) {
	timeline, err := ParseTimelineFromBackupName(name)
	if err != nil || timeline == 0 {
		return 0, fmt.Errorf("unknown timeline for %s", name)
	}
	for _, wal := range []string{s.StartWalFileName, s.EndWalFileName} {
		if wal == "" {
			continue
		}
		if len(wal) != 24 || !regexpTimelineAndLogSegNo.MatchString(wal) {
			return 0, fmt.Errorf("invalid WAL filename %q for %s", wal, name)
		}
		t, err := ParseTimelineFromString(wal[:8])
		if err != nil || t != timeline {
			return 0, fmt.Errorf("conflicting WAL timeline for %s", name)
		}
	}
	return timeline, nil
}

// Segment zero can match several sizes. Require independent, unambiguous
// evidence in this catalog and agreement from every backup, including targets.
func policyWALSegmentSize(p *internal.DeletionPlan) (uint64, error) {
	var confirmed bool
	for _, name := range slices.Sorted(maps.Keys(p.Backups)) {
		data := p.Backups[name].Metadata.(DeletionBackupMetadata)
		sizes := deletionWALSegmentSizes(name, &data.Sentinel)
		if len(sizes) == 0 {
			return 0, fmt.Errorf("cannot infer WAL segment size for %s: missing or inconsistent recorded WAL boundaries", name)
		}
		if !slices.Contains(sizes, WalSegmentSize) {
			return 0, fmt.Errorf("WAL segment size for %s: possible sizes %v bytes, configured %d (check WALG_PG_WAL_SIZE)",
				name, sizes, WalSegmentSize)
		}
		if len(sizes) == 1 {
			confirmed = true
		}
	}
	if !confirmed {
		return 0, fmt.Errorf("ambiguous recorded WAL boundaries: no backup confirms the configured WAL segment size")
	}
	return WalSegmentSize, nil
}
