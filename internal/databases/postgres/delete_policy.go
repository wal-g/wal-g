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
	p, err := internal.NewPolicyDeletionPlan(ctx, root, destination, LoadDeletionBackup, policy, now)
	if err != nil {
		return err
	}
	defer p.Close()
	if err := checkPolicyCatalog(p); err != nil {
		return err
	}
	if err := CheckRecoveryDeltaNames(ctx, p); err != nil {
		return err
	}
	apply := confirmed && len(p.Selected) > 0
	if apply {
		if err := p.PrepareTargets(ctx, nil); err != nil {
			return err
		}
	}
	if err := planRecoveryWALs(ctx, p, apply); err != nil {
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
			return fmt.Errorf("conflicting backup timelines at %s", name)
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
		t, _, err := parseDeletionWALFilename(wal, WalSegmentSize)
		if err != nil || t != timeline {
			return 0, fmt.Errorf("conflicting WAL timeline for %s", name)
		}
	}
	return timeline, nil
}
