package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

const (
	walFile5 = "000000010000000000000005"
	walFile6 = "000000010000000000000006"
	walFile7 = "000000010000000000000007"
)

func newBackup(name, walFile string, startLSN, finishLSN uint64) BackupInfo {
	return BackupInfo{BackupName: name, WalFileName: walFile, StartLSN: startLSN, FinishLSN: finishLSN}
}

func inStorage(backup BackupInfo, storageName string) BackupInfo {
	backup.StorageName = storageName
	return backup
}

func TestParentIndicesAndIsRestorable(t *testing.T) {
	tests := []struct {
		name       string
		backups    []BackupInfo
		parents    []int
		restorable []bool
	}{
		{
			name: "full backup has no parent",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100),
			},
			parents:    []int{-1},
			restorable: []bool{true},
		},
		{
			name: "chain of delta backups",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100),
				newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100),
				newBackup("base_"+walFile7+"_D_"+walFile6, walFile7, 0x7000028, 0x7000100),
			},
			parents:    []int{-1, 0, 1},
			restorable: []bool{true, true, true},
		},
		{
			name: "delta backups made from the full backup",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100),
				newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100),
				newBackup("base_"+walFile7+"_D_"+walFile5, walFile7, 0x7000028, 0x7000100),
			},
			parents:    []int{-1, 0, 0},
			restorable: []bool{true, true, true},
		},
		{
			name: "full backup is deleted",
			backups: []BackupInfo{
				newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100),
				newBackup("base_"+walFile7+"_D_"+walFile6, walFile7, 0x7000028, 0x7000100),
			},
			parents:    []int{-1, 0},
			restorable: []bool{false, false},
		},
		{
			name: "delta backup in the middle of the chain is deleted",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100),
				newBackup("base_"+walFile7+"_D_"+walFile6, walFile7, 0x7000028, 0x7000100),
			},
			parents:    []int{-1, -1},
			restorable: []bool{true, false},
		},
		{
			// A standby does not switch WAL at the start and the end of a backup,
			// so several backups can start in the WAL file of the parent
			name: "two backups start in the WAL file of the parent",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000100, 0x5200000),
				newBackup("base_"+walFile5+"_D_"+walFile5, walFile5, 0x5300000, 0x5400000),
				newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6100000, 0x6200000),
			},
			parents:    []int{-1, 0, -1},
			restorable: []bool{true, true, false},
		},
		{
			name: "backup finished after the delta backup started is not its parent",
			backups: []BackupInfo{
				newBackup("base_"+walFile5, walFile5, 0x5000028, 0x6100000),
				newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100),
			},
			parents:    []int{-1, -1},
			restorable: []bool{true, false},
		},
		{
			// backup-list shows a backup once for each storage it is in
			name: "backups are in two storages",
			backups: []BackupInfo{
				inStorage(newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100), "default"),
				inStorage(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), "default"),
				inStorage(newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100), "second"),
				inStorage(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), "second"),
			},
			parents:    []int{-1, 0, -1, 2},
			restorable: []bool{true, true, true, true},
		},
		{
			// With zero LSNs the delta backup itself matches the WAL file and the LSN of its parent
			name: "delta backup is not its own parent",
			backups: []BackupInfo{
				newBackup("base_"+walFile5+"_D_"+walFile5, walFile5, 0, 0),
			},
			parents:    []int{-1},
			restorable: []bool{false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parents := parentIndices(tt.backups)
			require.Equal(t, tt.parents, parents)
			restorable := make([]bool, len(tt.backups))
			for i := range tt.backups {
				restorable[i] = isRestorable(tt.backups, parents, i)
			}
			require.Equal(t, tt.restorable, restorable)
		})
	}
}

func gaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	registry := prometheus.NewRegistry()
	require.NoError(t, registry.Register(gauge))
	families, err := registry.Gather()
	require.NoError(t, err)
	return families[0].GetMetric()[0].GetGauge().GetValue()
}

func TestUpdatePitrWindow(t *testing.T) {
	now := time.Now()
	withTime := func(backup BackupInfo, age time.Duration, isPermanent bool) BackupInfo {
		backup.Time = now.Add(-age)
		backup.IsPermanent = isPermanent
		return backup
	}

	tests := []struct {
		name     string
		backups  []BackupInfo
		expected time.Duration
	}{
		{
			name:     "no backups",
			backups:  nil,
			expected: 0,
		},
		{
			// The modification time changes when the backup is copied or marked
			name: "window starts at the finish time of the backup",
			backups: []BackupInfo{
				{BackupName: "base_" + walFile5, WalFileName: walFile5, Time: now, FinishTime: now.Add(-3 * time.Hour)},
			},
			expected: 3 * time.Hour,
		},
		{
			name: "earliest backup is full",
			backups: []BackupInfo{
				withTime(newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100), 3*time.Hour, false),
				withTime(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), 2*time.Hour, false),
			},
			expected: 3 * time.Hour,
		},
		{
			name: "full backup is deleted",
			backups: []BackupInfo{
				withTime(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), 3*time.Hour, false),
				withTime(newBackup("base_"+walFile7, walFile7, 0x7000028, 0x7000100), 2*time.Hour, false),
			},
			expected: 2 * time.Hour,
		},
		{
			name: "permanent parent does not break the chain",
			backups: []BackupInfo{
				withTime(newBackup("base_"+walFile5, walFile5, 0x5000028, 0x5000100), 3*time.Hour, true),
				withTime(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), 2*time.Hour, false),
			},
			expected: 2 * time.Hour,
		},
		{
			name: "no backup can be restored",
			backups: []BackupInfo{
				withTime(newBackup("base_"+walFile6+"_D_"+walFile5, walFile6, 0x6000028, 0x6000100), 3*time.Hour, false),
			},
			expected: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newTestExporter()
			e.updatePitrWindow(tt.backups, parentIndices(tt.backups))
			require.InDelta(t, tt.expected.Seconds(), gaugeValue(t, e.pitrWindow), 60)
		})
	}
}

var scrapedMetricNames = []string{
	"walg_pitr_window_seconds",
	"walg_wal_verify_status",
	"walg_wal_integrity_status",
	"walg_backups",
	"walg_orphaned_backups",
	"walg_backup_info",
	"walg_backup_start_timestamp",
	"walg_backup_finish_timestamp",
	"walg_backup_uncompressed_size_bytes",
	"walg_backup_compressed_size_bytes",
	"walg_backup_list_duration_seconds",
	"walg_wal_verify_duration_seconds",
	"walg_storage_up",
	"walg_storage_latency_seconds",
}

func newTestExporter() *WalgExporter {
	return newTestExporterWithWalg("wal-g")
}

func newTestExporterWithWalg(walgPath string) *WalgExporter {
	scrape := ScrapeConfig{Interval: time.Minute, Timeout: time.Minute}
	return NewWalgExporter(slog.New(slog.DiscardHandler), walgPath, scrape, scrape, scrape, "", nil, 0)
}

func TestEffectiveTimeoutIsCappedAtInterval(t *testing.T) {
	for _, tt := range []struct{ timeout, expected time.Duration }{
		{5 * time.Second, 5 * time.Second},
		{time.Minute, time.Minute},
		{10 * time.Minute, time.Minute},
	} {
		scrape := ScrapeConfig{Interval: time.Minute, Timeout: tt.timeout}
		require.Equal(t, tt.expected, scrape.effectiveTimeout(), "timeout %s", tt.timeout)
	}
}

// TestTimelineHexMatchesWalFileNames checks that timeline_hex uses the same
// uppercase form as PostgreSQL WAL and history file names (0000000A, not 0000000a).
func TestTimelineHexMatchesWalFileNames(t *testing.T) {
	e := newTestExporter()
	e.updateWalMetrics(&WalVerifyResponse{
		Integrity: IntegrityData{Details: []IntegrityDetail{{TimelineID: 10, Status: "FOUND"}}},
	})

	require.Equal(t, 1, testutil.CollectAndCount(e.walIntegrity))
	require.Equal(t, 1.0, testutil.ToFloat64(e.walIntegrity.WithLabelValues("10", "0000000A")))
}

// TestCollectSeesCompleteBackupList checks that a scrape that runs while backup
// metrics are being reset and refilled still sees the complete backup list.
func TestCollectSeesCompleteBackupList(t *testing.T) {
	e := newTestExporter()
	e.setActive(true) // an idle exporter does not export backup metrics at all
	backups := make([]BackupInfo, 50)
	for i := range backups {
		backups[i].BackupName = fmt.Sprintf("base_%024X", i)
	}
	parents := parentIndices(backups)
	e.updateBackupMetrics(backups, parents)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			e.updateBackupMetrics(backups, parents)
		}
	}()

	for {
		select {
		case <-done:
			return
		default:
		}
		require.Equal(t, len(backups), testutil.CollectAndCount(e, "walg_backup_info"))
	}
}

func TestCollectExportsOnlyStateAndCountersWhileIdle(t *testing.T) {
	e := newTestExporter()
	e.storageAlive.Set(1)
	e.backupCount.WithLabelValues("full").Set(3)
	e.orphanedBackups.Set(2)
	e.walVerifyCheck.WithLabelValues("integrity").Set(1)
	e.errors.WithLabelValues("role-check", "connection_failed").Inc()

	// Idle: replicas must not export storage gauges, e.g. walg_storage_up 0 would trigger alerts.
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_exporter_active"))
	require.Equal(t, 0.0, testutil.ToFloat64(e.exporterActive))
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_errors_total"))
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_scrape_errors_total"))
	require.Zero(t, testutil.CollectAndCount(e, scrapedMetricNames...))

	e.setActive(true)
	require.Equal(t, 1.0, testutil.ToFloat64(e.exporterActive))
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_storage_up"))
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_backups"))
	require.Equal(t, 1, testutil.CollectAndCount(e, "walg_wal_verify_status"))

	// Deactivation clears the scraped values so a later activation does not show them; counters stay.
	e.setActive(false)
	e.resetScrapedMetrics()
	e.setActive(true)
	require.Zero(t, testutil.CollectAndCount(e, "walg_backups", "walg_wal_verify_status"))
	require.Equal(t, 0.0, testutil.ToFloat64(e.orphanedBackups))
	require.Equal(t, 0.0, testutil.ToFloat64(e.storageAlive))
	require.Equal(t, 1.0, testutil.ToFloat64(e.errors.WithLabelValues("role-check", "connection_failed")))
}

// TestRunActiveStopsInFlightWalgWithoutCountingAnError checks that a wal-g command still running when the
// exporter goes idle or shuts down is killed and is not counted as an error (a timeout would be).
func TestRunActiveStopsInFlightWalgWithoutCountingAnError(t *testing.T) {
	// The commands run in this order: st check read, backup-list, wal-verify.
	for _, hang := range []string{"st", "backup-list", "wal-verify"} {
		t.Run(hang, func(t *testing.T) {
			dir := t.TempDir()
			started := filepath.Join(dir, "started")
			walg := filepath.Join(dir, "wal-g")
			script := fmt.Sprintf(`#!/bin/sh
if [ "$1" = %q ]; then touch %q; exec sleep 60; fi
case "$1" in
  st) exit 0 ;;
  backup-list) echo '[]' ;;
  wal-verify) echo '{}' ;;
  *) exit 1 ;;
esac
`, hang, started)
			require.NoError(t, os.WriteFile(walg, []byte(script), 0o755))

			e := newTestExporterWithWalg(walg)
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() {
				e.runActive(ctx)
				close(done)
			}()

			require.Eventually(t, func() bool {
				_, err := os.Stat(started)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond, "wal-g %s was not started", hang)
			require.Equal(t, 1.0, testutil.ToFloat64(e.exporterActive))

			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("runActive did not stop the running wal-g %s", hang)
			}

			require.Equal(t, 0.0, testutil.ToFloat64(e.exporterActive))
			require.Zero(t, testutil.CollectAndCount(e, "walg_errors_total"), "cancellation is not a wal-g error")
			require.Equal(t, 0.0, testutil.ToFloat64(e.scrapeErrors))

			// The metrics filled before the hang were cleared.
			e.setActive(true)
			require.Zero(t, testutil.CollectAndCount(e, "walg_backups", "walg_wal_verify_status"))
			require.Equal(t, 0.0, testutil.ToFloat64(e.storageAlive))
		})
	}
}
