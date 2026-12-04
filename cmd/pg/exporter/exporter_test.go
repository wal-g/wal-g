package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

var scrapedMetricNames = []string{
	"walg_pitr_window_seconds",
	"walg_wal_verify_status",
	"walg_wal_integrity_status",
	"walg_backups",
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
	return NewWalgExporter(slog.New(slog.DiscardHandler), walgPath, time.Minute, time.Minute, time.Minute, "", nil, 0)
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
	e.updateBackupMetrics(backups)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			e.updateBackupMetrics(backups)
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
